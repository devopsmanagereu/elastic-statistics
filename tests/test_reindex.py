"""Reindex command, execution and recovery tests without external services."""

from copy import deepcopy
from unittest.mock import Mock

import pytest

import entrypoint
import reindex
import reindex_indices as indices
from action_registry import REINDEX_ACTIONS
from arg_parser import ArgParser, parse_modules
from common import ConfigurationError, STATISTICS_CLIENT_CONFIG_KEY
from setup import REINDEX_MAPPINGS


pytestmark = pytest.mark.unit


@pytest.fixture
def config(monkeypatch):
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    monkeypatch.setenv("ELASTIC_USERNAME", "user")
    monkeypatch.setenv("ELASTIC_PASSWORD", "password")
    monkeypatch.setenv("MODULES", "reindex[run]")
    monkeypatch.setenv("INDICES", "logs-*")
    monkeypatch.setenv("IGNORED_INDICES", "logs-debug-*")
    return ArgParser(ArgParser.REINDEX, argv=[]).get_config()


@pytest.mark.parametrize("action", REINDEX_ACTIONS)
def test_dispatch(monkeypatch, config, action):
    runner = Mock()
    monkeypatch.setattr(entrypoint, "run_script", runner)
    selector = f"reindex[{action}]"
    monkeypatch.setenv("MODULES", selector)
    for argv in ([selector], ["--modules", selector], []):
        assert entrypoint.main(argv) == 0
        script, args = runner.call_args.args
        assert script == "reindex.py"
        assert ArgParser(ArgParser.REINDEX, argv=args).get_config()["modules"] == {"reindex": (action,)}


@pytest.mark.parametrize("value", [
    "reindex", "reindex[]", "reindex[bad]", "reindex[start,status]", "snapshot_statistics,reindex[run]",
])
def test_reindex_is_standalone(value):
    with pytest.raises(ConfigurationError):
        parse_modules(value)


def test_require_explicit_indices_and_override_reindex_environment(config, monkeypatch):
    monkeypatch.delenv("INDICES")
    monkeypatch.setenv("INDEX", "*")
    with pytest.raises(ConfigurationError, match="INDICES"):
        ArgParser(ArgParser.REINDEX, argv=[]).get_config()
    monkeypatch.setenv("REINDEX_SOURCE_SIZE", "123")
    parsed = ArgParser(ArgParser.REINDEX, argv=[
        "--indices", "ordinary,logs-*_restored", "--reindex-slices", "32",
        "--reindex-number-of-shards", "4", "--reindex-copy-lifecycle", "true",
    ]).get_config()
    indices.validate_options(parsed)
    assert parsed["indices"] == ("ordinary", "logs-*_restored")
    assert parsed["reindex_source_size"] == 123 and parsed["reindex_slices"] == "32"
    assert parsed["reindex_number_of_shards"] == 4 and parsed["reindex_copy_lifecycle"]


@pytest.mark.parametrize(("key", "value"), [
    ("indices", ("*",)), ("indices", ("_all",)), ("reindex_suffix", ""),
    ("reindex_max_concurrent", 0), ("reindex_number_of_replicas", -1),
    ("reindex_number_of_shards", 0), ("reindex_slices", "0"), ("reindex_dynamic", "invalid"),
    ("reindex_source_size", 0), ("reindex_poll_interval", float("nan")),
    ("reindex_requests_per_second", 0),
])
def test_invalid_options_do_not_call_cluster(config, key, value):
    client = Mock()
    config[key] = value
    with pytest.raises(ConfigurationError):
        reindex.run_reindex(client, config)
    assert not client.mock_calls


def definition():
    return {
        "settings": {"index": {
            "uuid": "uuid", "provided_name": "logs-a", "number_of_shards": "4",
            "creation_date": "123", "version": {"created": "9127000"},
            "resize": {"source": {}}, "blocks": {"write": "true"}, "refresh_interval": "5s",
            "lifecycle": {"name": "retention", "indexing_complete": "true"},
            "routing": {"allocation": {"require": {"_name": "old-node"}}},
            "analysis": {"analyzer": {"test": {"type": "standard"}}},
        }},
        "mappings": {
            "properties": {"field": {"type": "keyword"}},
            "dynamic_templates": [
                {"text": {"mapping": {"type": "text", "enabled": False}}},
                {"obj": {"mapping": {"type": "object", "enabled": False}}},
            ],
        },
        "aliases": {"read": {"is_write_index": False}},
    }


def options(config):
    return {key.removeprefix("reindex_"): value for key, value in config.items() if key.startswith("reindex_")}


def test_target_is_private_and_retains_analysis_and_mapping(config):
    source = definition()
    target = indices.target_definition(source, options(config))
    assert source == definition()
    assert set(target) == {"settings", "mappings"}
    assert target["settings"] == {
        "number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "-1",
        "analysis": source["settings"]["index"]["analysis"],
        "routing": {"allocation": {"include": {"_tier_preference": "data_hot"}}},
        "mapping": {"total_fields": {"limit": 10000}},
    }
    assert target["mappings"]["dynamic"] is False
    assert target["mappings"]["properties"] == source["mappings"]["properties"]
    text, obj = target["mappings"]["dynamic_templates"]
    assert "enabled" not in text["text"]["mapping"]
    assert obj["obj"]["mapping"]["enabled"] is False


def test_read_only_plan_rejects_writers_existing_targets_and_unsafe_templates(config, monkeypatch, capsys):
    client = Mock()
    config["modules"] = parse_modules("reindex[plan]")
    client.cat.indices.return_value = [{"index": "logs-" + suffix} for suffix in (
        "a", "debug-x", "existing", "writer", "b_restored", "a_reindex", "template", "disabled",
    )]
    client.nodes.stats.return_value = {"nodes": {"one": {"roles": ["data_hot"],
                                                         "fs": {"total": {"available_in_bytes": 1000}}}}}
    monkeypatch.setattr(indices, "current_index_states", lambda *_: {"logs-writer": "is_write_index"})
    client.indices.exists.side_effect = lambda index: index == "logs-existing_reindex"
    client.indices.simulate_index_template.side_effect = lambda name: (
        {"template": {"aliases": {"live": {}}}} if name == "logs-template_reindex" else {}
    )
    def get_index(index):
        source = definition()
        if index == "logs-disabled":
            source["mappings"]["_source"] = {"enabled": False}
        return {index: source}

    client.indices.get.side_effect = get_index
    client.count.return_value = {"count": 10, "_shards": {"failed": 0}}
    monkeypatch.setattr(indices, "index_stats", lambda *_: (500, "checkpoint"))
    reindex.run_reindex(client, config)
    output = capsys.readouterr().out
    for value in ("logs-b_restored", "Ready: 2", "WRITE_INDEX", "TARGET_EXISTS", "SOURCE_DISABLED",
                  "adds aliases or ILM", "Total documents: 20"):
        assert value in output
    assert "logs-debug-x" not in output and "logs-a_reindex_reindex" not in output
    client.indices.create.assert_not_called()
    client.indices.refresh.assert_not_called()
    client.reindex.assert_not_called()
    client.index.assert_not_called()


def new_job(config, name="logs-a"):
    return dict(source_index=name, target_index=name + "_reindex", source_uuid="uuid",
                source_shards=4, target_shards=1, target_replicas=1, source_docs_count=2,
                source_size_in_bytes=100, source_checkpoint="stable", suffix="_reindex",
                batch_size=5000, slices="auto", options=options(config), state="pending")


@pytest.fixture
def history():
    storage = Mock()
    storage.index.side_effect = lambda **kwargs: {
        "_id": kwargs["id"], "_seq_no": storage.index.call_count, "_primary_term": 1,
    }
    return reindex.History(storage, "history", "cluster")


def test_scheduler_limits_active_tasks_and_resumes_existing_id(config, history, monkeypatch):
    client = Mock()
    jobs = [new_job(config, name) for name in ("logs-a", "logs-b", "logs-c", "logs-d")]
    for job in jobs:
        history.add(job, "run1")
    jobs[0].update(state="running", task_id="previous")
    active = {"previous"}
    order = []
    def submit(**kwargs):
        name = kwargs["source"]["index"]
        assert kwargs["dest"] == {"index": name + "_reindex", "op_type": "create"}
        assert kwargs["slices"] == "auto" and kwargs["conflicts"] == "abort"
        assert kwargs["wait_for_completion"] is False and kwargs["source"]["size"] == 5000
        active.add(name)
        assert len(active) <= 2
        order.append(name)
        return {"task": name}

    def progress(task_id):
        if task_id == "previous" and not order:
            return {"completed": False, "status": {"created": 1}, "running_time_in_nanos": 10**9}
        active.remove(task_id)
        return {"completed": True, "response": {"created": 2, "took": 1000, "failures": []}}

    client.options.return_value.reindex.side_effect = submit
    client.get_reindex.side_effect = progress
    monkeypatch.setattr(reindex, "sleep", lambda _: None)
    for method in ("prepare_target", "verify_copy", "finalize_copy"):
        monkeypatch.setattr(reindex, method, Mock())
    reindex.schedule(client, history, jobs, "run", config)
    assert order == ["logs-b", "logs-c", "logs-d"]
    assert not active and all(job["state"] == "completed" for job in jobs)
    for job in jobs:
        assert job["progress_ratio"] == 1 and job["progress_percent"] == 100
        assert job["docs_per_second"] == 2 and job["last_update"] >= job["finished"]
        assert set(job) <= REINDEX_MAPPINGS["properties"].keys()
    assert reindex.verify_copy.call_count == reindex.finalize_copy.call_count == 4


@pytest.mark.parametrize("result", [
    {"error": {"reason": "bad mapping"}}, {"response": {"timed_out": True}},
    {"response": {"version_conflicts": 1}}, {"response": {"failures": [{"reason": "broken"}]}},
    {"response": {"updated": 1}}, {},
])
def test_task_failure_stops_queue_and_never_finalizes(config, history, monkeypatch, result):
    client = Mock()
    client.get_reindex.return_value = {"completed": True, **result}
    jobs = [new_job(config), new_job(config, "logs-b")]
    jobs[0].update(state="running", task_id="node:1")
    for job in jobs:
        history.add(job, "run")
    monkeypatch.setattr(reindex, "finalize_copy", Mock())
    reindex.schedule(client, history, jobs, "run", config)
    assert [job["state"] for job in jobs] == ["failed", "pending"]
    reindex.finalize_copy.assert_not_called()
    client.options.assert_not_called()


def test_ambiguous_submission_not_replayed(config, history, monkeypatch):
    client = Mock()
    client.options.return_value.reindex.side_effect = TimeoutError("timeout")
    job = new_job(config)
    history.add(job, "run")
    monkeypatch.setattr(reindex, "prepare_target", Mock())
    for _ in range(2):
        reindex.schedule(client, history, [job], "run", config)
    assert job["state"] == "submission_unknown"
    client.options.assert_called_once_with(max_retries=0, retry_on_timeout=False)
    client.options.return_value.reindex.assert_called_once()


def test_verify_rejects_same_count_source_changes(config, history, monkeypatch):
    job = new_job(config)
    job.update(state="copied", target_uuid="target", created=2)
    history.add(job, "run")
    client = Mock()
    monkeypatch.setattr(indices, "checked_index", Mock())
    monkeypatch.setattr(indices, "refreshed_count", lambda *_: 2)
    monkeypatch.setattr(indices, "index_stats", lambda *_: (80, "different"))
    reindex.verify_and_finalize(client, history, job, True)
    assert job["state"] == "verification_failed"
    assert "changed" in job["error"]
    client.indices.put_settings.assert_not_called()


def test_finalize_restores_refresh_and_optional_ilm(config):
    client = Mock()
    job = new_job(config)
    job["target_uuid"] = "uuid"
    client.indices.get.side_effect = lambda index: {index: definition()}
    client.indices.put_settings.return_value = {"acknowledged": True}
    client.indices.refresh.return_value = {"_shards": {"failed": 0}}
    client.cluster.health.return_value = {"timed_out": False, "active_primary_shards": 1}
    indices.finalize_copy(client, job)
    settings = client.indices.put_settings.call_args.kwargs["settings"]
    assert settings == {"refresh_interval": "5s", "number_of_replicas": 1}
    job["options"]["copy_lifecycle"] = True
    indices.finalize_copy(client, job)
    assert client.indices.put_settings.call_args.kwargs["settings"]["lifecycle"] == {"name": "retention"}


def test_alias_switch_requires_flag(config):
    config["modules"] = parse_modules("reindex[aliases]")
    client = Mock()
    with pytest.raises(ConfigurationError, match="REINDEX_COPY_ALIASES"):
        reindex.run_reindex(client, config)
    assert not client.mock_calls


def test_run_resumes_stored_task_without_duplicate_submission(config, history, monkeypatch):
    client = Mock()
    client.info.return_value = {"cluster_uuid": "cluster"}
    config[STATISTICS_CLIENT_CONFIG_KEY] = history.storage
    job = new_job(config)
    history.add(job, "first")
    job.update(state="running", task_id="node:42", target_uuid="target")
    hit = {"_source": deepcopy(job), "_id": "old", "_seq_no": 1, "_primary_term": 1}
    monkeypatch.setattr(reindex, "scan", Mock(return_value=[hit]))
    monkeypatch.setattr(reindex, "plan_indices", Mock(return_value=[]))
    monkeypatch.setattr(reindex, "verify_copy", Mock())
    monkeypatch.setattr(reindex, "finalize_copy", Mock())
    client.get_reindex.return_value = {"completed": True, "response": {"created": 2, "took": 5}}

    reindex.run_reindex(client, config)

    client.get_reindex.assert_called_once_with(task_id="node:42")
    client.options.assert_not_called()
    client.indices.create.assert_not_called()
    saved = history.storage.index.call_args.kwargs
    assert saved["id"] == "old"
    assert saved["document"]["state"] == "completed"
    assert saved["document"]["run_id"] == "first"


def test_concurrent_status_preserves_cancellation(config, history):
    job = new_job(config)
    history.add(job, "first")
    job.update(state="running", task_id="node:42")
    version = history.versions["logs-a"]
    history.storage.index.side_effect = reindex.ConflictError("conflict", meta=Mock(), body={})
    history.storage.get.return_value = {
        "_id": version["id"], "_seq_no": 5, "_primary_term": 2,
        "_source": {**job, "state": "cancelling"},
    }
    history.save(job, state="copied")
    assert job["state"] == "cancelling"
    assert history.versions["logs-a"]["if_seq_no"] == 5


def test_alias_switch_preserves_filter_and_routing(config, monkeypatch):
    client = Mock()
    job = new_job(config)
    attributes = {"is_write_index": False, "routing": "a", "filter": {"term": {"field": "a"}}}
    monkeypatch.setattr(indices, "verify_copy", Mock())
    monkeypatch.setattr(indices, "current_index_states", lambda *_: {"logs-a": "indexing_complete"})
    monkeypatch.setattr(indices, "checked_index", lambda *_: {"aliases": {"read": attributes}})
    client.indices.update_aliases.return_value = {"acknowledged": True}
    indices.switch_aliases(client, job)
    client.indices.update_aliases.assert_called_once_with(actions=[
        {"remove": {"index": "logs-a", "alias": "read", "must_exist": True}},
        {"add": {"index": "logs-a_reindex", "alias": "read", **attributes}},
    ])


def test_retry_preserves_original_destination(config, history, monkeypatch):
    client = Mock()
    client.info.return_value = {"cluster_uuid": "cluster"}
    config[STATISTICS_CLIENT_CONFIG_KEY] = history.storage
    config["modules"] = parse_modules("reindex[retry]")
    job = new_job(config)
    job["state"] = "failed"
    monkeypatch.setattr(reindex.History, "latest", lambda *_: {"logs-a": job})
    monkeypatch.setattr(reindex, "plan_indices", Mock(return_value=[]))
    reindex.run_reindex(client, config)
    retry_target = reindex.plan_indices.call_args.args[2]["logs-a"]
    assert retry_target.startswith("logs-a_retry_") and retry_target.endswith("_reindex")
    assert job["target_index"] == "logs-a_reindex"
    client.indices.delete.assert_not_called()


def test_changed_target_blocks_alias_switch_even_at_same_count(config, monkeypatch):
    client = Mock()
    job = new_job(config)
    job.update(target_uuid="target", created=2, target_checkpoint="old")
    monkeypatch.setattr(indices, "checked_index", Mock())
    monkeypatch.setattr(indices, "refreshed_count", lambda *_: 2)
    monkeypatch.setattr(indices, "index_stats", Mock(side_effect=[(100, "stable"), (90, "new")]))
    with pytest.raises(RuntimeError, match="changed since verification"):
        indices.switch_aliases(client, job)
    client.indices.update_aliases.assert_not_called()


def test_standalone_finalize_waits_for_completed_task(config, history, monkeypatch):
    config[STATISTICS_CLIENT_CONFIG_KEY] = history.storage
    config["modules"] = parse_modules("reindex[finalize]")
    client = Mock()
    client.info.return_value = {"cluster_uuid": "cluster"}
    job = new_job(config)
    job.update(state="running", task_id="node:42", progress_percent=0)
    monkeypatch.setattr(reindex.History, "latest", lambda *_: {"logs-a": job})
    monkeypatch.setattr(reindex.History, "save", Mock())
    client.get_reindex.return_value = {"completed": False, "status": {"created": 1}}
    with pytest.raises(RuntimeError, match="not ready"):
        reindex.run_reindex(client, config)
    client.indices.put_settings.assert_not_called()
    assert job["progress_percent"] == 50
