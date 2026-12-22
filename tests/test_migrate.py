"""Verify migration selection, schema conversion and duplicate handling."""

from unittest.mock import Mock, call

import pytest

import entrypoint
import migrate
from arg_parser import ArgParser, parse_modules
from bulk_test_support import decode_bulk, isolated_bulk_directory
from common import ConfigurationError, STATISTICS_CLIENT_CONFIG_KEY


pytestmark = pytest.mark.unit
SELECTOR = "migrate[indices;old;new]"


@pytest.mark.parametrize(("selector", "selection"), [
    (SELECTOR, ("indices", "old", "new")),
    ("migrate[indices;old;new,stop]", ("indices", "old", "new", "stop")),
    ("migrate[indices;old;new,overwrite_older]", ("indices", "old", "new", "overwrite_older")),
    ("migrate[indices;old;new,overwrite_always]", ("indices", "old", "new", "overwrite_always")),
    ("migrate[deleted]", ("deleted",)),
    ("migrate[docs_count_zero]", ("docs_count_zero",)),
])
@pytest.mark.parametrize("mode", ["positional", "option", "environment"])
def test_migration_dispatch(monkeypatch, selector, selection, mode):
    argv = {"positional": [selector], "option": ["-m", selector], "environment": []}[mode]
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    monkeypatch.setenv("MODULES", "indices_statistics" if argv else selector)
    monkeypatch.setenv("ELASTIC_USERNAME", "user")
    monkeypatch.setenv("ELASTIC_PASSWORD", "password")
    runner = Mock()
    monkeypatch.setattr(entrypoint, "run_script", runner)
    assert entrypoint.main(argv) == 0
    script, arguments = runner.call_args.args
    assert script == "migrate.py"
    config = ArgParser(ArgParser.MIGRATE, argv=arguments).get_config()
    assert config["modules"] == {"migrate": selection}


@pytest.mark.parametrize("selector", [
    "migrate", "migrate[]", "migrate[indices;old]", "migrate[indices;;new]",
    "migrate[indices;old;]", "migrate[indices;old;old]", "migrate[snapshots;old;new]",
    "migrate[indices;old;new;extra]", "migrate[indices,old,new]", "migrate[indices;*;new]",
    "migrate[indices;old;_all]", SELECTOR + ",indices_statistics",
    "migrate[indices;old;new,]", "migrate[indices;old;new,overwrite]",
    "migrate[indices;old;new,stop,overwrite_always]", "migrate[deleted,stop]",
    "migrate[indices;old;old,overwrite_always]", "migrate[indices;old;new,stop],setup",
    "migrate[deleted;old;new]", "migrate[docs_count_zero;]", "migrate[deleted,docs_count_zero]",
    "migrate[deleted],indices_statistics", "indices_statistics,migrate[docs_count_zero]",
])
def test_invalid_selector(selector):
    with pytest.raises(ConfigurationError):
        parse_modules(selector)


def hit(cluster="a", **fields):
    return {
        "_index": "old-000001", "_id": f"legacy-{cluster}",
        "_source": {
            "@timestamp": "2023-02-01T10:00:00Z", "cluster_uuid": cluster,
            "index": "logs-sales-000003", "version": "0.12.0", **fields,
        },
    }


@pytest.fixture
def migration(monkeypatch):
    client = Mock()
    client.cluster.health.return_value = {"number_of_nodes": 1}
    client.indices.exists.return_value = False
    client.indices.refresh.return_value = {"_shards": {"failed": 0}}
    client.count.return_value = {"count": 1, "_shards": {"failed": 0}}
    client.bulk.return_value = {"errors": False, "items": [{"create": {"status": 201}}]}
    scan = Mock(return_value=[hit()])
    monkeypatch.setattr(migrate, "scan", scan)
    config = {"modules": parse_modules(SELECTOR), STATISTICS_CLIENT_CONFIG_KEY: client}
    return client, scan, config


def test_all_clusters_use_current_model_and_new_ids(migration):
    client, scan, config = migration
    client.count.return_value["count"] = 2
    client.bulk.return_value["items"] *= 2
    first = hit(alias="sales", store_size_in_mb=2, mb_per_hour=1.5, timestamp_min=0,
                timestamp_max=3600000, docs_per_hour=3.123, snapshots=["old"], state="deleted")
    second = hit("b", statistics_version="0.17.0", store_size_in_bytes=345, store_size_in_mb=3)
    scan.return_value = [first, second]
    collection = Mock()

    migrate.run_migrate(collection, config)

    assert not collection.mock_calls
    scan.assert_called_once_with(client, index="old")
    create = client.indices.create.call_args.kwargs
    assert create["index"] == "new"
    assert create["mappings"]["properties"]["store_size_in_bytes"] == {"type": "long"}
    assert client.count.call_args_list == [call(index="old"), call(index="new")]
    one, a, two, b = decode_bulk(client.bulk.call_args.kwargs["operations"])
    assert one == {"create": {"_index": "new", "_id": "a#logs-sales-000003"}}
    assert two == {"create": {"_index": "new", "_id": "b#logs-sales-000003"}}
    assert a["statistics_version"] == "0.12.0"
    assert a["state"] == "deleted"
    assert a["alias"] == ["sales"] and a["alias_found"]
    assert a["application"] == "sales" and a["ilm_seq_num"] == "000003"
    assert a["store_size_in_bytes"] == 2 * 1024**2
    assert a["bytes_per_hour"] == 1.5 * 1024**2
    assert a["docs_per_hour"] == 3.1 and a["time_range"] == 3600
    assert not {"version", "timestamp_min", "store_size_in_mb", "snapshots"}.intersection(a)
    assert first["_source"]["version"] == "0.12.0"
    assert b["statistics_version"] == "0.17.0" and b["store_size_in_bytes"] == 345


def test_missing_uuids_use_collection_cluster_once(migration):
    client, scan, config = migration
    collection = Mock()
    collection.info.return_value = {"cluster_uuid": "monitored"}
    legacy = hit(index="docker_logs-000084", hourly_logs=[{"docs_count": 42}])
    del legacy["_source"]["cluster_uuid"]
    scan.return_value = [
        legacy, hit("other", index="docker_logs-000084"),
        hit(None, index="docker_logs-000085"), hit("  ", index="docker_logs-000086"),
    ]
    client.count.return_value["count"] = 4
    client.bulk.return_value["items"] *= 4

    migrate.run_migrate(collection, config)

    collection.info.assert_called_once_with()
    client.info.assert_not_called()
    assert "cluster_uuid" not in legacy["_source"]
    lines = decode_bulk(client.bulk.call_args.kwargs["operations"])
    assert "hourly_logs" not in lines[1]
    assert legacy["_source"]["hourly_logs"] == [{"docs_count": 42}]
    assert [action["create"]["_id"] for action in lines[::2]] == [
        "monitored#docker_logs-000084", "other#docker_logs-000084",
        "monitored#docker_logs-000085", "monitored#docker_logs-000086",
    ]
    assert [doc["cluster_uuid"] for doc in lines[1::2]] == [
        "monitored", "other", "monitored", "monitored",
    ]


def test_missing_cluster_info_aborts_before_writing(migration):
    client, scan, config = migration
    scan.return_value = [hit("")]
    collection = Mock()
    collection.info.return_value = {}
    with pytest.raises(ValueError, match="Elasticsearch did not return a cluster_uuid"):
        migrate.run_migrate(collection, config)
    client.indices.create.assert_not_called()
    client.bulk.assert_not_called()


def test_legacy_flat_stream_metadata():
    fields = {"type": "logs", "dataset": "sales", "namespace": "default"}
    source = hit(index=".ds-logs-sales-default-2025.10.10-000003", **fields)["_source"]
    result = migrate.convert_index_statistics(source, {}).to_document()
    assert result["data_stream"] == fields
    assert result["ilm_seq_date"] == "2025.10.10"
    assert fields.keys().isdisjoint(result)


@pytest.mark.parametrize(("invalid", "reason"), [
    (hit(), "Duplicate recalculated ID"),
    (hit("b", cluster_uuid=123), "cluster_uuid"),
    (hit("b", index=None), "index"),
    (hit("b", **{"@timestamp": None}), "@timestamp"),
    (hit("b", unknown="custom"), "Unmapped fields"),
])
def test_invalid_document_aborts_before_any_write(migration, invalid, reason):
    client, scan, config = migration
    scan.return_value = [hit(), invalid]
    with pytest.raises(ValueError, match=f"old-000001/.*{reason}"):
        migrate.run_migrate(client, config)
    client.bulk.assert_not_called()
    client.indices.create.assert_not_called()


def test_overlap_and_conflicts_in_old_rollover_generations(migration):
    client, scan, config = migration
    client.indices.exists.return_value = True
    client.indices.get.return_value = {
        f"new-{i}": {"aliases": {"new": {"is_write_index": i == 2}}, "mappings": {}}
        for i in (1, 2)
    }
    client.indices.get_mapping.return_value = {"new-1": {}}
    with pytest.raises(ConfigurationError, match="share a physical index"):
        migrate.run_migrate(client, config)
    client.indices.get_mapping.return_value = {"old-1": {}}
    scan.side_effect = [[hit()], [{"_id": "a#logs-sales-000003", "_index": "new-1"}]]
    with pytest.raises(ConfigurationError, match="Destination already contains new-1/"):
        migrate.run_migrate(client, config)
    client.indices.put_mapping.assert_not_called()
    client.bulk.assert_not_called()


def test_bulk_conflict_is_reported(migration):
    client, _, config = migration
    client.bulk.return_value = {"errors": True, "items": [{"create": {"status": 409}}]}
    with pytest.raises(RuntimeError, match="409"):
        migrate.run_migrate(client, config)


def test_checks_final_count(migration):
    client, _, config = migration
    client.count.side_effect = [{"count": n, "_shards": {"failed": 0}} for n in (1, 0)]
    with pytest.raises(RuntimeError, match="Expected 1 documents in new, found 0"):
        migrate.run_migrate(client, config)


def select_mode(config, mode):
    config["modules"] = parse_modules(f"migrate[indices;old;new,{mode}]")


def counts(client, *values):
    client.count.side_effect = [{"count": n, "_shards": {"failed": 0}} for n in values]


def test_explicit_stop_aborts_on_recalculated_duplicate(migration):
    client, scan, config = migration
    select_mode(config, "stop")
    scan.return_value = [hit(), {**hit(), "_id": "different", "_index": "old-000002"}]
    with pytest.raises(ValueError, match="Duplicate recalculated ID"):
        migrate.run_migrate(client, config)
    client.indices.create.assert_not_called()
    client.bulk.assert_not_called()


@pytest.mark.parametrize(("mode", "reverse", "winner"), [
    ("overwrite_older", False, 2), ("overwrite_older", True, 2),
    ("overwrite_always", False, 2), ("overwrite_always", True, 1),
])
def test_source_winner_and_unique_count(migration, mode, reverse, winner):
    client, scan, config = migration
    select_mode(config, mode)
    counts(client, 2, 1)
    older = hit(docs_count=1, **{"@timestamp": "2023-02-01T12:00:00+02:00"})
    newer = hit(docs_count=2, last_update="2023-02-01T11:00:00Z",
                **{"@timestamp": "2022-01-01T00:00:00Z"})
    scan.return_value = [newer, older] if reverse else [older, newer]
    migrate.run_migrate(client, config)
    action, document = decode_bulk(client.bulk.call_args.kwargs["operations"])
    assert action == {"create": {"_index": "new", "_id": "a#logs-sales-000003"}}
    assert document["docs_count"] == winner


def test_equal_source_times_prefer_higher_generation(migration):
    client, scan, config = migration
    select_mode(config, "overwrite_older")
    counts(client, 3, 1)
    scan.return_value = [
        {**hit(docs_count=i), "_index": f"old-{i:06d}"} for i in (1, 3, 2)
    ]
    migrate.run_migrate(client, config)
    _, document = decode_bulk(client.bulk.call_args.kwargs["operations"])
    assert document["docs_count"] == 3


@pytest.mark.parametrize(("mode", "dates", "replace"), [
    ("overwrite_older", {"@timestamp": "2023-02-01T09:00:00Z"}, True),
    ("overwrite_older", {"last_update": "2023-02-01T12:00:00+02:00"}, False),
    ("overwrite_older", {"last_update": "2024-01-01T00:00:00Z",
                         "@timestamp": "2022-01-01T00:00:00Z"}, False),
    ("overwrite_always", {"last_update": "2024-01-01T00:00:00Z"}, True),
    ("overwrite_always", {}, True),
])
def test_destination_overwrites_in_original_generation(migration, mode, dates, replace):
    client, scan, config = migration
    select_mode(config, mode)
    client.indices.exists.return_value = True
    client.indices.get.return_value = {
        f"new-{i}": {"aliases": {"new": {"is_write_index": i == 2}}, "mappings": {}}
        for i in (1, 2)
    }
    client.indices.get_mapping.return_value = {"old-1": {}}
    target = {"_id": "a#logs-sales-000003", "_index": "new-1", "_source": dates,
              "_seq_no": 0, "_primary_term": 4}
    counts(client, 2, 1, 2)
    scan.side_effect = [[hit(), hit("b")], [target]]
    client.bulk.return_value["items"] = [{"create": {"status": 201}}]
    if replace:
        client.bulk.return_value["items"].insert(0, {"index": {"status": 200}})
    migrate.run_migrate(client, config)
    lines = decode_bulk(client.bulk.call_args.kwargs["operations"])
    assert lines[-2] == {"create": {"_index": "new", "_id": "b#logs-sales-000003"}}
    if replace:
        assert lines[0] == {"index": {
            "_index": "new-1", "_id": target["_id"], "if_seq_no": 0, "if_primary_term": 4,
        }}
        assert lines[1]["cluster_uuid"] == "a"
    else:
        assert len(lines) == 2


def state_hit(name, cluster="local", generation=1):
    return {
        "_index": f"statistics-{generation:06d}", "_id": f"{cluster}#{name}",
        "_seq_no": 0, "_primary_term": 4,
        "_source": {"index": name, "cluster_uuid": cluster},
    }


def state_migration(migration, method, hits):
    client, scan, config = migration
    config.update(modules=parse_modules(f"migrate[{method}]"), indices_statistics_index_name="stats")
    scan.return_value = iter(hits)

    def bulk(*, operations):
        return {"errors": False, "items": [
            {"update": {"status": 200}} for _ in decode_bulk(operations)[::2]
        ]}

    client.bulk.side_effect = bulk
    collection = Mock()
    collection.info.return_value = {"cluster_uuid": "local"}
    return collection, client, config


def test_deleted_updates_all_clusters_in_place_only_changing_state(migration):
    hits = [state_hit("one"), state_hit("two", cluster="other", generation=2)]
    collection, client, config = state_migration(migration, "deleted", hits)
    migrate.run_migrate(collection, config)
    assert not collection.mock_calls
    migrate.scan.assert_called_once_with(
        client, index="stats", query={"query": {"term": {"state": "deleted_from_cluster"}}},
        source=False, seq_no_primary_term=True, allow_partial_search_results=False,
    )
    lines = decode_bulk(client.bulk.call_args.kwargs["operations"])
    assert lines[::2] == [
        {"update": {"_index": h["_index"], "_id": h["_id"], "if_seq_no": 0, "if_primary_term": 4}}
        for h in hits
    ]
    assert lines[1::2] == [{"doc": {"state": "deleted"}}] * 2


def test_docs_count_zero_uses_collection_metadata_and_skips_foreign_records(migration):
    hits = [
        state_hit("old"), state_hit("current", generation=2), state_hit("missing"),
        state_hit("foreign", cluster="other"), state_hit("legacy", cluster=None),
    ]
    collection, client, config = state_migration(migration, "docs_count_zero", hits)
    collection.indices.get.return_value = {
        "old": {"aliases": {"logs": {"is_write_index": False}}},
        "current": {"aliases": {"logs": {"is_write_index": True}}},
        "legacy": {"aliases": {}},
    }
    migrate.run_migrate(collection, config)
    assert migrate.scan.call_args.kwargs["query"] == {"query": {"term": {"state": "docs_count_zero"}}}
    assert collection.indices.get.call_args.kwargs["index"] == ["old", "current", "missing", "legacy"]
    collection.info.assert_called_once_with()
    client.indices.get.assert_not_called()
    lines = decode_bulk(client.bulk.call_args.kwargs["operations"])
    assert [action["update"]["_id"] for action in lines[::2]] == [
        "local#old", "local#current", "local#missing", "None#legacy",
    ]
    assert lines[1::2] == [
        {"doc": {"state": "indexing_complete", "is_write_index": False}},
        {"doc": {"state": "is_write_index", "is_write_index": True}},
        {"doc": {"state": "deleted", "is_write_index": False}},
        {"doc": {"state": "indexing_complete", "is_write_index": False}},
    ]


def test_write_index_resolution_includes_single_target_aliases_and_data_streams():
    collection = Mock()
    collection.indices.get.return_value = {
        "single": {"aliases": {"one": {}}},
        "shared": {"aliases": {"many": {}}},
        "first": {"aliases": {}, "data_stream": "events"},
        "last": {"aliases": {}, "data_stream": "events"},
    }
    collection.indices.get_alias.return_value = {
        "single": {"aliases": {"one": {}}},
        "shared": {"aliases": {"many": {}}},
        "not-in-batch": {"aliases": {"many": {}}},
    }
    collection.indices.get_data_stream.return_value = {"data_streams": [
        {"name": "events", "indices": [{"index_name": "first"}, {"index_name": "last"}]},
    ]}
    assert migrate.current_index_states(collection, ["single", "shared", "first", "last"]) == {
        "single": "is_write_index", "shared": "indexing_complete",
        "first": "indexing_complete", "last": "is_write_index",
    }


def test_docs_count_zero_metadata_failure_does_not_mark_indices_deleted(migration, monkeypatch):
    monkeypatch.setattr(migrate, "METADATA_BATCH_SIZE", 1)
    collection, client, config = state_migration(
        migration, "docs_count_zero", [state_hit("missing"), state_hit("restricted")]
    )
    collection.indices.get.side_effect = [{}, PermissionError("forbidden")]
    with pytest.raises(PermissionError, match="forbidden"):
        migrate.run_migrate(collection, config)
    client.bulk.assert_not_called()


@pytest.mark.parametrize("method", ["deleted", "docs_count_zero"])
def test_empty_state_migration_writes_nothing(migration, method):
    collection, client, config = state_migration(migration, method, [])
    migrate.run_migrate(collection, config)
    client.bulk.assert_not_called()
    collection.indices.get.assert_not_called()
