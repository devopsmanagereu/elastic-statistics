"""Unit tests for the Elasticsearch resource setup helpers."""

from copy import deepcopy
import json
from unittest.mock import Mock, call

import pytest

import setup as setup_script
from common import ConfigurationError
from common import KibanaRequestError
from common import STATISTICS_CLIENT_CONFIG_KEY
from setup import (
    HOURLY_INDICES_STATISTICS_MAPPINGS,
    HOURLY_DATA_VIEW_ID,
    REINDEX_DATA_VIEW_ID,
    INDICES_STATISTICS_MAPPINGS,
    INDICES_DATA_VIEW_ID,
    TOP_ALIASES_DASHBOARD_ID,
    SNAPSHOT_STATISTICS_MAPPINGS,
    RUN_LOG_MAPPINGS,
    create_indices_statistics_index,
    create_hourly_indices_statistics_index,
    create_snapshot_statistics_index,
    create_indices_statistics_log_index,
    backup_existing_assets,
    create_data_view,
    delete_all_assets,
    expected_data_view,
    import_dashboard_asset,
    load_dashboard_asset,
    mappings_with_index_metadata,
    parse_dashboard_asset,
    setup,
    setup_elasticsearch,
    setup_kibana,
)


class IndicesClient:
    """Record index existence checks and index creation calls."""

    def __init__(self, exists: bool = False, existing_configuration=None):
        """Initialize the stub with the requested index existence result."""
        self.exists_result = exists
        self.existing_configuration = existing_configuration
        self.checked_indices = []
        self.fetched_indices = []
        self.created_indices = []
        self.mapping_updates = []
        self.put_settings = Mock()

    def exists(self, *, index: str) -> bool:
        """Record an index existence check and return the configured result."""
        self.checked_indices.append(index)
        return self.exists_result

    def create(self, *, index: str, mappings: dict, settings: dict) -> None:
        """Record an Elasticsearch index creation request."""
        self.created_indices.append(
            {
                "index": index,
                "mappings": mappings,
                "settings": settings,
            }
        )

    def get(self, *, index: str) -> dict:
        """Return the configured existing index definition."""
        self.fetched_indices.append(index)
        return {index: self.existing_configuration}

    def put_mapping(self, *, index: str, **mappings) -> None:
        """Record an additive mapping update for an existing index."""
        self.mapping_updates.append({"index": index, **mappings})


class ElasticsearchClientWithIndices:
    """Expose an indices API stub compatible with the setup helper."""

    def __init__(self, exists: bool = False, existing_configuration=None):
        """Initialize the client with a recording indices API stub."""
        self.cluster = Mock()
        self.cluster.health.return_value = {"number_of_nodes": 1}
        self.indices = IndicesClient(
            exists=exists,
            existing_configuration=existing_configuration,
        )


def existing_index_configuration(mappings, replicas="0"):
    """Build the portion of a retrieved index response controlled by setup."""
    return {
        "mappings": deepcopy(mappings),
        "settings": {"index": {"number_of_replicas": replicas}},
    }


@pytest.mark.unit
@pytest.mark.parametrize(("nodes", "replicas"), [(1, 0), (2, 1), (5, 1)])
@pytest.mark.parametrize(("helper", "name_key", "policy_key"), (
    (create_indices_statistics_index, "indices_statistics_index_name",
     "indices_statistics_ilm_policy"),
    (create_hourly_indices_statistics_index, "indices_statistics_hourly_index_name",
     "indices_statistics_hourly_ilm_policy"),
    (create_snapshot_statistics_index, "snapshot_statistics_index_name",
     "snapshot_statistics_ilm_policy"),
    (create_indices_statistics_log_index, "indices_statistics_log",
     "elastic_statistics_log_ilm_policy"),
))
def test_ilm_setup_creates_policy_template_and_initial_write_index(
    helper, name_key, policy_key, nodes, replicas,
):
    """All statistics destinations inherit ILM and mappings after rollover."""
    client = Mock(spec=["indices", "ilm", "cluster"])
    client.cluster.health.return_value = {"number_of_nodes": nodes}
    client.indices.exists_alias.return_value = False
    client.indices.exists.return_value = False
    policy = {"policy": {"phases": {
        "hot": {"min_age": "0ms", "actions": {"rollover": {
            "max_age": "3m", "max_primary_shard_size": "1mb",
        }}},
        "delete": {"min_age": "10m", "actions": {"delete": {
            "delete_searchable_snapshot": True,
        }}},
    }}}

    helper(client, {name_key: "statistics", policy_key: policy})

    client.ilm.put_lifecycle.assert_called_once_with(
        name="statistics-policy", body=policy,
    )
    created = client.indices.create.call_args.kwargs
    assert created["index"] == "statistics-000001"
    assert created["aliases"] == {"statistics": {"is_write_index": True}}
    assert created["mappings"]["properties"]["statistics_version"] == {"type": "keyword"}
    assert created["settings"] == {
        "number_of_replicas": replicas,
        "index.lifecycle.name": "statistics-policy",
        "index.lifecycle.rollover_alias": "statistics",
    }
    client.indices.put_index_template.assert_called_once_with(
        name="statistics-template", index_patterns=["statistics-*"],
        template={"settings": created["settings"], "mappings": created["mappings"]},
    )
    call_names = [call[0] for call in client.mock_calls]
    assert call_names.index("ilm.put_lifecycle") < call_names.index("indices.put_index_template")
    assert call_names.index("indices.put_index_template") < call_names.index("indices.create")


@pytest.mark.unit
def test_ilm_setup_preserves_write_index_after_rollover():
    """Upgrade existing log generations once and keep the current write alias."""
    client = Mock()
    client.cluster.health.return_value = {"number_of_nodes": 2}
    client.indices.exists_alias.return_value = True
    client.indices.get_alias.return_value = {
        "statistics-000002": {"aliases": {"statistics": {"is_write_index": False}}},
        "statistics-000003": {"aliases": {"statistics": {"is_write_index": True}}},
    }
    configuration = existing_index_configuration(RUN_LOG_MAPPINGS)
    configuration["settings"]["index"]["lifecycle"] = {
        "name": "statistics-policy", "rollover_alias": "statistics",
    }
    properties = configuration["mappings"]["properties"]
    properties["version"] = properties.pop("statistics_version")
    existing_indices = {
        index: deepcopy(configuration) for index in client.indices.get_alias.return_value
    }
    client.indices.get.side_effect = lambda *, index: {index: existing_indices[index]}

    for _ in range(2):
        setup_script.create_or_validate_statistics_index(
            client, "statistics", RUN_LOG_MAPPINGS,
            {"policy": {"phases": {"hot": {"actions": {}}}}},
        )

    client.indices.create.assert_not_called()
    client.indices.put_alias.assert_not_called()
    assert client.indices.put_settings.call_args_list == [
        call(index=index, settings={"number_of_replicas": 1}) for index in existing_indices
    ]
    assert client.indices.put_index_template.call_args.kwargs["template"]["settings"]["number_of_replicas"] == 1
    assert [call.kwargs["index"] for call in client.indices.get.call_args_list] == [
        "statistics-000002", "statistics-000003",
        "statistics-000002", "statistics-000003",
    ]
    assert client.indices.put_mapping.call_args_list == [
        call(index=index, properties={"statistics_version": {"type": "keyword"}})
        for index in existing_indices
    ]
    for existing_configuration in existing_indices.values():
        assert existing_configuration["mappings"]["properties"]["version"] == {
            "type": "keyword"
        }


@pytest.mark.unit
@pytest.mark.parametrize("conflict", ["concrete_index", "missing_write_index", "orphan_index"])
def test_ilm_setup_rejects_conflicting_existing_resources(conflict):
    """Existing data is preserved when a write alias cannot be bootstrapped safely."""
    client = Mock()
    client.cluster.health.return_value = {"number_of_nodes": 1}
    client.indices.exists_alias.return_value = conflict == "missing_write_index"
    client.indices.get_alias.return_value = {
        "statistics-000001": {"aliases": {"statistics": {}}},
    }
    client.indices.exists.side_effect = lambda *, index: (
        index == "statistics" if conflict == "concrete_index"
        else index == "statistics-000001"
    )

    with pytest.raises(ConfigurationError):
        setup_script.create_or_validate_statistics_index(
            client, "statistics", RUN_LOG_MAPPINGS,
            {"policy": {"phases": {"hot": {"actions": {}}}}},
        )

    client.indices.create.assert_not_called()
    client.indices.delete.assert_not_called()


@pytest.mark.unit
def test_delete_managed_indices_resolves_all_alias_generations():
    """Elasticsearch requires concrete indices rather than an alias for deletion."""
    client = Mock()
    client.indices.exists.side_effect = lambda *, index: index == "statistics"
    client.indices.exists_alias.return_value = True
    client.indices.get_alias.return_value = {
        "statistics-000002": {}, "statistics-000003": {},
    }

    setup_script.delete_managed_indices(client, {"indices_statistics_index_name": "statistics"})

    client.indices.delete.assert_called_once_with(
        index="statistics-000002,statistics-000003",
    )


@pytest.mark.unit
@pytest.mark.parametrize(
    "base_mappings", [INDICES_STATISTICS_MAPPINGS, HOURLY_INDICES_STATISTICS_MAPPINGS]
)
def test_existing_statistics_index_gains_runtime_application_once(base_mappings):
    """Upgrade stored application mappings in place and keep setup idempotent."""
    expected = mappings_with_index_metadata(base_mappings, {})
    previous = deepcopy(expected)
    del previous["runtime"]
    client = ElasticsearchClientWithIndices(
        exists=True,
        existing_configuration=existing_index_configuration(previous),
    )

    setup_script.create_or_validate_index(client, "statistics", expected, replicas=0)
    setup_script.create_or_validate_index(client, "statistics", expected, replicas=0)

    assert client.indices.created_indices == []
    assert client.indices.mapping_updates == [
        {"index": "statistics", "runtime": expected["runtime"]}
    ]
    assert client.indices.existing_configuration["mappings"] == expected


@pytest.mark.unit
def test_setup_updates_an_existing_runtime_application():
    """Apply changed runtime behavior to existing indices without reindexing."""
    expected = mappings_with_index_metadata(HOURLY_INDICES_STATISTICS_MAPPINGS, {})
    previous = deepcopy(expected)
    previous["runtime"]["application"]["script"]["source"] = "emit('custom');"
    client = ElasticsearchClientWithIndices(
        exists=True,
        existing_configuration=existing_index_configuration(previous),
    )

    setup_script.create_or_validate_index(client, "statistics", expected, replicas=0)

    assert client.indices.mapping_updates == [
        {"index": "statistics", "runtime": expected["runtime"]}
    ]


@pytest.mark.unit
def test_create_hourly_index_uses_the_hourly_mapping_when_missing():
    """Verify setup creates a strict hourly index with the expected field types."""
    # setup (init)
    client = ElasticsearchClientWithIndices()
    config = {"indices_statistics_hourly_index_name": "custom-hourly"}

    # run
    create_hourly_indices_statistics_index(client, config)

    # destroy
    assert client.indices.checked_indices == ["custom-hourly"]
    assert client.indices.created_indices == [
        {
            "index": "custom-hourly",
            "mappings": mappings_with_index_metadata(
                HOURLY_INDICES_STATISTICS_MAPPINGS,
                config,
            ),
            "settings": {"number_of_replicas": 0},
        }
    ]
    assert HOURLY_INDICES_STATISTICS_MAPPINGS["properties"] == {
        "@timestamp": {"type": "date"},
        "statistics_version": {"type": "keyword"},
        "cluster_uuid": {"type": "keyword"},
        "index": {"type": "keyword"},
        "data_stream": {
            "properties": {
                "type": {"type": "keyword"},
                "dataset": {"type": "keyword"},
                "namespace": {"type": "keyword"},
            }
        },
        "docs_count": {"type": "long"},
        "avg_log_size_in_bytes": {"type": "double"},
    }
    assert HOURLY_INDICES_STATISTICS_MAPPINGS["runtime"]["application"]["type"] == "keyword"


@pytest.mark.unit
def test_create_hourly_index_adds_configured_metadata_mappings():
    """Verify configured regular-index metadata fields are keyword fields."""
    client = ElasticsearchClientWithIndices()
    config = {
        "indices_statistics_hourly_index_name": "custom-hourly",
        "index_metadata_name_prefix": "source_prefix",
        "index_metadata_name_application": "service",
        "index_metadata_name_ilmseqnum": "generation",
    }

    create_hourly_indices_statistics_index(client, config)

    created_mappings = client.indices.created_indices[0]["mappings"]
    for field_name in (
        "source_prefix",
        "service",
        "generation",
    ):
        assert created_mappings["properties"][field_name] == {"type": "keyword"}
    assert created_mappings["properties"]["ilm_seq_date"] == {
        "type": "date",
        "format": "yyyy.MM.dd",
    }
    assert created_mappings["properties"]["data_stream"] == {
        "properties": {
            "type": {"type": "keyword"},
            "dataset": {"type": "keyword"},
            "namespace": {"type": "keyword"},
        }
    }


@pytest.mark.unit
def test_create_primary_index_adds_all_index_metadata_mappings():
    """Verify the primary statistics index stores the same metadata as hourly."""
    client = ElasticsearchClientWithIndices()
    config = {"indices_statistics_index_name": "custom-statistics"}

    create_indices_statistics_index(client, config)

    created_mappings = client.indices.created_indices[0]["mappings"]
    for field_name in ("prefix", "application", "ilm_seq_num"):
        assert created_mappings["properties"][field_name] == {"type": "keyword"}
    assert created_mappings["properties"]["ilm_seq_date"] == {
        "type": "date",
        "format": "yyyy.MM.dd",
    }
    assert created_mappings["properties"]["data_stream"] == {
        "properties": {
            "type": {"type": "keyword"},
            "dataset": {"type": "keyword"},
            "namespace": {"type": "keyword"},
        }
    }


@pytest.mark.unit
def test_create_hourly_index_accepts_an_existing_matching_configuration():
    """Verify a matching existing hourly index is left unchanged."""
    client = ElasticsearchClientWithIndices(
        exists=True,
        existing_configuration=existing_index_configuration(
            mappings_with_index_metadata(
                HOURLY_INDICES_STATISTICS_MAPPINGS,
                {"indices_statistics_hourly_index_name": "custom-hourly"},
            )
        ),
    )
    config = {"indices_statistics_hourly_index_name": "custom-hourly"}

    create_hourly_indices_statistics_index(client, config)

    assert client.indices.created_indices == []
    assert client.indices.fetched_indices == ["custom-hourly"]


@pytest.mark.unit
def test_create_hourly_index_adds_new_mapping_fields_to_an_existing_index():
    """Verify safe additive mapping changes support upgrading an hourly index."""
    previous_mapping = deepcopy(HOURLY_INDICES_STATISTICS_MAPPINGS)
    previous_mapping.pop("runtime")
    previous_mapping["properties"] = {
        name: mapping
        for name, mapping in HOURLY_INDICES_STATISTICS_MAPPINGS["properties"].items()
        if name not in {"data_stream", "cluster_uuid"}
    }
    client = ElasticsearchClientWithIndices(
        exists=True,
        existing_configuration=existing_index_configuration(previous_mapping),
    )

    create_hourly_indices_statistics_index(
        client,
        {"indices_statistics_hourly_index_name": "custom-hourly"},
    )

    assert client.indices.created_indices == []
    assert client.indices.mapping_updates == [
        {
            "index": "custom-hourly",
            "runtime": mappings_with_index_metadata(
                HOURLY_INDICES_STATISTICS_MAPPINGS, {}
            )["runtime"],
            "properties": {
                "cluster_uuid": {"type": "keyword"},
                "data_stream": {
                    "properties": {
                        "type": {"type": "keyword"},
                        "dataset": {"type": "keyword"},
                        "namespace": {"type": "keyword"},
                    }
                },
                "prefix": {"type": "keyword"},
                "application": {"type": "keyword"},
                "ilm_seq_num": {"type": "keyword"},
                "ilm_seq_date": {"type": "date", "format": "yyyy.MM.dd"},
            },
        }
    ]


@pytest.mark.unit
def test_create_hourly_index_adds_configured_metadata_fields_to_an_existing_index():
    """Verify setup upgrades an hourly index with metadata fields safely."""
    client = ElasticsearchClientWithIndices(
        exists=True,
        existing_configuration=existing_index_configuration(
            HOURLY_INDICES_STATISTICS_MAPPINGS
        ),
    )

    create_hourly_indices_statistics_index(
        client,
        {
            "indices_statistics_hourly_index_name": "custom-hourly",
            "index_metadata_name_prefix": "source_prefix",
            "index_metadata_name_application": "service",
            "index_metadata_name_ilmseqnum": "generation",
            "index_metadata_name_ilmseqdate": "generation_date",
        },
    )

    assert client.indices.mapping_updates == [
        {
            "index": "custom-hourly",
            "runtime": mappings_with_index_metadata(
                HOURLY_INDICES_STATISTICS_MAPPINGS,
                {"index_metadata_name_application": "service"},
            )["runtime"],
            "properties": {
                "source_prefix": {"type": "keyword"},
                "service": {"type": "keyword"},
                "generation": {"type": "keyword"},
                "generation_date": {"type": "date", "format": "yyyy.MM.dd"},
            },
        }
    ]


@pytest.mark.unit
def test_create_snapshot_statistics_index_uses_the_configured_name():
    """Verify setup creates the snapshot-statistics index when it is absent."""
    # setup (init)
    client = ElasticsearchClientWithIndices()
    config = {"snapshot_statistics_index_name": "custom-snapshot-statistics"}

    # run
    create_snapshot_statistics_index(client, config)

    # destroy
    assert client.indices.checked_indices == ["custom-snapshot-statistics"]
    assert client.indices.created_indices == [
        {
            "index": "custom-snapshot-statistics",
            "mappings": SNAPSHOT_STATISTICS_MAPPINGS,
            "settings": {"number_of_replicas": 0},
        }
    ]
    assert SNAPSHOT_STATISTICS_MAPPINGS["properties"]["cluster_uuid"] == {
        "type": "keyword"
    }
    assert SNAPSHOT_STATISTICS_MAPPINGS["properties"]["last_seen"] == {
        "type": "date"
    }
    assert SNAPSHOT_STATISTICS_MAPPINGS["properties"]["state"] == {
        "type": "keyword"
    }
    assert SNAPSHOT_STATISTICS_MAPPINGS["properties"]["total_size_in_bytes"] == {
        "type": "long"
    }
    assert SNAPSHOT_STATISTICS_MAPPINGS["properties"]["feature_states"] == {
        "properties": {
            "feature_name": {"type": "keyword"},
            "indices": {"type": "keyword"},
        }
    }
    assert SNAPSHOT_STATISTICS_MAPPINGS["properties"]["index_details"] == {
        "type": "object",
        "enabled": False,
    }
    assert INDICES_STATISTICS_MAPPINGS["properties"]["cluster_uuid"] == {
        "type": "keyword"
    }
    assert INDICES_STATISTICS_MAPPINGS["properties"]["last_seen"] == {
        "type": "date"
    }
    assert RUN_LOG_MAPPINGS["properties"]["statistics_version"] == {"type": "keyword"}
    assert "version" not in RUN_LOG_MAPPINGS["properties"]
    assert RUN_LOG_MAPPINGS["properties"]["module"] == {"type": "keyword"}
    assert RUN_LOG_MAPPINGS["properties"]["@timestamp"] == {"type": "date"}


@pytest.mark.unit
def test_create_run_log_index_only_when_its_name_is_configured():
    """An unconfigured run log creates no resources."""
    client = Mock()
    create_indices_statistics_log_index(client, {})
    assert client.mock_calls == []


@pytest.mark.unit
def test_run_log_setup_requires_its_configured_ilm_policy():
    """Never silently create a log index without its lifecycle policy."""
    client = Mock()
    with pytest.raises(ConfigurationError, match="ELASTIC_STATISTICS_LOG_ILM_POLICY"):
        create_indices_statistics_log_index(client, {
            "indices_statistics_log": "elastic_statistics_log",
        })
    assert client.mock_calls == []


@pytest.mark.unit
def test_create_snapshot_statistics_index_accepts_existing_matching_configuration():
    """Verify a matching existing snapshot index is left unchanged."""
    # setup (init)
    client = ElasticsearchClientWithIndices(
        exists=True,
        existing_configuration=existing_index_configuration(
            SNAPSHOT_STATISTICS_MAPPINGS
        ),
    )
    config = {"snapshot_statistics_index_name": "snapshot-statistics"}

    # run and validation
    create_snapshot_statistics_index(client, config)

    # destroy
    assert client.indices.created_indices == []
    assert client.indices.fetched_indices == ["snapshot-statistics"]


@pytest.mark.unit
@pytest.mark.parametrize(("nodes", "old", "new"), [(1, "1", 0), (2, "0", 1), (3, "2", 1)])
def test_setup_synchronizes_only_replicas_on_existing_indices(nodes, old, new, caplog):
    existing = existing_index_configuration(SNAPSHOT_STATISTICS_MAPPINGS, replicas=old)
    existing["settings"]["index"]["refresh_interval"] = "30s"
    client = ElasticsearchClientWithIndices(exists=True, existing_configuration=existing)
    client.cluster.health.return_value = {"number_of_nodes": nodes}
    for _ in range(2):
        create_snapshot_statistics_index(client, {"snapshot_statistics_index_name": "snapshots"})

    client.indices.put_settings.assert_called_once_with(
        index="snapshots", settings={"number_of_replicas": new}
    )
    assert existing["settings"]["index"]["refresh_interval"] == "30s"
    assert client.indices.created_indices == []
    assert "different from current version" not in caplog.text


@pytest.mark.unit
@pytest.mark.parametrize("nodes", [0, None, -1])
def test_setup_rejects_an_invalid_node_count_before_writing(nodes):
    client = Mock()
    client.cluster.health.return_value = {"number_of_nodes": nodes}
    with pytest.raises(ConfigurationError, match="node count"):
        setup_elasticsearch(client, {"log_hourly": False})
    assert not client.indices.mock_calls


@pytest.mark.unit
def test_setup_initializes_run_log_before_other_storage(monkeypatch):
    """An early setup error can be logged through the correctly initialized alias."""
    calls = []
    statistics_client = Mock()
    statistics_client.cluster.health.return_value = {"number_of_nodes": 2}
    monkeypatch.setattr(
        setup_script, "create_indices_statistics_log_index",
        lambda client, config, *, replicas: calls.append(("run-log", client)),
    )

    def fail_primary_setup(client, config, *, replicas):
        calls.append(("primary", client))
        raise ConfigurationError("primary index configuration is invalid")

    monkeypatch.setattr(setup_script, "create_indices_statistics_index", fail_primary_setup)
    with pytest.raises(ConfigurationError, match="primary index configuration is invalid"):
        setup_elasticsearch(object(), {
            "indices_statistics_log": "statistics-runs", "log_hourly": False,
            STATISTICS_CLIENT_CONFIG_KEY: statistics_client,
        })

    assert calls == [("run-log", statistics_client), ("primary", statistics_client)]


@pytest.mark.unit
@pytest.mark.parametrize("log_hourly", [False, True])
@pytest.mark.parametrize(("nodes", "replicas"), [(1, 0), (2, 1), (7, 1)])
def test_setup_reads_storage_cluster_once_for_all_indices(log_hourly, nodes, replicas):
    source = Mock()
    storage = Mock()
    storage.cluster.health.return_value = {"number_of_nodes": nodes}
    storage.indices.exists.return_value = False
    storage.indices.exists_alias.return_value = False
    setup_elasticsearch(source, {
        STATISTICS_CLIENT_CONFIG_KEY: storage,
        "log_hourly": log_hourly,
        "indices_statistics_index_name": "primary",
        "indices_statistics_hourly_index_name": "hourly",
        "snapshot_statistics_index_name": "snapshots",
        "reindex_statistics_index_name": "reindex-history",
        "indices_statistics_log": "runs",
        "elastic_statistics_log_ilm_policy": {"policy": {"phases": {"hot": {"actions": {}}}}},
    })

    source.cluster.health.assert_not_called()
    storage.cluster.health.assert_called_once()
    expected = ["runs-000001", "primary"]
    if log_hourly:
        expected.append("hourly")
    expected.extend(["snapshots", "reindex-history"])
    created = storage.indices.create.call_args_list
    assert [c.kwargs["index"] for c in created] == expected
    assert all(c.kwargs["settings"]["number_of_replicas"] == replicas for c in created)


@pytest.mark.unit
def test_setup_kibana_creates_data_views_and_imports_dashboard_assets(monkeypatch):
    """Verify Kibana setup uses the configured names and bundled assets."""
    calls = []

    class KibanaClient:
        """Record the Kibana setup calls without sending HTTP requests."""

        def request_json(self, method, path, body=None):
            """Record requests and report every managed resource as absent."""
            calls.append(("json", method, path, body))
            if method == "POST" and path == "/api/data_views/data_view":
                return body
            if path == "/api/status":
                return {"version": {"number": "9.5.2"}}
            if method == "GET" and (
                path.startswith("/api/data_views/data_view/")
                or path.startswith("/api/saved_objects/")
            ):
                raise KibanaRequestError("Not found", status_code=404)
            if path == "/api/data_views":
                return {"data_view": []}
            return {}

        def import_saved_objects(self, asset_name, asset_contents):
            """Record the asset imported through Kibana's Saved Objects API."""
            calls.append(("import", asset_name, asset_contents))
            return {"success": True, "successCount": 2}

    monkeypatch.setattr("setup.create_kibana_client", lambda _: KibanaClient())

    setup_kibana(
        object(),
        {
            "indices_statistics_index_name": "custom-statistics",
            "indices_statistics_hourly_index_name": "custom-hourly",
            "reindex_statistics_index_name": "custom-reindex",
            "log_hourly": True,
        },
    )

    data_view_creations = [
        call for call in calls if call[0:3] == ("json", "POST", "/api/data_views/data_view")
    ]
    assert calls[0] == ("json", "GET", "/api/status", None)
    assert [call[3]["data_view"] for call in data_view_creations] == [
        expected_data_view(INDICES_DATA_VIEW_ID, "custom-statistics"),
        expected_data_view(HOURLY_DATA_VIEW_ID, "custom-hourly"),
        expected_data_view(REINDEX_DATA_VIEW_ID, "custom-reindex"),
    ]
    formats = data_view_creations[-1][3]["data_view"]["fieldFormats"]
    assert formats["progress_ratio"]["id"] == "percent"
    assert formats["target_size_in_bytes"]["id"] == "bytes"
    assert formats["duration_seconds"]["params"]["inputFormat"] == "seconds"
    imported_assets = [call for call in calls if call[0] == "import"]
    assert [call[1] for call in imported_assets] == [
        "dashboard/top_aliases_dashboard.ndjson",
        "dashboard/hourly_index_documents_dashboard.ndjson",
        "dashboard/reindex_statistics.ndjson",
    ]
    assert b"elastic-statistics-top-aliases" in imported_assets[0][2]
    assert b"elastic-statistics-hourly-index-documents" in imported_assets[1][2]


@pytest.mark.unit
@pytest.mark.parametrize("overwrite", [False, True])
def test_setup_kibana_reuses_compatible_views_and_resolves_import_references(monkeypatch, overwrite):
    """A matching index pattern can already have a Kibana-generated ID."""
    client = Mock()
    monkeypatch.setattr(setup_script, "create_kibana_client", lambda _: client)
    views = [
        {"id": f"user-{name}", "title": name, "name": "Custom name", "timeFieldName": "@timestamp"}
        for name in ("stats", "hourly")
    ]
    saved = {}

    def request(method, path, body=None):
        assert method == "GET"
        if path == "/api/status":
            return {}
        if path == "/api/data_views":
            return {"data_view": views}
        if path in saved:
            return saved[path]
        raise KibanaRequestError("Not found", status_code=404)

    def save(asset_name, contents, *, overwrite=False):
        for line in contents.splitlines():
            obj = json.loads(line)
            saved[f"/api/saved_objects/{obj['type']}/{obj['id']}"] = obj

    client.request_json.side_effect = request
    client.import_saved_objects.side_effect = save
    config = {
        "indices_statistics_index_name": "stats",
        "indices_statistics_hourly_index_name": "hourly",
        "log_hourly": True,
        "overwrite_assets": overwrite,
    }
    setup_kibana(None, config)
    setup_kibana(None, config)

    assert client.import_saved_objects.call_count == 2
    for obj in saved.values():
        if obj["type"] == "visualization":
            expected = "user-hourly" if "hourly" in obj["id"] else "user-stats"
            assert obj["references"][0]["id"] == expected
        else:
            assert all(ref["type"] == "visualization" for ref in obj["references"])
    assert INDICES_DATA_VIEW_ID.encode() in load_dashboard_asset(setup_script.TOP_ALIASES_DASHBOARD_ASSET)


@pytest.mark.unit
def test_setup_uses_id_returned_by_kibana_on_create(monkeypatch):
    client = Mock()
    monkeypatch.setattr(setup_script, "create_kibana_client", lambda _: client)

    def request(method, path, body=None):
        if path == "/api/status":
            return {}
        if path == "/api/data_views":
            return {"data_view": []}
        if method == "POST" and path == "/api/data_views/data_view":
            return {"data_view": {**body["data_view"], "id": "actual-id"}}
        if method == "POST":
            assert path == "/api/data_views/data_view/actual-id/fields"
            return {}
        raise KibanaRequestError("Not found", status_code=404)

    client.request_json.side_effect = request
    setup_kibana(None, {"indices_statistics_index_name": "stats", "log_hourly": False})
    client.import_saved_objects.assert_called_once()
    payload = client.import_saved_objects.call_args.args[1]
    assert json.loads(payload.splitlines()[0])["references"][0]["id"] == "actual-id"


@pytest.mark.unit
@pytest.mark.parametrize("conflicts", [
    [{"id": "other", "name": "stats", "title": "wrong-index", "timeFieldName": "@timestamp"}],
    [{"id": "other", "title": "stats", "timeFieldName": "other-date"}],
    [{"id": name, "title": "stats", "timeFieldName": "@timestamp"} for name in ("a", "b")],
])
def test_setup_kibana_skips_unresolved_primary_view_and_continues_hourly(monkeypatch, caplog, conflicts):
    client = Mock()
    monkeypatch.setattr(setup_script, "create_kibana_client", lambda _: client)

    def request(method, path, body=None):
        if path == "/api/status":
            return {}
        if path == "/api/data_views":
            return {"data_view": conflicts}
        if path == f"/api/data_views/data_view/{HOURLY_DATA_VIEW_ID}":
            return {"data_view": expected_data_view(HOURLY_DATA_VIEW_ID, "hourly")}
        raise KibanaRequestError("Not found", status_code=404)

    client.request_json.side_effect = request
    setup_kibana(None, {
        "indices_statistics_index_name": "stats", "indices_statistics_hourly_index_name": "hourly",
        "log_hourly": True, "overwrite_assets": True,
    })
    client.import_saved_objects.assert_called_once()
    assert client.import_saved_objects.call_args.args[0] == setup_script.HOURLY_DOCUMENTS_DASHBOARD_ASSET
    assert f"Skipping {setup_script.TOP_ALIASES_DASHBOARD_ASSET}" in caplog.text


@pytest.mark.unit
def test_setup_kibana_skips_hourly_resources_when_disabled(monkeypatch):
    """Verify Kibana setup omits the hourly data view and dashboard when disabled."""
    calls = []

    class KibanaClient:
        """Record the minimal set of Kibana calls used by this test."""

        def request_json(self, method, path, body=None):
            """Record requests and report every managed resource as absent."""
            calls.append((method, path, body))
            if method == "POST" and path == "/api/data_views/data_view":
                return body
            if path == "/api/status":
                return {"version": {"number": "9.5.2"}}
            if method == "GET" and (
                path.startswith("/api/data_views/data_view/")
                or path.startswith("/api/saved_objects/")
            ):
                raise KibanaRequestError("Not found", status_code=404)
            if path == "/api/data_views":
                return {"data_view": []}
            return {}

        def import_saved_objects(self, asset_name, _asset_contents):
            """Record an imported asset without inspecting its content."""
            calls.append(("import", asset_name, None))
            return {"success": True}

    monkeypatch.setattr("setup.create_kibana_client", lambda _: KibanaClient())

    setup_kibana(
        object(),
        {
            "indices_statistics_index_name": "custom-statistics",
            "indices_statistics_hourly_index_name": "custom-hourly",
            "log_hourly": False,
        },
    )

    data_view_creations = [
        call for call in calls if call[0:2] == ("POST", "/api/data_views/data_view")
    ]
    assert data_view_creations == [
        (
            "POST",
            "/api/data_views/data_view",
            {"data_view": expected_data_view(INDICES_DATA_VIEW_ID, "custom-statistics")},
        )
    ]
    assert ("import", "dashboard/top_aliases_dashboard.ndjson", None) in calls
    assert all(HOURLY_DATA_VIEW_ID not in call[1] for call in calls if len(call) > 1)
    assert ("import", "hourly_index_documents_dashboard.ndjson", None) not in calls


@pytest.mark.unit
def test_create_data_view_accepts_a_matching_existing_object():
    """Verify repeated setup leaves a matching Kibana data view unchanged."""
    # setup (init)
    calls = []
    expected = expected_data_view(INDICES_DATA_VIEW_ID, "indices_statistics")
    expected["fieldAttrs"] = {
        "time_range": {"customDescription": "Difference between first and last @timestamp (seconds)"}
    }

    class KibanaClient:
        """Return the previously created data view."""

        def request_json(self, method, path, body=None):
            calls.append((method, path, body))
            assert (method, path) == (
                "GET",
                f"/api/data_views/data_view/{INDICES_DATA_VIEW_ID}",
            )
            return {"data_view": expected}

    # run
    create_data_view(KibanaClient(), INDICES_DATA_VIEW_ID, "indices_statistics")

    # validation and destroy
    assert calls == [
        ("GET", f"/api/data_views/data_view/{INDICES_DATA_VIEW_ID}", None)
    ]


@pytest.mark.unit
def test_existing_data_view_updates_only_managed_formats_and_description():
    client = Mock()
    existing = expected_data_view(INDICES_DATA_VIEW_ID, "statistics")
    existing["fieldFormats"] = {"docs_count": {"id": "number"}, "mb_per_hour": {"id": "number"}}
    client.request_json.return_value = {"data_view": existing}
    create_data_view(client, INDICES_DATA_VIEW_ID, "statistics")

    path = f"/api/data_views/data_view/{INDICES_DATA_VIEW_ID}"
    assert client.request_json.call_args_list == [
        call("GET", path),
        call("POST", path, {"data_view": {"fieldFormats": {
            "docs_count": {"id": "number"},
            "pri_store_size_in_bytes": {"id": "bytes"},
            "store_size_in_bytes": {"id": "bytes"},
            "log_size_avg_in_bytes": {"id": "bytes"},
            "bytes_per_hour": {"id": "bytes"},
            "time_range": {
                "id": "duration", "params": {"inputFormat": "seconds", "outputFormat": "humanize"},
            },
        }}}),
        call("POST", f"{path}/fields", {"fields": {"time_range": {
            "customDescription": "Difference between first and last @timestamp (seconds)",
        }}}),
    ]
    assert expected_data_view(HOURLY_DATA_VIEW_ID, "hourly")["fieldFormats"] == {
        "avg_log_size_in_bytes": {"id": "bytes"}
    }


@pytest.mark.unit
def test_upgrade_hourly_dashboard_preserves_user_changes_and_is_repeatable():
    client = Mock()
    objects = {}
    for obj in parse_dashboard_asset("hourly_index_documents_dashboard.ndjson"):
        obj["attributes"]["title"] = "Custom title"
        path = f"/api/saved_objects/{obj['type']}/{obj['id']}"
        objects[path] = obj
    expected = deepcopy(objects)
    for obj in objects.values():
        attrs = obj["attributes"]
        attrs["description"] = attrs["description"].replace("in bytes", "in MB")
        if "visState" in attrs:
            attrs["visState"] = attrs["visState"].replace(
                "avg_log_size_in_bytes", "avg_log_size_in_mb"
            ).replace("Average size (bytes)", "Average size (MB)")

    def request(method, path, body=None):
        if method == "PUT":
            objects[path]["attributes"].update(body["attributes"])
        return objects[path]

    client.request_json.side_effect = request
    setup_script.upgrade_hourly_dashboard(client)
    setup_script.upgrade_hourly_dashboard(client)
    assert objects == expected
    assert sum(c.args[0] == "PUT" for c in client.request_json.call_args_list) == 2


@pytest.mark.unit
def test_create_data_view_warns_for_a_mismatched_existing_object(caplog):
    """Verify setup preserves an incompatible data view and reports a warning."""
    # setup (init)
    existing = expected_data_view(INDICES_DATA_VIEW_ID, "other-index")

    class KibanaClient:
        """Return a data view that conflicts with the requested configuration."""

        def request_json(self, _method, _path, _body=None):
            return {"data_view": existing}

    # run
    create_data_view(KibanaClient(), INDICES_DATA_VIEW_ID, "indices_statistics")

    # destroy
    assert "Data view already exists and it is different from current version" in caplog.text


@pytest.mark.unit
def test_import_dashboard_asset_accepts_matching_existing_objects():
    """Verify repeated setup validates matching dashboards without importing again."""
    # setup (init)
    saved_objects = parse_dashboard_asset("top_aliases_dashboard.ndjson")
    objects_by_path = {
        f"/api/saved_objects/{saved_object['type']}/{saved_object['id']}": {
            "attributes": saved_object["attributes"],
            "references": saved_object.get("references", []),
        }
        for saved_object in saved_objects
    }
    imported_assets = []

    class KibanaClient:
        """Return exactly the saved objects defined by the dashboard asset."""

        def request_json(self, method, path, body=None):
            assert method == "GET"
            assert body is None
            return objects_by_path[path]

        def import_saved_objects(self, asset_name, _asset_contents):
            imported_assets.append(asset_name)

    # run
    import_dashboard_asset(
        KibanaClient(),
        TOP_ALIASES_DASHBOARD_ID,
        "top_aliases_dashboard.ndjson",
    )

    # validation and destroy
    assert imported_assets == []


@pytest.mark.unit
def test_import_dashboard_asset_warns_for_a_mismatched_existing_object(caplog):
    """Verify setup preserves an incompatible dashboard and reports a warning."""
    # setup (init)
    saved_objects = parse_dashboard_asset("top_aliases_dashboard.ndjson")
    objects_by_path = {
        f"/api/saved_objects/{saved_object['type']}/{saved_object['id']}": {
            "attributes": dict(saved_object["attributes"]),
            "references": saved_object.get("references", []),
        }
        for saved_object in saved_objects
    }
    first_object_path = next(iter(objects_by_path))
    objects_by_path[first_object_path]["attributes"]["title"] = "Changed title"

    class KibanaClient:
        """Return a dashboard collection containing an incompatible object."""

        def request_json(self, method, path, body=None):
            assert method == "GET"
            assert body is None
            return objects_by_path[path]

        def import_saved_objects(self, _asset_name, _asset_contents):
            pytest.fail("Setup must not overwrite an incompatible dashboard.")

    # run
    import_dashboard_asset(
        KibanaClient(),
        TOP_ALIASES_DASHBOARD_ID,
        "top_aliases_dashboard.ndjson",
    )

    # destroy
    assert "Dashboard already exists and it is different from current version" in caplog.text


@pytest.mark.unit
def test_import_dashboard_asset_overwrites_a_mismatched_existing_object():
    """Verify asset replacement is opt-in and uses Kibana's overwrite mode."""
    saved_objects = parse_dashboard_asset("top_aliases_dashboard.ndjson")
    objects_by_path = {
        f"/api/saved_objects/{saved_object['type']}/{saved_object['id']}": {
            "attributes": dict(saved_object["attributes"]),
            "references": saved_object.get("references", []),
        }
        for saved_object in saved_objects
    }
    first_object_path = next(iter(objects_by_path))
    objects_by_path[first_object_path]["attributes"]["title"] = "Changed title"
    imported_assets = []

    class KibanaClient:
        """Return a changed object and record the requested replacement."""

        def request_json(self, method, path, body=None):
            """Return the existing saved object selected by the setup helper."""
            assert (method, body) == ("GET", None)
            return objects_by_path[path]

        def import_saved_objects(self, asset_name, _asset_contents, *, overwrite=False):
            """Record whether Kibana was instructed to replace the asset."""
            imported_assets.append((asset_name, overwrite))

    import_dashboard_asset(
        KibanaClient(),
        TOP_ALIASES_DASHBOARD_ID,
        "dashboard/top_aliases_dashboard.ndjson",
        overwrite_assets=True,
    )

    assert imported_assets == [("dashboard/top_aliases_dashboard.ndjson", True)]


@pytest.mark.unit
def test_setup_kibana_imports_future_search_and_visualization_assets(tmp_path, monkeypatch):
    """Verify archives added to the dedicated asset folders are installed as well."""
    managed_assets = tmp_path / "assets"
    for category, object_type in (("search", "search"), ("visualization", "visualization")):
        category_directory = managed_assets / category
        category_directory.mkdir(parents=True)
        (category_directory / f"{category}.ndjson").write_text(
            f'{{"type":"{object_type}","id":"managed-{category}"}}\n'
        )
    imported_assets = []

    class KibanaClient:
        """Report all managed resources as absent and record asset imports."""

        def request_json(self, method, path, body=None):
            """Return Kibana status and absence responses needed by setup."""
            if method == "POST" and path == "/api/data_views/data_view":
                return body
            if path == "/api/status":
                return {"version": {"number": "9.9.9"}}
            if method == "GET" and (
                path.startswith("/api/data_views/data_view/")
                or path.startswith("/api/saved_objects/")
            ):
                raise KibanaRequestError("Not found", status_code=404)
            if path == "/api/data_views":
                return {"data_view": []}
            return {}

        def import_saved_objects(self, asset_name, _asset_contents):
            """Record the archive Kibana would import."""
            imported_assets.append(asset_name)

    monkeypatch.setattr(setup_script, "ASSETS_DIRECTORY", managed_assets)
    monkeypatch.setattr("setup.create_kibana_client", lambda _: KibanaClient())
    monkeypatch.setattr(setup_script, "import_dashboard_asset", lambda *_args, **_kwargs: None)

    setup_kibana(
        object(),
        {
            "indices_statistics_index_name": "custom-statistics",
            "indices_statistics_hourly_index_name": "custom-hourly",
            "log_hourly": False,
        },
    )

    assert imported_assets == ["search/search.ndjson", "visualization/visualization.ndjson"]


@pytest.mark.unit
def test_backup_existing_assets_exports_saved_objects_to_versioned_directory(
    tmp_path, monkeypatch
):
    """Verify configured backups export the managed saved objects before setup."""
    managed_assets = tmp_path / "assets"
    dashboard_directory = managed_assets / "dashboard"
    dashboard_directory.mkdir(parents=True)
    (dashboard_directory / "dashboard.ndjson").write_text(
        '{"type":"dashboard","id":"managed-dashboard","attributes":{}}\n'
    )
    backup_root = tmp_path / "backup-root"
    backup_root.mkdir()
    exported_objects = []

    class KibanaClient:
        """Expose an existing managed dashboard through the Kibana API."""

        def request_json(self, method, path, body=None):
            """Return a saved object and report managed data views as absent."""
            assert body is None
            if path.startswith("/api/data_views/"):
                raise KibanaRequestError("Not found", status_code=404)
            assert (method, path) == (
                "GET",
                "/api/saved_objects/dashboard/managed-dashboard",
            )
            return {"attributes": {}}

        def export_saved_objects(self, objects):
            """Return a small exported archive for the requested saved object."""
            exported_objects.append(objects)
            return b'{"type":"dashboard","id":"managed-dashboard"}\n'

    monkeypatch.setattr(setup_script, "ASSETS_DIRECTORY", managed_assets)
    monkeypatch.setattr(setup_script, "get_application_version", lambda: "9.9.9")

    backup_directory = backup_existing_assets(
        KibanaClient(), {"backup_assets": str(backup_root)}
    )

    assert backup_directory.parent == backup_root
    timestamp, separator, version = backup_directory.name.partition(
        "_backup_before_version_"
    )
    assert separator == "_backup_before_version_"
    assert timestamp.isdigit() and len(timestamp) == 14
    assert version == "9.9.9"
    assert exported_objects == [[{"type": "dashboard", "id": "managed-dashboard"}]]
    assert (
        backup_directory / "dashboard" / "dashboard.ndjson"
    ).read_bytes() == b'{"type":"dashboard","id":"managed-dashboard"}\n'


@pytest.mark.unit
def test_delete_all_assets_removes_only_managed_objects_data_views_and_indices(
    tmp_path, monkeypatch
):
    """Verify the destructive endpoint targets only application-owned assets."""
    managed_assets = tmp_path / "assets"
    dashboard_directory = managed_assets / "dashboard"
    dashboard_directory.mkdir(parents=True)
    (dashboard_directory / "dashboard.ndjson").write_text(
        "\n".join(
            (
                '{"type":"visualization","id":"managed-visualization"}',
                '{"type":"dashboard","id":"managed-dashboard"}',
                "",
            )
        )
    )
    calls = []
    deleted_indices = []

    class KibanaClient:
        """Record the destructive calls sent by the managed-assets endpoint."""

        def request_json(self, method, path, body=None):
            """Return a status response and record all deletion requests."""
            calls.append((method, path, body))
            if path == "/api/status":
                return {"version": {"number": "9.9.9"}}
            return {}

    class StatisticsIndices:
        """Expose the index deletion API used by the destructive endpoint."""

        def exists(self, *, index):
            """Report each configured application index as present."""
            return True

        def exists_alias(self, *, name):
            """Represent the legacy plain-index setup."""
            return False

        def delete(self, *, index):
            """Record the application index selected for removal."""
            deleted_indices.append(index)

    class StatisticsClient:
        """Provide the statistics storage index API to the setup helper."""

        def __init__(self):
            """Initialize the recorded index API."""
            self.indices = StatisticsIndices()

    monkeypatch.setattr(setup_script, "ASSETS_DIRECTORY", managed_assets)
    monkeypatch.setattr("setup.create_kibana_client", lambda _: KibanaClient())
    monkeypatch.setattr(
        "setup.get_statistics_elasticsearch_client", lambda *_: StatisticsClient()
    )

    delete_all_assets(
        object(),
        {
            "backup_assets": False,
            "indices_statistics_index_name": "statistics",
            "indices_statistics_hourly_index_name": "statistics-hourly",
            "snapshot_statistics_index_name": "snapshots",
            "indices_statistics_log": "statistics-run-log",
            "reindex_statistics_index_name": "reindex-history",
        },
    )

    assert calls == [
        ("GET", "/api/status", None),
        ("DELETE", "/api/saved_objects/dashboard/managed-dashboard", None),
        ("DELETE", "/api/saved_objects/visualization/managed-visualization", None),
        ("DELETE", f"/api/data_views/data_view/{INDICES_DATA_VIEW_ID}", None),
        ("DELETE", f"/api/data_views/data_view/{HOURLY_DATA_VIEW_ID}", None),
        ("DELETE", f"/api/data_views/data_view/{REINDEX_DATA_VIEW_ID}", None),
    ]
    assert deleted_indices == [
        "statistics",
        "statistics-hourly",
        "snapshots",
        "statistics-run-log",
        "reindex-history",
    ]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("asset_name", "dashboard_id", "data_view_id", "metric_fields"),
    (
        (
            "reindex_statistics.ndjson",
            "elastic-statistics-reindex",
            REINDEX_DATA_VIEW_ID,
            {"docs_per_second", "progress_ratio", "duration_seconds", "saved_bytes"},
        ),
        (
            "top_aliases_dashboard.ndjson",
            "elastic-statistics-top-aliases",
            INDICES_DATA_VIEW_ID,
            {"docs_count"},
        ),
        (
            "hourly_index_documents_dashboard.ndjson",
            "elastic-statistics-hourly-index-documents",
            HOURLY_DATA_VIEW_ID,
            {"docs_count", "avg_log_size_in_bytes"},
        ),
    ),
)
def test_dashboard_assets_contain_a_visualization_and_dashboard(
    asset_name,
    dashboard_id,
    data_view_id,
    metric_fields,
):
    """Verify each dashboard asset has its required data view and metrics."""
    objects = [
        json.loads(line)
        for line in load_dashboard_asset(asset_name).decode("utf-8").splitlines()
    ]
    visualizations = [item for item in objects if item["type"] == "visualization"]
    dashboard = next(item for item in objects if item["type"] == "dashboard")

    assert dashboard["id"] == dashboard_id
    assert all(
        visualization["references"]
        == [
            {
                "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                "type": "index-pattern",
                "id": data_view_id,
            }
        ]
        for visualization in visualizations
    )
    fields = {
        aggregation["params"]["field"]
        for visualization in visualizations
        for aggregation in json.loads(visualization["attributes"]["visState"])["aggs"]
        if aggregation["schema"] == "metric" and aggregation["type"] != "count"
    }
    assert metric_fields.issubset(fields)


@pytest.mark.unit
def test_dashboard_panel_namespaces_preserve_reference_checks():
    dashboard = next(item for item in parse_dashboard_asset(setup_script.REINDEX_DASHBOARD_ASSET)
                     if item["type"] == "dashboard")
    existing = deepcopy(dashboard)
    panels = json.loads(existing["attributes"]["panelsJSON"])
    for panel, ref in zip(panels, existing["references"], strict=True):
        ref["name"] = f"{panel['panelIndex']}:{ref['name']}"
    expected = setup_script.saved_object_configuration(dashboard)
    assert setup_script.saved_object_configuration(existing) == expected
    existing["references"][0]["id"] = "different-visualization"
    assert setup_script.saved_object_configuration(existing) != expected


@pytest.mark.unit
def test_setup_runs_elasticsearch_before_kibana(monkeypatch):
    """Verify the full setup endpoint creates storage before Kibana resources."""
    calls = []
    monkeypatch.setattr(
        "setup.setup_elasticsearch",
        lambda *_: calls.append("elasticsearch"),
    )
    monkeypatch.setattr("setup.setup_kibana", lambda *_: calls.append("kibana"))

    setup(object(), {})

    assert calls == ["elasticsearch", "kibana"]


@pytest.mark.unit
def test_setup_main_selects_the_standalone_kibana_endpoint(monkeypatch):
    """Verify the command-line entry point selects the requested setup profile."""
    parser_calls = []
    runner_calls = []
    expected_config = {"log_hourly": False}

    class Parser:
        """Provide a minimal parsed configuration for the setup entry point."""

        def __init__(self, profile, argv):
            """Record the selected profile and command-line arguments."""
            parser_calls.append((profile, argv))

        def get_config(self):
            """Return the predefined configuration map."""
            return expected_config

    def run(method, config, **kwargs):
        """Record the setup method given to the shared runner."""
        runner_calls.append((method, config, kwargs))

    monkeypatch.setattr(setup_script, "ArgParser", Parser)
    monkeypatch.setattr(setup_script, "run_statistics_script", run)

    setup_script.main(["setup_kibana", "--log-level", "DEBUG"])

    assert parser_calls == [
        (setup_script.SETUP_ENDPOINTS["setup_kibana"][1], ["--log-level", "DEBUG"])
    ]
    assert runner_calls == [
        (
            setup_script.setup_kibana,
            expected_config,
            {"record_run": True, "run_upgrades": True, "module_name": "setup"},
        )
    ]


@pytest.mark.unit
def test_delete_all_assets_main_disables_run_logging(monkeypatch):
    """Verify deleting the log index cannot recreate a final run-log document."""
    runner_calls = []

    class Parser:
        """Provide a minimal configuration without reading the environment."""

        def __init__(self, _profile, argv):
            """Accept the arguments selected by the entry point."""

        def get_config(self):
            """Return the configuration consumed by the runner."""
            return {"indices_statistics_log": "statistics-run-log"}

    def run(method, config, **kwargs):
        """Record the runner options selected for destructive cleanup."""
        runner_calls.append((method, config, kwargs))

    monkeypatch.setattr(setup_script, "ArgParser", Parser)
    monkeypatch.setattr(setup_script, "run_statistics_script", run)

    setup_script.main(["delete_all_assets"])

    assert runner_calls == [
        (
            setup_script.delete_all_assets,
            {"indices_statistics_log": "statistics-run-log"},
            {"record_run": False, "run_upgrades": False, "module_name": "setup"},
        )
    ]
