"""Unit tests for the Elasticsearch resource setup helpers."""

import json

import pytest

import setup as setup_script
from common import ConfigurationError
from common import KibanaRequestError
from common import STATISTICS_CLIENT_CONFIG_KEY
from setup import (
    HOURLY_INDICES_STATISTICS_MAPPINGS,
    HOURLY_DATA_VIEW_ID,
    INDICES_STATISTICS_MAPPINGS,
    INDICES_DATA_VIEW_ID,
    TOP_ALIASES_DASHBOARD_ID,
    SINGLE_NODE_INDEX_SETTINGS,
    SNAPSHOT_STATISTICS_MAPPINGS,
    create_hourly_indices_statistics_index,
    create_snapshot_statistics_index,
    create_data_view,
    expected_data_view,
    import_dashboard_asset,
    load_dashboard_asset,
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


class ElasticsearchClientWithIndices:
    """Expose an indices API stub compatible with the setup helper."""

    def __init__(self, exists: bool = False, existing_configuration=None):
        """Initialize the client with a recording indices API stub."""
        self.indices = IndicesClient(
            exists=exists,
            existing_configuration=existing_configuration,
        )


def existing_index_configuration(mappings, replicas="0"):
    """Build the portion of a retrieved index response controlled by setup."""
    return {
        "mappings": mappings,
        "settings": {"index": {"number_of_replicas": replicas}},
    }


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
            "mappings": HOURLY_INDICES_STATISTICS_MAPPINGS,
            "settings": SINGLE_NODE_INDEX_SETTINGS,
        }
    ]
    assert HOURLY_INDICES_STATISTICS_MAPPINGS == {
        "dynamic": "strict",
        "properties": {
            "@timestamp": {"type": "date"},
            "index_name": {"type": "keyword"},
            "docs_count": {"type": "long"},
            "avg_log_size_in_mb": {"type": "double"},
        },
    }


@pytest.mark.unit
def test_create_hourly_index_accepts_an_existing_matching_configuration():
    """Verify a matching existing hourly index is left unchanged."""
    client = ElasticsearchClientWithIndices(
        exists=True,
        existing_configuration=existing_index_configuration(
            HOURLY_INDICES_STATISTICS_MAPPINGS
        ),
    )
    config = {"indices_statistics_hourly_index_name": "custom-hourly"}

    create_hourly_indices_statistics_index(client, config)

    assert client.indices.created_indices == []
    assert client.indices.fetched_indices == ["custom-hourly"]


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
            "settings": SINGLE_NODE_INDEX_SETTINGS,
        }
    ]
    assert SNAPSHOT_STATISTICS_MAPPINGS["properties"]["cluster_uuid"] == {
        "type": "keyword"
    }
    assert INDICES_STATISTICS_MAPPINGS["properties"]["cluster_uuid"] == {
        "type": "keyword"
    }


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
def test_existing_index_with_different_settings_fails_without_modifying_it():
    """Verify setup rejects an existing index whose managed setting differs."""
    # setup (init)
    client = ElasticsearchClientWithIndices(
        exists=True,
        existing_configuration=existing_index_configuration(
            HOURLY_INDICES_STATISTICS_MAPPINGS,
            replicas="1",
        ),
    )

    # run and validation
    with pytest.raises(ConfigurationError, match="number_of_replicas"):
        create_hourly_indices_statistics_index(
            client,
            {"indices_statistics_hourly_index_name": "custom-hourly"},
        )

    # destroy
    assert client.indices.created_indices == []


@pytest.mark.unit
@pytest.mark.parametrize("log_hourly", [False, True])
def test_setup_elasticsearch_creates_hourly_index_only_when_enabled(
    monkeypatch,
    log_hourly,
):
    """Verify the hourly setup helper runs only when hourly logging is enabled."""
    # setup (init)
    called_helpers = []
    source_client = object()
    statistics_client = object()
    monkeypatch.setattr(
        "setup.create_indices_statistics_index",
        lambda client, _: called_helpers.append(("statistics", client)),
    )
    monkeypatch.setattr(
        "setup.create_hourly_indices_statistics_index",
        lambda client, _: called_helpers.append(("hourly", client)),
    )
    monkeypatch.setattr(
        "setup.create_snapshot_statistics_index",
        lambda client, _: called_helpers.append(("snapshot-statistics", client)),
    )
    # run
    setup_elasticsearch(
        source_client,
        {
            "log_hourly": log_hourly,
            STATISTICS_CLIENT_CONFIG_KEY: statistics_client,
        },
    )

    # destroy
    expected_helpers = ["statistics", "snapshot-statistics"]
    if log_hourly:
        expected_helpers.insert(1, "hourly")
    assert called_helpers == [
        (helper_name, statistics_client) for helper_name in expected_helpers
    ]


@pytest.mark.unit
def test_setup_kibana_creates_data_views_and_imports_both_dashboard_assets(monkeypatch):
    """Verify Kibana setup uses the configured names and both bundled assets."""
    calls = []

    class KibanaClient:
        """Record the Kibana setup calls without sending HTTP requests."""

        def request_json(self, method, path, body=None):
            """Record requests and report every managed resource as absent."""
            calls.append(("json", method, path, body))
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
    ]
    imported_assets = [call for call in calls if call[0] == "import"]
    assert [call[1] for call in imported_assets] == [
        "top_aliases_dashboard.ndjson",
        "hourly_index_documents_dashboard.ndjson",
    ]
    assert b"elastic-statistics-top-aliases" in imported_assets[0][2]
    assert b"elastic-statistics-hourly-index-documents" in imported_assets[1][2]


@pytest.mark.unit
def test_setup_kibana_skips_hourly_resources_when_disabled(monkeypatch):
    """Verify Kibana setup omits the hourly data view and dashboard when disabled."""
    calls = []

    class KibanaClient:
        """Record the minimal set of Kibana calls used by this test."""

        def request_json(self, method, path, body=None):
            """Record requests and report every managed resource as absent."""
            calls.append((method, path, body))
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
    assert ("import", "top_aliases_dashboard.ndjson", None) in calls
    assert all(HOURLY_DATA_VIEW_ID not in call[1] for call in calls if len(call) > 1)
    assert ("import", "hourly_index_documents_dashboard.ndjson", None) not in calls


@pytest.mark.unit
def test_create_data_view_accepts_a_matching_existing_object():
    """Verify repeated setup leaves a matching Kibana data view unchanged."""
    # setup (init)
    calls = []
    expected = expected_data_view(INDICES_DATA_VIEW_ID, "indices_statistics")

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
def test_create_data_view_rejects_a_mismatched_existing_object():
    """Verify setup fails instead of overwriting an incompatible data view."""
    # setup (init)
    existing = expected_data_view(INDICES_DATA_VIEW_ID, "other-index")

    class KibanaClient:
        """Return a data view that conflicts with the requested configuration."""

        def request_json(self, _method, _path, _body=None):
            return {"data_view": existing}

    # run and validation
    with pytest.raises(ConfigurationError, match="Existing Kibana data view"):
        create_data_view(KibanaClient(), INDICES_DATA_VIEW_ID, "indices_statistics")

    # destroy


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
def test_import_dashboard_asset_rejects_a_mismatched_existing_object():
    """Verify setup fails instead of overwriting an incompatible dashboard."""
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

    # run and validation
    with pytest.raises(ConfigurationError, match="Existing Kibana saved object"):
        import_dashboard_asset(
            KibanaClient(),
            TOP_ALIASES_DASHBOARD_ID,
            "top_aliases_dashboard.ndjson",
        )

    # destroy


@pytest.mark.unit
@pytest.mark.parametrize(
    ("asset_name", "dashboard_id", "data_view_id", "metric_fields"),
    (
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
            {"docs_count", "avg_log_size_in_mb"},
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
        if aggregation["schema"] == "metric"
    }
    assert metric_fields.issubset(fields)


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

    def run(method, config):
        """Record the setup method given to the shared runner."""
        runner_calls.append((method, config))

    monkeypatch.setattr(setup_script, "ArgParser", Parser)
    monkeypatch.setattr(setup_script, "run_statistics_script", run)

    setup_script.main(["setup_kibana", "--log-level", "DEBUG"])

    assert parser_calls == [
        (setup_script.SETUP_ENDPOINTS["setup_kibana"][1], ["--log-level", "DEBUG"])
    ]
    assert runner_calls == [
        (setup_script.setup_kibana, expected_config)
    ]
