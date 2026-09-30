"""Unit tests for the pure index-statistics helpers.

These tests intentionally have no Elasticsearch client or environment setup.
"""

from datetime import datetime, timezone

import pytest
from elastic_transport import ApiResponseMeta, HttpHeaders, NodeConfig
from elasticsearch9 import exceptions

from IndexStatistics import IndexStatistics
from common import ensure_index_exists
from common import format_collection_for_report

from indices_statistics import (
    count_fields,
    get_aliases_for_index,
    get_index_stats,
    get_non_deleted_indices_from_indices_statistics_index,
    is_write_index,
    log_to_hourly_index,
    process_all_cluster_indices,
    prepare_for_aliases_request,
    run_indices_statistics,
)


class ElasticsearchClientWithBulkRequest:
    """Minimal Elasticsearch client stub that records one bulk request."""

    def __init__(self, hourly_index_exists: bool = True):
        """Initialize the stub without a recorded bulk request."""
        self.bulk_body = None
        self.hourly_index_exists = hourly_index_exists
        self.requested_index = None
        self.indices = self

    def exists(self, *, index: str) -> bool:
        """Record the hourly index check and return the configured result."""
        self.requested_index = index
        return self.hourly_index_exists

    def bulk(self, *, body: list[dict]) -> None:
        """Record the bulk request body passed by the hourly logger."""
        self.bulk_body = body

    def info(self) -> dict:
        """Return the cluster identity used by the statistics runner."""
        return {"cluster_uuid": "cluster-uuid"}


class ElasticsearchClientWithDeniedIndexSettings:
    """Simulate a client that can write statistics but cannot read index settings."""

    def __init__(self, error):
        """Initialize the stub with the Elasticsearch error to raise."""
        self.error = error
        self.indices = self
        self.index_requests = []

    def get_settings(self, *, index: str):
        """Raise the configured error while reading the target index settings."""
        raise self.error

    def search(self, **_kwargs) -> dict:
        """Return an empty statistics-index search response."""
        return {"hits": {"total": {"value": 0}, "hits": []}}

    def index(self, *, index: str, document: dict, id: str) -> None:
        """Record the statistics document produced for the denied target index."""
        self.index_requests.append(
            {"index": index, "document": document, "id": id}
        )


def statistics_hit(index: str, state: str) -> dict:
    """Build the smallest Elasticsearch hit needed by the helper functions."""
    return {
        "_index": "indices_statistics",
        "_source": {
            "@timestamp": "2026-01-01T00:00:00+00:00",
            "cluster_uuid": "cluster-uuid",
            "index": index,
            "state": state,
        },
    }


def statistics_config(index_name: str = "indices_statistics") -> dict:
    """Build the minimal configuration required by prerequisite checks."""
    return {"indices_statistics_index_name": index_name}


@pytest.mark.unit
def test_get_non_deleted_indices_keeps_active_states():
    """Verify that active states are retained while deleted indices are excluded."""
    # setup (init)
    hits = [
        statistics_hit("logs-000001", "deleted_from_cluster"),
        statistics_hit("logs-000002", "indexing_complete"),
        statistics_hit("logs-000003", "is_write_index"),
    ]

    # run
    result = get_non_deleted_indices_from_indices_statistics_index(hits)

    # destroy
    assert [item["_source"]["index"] for item in result] == [
        "logs-000002",
        "logs-000003",
    ]


@pytest.mark.unit
def test_get_aliases_for_index_returns_the_aliases_for_one_index():
    """Verify that aliases are selected for the requested index only."""
    # setup (init)
    aliases = [
        {"index": "logs-000001", "alias": "logs", "is_write_index": "true"},
        {"index": "other-000001", "alias": "other", "is_write_index": "true"},
    ]

    # run
    result = get_aliases_for_index("logs-000001", aliases)

    # destroy
    assert result == ["logs"]


@pytest.mark.unit
def test_get_aliases_for_index_returns_an_empty_list_when_no_alias_exists():
    """Verify indices without aliases do not interrupt statistics collection."""
    # setup (init)
    aliases = [{"index": "logs-000001", "alias": "logs", "is_write_index": "true"}]

    # run
    result = get_aliases_for_index("indices_statistics", aliases)

    # destroy
    assert result == []


@pytest.mark.unit
def test_is_write_index_identifies_the_write_index():
    """Verify that the designated write index is identified."""
    # setup (init)
    aliases = [
        {"index": "logs-000001", "alias": "logs", "is_write_index": "false"},
        {"index": "logs-000002", "alias": "logs", "is_write_index": "true"},
    ]

    # run
    result = is_write_index("logs-000002", aliases)

    # destroy
    assert result == "true"


@pytest.mark.unit
def test_get_index_stats_allows_an_ilm_policy_without_a_rollover_alias():
    """Verify an ILM-managed index is collected when no rollover alias is set."""
    recorded_documents = []

    class SourceClient:
        """Provide the ILM and mapping responses required by index collection."""

        def __init__(self):
            """Expose one object as both the ILM and indices clients."""
            self.ilm = self
            self.indices = self

        def explain_lifecycle(self, *, index):
            """Return a managed index without an optional lifecycle date."""
            return {"indices": {index: {"managed": True}}}

        def get_mapping(self, *, index):
            """Return a minimal mapping for the requested index."""
            return {index: {"mappings": {"properties": {}}}}

    class StatisticsClient:
        """Capture the final statistics document written by the collector."""

        def index(self, *, index, document, id):
            """Record one indexing request."""
            recorded_documents.append(
                {"index": index, "document": document, "id": id}
            )

    statistics = IndexStatistics(
        index="logs-000001",
        timestamp=datetime(2026, 1, 1, tzinfo=timezone.utc),
        cluster_uuid="cluster-uuid",
    )
    index_settings = {
        "logs-000001": {
            "settings": {
                "index": {
                    "creation_date": "1767225600000",
                    "lifecycle": {"name": "logs-policy"},
                }
            }
        }
    }

    get_index_stats(
        SourceClient(),
        StatisticsClient(),
        statistics,
        index_aliases_object=[],
        index_settings=index_settings,
        index_stats_from_cat=("10", "10", "0"),
        is_new=True,
        config={"indices_statistics_index_name": "indices_statistics", "log_hourly": False},
    )

    assert statistics.rollover_alias is None
    assert statistics.state == "indexing_complete"
    assert recorded_documents[0]["document"]["state"] == "indexing_complete"


@pytest.mark.unit
@pytest.mark.parametrize(
    ("index", "expected"),
    [
        ("logs-*", "logs"),
        ("logs-000005", "logs"),
        ("logs", "logs"),
    ],
)
def test_prepare_for_aliases_request_normalizes_index_names(index, expected):
    """Verify that wildcard and numbered index names become alias prefixes."""
    # setup (init)

    # run
    result = prepare_for_aliases_request(index)

    # destroy
    assert result == expected


@pytest.mark.unit
def test_count_fields_includes_nested_properties_and_multi_fields():
    """Verify that recursive counting includes nested and multi-fields."""
    # setup (init)
    properties = {
        "message": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
        "host": {"properties": {"name": {"type": "keyword"}}},
    }

    # run
    result = count_fields(properties)

    # destroy
    assert result == 4


@pytest.mark.unit
def test_statistics_index_prerequisite_accepts_existing_index_or_alias():
    """Verify that processing proceeds when the statistics index exists."""
    # setup (init)
    config = statistics_config("custom-statistics")
    client = ElasticsearchClientWithBulkRequest()

    # run
    result = ensure_index_exists(client, config["indices_statistics_index_name"])

    # destroy
    assert result is True
    assert client.requested_index == "custom-statistics"


@pytest.mark.unit
def test_statistics_index_prerequisite_explains_how_to_initialize(caplog):
    """Verify that a missing statistics index produces setup guidance."""
    # setup (init)
    client = ElasticsearchClientWithBulkRequest(hourly_index_exists=False)

    # run
    config = statistics_config()
    result = ensure_index_exists(client, config["indices_statistics_index_name"])

    # destroy
    assert result is False
    assert "Run 'setup' first." in caplog.text


@pytest.mark.unit
def test_run_indices_statistics_stops_before_processing_when_prerequisite_is_missing(caplog):
    """Verify that no processing occurs when the statistics index is absent."""
    # setup (init)
    client = ElasticsearchClientWithBulkRequest(hourly_index_exists=False)

    # run
    run_indices_statistics(client, statistics_config())

    # destroy
    assert client.requested_index == "indices_statistics"
    assert "Run 'setup' first." in caplog.text


@pytest.mark.unit
def test_run_indices_statistics_loads_the_cluster_uuid_into_the_config_map():
    """Verify index processing obtains the cluster UUID before handling actions."""
    # setup (init)
    client = ElasticsearchClientWithBulkRequest()
    config = {
        "indices_statistics_index_name": "indices_statistics",
        "index": "*",
        "actions": [],
    }

    # run
    run_indices_statistics(client, config)

    # destroy
    assert config["cluster_uuid"] == "cluster-uuid"


@pytest.mark.unit
def test_log_to_hourly_index_writes_mapping_compatible_documents_with_hour_ids():
    """Verify hourly documents contain only mapped fields and use counter-based IDs."""
    # setup (init)
    client = ElasticsearchClientWithBulkRequest()
    statistics = IndexStatistics(
        index="logs-000001",
        timestamp=datetime(2026, 1, 1, 0, 0),
        cluster_uuid="cluster-uuid",
        pri_store_size_in_mb=240,
        timestamp_range_hours=6,
    )
    hourly_result = {
        "aggregations": {
            "logs_over_time": {
                "buckets": [
                    {
                        "key_as_string": "2026-01-01T00:00:00.000Z",
                        "doc_count": 5,
                    },
                    {
                        "key_as_string": "2026-01-01T01:00:00.000Z",
                        "doc_count": 7,
                    },
                ]
            }
        }
    }
    config = {"indices_statistics_hourly_index_name": "indices_statistics_hourly"}

    # run
    log_to_hourly_index(client, statistics, hourly_result, config)

    # destroy
    assert client.bulk_body == [
        {
            "index": {
                "_index": "indices_statistics_hourly",
                "_id": "logs-000001#0",
            }
        },
        {
            "@timestamp": datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc),
            "index_name": "logs-000001",
            "docs_count": 5,
            "avg_log_size_in_mb": 40.0,
        },
        {
            "index": {
                "_index": "indices_statistics_hourly",
                "_id": "logs-000001#1",
            }
        },
        {
            "@timestamp": datetime(2026, 1, 1, 1, 0, tzinfo=timezone.utc),
            "index_name": "logs-000001",
            "docs_count": 7,
            "avg_log_size_in_mb": 40.0,
        },
    ]


@pytest.mark.unit
def test_log_to_hourly_index_does_not_write_when_the_hourly_index_is_missing(caplog):
    """Verify hourly logging stops before bulk indexing when setup was not run."""
    # setup (init)
    client = ElasticsearchClientWithBulkRequest(hourly_index_exists=False)
    statistics = IndexStatistics(
        index="logs-000001",
        timestamp=datetime(2026, 1, 1, 0, 0),
        cluster_uuid="cluster-uuid",
    )
    hourly_result = {"aggregations": {"logs_over_time": {"buckets": []}}}
    config = {"indices_statistics_hourly_index_name": "indices_statistics_hourly"}

    # run
    log_to_hourly_index(client, statistics, hourly_result, config)

    # destroy
    assert client.requested_index == "indices_statistics_hourly"
    assert client.bulk_body is None
    assert "Run 'setup' first." in caplog.text


@pytest.mark.unit
def test_process_all_cluster_indices_records_api_errors_in_the_statistics_document():
    """Verify inaccessible indices are persisted with an error state and details."""
    # setup (init)
    error_message = "Data stream is reserved for system operations"
    api_error = exceptions.BadRequestError(
        error_message,
        ApiResponseMeta(
            status=400,
            http_version="1.1",
            headers=HttpHeaders(),
            duration=0.0,
            node=NodeConfig("https", "localhost", 9200),
        ),
        {"error": {"reason": error_message}},
    )
    source_client = ElasticsearchClientWithDeniedIndexSettings(api_error)
    statistics_client = ElasticsearchClientWithDeniedIndexSettings(api_error)
    config = {
        "indices_statistics_index_name": "indices_statistics",
        "cluster_uuid": "cluster-uuid",
        "log_hourly": False,
    }

    # run
    process_all_cluster_indices(
        source_client,
        statistics_client,
        is_indices=[],
        cluster_indices={".kibana_change_history-000001": ("0", "0", "1")},
        index_aliases=[],
        config=config,
    )

    # destroy
    assert source_client.index_requests == []
    assert len(statistics_client.index_requests) == 1
    indexed_document = statistics_client.index_requests[0]
    assert indexed_document["index"] == "indices_statistics"
    assert indexed_document["id"] == "cluster-uuid#.kibana_change_history-000001"
    assert indexed_document["document"]["state"] == "error"
    assert indexed_document["document"]["state_details"] == [str(api_error)]
