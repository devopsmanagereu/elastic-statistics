"""Unit tests for the pure index-statistics helpers.

These tests intentionally have no Elasticsearch client or environment setup.
"""

from datetime import datetime, timezone
import logging
from unittest.mock import Mock, call

import pytest

from bulk_test_support import BulkRecordingClient, decode_bulk, isolated_bulk_directory
from elastic_transport import ApiResponseMeta, HttpHeaders, NodeConfig
from elasticsearch9 import exceptions

from IndexStatistics import IndexStatistics
from common import ensure_index_exists
from common import format_collection_for_report
from common import get_application_version
from common import STATISTICS_CLIENT_CONFIG_KEY, update_last_seen_and_bulk_index

from indices_statistics import (
    count_fields,
    get_aliases_for_index,
    get_data_streams_by_backing_index,
    get_indices,
    get_index_metadata,
    get_index_stats,
    get_non_deleted_indices_from_indices_statistics_index,
    is_write_index,
    log_to_hourly_index,
    parse_data_stream_backing_index_metadata,
    parse_data_stream_metadata,
    parse_regular_index_metadata,
    process_all_cluster_indices,
    process_non_deleted_indices,
    prepare_for_aliases_request,
    run_indices_statistics,
)


class ElasticsearchClientWithBulkRequest:
    """Minimal Elasticsearch client stub that records one bulk request."""

    def __init__(
        self,
        hourly_index_exists: bool = True,
        latest_hourly_timestamp: str | None = None,
    ):
        """Initialize the stub without a recorded bulk request."""
        self.bulk_body = None
        self.hourly_index_exists = hourly_index_exists
        self.latest_hourly_timestamp = latest_hourly_timestamp
        self.requested_index = None
        self.hourly_search_requests = []
        self.indices = self

    def exists(self, *, index: str) -> bool:
        """Record the hourly index check and return the configured result."""
        self.requested_index = index
        return self.hourly_index_exists

    def bulk(self, *, operations):
        """Record the bulk request body passed by the hourly logger."""
        self.bulk_body = decode_bulk(operations)
        return {
            "errors": False,
            "items": [{next(iter(item)): {"status": 200}} for item in self.bulk_body[::2]],
        }

    def search(self, **kwargs) -> dict:
        """Return the optionally configured latest hourly document."""
        self.hourly_search_requests.append(kwargs)
        hits = []
        if self.latest_hourly_timestamp is not None:
            hits.append({"_source": {"@timestamp": self.latest_hourly_timestamp}})
        return {"hits": {"hits": hits}}

    def info(self) -> dict:
        """Return the cluster identity used by the statistics runner."""
        return {"cluster_uuid": "cluster-uuid"}


class ElasticsearchClientWithDeniedIndexSettings(BulkRecordingClient):
    """Simulate a client that can write statistics but cannot read index settings."""

    def __init__(self, error):
        """Initialize the stub with the Elasticsearch error to raise."""
        self.error = error
        self.indices = self
        self.index_requests = []

    def get_settings(self, *, index: str):
        """Raise the configured error while reading the target index settings."""
        raise self.error

    def get_mapping(self, *, index: str) -> dict:
        """Return a timestamp mapping so settings lookup is attempted."""
        return {index: {"mappings": {"properties": {"@timestamp": {"type": "date"}}}}}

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
        statistics_hit("logs-000001", "deleted"),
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
def test_get_indices_respects_include_and_ignored_patterns():
    """Verify ignored index patterns remove otherwise selected CAT results."""
    class ElasticsearchClient:
        """Return representative CAT index rows for selector testing."""

        def __init__(self):
            """Expose this stub through the ``cat`` namespace."""
            self.cat = self
            self.requested_indices = None

        def indices(self, *, index, **_kwargs):
            """Record the requested include pattern and return index rows."""
            self.requested_indices = index
            assert _kwargs["bytes"] == "b"
            return [
                {
                    "index": "logs-app-000001",
                    "pri.store.size": "10",
                    "store.size": "10",
                    "docs.count": "1",
                },
                {
                    "index": "logs-debug-000001",
                    "pri.store.size": "5",
                    "store.size": "5",
                    "docs.count": "1",
                },
                {
                    "index": "metrics-host-000001",
                    "pri.store.size": "5",
                    "store.size": "5",
                    "docs.count": "1",
                },
            ]

    client = ElasticsearchClient()

    assert get_indices(client, ("logs-*",), ("logs-debug-*",)) == {
        "logs-app-000001": ("10", "10", "1"),
    }
    assert client.requested_indices == "logs-*"


@pytest.mark.unit
def test_missing_index_refreshes_last_update_and_preserves_last_seen(monkeypatch):
    """Record when the index was marked deleted without advancing last_seen."""
    clock = Mock(wraps=datetime)
    clock.now.return_value = datetime(2026, 1, 4, 12, 30, tzinfo=timezone.utc)
    monkeypatch.setattr("indices_statistics.datetime", clock)
    previous_last_seen = datetime(2026, 1, 2, tzinfo=timezone.utc)
    previous_last_update = datetime(2026, 1, 3, tzinfo=timezone.utc)

    class BulkClient:
        """Capture bulk operations used for the deleted-state transition."""

        def bulk(self, *, operations):
            """Store operations and report successful indexing."""
            operations = decode_bulk(operations)
            self.operations = operations
            return {"errors": False, "items": [{"index": {"status": 200}}]}

    client = BulkClient()
    process_non_deleted_indices(
        client,
        [
            {
                "_index": "indices_statistics",
                "_source": {
                    "@timestamp": "2026-01-01T00:00:00+00:00",
                    "cluster_uuid": "cluster-uuid",
                    "index": "logs-000001",
                    "state": "indexing_complete",
                    "statistics_version": "0.0.0",
                    "last_seen": previous_last_seen,
                    "last_update": previous_last_update,
                },
            }
        ],
        {},
        {"indices_statistics_index_name": "indices_statistics"},
    )

    document = client.operations[1]["script"]["params"]["document"]
    assert document["state"] == "deleted"
    assert document["statistics_version"] == get_application_version()
    assert document["last_seen"] == "2026-01-02T00:00:00Z"
    assert document["last_update"] == "2026-01-04T12:30:00Z"


@pytest.mark.unit
def test_process_non_deleted_indices_does_not_delete_an_ignored_index():
    """Verify ignored stored indices remain untouched when absent from a run."""
    class BulkClient:
        """Reject any write because the ignored document must stay unchanged."""

        def bulk(self, **_kwargs):
            """Fail the test if an ignored index would be written."""
            pytest.fail("An ignored index must not be updated or marked deleted.")

    process_non_deleted_indices(
        BulkClient(),
        [
            {
                "_index": "indices_statistics",
                "_source": {
                    "@timestamp": "2026-01-01T00:00:00+00:00",
                    "cluster_uuid": "cluster-uuid",
                    "index": "logs-debug-000001",
                    "state": "indexing_complete",
                },
            }
        ],
        {},
        {
            "indices_statistics_index_name": "indices_statistics",
            "indices": ("*",),
            "ignored_indices": ("logs-debug-*",),
        },
    )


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
def test_get_data_streams_by_backing_index_maps_each_backing_index():
    """Verify backing indices resolve to their containing data-stream name."""
    class ElasticsearchClient:
        """Return a representative get-data-stream response."""

        def __init__(self):
            """Expose this stub as the Elasticsearch indices client."""
            self.indices = self

        def get_data_stream(self, *, name):
            """Return two streams and their backing indices."""
            assert name == "*"
            return {
                "data_streams": [
                    {
                        "name": "logs-web-default",
                        "indices": [
                            {"index_name": ".ds-logs-web-default-2026.01.01-000001"},
                            {"index_name": ".ds-logs-web-default-2026.01.02-000002"},
                        ],
                    },
                    {
                        "name": "metrics-host-default",
                        "indices": [
                            {"index_name": ".ds-metrics-host-default-2026.01.01-000001"},
                        ],
                    },
                ]
            }

    assert get_data_streams_by_backing_index(ElasticsearchClient()) == {
        ".ds-logs-web-default-2026.01.01-000001": {
            "type": "logs",
            "dataset": "web",
            "namespace": "default",
        },
        ".ds-logs-web-default-2026.01.02-000002": {
            "type": "logs",
            "dataset": "web",
            "namespace": "default",
        },
        ".ds-metrics-host-default-2026.01.01-000001": {
            "type": "metrics",
            "dataset": "host",
            "namespace": "default",
        },
    }


@pytest.mark.unit
def test_get_data_streams_by_backing_index_skips_ignored_streams_before_parsing(
    caplog,
):
    """Verify ignored data streams cannot emit metadata parsing warnings."""
    class ElasticsearchClient:
        """Return malformed streams whose names or backing indices are ignored."""

        def __init__(self):
            """Expose this stub as the Elasticsearch indices client."""
            self.indices = self

        def get_data_stream(self, *, name):
            """Return system streams and one selected ECS-compatible stream."""
            assert name == "*"
            return {
                "data_streams": [
                    {
                        "name": ".entities.v2.metadata.security_default",
                        "indices": [
                            {
                                "index_name": ".ds-.entities.v2.metadata."
                                "security_default-2026.10.09-000001"
                            }
                        ],
                    },
                    {
                        "name": ".workflows-events",
                        "indices": [
                            {
                                "index_name": ".ds-.workflows-events-"
                                "2026.10.09-000001"
                            }
                        ],
                    },
                    {
                        "name": "logs-web-default",
                        "indices": [
                            {
                                "index_name": ".ds-logs-web-default-"
                                "2026.10.09-000001"
                            }
                        ],
                    },
                ]
            }

    assert get_data_streams_by_backing_index(
        ElasticsearchClient(),
        indices=("*",),
        ignored_indices=(".entit*", ".ds-.workflows-events-*"),
    ) == {
        ".ds-logs-web-default-2026.10.09-000001": {
            "type": "logs",
            "dataset": "web",
            "namespace": "default",
        }
    }
    assert "Cannot parse data-stream metadata" not in caplog.text


@pytest.mark.unit
def test_reappearing_index_refreshes_state_and_both_timestamps():
    """Refresh a previously deleted index even if it is empty."""
    index = "logs-app-000001"
    stored = statistics_hit(index, "deleted")
    stored["_source"]["last_update"] = "2026-01-03T00:00:00Z"
    storage = ElasticsearchClientWithBulkRequest()
    storage.search = Mock(return_value={"hits": {"total": {"value": 1}, "hits": [stored]}})
    source = Mock()
    source.indices.get_settings.return_value = {
        index: {"settings": {"index": {"creation_date": "1767225600000"}}}
    }
    source.indices.get_mapping.return_value = {index: {"mappings": {}}}
    source.ilm.explain_lifecycle.return_value = {"indices": {index: {"managed": False}}}
    source.search.return_value = {"hits": {"hits": []}}

    process_all_cluster_indices(
        source,
        storage,
        is_indices=[stored],
        cluster_indices={index: ("0", "0", "0")},
        index_aliases=[],
        config={**statistics_config(), "cluster_uuid": "cluster-uuid", "log_hourly": False},
    )

    document = storage.bulk_body[1]["script"]["params"]["document"]
    assert document["state"] == "indexing_complete"
    assert document["last_update"] == document["last_seen"]
    assert document["last_update"] != stored["_source"]["last_update"]


@pytest.mark.unit
def test_process_all_cluster_indices_enriches_existing_documents_with_data_stream():
    """Verify an existing index document gains its backing data-stream name."""
    recorded_documents = []
    existing_document = statistics_hit(
        ".ds-logs-web-default-2026.01.01-000001",
        "indexing_complete",
    )

    class SourceClient:
        """Provide index settings without triggering a full metrics refresh."""

        def __init__(self):
            """Expose this stub through the indices namespace."""
            self.indices = self

        def get_settings(self, *, index):
            """Return an unused settings response for the existing index."""
            return {index: {"settings": {"index": {}}}}

        def get_mapping(self, *, index):
            """Declare the timestamp field on the backing index."""
            return {index: {"mappings": {"properties": {"@timestamp": {"type": "date"}}}}}

    class StatisticsClient(BulkRecordingClient):
        """Return one existing document and record its enrichment write."""

        def search(self, **_kwargs):
            """Return the pre-existing statistics document by its identifier."""
            return {"hits": {"total": {"value": 1}, "hits": [existing_document]}}

        def index(self, *, index, document, id):
            """Record the enriched document written to the statistics index."""
            recorded_documents.append(
                {"index": index, "document": document, "id": id}
            )

    process_all_cluster_indices(
        SourceClient(),
        StatisticsClient(),
        is_indices=[],
        cluster_indices={
            ".ds-logs-web-default-2026.01.01-000001": ("0", "0", "0")
        },
        index_aliases=[],
        config={
            "indices_statistics_index_name": "indices_statistics",
            "cluster_uuid": "cluster-uuid",
            "log_hourly": False,
        },
        data_streams_by_backing_index={
            ".ds-logs-web-default-2026.01.01-000001": {
                "type": "logs",
                "dataset": "web",
                "namespace": "default",
            }
        },
    )

    assert len(recorded_documents) == 1
    indexed_document = recorded_documents[0]
    assert indexed_document["index"] == "indices_statistics"
    assert indexed_document["id"] == "cluster-uuid#.ds-logs-web-default-2026.01.01-000001"
    assert indexed_document["document"]["data_stream"] == {
        "type": "logs",
        "dataset": "web",
        "namespace": "default",
    }
    assert indexed_document["document"]["ilm_seq_date"] == "2026.01.01"
    assert indexed_document["document"]["ilm_seq_num"] == "000001"
    assert not {"type", "dataset", "namespace"}.intersection(
        indexed_document["document"]
    )


@pytest.mark.unit
@pytest.mark.parametrize("application_field", ["application", "service"])
@pytest.mark.parametrize("stream", [None, {}])
def test_missing_application_and_dataset_store_undefined_and_warn(
    caplog, application_field, stream
):
    metadata = get_index_metadata(
        "unparseable", stream, {"index_metadata_name_application": application_field}
    )

    assert metadata[application_field] == "undefined"
    assert "Index unparseable has neither application nor data_stream.dataset" in caplog.text
    assert "setting application to 'undefined'" in caplog.text


@pytest.mark.unit
@pytest.mark.parametrize(
    "index,stream,expected",
    [
        ("logs-checkout-000001", None, {"prefix": "logs", "application": "checkout", "ilm_seq_num": "000001"}),
        (
            "backing-index",
            {"type": "logs", "dataset": "web", "namespace": "default"},
            {},
        ),
        (
            ".ds-metrics-system.uptime-default-2026.09.18-000002",
            {"type": "metrics", "dataset": "system.uptime", "namespace": "default"},
            {"ilm_seq_date": "2026.09.18", "ilm_seq_num": "000002"},
        ),
    ],
)
def test_present_application_or_dataset_does_not_warn(caplog, index, stream, expected):
    assert get_index_metadata(index, stream, {}) == expected
    assert not caplog.records


@pytest.mark.unit
def test_parse_regular_index_metadata_keeps_hyphens_in_the_application_name():
    """Verify only the first and final index-name components are special."""
    metadata = parse_regular_index_metadata(
        "logs-orders-checkout-000042",
        {
            "index_metadata_separator": "-",
            "index_metadata_name_prefix": "prefix",
            "index_metadata_name_application": "application",
            "index_metadata_name_ilmseqnum": "ilm_seq_num",
        },
    )

    assert metadata == {
        "prefix": "logs",
        "application": "orders-checkout",
        "ilm_seq_num": "000042",
    }


@pytest.mark.unit
def test_parse_data_stream_metadata_uses_ecs_name_components():
    """Verify data-stream metadata comes from its type-dataset-namespace name."""
    assert parse_data_stream_metadata("logs-nginx.access-production") == {
        "type": "logs",
        "dataset": "nginx.access",
        "namespace": "production",
    }


@pytest.mark.unit
def test_parse_data_stream_backing_index_metadata_reads_ilm_date_and_sequence():
    """Verify a backing index supplies its data-stream ILM metadata."""
    assert parse_data_stream_backing_index_metadata(
        ".ds-metrics-system.uptime-default-2026.09.18-000002",
        {},
    ) == {
        "ilm_seq_date": "2026.09.18",
        "ilm_seq_num": "000002",
    }


@pytest.mark.unit
def test_data_stream_backing_index_metadata_uses_configured_field_names():
    """Verify data-stream ILM metadata honors configured output field names."""
    assert parse_data_stream_backing_index_metadata(
        ".ds-metrics-system.uptime-default-2026.09.18-000002",
        {
            "index_metadata_name_ilmseqdate": "generation_date",
            "index_metadata_name_ilmseqnum": "generation",
        },
    ) == {
        "generation_date": "2026.09.18",
        "generation": "000002",
    }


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
            return {index: {"mappings": {"properties": {"@timestamp": {"type": "date"}}}}}

        def search(self, **_kwargs):
            """Return no matches for the empty index."""
            return {"hits": {"hits": []}}

    class StatisticsClient(BulkRecordingClient):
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
        data_stream={
            "type": "logs",
            "dataset": "web",
            "namespace": "default",
        },
    )

    assert statistics.rollover_alias is None
    assert statistics.data_stream == {
        "type": "logs",
        "dataset": "web",
        "namespace": "default",
    }
    assert statistics.state == "indexing_complete"
    assert recorded_documents[0]["document"]["state"] == "indexing_complete"
    assert recorded_documents[0]["document"]["data_stream"] == {
        "type": "logs",
        "dataset": "web",
        "namespace": "default",
    }


@pytest.mark.unit
@pytest.mark.parametrize(
    ("is_write_index_value", "indexing_complete", "expected_rollover_date"),
    [
        ("true", "false", None),
        ("false", "true", 1767312000000),
    ],
)
def test_get_index_stats_sets_rollover_date_only_after_rollover_completes(
    is_write_index_value,
    indexing_complete,
    expected_rollover_date,
):
    """Verify the write index never receives a rollover date."""
    recorded_documents = []

    class SourceClient:
        """Provide ILM metadata and mappings for one lifecycle-managed index."""

        def __init__(self):
            """Expose one object through the required Elasticsearch namespaces."""
            self.ilm = self
            self.indices = self

        def explain_lifecycle(self, *, index):
            """Return lifecycle metadata including a post-rollover date."""
            return {
                "indices": {
                    index: {
                        "managed": True,
                        "lifecycle_date_millis": 1767312000000,
                    }
                }
            }

        def get_mapping(self, *, index):
            """Return the minimal mapping required by index collection."""
            return {index: {"mappings": {"properties": {"@timestamp": {"type": "date"}}}}}

        def search(self, **_kwargs):
            """Return no matches for the empty index."""
            return {"hits": {"hits": []}}

    class StatisticsClient(BulkRecordingClient):
        """Capture the serialized statistics document."""

        def index(self, *, index, document, id):
            """Record a document indexed by the collector."""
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
                    "lifecycle": {
                        "name": "logs-policy",
                        "rollover_alias": "logs",
                        "indexing_complete": indexing_complete,
                    },
                }
            }
        }
    }

    get_index_stats(
        SourceClient(),
        StatisticsClient(),
        statistics,
        index_aliases_object=[
            {
                "index": "logs-000001",
                "alias": "logs",
                "is_write_index": is_write_index_value,
            }
        ],
        index_settings=index_settings,
        index_stats_from_cat=("10", "10", "0"),
        is_new=True,
        config={"indices_statistics_index_name": "indices_statistics", "log_hourly": False},
    )

    assert statistics.rollover_date == expected_rollover_date
    if expected_rollover_date is None:
        assert statistics.rollover_date_as_string is None
        assert "rollover_date" not in recorded_documents[0]["document"]
    else:
        assert statistics.rollover_date_as_string == datetime(
            2026, 1, 2, tzinfo=timezone.utc
        )
        assert recorded_documents[0]["document"]["rollover_date"] == expected_rollover_date
    assert statistics.creation_date_as_string == datetime(
        2026, 1, 1, tzinfo=timezone.utc
    )
    assert statistics.last_update.tzinfo == timezone.utc
    assert statistics.last_update == statistics.last_seen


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
    """Verify index processing obtains the cluster UUID before handling methods."""
    # setup (init)
    client = ElasticsearchClientWithBulkRequest()
    config = {
        "indices_statistics_index_name": "indices_statistics",
        "indices": ("*",),
        "modules": {"indices_statistics": ()},
    }

    # run
    run_indices_statistics(client, config)

    # destroy
    assert config["cluster_uuid"] == "cluster-uuid"


@pytest.mark.unit
def test_log_to_hourly_index_writes_mapping_compatible_documents_with_timestamp_ids():
    """Verify hourly documents contain mapped fields and stable timestamp-based IDs."""
    # setup (init)
    client = ElasticsearchClientWithBulkRequest()
    statistics = IndexStatistics(
        index="logs-000001",
        timestamp=datetime(2026, 1, 1, 0, 0),
        cluster_uuid="cluster-uuid",
        pri_store_size_in_bytes=240,
        time_range=6 * 3600,
        data_stream={
            "type": "logs",
            "dataset": "web",
            "namespace": "default",
        },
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
                "_id": "cluster-uuid#logs-000001#2026-01-01T00:00:00Z",
            }
        },
        {
            "@timestamp": "2026-01-01T00:00:00Z",
            "cluster_uuid": "cluster-uuid",
            "index": "logs-000001",
            "statistics_version": get_application_version(),
            "data_stream": {
                "type": "logs",
                "dataset": "web",
                "namespace": "default",
            },
            "docs_count": 5,
            "avg_log_size_in_bytes": 40.0,
        },
        {
            "index": {
                "_index": "indices_statistics_hourly",
                "_id": "cluster-uuid#logs-000001#2026-01-01T01:00:00Z",
            }
        },
        {
            "@timestamp": "2026-01-01T01:00:00Z",
            "cluster_uuid": "cluster-uuid",
            "index": "logs-000001",
            "statistics_version": get_application_version(),
            "data_stream": {
                "type": "logs",
                "dataset": "web",
                "namespace": "default",
            },
            "docs_count": 7,
            "avg_log_size_in_bytes": 40.0,
        },
    ]


@pytest.mark.unit
def test_log_to_hourly_index_copies_regular_index_metadata():
    """Verify hourly documents retain metadata parsed for a regular index."""
    client = ElasticsearchClientWithBulkRequest()
    statistics = IndexStatistics(
        index="logs-checkout-production-000001",
        timestamp=datetime(2026, 1, 1, 0, 0),
        cluster_uuid="cluster-uuid",
        pri_store_size_in_bytes=240,
        time_range=6 * 3600,
        index_metadata={
            "prefix": "logs",
            "application": "checkout-production",
            "ilm_seq_num": "000001",
        },
    )
    hourly_result = {
        "aggregations": {
            "logs_over_time": {
                "buckets": [
                    {
                        "key_as_string": "2026-01-01T00:00:00.000Z",
                        "doc_count": 5,
                    }
                ]
            }
        }
    }
    config = {"indices_statistics_hourly_index_name": "indices_statistics_hourly"}

    log_to_hourly_index(client, statistics, hourly_result, config)

    assert client.bulk_body[1] == {
        "@timestamp": "2026-01-01T00:00:00Z",
        "cluster_uuid": "cluster-uuid",
        "index": "logs-checkout-production-000001",
        "statistics_version": get_application_version(),
        "docs_count": 5,
        "avg_log_size_in_bytes": 40.0,
        "prefix": "logs",
        "application": "checkout-production",
        "ilm_seq_num": "000001",
    }


@pytest.mark.unit
def test_log_to_hourly_index_discards_buckets_older_than_latest_stored_hour():
    """Verify hourly logging keeps the latest hour for refresh and removes older ones."""
    client = ElasticsearchClientWithBulkRequest(
        latest_hourly_timestamp="2026-01-01T01:00:00.000Z"
    )
    statistics = IndexStatistics(
        index="logs-000001",
        timestamp=datetime(2026, 1, 1, 0, 0),
        cluster_uuid="cluster-uuid",
        pri_store_size_in_bytes=240,
        time_range=6 * 3600,
    )
    hourly_result = {
        "aggregations": {
            "logs_over_time": {
                "buckets": [
                    {"key_as_string": "2026-01-01T00:00:00.000Z", "doc_count": 5},
                    {"key_as_string": "2026-01-01T01:00:00.000Z", "doc_count": 7},
                    {"key_as_string": "2026-01-01T02:00:00.000Z", "doc_count": 11},
                ]
            }
        }
    }
    config = {"indices_statistics_hourly_index_name": "indices_statistics_hourly"}

    log_to_hourly_index(client, statistics, hourly_result, config)

    assert [item["index"]["_id"] for item in client.bulk_body[::2]] == [
        "cluster-uuid#logs-000001#2026-01-01T01:00:00Z",
        "cluster-uuid#logs-000001#2026-01-01T02:00:00Z",
    ]
    assert client.hourly_search_requests == [
        {
            "index": "indices_statistics_hourly",
            "size": 1,
            "query": {
                "bool": {
                    "filter": [
                        {"term": {"cluster_uuid": "cluster-uuid"}},
                        {"term": {"index": "logs-000001"}},
                    ]
                }
            },
            "sort": [{"@timestamp": {"order": "desc"}}],
            "source": ["@timestamp"],
        }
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


@pytest.mark.unit
@pytest.mark.parametrize(
    ("mapping", "timestamp_hits"),
    [
        ({"properties": {"@timestamp": {"type": "date"}}}, [{"_id": "1"}]),
        ({"properties": {"@timestamp": {"type": "date"}}}, []),
        ({}, []),
    ],
)
def test_get_index_stats_checks_for_timestamp_values(caplog, mapping, timestamp_hits):
    """Run timestamp aggregations only when a source document matches the exists query."""
    index = "logs-app-000001"
    source = Mock()
    source.indices.get_mapping.return_value = {index: {"mappings": mapping}}
    source.ilm.explain_lifecycle.return_value = {"indices": {index: {"managed": False}}}
    source.search.side_effect = [
        {"hits": {"hits": timestamp_hits}},
        {"aggregations": {"timestamp_stats": {
            "min": 1767225600000,
            "max": 1767225600000,
            "min_as_string": "2026-01-01T00:00:00Z",
            "max_as_string": "2026-01-01T00:00:00Z",
        }}},
    ]
    statistics = IndexStatistics.from_source(statistics_hit(index, "is_write_index")["_source"])
    storage = ElasticsearchClientWithBulkRequest()

    with caplog.at_level(logging.INFO, logger="indices_statistics"):
        get_index_stats(
            source,
            storage,
            statistics,
            index_aliases_object=[],
            index_settings={index: {"settings": {"index": {"creation_date": "1767225600000"}}}},
            index_stats_from_cat=("1", "1", "1"),
            is_new=True,
            config={"indices_statistics_index_name": "indices_statistics", "log_hourly": False},
        )

    expected_calls = [call(
        index=index,
        query={"exists": {"field": "@timestamp"}},
        size=1,
        source=False,
        terminate_after=1,
        track_total_hits=False,
    )]
    if timestamp_hits:
        expected_calls.append(call(
            index=index, size=0, aggs={"timestamp_stats": {"stats": {"field": "@timestamp"}}}
        ))
        assert storage.bulk_body[1]["timestamp_min_as_string"] == "2026-01-01T00:00:00Z"
        assert storage.bulk_body[1]["timestamp_max_as_string"] == "2026-01-01T00:00:00Z"
    else:
        assert f"Index {index} has no documents with @timestamp." in caplog.messages
    document = storage.bulk_body[1]
    assert document["state"] == "indexing_complete"
    assert document["is_write_index"] is False
    assert not {"timestamp_min", "timestamp_max", "timestamp_range_hours", "timestamp_range_days"} & document.keys()
    assert document["time_range"] == document["bytes_per_hour"] == document["docs_per_hour"] == 0
    assert source.search.call_args_list == expected_calls


@pytest.mark.unit
def test_runner_defers_writes_until_all_indices_and_hourly_buckets_are_processed(monkeypatch):
    """One run shares the staging queue across status, metrics, and hourly writes."""
    import indices_statistics
    from bulk_writer import queue_document

    processed = []
    requests = []
    stored = [statistics_hit("logs-000001", "is_write_index")]
    stored[0]["_index"] = "indices-statistics-000001"

    class Source:
        def __init__(self):
            self.cat = self
            self.indices = self

        def info(self):
            return {"cluster_uuid": "cluster-uuid"}

        def aliases(self, **kwargs):
            return []

        def get_settings(self, *, index):
            return {}

        def get_mapping(self, *, index):
            return {index: {"mappings": {"properties": {"@timestamp": {"type": "date"}}}}}

    class Storage:
        def __init__(self):
            self.indices = self

        def exists(self, **kwargs):
            return True

        def search(self, *, query, **kwargs):
            hits = stored if query["ids"]["values"] == ["cluster-uuid#logs-000001"] else []
            return {"hits": {"total": {"value": len(hits)}, "hits": hits}}

        def bulk(self, *, operations):
            assert processed == ["logs-000001", "logs-000002"]
            lines = decode_bulk(operations)
            requests.append(lines)
            return {
                "errors": False,
                "items": [{next(iter(item)): {"status": 200}} for item in lines[::2]],
            }

    def collect_metrics(
        source, storage, statistics, aliases, settings, counts, is_new, config, target,
        data_stream,
    ):
        # Collection callbacks append both metrics and hourly writes to the same run.
        processed.append(statistics.index)
        update_last_seen_and_bulk_index(
            storage, [(target, statistics)], operation="index" if is_new else "update"
        )
        queue_document(storage, "hourly", {"index": statistics.index}, statistics.index)
        assert requests == []

    monkeypatch.setattr(indices_statistics, "get_index_stats", collect_metrics)
    monkeypatch.setattr(indices_statistics, "load_with_scroll", lambda *args: stored)
    monkeypatch.setattr(indices_statistics, "get_indices", lambda *args: {
        "logs-000001": ("1", "1", "1"), "logs-000002": ("1", "1", "1")
    })
    monkeypatch.setattr(indices_statistics, "get_data_streams_by_backing_index", lambda *args: {})
    run_indices_statistics(Source(), {
        "indices_statistics_index_name": "indices-statistics",
        "modules": {"indices_statistics": ("is",)},
        STATISTICS_CLIENT_CONFIG_KEY: Storage(),
    })

    assert len(requests) == 1
    assert requests[0][::2] == [
        {"update": {"_index": "indices-statistics-000001", "_id": "cluster-uuid#logs-000001"}},
        {"update": {"_index": "indices-statistics-000001", "_id": "cluster-uuid#logs-000001"}},
        {"index": {"_index": "hourly", "_id": "logs-000001"}},
        {"index": {"_index": "indices-statistics", "_id": "cluster-uuid#logs-000002"}},
        {"index": {"_index": "hourly", "_id": "logs-000002"}},
    ]


@pytest.mark.unit
def test_get_index_stats_uses_exact_bytes_and_rounds_only_the_document_rate():
    index = "logs-app-000001"
    source = Mock()
    source.indices.get_mapping.return_value = {index: {"mappings": {}}}
    source.ilm.explain_lifecycle.return_value = {"indices": {index: {"managed": False}}}
    source.search.side_effect = [
        {"hits": {"hits": [{"_id": "1"}]}},
        {"aggregations": {"timestamp_stats": {
            "min": 1767225600000, "max": 1767236400000,
            "min_as_string": "2026-01-01T00:00:00Z", "max_as_string": "2026-01-01T03:00:00Z",
        }}},
    ]
    storage = ElasticsearchClientWithBulkRequest()
    get_index_stats(
        source, storage, IndexStatistics.from_source(statistics_hit(index, "indexing_complete")["_source"]),
        index_aliases_object=[{"index": index, "alias": "logs-app", "is_write_index": "true"}],
        index_settings={index: {"settings": {"index": {"creation_date": "1767225600000"}}}},
        index_stats_from_cat=("1001", "2002", "5"), is_new=True,
        config={"indices_statistics_index_name": "statistics", "log_hourly": False},
    )
    document = storage.bulk_body[1]
    assert document["state"] == "is_write_index"
    assert document["is_write_index"] is True
    assert document["time_range"] == 10800
    assert document["docs_per_hour"] == 1.7
    assert document["pri_store_size_in_bytes"] == 1001
    assert document["store_size_in_bytes"] == 2002
    assert document["bytes_per_hour"] == 1001 / 3
    assert document["log_size_avg_in_bytes"] == 1001 / 5
