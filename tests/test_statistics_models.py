"""Unit tests for shared statistics-model behavior."""

from datetime import datetime
from datetime import timedelta
from datetime import timezone

import pytest

from bulk_test_support import BulkRecordingClient, decode_bulk, isolated_bulk_directory

from BaseStatistics import BaseStatistics
from common import get_application_version
from common import index_document
from IndexStatistics import IndexStatistics
from RunLog import RunLog
from SnapshotStatistics import SnapshotStatistics


class RecordingElasticsearchClient(BulkRecordingClient):
    """Minimal Elasticsearch client stub that captures an indexing request."""

    def __init__(self):
        """Initialize the client without a recorded request."""
        self.request = None

    def index(self, **kwargs):
        """Record the keyword arguments used for an Elasticsearch index request."""
        self.request = kwargs


@pytest.mark.unit
def test_legacy_statistics_rewrite_keeps_bytes_and_discards_obsolete_fields():
    """Read old values without restoring retired fields through custom metadata."""
    source = {
        "@timestamp": "2026-01-01T00:00:00Z",
        "cluster_uuid": "cluster-uuid",
        "index": "logs-000001",
        "timestamp_min": 1767225600000.0,
        "timestamp_max": 1767229200000.0,
        "timestamp_range_days": 1 / 24,
        "timestamp_range_hours": 1,
        "store_size_in_mb": 8192,
        "pri_store_size_in_mb": 1,
        "pri_store_size_in_bytes": 1234567,
        "log_size_avg_in_kb": 1.5,
        "mb_per_hour": 0.5,
        "docs_per_hour": 12.379,
        "custom": "keep",
    }
    statistics = IndexStatistics.from_source(source)
    assert statistics.index_metadata == {"custom": "keep"}
    document = statistics.to_document()
    assert document["time_range"] == 3600
    assert document["store_size_in_bytes"] == 8192 * 1024**2
    assert document["pri_store_size_in_bytes"] == 1234567
    assert document["log_size_avg_in_bytes"] == 1536
    assert document["bytes_per_hour"] == 524288
    assert document["docs_per_hour"] == 12.4
    assert IndexStatistics.from_source(document).to_document() == document


@pytest.mark.unit
def test_index_statistics_inherits_shared_serialization_and_identifier():
    """Verify that index statistics inherit shared metadata and document behavior."""
    timestamp = datetime(2026, 1, 1, tzinfo=timezone.utc)
    statistics = IndexStatistics(
        index="logs-000001",
        timestamp=timestamp,
        cluster_uuid="cluster-uuid",
        last_update=timestamp,
        last_seen=timestamp,
        aliases=["logs"],
        data_stream={
            "type": "logs",
            "dataset": "app",
            "namespace": "default",
        },
    )

    assert isinstance(statistics, BaseStatistics)
    assert statistics.document_id == "cluster-uuid#logs-000001"
    assert statistics.to_document()["@timestamp"] == "2026-01-01T00:00:00Z"
    assert statistics.to_document()["last_update"] == "2026-01-01T00:00:00Z"
    assert statistics.to_document()["last_seen"] == "2026-01-01T00:00:00Z"
    assert statistics.to_document()["data_stream"] == {
        "type": "logs",
        "dataset": "app",
        "namespace": "default",
    }


@pytest.mark.unit
def test_index_statistics_converts_legacy_flat_data_stream_metadata_to_an_object():
    """Verify rewrites remove obsolete top-level data-stream metadata fields."""
    statistics = IndexStatistics.from_source(
        {
            "@timestamp": "2026-01-01T00:00:00+00:00",
            "cluster_uuid": "cluster-uuid",
            "index": ".ds-logs-app-default-000001",
            "data_stream": "logs-app-default",
            "type": "logs",
            "dataset": "app",
            "namespace": "default",
        }
    )

    document = statistics.to_document()
    assert document["data_stream"] == {
        "type": "logs",
        "dataset": "app",
        "namespace": "default",
    }
    assert "type" not in document
    assert "dataset" not in document
    assert "namespace" not in document


@pytest.mark.unit
def test_index_statistics_serializes_every_datetime_as_utc_iso_8601():
    """Verify index date fields use the required UTC format with milliseconds."""
    prague_time = datetime(
        2026,
        10,
        5,
        12,
        49,
        37,
        848000,
        tzinfo=timezone(timedelta(hours=2)),
    )
    expected_utc_time = "2026-10-05T10:49:37.848Z"
    statistics = IndexStatistics(
        index="logs-000001",
        timestamp=prague_time,
        cluster_uuid="cluster-uuid",
        last_update=prague_time,
        last_seen=prague_time,
        creation_date_as_string=prague_time,
        rollover_date_as_string=prague_time,
        timestamp_min_as_string=prague_time,
        timestamp_max_as_string=prague_time,
    )

    document = statistics.to_document()

    for field_name in (
        "@timestamp",
        "last_update",
        "last_seen",
        "creation_date_as_string",
        "rollover_date_as_string",
        "timestamp_min_as_string",
        "timestamp_max_as_string",
    ):
        assert document[field_name] == expected_utc_time


@pytest.mark.unit
def test_statistics_timestamp_is_required():
    """Verify that statistics models cannot be created without a timestamp."""
    with pytest.raises(TypeError, match="timestamp"):
        IndexStatistics(index="logs-000001")


@pytest.mark.unit
def test_index_statistics_rejects_a_missing_or_empty_source_timestamp():
    """Verify that deserialized index statistics require a non-null ``@timestamp``."""
    with pytest.raises(KeyError, match="@timestamp"):
        IndexStatistics.from_source({"index": "logs-000001"})
    with pytest.raises(ValueError, match="@timestamp"):
        IndexStatistics.from_source(
            {"index": "logs-000001", "@timestamp": None}
        )


@pytest.mark.unit
def test_index_statistics_calculates_average_log_size_per_hour_in_bytes():
    """Verify the hourly-size metric uses primary storage and the time range."""
    statistics = IndexStatistics(
        index="logs-000001",
        timestamp=datetime(2026, 1, 1, tzinfo=timezone.utc),
        cluster_uuid="cluster-uuid",
        pri_store_size_in_bytes=240,
        time_range=6 * 3600,
    )

    assert statistics.avg_log_size_in_bytes == 40.0


@pytest.mark.unit
def test_index_document_supports_snapshot_statistics():
    """Verify that the shared index helper serializes snapshot statistics."""
    client = RecordingElasticsearchClient()
    statistics = SnapshotStatistics(
        timestamp=datetime(2026, 1, 1, tzinfo=timezone.utc),
        cluster_uuid="cluster-uuid",
        snapshot_name="daily-snapshot",
        snapshot_uuid="snapshot-uuid",
        repository_name="repository",
        repository_type="fs",
        repository_priority=1,
        last_update=datetime(2026, 1, 1, tzinfo=timezone.utc),
    )

    index_document(client, "snapshot-statistics", statistics)

    assert isinstance(statistics, BaseStatistics)
    assert client.request == {
        "index": "snapshot-statistics",
        "document": {
            **statistics.to_document(),
            "statistics_version": get_application_version(),
        },
        "id": "cluster-uuid#repository#daily-snapshot",
    }
    assert client.request["document"]["@timestamp"] == "2026-01-01T00:00:00Z"


@pytest.mark.unit
def test_snapshot_statistics_serializes_all_date_fields_as_utc_iso_8601():
    """Verify snapshot date fields use the common storage timestamp format."""
    prague_time = datetime(
        2026,
        10,
        5,
        12,
        49,
        37,
        848000,
        tzinfo=timezone(timedelta(hours=2)),
    )
    statistics = SnapshotStatistics(
        timestamp=prague_time,
        cluster_uuid="cluster-uuid",
        snapshot_name="daily-snapshot",
        snapshot_uuid="snapshot-uuid",
        repository_name="repository",
        repository_type="fs",
        repository_priority=1,
        last_update=prague_time,
        last_seen=prague_time,
        created_at=prague_time,
        finished_at=prague_time,
    )

    document = statistics.to_document()

    for field_name in (
        "@timestamp",
        "last_update",
        "last_seen",
        "created_at",
        "finished_at",
    ):
        assert document[field_name] == "2026-10-05T10:49:37.848Z"


@pytest.mark.unit
def test_snapshot_statistics_reads_legacy_feature_state_names():
    """Retain feature names from previously stored keyword values."""
    statistics = SnapshotStatistics.from_source({
        "@timestamp": "2026-01-01T00:00:00Z",
        "cluster_uuid": "cluster-uuid",
        "snapshot_name": "daily-snapshot",
        "snapshot_uuid": "snapshot-uuid",
        "repository_name": "repository",
        "repository_type": "fs",
        "feature_states": ["kibana"],
    })

    assert statistics.to_document()["feature_states"] == [
        {"feature_name": "kibana", "indices": []}
    ]


@pytest.mark.unit
def test_run_log_serializes_all_date_fields_as_utc_iso_8601():
    """Verify run-log timestamps use the same common storage format."""
    prague_time = datetime(
        2026,
        10,
        5,
        12,
        49,
        37,
        tzinfo=timezone(timedelta(hours=2)),
    )
    run_log = RunLog(
        timestamp=prague_time,
        started=prague_time,
        ended=prague_time,
        module="indices_statistics",
        statistics_version="0.0.0",
        result="ok",
    )

    document = run_log.to_document()

    assert document["@timestamp"] == "2026-10-05T10:49:37Z"
    assert document["started"] == "2026-10-05T10:49:37Z"
    assert document["ended"] == "2026-10-05T10:49:37Z"


@pytest.mark.unit
def test_index_statistics_no_longer_serializes_snapshot_lists_or_counts():
    """Verify index documents no longer contain deprecated snapshot fields."""
    statistics = IndexStatistics(
        index="logs-000001",
        timestamp=datetime(2026, 1, 1, tzinfo=timezone.utc),
        cluster_uuid="cluster-uuid",
    )

    document = statistics.to_document()

    assert "snapshots" not in document
    assert "snapshot_count" not in document
