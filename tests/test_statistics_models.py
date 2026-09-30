"""Unit tests for shared statistics-model behavior."""

from datetime import datetime
from datetime import timezone

import pytest

from BaseStatistics import BaseStatistics
from common import index_document
from IndexStatistics import IndexStatistics
from SnapshotStatistics import SnapshotStatistics


class RecordingElasticsearchClient:
    """Minimal Elasticsearch client stub that captures an indexing request."""

    def __init__(self):
        """Initialize the client without a recorded request."""
        self.request = None

    def index(self, **kwargs):
        """Record the keyword arguments used for an Elasticsearch index request."""
        self.request = kwargs


@pytest.mark.unit
def test_index_statistics_inherits_shared_serialization_and_identifier():
    """Verify that index statistics inherit shared metadata and document behavior."""
    timestamp = datetime(2026, 1, 1, tzinfo=timezone.utc)
    statistics = IndexStatistics(
        index="logs-000001",
        timestamp=timestamp,
        cluster_uuid="cluster-uuid",
        last_update=timestamp,
        aliases=["logs"],
    )

    assert isinstance(statistics, BaseStatistics)
    assert statistics.document_id == "cluster-uuid#logs-000001"
    assert statistics.to_document()["@timestamp"] == timestamp
    assert statistics.to_document()["last_update"] == timestamp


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
def test_index_statistics_calculates_average_log_size_per_hour_in_mb():
    """Verify the hourly-size metric uses primary storage and the time range."""
    statistics = IndexStatistics(
        index="logs-000001",
        timestamp=datetime(2026, 1, 1, tzinfo=timezone.utc),
        cluster_uuid="cluster-uuid",
        pri_store_size_in_mb=240,
        timestamp_range_hours=6,
    )

    assert statistics.avg_log_size_in_mb == 40.0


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
        "document": statistics.to_document(),
        "id": "cluster-uuid#repository#daily-snapshot",
    }
    assert client.request["document"]["@timestamp"] == datetime(
        2026, 1, 1, tzinfo=timezone.utc
    )
