"""Unit tests for the snapshot-statistics entry-point guards."""

from datetime import UTC, datetime
from unittest.mock import Mock

import pytest

from bulk_test_support import BulkRecordingClient, decode_bulk, isolated_bulk_directory

from common import STATISTICS_CLIENT_CONFIG_KEY
from common import get_application_version
from snapshots_statistics import collect_snapshot_statistics
from snapshots_statistics import mark_missing_snapshots_as_deleted
from snapshots_statistics import run_snapshot_statistics


class ElasticsearchClientWithMissingIndex:
    """Expose the index existence API needed by the snapshot entry point."""

    def __init__(self, index_exists: bool = False):
        """Initialize the stub with the configured statistics index state."""
        self.indices = self
        self.index_exists = index_exists
        self.requested_index = None

    def exists(self, *, index: str) -> bool:
        """Record the requested index and return the configured existence state."""
        self.requested_index = index
        return self.index_exists

    def info(self) -> dict:
        """Return the cluster identity used by the snapshot runner."""
        return {"cluster_uuid": "cluster-uuid"}


class ElasticsearchClientWithSnapshotResponse(BulkRecordingClient):
    """Record snapshot-statistics documents produced from a snapshot response."""

    def __init__(self):
        """Initialize the snapshot and repository API stubs."""
        self.snapshot = self
        self.requests = []
        self.snapshot_requests = []

    def get_repository(self, *, name: str) -> dict:
        """Return the configured repository metadata."""
        return {name: {"type": "fs"}}

    def get(self, *, repository: str, snapshot: str, index_details: bool) -> dict:
        """Return all snapshots in one repository and record the selector."""
        self.snapshot_requests.append(
            {
                "repository": repository,
                "snapshot": snapshot,
                "index_details": index_details,
            }
        )
        return {
            "snapshots": [
                {
                    "snapshot": f"{repository}-snapshot",
                    "uuid": "snapshot-uuid",
                    "start_time": "2026-01-01T00:00:00.000Z",
                    "end_time": "2026-01-01T00:01:00.000Z",
                    "duration_in_millis": 60_000,
                    "state": "SUCCESS",
                    "indices": ["logs-000001", "logs-000002"],
                    "feature_states": [{"feature_name": "kibana", "indices": [".kibana-000001"]}],
                    "index_details": {
                        "logs-000001": {
                            "shard_count": 1,
                            "size_in_bytes": 5969,
                            "max_segments_per_shard": 1,
                        },
                        "logs-000002": {
                            "shard_count": 1,
                            "size_in_bytes": 6024,
                            "max_segments_per_shard": 1,
                        },
                    },
                    "shards": {"total": 2, "successful": 2, "failed": 0},
                }
            ]
        }

    def index(self, **kwargs) -> None:
        """Record an index request created by snapshot collection."""
        self.requests.append(kwargs)


@pytest.mark.unit
def test_snapshot_runner_stops_when_the_statistics_index_is_missing(caplog):
    """Verify snapshot processing stops before its target index has been created."""
    # setup (init)
    client = ElasticsearchClientWithMissingIndex()
    config = {"snapshot_statistics_index_name": "snapshot_statistics"}

    # run
    run_snapshot_statistics(client, config)

    # destroy
    assert client.requested_index == "snapshot_statistics"
    assert "Run 'setup' first." in caplog.text


@pytest.mark.unit
def test_snapshot_runner_loads_the_cluster_uuid_into_the_config_map():
    """Verify snapshot processing obtains the cluster UUID before handling methods."""
    # setup (init)
    client = ElasticsearchClientWithMissingIndex(index_exists=True)
    config = {
        "snapshot_statistics_index_name": "snapshot_statistics",
        "modules": {"snapshot_statistics": ()},
    }

    # run
    run_snapshot_statistics(client, config)

    # destroy
    assert config["cluster_uuid"] == "cluster-uuid"


@pytest.mark.unit
def test_collect_snapshot_statistics_reads_all_snapshots_from_all_repositories():
    """Verify snapshot collection uses the all-snapshots selector per repository."""
    # setup (init)
    source_client = ElasticsearchClientWithSnapshotResponse()
    statistics_client = ElasticsearchClientWithSnapshotResponse()
    config = {
        "cluster_uuid": "cluster-uuid",
        "s3_repository_name": ["repository", "archive"],
        "snapshot_statistics_index_name": "snapshot-statistics",
        STATISTICS_CLIENT_CONFIG_KEY: statistics_client,
    }

    # run
    collect_snapshot_statistics(source_client, config)

    # destroy
    assert source_client.requests == []
    assert len(statistics_client.requests) == 2
    assert {request["id"] for request in statistics_client.requests} == {
        "cluster-uuid#repository#repository-snapshot",
        "cluster-uuid#archive#archive-snapshot",
    }
    assert source_client.snapshot_requests == [
        {"repository": "repository", "snapshot": "_all", "index_details": True},
        {"repository": "archive", "snapshot": "_all", "index_details": True},
    ]
    for request in statistics_client.requests:
        assert request["index"] == "snapshot-statistics"
        assert request["document"]["cluster_uuid"] == "cluster-uuid"
        assert request["document"]["statistics_version"] == get_application_version()
        assert request["document"]["indices"] == ["logs-000001", "logs-000002"]
        assert request["document"]["feature_states"] == [
            {"feature_name": "kibana", "indices": [".kibana-000001"]}
        ]
        assert request["document"]["total_size_in_bytes"] == 11993
        assert request["document"]["index_details"]["logs-000002"] == {
            "shard_count": 1,
            "size_in_bytes": 6024,
            "max_segments_per_shard": 1,
        }


@pytest.mark.unit
def test_collect_snapshot_statistics_respects_snapshot_filters():
    """Verify ignored snapshots are not written or considered observed."""
    source_client = ElasticsearchClientWithSnapshotResponse()
    statistics_client = ElasticsearchClientWithSnapshotResponse()
    config = {
        "cluster_uuid": "cluster-uuid",
        "s3_repository_name": ["repository", "archive"],
        "snapshot_statistics_index_name": "snapshot-statistics",
        "snapshots": ("*",),
        "ignored_snapshots": ("archive-*",),
        STATISTICS_CLIENT_CONFIG_KEY: statistics_client,
    }

    observed = collect_snapshot_statistics(source_client, config)

    assert [statistics.snapshot_name for statistics in observed] == [
        "repository-snapshot"
    ]
    assert [request["id"] for request in statistics_client.requests] == [
        "cluster-uuid#repository#repository-snapshot"
    ]


@pytest.mark.unit
def test_collect_snapshot_statistics_sets_last_seen_for_the_whole_bulk_request():
    """Verify snapshot observations are stored together through bulk indexing."""
    class BulkStatisticsClient:
        """Capture a snapshot bulk request and report success for every item."""

        def __init__(self):
            """Initialize without recorded bulk operations."""
            self.operations = []

        def bulk(self, *, operations):
            """Record operations and return one success response per document."""
            operations = decode_bulk(operations)
            self.operations = operations
            return {
                "errors": False,
                "items": [
                    {"index": {"status": 201}}
                    for _ in operations[::2]
                ],
            }

    source_client = ElasticsearchClientWithSnapshotResponse()
    statistics_client = BulkStatisticsClient()
    config = {
        "cluster_uuid": "cluster-uuid",
        "s3_repository_name": ["repository", "archive"],
        "snapshot_statistics_index_name": "snapshot-statistics",
    }

    observed = collect_snapshot_statistics(
        source_client,
        config,
        statistics_client,
    )

    assert len(observed) == 2
    assert all(statistics.last_seen is not None for statistics in observed)
    assert all(
        statistics.last_update == statistics.last_seen for statistics in observed
    )
    assert len(statistics_client.operations) == 4
    assert statistics_client.operations[0]["index"]["_index"] == "snapshot-statistics"


@pytest.mark.unit
def test_missing_snapshot_refreshes_last_update_and_preserves_last_seen(monkeypatch):
    """Record when the snapshot was marked deleted without advancing last_seen."""
    clock = Mock(wraps=datetime)
    clock.now.return_value = datetime(2026, 1, 4, 12, 30, tzinfo=UTC)
    monkeypatch.setattr("snapshots_statistics.datetime", clock)
    last_seen = datetime(2026, 1, 2, tzinfo=UTC)
    last_update = datetime(2026, 1, 3, tzinfo=UTC)

    class BulkStatisticsClient:
        """Capture the bulk write used to mark a snapshot as deleted."""

        def bulk(self, *, operations):
            """Store operations and report a successful deletion-state update."""
            operations = decode_bulk(operations)
            self.operations = operations
            return {"errors": False, "items": [{"index": {"status": 200}}]}

    client = BulkStatisticsClient()
    mark_missing_snapshots_as_deleted(
        client,
        [
            {
                "_index": "snapshot-statistics",
                "_source": {
                    "@timestamp": "2026-01-01T00:00:00+00:00",
                    "cluster_uuid": "cluster-uuid",
                    "snapshot_name": "daily",
                    "snapshot_uuid": "snapshot-uuid",
                    "repository_name": "repository",
                    "repository_type": "fs",
                    "repository_priority": 1,
                    "last_seen": last_seen,
                    "last_update": last_update,
                    "state": "active",
                },
            }
        ],
        [],
    )

    document = client.operations[1]["script"]["params"]["document"]
    assert document["state"] == "deleted"
    assert document["last_seen"] == "2026-01-02T00:00:00Z"
    assert document["last_update"] == "2026-01-04T12:30:00Z"


@pytest.mark.unit
@pytest.mark.parametrize(("state", "ignored"), [("active", ("logs-*",)), ("deleted", ())])
def test_missing_snapshot_skips_ignored_or_already_deleted_snapshots(state, ignored):
    """Keep ignored and already deleted snapshots unchanged across runs."""
    class BulkStatisticsClient:
        """Reject writes for skipped snapshots."""

        def bulk(self, **_kwargs):
            """Fail if a skipped snapshot is updated."""
            pytest.fail("The skipped snapshot must remain unchanged.")

    mark_missing_snapshots_as_deleted(
        BulkStatisticsClient(),
        [
            {
                "_index": "snapshot-statistics",
                "_source": {
                    "@timestamp": "2026-01-01T00:00:00+00:00",
                    "cluster_uuid": "cluster-uuid",
                    "snapshot_name": "logs-2026.10.06",
                    "snapshot_uuid": "snapshot-uuid",
                    "repository_name": "repository",
                    "repository_type": "fs",
                    "repository_priority": 1,
                    "state": state,
                },
            }
        ],
        [],
        {"snapshots": ("*",), "ignored_snapshots": ignored},
    )


@pytest.mark.unit
def test_runner_stages_new_existing_and_deleted_snapshots_before_bulk(monkeypatch):
    """Keep existing physical indices and submit only after all repositories are read."""
    source = ElasticsearchClientWithSnapshotResponse()
    source.info = lambda: {"cluster_uuid": "cluster-uuid"}
    config = {
        "s3_repository_name": ["repository", "archive"],
        "snapshot_statistics_index_name": "snapshot-statistics",
        "modules": {"snapshot_statistics": ("ss",)},
        "log_level": "DEBUG",
    }
    base = {
        "@timestamp": "2026-01-01T00:00:00Z",
        "cluster_uuid": "cluster-uuid",
        "repository_name": "repository",
        "repository_type": "fs",
        "repository_priority": 1,
        "snapshot_uuid": "snapshot-uuid",
        "state": "active",
    }
    existing = [
        {"_index": "snapshot-statistics-000001", "_source": {**base, "snapshot_name": name}}
        for name in ("repository-snapshot", "missing-snapshot")
    ]
    requests = []

    class Storage:
        def __init__(self):
            self.indices = self

        def exists(self, **kwargs):
            return True

        def bulk(self, *, operations):
            assert len(source.snapshot_requests) == 2
            lines = decode_bulk(operations)
            requests.append(lines)
            return {
                "errors": False,
                "items": [{next(iter(item)): {"status": 200}} for item in lines[::2]],
            }

    storage = Storage()
    config[STATISTICS_CLIENT_CONFIG_KEY] = storage
    monkeypatch.setattr("snapshots_statistics.load_with_scroll", lambda *args: existing)

    run_snapshot_statistics(source, config)

    assert len(requests) == 1
    deleted = requests[0][-1]["script"]["params"]["document"]
    assert deleted["state"] == "deleted"
    assert deleted["last_update"]
    assert "last_seen" not in deleted
    assert requests[0][::2] == [
        {"update": {"_index": "snapshot-statistics-000001", "_id": "cluster-uuid#repository#repository-snapshot"}},
        {"index": {"_index": "snapshot-statistics", "_id": "cluster-uuid#archive#archive-snapshot"}},
        {"update": {"_index": "snapshot-statistics-000001", "_id": "cluster-uuid#repository#missing-snapshot"}},
    ]
