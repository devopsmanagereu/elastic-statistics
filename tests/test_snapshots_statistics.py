"""Unit tests for the snapshot-statistics entry-point guards."""

import pytest

from common import STATISTICS_CLIENT_CONFIG_KEY
from snapshots_statistics import collect_snapshot_statistics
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


class ElasticsearchClientWithSnapshotResponse:
    """Record snapshot-statistics documents produced from a snapshot response."""

    def __init__(self):
        """Initialize the snapshot and repository API stubs."""
        self.snapshot = self
        self.requests = []
        self.snapshot_requests = []

    def get_repository(self, *, name: str) -> dict:
        """Return the configured repository metadata."""
        return {name: {"type": "fs"}}

    def get(self, *, repository: str, snapshot: str) -> dict:
        """Return all snapshots in one repository and record the selector."""
        self.snapshot_requests.append(
            {"repository": repository, "snapshot": snapshot}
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
    """Verify snapshot processing obtains the cluster UUID before handling actions."""
    # setup (init)
    client = ElasticsearchClientWithMissingIndex(index_exists=True)
    config = {"snapshot_statistics_index_name": "snapshot_statistics", "actions": []}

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
        {"repository": "repository", "snapshot": "_all"},
        {"repository": "archive", "snapshot": "_all"},
    ]
    for request in statistics_client.requests:
        assert request["index"] == "snapshot-statistics"
        assert request["document"]["cluster_uuid"] == "cluster-uuid"
        assert request["document"]["indices"] == ["logs-000001", "logs-000002"]
