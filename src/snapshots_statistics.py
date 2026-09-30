"""Collect one snapshot-statistics document for every index in a snapshot."""

from datetime import UTC
from datetime import datetime
import logging

from SnapshotStatistics import SnapshotStatistics
from action_registry import SNAPSHOTS_STATISTICS_ACTIONS
from arg_parser import ArgParser
from common import ensure_index_exists
from common import get_cluster_uuid
from common import get_statistics_elasticsearch_client
from common import index_document
from common import run_statistics_script


LOGGER = logging.getLogger(__name__)


def get_actions() -> frozenset[str]:
    """Return the actions handled by this statistics runner."""
    return SNAPSHOTS_STATISTICS_ACTIONS


def parse_snapshot_datetime(value: str | None) -> datetime | None:
    """Parse an Elasticsearch snapshot timestamp when it is present."""
    if value is None:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def collect_snapshot_statistics(es_client, config, statistics_es_client=None) -> None:
    """Store one cluster-scoped document for every snapshot in each repository."""
    repository_names = config["s3_repository_name"]
    target_index = config["snapshot_statistics_index_name"]
    if statistics_es_client is None:
        statistics_es_client = get_statistics_elasticsearch_client(es_client, config)
    for repository_name in repository_names:
        repository = es_client.snapshot.get_repository(name=repository_name)[repository_name]
        response = es_client.snapshot.get(
            repository=repository_name,
            snapshot="_all",
        )

        for snapshot in response["snapshots"]:
            created_at = parse_snapshot_datetime(snapshot.get("start_time"))
            finished_at = parse_snapshot_datetime(snapshot.get("end_time"))
            shard_counts = snapshot.get("shards", {})
            statistics = SnapshotStatistics(
                timestamp=created_at or datetime.now(UTC),
                cluster_uuid=config["cluster_uuid"],
                last_update=datetime.now(UTC),
                snapshot_name=snapshot["snapshot"],
                snapshot_uuid=snapshot["uuid"],
                repository_name=repository_name,
                repository_type=repository["type"],
                repository_priority=1,
                es_version=snapshot.get("version"),
                es_version_id=snapshot.get("version_id"),
                created_at=created_at,
                finished_at=finished_at,
                duration_ms=snapshot.get("duration_in_millis"),
                snapshot_state=snapshot.get("state"),
                total_indices=len(snapshot["indices"]),
                total_shards=shard_counts.get("total", 0),
                successful_shards=shard_counts.get("successful", 0),
                failed_shards=shard_counts.get("failed", 0),
                include_global_state=snapshot.get("include_global_state", False),
                slm_policy=snapshot.get("policy"),
                indices=list(snapshot["indices"]),
                feature_states=snapshot.get("feature_states", []),
            )
            index_document(statistics_es_client, target_index, statistics)


def run_snapshot_statistics(es_client, config) -> None:
    """Execute snapshot-statistics actions selected by the configuration."""
    target_index = config["snapshot_statistics_index_name"]
    statistics_es_client = get_statistics_elasticsearch_client(es_client, config)
    if not ensure_index_exists(statistics_es_client, target_index):
        return

    config["cluster_uuid"] = get_cluster_uuid(es_client)

    if "ss" in config["actions"]:
        LOGGER.info("Collecting snapshot statistics")
        collect_snapshot_statistics(es_client, config, statistics_es_client)


def main():
    """Run the snapshot statistics command-line program."""
    config = ArgParser(ArgParser.INDICES_STATISTICS).get_config()
    run_statistics_script(run_snapshot_statistics, config)


if __name__ == "__main__":
    main()
