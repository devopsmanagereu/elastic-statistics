"""Collect one snapshot-statistics document for every index in a snapshot."""

from datetime import UTC
from datetime import datetime
import logging
from collections.abc import Mapping
from typing import Any

from BaseStatistics import normalize_datetime_to_utc
from SnapshotStatistics import SnapshotStatistics
from action_registry import get_module_methods
from action_registry import SNAPSHOT_STATISTICS_MODULE
from arg_parser import ArgParser
from bulk_writer import bulk_write_session
from common import ensure_index_exists
from common import bulk_index_documents
from common import get_cluster_uuid
from common import get_statistics_elasticsearch_client
from common import is_name_selected
from common import load_with_scroll
from common import run_statistics_script


LOGGER = logging.getLogger(__name__)


def get_default_methods() -> tuple[str, ...]:
    """Return the methods executed when this module has no explicit selection."""
    LOGGER.debug("Running get_default_methods")
    return ("ss",)


def parse_snapshot_datetime(value: str | None) -> datetime | None:
    """Parse an Elasticsearch snapshot timestamp when it is present."""
    LOGGER.debug("Running parse_snapshot_datetime")
    if value is None:
        return None
    return normalize_datetime_to_utc(
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    )


def get_snapshot_index_details(snapshot: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Return normalized per-index details included in a snapshot API response."""
    LOGGER.debug("Running get_snapshot_index_details")
    raw_index_details = snapshot.get("index_details", {})
    if not isinstance(raw_index_details, Mapping):
        return {}
    return {
        str(index_name): dict(details)
        for index_name, details in raw_index_details.items()
        if isinstance(details, Mapping)
    }


def get_total_size_in_bytes(index_details: Mapping[str, Mapping[str, Any]]) -> int:
    """Return the logical snapshot size by summing reported index sizes."""
    LOGGER.debug("Running get_total_size_in_bytes")
    total_size = 0
    for details in index_details.values():
        try:
            total_size += int(details.get("size_in_bytes", 0))
        except (TypeError, ValueError):
            LOGGER.warning("Ignoring invalid snapshot index size: %r", details)
    return total_size


def collect_snapshot_statistics(
    es_client, config, statistics_es_client=None, existing_documents=()
) -> list[SnapshotStatistics]:
    """Collect every configured repository snapshot and bulk store seen documents."""
    LOGGER.debug("Running collect_snapshot_statistics")
    repository_names = config["s3_repository_name"]
    target_index = config["snapshot_statistics_index_name"]
    if statistics_es_client is None:
        statistics_es_client = get_statistics_elasticsearch_client(es_client, config)
    existing_targets = {
        SnapshotStatistics.from_source(item["_source"]).document_id: item["_index"]
        for item in existing_documents
    }
    collected_statistics = []
    for repository_name in repository_names:
        repository = es_client.snapshot.get_repository(name=repository_name)[repository_name]
        response = es_client.snapshot.get(
            repository=repository_name,
            snapshot="_all",
            index_details=True,
        )

        for snapshot in response["snapshots"]:
            if not is_name_selected(
                snapshot["snapshot"],
                config.get("snapshots", ("*",)),
                config.get("ignored_snapshots", ()),
            ):
                continue
            created_at = parse_snapshot_datetime(snapshot.get("start_time"))
            finished_at = parse_snapshot_datetime(snapshot.get("end_time"))
            shard_counts = snapshot.get("shards", {})
            index_details = get_snapshot_index_details(snapshot)
            statistics = SnapshotStatistics(
                timestamp=created_at or datetime.now(UTC),
                cluster_uuid=config["cluster_uuid"],
                snapshot_name=snapshot["snapshot"],
                snapshot_uuid=snapshot["uuid"],
                repository_name=repository_name,
                repository_type=repository["type"],
                repository_priority=1,
                state="active",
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
                total_size_in_bytes=get_total_size_in_bytes(index_details),
                index_details=index_details,
            )
            collected_statistics.append(statistics)

    observed_at = datetime.now(UTC)
    with bulk_write_session(statistics_es_client, config):
        for statistics in collected_statistics:
            statistics.last_seen = observed_at
            statistics.last_update = observed_at
            existing_index = existing_targets.get(statistics.document_id)
            bulk_index_documents(
                statistics_es_client,
                [(existing_index or target_index, statistics)],
                operation="update" if existing_index else "index",
            )
    return collected_statistics


def mark_missing_snapshots_as_deleted(
    statistics_es_client,
    existing_documents,
    observed_statistics,
    config=None,
) -> None:
    """Mark stored snapshots absent from this collection run as ``deleted``."""
    LOGGER.debug("Running mark_missing_snapshots_as_deleted")
    observed_document_ids = {
        statistics.document_id for statistics in observed_statistics
    }
    deleted_documents = []
    deleted_at = datetime.now(UTC)
    for document in existing_documents:
        statistics = SnapshotStatistics.from_source(document["_source"])
        if not is_name_selected(
            statistics.snapshot_name,
            (config or {}).get("snapshots", ("*",)),
            (config or {}).get("ignored_snapshots", ()),
        ):
            continue
        if (
            statistics.document_id not in observed_document_ids
            and statistics.state != "deleted"
        ):
            statistics.state = "deleted"
            statistics.last_update = deleted_at
            deleted_documents.append((document["_index"], statistics))
    with bulk_write_session(statistics_es_client, config):
        bulk_index_documents(statistics_es_client, deleted_documents, operation="update")


def run_snapshot_statistics(es_client, config) -> None:
    """Execute snapshot-statistics methods selected by the configuration."""
    LOGGER.debug("Running run_snapshot_statistics")
    target_index = config["snapshot_statistics_index_name"]
    statistics_es_client = get_statistics_elasticsearch_client(es_client, config)
    if not ensure_index_exists(statistics_es_client, target_index):
        return

    with bulk_write_session(statistics_es_client, config):
        config["cluster_uuid"] = get_cluster_uuid(es_client)

        if "ss" in get_module_methods(config, SNAPSHOT_STATISTICS_MODULE):
            LOGGER.info("Collecting snapshot statistics")
            existing_documents = load_with_scroll(
                statistics_es_client,
                config,
                target_index,
            )
            observed_statistics = collect_snapshot_statistics(
                es_client,
                config,
                statistics_es_client,
                existing_documents,
            )
            mark_missing_snapshots_as_deleted(
                statistics_es_client,
                existing_documents,
                observed_statistics,
                config,
            )


def main():
    """Run the snapshot statistics command-line program."""
    LOGGER.debug("Running main")
    config = ArgParser(ArgParser.INDICES_STATISTICS).get_config()
    run_statistics_script(
        run_snapshot_statistics,
        config,
        record_run=True,
        run_upgrades=True,
        module_name=SNAPSHOT_STATISTICS_MODULE,
    )


if __name__ == "__main__":
    main()
