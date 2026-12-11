"""Data model for a document stored in a snapshot statistics index."""

from dataclasses import dataclass, field
from datetime import datetime
import logging
from typing import Any, Mapping, TypedDict

from BaseStatistics import BaseStatistics
from BaseStatistics import normalize_datetime_to_utc


LOGGER = logging.getLogger(__name__)


class SnapshotFeatureState(TypedDict):
    """A snapshotted feature and the indices that belong to it."""

    feature_name: str
    indices: list[str]


def _parse_datetime(value: Any) -> datetime | None:
    """Convert an Elasticsearch date value to a UTC ``datetime``."""
    LOGGER.debug("Running _parse_datetime")
    if value is None:
        return None
    parsed_value = (
        value
        if isinstance(value, datetime)
        else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    )
    return normalize_datetime_to_utc(parsed_value)


@dataclass(slots=True)
class SnapshotStatistics(BaseStatistics):
    """Store metadata and execution statistics for one Elasticsearch snapshot."""

    snapshot_name: str
    snapshot_uuid: str
    repository_name: str
    repository_type: str
    repository_priority: int
    state: str | None = None
    es_version: str | None = None
    es_version_id: int | None = None
    created_at: datetime | None = None
    finished_at: datetime | None = None
    duration_ms: int | None = None
    snapshot_state: str | None = None
    total_indices: int = 0
    total_shards: int = 0
    successful_shards: int = 0
    failed_shards: int = 0
    include_global_state: bool = False
    slm_policy: str | None = None
    indices: list[str] = field(default_factory=list)
    feature_states: list[SnapshotFeatureState] = field(default_factory=list)
    total_size_in_bytes: int = 0
    index_details: dict[str, dict[str, Any]] = field(default_factory=dict)

    @property
    def document_id(self) -> str:
        """Return the cluster-scoped snapshot statistics document identifier."""
        LOGGER.debug("Running SnapshotStatistics.document_id")
        return f"{self.cluster_uuid}#{self.repository_name}#{self.snapshot_name}"

    @classmethod
    def from_source(cls, source: Mapping[str, Any]) -> "SnapshotStatistics":
        """Create a snapshot-statistics instance from an Elasticsearch source."""
        LOGGER.debug("Running SnapshotStatistics.from_source")
        timestamp = _parse_datetime(source.get("@timestamp"))
        if timestamp is None:
            raise ValueError("Snapshot statistics documents require a non-null @timestamp.")
        return cls(
            timestamp=timestamp,
            cluster_uuid=str(source["cluster_uuid"]),
            statistics_version=source.get("statistics_version"),
            last_update=_parse_datetime(source.get("last_update")),
            last_seen=_parse_datetime(source.get("last_seen")),
            snapshot_name=str(source["snapshot_name"]),
            snapshot_uuid=str(source["snapshot_uuid"]),
            repository_name=str(source["repository_name"]),
            repository_type=str(source["repository_type"]),
            repository_priority=int(source.get("repository_priority", 1)),
            state=source.get("state"),
            es_version=source.get("es_version"),
            es_version_id=source.get("es_version_id"),
            created_at=_parse_datetime(source.get("created_at")),
            finished_at=_parse_datetime(source.get("finished_at")),
            duration_ms=source.get("duration_ms"),
            snapshot_state=source.get("snapshot_state"),
            total_indices=int(source.get("total_indices", 0)),
            total_shards=int(source.get("total_shards", 0)),
            successful_shards=int(source.get("successful_shards", 0)),
            failed_shards=int(source.get("failed_shards", 0)),
            include_global_state=bool(source.get("include_global_state", False)),
            slm_policy=source.get("slm_policy"),
            indices=list(source.get("indices", [])),
            feature_states=[
                {"feature_name": state, "indices": []} if isinstance(state, str) else state
                for state in source.get("feature_states") or []
            ],
            total_size_in_bytes=int(source.get("total_size_in_bytes", 0)),
            index_details={
                str(index_name): dict(details)
                for index_name, details in source.get("index_details", {}).items()
                if isinstance(details, Mapping)
            }
            if isinstance(source.get("index_details"), Mapping)
            else {},
        )
