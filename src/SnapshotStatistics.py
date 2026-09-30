"""Data model for a document stored in a snapshot statistics index."""

from dataclasses import dataclass, field
from datetime import datetime

from BaseStatistics import BaseStatistics


@dataclass(slots=True)
class SnapshotStatistics(BaseStatistics):
    """Store metadata and execution statistics for one Elasticsearch snapshot."""

    snapshot_name: str
    snapshot_uuid: str
    repository_name: str
    repository_type: str
    repository_priority: int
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
    feature_states: list[str] = field(default_factory=list)

    @property
    def document_id(self) -> str:
        """Return the cluster-scoped snapshot statistics document identifier."""
        return f"{self.cluster_uuid}#{self.repository_name}#{self.snapshot_name}"
