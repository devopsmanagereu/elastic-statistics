"""Data model for a document stored in the ``indices_statistics`` index."""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Mapping

from BaseStatistics import BaseStatistics


def _parse_datetime(value: Any) -> datetime | None:
    """Convert an Elasticsearch ISO date value to ``datetime``."""
    if value is None or isinstance(value, datetime):
        return value
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _as_int(value: Any, default: int | None = None) -> int | None:
    """Convert an Elasticsearch response value to an integer."""
    return default if value is None else int(value)


def _as_float(value: Any, default: float | None = None) -> float | None:
    """Convert an Elasticsearch response value to a floating-point number."""
    return default if value is None else float(value)


@dataclass(slots=True)
class IndexStatistics(BaseStatistics):
    """Store statistics and lifecycle metadata for one Elasticsearch index.

    The class is the data contract between application logic and documents in
    ``indices_statistics``. ``from_source`` and ``to_document`` translate
    field names between Python and Elasticsearch.
    """

    # Identity and lifecycle
    index: str
    state: str | None = None
    state_details: list[str] = field(default_factory=list)
    rollover_alias: str | None = None
    aliases: list[str] = field(default_factory=list)
    creation_date: int | None = None
    creation_date_as_string: datetime | None = None
    rollover_date: int | None = None
    rollover_date_as_string: datetime | None = None

    # Index data
    timestamp_min: float | None = None
    timestamp_min_as_string: datetime | None = None
    timestamp_max: float | None = None
    timestamp_max_as_string: datetime | None = None
    docs_count: int = 0
    store_size_in_mb: int = 0
    pri_store_size_in_mb: int = 0
    fields_count: int = 0
    is_write_index: bool = False

    # Calculated statistics
    time_range: float = 0
    timestamp_range_hours: float = 0
    timestamp_range_days: float = 0
    docs_per_hour: float = 0
    mb_per_hour: float = 0
    log_size_avg_in_kb: float = 0

    # Restore and snapshot information
    rename_pattern: str | None = None
    rename_replacement: str | None = None
    snapshots: list[str] = field(default_factory=list)
    latest_snapshot: str | None = None
    snapshot_count: int = 0

    @property
    def avg_log_size_in_mb(self) -> float:
        """Return the primary index size averaged across its timestamp range."""
        if self.timestamp_range_hours <= 0:
            return 0.0
        return self.pri_store_size_in_mb / self.timestamp_range_hours

    @property
    def document_id(self) -> str:
        """Return the cluster-scoped index statistics document identifier."""
        return f"{self.cluster_uuid}#{self.index}"

    @classmethod
    def from_source(cls, source: Mapping[str, Any]) -> "IndexStatistics":
        """Create an instance from an Elasticsearch ``_source`` document."""
        aliases = source.get("alias", source.get("aliases", [])) or []
        snapshots = source.get("snapshots", []) or []
        timestamp = _parse_datetime(source["@timestamp"])
        if timestamp is None:
            raise ValueError("Index statistics documents require a non-null @timestamp.")
        return cls(
            index=source["index"],
            timestamp=timestamp,
            cluster_uuid=source["cluster_uuid"],
            state=source.get("state"),
            state_details=list(source.get("state_details", [])),
            rollover_alias=source.get("rollover_alias"),
            aliases=list(aliases),
            creation_date=_as_int(source.get("creation_date")),
            creation_date_as_string=_parse_datetime(source.get("creation_date_as_string")),
            rollover_date=_as_int(source.get("rollover_date")),
            rollover_date_as_string=_parse_datetime(source.get("rollover_date_as_string")),
            last_update=_parse_datetime(source.get("last_update")),
            timestamp_min=_as_float(source.get("timestamp_min")),
            timestamp_min_as_string=_parse_datetime(source.get("timestamp_min_as_string")),
            timestamp_max=_as_float(source.get("timestamp_max")),
            timestamp_max_as_string=_parse_datetime(source.get("timestamp_max_as_string")),
            docs_count=_as_int(source.get("docs_count"), 0),
            store_size_in_mb=_as_int(source.get("store_size_in_mb"), 0),
            pri_store_size_in_mb=_as_int(source.get("pri_store_size_in_mb"), 0),
            fields_count=_as_int(source.get("fields_count"), 0),
            is_write_index=bool(source.get("is_write_index", False)),
            time_range=_as_float(source.get("time_range"), 0),
            timestamp_range_hours=_as_float(source.get("timestamp_range_hours"), 0),
            timestamp_range_days=_as_float(source.get("timestamp_range_days"), 0),
            docs_per_hour=_as_float(source.get("docs_per_hour"), 0),
            mb_per_hour=_as_float(source.get("mb_per_hour"), 0),
            log_size_avg_in_kb=_as_float(source.get("log_size_avg_in_kb"), 0),
            rename_pattern=source.get("rename_pattern"),
            rename_replacement=source.get("rename_replacement"),
            snapshots=list(snapshots),
            latest_snapshot=source.get("latest_snapshot"),
            snapshot_count=_as_int(source.get("snapshot_count"), len(snapshots)),
        )

    def to_document(self) -> dict[str, Any]:
        """Convert this instance to a document ready for Elasticsearch indexing."""
        document = super().to_document()
        document["alias"] = document.pop("aliases", [])
        document["alias_found"] = bool(document["alias"])
        return document
