"""Data model for a document stored in the ``indices_statistics`` index."""

from dataclasses import dataclass, field
from datetime import datetime
import logging
from typing import Any, Mapping

from BaseStatistics import BaseStatistics
from BaseStatistics import normalize_datetime_to_utc


LOGGER = logging.getLogger(__name__)

# CAT returned whole binary megabytes before 0.18.0.
LEGACY_SIZE_FIELDS = {
    "pri_store_size_in_mb": ("pri_store_size_in_bytes", 1024**2),
    "store_size_in_mb": ("store_size_in_bytes", 1024**2),
    "log_size_avg_in_kb": ("log_size_avg_in_bytes", 1024),
    "mb_per_hour": ("bytes_per_hour", 1024**2),
}
LEGACY_HOURLY_SIZE_FIELDS = {"avg_log_size_in_mb": ("avg_log_size_in_bytes", 1024**2)}
REMOVED_TIMESTAMP_FIELDS = (
    "timestamp_min", "timestamp_max", "timestamp_range_hours", "timestamp_range_days",
)

INDEX_STATISTICS_DOCUMENT_FIELDS = frozenset(
    {
        *LEGACY_SIZE_FIELDS,
        *REMOVED_TIMESTAMP_FIELDS,
        "@timestamp",
        "cluster_uuid",
        "statistics_version",
        "last_update",
        "last_seen",
        "index",
        "data_stream",
        "state",
        "state_details",
        "rollover_alias",
        "alias",
        "aliases",
        "alias_found",
        "creation_date",
        "creation_date_as_string",
        "rollover_date",
        "rollover_date_as_string",
        "timestamp_min_as_string",
        "timestamp_max_as_string",
        "docs_count",
        "store_size_in_bytes",
        "pri_store_size_in_bytes",
        "fields_count",
        "is_write_index",
        "time_range",
        "docs_per_hour",
        "bytes_per_hour",
        "log_size_avg_in_bytes",
        "rename_pattern",
        "rename_replacement",
        # Data-stream metadata used to be written as top-level fields. It now
        # belongs only inside the ECS-compatible ``data_stream`` object.
        "type",
        "dataset",
        "namespace",
        # These legacy fields are deliberately ignored during deserialization.
        # They used to be written by index statistics but are no longer part of
        # the document contract, so the next write removes them from the source.
        "snapshots",
        "latest_snapshot",
        "snapshot_count",
    }
)


def _parse_datetime(value: Any) -> datetime | None:
    """Convert an Elasticsearch ISO date value to ``datetime``."""
    LOGGER.debug("Running _parse_datetime")
    if value is None:
        return value
    parsed_value = (
        value
        if isinstance(value, datetime)
        else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    )
    return normalize_datetime_to_utc(parsed_value)


def _as_int(value: Any, default: int | None = None) -> int | None:
    """Convert an Elasticsearch response value to an integer."""
    LOGGER.debug("Running _as_int")
    return default if value is None else int(value)


def _as_float(value: Any, default: float | None = None) -> float | None:
    """Convert an Elasticsearch response value to a floating-point number."""
    LOGGER.debug("Running _as_float")
    return default if value is None else float(value)


def _parse_data_stream(value: Any) -> dict[str, str] | None:
    """Normalize current and legacy data-stream values to the ECS object form."""
    LOGGER.debug("Running _parse_data_stream")
    if isinstance(value, Mapping):
        fields = {
            field_name: value.get(field_name)
            for field_name in ("type", "dataset", "namespace")
        }
        if all(
            isinstance(field_value, str) and field_value
            for field_value in fields.values()
        ):
            return fields
        return None
    if isinstance(value, str):
        parts = value.split("-")
        if len(parts) == 3 and all(parts):
            return dict(zip(("type", "dataset", "namespace"), parts))
    return None


@dataclass(slots=True)
class IndexStatistics(BaseStatistics):
    """Store statistics and lifecycle metadata for one Elasticsearch index.

    The class is the data contract between application logic and documents in
    ``indices_statistics``. ``from_source`` and ``to_document`` translate
    field names between Python and Elasticsearch.
    """

    # Identity and lifecycle
    index: str
    data_stream: dict[str, str] | None = None
    index_metadata: dict[str, str] = field(default_factory=dict, repr=False)
    state: str | None = None
    state_details: list[str] = field(default_factory=list)
    rollover_alias: str | None = None
    aliases: list[str] = field(default_factory=list)
    creation_date: int | None = None
    creation_date_as_string: datetime | None = None
    rollover_date: int | None = None
    rollover_date_as_string: datetime | None = None

    # Index data
    timestamp_min_as_string: datetime | None = None
    timestamp_max_as_string: datetime | None = None
    docs_count: int = 0
    store_size_in_bytes: int = 0
    pri_store_size_in_bytes: int = 0
    fields_count: int = 0
    is_write_index: bool = False

    # Calculated statistics
    time_range: float = 0
    docs_per_hour: float = 0
    bytes_per_hour: float = 0
    log_size_avg_in_bytes: float = 0

    # Restore information
    rename_pattern: str | None = None
    rename_replacement: str | None = None
    latest_snapshot: str | None = None

    @property
    def avg_log_size_in_bytes(self) -> float:
        """Return primary bytes per hour over the measured time range."""
        if self.time_range <= 0:
            return 0.0
        return self.pri_store_size_in_bytes / (self.time_range / 3600)

    @property
    def document_id(self) -> str:
        """Return the cluster-scoped index statistics document identifier."""
        LOGGER.debug("Running IndexStatistics.document_id")
        return f"{self.cluster_uuid}#{self.index}"

    @classmethod
    def from_source(cls, source: Mapping[str, Any]) -> "IndexStatistics":
        """Create an instance from an Elasticsearch ``_source`` document."""
        LOGGER.debug("Running IndexStatistics.from_source")
        # Older hits can still be read during a rolling migration.
        if not LEGACY_SIZE_FIELDS.keys().isdisjoint(source):
            source = dict(source)
            for old, (new, factor) in LEGACY_SIZE_FIELDS.items():
                if source.get(new) is None and source.get(old) is not None:
                    source[new] = float(source[old]) * factor
        time_range = source.get("time_range")
        if (
            time_range is None
            and source.get("timestamp_min") is not None
            and source.get("timestamp_max") is not None
        ):
            time_range = (float(source["timestamp_max"]) - float(source["timestamp_min"])) / 1000
        aliases = source.get("alias", source.get("aliases", [])) or []
        timestamp = _parse_datetime(source["@timestamp"])
        if timestamp is None:
            raise ValueError("Index statistics documents require a non-null @timestamp.")
        return cls(
            index=source["index"],
            timestamp=timestamp,
            cluster_uuid=source["cluster_uuid"],
            statistics_version=source.get("statistics_version"),
            data_stream=_parse_data_stream(source.get("data_stream")),
            index_metadata={
                field_name: field_value
                for field_name, field_value in source.items()
                if field_name not in INDEX_STATISTICS_DOCUMENT_FIELDS
            },
            state=source.get("state"),
            state_details=list(source.get("state_details", [])),
            rollover_alias=source.get("rollover_alias"),
            aliases=list(aliases),
            creation_date=_as_int(source.get("creation_date")),
            creation_date_as_string=_parse_datetime(source.get("creation_date_as_string")),
            rollover_date=_as_int(source.get("rollover_date")),
            rollover_date_as_string=_parse_datetime(source.get("rollover_date_as_string")),
            last_update=_parse_datetime(source.get("last_update")),
            last_seen=_parse_datetime(source.get("last_seen")),
            timestamp_min_as_string=_parse_datetime(source.get("timestamp_min_as_string")),
            timestamp_max_as_string=_parse_datetime(source.get("timestamp_max_as_string")),
            docs_count=_as_int(source.get("docs_count"), 0),
            store_size_in_bytes=_as_int(source.get("store_size_in_bytes"), 0),
            pri_store_size_in_bytes=_as_int(source.get("pri_store_size_in_bytes"), 0),
            fields_count=_as_int(source.get("fields_count"), 0),
            is_write_index=bool(source.get("is_write_index", False)),
            time_range=_as_float(time_range, 0),
            docs_per_hour=_as_float(source.get("docs_per_hour"), 0),
            bytes_per_hour=_as_float(source.get("bytes_per_hour"), 0),
            log_size_avg_in_bytes=_as_float(source.get("log_size_avg_in_bytes"), 0),
            rename_pattern=source.get("rename_pattern"),
            rename_replacement=source.get("rename_replacement"),
            latest_snapshot=source.get("latest_snapshot"),
        )

    def to_document(self) -> dict[str, Any]:
        """Convert this instance to a document ready for Elasticsearch indexing."""
        LOGGER.debug("Running IndexStatistics.to_document")
        # Python 3.12 needs explicit super arguments for a dataclass with slots.
        document = super(IndexStatistics, self).to_document()
        document["docs_per_hour"] = round(self.docs_per_hour, 1)
        document.update(document.pop("index_metadata", {}))
        document["alias"] = document.pop("aliases", [])
        document["alias_found"] = bool(document["alias"])
        return document
