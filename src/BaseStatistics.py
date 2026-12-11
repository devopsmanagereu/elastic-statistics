"""Shared document behavior for Elasticsearch statistics models."""

from abc import ABC
from abc import abstractmethod
from dataclasses import asdict
from dataclasses import dataclass
from datetime import UTC, datetime
import logging
from typing import Any


LOGGER = logging.getLogger(__name__)


def normalize_datetime_to_utc(value: datetime) -> datetime:
    """Return a datetime expressed in UTC, treating naive values as UTC."""
    LOGGER.debug("Running normalize_datetime_to_utc")
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def format_datetime_as_utc(value: datetime) -> str:
    """Format a datetime as a UTC ISO 8601 timestamp, preserving milliseconds."""
    LOGGER.debug("Running format_datetime_as_utc")
    utc_value = normalize_datetime_to_utc(value)
    timestamp = utc_value.strftime("%Y-%m-%dT%H:%M:%S")
    if utc_value.microsecond:
        timestamp += f".{utc_value.microsecond // 1000:03d}"
    return f"{timestamp}Z"


@dataclass(slots=True, kw_only=True)
class BaseStatistics(ABC):
    """Provide common metadata and Elasticsearch document serialization."""

    timestamp: datetime
    cluster_uuid: str
    last_update: datetime | None = None
    last_seen: datetime | None = None
    statistics_version: str | None = None

    @property
    @abstractmethod
    def document_id(self) -> str:
        """Return the stable identifier used when indexing this document."""
        LOGGER.debug("Running BaseStatistics.document_id")

    def to_document(self) -> dict[str, Any]:
        """Convert this statistics instance to an Elasticsearch document."""
        LOGGER.debug("Running BaseStatistics.to_document")
        document = {}
        for key, value in asdict(self).items():
            if value is None:
                continue
            document[key] = (
                format_datetime_as_utc(value)
                if isinstance(value, datetime)
                else value
            )
        timestamp = document.pop("timestamp", None)
        if timestamp is not None:
            document["@timestamp"] = timestamp
        return document
