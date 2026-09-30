"""Shared document behavior for Elasticsearch statistics models."""

from abc import ABC
from abc import abstractmethod
from dataclasses import asdict
from dataclasses import dataclass
from datetime import datetime
from typing import Any


@dataclass(slots=True, kw_only=True)
class BaseStatistics(ABC):
    """Provide common metadata and Elasticsearch document serialization."""

    timestamp: datetime
    cluster_uuid: str
    last_update: datetime | None = None

    @property
    @abstractmethod
    def document_id(self) -> str:
        """Return the stable identifier used when indexing this document."""

    def to_document(self) -> dict[str, Any]:
        """Convert this statistics instance to an Elasticsearch document."""
        document = {
            key: value
            for key, value in asdict(self).items()
            if value is not None
        }
        timestamp = document.pop("timestamp", None)
        if timestamp is not None:
            document["@timestamp"] = timestamp
        return document
