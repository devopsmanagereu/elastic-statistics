"""Data model for optional run-status documents."""

from dataclasses import asdict
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from BaseStatistics import format_datetime_as_utc


@dataclass(slots=True)
class RunLog:
    """Describe the outcome of one statistics or analytics command run."""

    timestamp: datetime
    started: datetime
    ended: datetime
    module: str
    version: str
    result: str
    result_detail: str | None = None

    def to_document(self) -> dict[str, Any]:
        """Convert this run result to an Elasticsearch document."""
        document = {
            key: format_datetime_as_utc(value)
            if isinstance(value, datetime)
            else value
            for key, value in asdict(self).items()
            if value is not None
        }
        document["@timestamp"] = document.pop("timestamp")
        return document
