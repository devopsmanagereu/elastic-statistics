"""Data model for optional run-status documents."""

from dataclasses import asdict
from dataclasses import dataclass
from datetime import datetime
import logging
from typing import Any

from BaseStatistics import format_datetime_as_utc


LOGGER = logging.getLogger(__name__)


@dataclass(slots=True)
class RunLog:
    """Describe the outcome of one statistics or analytics command run."""

    timestamp: datetime
    started: datetime
    ended: datetime
    module: str
    statistics_version: str
    result: str
    result_detail: str | None = None

    def to_document(self) -> dict[str, Any]:
        """Convert this run result to an Elasticsearch document."""
        LOGGER.debug("Running RunLog.to_document")
        document = {
            key: format_datetime_as_utc(value)
            if isinstance(value, datetime)
            else value
            for key, value in asdict(self).items()
            if value is not None
        }
        document["@timestamp"] = document.pop("timestamp")
        return document
