"""Shared snapshot metadata and exact byte comparisons for repository reports."""

from collections.abc import Iterator
from fractions import Fraction
import logging

from snapshots_statistics import get_snapshot_index_details


LOGGER = logging.getLogger(__name__)


def repository_snapshots(es_client, repository: str) -> Iterator[tuple[str, str, int | None]]:
    """Yield each name, status and the matching index size when available."""
    response = es_client.snapshot.get(
        repository=repository, snapshot="_all", index_details=True,
    )
    for snapshot in response["snapshots"]:
        name = snapshot["snapshot"]
        state = snapshot.get("state") or "UNKNOWN"
        if state != "SUCCESS":
            yield name, state, None
            continue
        shards = snapshot.get("shards") or {}
        if (
            not snapshot.get("complete", True)
            or snapshot.get("failures")
            or shards.get("failed")
            or shards.get("successful") != shards.get("total")
        ):
            yield name, "INCOMPLETE", None
            continue
        details = get_snapshot_index_details(snapshot)
        size = details.get(name, {}).get("size_in_bytes")
        if type(size) is not int or size < 0:
            LOGGER.warning("No valid size_in_bytes for index %s in %s/%s.", name, repository, name)
            size = None
        yield name, state, size


def tolerance_fraction(percent: str) -> Fraction:
    """Convert a decimal percentage without rounding the tolerance boundary."""
    return Fraction(percent.replace(",", ".")) / 100


def compare_sizes(reference: int, size: int, tolerance: Fraction) -> tuple[str, bool]:
    """Return a signed difference with its mark and the inclusive tolerance result."""
    difference = reference - size
    within = abs(difference) <= reference * tolerance
    return f"{difference} {'✓' if within else '✗'}", within
