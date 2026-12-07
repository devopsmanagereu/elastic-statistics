"""Verify an SLM snapshot includes all indices created by two e2e scenarios."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
import logging
from pathlib import Path
import sys
from time import monotonic
from time import sleep

from elasticsearch9 import exceptions
import pytest


TESTS_DIRECTORY = Path(__file__).resolve().parents[1]
if str(TESTS_DIRECTORY) not in sys.path:
    sys.path.insert(0, str(TESTS_DIRECTORY))

from arg_parser import ArgParser
from e2e_tests.test_index_statistics_after_rollover import (
    FIRST_ROLLOVER_INDEX as FIRST_APP1_INDEX,
)
from e2e_tests.test_index_statistics_after_rollover import (
    SECOND_ROLLOVER_INDEX as SECOND_APP1_INDEX,
)
from e2e_tests.test_index_statistics_after_rollover import (
    TEST_NAME as ROLLOVER_TEST_NAME,
)
from test_setup import es_client
from test_setup import get_e2e_config
from test_setup import register_resources
from test_setup import require_resources
from test_setup import run_e2e_test_file


TEST_NAME = "test_snapshot_with_multiple_indices"
INDEX_TEMPLATE_NAME = "e2e-multiple-indices"
ROLLOVER_ALIAS = "e2e-app_name2"
FIRST_ROLLOVER_INDEX = "e2e-app_name2-000001"
SECOND_ROLLOVER_INDEX = "e2e-app_name2-000002"
THIRD_ROLLOVER_INDEX = "e2e-app_name2-000003"
SLM_POLICY_NAME = "e2e-multiple-indices"
SNAPSHOT_WAIT_TIMEOUT_SECONDS = 30
LOGGER = logging.getLogger(__name__)


def index_documents(es_client, count: int, start: datetime) -> None:
    """Write timestamped documents through the scenario's rollover alias."""
    operations = []
    for sequence in range(count):
        operations.extend(
            (
                {"index": {"_index": ROLLOVER_ALIAS}},
                {
                    "@timestamp": (start + timedelta(minutes=sequence)).isoformat(),
                    "message": f"e2e multiple-index document {sequence}",
                },
            )
        )

    response = es_client.bulk(operations=operations, require_alias=True)
    assert not response["errors"], response


def wait_for_snapshot(es_client, repository_name: str, snapshot_name: str) -> dict:
    """Return a successful snapshot, failing if it does not finish promptly."""
    deadline = monotonic() + SNAPSHOT_WAIT_TIMEOUT_SECONDS
    while monotonic() < deadline:
        try:
            response = es_client.snapshot.get(
                repository=repository_name,
                snapshot=snapshot_name,
            )
        except exceptions.NotFoundError:
            sleep(0.5)
            continue

        snapshot = response["snapshots"][0]
        if snapshot["state"] == "SUCCESS":
            return snapshot
        if snapshot["state"] in {"FAILED", "PARTIAL"}:
            pytest.fail(
                f"SLM snapshot {snapshot_name} finished with {snapshot['state']}."
            )
        sleep(0.5)

    pytest.fail(
        f"SLM snapshot {snapshot_name} did not finish within "
        f"{SNAPSHOT_WAIT_TIMEOUT_SECONDS} seconds."
    )


@pytest.mark.e2e
def test_snapshot_with_multiple_indices(es_client):
    """Create three indices, then verify SLM snapshots all five e2e indices."""
    # Setup (init)
    LOGGER.info("Setup: validating app1 resources and creating app_name2 resources")
    require_resources(es_client, ROLLOVER_TEST_NAME)
    config = get_e2e_config(
        ArgParser.INDICES_STATISTICS,
        ["--modules", "snapshot_statistics"],
    )
    repository_name = config["s3_repository_name"][0]
    register_resources(
        TEST_NAME,
        {
            "indices": (
                FIRST_ROLLOVER_INDEX,
                SECOND_ROLLOVER_INDEX,
                THIRD_ROLLOVER_INDEX,
            ),
            "index_templates": (INDEX_TEMPLATE_NAME,),
            "slm_policies": (SLM_POLICY_NAME,),
        },
    )
    es_client.indices.put_index_template(
        name=INDEX_TEMPLATE_NAME,
        index_patterns=[f"{ROLLOVER_ALIAS}-*"],
        priority=100,
        template={
            "settings": {"number_of_replicas": 0},
            "mappings": {
                "properties": {
                    "@timestamp": {"type": "date"},
                    "message": {"type": "keyword"},
                }
            },
        },
    )
    es_client.indices.create(
        index=FIRST_ROLLOVER_INDEX,
        aliases={ROLLOVER_ALIAS: {"is_write_index": True}},
    )
    es_client.slm.put_lifecycle(
        policy_id=SLM_POLICY_NAME,
        schedule="0 0 0 * * ?",
        name="<e2e-multiple-indices-{now/d}>",
        repository=repository_name,
        config={
            "indices": ["e2e-*"],
            "ignore_unavailable": False,
            "include_global_state": False,
        },
        retention={
            "expire_after": "1d",
            "min_count": 1,
            "max_count": 1,
        },
    )

    # Run
    LOGGER.info("Run: indexing documents, rolling over twice, and executing SLM")
    first_timestamp = datetime(2026, 1, 1, tzinfo=UTC)
    index_documents(es_client, count=2, start=first_timestamp)
    first_rollover = es_client.indices.rollover(
        alias=ROLLOVER_ALIAS,
        new_index=SECOND_ROLLOVER_INDEX,
    )
    assert first_rollover["rolled_over"] is True
    index_documents(
        es_client,
        count=2,
        start=first_timestamp + timedelta(minutes=2),
    )
    second_rollover = es_client.indices.rollover(
        alias=ROLLOVER_ALIAS,
        new_index=THIRD_ROLLOVER_INDEX,
    )
    assert second_rollover["rolled_over"] is True
    index_documents(
        es_client,
        count=2,
        start=first_timestamp + timedelta(minutes=4),
    )
    es_client.indices.refresh(index=f"{ROLLOVER_ALIAS}-*")
    execution = es_client.slm.execute_lifecycle(policy_id=SLM_POLICY_NAME)
    snapshot_name = execution["snapshot_name"]
    register_resources(
        TEST_NAME,
        {"snapshots": (f"{repository_name}#{snapshot_name}",)},
    )
    snapshot = wait_for_snapshot(es_client, repository_name, snapshot_name)

    # Validation
    LOGGER.info("Validation: checking the SLM snapshot contains all five e2e indices")
    expected_indices = {
        FIRST_ROLLOVER_INDEX,
        SECOND_ROLLOVER_INDEX,
        THIRD_ROLLOVER_INDEX,
        FIRST_APP1_INDEX,
        SECOND_APP1_INDEX,
    }
    assert snapshot["state"] == "SUCCESS"
    assert set(snapshot["indices"]) == expected_indices
    assert len(snapshot["indices"]) == 5


if __name__ == "__main__":
    raise SystemExit(run_e2e_test_file(Path(__file__)))
