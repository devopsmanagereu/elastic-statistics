"""Verify snapshot statistics for a rollover index in a local cluster."""

import logging
from pathlib import Path
import sys

import pytest


TESTS_DIRECTORY = Path(__file__).resolve().parents[1]
if str(TESTS_DIRECTORY) not in sys.path:
    sys.path.insert(0, str(TESTS_DIRECTORY))

from arg_parser import ArgParser
from e2e_tests.test_index_statistics_after_rollover import FIRST_ROLLOVER_INDEX
from e2e_tests.test_index_statistics_after_rollover import TEST_NAME as ROLLOVER_TEST_NAME
from snapshots_statistics import run_snapshot_statistics
from test_setup import es_client
from test_setup import get_e2e_config
from test_setup import register_resources
from test_setup import require_resources
from test_setup import run_e2e_test_file


TEST_NAME = "test_snapshot_statistics_after_rollover"
SNAPSHOT_NAME = "data"
LOGGER = logging.getLogger(__name__)


@pytest.mark.e2e
def test_snapshot_statistics_after_rollover(es_client):
    """Real scenario 2:
    # Setup
    - created resources from test_index_statistics_after_rollover
    # Run
    - Create snapshot from e2e-app1-000001 to the data repository
    - run snapshot_statistics with 'ss'
    # Validation
    - snapshot_statistics index contains 1 document
    - document with a cluster-scoped snapshot identifier exists
    """
    # Setup (init)
    LOGGER.info("Setup: validating resources from the rollover scenario")
    require_resources(es_client, ROLLOVER_TEST_NAME)
    configured_repositories = get_e2e_config(
        ArgParser.INDICES_STATISTICS,
        ["--modules", "snapshot_statistics"],
    )
    repository_name = configured_repositories["s3_repository_name"][0]
    snapshot_config = configured_repositories
    snapshot_statistics_index_name = snapshot_config["snapshot_statistics_index_name"]
    snapshot_reference = f"{repository_name}#{SNAPSHOT_NAME}"
    register_resources(TEST_NAME, {"snapshots": (snapshot_reference,)})

    # Run
    LOGGER.info("Run: creating the data snapshot and collecting its statistics")
    es_client.snapshot.create(
        repository=repository_name,
        snapshot=SNAPSHOT_NAME,
        indices=FIRST_ROLLOVER_INDEX,
        include_global_state=False,
        wait_for_completion=True,
    )
    run_snapshot_statistics(es_client, snapshot_config)
    es_client.indices.refresh(index=snapshot_statistics_index_name)

    # Validation
    LOGGER.info("Validation: checking the snapshot-statistics document")
    document_id = (
        f"{snapshot_config['cluster_uuid']}#{repository_name}#{SNAPSHOT_NAME}"
    )
    assert (
        es_client.count(index=snapshot_statistics_index_name)["count"] == 1
    )
    response = es_client.search(
        index=snapshot_statistics_index_name,
        query={"ids": {"values": [document_id]}},
    )
    assert response["hits"]["total"]["value"] == 1
    assert response["hits"]["hits"][0]["_id"] == document_id


if __name__ == "__main__":
    raise SystemExit(run_e2e_test_file(Path(__file__)))
