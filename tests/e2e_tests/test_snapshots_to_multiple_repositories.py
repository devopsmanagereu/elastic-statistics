"""Verify snapshot statistics for snapshots stored in multiple repositories."""

import logging
from pathlib import Path
import sys

import pytest


TESTS_DIRECTORY = Path(__file__).resolve().parents[1]
if str(TESTS_DIRECTORY) not in sys.path:
    sys.path.insert(0, str(TESTS_DIRECTORY))

from arg_parser import ArgParser
from e2e_tests.test_snapshot_with_multiple_indices import FIRST_ROLLOVER_INDEX
from e2e_tests.test_snapshot_with_multiple_indices import SECOND_ROLLOVER_INDEX
from e2e_tests.test_snapshot_with_multiple_indices import TEST_NAME as MULTI_INDEX_TEST_NAME
from e2e_tests.test_snapshot_with_multiple_indices import THIRD_ROLLOVER_INDEX
from snapshots_statistics import run_snapshot_statistics
from test_setup import es_client
from test_setup import get_e2e_config
from test_setup import register_resources
from test_setup import run_e2e_test_file
from test_setup import require_resources


TEST_NAME = "test_snapshots_to_multiple_repositories"
SNAPSHOTS_BY_REPOSITORY = {
    "archive1": FIRST_ROLLOVER_INDEX,
    "archive2": SECOND_ROLLOVER_INDEX,
    "archive3": THIRD_ROLLOVER_INDEX,
}
LOGGER = logging.getLogger(__name__)


def create_snapshot_repository(es_client, name: str, endpoint: str) -> None:
    """Create an S3 snapshot repository backed by the equally named bucket."""
    es_client.snapshot.create_repository(
        name=name,
        body={
            "type": "s3",
            "settings": {
                "bucket": name,
                "endpoint": endpoint,
                "path_style_access": "true",
            },
        },
    )


@pytest.mark.e2e
def test_snapshots_to_multiple_repositories(es_client):
    """Store three rollover indices in separate repositories and collect statistics."""
    # Setup (init)
    LOGGER.info("Setup: validating the multiple-index scenario and creating repositories")
    require_resources(es_client, MULTI_INDEX_TEST_NAME)
    setup_config = get_e2e_config(ArgParser.SETUP)
    snapshot_statistics_index_name = setup_config["snapshot_statistics_index_name"]
    register_resources(
        TEST_NAME,
        {
            "snapshot_repositories": tuple(SNAPSHOTS_BY_REPOSITORY),
            "snapshots": tuple(
                f"{repository_name}#{snapshot_name}"
                for repository_name, snapshot_name in SNAPSHOTS_BY_REPOSITORY.items()
            ),
        },
    )
    for repository_name in SNAPSHOTS_BY_REPOSITORY:
        create_snapshot_repository(
            es_client,
            repository_name,
            setup_config["s3_repository_endpoint"],
        )

    # Run
    LOGGER.info("Run: creating one snapshot in each archive repository")
    for repository_name, snapshot_name in SNAPSHOTS_BY_REPOSITORY.items():
        es_client.snapshot.create(
            repository=repository_name,
            snapshot=snapshot_name,
            indices=snapshot_name,
            include_global_state=False,
            wait_for_completion=True,
        )
    snapshot_config = get_e2e_config(
        ArgParser.INDICES_STATISTICS,
        ["--modules", "snapshot_statistics"],
    )
    run_snapshot_statistics(es_client, snapshot_config)
    es_client.indices.refresh(index=snapshot_statistics_index_name)

    # Validation
    LOGGER.info("Validation: checking three snapshot-statistics records")
    expected_document_ids = {
        f"{snapshot_config['cluster_uuid']}#"
        f"{repository_name}#{snapshot_name}"
        for repository_name, snapshot_name in SNAPSHOTS_BY_REPOSITORY.items()
    }
    response = es_client.search(
        index=snapshot_statistics_index_name,
        query={"ids": {"values": sorted(expected_document_ids)}},
    )
    assert response["hits"]["total"]["value"] == 3
    assert {hit["_id"] for hit in response["hits"]["hits"]} == expected_document_ids


if __name__ == "__main__":
    raise SystemExit(run_e2e_test_file(Path(__file__)))
