"""Verify index statistics after a rollover in a local Elasticsearch cluster."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
import logging
from pathlib import Path
import sys

import pytest


TESTS_DIRECTORY = Path(__file__).resolve().parents[1]
if str(TESTS_DIRECTORY) not in sys.path:
    sys.path.insert(0, str(TESTS_DIRECTORY))

from arg_parser import ArgParser
from common import load_with_scroll
from indices_statistics import run_indices_statistics
from test_setup import es_client
from test_setup import get_e2e_config
from test_setup import register_resources
from test_setup import resource_exists
from test_setup import run_e2e_test_file
from test_setup import setup_elasticsearch


TEST_NAME = "test_index_statistics_after_rollover"
INDEX_TEMPLATE_NAME = "e2e"
ROLLOVER_POLICY_NAME = "e2e"
ROLLOVER_ALIAS = "e2e-app1"
FIRST_ROLLOVER_INDEX = "e2e-app1-000001"
SECOND_ROLLOVER_INDEX = "e2e-app1-000002"
LOGGER = logging.getLogger(__name__)


def index_documents(es_client, count: int, start: datetime, minutes_shift: int) -> None:
    """Write timestamped documents to the current write index through its alias."""
    operations = []
    for sequence in range(count):
        timestamp = start + timedelta(minutes=sequence * minutes_shift)
        operations.extend(
            (
                {"index": {"_index": ROLLOVER_ALIAS}},
                {
                    "@timestamp": timestamp.isoformat(),
                    "message": f"e2e rollover document {sequence}",
                },
            )
        )

    response = es_client.bulk(operations=operations, require_alias=True)
    assert not response["errors"], response


@pytest.mark.e2e
def test_index_statistics_after_rollover(es_client):
    """Real scenario 1: collect statistics for an index after rollover."""
    # Setup (init): all configuration values are loaded from .env.
    LOGGER.info("Setup: creating resources and the initial rollover index")
    setup_config = get_e2e_config(ArgParser.SETUP)
    snapshot_config = get_e2e_config(
        ArgParser.INDICES_STATISTICS,
        ["--modules", "snapshot_statistics"],
    )
    statistics_index_name = setup_config["indices_statistics_index_name"]
    snapshot_statistics_index_name = setup_config["snapshot_statistics_index_name"]
    repository_name = snapshot_config["s3_repository_name"][0]
    register_resources(
        TEST_NAME,
        {
            "indices": tuple(
                index_name
                for index_name in (
                    statistics_index_name,
                    snapshot_statistics_index_name,
                    FIRST_ROLLOVER_INDEX,
                    SECOND_ROLLOVER_INDEX,
                )
                if not es_client.indices.exists(index=index_name)
            ),
            "snapshot_repositories": (
                ()
                if resource_exists(
                    lambda: es_client.snapshot.get_repository(
                        name=repository_name
                    )
                )
                else (repository_name,)
            ),
            "ilm_policies": (
                ()
                if resource_exists(
                    lambda: es_client.ilm.get_lifecycle(name=ROLLOVER_POLICY_NAME)
                )
                else (ROLLOVER_POLICY_NAME,)
            ),
            "index_templates": (
                ()
                if es_client.indices.exists_index_template(name=INDEX_TEMPLATE_NAME)
                else (INDEX_TEMPLATE_NAME,)
            ),
        },
    )
    setup_elasticsearch(es_client, setup_config)
    es_client.ilm.put_lifecycle(
        name=ROLLOVER_POLICY_NAME,
        policy={
            "phases": {
                "hot": {
                    "actions": {
                        "rollover": {"max_primary_shard_docs": 1_000_000},
                    }
                }
            }
        },
    )
    es_client.indices.put_index_template(
        name=INDEX_TEMPLATE_NAME,
        index_patterns=[f"{ROLLOVER_ALIAS}-*"],
        priority=100,
        template={
            "settings": {
                "index.lifecycle.name": ROLLOVER_POLICY_NAME,
                "index.lifecycle.rollover_alias": ROLLOVER_ALIAS,
                "number_of_replicas": 0,
            },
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

    # Run
    LOGGER.info("Run: indexing documents, rolling over, and collecting statistics")
    first_timestamp = datetime(2026, 1, 1, tzinfo=UTC)
    docs_count = 10
    minutes_shift = 10
    index_documents(es_client, docs_count, first_timestamp, minutes_shift)
    es_client.indices.refresh(index=FIRST_ROLLOVER_INDEX)
    rollover_response = es_client.indices.rollover(
        alias=ROLLOVER_ALIAS,
        new_index=SECOND_ROLLOVER_INDEX,
    )
    assert rollover_response["rolled_over"] is True
    assert rollover_response["new_index"] == SECOND_ROLLOVER_INDEX
    index_documents(
        es_client,
        count=3,
        start=first_timestamp + timedelta(minutes=docs_count * minutes_shift),
        minutes_shift=minutes_shift,
    )
    es_client.indices.refresh(index=f"{ROLLOVER_ALIAS}-*")
    indices_config = get_e2e_config(
        ArgParser.INDICES_STATISTICS,
        ["--indices", f"{ROLLOVER_ALIAS}-*", "--modules", "indices_statistics"],
    )
    run_indices_statistics(es_client, indices_config)
    es_client.indices.refresh(index=statistics_index_name)

    # Validation
    LOGGER.info("Validation: checking statistics for both rollover indices")
    statistics_documents = load_with_scroll(es_client, indices_config)
    documents_by_id = {
        document["_id"]: document["_source"] for document in statistics_documents
    }
    assert len(statistics_documents) == 2
    cluster_uuid = indices_config["cluster_uuid"]
    assert documents_by_id[f"{cluster_uuid}#{FIRST_ROLLOVER_INDEX}"]["state"] == "indexing_complete"
    assert documents_by_id[f"{cluster_uuid}#{SECOND_ROLLOVER_INDEX}"]["state"] == "is_write_index"

    # A second collection exercises bulk update actions against stored models,
    # including their epoch-millisecond dates, rather than just new documents.
    LOGGER.info("Validation: collecting again to exercise updates of existing documents")
    run_indices_statistics(es_client, indices_config)
    es_client.indices.refresh(index=statistics_index_name)
    updated_documents = load_with_scroll(es_client, indices_config)
    assert len(updated_documents) == 2
    assert {document["_id"] for document in updated_documents} == set(documents_by_id)
    for document in updated_documents:
        assert document["_source"]["state"] == documents_by_id[document["_id"]]["state"]


if __name__ == "__main__":
    raise SystemExit(run_e2e_test_file(Path(__file__)))
