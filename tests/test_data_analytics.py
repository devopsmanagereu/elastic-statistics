"""Unit tests for actions executed by the data-analytics runner."""

import data_analytics
import pytest

from common import STATISTICS_CLIENT_CONFIG_KEY

class ElasticsearchClientWithStatisticsIndex:
    """Minimal client stub that reports the prerequisite index as available."""

    def __init__(self):
        self.indices = self

    def exists(self, *, index: str) -> bool:
        return index == "indices_statistics"


@pytest.mark.unit
def test_data_analytics_runs_snapshot_maintenance_actions(monkeypatch):
    """Verify the data runner invokes both supported snapshot maintenance actions."""
    client = ElasticsearchClientWithStatisticsIndex()
    statistics_client = ElasticsearchClientWithStatisticsIndex()
    calls = []
    config = {
        "indices_statistics_index_name": "indices_statistics",
        "index": "*",
        "actions": ["rsid", "ps"],
        "s3_repository_name": "snapshots",
        STATISTICS_CLIENT_CONFIG_KEY: statistics_client,
    }

    monkeypatch.setattr(data_analytics, "load_with_scroll", lambda *_: ["document"])
    monkeypatch.setattr(
        data_analytics,
        "remove_snapshot_id_from_index",
        lambda source_es, storage_es, repository, documents: calls.append(
            ("rsid", source_es, storage_es, repository, documents)
        ),
    )
    monkeypatch.setattr(
        data_analytics,
        "process_snapshots",
        lambda source_es, storage_es, repository, received_config: calls.append(
            ("ps", source_es, storage_es, repository, received_config)
        ),
    )

    data_analytics.run_indices_statistics(client, config)

    assert calls == [
        ("rsid", client, statistics_client, "snapshots", ["document"]),
        ("ps", client, statistics_client, "snapshots", config),
    ]
