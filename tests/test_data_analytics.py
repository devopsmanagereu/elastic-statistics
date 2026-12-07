"""Unit tests for methods executed by the data-analytics runner."""

import data_analytics
import pytest

@pytest.mark.unit
def test_data_analytics_reports_indices_missing_from_snapshots(capsys):
    """Verify snapshot checking reports cluster indices without a snapshot."""

    class ElasticsearchClient:
        """Provide cluster-index and snapshot responses for the report."""

        def __init__(self):
            """Expose one stub through the CAT and snapshot namespaces."""
            self.cat = self
            self.snapshot = self

        def indices(self, **_kwargs):
            """Return two current cluster indices."""
            return [{"index": "logs-000001"}, {"index": "logs-000002"}]

        def get(self, *, repository, snapshot):
            """Return a snapshot containing one index no longer in the cluster."""
            assert (repository, snapshot) == ("snapshots", "_all")
            return {
                "snapshots": [
                    {
                        "snapshot": "daily-2026.10.05",
                        "indices": ["logs-000001", "logs-000000"],
                    }
                ]
            }

    client = ElasticsearchClient()
    config = {
        "s3_repository_name": ["snapshots"],
    }

    data_analytics.run_check_snapshots(client, config)

    output = capsys.readouterr().out
    assert "logs-000002" in output
    assert "logs-000000" in output
    assert "daily-2026.10.05" in output
