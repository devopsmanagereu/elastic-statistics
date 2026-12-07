"""Tests for comparing cluster indices with snapshot contents."""

from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from common import ConfigurationError
from data_analytics import run_check_snapshots


@pytest.mark.unit
@pytest.mark.parametrize("repositories", [["primary", "archive"], "primary, archive"])
def test_snapshot_check_compares_all_repositories(repositories, capsys):
    client = SimpleNamespace(cat=Mock(), snapshot=Mock())
    client.cat.indices.return_value = [
        {"index": "z-unsaved"}, {"index": ".hidden"}, {"index": "saved"},
    ]
    client.snapshot.get.side_effect = [
        {"snapshots": [
            {"snapshot": "first", "indices": ["saved", "deleted"]},
            {"snapshot": "second", "indices": ["deleted", "deleted"]},
        ]},
        {"snapshots": [{"snapshot": "archive-snapshot", "indices": [".hidden", "archived"]}]},
    ]

    run_check_snapshots(client, {"s3_repository_name": repositories})

    output = capsys.readouterr().out
    first, second = output.split("Table 2:")
    assert "z-unsaved" in first
    assert "deleted" not in first
    assert "archived" not in first
    assert "z-unsaved" not in second
    rows = [
        [value.strip() for value in line.strip("|").split("|")]
        for line in second.splitlines() if line.startswith("|")
    ]
    assert rows == [
        ["Index", "Snapshot"],
        ["archived", "archive-snapshot"],
        ["deleted", "first"],
        ["deleted", "second"],
    ]
    assert second.index("archived") < second.index("deleted")
    assert ".hidden" not in output
    assert "| saved" not in output
    client.cat.indices.assert_called_once_with(
        index="*", format="json", h="index", expand_wildcards="all"
    )
    assert client.snapshot.get.call_args_list == [
        call(repository="primary", snapshot="_all"),
        call(repository="archive", snapshot="_all"),
    ]


@pytest.mark.unit
@pytest.mark.parametrize(
    "cluster_indices,snapshots,missing,deleted",
    [
        ([], [], None, None),
        ([{"index": "saved"}], [{"snapshot": "backup", "indices": ["saved"]}], None, None),
        ([{"index": "missing"}], [], "missing", None),
        ([], [{"snapshot": "backup", "indices": ["deleted"]}], None, "deleted"),
    ],
)
def test_snapshot_check_handles_empty_results(
    cluster_indices, snapshots, missing, deleted, capsys
):
    client = SimpleNamespace(cat=Mock(), snapshot=Mock())
    client.cat.indices.return_value = cluster_indices
    client.snapshot.get.return_value = {"snapshots": snapshots}

    run_check_snapshots(client, {"s3_repository_name": "primary"})

    first, second = capsys.readouterr().out.split("Table 2:")
    assert (missing or "(none)") in first
    assert (deleted or "(none)") in second
    assert "Snapshot" in second
    if deleted:
        assert "backup" in second


@pytest.mark.unit
@pytest.mark.parametrize("config", [{}, {"s3_repository_name": []}, {"s3_repository_name": " , "}])
def test_snapshot_check_requires_a_repository(config):
    client = SimpleNamespace(cat=Mock(), snapshot=Mock())

    with pytest.raises(ConfigurationError, match="at least one snapshot repository"):
        run_check_snapshots(client, config)

    client.cat.indices.assert_not_called()
    client.snapshot.get.assert_not_called()
