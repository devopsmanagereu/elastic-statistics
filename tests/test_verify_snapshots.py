"""Verify backup reports with simulated CAT and snapshot responses."""

from unittest.mock import Mock, call

import pytest

import entrypoint
from arg_parser import ArgParser, parse_modules
from common import ConfigurationError
from verify_snapshots import run_verify_snapshots


pytestmark = pytest.mark.unit
SELECTOR = "verify_snapshots[primary,archive,third;0,1]"


@pytest.mark.parametrize("argv", [[SELECTOR], ["--modules", SELECTOR], []])
def test_dispatch(monkeypatch, argv):
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    monkeypatch.setenv("MODULES", "indices_statistics" if argv else SELECTOR)
    monkeypatch.setenv("ELASTIC_USERNAME", "user")
    monkeypatch.setenv("ELASTIC_PASSWORD", "password")
    monkeypatch.delenv("S3_REPOSITORY_NAME", raising=False)
    runner = Mock()
    monkeypatch.setattr(entrypoint, "run_script", runner)

    assert entrypoint.main(argv) == 0
    script, arguments = runner.call_args.args
    assert script == "verify_snapshots.py"
    config = ArgParser(ArgParser.INDICES_STATISTICS, argv=arguments).get_config()
    assert config["modules"] == {"verify_snapshots": ("primary,archive,third", "0,1")}


def test_selection_with_other_modules():
    modules = parse_modules(
        "snapshot_statistics,verify_snapshots[a, b,a;0.1],compare_s3[left,right;a;b]"
    )
    assert modules["verify_snapshots"] == ("a,b", "0.1")
    assert entrypoint.get_runner_scripts(modules) == (
        "snapshots_statistics.py", "compare_s3.py", "verify_snapshots.py",
    )


def test_report_and_repository_lists_preserve_order_and_decimal_comma():
    modules = parse_modules(
        "snapshot_statistics,verify_snapshots[right, inner, left;primary, archive;0,1]"
    )
    assert modules["verify_snapshots"] == ("right,inner,left", "primary,archive", "0,1")
    assert entrypoint.get_runner_scripts(modules) == ("snapshots_statistics.py", "verify_snapshots.py")


@pytest.mark.parametrize("args", [
    "", "a", ";1", "a,;1", "a,,b;1", "a;b;1", "_all;1", "a*;1",
    "a;", "a;-1", "a;0,1.2", "a;NaN",
    ";a;1", "left,left;a;1", "left,,right;a;1", "left,other;a;1", "inner;a;",
    "right;;0,1", "inner;a;b;1",
])
def test_invalid_selector(args):
    with pytest.raises(ConfigurationError, match="verify_snapshots"):
        parse_modules(f"verify_snapshots[{args}]")


def snapshot(name, size, state="SUCCESS", **extra):
    return {
        "snapshot": name,
        "state": state,
        "index_details": {name: {"size_in_bytes": size}, "other": {"size_in_bytes": 9999}},
        **extra,
    }


def rows(output):
    return [
        [cell.strip() for cell in line.strip("|").split("|")]
        for line in output.splitlines() if line.startswith("|")
    ]


@pytest.mark.parametrize("reports", [
    "left", "inner", "right", "left,inner", "left,right", "inner,right",
    "left,inner,right", "right,inner,left",
])
def test_verify_report_membership_and_single_count_per_pair(capsys, reports):
    client = Mock()
    client.cat.indices.return_value = [
        {"index": "shared", "pri.store.size": "1000"},
        {"index": "index-only", "pri.store.size": "10"},
    ]
    client.snapshot.get.return_value = {"snapshots": [
        snapshot("snapshot-only", 0), snapshot("shared", 999),
    ]}
    modules = parse_modules(f"verify_snapshots[{reports};primary;0,1]")
    run_verify_snapshots(client, {"modules": modules})
    client.cat.indices.assert_called_once()
    client.snapshot.get.assert_called_once()
    output = capsys.readouterr().out
    columns = ["pri.store.size (bytes)", "snapshot.size_in_bytes", "difference [0,1 %]"]
    shared = ["shared", "yes", "1000", "999", "1 ✓"]
    expected = {
        "left": [
            ["Index", "Snapshot exists", *columns],
            ["index-only", "no", "10", "-", "MISSING ✗"], shared,
        ],
        "inner": [["Snapshot", "Index exists", *columns], shared],
        "right": [
            ["Snapshot", "Index exists", *columns], shared,
            ["snapshot-only", "no", "-", "0", "Missing index"],
        ],
    }
    assert rows(output) == [row for report in reports.split(",") for row in expected[report]]
    assert output.count("Total snapshots compared: 1\nWithin tolerance: 1\nOutside tolerance: 0") == 1
    assert f"Missing snapshots: {int('left' in reports)}" in output
    if "right" in reports:
        assert "Missing indices: 1" in output


def test_presence_is_independent_of_size_state_and_index_filters(capsys):
    client = Mock()
    client.cat.indices.return_value = [
        {"index": "logs-closed", "pri.store.size": "-"},
        {"index": "logs-ignored", "pri.store.size": "10"},
        {"index": "logs-active", "pri.store.size": "1"},
    ]
    client.snapshot.get.return_value = {"snapshots": [
        snapshot("logs-ignored", 10), snapshot("logs-active", 1, "FAILED"),
        snapshot("logs-closed", 5), snapshot("orphan", 1, "IN_PROGRESS"),
    ]}
    run_verify_snapshots(client, {
        "modules": parse_modules("verify_snapshots[left,inner,right;primary;0]"),
        "indices": ("logs-*",), "ignored_indices": ("logs-ignored",),
    })
    assert client.cat.indices.call_args.kwargs["index"] == "*"
    output = capsys.readouterr().out
    left, remaining = output.split("\ninner\n")
    inner, right = remaining.split("\nright\n")
    assert rows(left)[1:] == rows(inner)[1:] == [
        ["logs-active", "yes", "1", "-", "FAILED ✗"],
        ["logs-closed", "yes", "-", "5", "Size unavailable"],
    ]
    assert rows(right)[1:] == rows(inner)[1:] + [
        ["logs-ignored", "yes", "10", "10", "0 ✓"],
        ["orphan", "no", "-", "-", "IN_PROGRESS ✗"],
    ]
    assert "Missing indices: 1\nUnsuccessful snapshots: 2\nSize unavailable: 1" in output


def test_multiple_repositories_and_aggregate_counts(capsys):
    client = Mock()
    client.cat.indices.return_value = [
        {"index": "z", "pri.store.size": "0"},
        {"index": "a", "pri.store.size": "1000", "store.size": "2000"},
    ]
    client.snapshot.get.side_effect = [
        {"snapshots": [snapshot("old", 9), snapshot("z", 0), snapshot("a", 1001)]},
        {"snapshots": [snapshot("a", 998), snapshot("old", 10), snapshot("z", 1, "FAILED")]},
        {"snapshots": [snapshot("a", 1000)]},
    ]
    run_verify_snapshots(client, {"modules": parse_modules(SELECTOR)})

    assert client.mock_calls == [
        call.cat.indices(index="*", h="index,pri.store.size", bytes="b", format="json",
                         s="index", expand_wildcards="all"),
        call.snapshot.get(repository="primary", snapshot="_all", index_details=True),
        call.snapshot.get(repository="archive", snapshot="_all", index_details=True),
        call.snapshot.get(repository="third", snapshot="_all", index_details=True),
    ]
    first, second, third, duplicates, total = capsys.readouterr().out.strip().split("\n\n")
    assert first.startswith("Repository: primary")
    assert rows(first) == [
        ["Index", "pri.store.size (bytes)", "snapshot.size_in_bytes", "difference [0,1 %]"],
        ["a", "1000", "1001", "-1 ✓"], ["z", "0", "0", "0 ✓"],
    ]
    assert "Within tolerance: 2\nOutside tolerance: 0" in first
    assert rows(second)[1:] == [["a", "1000", "998", "2 ✗"], ["z", "0", "-", "FAILED ✗"]]
    assert "Within tolerance: 0\nOutside tolerance: 1" in second
    assert rows(third)[1:] == [["a", "1000", "1000", "0 ✓"], ["z", "0", "-", "MISSING ✗"]]
    assert duplicates.startswith("Snapshots in multiple repositories")
    assert rows(duplicates) == [
        ["Snapshot", "Repositories"],
        ["a", "primary, archive, third"],
        ["old", "primary, archive"],
    ]
    assert total.splitlines() == [
        "All repositories", "Total snapshots compared: 4", "Within tolerance: 3",
        "Outside tolerance: 1", "Missing snapshots: 1", "Unsuccessful snapshots: 1",
        "Size unavailable: 0",
    ]


def test_unavailable_sizes_failed_snapshots_and_filters(capsys):
    client = Mock()
    client.cat.indices.return_value = [
        {"index": name, "pri.store.size": "-" if name == "logs-closed" else "0"}
        for name in ("logs-size", "logs-closed", "logs-ignored", "other", "logs-partial",
                     "logs-zero", "logs-running", "logs-shard", "logs-wrong-index")
    ]
    client.snapshot.get.return_value = {"snapshots": [
        snapshot("logs-size", None), snapshot("logs-closed", 12),
        snapshot("logs-partial", 0, "PARTIAL"), snapshot("logs-zero", 1),
        snapshot("logs-running", 1, "IN_PROGRESS"),
        snapshot("logs-shard", 0, shards={"total": 2, "successful": 1, "failed": 1}),
        snapshot("logs-wrong-index", 1, index_details={"different": {"size_in_bytes": 0}}),
    ]}
    run_verify_snapshots(client, {
        "modules": parse_modules("verify_snapshots[primary;0]"),
        "indices": ("logs-*",), "ignored_indices": ("logs-ignored",),
    })
    output = capsys.readouterr().out
    assert rows(output)[1:] == [
        ["logs-closed", "-", "12", "Size unavailable"],
        ["logs-partial", "0", "-", "PARTIAL ✗"],
        ["logs-running", "0", "-", "IN_PROGRESS ✗"],
        ["logs-shard", "0", "-", "INCOMPLETE ✗"],
        ["logs-size", "0", "-", "Size unavailable"],
        ["logs-wrong-index", "0", "-", "Size unavailable"],
        ["logs-zero", "0", "1", "-1 ✗"],
    ]
    assert "Total snapshots compared: 1\nWithin tolerance: 0\nOutside tolerance: 1" in output
    assert "Unsuccessful snapshots: 3\nSize unavailable: 3" in output
    assert "Snapshots in multiple repositories" not in output


def test_empty_cluster_has_zero_counts_and_no_duplicate_table(capsys):
    client = Mock()
    client.cat.indices.return_value = []
    client.snapshot.get.return_value = {"snapshots": []}
    run_verify_snapshots(client, {"modules": parse_modules(SELECTOR)})
    output = capsys.readouterr().out
    assert output.count("(none)") == 3
    assert output.count("Within tolerance: 0\nOutside tolerance: 0") == 4
    assert "Snapshots in multiple repositories" not in output
