"""Verify repository selection and byte comparisons without a running cluster."""

from unittest.mock import Mock, call

import pytest

from arg_parser import ArgParser, parse_modules
from common import ConfigurationError
from compare_s3 import run_compare_s3
import entrypoint


pytestmark = pytest.mark.unit
SELECTOR = "compare_s3[left,inner,right;primary;archive;0,1]"
INNER = "compare_s3[inner;primary;archive;0,1]"


@pytest.mark.parametrize("argv", [[SELECTOR], ["--modules", SELECTOR], []])
def test_compare_s3_dispatch(monkeypatch, argv):
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    monkeypatch.setenv("MODULES", "indices_statistics" if argv else SELECTOR)
    monkeypatch.setenv("ELASTIC_USERNAME", "user")
    monkeypatch.setenv("ELASTIC_PASSWORD", "password")
    monkeypatch.delenv("S3_REPOSITORY_NAME", raising=False)
    runner = Mock()
    monkeypatch.setattr(entrypoint, "run_script", runner)

    assert entrypoint.main(argv) == 0
    script, arguments = runner.call_args.args
    assert script == "compare_s3.py"
    config = ArgParser(ArgParser.INDICES_STATISTICS, argv=arguments).get_config()
    assert config["modules"] == {"compare_s3": ("left,inner,right", "primary", "archive", "0,1")}


@pytest.mark.parametrize("modules", [
    f"snapshot_statistics,{SELECTOR}",
    f"{SELECTOR},snapshot_statistics",
])
def test_modules_runs_snapshot_statistics_before_comparison(monkeypatch, modules):
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    monkeypatch.setenv("MODULES", modules)
    monkeypatch.setenv("ELASTIC_USERNAME", "user")
    monkeypatch.setenv("ELASTIC_PASSWORD", "password")
    monkeypatch.setenv("S3_REPOSITORY_NAME", "primary,archive")
    run = Mock()
    monkeypatch.setattr(entrypoint.subprocess, "run", run)

    assert entrypoint.main([]) == 0
    assert run.call_args_list == [
        call([entrypoint.sys.executable, str(entrypoint.SOURCE_DIRECTORY / script)], check=True)
        for script in ("snapshots_statistics.py", "compare_s3.py")
    ]
    config = ArgParser(ArgParser.INDICES_STATISTICS, argv=[]).get_config()
    assert config["modules"] == {
        "snapshot_statistics": None,
        "compare_s3": ("left,inner,right", "primary", "archive", "0,1"),
    }


@pytest.mark.parametrize("args", [
    "", "a;b", "primary;archive;0,1", "left;a", ";a;b", "left;;b", "right;a;",
    "left;a*;b", "right;a;_all", "left,left;a;b", "left,,right;a;b", "unknown;a;b",
    "inner;a;b", "left,inner;a;b", "inner,right;a;b", "left,inner,right;a;b",
    "inner;a;b;", "inner;a;b;-1", "left;a;b;nan", "inner;a;b;0,1.2", "left;a;b;1;2",
])
def test_reject_invalid_selectors(args):
    with pytest.raises(ConfigurationError, match="compare_s3"):
        parse_modules(f"compare_s3[{args}]")


def snapshot(name, size, **overrides):
    return {
        "snapshot": name,
        "state": "SUCCESS",
        "shards": {"successful": 1, "failed": 0, "total": 1},
        "index_details": {name: {"size_in_bytes": size}},
        **overrides,
    }


def comparison_output(capsys, first, second, selector):
    client = Mock()
    client.snapshot.get.side_effect = [{"snapshots": first}, {"snapshots": second}]
    run_compare_s3(client, {"modules": parse_modules(selector)})
    assert client.snapshot.get.call_args_list == [
        call(repository="primary", snapshot="_all", index_details=True),
        call(repository="archive", snapshot="_all", index_details=True),
    ]
    return capsys.readouterr().out


def compare(capsys, first, second, selector=INNER):
    output = comparison_output(capsys, first, second, selector)
    return [
        [cell.strip() for cell in line.strip("|").split("|")]
        for line in output.splitlines() if line.startswith("|")
    ]


def test_summaries_count_only_displayed_snapshots(capsys):
    first = [
        snapshot("left-only", 0), snapshot("failed", 1, state="FAILED"),
        snapshot("boundary", 1000), snapshot("equal", 0), snapshot("outside", 1000),
        snapshot("incomplete", 1000),
    ]
    second = [
        snapshot("boundary", 999), snapshot("equal", 0), snapshot("outside", 1002),
        snapshot("incomplete", 1000, state="PARTIAL"),
    ]
    left, inner, right = comparison_output(capsys, first, second, SELECTOR).strip().split("\n\n")
    assert left.endswith("Total snapshots: 1")
    assert inner.endswith("Total snapshots: 3\nWithin tolerance: 2\nOutside tolerance: 1")
    assert right.endswith("Total snapshots: 0")


def test_empty_inner_summary_shows_zero_counts(capsys):
    output = comparison_output(capsys, [], [], INNER)
    assert output.strip().endswith("Total snapshots: 0\nWithin tolerance: 0\nOutside tolerance: 0")


@pytest.mark.parametrize("reports", [
    "left", "inner", "right", "left,inner", "left,right", "inner,right", "left,inner,right",
    "right, inner, left",
])
def test_selected_tables_are_sorted_and_printed_in_order(capsys, reports):
    first = [snapshot("z", 2), snapshot("common", 1000), snapshot("a", 0)]
    second = [snapshot("y", 3), snapshot("b", 4), snapshot("common", 1001)]
    suffix = ";0,1" if "inner" in reports else ""
    rows = compare(capsys, first, second, f"compare_s3[{reports};primary;archive{suffix}]")
    tables = {
        "left": [["Snapshot", "size_in_bytes"], ["a", "0"], ["z", "2"]],
        "inner": [
            ["Snapshot", "primary.size_in_bytes", "archive.size_in_bytes", "difference [0,1 %]"],
            ["common", "1000", "1001", "-1 ✓"],
        ],
        "right": [["Snapshot", "size_in_bytes"], ["b", "4"], ["y", "3"]],
    }
    assert rows == [row for report in reports.split(",") for row in tables[report.strip()]]


def test_unique_reports_accept_optional_percentage_and_check_all_names(capsys):
    first = [snapshot("same", 1), snapshot("failed", 1, state="FAILED")]
    second = [snapshot("same", 1, state="IN_PROGRESS"), snapshot("missing-size", None)]
    rows = compare(capsys, first, second, "compare_s3[left,right;primary;archive;0,1]")
    assert rows == [["Snapshot", "size_in_bytes"], ["(none)", ""]] * 2


def test_sorted_matches_use_the_same_named_index_and_inclusive_percentage(capsys):
    first = [
        snapshot("z", 1000), snapshot("a", 1000), snapshot("first-only", 1000),
        snapshot("b", 1000), snapshot("c", 1000),
    ]
    first[1]["index_details"]["unrelated"] = {"size_in_bytes": 100000}
    second = [
        snapshot("c", 1002), snapshot("a", 999), snapshot("z", 998),
        snapshot("second-only", 1000), snapshot("b", 1001),
    ]
    assert compare(capsys, first, second) == [
        ["Snapshot", "primary.size_in_bytes", "archive.size_in_bytes", "difference [0,1 %]"],
        ["a", "1000", "999", "1 ✓"],
        ["b", "1000", "1001", "-1 ✓"],
        ["c", "1000", "1002", "-2 ✗"],
        ["z", "1000", "998", "2 ✗"],
    ]


@pytest.mark.parametrize(("size1", "size2", "percent", "expected"), [
    (0, 0, "0", "0 ✓"),
    (0, 1, "100", "-1 ✗"),
    (100, 101, "0", "-1 ✗"),
    (100, 90, "10", "10 ✓"),
    (90, 100, "10", "-10 ✗"),
    (10**18, 10**18 + 10**15 + 1, "0.1", "-1000000000000001 ✗"),
])
def test_byte_difference_is_relative_to_first_repository(capsys, size1, size2, percent, expected):
    rows = compare(capsys, [snapshot("a", size1)], [snapshot("a", size2)],
                   f"compare_s3[inner;primary;archive;{percent}]")
    assert rows[1][-1] == expected


def test_both_snapshots_must_be_complete_and_successful(capsys, caplog):
    invalid = [
        snapshot("partial", 1, state="PARTIAL"),
        snapshot("failed", 1, state="FAILED"),
        snapshot("running", 1, state="IN_PROGRESS"),
        snapshot("incomplete", 1, complete=False),
        snapshot("missing-shard", 1, shards={"total": 2, "successful": 1, "failed": 0}),
        snapshot("failed-shard", 1, shards={"failed": 1}),
        snapshot("missing-index", 1, index_details={"other": {"size_in_bytes": 1}}),
        snapshot("missing-size", None),
    ]
    valid = [snapshot(item["snapshot"], 1) for item in invalid]
    for first, second in ((invalid, valid), (valid, invalid)):
        assert compare(capsys, first, second)[1:] == [["(none)", "", "", ""]]
    assert "missing-index" in caplog.text
    assert "missing-size" in caplog.text
