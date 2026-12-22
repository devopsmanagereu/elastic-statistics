"""Check duplicate ID reports without connecting to a cluster."""

from unittest.mock import Mock

import pytest

import compare_ids
import entrypoint
from arg_parser import ArgParser, parse_modules
from common import ConfigurationError


pytestmark = pytest.mark.unit
SELECTOR = "compare_ids[logs-000001, logs,logs-000001]"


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
    runner.assert_called_once()
    script, arguments = runner.call_args.args
    assert script == "compare_ids.py"
    config = ArgParser(ArgParser.INDICES_STATISTICS, argv=arguments).get_config()
    assert config["modules"] == {"compare_ids": ("logs-000001", "logs")}


def test_single_alias_and_composition():
    modules = parse_modules("indices_statistics,compare_ids[logs]")
    assert modules["compare_ids"] == ("logs",)
    assert entrypoint.get_runner_scripts(modules) == ("indices_statistics.py", "compare_ids.py")


@pytest.mark.parametrize("selector", [
    "compare_ids", "compare_ids[]", "compare_ids[ ]", "compare_ids[one,]",
    "compare_ids[,two]", "compare_ids[one,,two]", "compare_ids[one;two]",
    "compare_ids[_all]", "compare_ids[logs-*]", "compare_ids[?]",
])
def test_invalid_targets(selector):
    with pytest.raises(ConfigurationError, match="compare_ids"):
        parse_modules(selector)


def hit(name, document_id, **metadata):
    return {"_index": name, "_id": document_id, **metadata}


def test_full_scan_reports_sorted_ids_and_locations(monkeypatch, capsys):
    client = Mock()
    hits = [
        hit("logs-000002", "z"), hit("logs-000003", "a"), hit("logs-000001", "z"),
        hit("logs-000001", "unique"), hit("logs-000002", "a"), hit("logs-000001", "a"),
        hit("logs-000001", "a"), hit("logs-000001", "A"),
    ]
    scan = Mock(return_value=iter(hits))
    monkeypatch.setattr(compare_ids, "scan", scan)
    compare_ids.run_compare_ids(client, {"modules": parse_modules(SELECTOR)})
    scan.assert_called_once_with(
        client, index=("logs-000001", "logs"), source=False, stored_fields=["_routing"],
        allow_partial_search_results=False, allow_no_indices=False, ignore_unavailable=False,
    )
    assert not client.mock_calls
    output = capsys.readouterr().out
    rows = [[cell.strip() for cell in line.strip("|").split("|")]
            for line in output.splitlines() if line.startswith("|")]
    assert rows[1:] == [
        ["a", "3", "logs-000001, logs-000002, logs-000003"],
        ["z", "2", "logs-000001, logs-000002"],
    ]
    assert output.splitlines()[-4:] == [
        "Total documents: 7", "Distinct IDs: 4", "Duplicate IDs: 2", "Extra occurrences: 3",
    ]


@pytest.mark.parametrize(("hits", "total"), [([], 0), ([hit("a", "1"), hit("b", "2")], 2)])
def test_no_duplicates(capsys, hits, total):
    compare_ids.print_duplicate_ids(hits)
    output = capsys.readouterr().out
    assert "(none)" in output
    assert f"Total documents: {total}" in output
    assert f"Distinct IDs: {total}" in output
    assert "Duplicate IDs: 0" in output and "Extra occurrences: 0" in output


def test_distinct_routes_within_one_index(capsys):
    compare_ids.print_duplicate_ids([
        hit("one", "same", _routing="b"), hit("one", "same", _routing="a"),
        hit("one", "same", _routing="a"),
    ])
    output = capsys.readouterr().out
    assert "one (routing=a), one (routing=b)" in output
    assert "Total documents: 2" in output and "Duplicate IDs: 1" in output


def test_duplicates_across_pages_and_control_characters(capsys):
    compare_ids.print_duplicate_ids(
        hit(name, f"line\n{i:04}") for name in ("left", "right") for i in range(1001)
    )
    output = capsys.readouterr().out
    assert r"line\n0000" in output and r"line\n1000" in output
    assert "Total documents: 2002" in output and "Duplicate IDs: 1001" in output


def test_incomplete_scan_cannot_report_success(capsys):
    def interrupted():
        yield hit("one", "abc")
        raise RuntimeError("shard failed")

    with pytest.raises(RuntimeError, match="shard failed"):
        compare_ids.print_duplicate_ids(interrupted())
    assert not capsys.readouterr().out
