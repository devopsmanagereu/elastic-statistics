"""Unit tests for module dispatch in the common Docker entrypoint."""

from types import SimpleNamespace

import pytest

import entrypoint


@pytest.mark.unit
def test_runner_dispatches_selected_modules_in_required_order():
    """Verify selected modules run index, snapshot, then analytics scripts."""
    assert entrypoint.get_runner_scripts(
        {
            "data_analytics": ("analysis1",),
            "snapshot_statistics": None,
            "indices_statistics": ("is",),
        }
    ) == (
        "indices_statistics.py",
        "snapshots_statistics.py",
        "data_analytics.py",
    )


@pytest.mark.unit
def test_entrypoint_forwards_arguments_to_every_selected_module(monkeypatch):
    """Verify selected module runners receive the original CLI options in order."""
    calls = []

    class StubParser:
        """Return parsed module selections without consulting environment settings."""

        INDICES_STATISTICS = "indices_statistics"

        def __init__(self, profile, argv):
            assert profile == self.INDICES_STATISTICS
            assert argv == [
                "--modules",
                "indices_statistics,snapshot_statistics,data_analytics[analysis1]",
            ]

        def get_config(self):
            return {
                "modules": {
                    "indices_statistics": None,
                    "snapshot_statistics": None,
                    "data_analytics": ("analysis1",),
                }
            }

    def record_subprocess(command, *, check):
        calls.append((command, check))
        return SimpleNamespace(returncode=0)

    arguments = [
        "--modules",
        "indices_statistics,snapshot_statistics,data_analytics[analysis1]",
    ]
    monkeypatch.setattr(entrypoint, "ArgParser", StubParser)
    monkeypatch.setattr(entrypoint.subprocess, "run", record_subprocess)

    assert entrypoint.main(arguments) == 0
    assert [command[1].split("/")[-1] for command, _ in calls] == [
        "indices_statistics.py",
        "snapshots_statistics.py",
        "data_analytics.py",
    ]
    assert all(command[2:] == arguments for command, _ in calls)
    assert all(check is True for _, check in calls)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("endpoint", "expected_arguments"),
    (
        ("setup", ["--help"]),
        ("setup_elasticsearch", ["setup_elasticsearch", "--help"]),
        ("setup_kibana", ["setup_kibana", "--help"]),
        ("delete_all_assets", ["delete_all_assets", "--help"]),
    ),
)
def test_entrypoint_runs_setup_endpoints_without_parsing_runtime_modules(
    monkeypatch,
    endpoint,
    expected_arguments,
):
    """Verify every setup endpoint is forwarded directly to setup.py."""
    calls = []

    def record_subprocess(command, *, check):
        calls.append((command, check))
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(entrypoint.subprocess, "run", record_subprocess)

    assert entrypoint.main([endpoint, "--help"]) == 0
    assert calls[0][0][1].endswith("/src/setup.py")
    assert calls[0][0][2:] == expected_arguments
    assert calls[0][1] is True


@pytest.mark.unit
@pytest.mark.parametrize(
    "module_name",
    ("indices_statistics", "snapshot_statistics", "data_analytics", "upgrades"),
)
def test_entrypoint_runs_an_explicit_module(monkeypatch, module_name):
    """Verify Docker commands can directly select any supported module."""
    calls = []

    def record_subprocess(command, *, check):
        calls.append((command, check))
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(entrypoint.subprocess, "run", record_subprocess)

    assert entrypoint.main([module_name, "--help"]) == 0
    assert calls[0][0][1].endswith(f"/src/{entrypoint.MODULE_SCRIPTS[module_name]}")
    assert calls[0][0][2:] == ["--help"]
    assert calls[0][1] is True
