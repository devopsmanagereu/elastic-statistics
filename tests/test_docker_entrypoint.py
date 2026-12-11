"""Unit tests for module dispatch in the common Docker entrypoint."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import entrypoint
from common import ConfigurationError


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
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    monkeypatch.setenv("MODULES", "indices_statistics")

    def record_subprocess(command, *, check):
        calls.append((command, check))
        return SimpleNamespace(returncode=0)

    arguments = [
        "--modules",
        "indices_statistics,snapshot_statistics,data_analytics[analysis1]",
        "--host", "https://source.example.test",
        "--port", "9200",
        "--username", "test-user",
        "--password", "test-password",
        "--s3-repository-name", "test-repository",
    ]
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
    ("environment_modules", "selector_arguments"),
    (
        ("delete_all_assets", []),
        ("indices_statistics", ["--modules=delete_all_assets"]),
    ),
)
def test_entrypoint_dispatches_selected_asset_deletion(
    monkeypatch, tmp_path, environment_modules, selector_arguments
):
    """Verify the module selector invokes only the existing asset deletion endpoint."""
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    monkeypatch.setenv("MODULES", environment_modules)
    runner = Mock()
    monkeypatch.setattr(entrypoint.subprocess, "run", runner)
    setup_arguments = ["--backup-assets", str(tmp_path)] if selector_arguments else []

    assert entrypoint.main([*selector_arguments, *setup_arguments]) == 0
    runner.assert_called_once_with(
        [
            entrypoint.sys.executable,
            str(entrypoint.SOURCE_DIRECTORY / "setup.py"),
            "delete_all_assets",
            *setup_arguments,
        ],
        check=True,
    )


@pytest.mark.unit
@pytest.mark.parametrize(
    "modules", ("delete_all_assets,snapshot_statistics", "delete_all_assets[ps]")
)
def test_entrypoint_rejects_mixed_asset_deletion_selection(monkeypatch, modules):
    """Reject deletion selections that would mix asset removal with other work."""
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    monkeypatch.setenv("MODULES", modules)
    runner = Mock()
    monkeypatch.setattr(entrypoint.subprocess, "run", runner)

    with pytest.raises(ConfigurationError, match="Select delete_all_assets on its own"):
        entrypoint.main([])

    runner.assert_not_called()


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
