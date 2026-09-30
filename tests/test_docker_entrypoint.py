"""Unit tests for action-to-runner dispatch in the Docker entry point."""

from types import SimpleNamespace

import pytest

from action_registry import DATA_ANALYTICS_ACTIONS
from action_registry import INDICES_STATISTICS_ACTIONS
from action_registry import SNAPSHOTS_STATISTICS_ACTIONS
from data_analytics import get_actions as get_data_analytics_actions
import docker_entrypoint
from indices_statistics import get_actions as get_indices_statistics_actions
from snapshots_statistics import get_actions as get_snapshots_statistics_actions


@pytest.mark.unit
def test_statistics_runners_expose_their_supported_actions():
    """Verify each runner declares the actions it owns."""
    assert get_indices_statistics_actions() == INDICES_STATISTICS_ACTIONS
    assert get_snapshots_statistics_actions() == SNAPSHOTS_STATISTICS_ACTIONS
    assert get_data_analytics_actions() == DATA_ANALYTICS_ACTIONS


@pytest.mark.unit
def test_runner_dispatches_requested_actions_in_required_order():
    """Verify an action set selects index, snapshot, then analytics runners."""
    assert docker_entrypoint.get_runner_scripts(["is", "ss", "nolc"]) == (
        "indices_statistics.py",
        "snapshots_statistics.py",
        "data_analytics.py",
    )


@pytest.mark.unit
def test_entrypoint_forwards_arguments_to_every_selected_runner(monkeypatch):
    """Verify selected runners receive the same options in execution order."""
    calls = []

    class StubParser:
        """Return a parsed action set without consulting environment settings."""

        INDICES_STATISTICS = "indices_statistics"

        def __init__(self, profile, argv):
            assert profile == self.INDICES_STATISTICS
            assert argv == ["--actions", "is,ss,nolc"]

        def get_config(self):
            return {"actions": ["is", "ss", "nolc"]}

    def record_subprocess(command, *, check):
        calls.append((command, check))
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(docker_entrypoint, "ArgParser", StubParser)
    monkeypatch.setattr(docker_entrypoint.subprocess, "run", record_subprocess)

    assert docker_entrypoint.main(["--actions", "is,ss,nolc"]) == 0
    assert [command[1].split("/")[-1] for command, _ in calls] == [
        "indices_statistics.py",
        "snapshots_statistics.py",
        "data_analytics.py",
    ]
    assert all(command[2:] == ["--actions", "is,ss,nolc"] for command, _ in calls)
    assert all(check is True for _, check in calls)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("endpoint", "expected_arguments"),
    (
        ("setup", ["--help"]),
        ("setup_elasticsearch", ["setup_elasticsearch", "--help"]),
        ("setup_kibana", ["setup_kibana", "--help"]),
    ),
)
def test_entrypoint_runs_setup_endpoints_without_parsing_runtime_actions(
    monkeypatch,
    endpoint,
    expected_arguments,
):
    """Verify every setup endpoint is forwarded directly to setup.py."""
    calls = []

    def record_subprocess(command, *, check):
        calls.append((command, check))
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(docker_entrypoint.subprocess, "run", record_subprocess)

    assert docker_entrypoint.main([endpoint, "--help"]) == 0
    assert calls[0][0][1].endswith("/src/setup.py")
    assert calls[0][0][2:] == expected_arguments
    assert calls[0][1] is True
