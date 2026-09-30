"""Unit tests for the end-to-end test-suite runner."""

from types import SimpleNamespace

import pytest

from e2e_tests import run_all_e2e_tests


@pytest.mark.unit
def test_e2e_runner_sets_up_resources_before_running_tests(monkeypatch):
    """Verify the test environment setup command runs before pytest."""
    calls = []

    def record_subprocess(command, *, cwd, check):
        calls.append({"command": command, "cwd": cwd, "check": check})
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(run_all_e2e_tests.subprocess, "run", record_subprocess)

    assert run_all_e2e_tests.main() == 0
    assert calls == [
        {
            "command": [
                run_all_e2e_tests.sys.executable,
                str(run_all_e2e_tests.E2E_ENVIRONMENT_SCRIPT),
                "setup",
            ],
            "cwd": run_all_e2e_tests.TESTS_DIRECTORY,
            "check": True,
        },
        {
            "command": [
                run_all_e2e_tests.sys.executable,
                "-m",
                "pytest",
                "-m",
                "e2e",
                "--log-cli-level=INFO",
                "e2e_tests",
            ],
            "cwd": run_all_e2e_tests.TESTS_DIRECTORY,
            "check": True,
        },
    ]
