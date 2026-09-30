"""Unit tests for the full-suite runner's report and Compose parsing helpers."""

from datetime import UTC
from datetime import datetime

import pytest

import run_all_tests


@pytest.mark.unit
def test_parse_compose_services_accepts_array_and_line_formats():
    """Verify health polling supports both JSON formats emitted by Compose."""
    service = '{"Service": "es01", "Health": "healthy"}'

    assert run_all_tests.parse_compose_services(f"[{service}]") == [
        {"Service": "es01", "Health": "healthy"}
    ]
    assert run_all_tests.parse_compose_services(f"{service}\n{service}") == [
        {"Service": "es01", "Health": "healthy"},
        {"Service": "es01", "Health": "healthy"},
    ]


@pytest.mark.unit
def test_write_report_uses_the_versioned_file_name(tmp_path, monkeypatch):
    """Verify the runner writes its result into the ignored report directory."""
    monkeypatch.setattr(run_all_tests, "REPORT_DIRECTORY", tmp_path)
    step = run_all_tests.StepResult(
        name="Unit tests",
        command="python -m pytest -m unit",
        status="passed",
        duration_seconds=1.25,
    )

    report_path = run_all_tests.write_report(
        "0.2.0",
        datetime(2026, 9, 24, tzinfo=UTC),
        [step],
        exit_code=0,
    )

    assert report_path == tmp_path / "test_report_0.2.0.md"
    assert "Result: **PASSED**" in report_path.read_text()
    assert "Unit tests | PASSED | 1.25s" in report_path.read_text()
