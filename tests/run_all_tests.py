"""Run unit and end-to-end tests and write a versioned Markdown report."""

from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
import json
from pathlib import Path
import shlex
import subprocess
import sys
from time import monotonic
from time import sleep
import tomllib


TESTS_DIRECTORY = Path(__file__).resolve().parent
PROJECT_DIRECTORY = TESTS_DIRECTORY.parent
E2E_TESTS_DIRECTORY = TESTS_DIRECTORY / "e2e_tests"
E2E_ENVIRONMENT_SCRIPT = E2E_TESTS_DIRECTORY / "e2e_test_environment.py"
E2E_RUNNER_SCRIPT = E2E_TESTS_DIRECTORY / "run_all_e2e_tests.py"
REPORT_DIRECTORY = TESTS_DIRECTORY / "test_report"
ES01_HEALTH_TIMEOUT_SECONDS = 300
ES01_HEALTH_POLL_SECONDS = 2


@dataclass(frozen=True)
class StepResult:
    """Describe one command or readiness check performed by the test runner."""

    name: str
    command: str
    status: str
    duration_seconds: float


class StepFailure(RuntimeError):
    """Stop the test run after a command reports an unsuccessful exit status."""

    def __init__(self, step: StepResult, return_code: int) -> None:
        super().__init__(f"{step.name} failed with exit code {return_code}.")
        self.step = step
        self.return_code = return_code


def get_project_version() -> str:
    """Read the project version used in the report file name."""
    with (PROJECT_DIRECTORY / "pyproject.toml").open("rb") as project_file:
        return str(tomllib.load(project_file)["project"]["version"])


def run_step(name: str, command: list[str], results: list[StepResult]) -> None:
    """Run one command, record it, and stop on a non-zero exit code."""
    command_text = shlex.join(command)
    print(f"\n==> {name}\n{command_text}")
    started_at = monotonic()
    completed = subprocess.run(command, cwd=TESTS_DIRECTORY, check=False)
    step = StepResult(
        name=name,
        command=command_text,
        status="passed" if completed.returncode == 0 else "failed",
        duration_seconds=monotonic() - started_at,
    )
    results.append(step)
    if completed.returncode != 0:
        raise StepFailure(step, completed.returncode)


def parse_compose_services(output: str) -> list[dict]:
    """Parse Docker Compose JSON emitted either as a list or one object per line."""
    normalized_output = output.strip()
    if not normalized_output:
        return []
    try:
        parsed_output = json.loads(normalized_output)
    except json.JSONDecodeError:
        services = []
        for line in normalized_output.splitlines():
            try:
                services.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        return services
    return parsed_output if isinstance(parsed_output, list) else [parsed_output]


def es01_is_healthy() -> bool:
    """Return whether Compose reports the es01 service as healthy."""
    completed = subprocess.run(
        ["docker", "compose", "ps", "--format", "json", "es01"],
        cwd=E2E_TESTS_DIRECTORY,
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        return False
    return any(
        service.get("Service") == "es01"
        and str(service.get("Health", "")).lower() == "healthy"
        for service in parse_compose_services(completed.stdout)
    )


def wait_for_es01_health(results: list[StepResult]) -> None:
    """Wait until the es01 container reaches the Docker healthy state."""
    print("\n==> Waiting for es01 to become healthy")
    started_at = monotonic()
    deadline = started_at + ES01_HEALTH_TIMEOUT_SECONDS
    while monotonic() < deadline:
        if es01_is_healthy():
            results.append(
                StepResult(
                    name="Wait for es01 health",
                    command="docker compose ps --format json es01",
                    status="passed",
                    duration_seconds=monotonic() - started_at,
                )
            )
            return
        sleep(ES01_HEALTH_POLL_SECONDS)

    step = StepResult(
        name="Wait for es01 health",
        command="docker compose ps --format json es01",
        status="failed",
        duration_seconds=monotonic() - started_at,
    )
    results.append(step)
    raise StepFailure(step, 1)


def write_report(
    version: str,
    started_at: datetime,
    results: list[StepResult],
    exit_code: int,
) -> Path:
    """Write the run status and executed steps to the versioned Markdown report."""
    REPORT_DIRECTORY.mkdir(parents=True, exist_ok=True)
    report_path = REPORT_DIRECTORY / f"test_report_{version}.md"
    result = "PASSED" if exit_code == 0 else "FAILED"
    lines = [
        f"# Test report {version}",
        "",
        f"- Started: {started_at.isoformat()}",
        f"- Result: **{result}**",
        "",
        "| Step | Status | Duration | Command |",
        "| --- | --- | ---: | --- |",
    ]
    lines.extend(
        "| {name} | {status} | {duration:.2f}s | `{command}` |".format(
            name=step.name,
            status=step.status.upper(),
            duration=step.duration_seconds,
            command=step.command.replace("|", "\\|"),
        )
        for step in results
    )
    report_path.write_text("\n".join(lines) + "\n")
    return report_path


def main() -> int:
    """Run the full test suite after preparing the e2e environment."""
    version = get_project_version()
    started_at = datetime.now(UTC)
    results: list[StepResult] = []
    exit_code = 0

    try:
        run_step(
            "Unit tests",
            [sys.executable, "-m", "pytest", "-m", "unit"],
            results,
        )
        run_step(
            "Initialize e2e environment",
            [sys.executable, str(E2E_ENVIRONMENT_SCRIPT), "init"],
            results,
        )
        wait_for_es01_health(results)
        run_step(
            "End-to-end tests",
            [sys.executable, str(E2E_RUNNER_SCRIPT)],
            results,
        )
    except StepFailure as error:
        print(error, file=sys.stderr)
        exit_code = error.return_code
    except OSError as error:
        print(f"Unable to run the test suite: {error}", file=sys.stderr)
        exit_code = 1
    finally:
        report_path = write_report(version, started_at, results, exit_code)
        print(f"\nTest report written to {report_path}")

    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
