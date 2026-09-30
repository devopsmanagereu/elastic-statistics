"""Set up the local e2e environment and run every end-to-end scenario."""

from pathlib import Path
import subprocess
import sys


TESTS_DIRECTORY = Path(__file__).resolve().parents[1]
E2E_ENVIRONMENT_SCRIPT = Path(__file__).with_name("e2e_test_environment.py")


def main() -> int:
    """Set up resources from the e2e .env file, then run all e2e tests."""
    try:
        subprocess.run(
            [sys.executable, str(E2E_ENVIRONMENT_SCRIPT), "setup"],
            cwd=TESTS_DIRECTORY,
            check=True,
        )
        subprocess.run(
            [
                sys.executable,
                "-m",
                "pytest",
                "-m",
                "e2e",
                "--log-cli-level=INFO",
                "e2e_tests",
            ],
            cwd=TESTS_DIRECTORY,
            check=True,
        )
    except subprocess.CalledProcessError as error:
        return error.returncode
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
