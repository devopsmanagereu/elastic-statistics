"""Dispatch configured actions to their statistics runners inside the image."""

from collections.abc import Iterable, Sequence
from pathlib import Path
import subprocess
import sys

from arg_parser import ArgParser
from data_analytics import get_actions as get_data_analytics_actions
from indices_statistics import get_actions as get_indices_statistics_actions
from snapshots_statistics import get_actions as get_snapshots_statistics_actions


RUNNERS = (
    ("indices_statistics.py", get_indices_statistics_actions),
    ("snapshots_statistics.py", get_snapshots_statistics_actions),
    ("data_analytics.py", get_data_analytics_actions),
)
SOURCE_DIRECTORY = Path(__file__).resolve().parents[1] / "src"
SETUP_ENDPOINTS = frozenset(
    ("setup", "setup_elasticsearch", "setup_kibana")
)


def get_runner_scripts(actions: Iterable[str]) -> tuple[str, ...]:
    """Return scripts selected by actions in their required execution order."""
    selected_actions = frozenset(actions)
    return tuple(
        script_name
        for script_name, get_actions in RUNNERS
        if selected_actions.intersection(get_actions())
    )


def main(argv: Sequence[str] | None = None) -> int:
    """Run every selected statistics script, forwarding all command-line options."""
    arguments = list(sys.argv[1:] if argv is None else argv)
    if arguments[:1] and arguments[0] in SETUP_ENDPOINTS:
        setup_arguments = arguments[1:] if arguments[0] == "setup" else arguments
        subprocess.run(
            [sys.executable, str(SOURCE_DIRECTORY / "setup.py"), *setup_arguments],
            check=True,
        )
        return 0

    config = ArgParser(ArgParser.INDICES_STATISTICS, argv=arguments).get_config()

    for script_name in get_runner_scripts(config["actions"]):
        subprocess.run(
            [sys.executable, str(SOURCE_DIRECTORY / script_name), *arguments],
            check=True,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
