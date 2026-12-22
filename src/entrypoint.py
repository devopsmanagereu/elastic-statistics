"""Dispatch configured modules to their command-line programs."""

from collections.abc import Mapping, Sequence
import logging
from pathlib import Path
import subprocess
import sys

from action_registry import COMPARE_IDS_MODULE
from action_registry import COMPARE_S3_MODULE
from action_registry import DATA_ANALYTICS_MODULE
from action_registry import DELETE_ALL_ASSETS_MODULE
from action_registry import INDICES_STATISTICS_MODULE
from action_registry import MIGRATE_MODULE
from action_registry import REINDEX_MODULE
from action_registry import SETUP_MODULE
from action_registry import SNAPSHOT_STATISTICS_MODULE
from action_registry import STATISTICS_MODULES
from action_registry import UPGRADES_MODULE
from action_registry import VERIFY_SNAPSHOTS_MODULE
from arg_parser import ArgParser
from common import ConfigurationError


LOGGER = logging.getLogger(__name__)

SOURCE_DIRECTORY = Path(__file__).resolve().parent
MODULE_SCRIPTS = {
    INDICES_STATISTICS_MODULE: "indices_statistics.py",
    SNAPSHOT_STATISTICS_MODULE: "snapshots_statistics.py",
    DATA_ANALYTICS_MODULE: "data_analytics.py",
    COMPARE_IDS_MODULE: "compare_ids.py",
    COMPARE_S3_MODULE: "compare_s3.py",
    VERIFY_SNAPSHOTS_MODULE: "verify_snapshots.py",
    SETUP_MODULE: "setup.py",
    UPGRADES_MODULE: "upgrades.py",
    MIGRATE_MODULE: "migrate.py",
    REINDEX_MODULE: "reindex.py",
}
SETUP_ENDPOINTS = frozenset(
    (SETUP_MODULE, "setup_elasticsearch", "setup_kibana", DELETE_ALL_ASSETS_MODULE)
)


def get_runner_scripts(modules: Mapping[str, object]) -> tuple[str, ...]:
    """Return selected statistics-module scripts in their required order."""
    LOGGER.debug("Running get_runner_scripts")
    return tuple(
        MODULE_SCRIPTS[module_name]
        for module_name in STATISTICS_MODULES
        if module_name in modules
    )


def run_script(script_name: str, arguments: Sequence[str]) -> None:
    """Run one source script with the arguments supplied to the entrypoint."""
    LOGGER.debug("Running run_script")
    subprocess.run(
        [sys.executable, str(SOURCE_DIRECTORY / script_name), *arguments],
        check=True,
    )


def run_explicit_module(module_name: str, arguments: Sequence[str]) -> int:
    """Run one module selected as the first Docker command argument."""
    LOGGER.debug("Running run_explicit_module")
    if module_name == SETUP_MODULE:
        run_script(MODULE_SCRIPTS[SETUP_MODULE], arguments)
        return 0
    if module_name in SETUP_ENDPOINTS:
        run_script(MODULE_SCRIPTS[SETUP_MODULE], (module_name, *arguments))
        return 0
    run_script(MODULE_SCRIPTS[module_name], arguments)
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """Run an explicit module or the commands selected by ``MODULES``."""
    LOGGER.debug("Running main")
    arguments = list(sys.argv[1:] if argv is None else argv)
    if arguments and arguments[0].startswith((
        f"{COMPARE_IDS_MODULE}[",
        f"{MIGRATE_MODULE}[", f"{REINDEX_MODULE}[", f"{COMPARE_S3_MODULE}[", f"{VERIFY_SNAPSHOTS_MODULE}[",
    )):
        arguments.insert(0, "--modules")
    if arguments[:1] and arguments[0] in {
        *STATISTICS_MODULES,
        *SETUP_ENDPOINTS,
        UPGRADES_MODULE,
    }:
        return run_explicit_module(arguments[0], arguments[1:])

    modules, remaining_arguments = ArgParser.get_module_selection(arguments)
    if MIGRATE_MODULE in modules:
        return run_explicit_module(MIGRATE_MODULE, arguments)
    if REINDEX_MODULE in modules:
        return run_explicit_module(REINDEX_MODULE, arguments)
    if DELETE_ALL_ASSETS_MODULE in modules:
        if modules != {DELETE_ALL_ASSETS_MODULE: None}:
            raise ConfigurationError(
                "Select delete_all_assets on its own and without a method list."
            )
        return run_explicit_module(DELETE_ALL_ASSETS_MODULE, remaining_arguments)

    config = ArgParser(ArgParser.INDICES_STATISTICS, argv=arguments).get_config()
    special_modules = {SETUP_MODULE, UPGRADES_MODULE}.intersection(config["modules"])
    if special_modules:
        raise ConfigurationError(
            "Run setup or upgrades explicitly, for example: "
            f"entrypoint.py {sorted(special_modules)[0]}."
        )
    for script_name in get_runner_scripts(config["modules"]):
        run_script(script_name, arguments)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
