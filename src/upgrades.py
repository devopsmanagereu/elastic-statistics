"""Versioned, ordered upgrade scripts for stored statistics resources."""

from collections.abc import Callable, Mapping
import logging
from typing import Any


LOGGER = logging.getLogger(__name__)

UpgradeScript = Callable[[Any, Mapping[str, Any]], None]


def upgrade(version: str):
    """Mark one function as the upgrade script introduced in ``version``."""
    LOGGER.debug("Running upgrade")

    def decorate(function: UpgradeScript) -> UpgradeScript:
        """Attach the target application version to one upgrade function."""
        LOGGER.debug("Running upgrade.decorate")
        setattr(function, "upgrade_version", version)
        return function

    return decorate


def get_upgrade_scripts() -> tuple[tuple[str, UpgradeScript], ...]:
    """Return registered upgrade scripts ordered by their target version."""
    LOGGER.debug("Running get_upgrade_scripts")
    scripts = [
        (str(function.upgrade_version), function)
        for function in globals().values()
        if callable(function) and hasattr(function, "upgrade_version")
    ]
    return tuple(sorted(scripts, key=lambda item: version_key(item[0])))


def version_key(version: str) -> tuple[int, ...]:
    """Convert a numeric dotted version into values suitable for ordering."""
    LOGGER.debug("Running version_key")
    try:
        parts = tuple(int(part) for part in version.split("."))
    except ValueError as error:
        raise ValueError(
            f"Upgrade versions must use numeric dotted notation, received {version!r}."
        ) from error
    if not parts:
        raise ValueError("Upgrade versions must not be empty.")
    return parts + (0,) * max(0, 3 - len(parts))


@upgrade("0.6.0")
def upgrade_0_6_0(statistics_es_client, config: Mapping[str, Any]) -> None:
    """Add the lifecycle and run-log mappings introduced with version 0.6.0."""
    LOGGER.debug("Running upgrade_0_6_0")
    # Imports stay local to avoid a module cycle while setup imports common.
    from setup import create_indices_statistics_index
    from setup import create_indices_statistics_log_index
    from setup import create_snapshot_statistics_index

    create_indices_statistics_index(statistics_es_client, config)
    create_snapshot_statistics_index(statistics_es_client, config)
    create_indices_statistics_log_index(statistics_es_client, config)


def run_upgrades_module(es_client, config: Mapping[str, Any]) -> None:
    """Run all pending upgrades as an explicitly selected application module."""
    LOGGER.debug("Running run_upgrades_module")
    from common import get_statistics_elasticsearch_client
    from common import run_pending_upgrades

    run_pending_upgrades(get_statistics_elasticsearch_client(es_client, config), config)


def main() -> None:
    """Run the upgrades module from the command line or Docker entrypoint."""
    LOGGER.debug("Running main")
    from action_registry import UPGRADES_MODULE
    from arg_parser import ArgParser
    from common import run_statistics_script

    config = ArgParser(ArgParser.INDICES_STATISTICS).get_config()
    run_statistics_script(
        run_upgrades_module,
        config,
        record_run=True,
        module_name=UPGRADES_MODULE,
    )


if __name__ == "__main__":
    main()
