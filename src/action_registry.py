"""Central definitions of executable modules and their default methods."""

import logging


LOGGER = logging.getLogger(__name__)

INDICES_STATISTICS_MODULE = "indices_statistics"
SNAPSHOT_STATISTICS_MODULE = "snapshot_statistics"
DATA_ANALYTICS_MODULE = "data_analytics"
COMPARE_IDS_MODULE = "compare_ids"
COMPARE_S3_MODULE = "compare_s3"
VERIFY_SNAPSHOTS_MODULE = "verify_snapshots"
SETUP_MODULE = "setup"
UPGRADES_MODULE = "upgrades"
MIGRATE_MODULE = "migrate"
REINDEX_MODULE = "reindex"
REINDEX_ACTIONS = ("plan", "start", "status", "verify", "finalize", "retry", "cancel", "run", "aliases")
DELETE_ALL_ASSETS_MODULE = "delete_all_assets"

STATISTICS_MODULES = (
    INDICES_STATISTICS_MODULE,
    SNAPSHOT_STATISTICS_MODULE,
    DATA_ANALYTICS_MODULE,
    COMPARE_IDS_MODULE,
    COMPARE_S3_MODULE,
    VERIFY_SNAPSHOTS_MODULE,
)
MODULES = frozenset(
    (*STATISTICS_MODULES, SETUP_MODULE, UPGRADES_MODULE, MIGRATE_MODULE, REINDEX_MODULE, DELETE_ALL_ASSETS_MODULE)
)

DEFAULT_MODULE_METHODS = {
    INDICES_STATISTICS_MODULE: ("is",),
    SNAPSHOT_STATISTICS_MODULE: ("ss",),
    DATA_ANALYTICS_MODULE: ("ps",),
}

SNAPSHOT_REPOSITORY_ANALYTICS_METHODS = frozenset({"ps", "rsid"})


def get_module_methods(config, module_name: str) -> tuple[str, ...]:
    """Return the configured methods for a module, or its default methods."""
    LOGGER.debug("Running get_module_methods")
    configured_modules = config.get("modules")
    if not isinstance(configured_modules, dict):
        return DEFAULT_MODULE_METHODS.get(module_name, ())
    selected_methods = configured_modules.get(module_name)
    if selected_methods is None:
        return DEFAULT_MODULE_METHODS.get(module_name, ())
    return tuple(selected_methods)
