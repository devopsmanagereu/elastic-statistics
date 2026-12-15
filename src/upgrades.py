"""Versioned, ordered upgrade scripts for stored statistics resources."""

from collections.abc import Callable, Mapping
import logging
from typing import Any

from elasticsearch9 import NotFoundError


LOGGER = logging.getLogger(__name__)

UpgradeScript = Callable[[Any, Mapping[str, Any]], None]
STATISTICS_VERSION_MIGRATION = "statistics_version_migrated"


def upgrade(version: str, *, before_version_lookup: bool = False):
    """Mark one function as the upgrade script introduced in ``version``."""
    LOGGER.debug("Running upgrade")

    def decorate(function: UpgradeScript) -> UpgradeScript:
        """Attach the target application version to one upgrade function."""
        LOGGER.debug("Running upgrade.decorate")
        setattr(function, "upgrade_version", version)
        setattr(function, "before_version_lookup", before_version_lookup)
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


def update_statistics_version_templates(
    indices, index_names: tuple[str, ...], version_mapping: Mapping[str, Any]
) -> None:
    """Apply the new field to any existing managed rollover templates."""
    LOGGER.debug("Running update_statistics_version_templates")
    for index_name in index_names:
        template_name = f"{index_name}-template"
        try:
            templates = indices.get_index_template(name=template_name)["index_templates"]
        except NotFoundError:
            continue
        for definition in templates:
            template = definition["index_template"]
            template_mappings = template.setdefault("template", {}).setdefault("mappings", {})
            properties = template_mappings.setdefault("properties", {})
            if (
                properties.get("statistics_version") == version_mapping
                and "version" not in properties
            ):
                continue
            properties["statistics_version"] = version_mapping
            properties.pop("version", None)
            # Elasticsearch returns these timestamps on GET but rejects them on PUT.
            for field in (
                "created_date", "created_date_millis", "modified_date", "modified_date_millis"
            ):
                template.pop(field, None)
            indices.put_index_template(name=definition["name"], body=template)


def get_pending_statistics_version_indices(
    indices, index_names: tuple[str, ...]
) -> dict[str, tuple[Mapping[str, Any], bool]]:
    """Find concrete indices whose mappings or stored documents need the upgrade."""
    LOGGER.debug("Running get_pending_statistics_version_indices")
    response = indices.get_mapping(
        index=index_names, allow_no_indices=True, ignore_unavailable=True,
        expand_wildcards="none",
    )
    pending = {}
    for name, definition in response.items():
        mapping = definition["mappings"]
        properties = mapping.get("properties", {})
        may_have_legacy_version = "version" in properties or mapping.get("dynamic") != "strict"
        already_migrated = mapping.get("_meta", {}).get(STATISTICS_VERSION_MIGRATION)
        if "statistics_version" not in properties or (may_have_legacy_version and not already_migrated):
            pending[name] = (mapping, may_have_legacy_version)
    return pending


@upgrade("0.17.0", before_version_lookup=True)
def upgrade_0_17_0(statistics_es_client, config: Mapping[str, Any]) -> None:
    """Rename stored version values before using the run log to select upgrades."""
    LOGGER.debug("Running upgrade_0_17_0")
    from setup import RUN_LOG_MAPPINGS, get_managed_index_names

    index_names = get_managed_index_names(config)
    indices = statistics_es_client.indices
    pending = get_pending_statistics_version_indices(indices, index_names)
    if not pending:
        return

    version_mapping = RUN_LOG_MAPPINGS["properties"]["statistics_version"]
    update_statistics_version_templates(indices, index_names, version_mapping)
    # Resolve aliases again after changing the templates in case a write index rolled over.
    pending = get_pending_statistics_version_indices(indices, index_names)
    for index_name, (mapping, may_have_legacy_version) in pending.items():
        if mapping.get("properties", {}).get("statistics_version") != version_mapping:
            indices.put_mapping(
                index=index_name, properties={"statistics_version": version_mapping}
            )
        if not may_have_legacy_version:
            continue

        indices.refresh(index=index_name)
        result = statistics_es_client.options(request_timeout=None, max_retries=0).update_by_query(
            index=index_name,
            conflicts="abort",
            refresh=True,
            script={
                "lang": "painless",
                "source": """
                    if (ctx._source.containsKey('version')) {
                        def previousVersion = ctx._source.remove('version');
                        if (ctx._source.statistics_version == null) {
                            ctx._source.statistics_version = previousVersion;
                        }
                    } else {
                        ctx.op = 'noop';
                    }
                """,
            },
        )
        if result["timed_out"] or result["failures"] or result["version_conflicts"]:
            raise RuntimeError(f"Upgrade 0.17.0 did not complete for {index_name}: {result}")
        indices.put_mapping(
            index=index_name,
            meta={**mapping.get("_meta", {}), STATISTICS_VERSION_MIGRATION: True},
        )
        LOGGER.info(
            "Migrated statistics_version in %s documents in %s", result["updated"], index_name
        )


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

    config = ArgParser(ArgParser.SETUP_ELASTICSEARCH).get_config()
    run_statistics_script(
        run_upgrades_module,
        config,
        record_run=True,
        module_name=UPGRADES_MODULE,
    )


if __name__ == "__main__":
    main()
