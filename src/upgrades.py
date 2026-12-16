"""Versioned, ordered upgrade scripts for stored statistics resources."""

from collections.abc import Callable, Mapping
import logging
from typing import Any

from elasticsearch9 import NotFoundError

from IndexStatistics import LEGACY_HOURLY_SIZE_FIELDS, LEGACY_SIZE_FIELDS, REMOVED_TIMESTAMP_FIELDS


LOGGER = logging.getLogger(__name__)

UpgradeScript = Callable[[Any, Mapping[str, Any]], None]
STATISTICS_VERSION_MIGRATION = "statistics_version_migrated"
BYTE_SIZE_MIGRATION = "statistics_bytes_migrated"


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


def update_rollover_templates(
    indices, index_names: tuple[str, ...], additions: Mapping[str, Any], removed: tuple[str, ...]
) -> None:
    """Update managed fields without replacing unrelated template settings."""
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
            updated = {**properties, **additions}
            for field in removed:
                updated.pop(field, None)
            if updated == properties:
                continue
            template_mappings["properties"] = updated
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
    update_rollover_templates(indices, index_names, {"statistics_version": version_mapping}, ("version",))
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


BYTE_SIZE_SCRIPT = """
    boolean changed = false;
    for (def entry : params.conversions.entrySet()) {
        def old = entry.getKey();
        if (!ctx._source.containsKey(old)) continue;
        def value = ctx._source.remove(old);
        def target = entry.getValue()[0];
        if (value != null && ctx._source[target] == null) {
            long factor = entry.getValue()[1];
            ctx._source[target] = value * factor;
        }
        changed = true;
    }
    if (params.primary) {
        if (ctx._source.time_range == null && ctx._source.timestamp_min != null
                && ctx._source.timestamp_max != null) {
            ctx._source.time_range = (ctx._source.timestamp_max - ctx._source.timestamp_min) / 1000.0;
        }
        for (def field : params.removed) {
            if (ctx._source.containsKey(field)) {
                ctx._source.remove(field);
                changed = true;
            }
        }
        if (ctx._source.docs_per_hour != null) {
            double rate = ctx._source.docs_per_hour;
            double rounded = Math.rint(rate * 10.0) / 10.0;
            if (rounded != rate) {
                ctx._source.docs_per_hour = rounded;
                changed = true;
            }
        }
    }
    if (!changed) ctx.op = 'noop';
"""


def pending_size_mappings(indices, name, fields, obsolete):
    """Select concrete generations that still need mappings or a document rewrite."""
    response = indices.get_mapping(
        index=name, allow_no_indices=True, ignore_unavailable=True, expand_wildcards="none",
    )
    pending = {}
    for index, item in response.items():
        mapping = item["mappings"]
        properties = mapping.get("properties", {})
        meta = mapping.get("_meta", {})
        missing = {key: value for key, value in fields.items() if key not in properties}
        legacy = mapping.get("dynamic") != "strict" or not properties.keys().isdisjoint(obsolete)
        if missing or (legacy and not meta.get(BYTE_SIZE_MIGRATION)):
            pending[index] = (missing, meta)
    return pending


def migrate_size_fields(client, name, mappings, conversions, *, primary=False):
    """Update a rollover template first, then rewrite each affected generation once."""
    fields = {target: mappings["properties"][target] for target, _ in conversions.values()}
    removed = REMOVED_TIMESTAMP_FIELDS if primary else ()
    if primary:
        fields["time_range"] = mappings["properties"]["time_range"]
    obsolete = (*conversions, *removed)
    indices = client.indices
    if not pending_size_mappings(indices, name, fields, obsolete):
        return

    update_rollover_templates(indices, (name,), fields, obsolete)
    # Resolve aliases again in case of a rollover during the template update.
    pending = pending_size_mappings(indices, name, fields, obsolete)
    for index, (missing, meta) in pending.items():
        if missing:
            indices.put_mapping(index=index, properties=missing)
        if meta.get(BYTE_SIZE_MIGRATION):
            continue
        indices.refresh(index=index)
        result = client.options(request_timeout=None, max_retries=0).update_by_query(
            index=index, conflicts="abort", refresh=True,
            script={
                "lang": "painless",
                "source": BYTE_SIZE_SCRIPT,
                "params": {"primary": primary, "conversions": conversions, "removed": removed},
            },
        )
        if result["timed_out"] or result["failures"] or result["version_conflicts"]:
            raise RuntimeError(f"Upgrade 0.18.0 did not complete for {index}: {result}")
        indices.put_mapping(index=index, meta={**meta, BYTE_SIZE_MIGRATION: True})
        LOGGER.info("Migrated size metrics in %s documents in %s", result["updated"], index)


@upgrade("0.18.0", before_version_lookup=True)
def upgrade_0_18_0(statistics_es_client, config: Mapping[str, Any]) -> None:
    """Migrate both destinations, including historical data when LOG_HOURLY is off."""
    from setup import HOURLY_INDICES_STATISTICS_MAPPINGS, INDICES_STATISTICS_MAPPINGS

    migrate_size_fields(
        statistics_es_client, config.get("indices_statistics_index_name", "indices_statistics"),
        INDICES_STATISTICS_MAPPINGS, LEGACY_SIZE_FIELDS, primary=True,
    )
    migrate_size_fields(
        statistics_es_client,
        config.get("indices_statistics_hourly_index_name", "indices_statistics_hourly"),
        HOURLY_INDICES_STATISTICS_MAPPINGS, LEGACY_HOURLY_SIZE_FIELDS,
    )


def run_upgrades_module(es_client, config: Mapping[str, Any]) -> None:
    """Run all pending upgrades as an explicitly selected application module."""
    LOGGER.debug("Running run_upgrades_module")
    from common import get_statistics_elasticsearch_client
    from common import get_statistics_kibana_settings
    from common import run_pending_upgrades
    from setup import upgrade_kibana_assets

    run_pending_upgrades(get_statistics_elasticsearch_client(es_client, config), config)
    if get_statistics_kibana_settings(config) is not None:
        upgrade_kibana_assets(config)


def main() -> None:
    """Run the upgrades module from the command line or Docker entrypoint."""
    LOGGER.debug("Running main")
    from action_registry import UPGRADES_MODULE
    from arg_parser import ArgParser
    from common import run_statistics_script

    config = ArgParser(ArgParser.UPGRADES).get_config()
    run_statistics_script(
        run_upgrades_module,
        config,
        record_run=True,
        module_name=UPGRADES_MODULE,
    )


if __name__ == "__main__":
    main()
