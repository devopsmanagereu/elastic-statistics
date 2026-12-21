"""Create Elasticsearch statistics resources and Kibana dashboards."""

from collections.abc import Mapping, Sequence
from datetime import datetime
import json
import logging
from pathlib import Path
import sys
from typing import Any

from arg_parser import ArgParser
from IndexStatistics import LEGACY_HOURLY_SIZE_FIELDS, LEGACY_SIZE_FIELDS, REMOVED_TIMESTAMP_FIELDS
from common import ConfigurationError
from common import create_kibana_client
from common import get_application_version
from common import get_statistics_elasticsearch_client
from common import KibanaRequestError
from common import run_statistics_script


LOGGER = logging.getLogger(__name__)

ASSETS_DIRECTORY = Path(__file__).resolve().parent.parent / "assets"
ASSET_DIRECTORIES = ("dashboard", "search", "visualization")
INDEX_ASSET_DIRECTORY = "index"
DASHBOARD_ASSET_DIRECTORY = "dashboard"
TOP_ALIASES_DASHBOARD_ASSET = "dashboard/top_aliases_dashboard.ndjson"
HOURLY_DOCUMENTS_DASHBOARD_ASSET = "dashboard/hourly_index_documents_dashboard.ndjson"
INDICES_DATA_VIEW_ID = "elastic-statistics-indices-data-view"
HOURLY_DATA_VIEW_ID = "elastic-statistics-hourly-data-view"
REINDEX_DATA_VIEW_ID = "elastic-statistics-reindex-data-view"
REINDEX_DASHBOARD_ID = "elastic-statistics-reindex"
REINDEX_DASHBOARD_ASSET = "dashboard/reindex_statistics.ndjson"
TOP_ALIASES_DASHBOARD_ID = "elastic-statistics-top-aliases"
HOURLY_DOCUMENTS_DASHBOARD_ID = "elastic-statistics-hourly-index-documents"
HOURLY_SIZE_VISUALIZATION_ID = "elastic-statistics-hourly-index-size-line"
TIME_RANGE_DESCRIPTION = "Difference between first and last @timestamp (seconds)"
INDEX_METADATA_CONFIGURATION_DEFAULTS = {
    "index_metadata_name_prefix": "prefix",
    "index_metadata_name_application": "application",
    "index_metadata_name_ilmseqnum": "ilm_seq_num",
    "index_metadata_name_ilmseqdate": "ilm_seq_date",
}


def load_index_mapping_asset(asset_name: str) -> dict[str, Any]:
    """Load and validate one Elasticsearch mapping declared as an index asset."""
    LOGGER.debug("Running load_index_mapping_asset")
    asset_path = ASSETS_DIRECTORY / INDEX_ASSET_DIRECTORY / asset_name
    try:
        mapping = json.loads(asset_path.read_text(encoding="utf-8"))
    except FileNotFoundError as error:
        raise FileNotFoundError(f"Elasticsearch index asset is missing: {asset_path}.") from error
    except json.JSONDecodeError as error:
        raise ValueError(f"Elasticsearch index asset is invalid: {asset_path}.") from error
    if not isinstance(mapping, dict) or not isinstance(mapping.get("properties"), dict):
        raise ValueError(
            f"Elasticsearch index asset must define a properties object: {asset_path}."
        )
    return mapping


# These mappings are assets so they can be reviewed and deployed independently.
INDICES_STATISTICS_MAPPINGS = load_index_mapping_asset("indices_statistics.json")
HOURLY_INDICES_STATISTICS_MAPPINGS = load_index_mapping_asset(
    "indices_statistics_hourly.json"
)
SNAPSHOT_STATISTICS_MAPPINGS = load_index_mapping_asset("snapshot_statistics.json")
RUN_LOG_MAPPINGS = load_index_mapping_asset("indices_statistics_log.json")
REINDEX_MAPPINGS = load_index_mapping_asset("reindex_statistics.json")


def configuration_differences(
    expected: Mapping[str, Any], actual: Mapping[str, Any], path: str = ""
) -> list[str]:
    """Return declared settings that are missing or different in an existing object."""
    LOGGER.debug("Running configuration_differences")
    differences = []
    for key, expected_value in expected.items():
        key_path = f"{path}.{key}" if path else key
        if key not in actual:
            differences.append(f"{key_path} is missing")
            continue

        actual_value = actual[key]
        if isinstance(expected_value, Mapping):
            if not isinstance(actual_value, Mapping):
                differences.append(
                    f"{key_path} is {actual_value!r}, expected an object"
                )
                continue
            differences.extend(
                configuration_differences(expected_value, actual_value, key_path)
            )
        elif actual_value != expected_value:
            differences.append(
                f"{key_path} is {actual_value!r}, expected {expected_value!r}"
            )
    return differences


def get_replica_count(es_client) -> int:
    """Choose one replica only when the storage cluster has multiple nodes."""
    nodes = es_client.cluster.health(filter_path="number_of_nodes").get("number_of_nodes")
    if type(nodes) is not int or nodes < 1:
        raise ConfigurationError(f"Invalid storage cluster node count: {nodes!r}.")
    replicas = 0 if nodes == 1 else 1
    LOGGER.info("Statistics cluster has %d nodes, setting number_of_replicas=%d", nodes, replicas)
    return replicas


def expected_index_configuration(mappings: Mapping[str, Any], replicas: int) -> dict[str, Any]:
    """Return the subset of index configuration controlled by this project."""
    LOGGER.debug("Running expected_index_configuration")
    return {
        "mappings": dict(mappings),
        "settings": {"index": {"number_of_replicas": str(replicas)}},
    }


def add_missing_mapping_properties(
    es_client,
    index_name: str,
    mappings: Mapping[str, Any],
    existing_configuration: Mapping[str, Any],
) -> None:
    """Add missing stored fields and synchronize managed runtime definitions."""
    LOGGER.debug("Running add_missing_mapping_properties")
    expected_properties = mappings.get("properties")
    existing_mappings = existing_configuration.get("mappings")
    if not isinstance(expected_properties, Mapping) or not isinstance(
        existing_mappings, Mapping
    ):
        return
    existing_properties = existing_mappings.get("properties")
    if not isinstance(existing_properties, dict):
        return

    additions = {
        field_name: field_mapping
        for field_name, field_mapping in expected_properties.items()
        if field_name not in existing_properties
    }
    runtime_additions = {
        field_name: field_mapping
        for field_name, field_mapping in mappings.get("runtime", {}).items()
        if existing_mappings.get("runtime", {}).get(field_name) != field_mapping
    }
    if not additions and not runtime_additions:
        return

    update = {}
    if additions:
        update["properties"] = additions
    if runtime_additions:
        update["runtime"] = runtime_additions
    es_client.indices.put_mapping(index=index_name, **update)
    existing_properties.update(additions)
    if runtime_additions:
        existing_mappings.setdefault("runtime", {}).update(runtime_additions)
    LOGGER.info(
        "Added mapping fields to %s: %s",
        index_name,
        ", ".join(sorted(set(additions) | set(runtime_additions))),
    )


def validate_existing_index(
    es_client, index_name: str, mappings: Mapping[str, Any],
    *, replicas: int, lifecycle: Mapping[str, str] | None = None,
) -> bool:
    """Synchronize replicas and managed mappings, then check the other settings."""
    LOGGER.debug("Running validate_existing_index")
    response = es_client.indices.get(index=index_name)
    try:
        existing_configuration = response[index_name]
    except KeyError as error:
        raise ConfigurationError(
            f"Elasticsearch reported index {index_name!r} as existing but did not "
            "return its configuration."
        ) from error

    add_missing_mapping_properties(
        es_client,
        index_name,
        mappings,
        existing_configuration,
    )
    settings = existing_configuration["settings"]["index"]
    if str(settings.get("number_of_replicas")) != str(replicas):
        es_client.indices.put_settings(index=index_name, settings={"number_of_replicas": replicas})
        settings["number_of_replicas"] = str(replicas)
        LOGGER.info("Updated number_of_replicas to %d on %s", replicas, index_name)

    expected = expected_index_configuration(mappings, replicas)
    if lifecycle is not None:
        expected["settings"]["index"]["lifecycle"] = dict(lifecycle)
    differences = configuration_differences(expected, existing_configuration)
    if differences:
        LOGGER.warning(
            "Index already exists and it is different from current version: %s",
            index_name,
        )
        LOGGER.debug("Index %s differences: %s", index_name, "; ".join(differences))
        return False
    return True


def create_or_validate_index(
    es_client, index_name: str, mappings: Mapping[str, Any], *, replicas: int
) -> None:
    """Create a statistics index or verify it already has the expected settings."""
    LOGGER.debug("Running create_or_validate_index")
    if es_client.indices.exists(index=index_name):
        if validate_existing_index(es_client, index_name, mappings, replicas=replicas):
            LOGGER.info("Index %s already exists with the expected configuration", index_name)
        return

    es_client.indices.create(
        index=index_name,
        mappings=dict(mappings),
        settings={"number_of_replicas": replicas},
    )
    LOGGER.info("Created index %s", index_name)


def create_or_validate_statistics_index(
    es_client,
    index_name: str,
    mappings: Mapping[str, Any],
    ilm_policy: Mapping[str, Any] | None,
    *,
    replicas: int | None = None,
) -> None:
    """Set up a rolling write alias when an ILM policy is configured."""
    LOGGER.debug("Running create_or_validate_statistics_index")
    if replicas is None:
        replicas = get_replica_count(es_client)
    if ilm_policy is None:
        create_or_validate_index(es_client, index_name, mappings, replicas=replicas)
        return

    alias_exists = es_client.indices.exists_alias(name=index_name)
    if not alias_exists and es_client.indices.exists(index=index_name):
        raise ConfigurationError(
            f"Cannot create write alias {index_name!r}: an index or data stream "
            "already uses that name. Migrate it or configure a different index name."
        )

    existing_alias = (
        es_client.indices.get_alias(name=index_name) if alias_exists else {}
    )
    if alias_exists:
        write_indices = [
            name for name, definition in existing_alias.items()
            if definition["aliases"][index_name].get("is_write_index") is True
        ]
        if len(write_indices) != 1:
            raise ConfigurationError(
                f"Alias {index_name!r} must have exactly one explicit write index."
            )

    policy_name = f"{index_name}-policy"
    lifecycle = {"name": policy_name, "rollover_alias": index_name}
    settings = {
        "number_of_replicas": replicas,
        "index.lifecycle.name": policy_name,
        "index.lifecycle.rollover_alias": index_name,
    }
    es_client.ilm.put_lifecycle(name=policy_name, body=dict(ilm_policy))
    es_client.indices.put_index_template(
        name=f"{index_name}-template",
        index_patterns=[f"{index_name}-*"],
        template={"settings": settings, "mappings": dict(mappings)},
    )

    if alias_exists:
        for concrete_index in existing_alias:
            validate_existing_index(
                es_client, concrete_index, mappings, replicas=replicas, lifecycle=lifecycle
            )
        LOGGER.info("Write alias %s already exists", index_name)
        return

    initial_index = f"{index_name}-000001"
    if es_client.indices.exists(index=initial_index):
        raise ConfigurationError(
            f"Cannot bootstrap {index_name!r}: index {initial_index!r} already "
            "exists without the write alias. Restore the alias before running setup."
        )
    es_client.indices.create(
        index=initial_index,
        mappings=dict(mappings),
        settings=settings,
        aliases={index_name: {"is_write_index": True}},
    )
    LOGGER.info("Created index %s with write alias %s", initial_index, index_name)


def create_indices_statistics_index(es_client, config, *, replicas: int | None = None) -> None:
    """Create or validate the primary statistics index."""
    LOGGER.debug("Running create_indices_statistics_index")
    create_or_validate_statistics_index(
        es_client,
        config["indices_statistics_index_name"],
        mappings_with_index_metadata(INDICES_STATISTICS_MAPPINGS, config),
        config.get("indices_statistics_ilm_policy"),
        replicas=replicas,
    )


def mappings_with_index_metadata(
    mappings: Mapping[str, Any], config: Mapping[str, Any]
) -> dict[str, Any]:
    """Return mappings extended with configured index and data-stream metadata fields."""
    LOGGER.debug("Running mappings_with_index_metadata")
    configured_field_names = tuple(
        str(config.get(config_key, default_value)).strip()
        for config_key, default_value in INDEX_METADATA_CONFIGURATION_DEFAULTS.items()
    )
    metadata_fields = configured_field_names
    duplicate_fields = sorted(
        field_name
        for field_name in set(metadata_fields)
        if metadata_fields.count(field_name) > 1
    )
    if duplicate_fields:
        raise ConfigurationError(
            "Index metadata field names must be distinct: "
            + ", ".join(duplicate_fields)
            + "."
        )

    mapping_properties = mappings["properties"]
    # Metadata names are shared by both indices, including older rollover generations.
    reserved = set(mapping_properties).union(
        LEGACY_SIZE_FIELDS, LEGACY_HOURLY_SIZE_FIELDS, REMOVED_TIMESTAMP_FIELDS
    )
    conflicting_fields = sorted(set(metadata_fields).intersection(reserved))
    if conflicting_fields:
        raise ConfigurationError(
            "Index metadata fields cannot replace built-in statistics fields: "
            + ", ".join(conflicting_fields)
            + "."
        )

    configured_mappings = json.loads(json.dumps(mappings))
    configured_mappings["properties"].update(
        {
            field_name: (
                {"type": "date", "format": "yyyy.MM.dd"}
                if config_key == "index_metadata_name_ilmseqdate"
                else {"type": "keyword"}
            )
            for config_key, field_name in zip(
                INDEX_METADATA_CONFIGURATION_DEFAULTS,
                metadata_fields,
                strict=True,
            )
        }
    )
    application_runtime = configured_mappings.get("runtime", {}).get("application")
    if isinstance(application_runtime, dict):
        script = application_runtime.get("script")
        if isinstance(script, dict):
            script.setdefault("params", {})["application_field"] = configured_field_names[1]
    return configured_mappings


def create_hourly_indices_statistics_index(es_client, config, *, replicas: int | None = None) -> None:
    """Create or validate the separate hourly-statistics index."""
    LOGGER.debug("Running create_hourly_indices_statistics_index")
    create_or_validate_statistics_index(
        es_client,
        config["indices_statistics_hourly_index_name"],
        mappings_with_index_metadata(HOURLY_INDICES_STATISTICS_MAPPINGS, config),
        config.get("indices_statistics_hourly_ilm_policy"),
        replicas=replicas,
    )


def create_snapshot_statistics_index(es_client, config, *, replicas: int | None = None) -> None:
    """Create or validate the snapshot-statistics index."""
    LOGGER.debug("Running create_snapshot_statistics_index")
    create_or_validate_statistics_index(
        es_client,
        config["snapshot_statistics_index_name"],
        SNAPSHOT_STATISTICS_MAPPINGS,
        config.get("snapshot_statistics_ilm_policy"),
        replicas=replicas,
    )


def create_indices_statistics_log_index(es_client, config, *, replicas: int | None = None) -> None:
    """Bootstrap run-log storage with the configured ILM policy and write alias."""
    LOGGER.debug("Running create_indices_statistics_log_index")
    log_index_name = config.get("indices_statistics_log")
    if log_index_name:
        ilm_policy = config.get("elastic_statistics_log_ilm_policy")
        if ilm_policy is None:
            raise ConfigurationError(
                "ELASTIC_STATISTICS_LOG_ILM_POLICY must be configured when "
                "ELASTIC_STATISTICS_LOG is set."
            )
        create_or_validate_statistics_index(
            es_client, str(log_index_name), RUN_LOG_MAPPINGS,
            ilm_policy, replicas=replicas,
        )


def setup_elasticsearch(es_client, config) -> None:
    """Create the configured Elasticsearch indices for statistics collection."""
    LOGGER.debug("Running setup_elasticsearch")
    statistics_es_client = get_statistics_elasticsearch_client(es_client, config)
    replicas = get_replica_count(statistics_es_client)
    if config.get("indices_statistics_log"):
        create_indices_statistics_log_index(statistics_es_client, config, replicas=replicas)
    create_indices_statistics_index(statistics_es_client, config, replicas=replicas)
    if config["log_hourly"]:
        create_hourly_indices_statistics_index(statistics_es_client, config, replicas=replicas)
    create_snapshot_statistics_index(statistics_es_client, config, replicas=replicas)
    if history := config.get("reindex_statistics_index_name"):
        create_or_validate_index(statistics_es_client, history, REINDEX_MAPPINGS, replicas=replicas)


def expected_data_view(data_view_id: str, index_name: str) -> dict[str, Any]:
    """Return the data-view settings owned by this project."""
    LOGGER.debug("Running expected_data_view")
    sizes = LEGACY_SIZE_FIELDS if data_view_id == INDICES_DATA_VIEW_ID else LEGACY_HOURLY_SIZE_FIELDS
    formats = {field: {"id": "bytes"} for field, _ in sizes.values()}
    if data_view_id == REINDEX_DATA_VIEW_ID:
        formats = {
            "source_size_in_bytes": {"id": "bytes"},
            "target_size_in_bytes": {"id": "bytes"},
            "saved_bytes": {"id": "bytes"},
            "duration_seconds": {
                "id": "duration", "params": {"inputFormat": "seconds", "outputFormat": "humanize"},
            },
            "progress_ratio": {"id": "percent", "params": {"pattern": "0.0%"}},
        }
    if data_view_id == INDICES_DATA_VIEW_ID:
        formats["time_range"] = {
            "id": "duration",
            "params": {"inputFormat": "seconds", "outputFormat": "humanize"},
        }
    return {
        "id": data_view_id,
        "name": index_name,
        "title": index_name,
        "timeFieldName": "@timestamp",
        "allowNoIndex": True,
        "fieldFormats": formats,
    }


def get_optional_data_view(kibana_client, data_view_id: str) -> dict[str, Any] | None:
    """Return one data view or ``None`` when Kibana reports that it is absent."""
    LOGGER.debug("Running get_optional_data_view")
    try:
        response = kibana_client.request_json(
            "GET", f"/api/data_views/data_view/{data_view_id}"
        )
    except KibanaRequestError as error:
        if error.status_code == 404:
            return None
        raise

    try:
        return response["data_view"]
    except KeyError as error:
        raise ConfigurationError(
            f"Kibana returned no data_view object for {data_view_id!r}."
        ) from error


def matching_data_views(kibana_client, index_name: str) -> list[dict[str, Any]]:
    """Find views whose title or display name could conflict with creation."""
    response = kibana_client.request_json("GET", "/api/data_views")
    data_views = response.get("data_view", response.get("data_views", []))
    if not isinstance(data_views, list):
        raise ConfigurationError("Kibana returned an invalid data-view list response.")

    return [
        data_view
        for data_view in data_views
        if data_view.get("name") == index_name or data_view.get("title") == index_name
    ]


def create_data_view(
    kibana_client, data_view_id: str, index_name: str, *, existing_only: bool = False
) -> str | None:
    """Return the usable view ID, leaving views owned by other users unchanged."""
    LOGGER.debug("Running create_data_view")
    desired_data_view = expected_data_view(data_view_id, index_name)
    existing_data_view = get_optional_data_view(kibana_client, data_view_id)
    if existing_data_view is None:
        if existing_only:
            return None
        matches = matching_data_views(kibana_client, index_name)
        if matches:
            compatible = [
                view["id"] for view in matches
                if view.get("id") and view.get("title") == index_name
                and view.get("timeFieldName") == desired_data_view["timeFieldName"]
            ]
            if len(compatible) == 1:
                LOGGER.info("Reusing Kibana data view %s for %s", compatible[0], index_name)
                return compatible[0]
            LOGGER.warning(
                "Cannot select a unique data view for %s with time field @timestamp. "
                "Conflicting IDs: %s", index_name, [view.get("id") for view in matches],
            )
            return None
        response = kibana_client.request_json(
            "POST", "/api/data_views/data_view", {"data_view": desired_data_view}
        )
        created = response.get("data_view") or get_optional_data_view(kibana_client, data_view_id)
        if not created or not created.get("id"):
            LOGGER.warning("Kibana did not confirm creation of data view %s.", data_view_id)
            return None
        data_view_id = created["id"]
        LOGGER.info("Created Kibana data view %s for %s", data_view_id, index_name)
    else:
        formats = desired_data_view.pop("fieldFormats")
        differences = configuration_differences(desired_data_view, existing_data_view)
        if differences:
            LOGGER.warning(
                "Data view already exists and it is different from current version: %s",
                data_view_id,
            )
            LOGGER.debug(
                "Data-view %s differences: %s",
                data_view_id,
                "; ".join(differences),
            )
            return None
        current = existing_data_view.get("fieldFormats", {})
        obsolete = (
            (*LEGACY_SIZE_FIELDS, *REMOVED_TIMESTAMP_FIELDS)
            if data_view_id == INDICES_DATA_VIEW_ID else
            LEGACY_HOURLY_SIZE_FIELDS if data_view_id == HOURLY_DATA_VIEW_ID else ()
        )
        updated = {key: value for key, value in current.items() if key not in obsolete}
        updated.update(formats)
        if current != updated:
            kibana_client.request_json(
                "POST", f"/api/data_views/data_view/{data_view_id}",
                {"data_view": {"fieldFormats": updated}},
            )

    if desired_data_view["id"] == INDICES_DATA_VIEW_ID:
        attrs = (existing_data_view or {}).get("fieldAttrs", {}).get("time_range", {})
        if attrs.get("customDescription") != TIME_RANGE_DESCRIPTION:
            kibana_client.request_json(
                "POST", f"/api/data_views/data_view/{data_view_id}/fields",
                {"fields": {"time_range": {"customDescription": TIME_RANGE_DESCRIPTION}}},
            )
    return data_view_id


def get_asset_path(asset_name: str) -> Path:
    """Return the bundled asset path, accepting legacy dashboard-only filenames."""
    LOGGER.debug("Running get_asset_path")
    asset_path = ASSETS_DIRECTORY / asset_name
    if asset_path.is_file():
        return asset_path

    legacy_dashboard_path = ASSETS_DIRECTORY / DASHBOARD_ASSET_DIRECTORY / asset_name
    if Path(asset_name).parent == Path(".") and legacy_dashboard_path.is_file():
        return legacy_dashboard_path
    return asset_path


def get_managed_asset_names() -> tuple[str, ...]:
    """Return every bundled saved-object archive from the managed asset folders."""
    LOGGER.debug("Running get_managed_asset_names")
    asset_names = []
    for directory_name in ASSET_DIRECTORIES:
        directory = ASSETS_DIRECTORY / directory_name
        if not directory.exists():
            continue
        asset_names.extend(
            asset_path.relative_to(ASSETS_DIRECTORY).as_posix()
            for asset_path in sorted(directory.glob("*.ndjson"))
        )
    return tuple(asset_names)


def load_dashboard_asset(asset_name: str) -> bytes:
    """Load one exported Kibana saved-object archive from the assets directory."""
    LOGGER.debug("Running load_dashboard_asset")
    asset_path = get_asset_path(asset_name)
    try:
        dashboard = asset_path.read_bytes()
    except FileNotFoundError as error:
        raise FileNotFoundError(
            f"Kibana dashboard asset is missing: {asset_path}."
        ) from error
    if not dashboard.strip():
        raise ValueError(f"Kibana dashboard asset is empty: {asset_path}.")
    return dashboard


def parse_dashboard_asset(asset_name: str) -> list[dict[str, Any]]:
    """Read and validate the saved objects declared in one dashboard asset."""
    LOGGER.debug("Running parse_dashboard_asset")
    try:
        saved_objects = [
            json.loads(line)
            for line in load_dashboard_asset(asset_name).decode("utf-8").splitlines()
            if line.strip()
        ]
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(f"Kibana dashboard asset is invalid: {asset_name}.") from error

    for saved_object in saved_objects:
        if not saved_object.get("type") or not saved_object.get("id"):
            raise ValueError(
                f"Kibana dashboard asset contains an object without type or ID: "
                f"{asset_name}."
            )
    return saved_objects


def get_optional_saved_object(kibana_client, object_type: str, object_id: str):
    """Return one saved object or ``None`` when it is absent from Kibana."""
    LOGGER.debug("Running get_optional_saved_object")
    try:
        return kibana_client.request_json(
            "GET", f"/api/saved_objects/{object_type}/{object_id}"
        )
    except KibanaRequestError as error:
        if error.status_code == 404:
            return None
        raise


def saved_object_configuration(saved_object):
    """Compare dashboard references with or without Kibana's panel namespace."""
    attributes = saved_object.get("attributes", {})
    references = saved_object.get("references", [])
    if saved_object.get("type") == "dashboard" and attributes.get("panelsJSON"):
        panels = json.loads(attributes["panelsJSON"])
        names = {
            f"{panel['panelIndex']}:{panel['panelRefName']}": panel["panelRefName"]
            for panel in panels if "panelIndex" in panel and "panelRefName" in panel
        }
        references = [
            {**ref, "name": names[ref["name"]]} if ref.get("name") in names else ref
            for ref in references
        ]
    return {"attributes": attributes, "references": references}


def import_saved_object_asset(
    kibana_client,
    asset_name: str,
    *,
    overwrite_assets: bool = False,
    asset_label: str = "Kibana asset",
    data_view_ids: Mapping[str, str | None] | None = None,
) -> None:
    """Import one asset archive and replace conflicts only when explicitly enabled."""
    LOGGER.debug("Running import_saved_object_asset")
    expected_saved_objects = parse_dashboard_asset(asset_name)
    # Use the same resolved references for comparison and for the import payload.
    for saved_object in expected_saved_objects:
        for reference in saved_object.get("references", []):
            if reference["type"] != "index-pattern" or not data_view_ids:
                continue
            view_id = reference["id"]
            resolved_id = data_view_ids.get(view_id, view_id)
            if not resolved_id:
                LOGGER.warning("Skipping %s because data view %s is unavailable.", asset_name, view_id)
                return
            reference["id"] = resolved_id
    dashboard = b"".join(
        (json.dumps(obj, separators=(",", ":"), ensure_ascii=False) + "\n").encode("utf-8")
        for obj in expected_saved_objects
    )

    existing_saved_objects = [
        get_optional_saved_object(
            kibana_client, saved_object["type"], saved_object["id"]
        )
        for saved_object in expected_saved_objects
    ]
    if all(saved_object is None for saved_object in existing_saved_objects):
        kibana_client.import_saved_objects(asset_name, dashboard)
        LOGGER.info("Created %s from %s", asset_label.lower(), asset_name)
        return

    if any(saved_object is None for saved_object in existing_saved_objects):
        if overwrite_assets:
            kibana_client.import_saved_objects(asset_name, dashboard, overwrite=True)
            LOGGER.info("Overwrote %s from %s", asset_label.lower(), asset_name)
            return
        LOGGER.warning(
            "%s already exists and it is different from current version", asset_label
        )
        LOGGER.debug("Kibana asset %s is only partially present.", asset_name)
        return

    for expected_saved_object, existing_saved_object in zip(
        expected_saved_objects, existing_saved_objects, strict=True
    ):
        differences = configuration_differences(
            saved_object_configuration(expected_saved_object),
            saved_object_configuration(existing_saved_object),
        )
        if differences:
            if overwrite_assets:
                kibana_client.import_saved_objects(asset_name, dashboard, overwrite=True)
                LOGGER.info("Overwrote %s from %s", asset_label.lower(), asset_name)
                return
            LOGGER.warning(
                "%s already exists and it is different from current version", asset_label
            )
            LOGGER.debug(
                "Dashboard object %s/%s differences: %s",
                expected_saved_object["type"],
                expected_saved_object["id"],
                "; ".join(differences),
            )
            return

    LOGGER.info("%s from %s already has the expected configuration", asset_label, asset_name)


def import_dashboard_asset(
    kibana_client,
    dashboard_id: str,
    asset_name: str,
    *,
    overwrite_assets: bool = False,
    data_view_ids: Mapping[str, str | None] | None = None,
) -> None:
    """Import one dashboard archive and replace conflicts only when explicitly enabled."""
    LOGGER.debug("Running import_dashboard_asset")
    dashboard_ids = {
        saved_object["id"]
        for saved_object in parse_dashboard_asset(asset_name)
        if saved_object["type"] == "dashboard"
    }
    if dashboard_id not in dashboard_ids:
        raise ValueError(
            f"Kibana dashboard asset {asset_name} does not contain dashboard "
            f"{dashboard_id!r}."
        )
    import_saved_object_asset(
        kibana_client,
        asset_name,
        overwrite_assets=overwrite_assets,
        asset_label="Dashboard",
        data_view_ids=data_view_ids,
    )


def get_asset_backup_directory(config: Mapping[str, Any]) -> Path | None:
    """Create and return the requested pre-change asset backup directory."""
    LOGGER.debug("Running get_asset_backup_directory")
    backup_root = config.get("backup_assets", False)
    if not backup_root:
        return None

    backup_root_path = Path(str(backup_root)).expanduser()
    if not backup_root_path.is_dir():
        raise ConfigurationError(
            "BACKUP_ASSETS must be an existing directory: "
            f"{backup_root_path}."
        )

    backup_directory = backup_root_path / (
        f"{datetime.now().strftime('%Y%m%d%H%M%S')}_backup_before_version_"
        f"{get_application_version()}"
    )
    try:
        backup_directory.mkdir()
    except FileExistsError as error:
        raise ConfigurationError(
            f"Asset backup directory already exists: {backup_directory}."
        ) from error
    return backup_directory


def backup_existing_assets(kibana_client, config: Mapping[str, Any]) -> Path | None:
    """Export configured Kibana assets and managed data views before a change."""
    LOGGER.debug("Running backup_existing_assets")
    backup_directory = get_asset_backup_directory(config)
    if backup_directory is None:
        return None

    data_views = []
    for data_view_id in (INDICES_DATA_VIEW_ID, HOURLY_DATA_VIEW_ID, REINDEX_DATA_VIEW_ID):
        data_view = get_optional_data_view(kibana_client, data_view_id)
        if data_view is not None:
            data_views.append(data_view)
    if data_views:
        (backup_directory / "data_views.json").write_text(
            json.dumps(data_views, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )

    for asset_name in get_managed_asset_names():
        existing_objects = [
            {"type": saved_object["type"], "id": saved_object["id"]}
            for saved_object in parse_dashboard_asset(asset_name)
            if get_optional_saved_object(
                kibana_client, saved_object["type"], saved_object["id"]
            )
            is not None
        ]
        if not existing_objects:
            continue
        asset_backup = kibana_client.export_saved_objects(existing_objects)
        if not asset_backup.strip():
            continue
        asset_backup_path = backup_directory / asset_name
        asset_backup_path.parent.mkdir(parents=True, exist_ok=True)
        asset_backup_path.write_bytes(asset_backup)

    LOGGER.info("Backed up managed Kibana assets to %s", backup_directory)
    return backup_directory


def delete_managed_assets(kibana_client) -> None:
    """Delete every saved object bundled by the application, preserving unrelated ones."""
    LOGGER.debug("Running delete_managed_assets")
    deletion_order = {"dashboard": 0, "visualization": 1, "search": 2}
    managed_objects = {
        (saved_object["type"], saved_object["id"])
        for asset_name in get_managed_asset_names()
        for saved_object in parse_dashboard_asset(asset_name)
    }
    for object_type, object_id in sorted(
        managed_objects,
        key=lambda item: (deletion_order.get(item[0], 3), item[0], item[1]),
    ):
        try:
            kibana_client.request_json(
                "DELETE", f"/api/saved_objects/{object_type}/{object_id}"
            )
        except KibanaRequestError as error:
            if error.status_code == 404:
                continue
            raise
        LOGGER.info("Deleted Kibana saved object %s/%s", object_type, object_id)

    for data_view_id in (INDICES_DATA_VIEW_ID, HOURLY_DATA_VIEW_ID, REINDEX_DATA_VIEW_ID):
        try:
            kibana_client.request_json(
                "DELETE", f"/api/data_views/data_view/{data_view_id}"
            )
        except KibanaRequestError as error:
            if error.status_code == 404:
                continue
            raise
        LOGGER.info("Deleted Kibana data view %s", data_view_id)


def get_managed_index_names(config: Mapping[str, Any]) -> tuple[str, ...]:
    """Return configured Elasticsearch indices created and owned by this application."""
    LOGGER.debug("Running get_managed_index_names")
    index_names = [
        str(config.get("indices_statistics_index_name", "indices_statistics")),
        str(
            config.get(
                "indices_statistics_hourly_index_name", "indices_statistics_hourly"
            )
        ),
        str(config.get("snapshot_statistics_index_name", "snapshot_statistics")),
    ]
    if log_index_name := config.get("indices_statistics_log"):
        index_names.append(str(log_index_name))
    if history := config.get("reindex_statistics_index_name"):
        index_names.append(history)
    return tuple(dict.fromkeys(index_names))


def delete_managed_indices(es_client, config: Mapping[str, Any]) -> None:
    """Delete every configured Elasticsearch index created from an index asset."""
    LOGGER.debug("Running delete_managed_indices")
    for index_name in get_managed_index_names(config):
        if not es_client.indices.exists(index=index_name):
            continue
        if es_client.indices.exists_alias(name=index_name):
            concrete_indices = es_client.indices.get_alias(name=index_name)
            es_client.indices.delete(index=",".join(concrete_indices))
        else:
            es_client.indices.delete(index=index_name)
        LOGGER.info("Deleted Elasticsearch index %s", index_name)


def upgrade_hourly_dashboard(kibana_client) -> None:
    """Patch the legacy size metric and its captions without replacing custom panels."""
    for kind, object_id in (
        ("visualization", HOURLY_SIZE_VISUALIZATION_ID),
        ("dashboard", HOURLY_DOCUMENTS_DASHBOARD_ID),
    ):
        existing = get_optional_saved_object(kibana_client, kind, object_id)
        if not existing:
            continue
        attrs = existing["attributes"]
        changes = {}
        description = attrs.get("description") or ""
        if "primary index size per hour in MB" in description:
            changes["description"] = description.replace("per hour in MB", "per hour in bytes")
        if kind == "visualization" and "avg_log_size_in_mb" in attrs.get("visState", ""):
            state = json.loads(attrs["visState"])
            for agg in state.get("aggs", []):
                if agg.get("params", {}).get("field") == "avg_log_size_in_mb":
                    agg["params"]["field"] = "avg_log_size_in_bytes"
            for series in state.get("params", {}).get("seriesParams", []):
                if series.get("data", {}).get("label") == "Average size (MB)":
                    series["data"]["label"] = "Average size (bytes)"
            changes["visState"] = json.dumps(state, separators=(",", ":"), ensure_ascii=False)
        if changes:
            body = {"attributes": changes}
            if "version" in existing:
                body["version"] = existing["version"]
            kibana_client.request_json("PUT", f"/api/saved_objects/{kind}/{object_id}", body)


def upgrade_kibana_assets(config) -> None:
    """Upgrade existing views and the hourly panel even when hourly collection is paused."""
    client = create_kibana_client(config)
    backup_existing_assets(client, config)
    create_data_view(
        client, INDICES_DATA_VIEW_ID, config["indices_statistics_index_name"], existing_only=True
    )
    if create_data_view(
        client, HOURLY_DATA_VIEW_ID, config["indices_statistics_hourly_index_name"], existing_only=True
    ):
        upgrade_hourly_dashboard(client)


def setup_kibana(_es_client, config) -> None:
    """Create Kibana data views and dashboards for the configured statistics indices."""
    LOGGER.debug("Running setup_kibana")
    kibana_client = create_kibana_client(config)
    status = kibana_client.request_json("GET", "/api/status")
    version = status.get("version", {}).get("number", "unknown")
    LOGGER.info("Connected to Kibana %s", version)

    backup_existing_assets(kibana_client, config)

    primary_view = create_data_view(
        kibana_client,
        INDICES_DATA_VIEW_ID,
        config["indices_statistics_index_name"],
    )
    hourly_view = None
    if config["log_hourly"]:
        hourly_view = create_data_view(
            kibana_client, HOURLY_DATA_VIEW_ID, config["indices_statistics_hourly_index_name"]
        )
    data_view_ids = {INDICES_DATA_VIEW_ID: primary_view, HOURLY_DATA_VIEW_ID: hourly_view}
    if history := config.get("reindex_statistics_index_name"):
        data_view_ids[REINDEX_DATA_VIEW_ID] = create_data_view(
            kibana_client, REINDEX_DATA_VIEW_ID, history
        )
    overwrite = bool(config.get("overwrite_assets", False))
    for asset_name in get_managed_asset_names():
        if asset_name.startswith(f"{DASHBOARD_ASSET_DIRECTORY}/"):
            continue
        import_saved_object_asset(
            kibana_client,
            asset_name,
            overwrite_assets=overwrite,
            data_view_ids=data_view_ids,
        )

    if primary_view:
        import_dashboard_asset(
            kibana_client,
            TOP_ALIASES_DASHBOARD_ID,
            TOP_ALIASES_DASHBOARD_ASSET,
            overwrite_assets=overwrite,
            data_view_ids=data_view_ids,
        )
    else:
        LOGGER.warning("Skipping %s because its data view is unavailable.", TOP_ALIASES_DASHBOARD_ASSET)

    if hourly_view:
        upgrade_hourly_dashboard(kibana_client)
        import_dashboard_asset(
            kibana_client,
            HOURLY_DOCUMENTS_DASHBOARD_ID,
            HOURLY_DOCUMENTS_DASHBOARD_ASSET,
            overwrite_assets=overwrite,
            data_view_ids=data_view_ids,
        )

    if data_view_ids.get(REINDEX_DATA_VIEW_ID):
        import_dashboard_asset(
            kibana_client, REINDEX_DASHBOARD_ID, REINDEX_DASHBOARD_ASSET,
            overwrite_assets=overwrite, data_view_ids=data_view_ids,
        )


def delete_all_assets(es_client, config) -> None:
    """Back up if configured, then remove every Kibana and Elasticsearch asset."""
    LOGGER.debug("Running delete_all_assets")
    kibana_client = create_kibana_client(config)
    status = kibana_client.request_json("GET", "/api/status")
    version = status.get("version", {}).get("number", "unknown")
    LOGGER.info("Connected to Kibana %s", version)
    backup_existing_assets(kibana_client, config)
    delete_managed_assets(kibana_client)
    delete_managed_indices(get_statistics_elasticsearch_client(es_client, config), config)


def setup(es_client, config) -> None:
    """Run the Elasticsearch and Kibana setup endpoints in their required order."""
    LOGGER.debug("Running setup")
    setup_elasticsearch(es_client, config)
    setup_kibana(es_client, config)


SETUP_ENDPOINTS = {
    "setup": (setup, ArgParser.SETUP),
    "setup_elasticsearch": (setup_elasticsearch, ArgParser.SETUP_ELASTICSEARCH),
    "setup_kibana": (setup_kibana, ArgParser.SETUP_KIBANA),
    "delete_all_assets": (delete_all_assets, ArgParser.SETUP_KIBANA),
}


def main(argv: Sequence[str] | None = None) -> None:
    """Run the requested resource-setup endpoint from the command line."""
    LOGGER.debug("Running main")
    arguments = list(sys.argv[1:] if argv is None else argv)
    endpoint_name = (
        arguments.pop(0)
        if arguments and not arguments[0].startswith("-")
        else "setup"
    )
    try:
        run_method, profile = SETUP_ENDPOINTS[endpoint_name]
    except KeyError as error:
        valid_endpoints = ", ".join(SETUP_ENDPOINTS)
        raise ValueError(
            f"Unsupported setup endpoint {endpoint_name!r}: {valid_endpoints}."
        ) from error
    config = ArgParser(profile, argv=arguments).get_config()
    run_statistics_script(
        run_method,
        config,
        record_run=endpoint_name != "delete_all_assets",
        run_upgrades=endpoint_name != "delete_all_assets",
        module_name="setup",
    )


if __name__ == '__main__':
    main()
