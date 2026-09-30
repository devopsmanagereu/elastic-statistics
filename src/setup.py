"""Create Elasticsearch statistics resources and Kibana dashboards."""

from collections.abc import Mapping, Sequence
import json
import logging
from pathlib import Path
import sys
from typing import Any

from arg_parser import ArgParser
from common import ConfigurationError
from common import create_kibana_client
from common import get_statistics_elasticsearch_client
from common import KibanaRequestError
from common import run_statistics_script


LOGGER = logging.getLogger(__name__)

SINGLE_NODE_INDEX_SETTINGS = {"number_of_replicas": 0}
ASSETS_DIRECTORY = Path(__file__).resolve().parent.parent / "assets"
INDICES_DATA_VIEW_ID = "elastic-statistics-indices-data-view"
HOURLY_DATA_VIEW_ID = "elastic-statistics-hourly-data-view"
TOP_ALIASES_DASHBOARD_ID = "elastic-statistics-top-aliases"
HOURLY_DOCUMENTS_DASHBOARD_ID = "elastic-statistics-hourly-index-documents"

# These fields are written by get_index_stats(), process_non_deleted_indices(),
# and add_snapshot_id_to_index() in indices_statistics.py.
INDICES_STATISTICS_MAPPINGS = {
    "dynamic": "strict",
    "properties": {
        "@timestamp": {"type": "date"},
        "cluster_uuid": {"type": "keyword"},
        "index": {"type": "keyword"},
        "state": {"type": "keyword"},
        "state_details": {"type": "keyword"},
        "rollover_alias": {"type": "keyword"},
        "alias": {"type": "keyword"},
        "alias_found": {"type": "boolean"},
        "is_write_index": {"type": "boolean"},
        "rollover_date": {"type": "date", "format": "epoch_millis"},
        "rollover_date_as_string": {"type": "date"},
        "creation_date": {"type": "date", "format": "epoch_millis"},
        "creation_date_as_string": {"type": "date"},
        "pri_store_size_in_mb": {"type": "long"},
        "store_size_in_mb": {"type": "long"},
        "fields_count": {"type": "integer"},
        "docs_count": {"type": "long"},
        "timestamp_min": {"type": "date", "format": "epoch_millis"},
        "timestamp_min_as_string": {"type": "date"},
        "timestamp_max": {"type": "date", "format": "epoch_millis"},
        "timestamp_max_as_string": {"type": "date"},
        "time_range": {"type": "double"},
        "timestamp_range_hours": {"type": "double"},
        "timestamp_range_days": {"type": "double"},
        "log_size_avg_in_kb": {"type": "double"},
        "docs_per_hour": {"type": "double"},
        "mb_per_hour": {"type": "double"},
        "last_update": {"type": "date"},
        "rename_pattern": {"type": "keyword"},
        "rename_replacement": {"type": "keyword"},
        "snapshots": {"type": "keyword"},
        "latest_snapshot": {"type": "keyword"},
        "snapshot_count": {"type": "integer"},
    },
}


HOURLY_INDICES_STATISTICS_MAPPINGS = {
    "dynamic": "strict",
    "properties": {
        "@timestamp": {"type": "date"},
        "index_name": {"type": "keyword"},
        "docs_count": {"type": "long"},
        "avg_log_size_in_mb": {"type": "double"},
    },
}


SNAPSHOT_STATISTICS_MAPPINGS = {
    "dynamic": "strict",
    "properties": {
        "@timestamp": {"type": "date"},
        "cluster_uuid": {"type": "keyword"},
        "last_update": {"type": "date"},
        "snapshot_name": {"type": "keyword"},
        "snapshot_uuid": {"type": "keyword"},
        "repository_name": {"type": "keyword"},
        "repository_type": {"type": "keyword"},
        "repository_priority": {"type": "integer"},
        "es_version": {"type": "keyword"},
        "es_version_id": {"type": "long"},
        "created_at": {"type": "date"},
        "finished_at": {"type": "date"},
        "duration_ms": {"type": "long"},
        "snapshot_state": {"type": "keyword"},
        "total_indices": {"type": "integer"},
        "total_shards": {"type": "integer"},
        "successful_shards": {"type": "integer"},
        "failed_shards": {"type": "integer"},
        "include_global_state": {"type": "boolean"},
        "slm_policy": {"type": "keyword"},
        "indices": {"type": "keyword"},
        "feature_states": {"type": "keyword"},
    },
}


def configuration_differences(
    expected: Mapping[str, Any], actual: Mapping[str, Any], path: str = ""
) -> list[str]:
    """Return declared settings that are missing or different in an existing object."""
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


def expected_index_configuration(mappings: Mapping[str, Any]) -> dict[str, Any]:
    """Return the subset of index configuration controlled by this project."""
    return {
        "mappings": dict(mappings),
        "settings": {
            "index": {
                setting_name: str(setting_value)
                for setting_name, setting_value in SINGLE_NODE_INDEX_SETTINGS.items()
            }
        },
    }


def validate_existing_index(
    es_client, index_name: str, mappings: Mapping[str, Any]
) -> None:
    """Require an existing statistics index to match the requested configuration."""
    response = es_client.indices.get(index=index_name)
    try:
        existing_configuration = response[index_name]
    except KeyError as error:
        raise ConfigurationError(
            f"Elasticsearch reported index {index_name!r} as existing but did not "
            "return its configuration."
        ) from error

    differences = configuration_differences(
        expected_index_configuration(mappings), existing_configuration
    )
    if differences:
        raise ConfigurationError(
            f"Existing index {index_name!r} does not match the requested "
            f"configuration: {'; '.join(differences)}."
        )


def create_or_validate_index(es_client, index_name: str, mappings: Mapping[str, Any]) -> None:
    """Create a statistics index or verify it already has the expected settings."""
    if es_client.indices.exists(index=index_name):
        validate_existing_index(es_client, index_name, mappings)
        LOGGER.info("Index %s already exists with the expected configuration", index_name)
        return

    es_client.indices.create(
        index=index_name,
        mappings=dict(mappings),
        settings=SINGLE_NODE_INDEX_SETTINGS,
    )
    LOGGER.info("Created index %s", index_name)


def create_indices_statistics_index(es_client, config) -> None:
    """Verify access and create or validate the primary statistics index."""
    authenticated_user = es_client.security.authenticate()
    LOGGER.info("Authenticated as %s", authenticated_user["username"])
    create_or_validate_index(
        es_client,
        config["indices_statistics_index_name"],
        INDICES_STATISTICS_MAPPINGS,
    )


def create_hourly_indices_statistics_index(es_client, config) -> None:
    """Create or validate the separate hourly-statistics index."""
    create_or_validate_index(
        es_client,
        config["indices_statistics_hourly_index_name"],
        HOURLY_INDICES_STATISTICS_MAPPINGS,
    )


def create_snapshot_statistics_index(es_client, config) -> None:
    """Create or validate the snapshot-statistics index."""
    create_or_validate_index(
        es_client,
        config["snapshot_statistics_index_name"],
        SNAPSHOT_STATISTICS_MAPPINGS,
    )


def setup_elasticsearch(es_client, config) -> None:
    """Create the configured Elasticsearch indices for statistics collection."""
    statistics_es_client = get_statistics_elasticsearch_client(es_client, config)
    create_indices_statistics_index(statistics_es_client, config)
    if config["log_hourly"]:
        create_hourly_indices_statistics_index(statistics_es_client, config)
    create_snapshot_statistics_index(statistics_es_client, config)


def expected_data_view(data_view_id: str, index_name: str) -> dict[str, Any]:
    """Return the data-view settings owned by this project."""
    return {
        "id": data_view_id,
        "name": index_name,
        "title": index_name,
        "timeFieldName": "@timestamp",
        "allowNoIndex": True,
    }


def get_optional_data_view(kibana_client, data_view_id: str) -> dict[str, Any] | None:
    """Return one data view or ``None`` when Kibana reports that it is absent."""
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


def ensure_no_conflicting_data_view(kibana_client, index_name: str) -> None:
    """Reject a data view with the requested title but a different ID."""
    response = kibana_client.request_json("GET", "/api/data_views")
    data_views = response.get("data_view", response.get("data_views", []))
    if not isinstance(data_views, list):
        raise ConfigurationError("Kibana returned an invalid data-view list response.")

    conflicting_ids = [
        str(data_view.get("id", "unknown"))
        for data_view in data_views
        if data_view.get("name") == index_name or data_view.get("title") == index_name
    ]
    if conflicting_ids:
        raise ConfigurationError(
            f"Kibana already has a data view for {index_name!r} with incompatible "
            f"ID(s): {', '.join(conflicting_ids)}."
        )


def create_data_view(kibana_client, data_view_id: str, index_name: str) -> None:
    """Create a data view or require the existing view to match exactly."""
    desired_data_view = expected_data_view(data_view_id, index_name)
    existing_data_view = get_optional_data_view(kibana_client, data_view_id)
    if existing_data_view is not None:
        differences = configuration_differences(desired_data_view, existing_data_view)
        if differences:
            raise ConfigurationError(
                f"Existing Kibana data view {data_view_id!r} does not match the "
                f"requested configuration: {'; '.join(differences)}."
            )
        LOGGER.info("Kibana data view %s already has the expected configuration", index_name)
        return

    ensure_no_conflicting_data_view(kibana_client, index_name)
    kibana_client.request_json(
        "POST",
        "/api/data_views/data_view",
        {"data_view": desired_data_view},
    )
    LOGGER.info("Created Kibana data view %s", index_name)


def load_dashboard_asset(asset_name: str) -> bytes:
    """Load one exported Kibana dashboard archive from the assets directory."""
    asset_path = ASSETS_DIRECTORY / asset_name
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
    try:
        return kibana_client.request_json(
            "GET", f"/api/saved_objects/{object_type}/{object_id}"
        )
    except KibanaRequestError as error:
        if error.status_code == 404:
            return None
        raise


def import_dashboard_asset(kibana_client, dashboard_id: str, asset_name: str) -> None:
    """Import a dashboard asset or validate every saved object it declares."""
    dashboard = load_dashboard_asset(asset_name)
    expected_saved_objects = parse_dashboard_asset(asset_name)
    dashboard_ids = {
        saved_object["id"]
        for saved_object in expected_saved_objects
        if saved_object["type"] == "dashboard"
    }
    if dashboard_id not in dashboard_ids:
        raise ValueError(
            f"Kibana dashboard asset {asset_name} does not contain dashboard "
            f"{dashboard_id!r}."
        )

    existing_saved_objects = [
        get_optional_saved_object(
            kibana_client, saved_object["type"], saved_object["id"]
        )
        for saved_object in expected_saved_objects
    ]
    if all(saved_object is None for saved_object in existing_saved_objects):
        kibana_client.import_saved_objects(asset_name, dashboard)
        LOGGER.info("Created Kibana dashboard %s", dashboard_id)
        return

    if any(saved_object is None for saved_object in existing_saved_objects):
        raise ConfigurationError(
            f"Kibana dashboard asset {asset_name!r} is only partially present. "
            "Resolve or remove the existing saved objects before running setup again."
        )

    for expected_saved_object, existing_saved_object in zip(
        expected_saved_objects, existing_saved_objects, strict=True
    ):
        expected_configuration = {
            "attributes": expected_saved_object.get("attributes", {}),
            "references": expected_saved_object.get("references", []),
        }
        differences = configuration_differences(
            expected_configuration, existing_saved_object
        )
        if differences:
            raise ConfigurationError(
                "Existing Kibana saved object "
                f"{expected_saved_object['type']}/{expected_saved_object['id']} does "
                f"not match the requested configuration: {'; '.join(differences)}."
            )

    LOGGER.info("Kibana dashboard %s already has the expected configuration", dashboard_id)


def setup_kibana(_es_client, config) -> None:
    """Create Kibana data views and dashboards for the configured statistics indices."""
    kibana_client = create_kibana_client(config)
    status = kibana_client.request_json("GET", "/api/status")
    version = status.get("version", {}).get("number", "unknown")
    LOGGER.info("Connected to Kibana %s", version)

    create_data_view(
        kibana_client,
        INDICES_DATA_VIEW_ID,
        config["indices_statistics_index_name"],
    )
    import_dashboard_asset(
        kibana_client,
        TOP_ALIASES_DASHBOARD_ID,
        "top_aliases_dashboard.ndjson",
    )

    if config["log_hourly"]:
        create_data_view(
            kibana_client,
            HOURLY_DATA_VIEW_ID,
            config["indices_statistics_hourly_index_name"],
        )
        import_dashboard_asset(
            kibana_client,
            HOURLY_DOCUMENTS_DASHBOARD_ID,
            "hourly_index_documents_dashboard.ndjson",
        )


def setup(es_client, config) -> None:
    """Run the Elasticsearch and Kibana setup endpoints in their required order."""
    setup_elasticsearch(es_client, config)
    setup_kibana(es_client, config)


SETUP_ENDPOINTS = {
    "setup": (setup, ArgParser.SETUP),
    "setup_elasticsearch": (setup_elasticsearch, ArgParser.SETUP_ELASTICSEARCH),
    "setup_kibana": (setup_kibana, ArgParser.SETUP_KIBANA),
}


def main(argv: Sequence[str] | None = None) -> None:
    """Run the requested resource-setup endpoint from the command line."""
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
    run_statistics_script(run_method, config)


if __name__ == '__main__':
    main()
