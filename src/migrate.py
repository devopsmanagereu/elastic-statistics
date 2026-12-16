"""Copy primary index statistics to the current schema and recompute document IDs."""

import logging

from elasticsearch9.helpers import scan

from action_registry import MIGRATE_MODULE
from arg_parser import ArgParser
from bulk_writer import bulk_write_session
from common import (
    ConfigurationError,
    get_cluster_uuid,
    get_statistics_elasticsearch_client,
    run_statistics_script,
)
from IndexStatistics import IndexStatistics
from indices_statistics import get_index_metadata
from setup import (
    INDICES_STATISTICS_MAPPINGS,
    add_missing_mapping_properties,
    configuration_differences,
    create_indices_statistics_index,
    mappings_with_index_metadata,
)


LOGGER = logging.getLogger(__name__)


def convert_index_statistics(source, config):
    """Normalize legacy fields while retaining the version that measured the index."""
    source = dict(source)
    source.pop("hourly_logs", None)
    for field in ("cluster_uuid", "index"):
        if not isinstance(source.get(field), str) or not source[field].strip():
            raise ValueError(f"Missing or invalid {field}")
    version = source.pop("version", None)
    if source.get("statistics_version") is None:
        source["statistics_version"] = version
    stream_fields = ("type", "dataset", "namespace")
    if not source.get("data_stream") and all(source.get(k) for k in stream_fields):
        source["data_stream"] = {k: source[k] for k in stream_fields}
    for field in ("alias", "aliases", "state_details"):
        if isinstance(source.get(field), str):
            source[field] = [source[field]]
    statistics = IndexStatistics.from_source(source)
    if source.get("data_stream") and not statistics.data_stream:
        raise ValueError("Invalid data_stream metadata")
    metadata = get_index_metadata(statistics.index, statistics.data_stream, config)
    statistics.index_metadata = {**metadata, **statistics.index_metadata}
    return statistics


def refreshed_count(client, index):
    """Fail if any shard is unavailable instead of accepting a partial count."""
    refresh = client.indices.refresh(index=index)
    result = client.count(index=index)
    if refresh["_shards"]["failed"] or result["_shards"]["failed"]:
        raise RuntimeError(f"Could not refresh and count all shards of {index!r}.")
    return result["count"]


def prepare_destination(client, source, destination, config, mappings, document_ids):
    """Check all generations for collisions before changing the write index."""
    if not client.indices.exists(index=destination):
        create_indices_statistics_index(
            client, {**config, "indices_statistics_index_name": destination}
        )
        return 0

    targets = client.indices.get(index=destination)
    if set(targets).intersection(client.indices.get_mapping(index=source)):
        raise ConfigurationError("Migration source and destination share a physical index.")
    writable = []
    for name, definition in targets.items():
        alias = definition["aliases"].get(destination, {})
        if "filter" in alias:
            raise ConfigurationError("Cannot verify IDs through a filtered destination alias.")
        if alias.get("is_write_index", len(targets) == 1):
            writable.append(name)
    if len(writable) != 1:
        raise ConfigurationError(f"Expected one write index for {destination!r}.")

    name = writable[0]
    definition = targets[name]
    properties = definition["mappings"].setdefault("properties", {})
    expected = {k: v for k, v in mappings["properties"].items() if k in properties}
    differences = configuration_differences(expected, properties)
    if differences:
        raise ConfigurationError(f"Incompatible mapping for {name!r}: {differences[0]}")

    existing = refreshed_count(client, destination)
    if existing:
        for hit in scan(client, index=destination, source=False):
            if hit["_id"] in document_ids:
                raise ConfigurationError(
                    f"Destination already contains {hit['_index']}/{hit['_id']}."
                )
    add_missing_mapping_properties(client, name, mappings, definition)
    return existing


def run_migrate(es_client, config):
    """Stage documents from all clusters and submit create-only bulk requests."""
    selection = config["modules"].get(MIGRATE_MODULE)
    if not selection:
        raise ConfigurationError("Specify migrate[indices;<old_index>;<new_index>].")
    _, source, destination = selection
    client = get_statistics_elasticsearch_client(es_client, config)
    mappings = mappings_with_index_metadata(INDICES_STATISTICS_MAPPINGS, config)
    expected = refreshed_count(client, source)
    document_ids = set()
    fallback_cluster_uuid = None
    with bulk_write_session(client, config) as writer:
        for hit in scan(client, index=source):
            try:
                fields = hit["_source"]
                uuid = fields.get("cluster_uuid")
                if uuid is None or (isinstance(uuid, str) and not uuid.strip()):
                    if fallback_cluster_uuid is None:
                        # The monitored cluster may differ from statistics storage.
                        fallback_cluster_uuid = get_cluster_uuid(es_client)
                        LOGGER.info("Using cluster UUID %s for legacy documents", fallback_cluster_uuid)
                    fields = {**fields, "cluster_uuid": fallback_cluster_uuid}
                statistics = convert_index_statistics(fields, config)
                document_id = statistics.document_id
                if document_id in document_ids:
                    raise ValueError(f"Duplicate recalculated ID {document_id!r}")
                document = statistics.to_document()
                unknown = document.keys() - mappings["properties"].keys()
                if unknown:
                    raise ValueError(f"Unmapped fields: {sorted(unknown)}")
                writer.add("create", destination, document, document_id)
                document_ids.add(document_id)
            except (KeyError, TypeError, ValueError, OverflowError) as error:
                raise ValueError(
                    f"Cannot migrate {hit['_index']}/{hit['_id']}: {error}"
                ) from error

        if len(document_ids) != expected:
            raise RuntimeError(f"Expected {expected} source documents, read {len(document_ids)}.")
        existing = prepare_destination(client, source, destination, config, mappings, document_ids)

    actual = refreshed_count(client, destination)
    if actual != existing + expected:
        raise RuntimeError(
            f"Expected {existing + expected} documents in {destination}, found {actual}."
        )
    LOGGER.info("Migrated %d documents from %s to %s", expected, source, destination)


def main():
    """Run a migration without triggering in-place upgrades on the source."""
    config = ArgParser(ArgParser.MIGRATE).get_config()
    run_statistics_script(run_migrate, config, module_name=MIGRATE_MODULE)


if __name__ == "__main__":
    main()
