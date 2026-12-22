"""Copy primary index statistics or migrate legacy states in place."""

from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from itertools import batched
import json
import logging
from tempfile import TemporaryFile

from elasticsearch9.helpers import scan

from action_registry import MIGRATE_MODULE
from arg_parser import ArgParser, MIGRATION_MODES, validate_migration_index
from bulk_writer import bulk_write_session
from common import (
    ConfigurationError,
    get_cluster_uuid,
    get_statistics_elasticsearch_client,
    run_statistics_script,
)
from IndexStatistics import IndexStatistics
from indices_statistics import get_index_metadata, parse_datetime_as_utc
from setup import (
    INDICES_STATISTICS_MAPPINGS,
    add_missing_mapping_properties,
    configuration_differences,
    create_indices_statistics_index,
    mappings_with_index_metadata,
)


LOGGER = logging.getLogger(__name__)
# Bound the length of metadata request URLs even for long, escaped names.
METADATA_BATCH_SIZE = 16


def convert_index_statistics(source, config):
    """Normalize legacy fields while retaining the version that measured the index."""
    source = dict(source)
    source.pop("hourly_logs", None)
    source.pop("@date", None)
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


@dataclass(frozen=True, slots=True)
class Candidate:
    """Locate a converted document on disk without retaining its payload in memory."""

    offset: int
    updated: datetime
    generation: int


def select_source_documents(es_client, hits, config, mappings, mode, spool):
    """Select one document per recalculated ID before touching the destination."""
    candidates = {}
    fallback_cluster_uuid = None
    scanned = 0
    for hit in hits:
        scanned += 1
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
            if mode == "stop" and document_id in candidates:
                raise ValueError(f"Duplicate recalculated ID {document_id!r}")
            document = statistics.to_document()
            unknown = document.keys() - mappings["properties"].keys()
            if unknown:
                raise ValueError(f"Unmapped fields: {sorted(unknown)}")
            suffix = hit["_index"].rpartition("-")[2]
            generation = int(suffix) if suffix.isdecimal() else 0
            updated = statistics.last_update or statistics.timestamp
            previous = candidates.get(document_id)
            if previous is not None:
                LOGGER.warning("Duplicate recalculated ID %r in %s (%s)", document_id, hit["_index"], mode)
                if mode == "overwrite_older" and (updated, generation) <= (
                    previous.updated, previous.generation
                ):
                    continue
            candidates[document_id] = Candidate(spool.tell(), updated, generation)
            spool.write(json.dumps(document, allow_nan=False).encode() + b"\n")
        except (KeyError, TypeError, ValueError, OverflowError) as error:
            raise ValueError(
                f"Cannot migrate {hit['_index']}/{hit['_id']}: {error}"
            ) from error
    return scanned, candidates


def destination_matches(client, destination, candidates, mode):
    """Track every existing ID, including those too recent to replace."""
    matches = {}
    hits = scan(
        client, index=destination, allow_partial_search_results=False,
        source=["last_update", "@timestamp"] if mode == "overwrite_older" else False,
        seq_no_primary_term=mode != "stop",
    )
    for hit in hits:
        document_id = hit["_id"]
        if document_id not in candidates:
            continue
        if mode == "stop":
            raise ConfigurationError(
                f"Destination already contains {hit['_index']}/{document_id}."
            )
        replacements = matches.setdefault(document_id, [])
        if mode == "overwrite_older":
            fields = hit.get("_source", {})
            updated = fields.get("last_update") or fields.get("@timestamp")
            if not updated:
                raise ConfigurationError(
                    f"Cannot determine age of {hit['_index']}/{document_id}."
                )
            if candidates[document_id].updated <= parse_datetime_as_utc(updated):
                continue
        replacements.append(hit)
    return matches


def prepare_destination(client, source, destination, config, mappings, candidates, mode):
    """Check all generations for collisions before changing any mappings."""
    if not client.indices.exists(index=destination):
        create_indices_statistics_index(
            client, {**config, "indices_statistics_index_name": destination}
        )
        return 0, {}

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

    existing = refreshed_count(client, destination)
    matches = destination_matches(client, destination, candidates, mode) if existing else {}
    affected = {hit["_index"] for hits in matches.values() for hit in hits}
    if len(matches) < len(candidates):
        affected.add(writable[0])
    for name in affected:
        properties = targets[name]["mappings"].setdefault("properties", {})
        expected = {k: v for k, v in mappings["properties"].items() if k in properties}
        differences = configuration_differences(expected, properties)
        if differences:
            raise ConfigurationError(f"Incompatible mapping for {name!r}: {differences[0]}")
    for name in affected:
        add_missing_mapping_properties(client, name, mappings, targets[name])
    return existing, matches


def migrate_indices(es_client, config, source, destination, mode="stop"):
    """Resolve source duplicates and conditionally replace matching destination hits."""
    if mode not in MIGRATION_MODES:
        raise ConfigurationError(f"Unknown migration mode: {mode!r}")
    client = get_statistics_elasticsearch_client(es_client, config)
    mappings = mappings_with_index_metadata(INDICES_STATISTICS_MAPPINGS, config)
    expected = refreshed_count(client, source)
    with TemporaryFile() as spool:
        scanned, candidates = select_source_documents(
            es_client, scan(client, index=source), config, mappings, mode, spool
        )
        if scanned != expected:
            raise RuntimeError(f"Expected {expected} source documents, read {scanned}.")
        existing, matches = prepare_destination(
            client, source, destination, config, mappings, candidates, mode
        )
        with bulk_write_session(client, config) as writer:
            for document_id, candidate in candidates.items():
                replacements = matches.get(document_id)
                if replacements == []:
                    continue
                spool.seek(candidate.offset)
                document = json.loads(spool.readline())
                if replacements is None:
                    writer.add("create", destination, document, document_id)
                    continue
                for hit in replacements:
                    writer.add(
                        "index", hit["_index"], document, document_id,
                        if_seq_no=hit["_seq_no"], if_primary_term=hit["_primary_term"],
                    )

    created = len(candidates) - len(matches)
    actual = refreshed_count(client, destination)
    if actual != existing + created:
        raise RuntimeError(
            f"Expected {existing + created} documents in {destination}, found {actual}."
        )
    LOGGER.info(
        "Migrated %s to %s (%s): scanned=%d, source duplicates=%d, created=%d, "
        "replaced=%d, retained IDs=%d",
        source, destination, mode, scanned, scanned - len(candidates), created,
        sum(map(len, matches.values())), sum(not hits for hits in matches.values()),
    )


def current_index_states(es_client, names):
    """Resolve concrete indices, explicit and implicit write aliases, and backing indices."""
    for name in names:
        validate_migration_index(name)
    indices = es_client.indices
    metadata = indices.get(
        index=list(dict.fromkeys(names)), features="aliases", expand_wildcards="none",
        ignore_unavailable=True, allow_no_indices=True,
    )
    writers = set()
    implicit = set()
    streams = set()
    for name, info in metadata.items():
        if info.get("data_stream"):
            streams.add(info["data_stream"])
        for alias, settings in info["aliases"].items():
            if settings.get("is_write_index") is True:
                writers.add(name)
            elif settings.get("is_write_index") is None:
                implicit.add(alias)

    # An unflagged alias writes only when it has a single target across the cluster.
    for aliases in batched(implicit, METADATA_BATCH_SIZE):
        targets = indices.get_alias(name=aliases, expand_wildcards="all")
        counts = Counter(alias for item in targets.values() for alias in item["aliases"])
        for name, item in targets.items():
            if any(counts[alias] == 1 for alias in item["aliases"]):
                writers.add(name)
    if streams:
        response = indices.get_data_stream(name=sorted(streams))
        for stream in response["data_streams"]:
            writers.add(stream["indices"][-1]["index_name"])
    return {
        name: "is_write_index" if name in writers else "indexing_complete"
        for name in metadata
    }


def local_statistics(hits, cluster_uuid):
    """Include legacy hits with no UUID and leave stats from other clusters alone."""
    skipped = 0
    for hit in hits:
        uuid = hit["_source"].get("cluster_uuid")
        if uuid is None or uuid == cluster_uuid or (isinstance(uuid, str) and not uuid.strip()):
            yield hit
        else:
            skipped += 1
    if skipped:
        LOGGER.info("Skipped %d records from other clusters", skipped)


def docs_count_zero_updates(es_client, hits):
    """Reconcile the legacy state against the monitored cluster in bounded batches."""
    local_hits = local_statistics(hits, get_cluster_uuid(es_client))
    for batch in batched(local_hits, METADATA_BATCH_SIZE):
        names = [hit["_source"].get("index") for hit in batch]
        states = current_index_states(es_client, names)
        for hit, name in zip(batch, names, strict=True):
            state = states.get(name, "deleted")
            yield hit, {"state": state, "is_write_index": state == "is_write_index"}


def migrate_states(es_client, config, old_state):
    """Update matching hits in their original generation without replacing the source."""
    client = get_statistics_elasticsearch_client(es_client, config)
    target = config["indices_statistics_index_name"]
    validate_migration_index(target)
    check_cluster = old_state == "docs_count_zero"
    client.indices.refresh(index=target)
    hits = scan(
        client, index=target, query={"query": {"term": {"state": old_state}}},
        source=["index", "cluster_uuid"] if check_cluster else False,
        seq_no_primary_term=True, allow_partial_search_results=False,
    )
    if check_cluster:
        updates = docs_count_zero_updates(es_client, hits)
    else:
        updates = ((hit, {"state": "deleted"}) for hit in hits)

    counts = Counter()
    with bulk_write_session(client, config) as writer:
        for hit, patch in updates:
            writer.add(
                "update", hit["_index"], patch, hit["_id"],
                if_seq_no=hit["_seq_no"], if_primary_term=hit["_primary_term"],
            )
            counts[patch["state"]] += 1
    if counts:
        client.indices.refresh(index=target)
    LOGGER.info("Migrated %d %s records in %s: %s", counts.total(), old_state, target, dict(counts))


def run_migrate(es_client, config):
    """Run a single explicitly selected migration."""
    match config["modules"].get(MIGRATE_MODULE):
        case ("indices", source, destination):
            migrate_indices(es_client, config, source, destination)
        case ("indices", source, destination, mode):
            migrate_indices(es_client, config, source, destination, mode)
        case ("deleted",):
            migrate_states(es_client, config, "deleted_from_cluster")
        case ("docs_count_zero",):
            migrate_states(es_client, config, "docs_count_zero")
        case _:
            raise ConfigurationError(
                "Specify migrate[deleted], migrate[docs_count_zero] or "
                "migrate[indices;<old_index>;<new_index>,<mode>]."
            )


def main():
    """Run a migration without triggering in-place upgrades on the source."""
    config = ArgParser(ArgParser.MIGRATE).get_config()
    run_statistics_script(run_migrate, config, module_name=MIGRATE_MODULE)


if __name__ == "__main__":
    main()
