# Author: Stanislav Novotny

from elasticsearch9 import exceptions
from elastic_transport import ApiResponseMeta, NodeConfig, HttpHeaders
from IndexStatistics import IndexStatistics
from action_registry import get_module_methods
from action_registry import INDICES_STATISTICS_MODULE
from arg_parser import ArgParser
from BaseStatistics import format_datetime_as_utc
from BaseStatistics import normalize_datetime_to_utc
from datetime import UTC, datetime
import logging
import re
from bulk_writer import bulk_write_session, queue_document
from common import (
    bulk_index_documents,
    ensure_index_exists,
    get_application_version,
    get_cluster_uuid,
    get_statistics_elasticsearch_client,
    is_name_selected,
    load_with_scroll,
    parse_name_patterns,
    run_statistics_script,
    update_last_seen_and_bulk_index,
)

LOGGER = logging.getLogger(__name__)
INDEX_METADATA_DEFAULTS = {
    "index_metadata_separator": "-",
    "index_metadata_name_prefix": "prefix",
    "index_metadata_name_application": "application",
    "index_metadata_name_ilmseqnum": "ilm_seq_num",
    "index_metadata_name_ilmseqdate": "ilm_seq_date",
}
DATA_STREAM_BACKING_INDEX_PATTERN = re.compile(
    r"^\.ds-.+-(?P<ilm_seq_date>\d{4}\.\d{2}\.\d{2})-"
    r"(?P<ilm_seq_num>\d+)$"
)


def get_default_methods() -> tuple[str, ...]:
    """Return the methods executed when this module has no explicit selection."""
    LOGGER.debug("Running get_default_methods")
    return ("is",)


def get_non_deleted_indices_from_indices_statistics_index(all_indices):
    """Return statistics documents for indices that should remain in the cluster."""
    LOGGER.debug("Running get_non_deleted_indices_from_indices_statistics_index")
    result = []
    for index in all_indices:
        statistics = IndexStatistics.from_source(index['_source'])
        if statistics.state != "deleted":
            result.append(index)
    return result


def get_document_by_id_from_indices_statistics_index(es_client, doc_id, config):
    """Return one statistics document by its identifier or raise ``NotFoundError``."""
    LOGGER.debug("Running get_document_by_id_from_indices_statistics_index")
    result = es_client.search(index=config["indices_statistics_index_name"], query={
        "ids": {
            "values": [doc_id]
        }
    })
    if result['hits']['total']['value'] == 1:
        return result['hits']['hits'][0]
    else:
        LOGGER.debug(f"Found hits: {result}")
        headers = HttpHeaders()
        meta = ApiResponseMeta(
            status=404,
            http_version="1.1",
            headers=headers,
            duration=0.0,
            node=NodeConfig("https", "localhost", 9200),
        )
        raise exceptions.NotFoundError("Error finding result, check debug message", meta , "body")


def get_aliases_for_index(index, aliases):
    """Return aliases from a CAT response, or an empty list when none exist."""
    LOGGER.debug("Running get_aliases_for_index")
    dict_aliases = {}
    for item in aliases:
        if item['index'] in dict_aliases:
            obj = dict_aliases[item['index']]
            obj.append(item['alias'])
        else:
            dict_aliases[item['index']] = [item['alias']]
    return dict_aliases.get(index, [])


def is_write_index(index, aliases):
    """Return whether an index is the write index in the CAT aliases response."""
    LOGGER.debug("Running is_write_index")
    result = "false"
    for item in aliases:
        if index == item['index'] and item['is_write_index'] == "true":
            result = "true"
            break
    return result


def get_indices(es_client, indices, ignored_indices=()):
    """Return selected, non-ignored index sizes and document counts from CAT."""
    LOGGER.debug("Running get_indices")
    index_patterns = parse_name_patterns(indices)
    result = es_client.cat.indices(
        index=",".join(index_patterns),
        s="index",
        h="index,pri.store.size,store.size,docs.count",
        bytes="mb",
        format="json",
    )
    dict_indices = {}
    for item in result:
        index_name = item["index"]
        if is_name_selected(index_name, index_patterns, ignored_indices):
            dict_indices[index_name] = (
                item["pri.store.size"],
                item["store.size"],
                item["docs.count"],
            )
    return dict_indices


def get_index_settings(es_client, index):
    """Return the Elasticsearch settings for an index."""
    LOGGER.debug("Running get_index_settings")
    return es_client.indices.get_settings(index=index)


def get_data_streams_by_backing_index(
    es_client,
    indices=("*",),
    ignored_indices=(),
) -> dict[str, dict[str, str]]:
    """Map selected, non-ignored backing indices to their data-stream metadata."""
    LOGGER.debug("Running get_data_streams_by_backing_index")
    try:
        response = es_client.indices.get_data_stream(name="*")
    except exceptions.ApiError as error:
        LOGGER.warning("Unable to read data streams; data_stream will be empty: %s", error)
        return {}

    index_patterns = parse_name_patterns(indices)
    backing_index_data_streams = {}
    for data_stream in response.get("data_streams", []):
        data_stream_name = data_stream.get("name")
        if not data_stream_name:
            continue
        if not is_name_selected(data_stream_name, ("*",), ignored_indices):
            continue

        selected_backing_indices = [
            backing_index_name
            for backing_index in data_stream.get("indices", [])
            if (backing_index_name := backing_index.get("index_name"))
            and is_name_selected(backing_index_name, index_patterns, ignored_indices)
        ]
        if not selected_backing_indices:
            continue

        data_stream_metadata = parse_data_stream_metadata(data_stream_name)
        if not data_stream_metadata:
            continue
        for backing_index_name in selected_backing_indices:
            backing_index_data_streams[backing_index_name] = data_stream_metadata
    return backing_index_data_streams


def parse_datetime_as_utc(value: str) -> datetime:
    """Parse an Elasticsearch date string and normalize it to UTC."""
    LOGGER.debug("Running parse_datetime_as_utc")
    return normalize_datetime_to_utc(
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    )


def is_lifecycle_indexing_complete(lifecycle_settings) -> bool:
    """Return whether ILM marked an index as complete after rollover."""
    LOGGER.debug("Running is_lifecycle_indexing_complete")
    return str(lifecycle_settings.get("indexing_complete", "false")).lower() == "true"


def parse_regular_index_metadata(index_name: str, config) -> dict[str, str]:
    """Extract prefix, application, and ILM sequence from a regular index name."""
    LOGGER.debug("Running parse_regular_index_metadata")
    separator = config.get(
        "index_metadata_separator",
        INDEX_METADATA_DEFAULTS["index_metadata_separator"],
    )
    parts = index_name.split(separator)
    if len(parts) < 3 or not all(parts):
        LOGGER.warning(
            "Cannot parse index metadata for %s: expected prefix, application, "
            "and ILM sequence number separated by %r.",
            index_name,
            separator,
        )
        return {}

    return {
        config.get(
            "index_metadata_name_prefix",
            INDEX_METADATA_DEFAULTS["index_metadata_name_prefix"],
        ): parts[0],
        config.get(
            "index_metadata_name_application",
            INDEX_METADATA_DEFAULTS["index_metadata_name_application"],
        ): separator.join(parts[1:-1]),
        config.get(
            "index_metadata_name_ilmseqnum",
            INDEX_METADATA_DEFAULTS["index_metadata_name_ilmseqnum"],
        ): parts[-1],
    }


def parse_data_stream_metadata(data_stream_name: str) -> dict[str, str]:
    """Extract ECS type, dataset, and namespace from a data-stream name."""
    LOGGER.debug("Running parse_data_stream_metadata")
    parts = data_stream_name.split("-")
    if len(parts) != 3 or not all(parts):
        LOGGER.warning(
            "Cannot parse data-stream metadata for %s: expected "
            "type-dataset-namespace.",
            data_stream_name,
        )
        return {}
    return {
        "type": parts[0],
        "dataset": parts[1],
        "namespace": parts[2],
    }


def parse_data_stream_backing_index_metadata(index_name: str, config) -> dict[str, str]:
    """Extract the ILM date and sequence number from a data-stream backing index."""
    LOGGER.debug("Running parse_data_stream_backing_index_metadata")
    match = DATA_STREAM_BACKING_INDEX_PATTERN.fullmatch(index_name)
    if match is None:
        return {}
    return {
        config.get(
            "index_metadata_name_ilmseqdate",
            INDEX_METADATA_DEFAULTS["index_metadata_name_ilmseqdate"],
        ): match["ilm_seq_date"],
        config.get(
            "index_metadata_name_ilmseqnum",
            INDEX_METADATA_DEFAULTS["index_metadata_name_ilmseqnum"],
        ): match["ilm_seq_num"],
    }


def get_index_metadata(
    index_name: str, data_stream: dict[str, str] | None, config
) -> dict[str, str]:
    """Return metadata from a data stream or from a regular index name."""
    LOGGER.debug("Running get_index_metadata")
    metadata = (
        parse_data_stream_backing_index_metadata(index_name, config)
        if data_stream is not None
        else parse_regular_index_metadata(index_name, config)
    )
    application_field = config.get(
        "index_metadata_name_application",
        INDEX_METADATA_DEFAULTS["index_metadata_name_application"],
    )
    if not metadata.get(application_field) and not (data_stream or {}).get("dataset"):
        metadata[application_field] = "undefined"
        LOGGER.warning(
            "Index %s has neither application nor data_stream.dataset; "
            "setting application to 'undefined'.",
            index_name,
        )
    return metadata


def get_index_stats(
        es_client,
        statistics_es_client,
        index_statistics: IndexStatistics,
        index_aliases_object,
        index_settings,
        index_stats_from_cat,
        is_new,
        config,
        target_index=None,
        data_stream: dict[str, str] | None = None,
):
    """Populate current metrics for an index and bulk persist its document."""
    LOGGER.debug("Running get_index_stats")
    index = index_statistics.index
    index_statistics.data_stream = data_stream
    index_statistics.index_metadata = get_index_metadata(
        index,
        data_stream,
        config,
    )
    lifecycle_settings = {}
    if 'lifecycle' in index_settings[index]['settings']['index']:
        lifecycle_settings = index_settings[index]['settings']['index']['lifecycle']
        index_statistics.rollover_alias = lifecycle_settings.get('rollover_alias')
        if "true" == is_write_index(index, index_aliases_object):
            index_statistics.state = "is_write_index"
            index_statistics.is_write_index = True
        else:
            index_statistics.state = "indexing_complete"
            index_statistics.is_write_index = False
    else:
        index_statistics.state = "no_lifecycle"
        index_statistics.is_write_index = False
    aliases_for_index = get_aliases_for_index(index, index_aliases_object)
    index_statistics.aliases = aliases_for_index
    ilm_explain_result = es_client.ilm.explain_lifecycle(index=index)
    ilm_index_state = ilm_explain_result['indices'][index]
    index_statistics.rollover_date = None
    index_statistics.rollover_date_as_string = None
    if (
        ilm_index_state['managed']
        and not index_statistics.is_write_index
        and is_lifecycle_indexing_complete(lifecycle_settings)
    ):
        lifecycle_date_millis = ilm_index_state.get('lifecycle_date_millis')
        if lifecycle_date_millis:
            index_statistics.rollover_date = int(lifecycle_date_millis)
            index_statistics.rollover_date_as_string = datetime.fromtimestamp(
                int(lifecycle_date_millis) / 1000,
                tz=UTC,
            )
        else:
            LOGGER.warning(
                "Cannot add rollover_date to index %s because "
                "lifecycle_date_millis does not exist.",
                index,
            )
    index_statistics.creation_date = int(index_settings[index]['settings']['index']['creation_date'])
    index_statistics.creation_date_as_string = datetime.fromtimestamp(
        int(index_settings[index]['settings']['index']['creation_date']) / 1000,
        tz=UTC,
    )
    index_statistics.pri_store_size_in_mb = int(index_stats_from_cat[0])
    index_statistics.store_size_in_mb = int(index_stats_from_cat[1])
    index_mapping = es_client.indices.get_mapping(index=index)
    mapping_properties = index_mapping[index]["mappings"].get("properties", {})
    index_statistics.fields_count = count_fields(mapping_properties)
    docs_count = int(index_stats_from_cat[2])
    timestamp_matches = es_client.search(
        index=index,
        query={"exists": {"field": "@timestamp"}},
        size=1,
        source=False,
        terminate_after=1,
        track_total_hits=False,
    )
    timestamp_exists = bool(timestamp_matches["hits"]["hits"])
    if timestamp_exists:
        if docs_count != 0:
            result = es_client.search(index=index, size=0, aggs={
                "timestamp_stats": {
                    "stats": {
                        "field": "@timestamp"
                    }
                }
            })
            index_statistics.timestamp_min = result['aggregations']['timestamp_stats']['min']
            index_statistics.timestamp_min_as_string = parse_datetime_as_utc(
                result['aggregations']['timestamp_stats']['min_as_string']
            )
            index_statistics.timestamp_max = result['aggregations']['timestamp_stats']['max']
            index_statistics.timestamp_max_as_string = parse_datetime_as_utc(
                result['aggregations']['timestamp_stats']['max_as_string']
            )
            index_statistics.docs_count = docs_count
            index_statistics.time_range = (index_statistics.timestamp_max - index_statistics.timestamp_min) / 1000
            index_statistics.timestamp_range_hours = index_statistics.time_range / 3600
            index_statistics.timestamp_range_days = index_statistics.timestamp_range_hours / 24
            index_statistics.log_size_avg_in_kb = index_statistics.pri_store_size_in_mb * 1024 / float(docs_count)
            if index_statistics.timestamp_range_hours != 0:
                index_statistics.docs_per_hour = index_statistics.docs_count / index_statistics.timestamp_range_hours
                index_statistics.mb_per_hour = index_statistics.avg_log_size_in_mb
                if config["log_hourly"]:
                    result2 = es_client.search(index=index, size=0, aggs={
                        "logs_over_time": {
                            "date_histogram": {
                                "field": "@timestamp",
                                "calendar_interval": "hour"
                            }
                        }
                    })
                    log_to_hourly_index(
                        statistics_es_client,
                        index_statistics,
                        result2,
                        config,
                    )
        else:
            index_statistics.docs_count = 0
    else:
        LOGGER.info("Index %s has no documents with @timestamp.", index)
    target_index = target_index or config["indices_statistics_index_name"]
    update_last_seen_and_bulk_index(
        statistics_es_client,
        [(target_index, index_statistics)],
        operation="index" if is_new else "update",
    )


def get_latest_hourly_timestamp(
    es_client,
    hourly_index_name: str,
    index_statistics: IndexStatistics,
) -> datetime | None:
    """Return the latest stored hourly timestamp for one index in one cluster."""
    LOGGER.debug("Running get_latest_hourly_timestamp")
    response = es_client.search(
        index=hourly_index_name,
        size=1,
        query={
            "bool": {
                "filter": [
                    {"term": {"cluster_uuid": index_statistics.cluster_uuid}},
                    {"term": {"index": index_statistics.index}},
                ]
            }
        },
        sort=[{"@timestamp": {"order": "desc"}}],
        source=["@timestamp"],
    )
    hits = response.get("hits", {}).get("hits", [])
    if not hits:
        return None

    timestamp = hits[0].get("_source", {}).get("@timestamp")
    if timestamp is None:
        return None
    if isinstance(timestamp, datetime):
        return normalize_datetime_to_utc(timestamp)
    return parse_datetime_as_utc(timestamp)


def get_hourly_document_id(
    index_statistics: IndexStatistics,
    timestamp: datetime,
) -> str:
    """Build a stable cluster-, index-, and hour-specific hourly document ID."""
    LOGGER.debug("Running get_hourly_document_id")
    return (
        f"{index_statistics.cluster_uuid}#{index_statistics.index}#"
        f"{format_datetime_as_utc(timestamp)}"
    )


def log_to_hourly_index(es_client, index_statistics: IndexStatistics, hourly_result, config):
    """Store new or current cluster-scoped hourly counts and index-size averages."""
    LOGGER.debug("Running log_to_hourly_index")
    hourly_index_name = config["indices_statistics_hourly_index_name"]
    if not ensure_index_exists(es_client, hourly_index_name):
        return

    latest_stored_timestamp = get_latest_hourly_timestamp(
        es_client,
        hourly_index_name,
        index_statistics,
    )
    hourly_buckets = [
        (parse_datetime_as_utc(bucket_item["key_as_string"]), bucket_item)
        for bucket_item in hourly_result["aggregations"]["logs_over_time"]["buckets"]
    ]
    if latest_stored_timestamp is not None:
        hourly_buckets = [
            (timestamp, bucket_item)
            for timestamp, bucket_item in hourly_buckets
            if timestamp >= latest_stored_timestamp
        ]

    with bulk_write_session(es_client, config):
        for timestamp, bucket_item in hourly_buckets:
            hourly_document = {
                '@timestamp': format_datetime_as_utc(timestamp),
                'cluster_uuid': index_statistics.cluster_uuid,
                'index': index_statistics.index,
                'docs_count': int(bucket_item['doc_count']),
                'avg_log_size_in_mb': index_statistics.avg_log_size_in_mb,
            }
            if index_statistics.data_stream is not None:
                hourly_document['data_stream'] = index_statistics.data_stream
            hourly_document.update(index_statistics.index_metadata)
            hourly_document['statistics_version'] = get_application_version()
            queue_document(
                es_client, hourly_index_name, hourly_document,
                get_hourly_document_id(index_statistics, timestamp),
            )


def record_index_error(es_client, target_index, index_statistics: IndexStatistics, error, *, is_new=False) -> None:
    """Persist an index-level Elasticsearch error in its statistics document."""
    LOGGER.debug("Running record_index_error")
    index_statistics.state = "error"
    index_statistics.state_details = [str(error)]
    index_statistics.is_write_index = False
    update_last_seen_and_bulk_index(
        es_client, [(target_index, index_statistics)],
        operation="index" if is_new else "update",
    )
    LOGGER.warning("Unable to collect statistics for index %s: %s", index_statistics.index, error)



def process_non_deleted_indices(es_client, is_indices, current_cluster_indices, config):
    """Refresh observed indices and mark missing tracked indices as deleted."""
    LOGGER.debug("Running process_non_deleted_indices")
    LOGGER.info("Processing all non deleted indices")
    is_indices_filtered = get_non_deleted_indices_from_indices_statistics_index(is_indices)

    LOGGER.info(
        "Loaded %s non-deleted indices from %s index",
        len(is_indices_filtered),
        config["indices_statistics_index_name"],
    )
    observed_documents = []
    deleted_documents = []
    for item in is_indices_filtered:
        LOGGER.debug(f"Print item: {item}")
        index_statistics = IndexStatistics.from_source(item['_source'])
        if not is_name_selected(
            index_statistics.index,
            config.get("indices", config.get("index", ("*",))),
            config.get("ignored_indices", ()),
        ):
            continue
        if index_statistics.index in current_cluster_indices:
            LOGGER.debug(f"Index {index_statistics.index} exists in cluster")
            observed_documents.append((item['_index'], index_statistics))
        else:
            LOGGER.debug(f"Index {index_statistics.index} does not exist in cluster")
            index_statistics.state = "deleted"
            deleted_documents.append((item['_index'], index_statistics))

    update_last_seen_and_bulk_index(es_client, observed_documents, operation="update")
    bulk_index_documents(es_client, deleted_documents, operation="update")


def process_all_cluster_indices(
        es_client,
        statistics_es_client,
        is_indices,
        cluster_indices,
        index_aliases,
        config,
        data_streams_by_backing_index: dict[str, dict[str, str]] | None = None,
):
    """Create or refresh statistics documents for applicable cluster indices."""
    LOGGER.debug("Running process_all_cluster_indices")
    LOGGER.info("Processing all cluster indices")
    data_streams_by_backing_index = data_streams_by_backing_index or {}
    dict_is_indices = {}
    for item in is_indices:
        index_statistics = IndexStatistics.from_source(item['_source'])
        dict_is_indices[index_statistics.index] = index_statistics.state
    LOGGER.debug(f"dict_is_indices: {dict_is_indices}")
    filtered_cluster_indices = []
    for index in cluster_indices:
        if index not in dict_is_indices or dict_is_indices[index] in {
            "is_write_index",
            "deleted",
        }:
            filtered_cluster_indices.append(index)
    LOGGER.debug(f"filtered cluster indices: {filtered_cluster_indices}")
    for index in filtered_cluster_indices:
        LOGGER.debug(f"Processing index {index}")
        if index.endswith("_restored"):
            LOGGER.debug(f"Skipping index {index}")
            continue

        target_index = config["indices_statistics_index_name"]
        is_new = False
        try:
            doc = get_document_by_id_from_indices_statistics_index(
                statistics_es_client,
                f"{config['cluster_uuid']}#{index}",
                config,
            )
            index_statistics = IndexStatistics.from_source(doc['_source'])
            target_index = doc['_index']
        except exceptions.NotFoundError:
            index_statistics = IndexStatistics(
                index=index,
                timestamp=datetime.now(UTC),
                cluster_uuid=config["cluster_uuid"],
            )
            is_new = True
            LOGGER.debug(f"Doc doesn't exist in IS, {index}")

        try:
            index_settings = get_index_settings(es_client, index)
            docs_count = int(cluster_indices[index][2])
            data_stream = data_streams_by_backing_index.get(index)
            # This will update document with stats, which has is_write_index from previous run
            if is_new or (index_statistics.state == "is_write_index" and docs_count != 0):
                LOGGER.debug(f"Collecting statistics for index {index}")
                get_index_stats(
                    es_client,
                    statistics_es_client,
                    index_statistics,
                    index_aliases,
                    index_settings,
                    cluster_indices[index],
                    is_new,
                    config,
                    target_index,
                    data_stream,
                )
            else:
                index_metadata = get_index_metadata(index, data_stream, config)
                if (
                    index_statistics.data_stream != data_stream
                    or index_statistics.index_metadata != index_metadata
                ):
                    index_statistics.data_stream = data_stream
                    index_statistics.index_metadata = index_metadata
                    update_last_seen_and_bulk_index(
                        statistics_es_client,
                        [(target_index, index_statistics)],
                        operation="update",
                    )
        except exceptions.ApiError as error:
            record_index_error(
                statistics_es_client,
                target_index,
                index_statistics,
                error,
                is_new=is_new,
            )



def check_index(index):
    """Normalize a trailing ``-*`` pattern for matching existing aliases."""
    LOGGER.debug("Running check_index")
    if index.endswith("-*"):
        edited_index = index[:-2] + "*"
        LOGGER.warning(f"Index {index} was reduced to {edited_index} in order to match existing aliases")
        return edited_index
    else:
        return index


def count_fields(properties):
    """Count mapping fields recursively, including multi-fields and nested properties."""
    LOGGER.debug("Running count_fields")
    count = 0
    for field, details in properties.items():
        count += 1
        if "fields" in details:
            count += count_fields(details["fields"])
        elif "properties" in details:
            count += count_fields(details["properties"])
    return count


def prepare_for_aliases_request(index):
    """Convert an index name or wildcard into the matching alias prefix."""
    LOGGER.debug("Running prepare_for_aliases_request")
    if index.endswith("-*"):
        return index[:-2]
    elif re.search(r"-\d{6}$", index):
        return index[:-7]
    else:
        return index


def run_indices_statistics(es, config):
    """Execute the index-statistics methods selected for this module."""
    LOGGER.debug("Running run_indices_statistics")
    statistics_es_client = get_statistics_elasticsearch_client(es, config)
    if not ensure_index_exists(
        statistics_es_client,
        config["indices_statistics_index_name"],
    ):
        return

    with bulk_write_session(statistics_es_client, config):
        config["cluster_uuid"] = get_cluster_uuid(es)

        methods = get_module_methods(config, INDICES_STATISTICS_MODULE)
        index_patterns = config.get("indices", config.get("index", ("*",)))
        ignored_indices = config.get("ignored_indices", ())
        alias_patterns = ",".join(
            prepare_for_aliases_request(pattern)
            for pattern in parse_name_patterns(index_patterns)
        )
        LOGGER.info("Processing indices %s with methods [%s]", index_patterns, methods)

        if "is" in methods:
            LOGGER.info("is executed")

            indices_statistics_data = load_with_scroll(statistics_es_client, config)
            current_cluster_indices = get_indices(es, index_patterns, ignored_indices)
            process_non_deleted_indices(
                statistics_es_client,
                indices_statistics_data,
                current_cluster_indices,
                config,
            )

            aliases = es.cat.aliases(
                name=alias_patterns,
                s="index",
                h="index,alias,is_write_index",
                format="json",
            )
            current_cluster_indices = get_indices(es, index_patterns, ignored_indices)
            data_streams_by_backing_index = get_data_streams_by_backing_index(
                es,
                index_patterns,
                ignored_indices,
            )
            process_all_cluster_indices(
                es,
                statistics_es_client,
                indices_statistics_data,
                current_cluster_indices,
                aliases,
                config,
                data_streams_by_backing_index,
            )


def main():
    """Run the index statistics command-line program."""
    LOGGER.debug("Running main")
    config = ArgParser(ArgParser.INDICES_STATISTICS).get_config()
    run_statistics_script(
        run_indices_statistics,
        config,
        record_run=True,
        run_upgrades=True,
        module_name=INDICES_STATISTICS_MODULE,
    )


if __name__ == '__main__':
    main()

# Transition states
# is_write_index
# indexing_complete
# deleted
