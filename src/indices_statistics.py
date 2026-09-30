# Author: Stanislav Novotny

from elasticsearch9 import exceptions
from elastic_transport import ApiResponseMeta, NodeConfig, HttpHeaders
from IndexStatistics import IndexStatistics
from action_registry import INDICES_STATISTICS_ACTIONS
from arg_parser import ArgParser
from datetime import datetime
import pytz
import logging
import re
from common import (
    ensure_index_exists,
    get_cluster_uuid,
    get_statistics_elasticsearch_client,
    index_document,
    load_with_scroll,
    run_statistics_script,
)

LOGGER = logging.getLogger(__name__)


def get_actions() -> frozenset[str]:
    """Return the actions handled by this statistics runner."""
    return INDICES_STATISTICS_ACTIONS


def get_non_deleted_indices_from_indices_statistics_index(all_indices):
    """Return statistics documents for indices that should remain in the cluster."""
    result = []
    for index in all_indices:
        statistics = IndexStatistics.from_source(index['_source'])
        if statistics.state in ["is_write_index", "indexing_complete"]:
            result.append(index)
    return result


def get_document_by_id_from_indices_statistics_index(es_client, doc_id, config):
    """Return one statistics document by its identifier or raise ``NotFoundError``."""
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
    result = "false"
    for item in aliases:
        if index == item['index'] and item['is_write_index'] == "true":
            result = "true"
            break
    return result


def get_indices(es_client, index):
    """Return index sizes and document counts from the Elasticsearch CAT indices API."""
    result = es_client.cat.indices(index=index, s="index", h="index,pri.store.size,store.size,docs.count", bytes="mb",
                                   format="json")
    dict_indices = {}
    for item in result:
        dict_indices[item['index']] = (item['pri.store.size'], item['store.size'], item['docs.count'])
    return dict_indices


def get_index_settings(es_client, index):
    """Return the Elasticsearch settings for an index."""
    return es_client.indices.get_settings(index=index)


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
):
    """Populate current metrics for an index and persist its statistics document."""
    index = index_statistics.index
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
    if ilm_explain_result['indices'][index]['managed']:
        if ilm_explain_result['indices'][index].get('lifecycle_date_millis'):
            index_statistics.rollover_date = int(ilm_explain_result['indices'][index]['lifecycle_date_millis'])
            index_statistics.rollover_date_as_string = datetime.fromtimestamp(
                int(ilm_explain_result['indices'][index]['lifecycle_date_millis']) / 1000,
                tz=pytz.timezone('Europe/Prague'))
        else:
            LOGGER.warning(
                f"Can't add rollover_date to index {index} because field lifecycle_date_millis doesn't exist")
    index_statistics.creation_date = int(index_settings[index]['settings']['index']['creation_date'])
    index_statistics.creation_date_as_string = datetime.fromtimestamp(
        int(index_settings[index]['settings']['index']['creation_date']) / 1000, tz=pytz.timezone('Europe/Prague'))
    index_statistics.pri_store_size_in_mb = int(index_stats_from_cat[0])
    index_statistics.store_size_in_mb = int(index_stats_from_cat[1])
    index_mapping = es_client.indices.get_mapping(index=index)
    mapping_properties = index_mapping[index]["mappings"]["properties"]
    index_statistics.fields_count = count_fields(mapping_properties)
    docs_count = int(index_stats_from_cat[2])
    if docs_count != 0:
        result = es_client.search(index=index, size=0, aggs={
            "timestamp_stats": {
                "stats": {
                    "field": "@timestamp"
                }
            }
        })
        index_statistics.timestamp_min = result['aggregations']['timestamp_stats']['min']
        index_statistics.timestamp_min_as_string = datetime.fromisoformat(
            result['aggregations']['timestamp_stats']['min_as_string'].replace("Z", "+00:00")
        )
        index_statistics.timestamp_max = result['aggregations']['timestamp_stats']['max']
        index_statistics.timestamp_max_as_string = datetime.fromisoformat(
            result['aggregations']['timestamp_stats']['max_as_string'].replace("Z", "+00:00")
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
    index_statistics.last_update = datetime.now(tz=pytz.timezone('Europe/Prague'))
    if is_new:
        index_document(
            statistics_es_client,
            config["indices_statistics_index_name"],
            index_statistics,
        )
    else:
        index_document(statistics_es_client, target_index, index_statistics)


def log_to_hourly_index(es_client, index_statistics: IndexStatistics, hourly_result, config):
    """Store hourly document counts and the average primary-index size in MB."""
    hourly_index_name = config["indices_statistics_hourly_index_name"]
    if not ensure_index_exists(es_client, hourly_index_name):
        return

    bulk_data = []
    buckets = hourly_result['aggregations']['logs_over_time']['buckets']
    for hour_id, bucket_item in enumerate(buckets):
        doc_bulk_metadata = {
            'index': {
                '_index': hourly_index_name,
                '_id': f"{index_statistics.index}#{hour_id}",
            }
        }
        bulk_data.append(doc_bulk_metadata)
        bulk_data.append(
            {
                '@timestamp': datetime.fromisoformat(
                    bucket_item['key_as_string'].replace("Z", "+00:00")
                ),
                'index_name': index_statistics.index,
                'docs_count': int(bucket_item['doc_count']),
                'avg_log_size_in_mb': index_statistics.avg_log_size_in_mb,
            }
        )
    if bulk_data:
        es_client.bulk(body=bulk_data)


def record_index_error(es_client, target_index, index_statistics: IndexStatistics, error) -> None:
    """Persist an index-level Elasticsearch error in its statistics document."""
    index_statistics.state = "error"
    index_statistics.state_details = [str(error)]
    index_statistics.is_write_index = False
    index_statistics.last_update = datetime.now(tz=pytz.timezone('Europe/Prague'))
    index_document(es_client, target_index, index_statistics)
    LOGGER.warning("Unable to collect statistics for index %s: %s", index_statistics.index, error)



def process_non_deleted_indices(es_client, is_indices, current_cluster_indices, config):
    """Mark tracked indices that are no longer present in the cluster as deleted."""
    LOGGER.info("Processing all non deleted indices")
    is_indices_filtered = get_non_deleted_indices_from_indices_statistics_index(is_indices)

    LOGGER.info(
        "Loaded %s non-deleted indices from %s index",
        len(is_indices_filtered),
        config["indices_statistics_index_name"],
    )
    for item in is_indices_filtered:
        LOGGER.debug(f"Print item: {item}")
        index_statistics = IndexStatistics.from_source(item['_source'])
        if index_statistics.index in current_cluster_indices:
            LOGGER.debug(f"Index {index_statistics.index} exists in cluster")
        else:
            LOGGER.debug(f"Index {index_statistics.index} does not exist in cluster")
            index_statistics.state = "deleted_from_cluster"
            index_statistics.last_update = datetime.now(tz=pytz.timezone('Europe/Prague'))
            index_document(es_client, item['_index'], index_statistics)


def process_all_cluster_indices(
        es_client,
        statistics_es_client,
        is_indices,
        cluster_indices,
        index_aliases,
        config,
):
    """Create or refresh statistics documents for applicable cluster indices."""
    LOGGER.info("Processing all cluster indices")
    dict_is_indices = {}
    for item in is_indices:
        index_statistics = IndexStatistics.from_source(item['_source'])
        dict_is_indices[index_statistics.index] = index_statistics.state
    LOGGER.debug(f"dict_is_indices: {dict_is_indices}")
    filtered_cluster_indices = []
    for index in cluster_indices:
        if index not in dict_is_indices or dict_is_indices[index] == "is_write_index":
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
                timestamp=datetime.now(tz=pytz.timezone('Europe/Prague')),
                cluster_uuid=config["cluster_uuid"],
            )
            is_new = True
            LOGGER.debug(f"Doc doesn't exist in IS, {index}")

        try:
            index_settings = get_index_settings(es_client, index)
            docs_count = int(cluster_indices[index][2])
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
                )
        except exceptions.ApiError as error:
            record_index_error(
                statistics_es_client,
                target_index,
                index_statistics,
                error,
            )



def check_index(index):
    """Normalize a trailing ``-*`` pattern for matching existing aliases."""
    if index.endswith("-*"):
        edited_index = index[:-2] + "*"
        LOGGER.warning(f"Index {index} was reduced to {edited_index} in order to match existing aliases")
        return edited_index
    else:
        return index


def count_fields(properties):
    """Count mapping fields recursively, including multi-fields and nested properties."""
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
    if index.endswith("-*"):
        return index[:-2]
    elif re.search(r"-\d{6}$", index):
        return index[:-7]
    else:
        return index


def run_indices_statistics(es, config):
    """Execute the index-specific actions selected by the command line."""
    statistics_es_client = get_statistics_elasticsearch_client(es, config)
    if not ensure_index_exists(
        statistics_es_client,
        config["indices_statistics_index_name"],
    ):
        return

    config["cluster_uuid"] = get_cluster_uuid(es)

    LOGGER.info("Processing index %s with actions [%s]", config["index"], config["actions"])
    checked_index = check_index(config["index"])
    edited_for_aliases_request = prepare_for_aliases_request(config["index"])

    actions = config["actions"]
    if 'is' in actions:
        LOGGER.info("is executed")

        indices_statistics_data = load_with_scroll(statistics_es_client, config)
        current_cluster_indices = get_indices(es, checked_index)
        process_non_deleted_indices(
            statistics_es_client,
            indices_statistics_data,
            current_cluster_indices,
            config,
        )

        indices_statistics_data = load_with_scroll(statistics_es_client, config)
        aliases = es.cat.aliases(name=edited_for_aliases_request, s="index", h="index,alias,is_write_index",
                                 format="json")
        current_cluster_indices = get_indices(es, checked_index)
        process_all_cluster_indices(
            es,
            statistics_es_client,
            indices_statistics_data,
            current_cluster_indices,
            aliases,
            config,
        )


def main():
    """Run the index statistics command-line program."""
    config = ArgParser(ArgParser.INDICES_STATISTICS).get_config()
    run_statistics_script(run_indices_statistics, config)


if __name__ == '__main__':
    main()

# Transition states
# is_write_index
# indexing_complete
# archiving_in_progress
# archived_successfully
# archived_error
# deleted_from_cluster
# deleted_from_s3
# found_in_snapshot
