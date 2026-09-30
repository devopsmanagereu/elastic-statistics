# Author: Stanislav Novotny

from elasticsearch9 import exceptions
from elastic_transport import ApiResponseMeta, NodeConfig, HttpHeaders
from elasticsearch9.helpers import scan
from IndexStatistics import IndexStatistics
from action_registry import DATA_ANALYTICS_ACTIONS
from arg_parser import ArgParser
from datetime import datetime
import pytz
import logging
import re
from common import (
    ensure_index_exists,
    get_statistics_elasticsearch_client,
    index_document,
    run_statistics_script,
)

LOGGER = logging.getLogger(__name__)


def get_actions() -> frozenset[str]:
    """Return the actions handled by this analytics runner."""
    return DATA_ANALYTICS_ACTIONS


def get_no_lifecycle_indices(all_indices):
    """Return statistics documents for indices that have no lifecycle policy."""
    result = []
    for index in all_indices:
        statistics = IndexStatistics.from_source(index['_source'])
        if statistics.state == "no_lifecycle":
            result.append(index)
    return result

# TODO replace request for loaded data
def get_docs_count_zero_indices_in_last_48hours(es_client, config):
    """Find statistics documents for indices with no documents updated in two days."""
    result = es_client.search(index=config["indices_statistics_index_name"], size=100000, query={
        "bool": {
            "filter": [
                {
                    "term": {
                        "docs_count": {
                            "value": 0
                        }
                    }
                }
            ],
            "must": [
                {"range": {
                    "@timestamp": {
                        "gte": "now-2d"
                    }
                }}
            ]
        }
    })
    return result



def get_index_stats(
        es_client,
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
                log_to_hourly_index(es_client, index_statistics, result2, config)
    else:
        index_statistics.docs_count = 0
    index_statistics.last_update = datetime.now(tz=pytz.timezone('Europe/Prague'))
    if is_new:
        index_document(es_client, config["indices_statistics_index_name"], index_statistics)
    else:
        index_document(es_client, target_index, index_statistics)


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


def process_all_cluster_indices(es_client, is_indices, cluster_indices, index_aliases, config):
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
        try:
            doc = get_document_by_id_from_indices_statistics_index(es_client, index, config)
            index_statistics = IndexStatistics.from_source(doc['_source'])
            docs_count = int(cluster_indices[index][2])
            index_settings = get_index_settings(es_client, index)
            # This will update document with stats, which has is_write_index from previous run
            if index_statistics.state == "is_write_index" and docs_count != 0:
                LOGGER.debug(f"Doc exists in IS, {index}")
                get_index_stats(
                    es_client,
                    index_statistics,
                    index_aliases,
                    index_settings,
                    cluster_indices[index],
                    False,
                    config,
                    doc['_index'],
                )
        except exceptions.NotFoundError:
            index_statistics = IndexStatistics(
                index=index,
                timestamp=datetime.now(tz=pytz.timezone('Europe/Prague')),
            )
            LOGGER.debug(f"Doc doesn't exist in IS, {index}")
            get_index_stats(
                es_client,
                index_statistics,
                index_aliases,
                get_index_settings(es_client, index),
                cluster_indices[index],
                True,
                config,
            )
        except exceptions.AuthenticationException:
            LOGGER.warning(f"Can't process index {index} because of AuthenticationException")


def process_snapshots(source_es_client, statistics_es_client, repository_name, config):
    """Record previously unprocessed snapshot identifiers on their indices."""
    LOGGER.info("Processing all snapshots")
    result = source_es_client.cat.snapshots(repository=repository_name, format="json")

    all_already_processed_snapshots = get_all_already_processed_snapshots(
        statistics_es_client,
        config,
    )
    #
    for item in result:
        if item['id'] not in all_already_processed_snapshots:
            result2 = source_es_client.snapshot.get(
                repository=repository_name,
                format="json",
                snapshot=item['id'],
            )
            LOGGER.debug(f"Processing snapshot {item['id']}  and it's indices {result2['snapshots'][0]['indices']}")
            for snapshotted_index in result2['snapshots'][0]['indices']:
                add_snapshot_id_to_index(
                    statistics_es_client,
                    item['id'],
                    snapshotted_index,
                    config,
                )

# TODO replace with scroll result
def get_all_already_processed_snapshots(es_client, config):
    """Return unique snapshot identifiers already recorded in statistics documents."""
    result = es_client.search(index=config["indices_statistics_index_name"], size=100000)
    snapshots_set = set()
    for item in result['hits']['hits']:
        index_statistics = IndexStatistics.from_source(item['_source'])
        snapshots_set.update(index_statistics.snapshots)
    return snapshots_set

# TODO remove all_indices search, replace with already loaded collection
def remove_snapshot_id_from_index(
        source_es_client,
        statistics_es_client,
        repository_name,
        indices_statistics_data,
):
    """Remove identifiers for snapshots that no longer exist in the repository."""
    all_snapshots = source_es_client.cat.snapshots(
        repository=repository_name,
        format="json",
    )
    all_snapshots_set = set()
    for snapshot in all_snapshots:
        all_snapshots_set.add(snapshot['id'])
    for item in indices_statistics_data:
        index_statistics = IndexStatistics.from_source(item['_source'])
        current_snapshots = index_statistics.snapshots
        index_statistics.snapshots = [
            snapshot for snapshot in current_snapshots if snapshot in all_snapshots_set
        ]
        if len(index_statistics.snapshots) != len(current_snapshots):
            for snapshot in set(current_snapshots) - set(index_statistics.snapshots):
                LOGGER.debug(f"removed: {snapshot} from {index_statistics.index}")
            index_statistics.snapshot_count = len(index_statistics.snapshots)
            index_statistics.latest_snapshot = index_statistics.snapshots[-1] if index_statistics.snapshots else None
            print(f"changed true {item['_index']}")
            index_document(
                statistics_es_client,
                item['_index'],
                index_statistics,
                item['_id'],
            )


def add_snapshot_id_to_index(es_client, snapshot_id, index, config):
    """Add a snapshot identifier to an index's statistics document, creating it if needed."""
    try:
        doc = get_document_by_id_from_indices_statistics_index(es_client, index, config)
        index_statistics = IndexStatistics.from_source(doc['_source'])
        if snapshot_id not in index_statistics.snapshots:
            index_statistics.snapshots.append(snapshot_id)
        index_statistics.latest_snapshot = snapshot_id
        index_statistics.snapshot_count = len(index_statistics.snapshots)
        index_document(es_client, doc['_index'], index_statistics)
    except exceptions.NotFoundError:
        index_statistics = IndexStatistics(
            index=index,
            timestamp=datetime.now(tz=pytz.timezone('Europe/Prague')),
            state="found_in_snapshot",
            snapshots=[snapshot_id],
            latest_snapshot=snapshot_id,
            snapshot_count=1,
        )
        index_document(es_client, config["indices_statistics_index_name"], index_statistics)

def write_to_file(filename, text):
    """Append text to a report file."""
    f = open(filename, "a")
    f.write(text)
    f.close()


def load_with_scroll(es_client, config):
    """Return all statistics documents by scanning the statistics index."""
    scan_result = scan(es_client,
         query={"query": {"match_all": {}}},
         index=config["indices_statistics_index_name"]
         )
    downloaded_result = []
    for value in scan_result:
        downloaded_result.append(value)
    return downloaded_result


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

# Remove
def count_fields_with_structure(properties):
    """Summarize root, multi-field, and nested-property counts in a mapping."""
    count = []
    fields_count = 0
    properties_count = 0
    for field, details in properties.items():
        print(field)
        if "fields" in details:
            fields_count += len(details["fields"])
        elif "properties" in details:
            properties_count += len(details["properties"])
    count.append(("root_element_count", len(properties.items())))
    count.append(("fields_count", fields_count))
    count.append(("properties_count", properties_count))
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
    if not ensure_index_exists(statistics_es_client, config["indices_statistics_index_name"]):
        return

    LOGGER.info("Processing index %s with actions [%s]", config["index"], config["actions"])
    actions = config["actions"]
    repository_names = config.get("s3_repository_name", [])
    if isinstance(repository_names, str):
        repository_names = [repository_names]
    if 'rsid' in actions:
        LOGGER.info("rsid executed")
        indices_statistics_data = load_with_scroll(statistics_es_client, config)
        for repository_name in repository_names:
            remove_snapshot_id_from_index(
                es,
                statistics_es_client,
                repository_name,
                indices_statistics_data,
            )
    if 'ps' in actions:
        LOGGER.info("ps executed")
        for repository_name in repository_names:
            process_snapshots(es, statistics_es_client, repository_name, config)
    if 'nolc' in actions:
        LOGGER.info("nolc executed")
        indices_statistics_data = load_with_scroll(statistics_es_client, config)
        result = get_no_lifecycle_indices(indices_statistics_data)
        if len(result) != 0:
            write_to_file(f'no_lifecycle_indices_{config["elastic_host"]}_{config["es_port"]}.txt',
                          format_collection_for_report(result))
    if 'zero' in actions:
        LOGGER.info("zero executed")
        result = get_docs_count_zero_indices_in_last_48hours(statistics_es_client, config)
        if int(result['hits']['total']['value']) != 0:
            write_to_file(f'no_docs_indices_{config["elastic_host"]}_{config["es_port"]}.txt',
                          format_collection_for_report(result))
    if 'custom' in actions:
        LOGGER.info("custom executed")
        indices = get_indices(es, "docker_logs*")
        print(indices)
        indices_statistics_data = load_with_scroll(statistics_es_client, config)
        for index in indices_statistics_data:
            print(index)
            for cat_index in indices.keys():
                if cat_index == index['_id']:
                    index_mapping = es.indices.get_mapping(index=index['_id'])
                    print(index_mapping)
                    mapping_properties = index_mapping[index['_id']]["mappings"]["properties"]
                    index_statistics = IndexStatistics.from_source(index['_source'])
                    index_statistics.fields_count = count_fields(mapping_properties)
                    index_document(
                        statistics_es_client,
                        index['_index'],
                        index_statistics,
                        index['_id'],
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
