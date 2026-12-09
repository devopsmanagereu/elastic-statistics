# Author: Stanislav Novotny

from elasticsearch9 import exceptions
from elastic_transport import ApiResponseMeta, NodeConfig, HttpHeaders
from elasticsearch9.helpers import scan
from IndexStatistics import IndexStatistics
from action_registry import DATA_ANALYTICS_MODULE
from action_registry import get_module_methods
from arg_parser import ArgParser, parse_repository_names
from datetime import datetime
import pytz
import logging
import re
from common import (
    ConfigurationError,
    ensure_index_exists,
    get_statistics_elasticsearch_client,
    index_document,
    is_name_selected,
    parse_name_patterns,
    run_statistics_script,
)

LOGGER = logging.getLogger(__name__)


def get_default_methods() -> tuple[str, ...]:
    """Return the methods executed when this module has no explicit selection."""
    LOGGER.debug("Running get_default_methods")
    return ("ps",)


def get_no_lifecycle_indices(all_indices):
    """Return statistics documents for indices that have no lifecycle policy."""
    LOGGER.debug("Running get_no_lifecycle_indices")
    result = []
    for index in all_indices:
        statistics = IndexStatistics.from_source(index['_source'])
        if statistics.state == "no_lifecycle":
            result.append(index)
    return result

# TODO replace request for loaded data
def get_docs_count_zero_indices_in_last_48hours(es_client, config):
    """Find statistics documents for indices with no documents updated in two days."""
    LOGGER.debug("Running get_docs_count_zero_indices_in_last_48hours")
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


def run_check_snapshots(es, config):
    """Execute the check-snapshots command.
    It gets all indices from all snapshots from given repository and check if they are in the cluster.
    Result is printed in table.
    Table 1: Indices without snapshot.
    Table 2: Indices from snapshots, which don't have index in cluster. First column index name, second column snapshot name.
    """
    LOGGER.debug("Running run_check_snapshots")
    repository_names = parse_repository_names(config.get("s3_repository_name") or [])
    if not repository_names:
        raise ConfigurationError("Snapshot checking requires at least one snapshot repository.")

    index_patterns = config.get("indices", ("*",))
    ignored_indices = config.get("ignored_indices", ())
    cluster_indices = {
        item["index"]
        for item in es.cat.indices(
            index=",".join(parse_name_patterns(index_patterns)),
            format="json",
            h="index",
            expand_wildcards="all",
        )
        if is_name_selected(item["index"], index_patterns, ignored_indices)
    }
    snapshot_indices = set()
    missing_index_snapshots = set()
    for repository_name in repository_names:
        response = es.snapshot.get(repository=repository_name, snapshot="_all")
        for snapshot in response["snapshots"]:
            if not is_name_selected(
                snapshot["snapshot"],
                config.get("snapshots", ("*",)),
                config.get("ignored_snapshots", ()),
            ):
                continue
            selected_snapshot_indices = [
                index
                for index in snapshot["indices"]
                if is_name_selected(index, index_patterns, ignored_indices)
            ]
            snapshot_indices.update(selected_snapshot_indices)
            missing_index_snapshots.update(
                (index, snapshot["snapshot"])
                for index in selected_snapshot_indices
                if index not in cluster_indices
            )

    tables = (
        (
            "Table 1: Indices without snapshot",
            ("Index",),
            [(index,) for index in sorted(cluster_indices - snapshot_indices)],
        ),
        (
            "Table 2: Indices from snapshots, which don't have index in cluster",
            ("Index", "Snapshot"),
            sorted(missing_index_snapshots),
        ),
    )
    for title, headers, rows in tables:
        if not rows:
            rows = [("(none)",) + ("",) * (len(headers) - 1)]
        widths = [
            max(len(header), *(len(row[column]) for row in rows))
            for column, header in enumerate(headers)
        ]
        border = "+-" + "-+-".join("-" * width for width in widths) + "-+"
        print(title)
        print(border)
        print("| " + " | ".join(
            f"{header:<{width}}" for header, width in zip(headers, widths)
        ) + " |")
        print(border)
        for row in rows:
            print("| " + " | ".join(
                f"{value:<{width}}" for value, width in zip(row, widths)
            ) + " |")
        print(border)
        print()


def run_data_analytics(es, config) -> None:
    """Run only the analytics methods selected for this module."""
    LOGGER.debug("Running run_data_analytics")
    methods = get_module_methods(config, DATA_ANALYTICS_MODULE)
    if "ps" in methods:
        run_check_snapshots(es, config)

    unsupported_methods = sorted(set(methods).difference({"ps"}))
    for method_name in unsupported_methods:
        LOGGER.warning("Data analytics method %s is not implemented.", method_name)


def main():
    """Run the index statistics command-line program."""
    LOGGER.debug("Running main")
    config = ArgParser(ArgParser.INDICES_STATISTICS).get_config()
    run_statistics_script(
        run_data_analytics,
        config,
        record_run=True,
        run_upgrades=True,
        module_name=DATA_ANALYTICS_MODULE,
    )


if __name__ == '__main__':
    main()
