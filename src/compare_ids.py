"""Find repeated Elasticsearch document IDs across indices and aliases."""

from contextlib import closing
from itertools import batched
import json
import sqlite3

from elasticsearch9.helpers import scan

from action_registry import COMPARE_IDS_MODULE
from arg_parser import ArgParser
from common import ConfigurationError, print_table, run_statistics_script


def display(value: str) -> str:
    """Keep control characters in arbitrary document IDs off the terminal."""
    return json.dumps(value, ensure_ascii=False)[1:-1]


def print_duplicate_ids(hits) -> None:
    """Group IDs on disk and keep only a page of report rows in memory."""
    # An empty SQLite filename creates a private temporary database removed on close.
    with closing(sqlite3.connect("")) as db:
        db.execute("""
            CREATE TABLE documents (
                id TEXT, name TEXT, routing TEXT,
                PRIMARY KEY (id, name, routing)
            ) WITHOUT ROWID
        """)
        db.executemany(
            "INSERT INTO documents VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
            ((hit["_id"], hit["_index"], hit.get("_routing", "")) for hit in hits),
        )
        total = db.total_changes
        duplicates = db.execute("""
            SELECT id, COUNT(*), GROUP_CONCAT(location, ', ')
            FROM (
                SELECT id, CASE WHEN routing = '' THEN name
                           ELSE name || ' (routing=' || routing || ')' END AS location
                FROM documents ORDER BY id, name, routing
            )
            GROUP BY id HAVING COUNT(*) > 1 ORDER BY id
        """)
        headers = ("_id", "Occurrences", "Indices")
        repeated = extra = 0
        for batch in batched(duplicates, 1000):
            rows = []
            for document_id, count, locations in batch:
                rows.append((display(document_id), str(count), display(locations)))
                repeated += 1
                extra += count - 1
            print_table(headers, rows)
        if not repeated:
            print_table(headers, [])

    print(f"Total documents: {total}")
    print(f"Distinct IDs: {total - extra}")
    print(f"Duplicate IDs: {repeated}")
    print(f"Extra occurrences: {extra}")


def run_compare_ids(es_client, config) -> None:
    """Scan all targets together so Elasticsearch applies alias filters and routing."""
    names = config["modules"].get(COMPARE_IDS_MODULE)
    if not names:
        raise ConfigurationError("Specify compare_ids[index_or_alias,...].")
    hits = scan(
        es_client, index=names, source=False, stored_fields=["_routing"],
        allow_partial_search_results=False, allow_no_indices=False, ignore_unavailable=False,
    )
    print_duplicate_ids(hits)


def main() -> None:
    """Compare stored IDs on the monitored cluster without running upgrades."""
    config = ArgParser(ArgParser.INDICES_STATISTICS).get_config()
    run_statistics_script(run_compare_ids, config, module_name=COMPARE_IDS_MODULE)


if __name__ == "__main__":
    main()
