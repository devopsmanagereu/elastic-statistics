# elastic statistics
Tool for gathering information and statistics about elasticsearch indices and snapshots

Statistics, hourly documents, and run logs are written through Elasticsearch's
[Bulk API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-bulk).
Each collection run first prepares `bulk/bulk-YYYYMMDDHHMMSS-xyz/bulk-001.ndjson`,
`bulk-002.ndjson`, etc. relative to the working directory, with at most 1000
operations per file (an action line and a payload line count as one operation).
Only after all records have been processed are the files submitted in order.
New statistics use `index`; existing statistics use `update` against their
original physical index, including after rollover. These updates replace the
complete source with a script so obsolete fields are removed as before. Hourly
documents use `index` with stable IDs. The final run log uses a separate batch.

Every response is saved as `bulk-001-result.json`, etc. and checked for request
and individual operation errors. Failed batches are logged and retained; other
batches are still submitted, and the command then reports failure. `LOG_LEVEL=DEBUG`
keeps all request and result files. `INFO` and higher levels delete only
successful request/result pairs. Collection failures preserve prepared files
without submitting them. Each run gets its own directory so retained files are
never overwritten or automatically resubmitted.

The local e2e environment uses MinIO AIStor. Place a valid license in
`tests/e2e_tests/minio.license` before running
`uv run python tests/run_all_tests.py`. The license is mounted read-only and
ignored by Git. The AIStor image also supplies `mc` for bucket initialization.
The e2e `.env` enables ILM for the primary, hourly, snapshot, and run-log
destinations. The single-node test cluster uses zero replicas. The e2e suite
checks the replica count on both initial and rolled-over indices.
Each executed E2E test writes its own document to `ELASTIC_STATISTICS_LOG`,
including when run individually. The `module` is `e2e:<pytest-node-id>`, including
parameter values. Documents contain `started`, `ended`, `version`, and `result`:
`ok` for a passed test, `error` for a setup, assertion, or teardown failure, and
`warning` for a skipped or xfail/xpass test. `result_detail` contains the failure
or skip reason. Filter the log by `module: e2e*` to inspect test executions;
the existing `setup` record remains separate.
The local `.created_resources.json` registry records the Elasticsearch cluster
UUID. A new cluster invalidates old prerequisite references automatically;
standalone scenarios keep sharing the registry within the same cluster.

## Running on localhost

The project supports Python 3.12 and later. By default, uv reads `.python-version`

```bash
uv run python src/indices_statistics.py
```

### Optional installation with pip

The default workflow uses uv. On a server with Python 3.12 or later and pip, run
these commands from the repository root to install the runtime dependencies
in a separate virtual environment and check the CLI.

```bash
python3.12 -m venv .venv-pip
.venv-pip/bin/python -m pip install -r requirements.txt
.venv-pip/bin/python src/entrypoint.py --help
```

Use `.venv-pip/bin/python` in place of `uv run python` in the examples below.
The file excludes the test group. After updating runtime dependencies in
`uv.lock`, regenerate it with

```bash
uv export --locked --no-default-groups --no-emit-project --output-file requirements.txt
```

## Build
```bash
uv run build_src/build_helper.py build
uv run build_src/build_helper.py push
```

The `build` command creates `devopsmanagereu/elastic-statistics:<project.version>`
and its `latest` tag. It refuses to overwrite an existing version; increase
`project.version` in `pyproject.toml` before rebuilding. The `push` command
publishes both locally created tags.

Create the statistics indices, data views, and dashboards first:

```bash
uv run python src/setup.py
```

`setup` first runs `setup_elasticsearch` and then `setup_kibana`. The individual
endpoints can also be run independently:

```bash
uv run python src/setup.py setup_elasticsearch
uv run python src/setup.py setup_kibana
uv run python src/setup.py delete_all_assets
```

To remove the application's assets through the entrypoint, set `MODULES` to
`delete_all_assets` on its own:

```bash
MODULES=delete_all_assets uv run python src/entrypoint.py
```

`setup_elasticsearch` does not create S3 snapshot repositories; those are
managed by the Elasticsearch administrator. The full setup and
`setup_kibana` require `INDICES_STATISTICS_KIBANA_HOST` and
`INDICES_STATISTICS_KIBANA_PORT`. For Kibana served at
`https://kibana.example.com/kibana`, set
`INDICES_STATISTICS_KIBANA_HOST=https://kibana.example.com/kibana` and
`INDICES_STATISTICS_KIBANA_PORT=443`.

Kibana setup creates a data view for `INDICES_STATISTICS_INDEX_NAME` and
imports the Top 10 aliases dashboard from
[`assets/dashboard/top_aliases_dashboard.ndjson`](assets/dashboard/top_aliases_dashboard.ndjson).
When `LOG_HOURLY=true`, it also creates the hourly data view and imports
[`assets/dashboard/hourly_index_documents_dashboard.ndjson`](assets/dashboard/hourly_index_documents_dashboard.ndjson).
The hourly dashboard displays both hourly document volume and
`avg_log_size_in_bytes`: the primary index size divided by the index timestamp
range in hours.
Setup also installs the [Reindex statistics dashboard](assets/dashboard/reindex_statistics.ndjson)
and a data view for `REINDEX_STATISTICS_INDEX_NAME`. The dashboard shows attempt
states, document counts, progress, throughput, duration, storage savings and errors.

If the managed data view ID is absent, setup can reuse an existing view with
the exact configured index pattern and `@timestamp` as its time field. It
uses the view's actual ID in imported references and leaves the view unchanged.
If conflicting views prevent a unique match, setup logs their IDs, skips the
dependent assets and continues with independent dashboards.

Kibana setup preserves an existing, different saved object by default. Set
`OVERWRITE_ASSETS=true` to replace the bundled saved objects. Set
`BACKUP_ASSETS` to an existing directory to export managed saved objects and
data-view definitions before setup; the export is written to
`YYYYMMDDHHMMSS_backup_before_version_<application-version>`. Run
`delete_all_assets` to remove all application-managed Kibana saved objects, data
views, and Elasticsearch statistics indices (including `ELASTIC_STATISTICS_LOG`
and reindex task history). Finish or cancel active reindex tasks first.
This destructive endpoint never writes a final run-log document, and, when
configured, backs up Kibana assets before removal.
Additional NDJSON archives added to `assets/search` and `assets/visualization`
are installed before dashboards and participate in the same overwrite, backup,
and deletion rules.

Elasticsearch mappings are versioned JSON assets in `assets/index`. Setup reads
these assets when creating or validating the primary, hourly, snapshot, reindex and
optional run-log indices.

Each time `setup` or `setup_elasticsearch` runs, it reads `number_of_nodes`
from the statistics storage cluster's health API. It sets `number_of_replicas`
to `0` for one node and `1` for two or more nodes. This applies to new and
existing managed indices, including all generations of configured rollover
aliases and their index templates. Run setup again after a topology change.

To enable ILM rollover, configure any of these variables with a JSON request body
containing `policy.phases`:

- `INDICES_STATISTICS_ILM_POLICY`
- `SNAPSHOT_STATISTICS_ILM_POLICY`
- `INDICES_STATISTICS_HOURLY_ILM_POLICY`
- `ELASTIC_STATISTICS_LOG_ILM_POLICY`

For example:

```dotenv
INDICES_STATISTICS_ILM_POLICY={"policy":{"phases":{"hot":{"min_age":"0ms","actions":{"rollover":{"max_age":"3m","max_primary_shard_size":"1mb"}}},"delete":{"min_age":"10m","actions":{"delete":{"delete_searchable_snapshot":true}}}}}}
```

With a policy configured, the corresponding index name becomes the write alias.
For example, `INDICES_STATISTICS_INDEX_NAME=indices_statistics` creates
`indices_statistics-000001` with alias `indices_statistics` and
`is_write_index=true`. Setup creates or updates `indices_statistics-policy` and
`indices_statistics-template`; the template carries the mappings and lifecycle
settings to subsequent rollover indices. Collection and Kibana keep using the
configured alias. Re-running setup preserves the current write index after
rollover. Hourly storage still requires `LOG_HOURLY=true`, and run-log storage
requires `ELASTIC_STATISTICS_LOG`.

An unset or empty policy retains the plain-index setup for statistics indices.
Run-log storage requires `ELASTIC_STATISTICS_LOG_ILM_POLICY` when
`ELASTIC_STATISTICS_LOG` is set. Setup creates the policy from that JSON body and
assigns it to `<ELASTIC_STATISTICS_LOG>-000001`, with the alias
`<ELASTIC_STATISTICS_LOG>` and `is_write_index=true`.
With `ELASTIC_STATISTICS_LOG=elastic_statistics_log`, the first index is
`elastic_statistics_log-000001` and the write alias is `elastic_statistics_log`.
If a plain index already
occupies the requested alias name, setup reports a conflict; migrate that index
or choose a new name before enabling ILM.
Setup initializes run-log storage before other statistics indices.
Finalization skips logging until the alias exists and submits each log
write with `require_alias=true`, so a failed setup cannot auto-create a plain log
index that would block the next setup.
The delete phase's `10m` is measured
from rollover, and ILM runs asynchronously, so these thresholds are not exact
execution times.

For a data-stream backing index, both the primary and hourly statistics
documents include the ECS `data_stream` object with `type`, `dataset`, and
`namespace` fields.

When a collection run finds an index or snapshot in the source cluster, it
refreshes both `last_seen` and `last_update` on the primary document. If the
object disappears, `last_update` records when the collector marks it as
`deleted`. `last_seen` retains the last observation time. Subsequent runs
leave both timestamps unchanged while the object remains absent.

Every document written to the primary, hourly, snapshot, and run-log indices
stores the application release from `pyproject.toml` in `statistics_version`.
When moving from `0.16.0` to `0.17.0`, stop the `0.16.0` writers and run
`uv run python src/entrypoint.py upgrades` with the destination cluster settings.
The upgrade updates rollover templates and moves `version` to `statistics_version`
in existing documents across the configured statistics indices, including old
rollover generations. It preserves any `statistics_version` already present.
Setup and collection also check for this migration before writing documents.

After the schema upgrade, the application uses `statistics_version` from the last
successful run to select later versioned upgrades when `ELASTIC_STATISTICS_LOG`
is configured. A failed run is not used as an upgrade baseline.

### Upgrade to 0.18.0

Stop older writers and run `uv run python src/entrypoint.py upgrades` with the
destination settings. Set `INDICES_STATISTICS_KIBANA_HOST` and
`INDICES_STATISTICS_KIBANA_PORT` to update existing data views and the hourly
dashboard in the same run. Without those settings the command upgrades only
Elasticsearch. You can run it again with Kibana configured. Use `setup_kibana`
to install missing views and dashboards.

The migration updates both rollover templates and rewrites documents across
all generations of the configured primary and hourly aliases, even with
`LOG_HOURLY=false` or no run log. It preserves existing byte values and
skips completed generations on retries.

| Old field | New field | Historical conversion |
| --- | --- | --- |
| `pri_store_size_in_mb` | `pri_store_size_in_bytes` | × 1,048,576 |
| `store_size_in_mb` | `store_size_in_bytes` | × 1,048,576 |
| `log_size_avg_in_kb` | `log_size_avg_in_bytes` | × 1,024 |
| `mb_per_hour` | `bytes_per_hour` | × 1,048,576 |
| `avg_log_size_in_mb` (hourly) | `avg_log_size_in_bytes` | × 1,048,576 |

New measurements use exact byte counts from Elasticsearch. Historical values
retain their original precision. Kibana formats all five fields as bytes.
`docs_per_hour` is rounded to one decimal place. The primary view displays
`time_range` in approximate human-readable units with seconds as input.

The collector keeps `timestamp_min_as_string` and `timestamp_max_as_string`.
It uses the numeric bounds only to compute `time_range`. The migration removes
`timestamp_min`, `timestamp_max`, `timestamp_range_days` and
`timestamp_range_hours` from document sources. Existing concrete indices retain
their old field definitions until they are retired or reindexed.

### Migrate legacy index states in place

Run each migration separately against `INDICES_STATISTICS_INDEX_NAME`. Both
commands update the original documents across all rollover generations and
preserve their IDs, timestamps and measured statistics.

```bash
uv run python src/entrypoint.py 'migrate[deleted]'
uv run python src/entrypoint.py 'migrate[docs_count_zero]'
```

`migrate[deleted]` changes only `state` from `deleted_from_cluster` to
`deleted` for every cluster in the statistics index.

`migrate[docs_count_zero]` checks records with state `docs_count_zero` against
the monitored cluster (`ELASTIC_HOST`). It skips records with a different
`cluster_uuid` and treats missing or blank UUIDs as local. When multiple
clusters share storage, run this command once per monitored cluster. Start
with the cluster that produced any legacy records without a UUID.

| Monitored index | New state | `is_write_index` |
| --- | --- | --- |
| Write index for an alias or data stream | `is_write_index` | `true` |
| Other existing index | `indexing_complete` | `false` |
| Missing index | `deleted` | `false` |

Use credentials that can read the monitored indices' metadata. Collection
filters do not limit these migrations. Both commands use conditional bulk
updates so concurrent changes cause a version conflict. Repeating a command
processes only records that still have the legacy state.

### Migrate primary index statistics to a new index

Use `migrate[indices;<old_indices_statistics_index>;<new_indices_statistics_index>,<mode>]`
to migrate documents visible through a source index or alias on the statistics
storage cluster. Pause writers to both indices first. Run the module on its own
and quote the selector so the shell passes the semicolons through.

```bash
uv run python src/entrypoint.py 'migrate[indices;indices_statistics_old;indices_statistics_new,overwrite_older]'
```

The same selector works with `--modules` or the `MODULES` environment variable.

```dotenv
MODULES=migrate[indices;indices_statistics_old;indices_statistics_new,overwrite_older]
```

The mode after the comma controls collisions on the recalculated document ID.
Omitting the comma and mode preserves the default `stop` behavior.

| Mode | Duplicate ID in the source | ID already in the destination |
| --- | --- | --- |
| `stop` | Abort before writing | Abort before writing |
| `overwrite_older` | Keep the newest source document | Replace only if the source is strictly newer |
| `overwrite_always` | Keep the last document read | Replace regardless of age |

`overwrite_older` compares `last_update` in UTC, falling back to `@timestamp`
for each document. Equal source times favor the higher rollover generation,
then the first document read. A tie with the destination preserves its document.
If a matching destination document lacks both dates, the migration stops before
writing. Elasticsearch scan order can vary between runs, so
`overwrite_always` can select different source duplicates on repeated runs.

The source includes all clusters and rollover generations, regardless of
collection filters. The module uses the current `IndexStatistics` model,
recomputes each ID as `cluster_uuid#index`, and converts historical sizes to
bytes. It preserves the original `statistics_version`, falling back to the old
`version` field when present. Migration skips the legacy `hourly_logs` field.
Hourly statistics, snapshots and run logs are outside this command's scope.

For missing, null or blank `cluster_uuid` values, migration reads `GET /` once
from the monitored cluster (`ELASTIC_HOST`) and uses its UUID for both the
document and its ID. Existing UUIDs are preserved. If statistics storage is
separate, point `ELASTIC_HOST` at the cluster that produced the legacy records.

A missing destination is created with the current mapping and metadata settings.
With `INDICES_STATISTICS_ILM_POLICY` set, it is created as a rollover alias.
For an existing destination, the command checks all generations for ID conflicts
and adds missing fields to affected indices. Use the same metadata field names
as the source. Missing index names, unmapped data and
overlapping source and destination indices stop the migration before bulk writes.

New IDs use `create`. Replacements use conditional `index` operations in each
matching physical index so concurrent changes cause a version conflict.
The final count must increase only by the number of new unique IDs.
A bulk failure can leave a partial copy.
Check the retained files in `bulk/` before retrying with a fresh destination.
The source stays intact. After verification, set `INDICES_STATISTICS_INDEX_NAME`
to the new name before resuming collection.

### Index metadata

Both the primary and hourly statistics documents contain index metadata. For a
regular index, the first segment is the prefix, the last is the ILM sequence
number, and everything between them is the application. For example,
`logs-checkout-production-000001` becomes `prefix=logs`,
`application=checkout-production`, and `ilm_seq_num=000001`. For a data stream,
the ECS data-stream name supplies `type`, `dataset`, and `namespace`. Its backing
index additionally supplies `ilm_seq_date` and `ilm_seq_num`; for example,
`.ds-metrics-system.uptime-default-2026.09.18-000002` stores
`ilm_seq_date=2026.09.18` and `ilm_seq_num=000002`.
Both mappings also expose a `keyword` runtime field `application`: it uses a
nonempty stored `application` (or the configured application metadata field),
then falls back to `data_stream.dataset` and finally the stored `dataset`.
If neither application nor dataset is nonempty, it returns `undefined`.
Collection also stores `undefined` and logs a warning naming the affected index
when neither value can be derived from its metadata.
The value is computed when querying and does not modify `_source`. Running
setup adds or updates this runtime field in existing statistics indices without
reindexing.

Settings can be supplied in a `.env` file or on the command line; command-line
options take precedence. `INDICES` and `SNAPSHOTS` default to `*`; the optional
`IGNORED_INDICES` and `IGNORED_SNAPSHOTS` default to empty and accept
comma-separated wildcard patterns to exclude. `MODULES` defaults to
`indices_statistics`. A module without brackets runs its default method. A
module with brackets runs only the listed methods, for example
`data_analytics[ps]`. Elasticsearch credentials are always required.
`snapshot_statistics` and `data_analytics[ps]` take their repositories from
`S3_REPOSITORY_NAME`. Specify multiple repositories as a comma-separated list.
`compare_s3` and `verify_snapshots` take repository names directly from their selectors.

```bash
# Equivalent .env settings
ELASTIC_HOST=https://localhost
ES_PORT=9200
ELASTIC_USERNAME=username
ELASTIC_PASSWORD=password
# Optional destination cluster for the statistics indices. If omitted, the
# source Elasticsearch connection above is also used for storage.
INDICES_STATISTICS_ELASTIC_HOST=https://statistics.example.internal
INDICES_STATISTICS_ES_PORT=9243
INDICES_STATISTICS_ELASTIC_USERNAME=statistics-writer
INDICES_STATISTICS_ELASTIC_PASSWORD=statistics-writer-password
INDICES_STATISTICS_KIBANA_HOST=https://kibana.statistics.example.internal
INDICES_STATISTICS_KIBANA_PORT=5601
# Comma-separated PEM files. Relative paths are resolved from the .env file.
CA_CERTS=certificates/cluster-ca.pem,certificates/kibana-ca.pem
LOG_LEVEL=INFO
# Optional index for one result document per indices, snapshots, or analytics run.
ELASTIC_STATISTICS_LOG=elastic_statistics_log
ELASTIC_STATISTICS_LOG_ILM_POLICY={"policy":{"phases":{"hot":{"min_age":"0ms","actions":{"rollover":{"max_age":"3m","max_primary_shard_size":"1mb"}}},"delete":{"min_age":"10m","actions":{"delete":{"delete_searchable_snapshot":true}}}}}}
LOG_HOURLY=true
INDEX_METADATA_SEPARATOR=-
INDEX_METADATA_NAME_PREFIX=prefix
INDEX_METADATA_NAME_APPLICATION=application
INDEX_METADATA_NAME_ILMSEQNUM=ilm_seq_num
INDEX_METADATA_NAME_ILMSEQDATE=ilm_seq_date
INDICES=logs-*
IGNORED_INDICES=logs-debug-*
SNAPSHOTS=production-*
IGNORED_SNAPSHOTS=production-test-*
MODULES=indices_statistics,data_analytics[ps]
S3_REPOSITORY_NAME=data,archive1,archive2,archive3
S3_REPOSITORY_USERNAME=minio-access-key
S3_REPOSITORY_PASSWORD=minio-secret-key
S3_REPOSITORY_ENDPOINT=http://minio:9000

# Command-line overrides
uv run python src/indices_statistics.py --host https://localhost --port 9200 \
  --username username --password password --log-level INFO \
  --statistics-host https://statistics.example.internal \
  --statistics-port 9243 \
  --statistics-username statistics-writer \
  --statistics-password statistics-writer-password \
  --indices 'logs-*' --modules 'indices_statistics,data_analytics[ps]' \
  --s3-repository-name repository-name
```

## Reindex existing indices

Use one `reindex[...]` action per invocation. Both ordinary indices and indices
already restored from snapshots are eligible. The module copies each source
to a new index on the same Elasticsearch cluster. It never restores snapshots
or deletes source or destination indices.

Set `INDICES` explicitly to concrete names or scoped patterns. Separate patterns
with commas. `IGNORED_INDICES` takes precedence. An unrestricted `*` or `_all`
is rejected. Preview a batch and review the destination names before copying.

```bash
export INDICES='logs-2025-*,archive-000001_restored'
export IGNORED_INDICES='logs-2025-debug-*'
uv run python src/entrypoint.py 'reindex[plan]'
uv run python src/entrypoint.py 'reindex[run]'
MODULES='reindex[status]' uv run python src/entrypoint.py
```

The same selection works with `--indices` and `--ignored-indices`. The default
destination of `logs-2025-01` is `logs-2025-01_reindex`. Keep the same suffix
and selection when resuming. Use a single scheduler per batch.

| Action | Behavior |
| --- | --- |
| `plan` | Read-only preview with document counts, primary bytes, shard counts and skip reasons. |
| `run` | Submit or resume tasks, wait for completion, verify and finalize each successful copy. |
| `start` | Submit asynchronous tasks. Wait for free slots while the queue has more work, then return after the last submission. |
| `status` | Refresh progress from Elasticsearch and list the latest attempt for each selected source. |
| `verify` | Refresh both indices, check UUIDs, counts, task results and source sequence numbers, then report size changes. |
| `finalize` | Verify again, restore the source refresh interval, set the requested replicas and check primary shard health. |
| `cancel` | Cancel pending jobs and request cancellation of tracked running tasks. Check the result with `status`. |
| `retry` | After a copy or verification failure or cancellation, use fresh destinations such as `logs-2025-01_retry_<id>_reindex`. Retry failed finalization in place. |
| `aliases` | With `REINDEX_COPY_ALIASES=true`, recheck completed copies and move aliases atomically per index, preserving filters and routing. |

After `start`, use `run` to finish the batch or use `status`, `verify` and
`finalize` separately. Until finalization, the target has zero replicas and
uses the temporary refresh interval. Only `aliases` switches aliases.

The plan excludes managed statistics index names and names ending in the target
suffix. It skips existing destinations, write indices by default, disabled
`_source`, and templates that would apply aliases, ILM or an ingest pipeline.
Free space on the selected tier is an estimate based on source primary bytes
and desired replicas. Allow extra room for merges and allocation watermarks.
Keep sources stable while copying and switching aliases. Verification checks
counts and source changes without comparing every document's contents.

The module stores one record per attempt on the statistics cluster in
`REINDEX_STATISTICS_INDEX_NAME` (default `reindex_statistics`). It creates the
history index when needed. The cluster UUID, source name and suffix identify
the latest attempt. Resumed jobs use their saved options. Interrupted or
ambiguous submissions are never automatically resubmitted. Inspect the
Elasticsearch reindex tasks and destination before choosing a new suffix.

| Variable | Default | Purpose |
| --- | --- | --- |
| `REINDEX_SUFFIX` | `_reindex` | Destination suffix |
| `REINDEX_NUMBER_OF_SHARDS` | `1` | Destination primary shards |
| `REINDEX_NUMBER_OF_REPLICAS` | `0` | Replicas after finalization |
| `REINDEX_SLICES` | `auto` | Slices per task |
| `REINDEX_SOURCE_SIZE` | `5000` | Documents per source batch |
| `REINDEX_REQUESTS_PER_SECOND` | `-1` | Per-task rate limit, unlimited by default |
| `REINDEX_MAX_CONCURRENT` | `2` | Concurrent tasks per scheduler |
| `REINDEX_TIER_PREFERENCE` | `data_hot` | Destination tier |
| `REINDEX_REFRESH_INTERVAL` | `-1` | Refresh interval during copying |
| `REINDEX_TOTAL_FIELDS_LIMIT` | `10000` | Mapping field limit |
| `REINDEX_DYNAMIC` | `false` | Root mapping dynamic mode |
| `REINDEX_COPY_ALIASES` | `false` | Permit the separate alias switch |
| `REINDEX_COPY_LIFECYCLE` | `false` | Restore the source ILM policy during finalization |
| `REINDEX_ALLOW_WRITE_INDEX` | `false` | Permit copying a write index |
| `REINDEX_POLL_INTERVAL` | `10` | Seconds between task polls |
| `REINDEX_STOP_ON_ERROR` | `true` | Stop submitting new tasks after a failure |

Each option in the table has a CLI equivalent such as `--reindex-slices 32`.

## Find duplicate document IDs

Use `compare_ids` with a single alias or a comma-separated list of index names
and aliases on the monitored Elasticsearch cluster (`ELASTIC_HOST`).

```dotenv
MODULES=compare_ids[indices_statistics]
```

```bash
uv run python src/entrypoint.py 'compare_ids[indices_statistics-000001,indices_statistics-000002]'
```

The report compares the exact stored `_id` values across all selected documents.
It honors alias filters and counts a document reached through multiple names
only once. The scan reads metadata without fetching `_source`. It uses a
temporary SQLite database that closes and disappears after the comparison.
The module makes no changes to Elasticsearch.

Each repeated ID appears with its occurrence count, concrete indices and any
custom routing values. The summary counts all documents, distinct IDs, IDs
appearing more than once, and extra occurrences beyond the first. For example,
one ID in three indices contributes one duplicate ID and two extra occurrences.
Finding duplicates is a successful report. An unavailable index or incomplete
scan fails the command.

## Compare snapshot sizes

Choose one to three reports in the first parameter. Each repository is read
once and tables are printed in the requested order, sorted by snapshot name.

| Report | Snapshots | Values |
|---|---|---|
| `left` | Names found only in the first repository | Name and size in bytes |
| `inner` | Names found in both repositories | Name, both sizes and the signed difference in bytes |
| `right` | Names found only in the second repository | Name and size in bytes |

Include a percentage as the fourth parameter whenever you select `inner`.
It is optional for `left`, `right` and `left,right`.

```bash
uv run python src/entrypoint.py 'compare_s3[left,inner,right;primary;archive;0,1]'
uv run python src/entrypoint.py 'compare_s3[left,right;primary;archive]'
uv run python src/entrypoint.py 'compare_s3[inner;primary;archive;0,1]'
```

To collect snapshot statistics first, set these values in `.env` and run
`uv run python src/entrypoint.py`. The comparison starts after the collection
process exits successfully.

```dotenv
S3_REPOSITORY_NAME=primary,archive
MODULES=snapshot_statistics,compare_s3[left,inner,right;primary;archive;0,1]
```

All names count when checking whether a snapshot is unique, including snapshots
still in progress. Reports show only complete, successful snapshots with no
failed or missing shards. For `inner`, both snapshots must qualify. Each size
comes from `index_details[<snapshot name>].size_in_bytes`. A missing or invalid
size produces a warning and the row is skipped.

Each table shows the total number of snapshots displayed. The `inner` summary
also shows how many pairs fall within and outside the tolerance. Each pair
counts once. Empty tables report zero.

The percentage accepts a decimal comma or point. The `inner` difference is the
first size minus the second in bytes. A check mark means the absolute difference
is at most the specified percentage of the first size. If the first size is zero,
only a second size of zero passes.

| Snapshot | primary.size_in_bytes | archive.size_in_bytes | difference [0,1 %] |
|---|---:|---:|---:|
| logs-000001 | 1000 | 1001 | -1 ✓ |
| logs-000002 | 1000 | 998 | 2 ✗ |

## Verify index backups

Choose one to three reports, one or more S3 snapshot repositories registered
on the source Elasticsearch cluster and a percentage tolerance.

| Report | Rows | Presence check |
|---|---|---|
| `left` | All selected indices | Does a snapshot with this name exist? |
| `inner` | Snapshots with a matching selected index | Both names exist |
| `right` | All snapshots in the repository | Does an index with this name exist in the cluster? |

```bash
uv run python src/entrypoint.py 'verify_snapshots[left,inner,right;repo1,repo2,repoX;0,1]'
uv run python src/entrypoint.py 'verify_snapshots[inner;repo1;0,1]'
```

The same selector works in `.env`.

```dotenv
MODULES=verify_snapshots[left,right;repo1,repo2,repoX;0,1]
```

The command reads `pri.store.size` in bytes from `_cat/indices` once and fetches
each repository once. For each repository it prints the selected tables in
the requested order, with rows sorted by name. The original selector
`verify_snapshots[repo1,repo2;0,1]` keeps the compact four-column `left` report.

`left` and `inner` respect `INDICES` and `IGNORED_INDICES`. The `right` report
checks all indices visible to the Elasticsearch account, including those
excluded by these filters. The presence column uses the name alone. A failed
snapshot therefore shows `yes` under `Snapshot exists` and `FAILED ✗` in the
result. Size comparisons require a successful snapshot with a value for
`index_details[<index name>].size_in_bytes`.

The difference is the primary store size minus the snapshot index size.
For `0,1` or `0.1`, a difference of up to 0.1% of the primary size passes.
When the primary size is zero, only zero bytes pass.

| Index | Snapshot exists | pri.store.size (bytes) | snapshot.size_in_bytes | difference [0,1 %] |
|---|---|---:|---:|---:|
| logs-000001 | yes | 1000 | 999 | 1 ✓ |
| logs-000002 | yes | 1000 | 1002 | -2 ✗ |
| logs-000003 | no | 1000 | - | MISSING ✗ |

Per-repository and overall totals count each measured index and repository
pair once across all selected tables. Missing snapshots, missing indices
(for `right`), unsuccessful snapshots and unavailable sizes
have separate counts. The **Snapshots in multiple repositories** table appears
when a successful snapshot name occurs in at least two repositories, including
names with no current index. This report checks names, status and size only.
It does not perform a restore test.

## Shared runtime

[`arg_parser.py`](src/arg_parser.py) owns the application configuration schema,
loads `.env`, applies command-line overrides, and validates conditional required
values. Additional entry points can reuse it with:

```python
from arg_parser import ArgParser
from common import run_statistics_script


def main():
    config = ArgParser(ArgParser.INDICES_STATISTICS).get_config()
    run_statistics_script(run_snapshot_statistics, config)
```
