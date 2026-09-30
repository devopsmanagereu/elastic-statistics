# elastic statistics

## Running on localhost
```bash
uv run python indices_statistics.py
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
```

`setup_elasticsearch` does not create S3 snapshot repositories; those are
managed by the Elasticsearch administrator. The full setup and
`setup_kibana` require `INDICES_STATISTICS_KIBANA_HOST` and
`INDICES_STATISTICS_KIBANA_PORT`.

Kibana setup creates a data view for `INDICES_STATISTICS_INDEX_NAME` and
imports the Top 10 aliases dashboard from
[`assets/top_aliases_dashboard.ndjson`](assets/top_aliases_dashboard.ndjson).
When `LOG_HOURLY=true`, it also creates the hourly data view and imports
[`assets/hourly_index_documents_dashboard.ndjson`](assets/hourly_index_documents_dashboard.ndjson).
The hourly dashboard displays both hourly document volume and
`avg_log_size_in_mb`: the primary index size divided by the index timestamp
range in hours.

Settings can be supplied in a `.env` file or on the command line; command-line
options take precedence. `INDEX` defaults to `*` and `ACTIONS` defaults to `is`.
Elasticsearch credentials are always required. `S3_REPOSITORY_NAME` is required
only for snapshot actions (`ss`, `ps`, or `rsid`); an `is`-only run does not need
S3 settings. Specify multiple repositories as a comma-separated list.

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
INDEX=logs-*
ACTIONS=is,rsid
S3_REPOSITORY_NAME=data,archive1,archive2,archive3
S3_REPOSITORY_USERNAME=minio-access-key
S3_REPOSITORY_PASSWORD=minio-secret-key
S3_REPOSITORY_ENDPOINT=http://minio:9000

# Command-line overrides
uv run python indices_statistics.py --host https://localhost --port 9200 \
  --username username --password password --log-level INFO \
  --statistics-host https://statistics.example.internal \
  --statistics-port 9243 \
  --statistics-username statistics-writer \
  --statistics-password statistics-writer-password \
  --index 'logs-*' --actions is,rsid \
  --s3-repository-name repository-name
```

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
