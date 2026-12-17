# Test setup

The test suite uses `pytest` and is split into two independent groups:

- `test_indices_statistics.py` contains isolated unit tests. It never connects to Elasticsearch.
- `e2e_tests/` contains one independently executable file per e2e scenario. Created
  resources are registered by their originating test and persisted so dependent scenarios
  can verify both their origin and their existence before running.

The resources are intentionally retained between dependent scenarios. The shared
`clean_up(es_client)` helper in `test_setup.py` removes all resources listed in the
catalogue after the scenario chain is complete.

Run the unit tests:

```bash
uv run --group test pytest -m unit
```

Run the complete suite and write a versioned report to `test_report/`:

```bash
uv run run_all_tests.py
```

Start the local Elasticsearch and MinIO environment before running e2e tests:

```bash
cd tests
uv run e2e_tests/e2e_test_environment.py init
uv run e2e_tests/run_all_e2e_tests.py
```

The e2e tests load Elasticsearch connection details from `.env` using `ELASTIC_HOST`,
`ES_PORT`, `ELASTIC_USERNAME`, and `ELASTIC_PASSWORD`. `ELASTIC_HOST` must include
`http://` or `https://`; for a private TLS CA, set `CA_CERTS` to one or more
comma-separated PEM paths.

Before starting Compose, `init` uses OpenSSL 3 or later to generate the CA and
node certificates in `tests/e2e_tests/certs/` on the first run. Git ignores
this directory. Later runs reuse the complete set. If only some files exist,
`init` stops before starting Compose to avoid overwriting existing keys.
To generate certificates manually from the repository root, run

```bash
python3 tests/e2e_tests/certs.py
```

The script creates `ca/ca.crt`, `ca/ca.key`, `es01/es01.crt` and `es01/es01.key`.
The node certificate covers `es01`, `localhost` and `127.0.0.1` for 1,095 days.
Use `--output-dir PATH` for a separate set. To replace both existing key pairs,
stop the stack, run the script with `--force`, then restart the stack so all
services load the new CA. Use these keys only for local E2E tests.

To configure the Elasticsearch keystore, run

```bash
docker exec -ti tests-es01-1 bash
bin/elasticsearch-keystore add s3.client.default.access_key -> .env -> S3_REPOSITORY_USERNAME
bin/elasticsearch-keystore add s3.client.default.secret_key -> .env -> S3_REPOSITORY_PASSWORD
docker cp tests-es01-1:/usr/share/elasticsearch/config/elasticsearch.keystore .

```
