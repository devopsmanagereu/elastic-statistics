"""Unit tests for shared configuration and runtime helpers."""

import logging
from datetime import UTC, datetime
from io import BytesIO
from unittest.mock import Mock, call
from urllib.error import HTTPError

import pytest

from bulk_test_support import BulkRecordingClient, decode_bulk, isolated_bulk_directory

import common
import upgrades
from common import ConfigurationError
from common import create_elasticsearch_client
from common import create_kibana_client
from common import create_ssl_context
from common import bulk_index_documents
from common import ensure_index_exists
from common import get_cluster_uuid
from common import get_elasticsearch_settings
from common import get_log_level
from common import get_last_successful_run_version
from common import get_statistics_elasticsearch_client
from common import get_statistics_elasticsearch_settings
from common import get_statistics_kibana_settings
from common import KibanaClient
from common import KibanaRequestError
from common import KibanaSettings
from common import run_statistics_script
from common import run_pending_upgrades
from common import STATISTICS_CLIENT_CONFIG_KEY
from common import update_last_seen_and_bulk_index
from BaseStatistics import format_datetime_as_utc
from IndexStatistics import IndexStatistics


def connection_config(**overrides):
    """Build a complete configuration map for a local Elasticsearch connection."""
    config = {
        "elastic_host": "https://localhost",
        "es_port": "9200",
        "elastic_username": "elastic",
        "elastic_password": "password",
        "log_level": "INFO",
    }
    config.update(overrides)
    return config


class ElasticsearchClientWithExistingIndex:
    """Minimal Elasticsearch client stub for index existence checks."""

    def __init__(self, index_exists: bool):
        """Initialize the stub with the existence state it should report."""
        self.index_exists = index_exists
        self.requested_index = None
        self.indices = self

    def exists(self, *, index: str) -> bool:
        """Record the requested index and return the configured existence state."""
        self.requested_index = index
        return self.index_exists

    def info(self) -> dict:
        """Return the cluster metadata used by the shared UUID helper."""
        return {"cluster_uuid": "cluster-uuid"}


@pytest.mark.unit
def test_get_elasticsearch_settings_uses_separate_username_and_password():
    """Verify that connection settings are built from separate credentials."""
    settings = get_elasticsearch_settings(
        connection_config(
            elastic_host="https://example.test",
            es_port="9243",
            elastic_username="user",
            elastic_password="secret",
        )
    )

    assert settings.url == "https://example.test:9243"
    assert settings.basic_auth == ("user", "secret")


@pytest.mark.unit
def test_get_elasticsearch_settings_requires_both_credentials():
    """Verify that a missing username or password is rejected."""
    with pytest.raises(ConfigurationError, match="ELASTIC_USERNAME"):
        get_elasticsearch_settings(connection_config(elastic_password=None))


@pytest.mark.unit
def test_get_statistics_elasticsearch_settings_uses_the_storage_connection():
    """Verify storage settings can differ from the cluster being collected."""
    settings = get_statistics_elasticsearch_settings(
        connection_config(
            indices_statistics_elastic_host="https://statistics.example.test",
            indices_statistics_es_port="9343",
            indices_statistics_elastic_username="statistics-user",
            indices_statistics_elastic_password="statistics-secret",
        )
    )

    assert settings.url == "https://statistics.example.test:9343"
    assert settings.basic_auth == ("statistics-user", "statistics-secret")


@pytest.mark.unit
def test_get_statistics_client_uses_storage_settings_without_runtime_injection(
    monkeypatch,
):
    """Verify direct runner calls still create the configured storage client."""
    source_client = object()
    statistics_client = object()
    created_settings = []
    config = connection_config(
        indices_statistics_elastic_host="https://statistics.example.test",
        indices_statistics_elastic_username="statistics-user",
        indices_statistics_elastic_password="statistics-secret",
    )
    monkeypatch.setattr(
        common,
        "create_elasticsearch_client",
        lambda settings: created_settings.append(settings) or statistics_client,
    )

    result = get_statistics_elasticsearch_client(source_client, config)

    assert result is statistics_client
    assert created_settings[0].url == "https://statistics.example.test:9200"


@pytest.mark.unit
def test_get_statistics_kibana_settings_uses_the_configured_endpoint():
    """Verify Kibana uses its own HTTP(S) host and port configuration."""
    settings = get_statistics_kibana_settings(
        connection_config(
            indices_statistics_kibana_host="https://kibana.example.test",
            indices_statistics_kibana_port="5601",
            ca_certs=("/certificates/first-ca.crt", "/certificates/second-ca.crt"),
        )
    )

    assert settings is not None
    assert settings.url == "https://kibana.example.test:5601"
    assert settings.ca_certs == (
        "/certificates/first-ca.crt",
        "/certificates/second-ca.crt",
    )


@pytest.mark.unit
def test_get_statistics_kibana_settings_requires_a_complete_endpoint():
    """Verify Kibana host and port must be supplied together."""
    with pytest.raises(ConfigurationError, match="KIBANA_PORT"):
        get_statistics_kibana_settings(
            connection_config(indices_statistics_kibana_host="https://kibana.example.test")
        )


@pytest.mark.unit
def test_create_kibana_client_uses_statistics_storage_credentials(monkeypatch):
    """Verify dashboard setup authenticates with the storage-cluster account."""
    calls = []
    config = connection_config(
        indices_statistics_elastic_host="https://statistics.example.test",
        indices_statistics_elastic_username="statistics-user",
        indices_statistics_elastic_password="statistics-secret",
        indices_statistics_kibana_host="https://kibana.example.test",
        indices_statistics_kibana_port="5601",
    )
    monkeypatch.setattr(
        common,
        "KibanaClient",
        lambda settings, credentials: calls.append((settings, credentials)) or object(),
    )

    create_kibana_client(config)

    assert calls[0][0].url == "https://kibana.example.test:5601"
    assert calls[0][1] == ("statistics-user", "statistics-secret")


@pytest.mark.unit
def test_kibana_saved_object_import_disables_overwriting(monkeypatch):
    """Verify dashboard imports cannot replace objects created outside this app."""
    client = KibanaClient(
        KibanaSettings(host="http://kibana.example.test", port="5601"),
        ("elastic", "password"),
    )
    calls = []

    def request(method, path, payload, content_type):
        """Capture the import endpoint and emulate Kibana's success response."""
        calls.append((method, path, payload, content_type))
        return b'{"success": true}'

    monkeypatch.setattr(client, "_request", request)

    client.import_saved_objects("dashboard.ndjson", b'{"type":"dashboard"}\n')

    assert calls[0][0:2] == (
        "POST",
        "/api/saved_objects/_import?overwrite=false",
    )


@pytest.mark.unit
def test_kibana_saved_object_import_enables_overwriting_when_requested(monkeypatch):
    """Verify an explicit setup option enables the Kibana overwrite API mode."""
    client = KibanaClient(
        KibanaSettings(host="http://kibana.example.test", port="5601"),
        ("elastic", "password"),
    )
    calls = []

    def request(method, path, payload, content_type):
        """Capture the import endpoint and emulate Kibana's success response."""
        calls.append((method, path, payload, content_type))
        return b'{"success": true}'

    monkeypatch.setattr(client, "_request", request)

    client.import_saved_objects(
        "dashboard.ndjson", b'{"type":"dashboard"}\n', overwrite=True
    )

    assert calls[0][0:2] == (
        "POST",
        "/api/saved_objects/_import?overwrite=true",
    )


@pytest.mark.unit
def test_kibana_client_sends_json_with_basic_authentication(monkeypatch):
    """Verify the Kibana client applies its required API request headers."""
    captured = {}

    class Response:
        """Return the configured JSON payload through the urlopen protocol."""

        def __enter__(self):
            """Return this response from the context manager."""
            return self

        def __exit__(self, *_):
            """Close the no-op test response."""
            return False

        def read(self):
            """Return a valid Kibana JSON response."""
            return b'{"created": true}'

    def fake_urlopen(request, *, context, timeout):
        """Record the HTTP request passed to urllib."""
        captured["request"] = request
        captured["context"] = context
        captured["timeout"] = timeout
        return Response()

    monkeypatch.setattr(common, "urlopen", fake_urlopen)
    client = KibanaClient(
        KibanaSettings(host="http://kibana.example.test", port="5601"),
        ("elastic", "secret"),
    )

    assert client.request_json("POST", "/api/example", {"enabled": True}) == {
        "created": True
    }
    headers = {name.lower(): value for name, value in captured["request"].header_items()}
    assert captured["request"].full_url == "http://kibana.example.test:5601/api/example"
    assert captured["request"].get_method() == "POST"
    assert captured["request"].data == b'{"enabled": true}'
    assert headers["authorization"] == "Basic ZWxhc3RpYzpzZWNyZXQ="
    assert headers["kbn-xsrf"] == "elastic-statistics"
    assert headers["content-type"] == "application/json"
    assert captured["context"] is None
    assert captured["timeout"] == 55


@pytest.mark.unit
@pytest.mark.parametrize(("host", "port", "expected_url"), (
    ("https://host.example.test/kibana/", "443",
     "https://host.example.test:443/kibana/api/status"),
    ("http://[::1]/tools/kibana", "5601",
     "http://[::1]:5601/tools/kibana/api/status"),
))
def test_kibana_status_request_uses_the_configured_base_path(
    monkeypatch, host, port, expected_url,
):
    """Use the configured proxy path and port in the actual HTTP request."""
    open_request = Mock(return_value=BytesIO(b'{"version":{"number":"9.5.0"}}'))
    monkeypatch.setattr(common, "urlopen", open_request)
    client = create_kibana_client(connection_config(
        indices_statistics_kibana_host=host,
        indices_statistics_kibana_port=port,
    ))

    client.request_json("GET", "/api/status")

    request = open_request.call_args.args[0]
    assert request.get_method() == "GET"
    assert request.full_url == expected_url


@pytest.mark.unit
def test_kibana_client_exposes_http_status_for_missing_resources(monkeypatch):
    """Verify setup can distinguish an absent Kibana object from other failures."""
    # setup (init)
    client = KibanaClient(
        KibanaSettings(host="http://kibana.example.test", port="5601"),
        ("elastic", "secret"),
    )

    def missing_resource(_request, *, context, timeout):
        assert context is None
        assert timeout == 55
        raise HTTPError(
            "http://kibana.example.test:5601/api/example",
            404,
            "Not Found",
            hdrs=None,
            fp=BytesIO(b'{"statusCode":404}'),
        )

    monkeypatch.setattr(common, "urlopen", missing_resource)

    # run and validation
    with pytest.raises(KibanaRequestError) as error:
        client.request_json("GET", "/api/example")

    # destroy
    assert error.value.status_code == 404


@pytest.mark.unit
def test_connection_settings_reject_hosts_without_an_http_scheme():
    """Verify direct callers receive the same HTTP(S) host validation."""
    with pytest.raises(ConfigurationError, match="http:// or https://"):
        get_elasticsearch_settings(connection_config(elastic_host="localhost"))


@pytest.mark.unit
def test_create_ssl_context_loads_each_configured_ca_file(monkeypatch, tmp_path):
    """Verify every CA_CERTS entry is loaded into one TLS trust context."""
    first_ca = tmp_path / "first-ca.crt"
    second_ca = tmp_path / "second-ca.crt"
    first_ca.touch()
    second_ca.touch()
    loaded_paths = []

    class RecordingContext:
        """Record CA files loaded into a generated TLS context."""

        def load_verify_locations(self, *, cafile: str) -> None:
            """Record one requested CA certificate file."""
            loaded_paths.append(cafile)

    context = RecordingContext()
    monkeypatch.setattr(common.ssl, "create_default_context", lambda: context)

    assert create_ssl_context((str(first_ca), str(second_ca))) is context
    assert loaded_paths == [str(first_ca), str(second_ca)]


@pytest.mark.unit
def test_create_elasticsearch_client_uses_the_configured_ca_context(monkeypatch):
    """Verify Elasticsearch TLS verification uses the combined CA trust context."""
    client_calls = []
    ssl_context = object()
    settings = get_elasticsearch_settings(
        connection_config(ca_certs=("/certificates/company-ca.crt",))
    )
    monkeypatch.setattr(common, "create_ssl_context", lambda _: ssl_context)
    monkeypatch.setattr(
        common.elasticsearch9,
        "Elasticsearch",
        lambda *args, **kwargs: client_calls.append((args, kwargs)) or object(),
    )

    create_elasticsearch_client(settings)

    assert client_calls == [
        (
            ("https://localhost:9200",),
            {
                "verify_certs": True,
                "basic_auth": ("elastic", "password"),
                "ssl_show_warn": False,
                "request_timeout": 55,
                "max_retries": 10,
                "retry_on_timeout": True,
                "retry_on_status": (502, 503, 504, 401, 403),
                "ssl_context": ssl_context,
            },
        )
    ]


@pytest.mark.unit
def test_get_log_level_reads_the_configuration_map():
    """Verify that configured logging-level names map to logging constants."""
    assert get_log_level(connection_config(log_level="debug")) == logging.DEBUG


@pytest.mark.unit
def test_get_cluster_uuid_reads_the_cluster_metadata():
    """Verify that the shared helper returns Elasticsearch's cluster UUID."""
    assert get_cluster_uuid(ElasticsearchClientWithExistingIndex(True)) == "cluster-uuid"


@pytest.mark.unit
@pytest.mark.parametrize("index_exists", [False, True])
def test_ensure_index_exists_checks_the_requested_index(caplog, index_exists):
    """Verify the index prerequisite helper returns its Elasticsearch result."""
    # setup (init)
    client = ElasticsearchClientWithExistingIndex(index_exists=index_exists)

    # run
    result = ensure_index_exists(client, "statistics-target")

    # destroy
    assert result is index_exists
    assert client.requested_index == "statistics-target"
    if not index_exists:
        assert "Run 'setup' first." in caplog.text


@pytest.mark.unit
def test_run_statistics_script_invokes_a_method_with_client_and_config(monkeypatch):
    """Verify the runner passes source and storage clients to the correct roles."""
    collection_client = object()
    statistics_client = object()
    clients = iter((collection_client, statistics_client))
    received = {}
    config = connection_config(
        log_level="WARNING",
        indices_statistics_elastic_host="https://statistics.example.test",
        indices_statistics_elastic_username="statistics-user",
        indices_statistics_elastic_password="statistics-secret",
    )
    monkeypatch.setattr(
        common,
        "create_elasticsearch_client",
        lambda _settings: next(clients),
    )

    def run_method(client, method_config):
        """Capture the arguments supplied by the shared runner."""
        received["client"] = client
        received["config"] = method_config

    run_statistics_script(run_method, config)

    assert received["client"] is collection_client
    assert received["config"] is not config
    assert received["config"][STATISTICS_CLIENT_CONFIG_KEY] is statistics_client
    assert {
        key: value
        for key, value in received["config"].items()
        if key != STATISTICS_CLIENT_CONFIG_KEY
    } == config


@pytest.mark.unit
def test_run_statistics_script_propagates_a_runtime_failure(monkeypatch):
    """Verify a failed action makes the calling command exit unsuccessfully."""
    # setup (init)
    clients = iter((object(), object()))
    config = connection_config(log_level="WARNING")
    monkeypatch.setattr(
        common,
        "create_elasticsearch_client",
        lambda _settings: next(clients),
    )

    def failing_method(_client, _config):
        """Raise the error that must propagate to the command-line process."""
        raise RuntimeError("Kibana is unavailable")

    # run and validation
    with pytest.raises(RuntimeError, match="Kibana is unavailable"):
        run_statistics_script(failing_method, config)

    # destroy


@pytest.mark.unit
def test_update_last_seen_and_bulk_index_uses_bulk_and_checks_each_item():
    """Verify observed statistics are timestamped and indexed in one bulk call."""
    class BulkClient:
        """Capture bulk operations and return successful item statuses."""

        def __init__(self):
            """Initialize an empty bulk-operation collection."""
            self.operations = []

        def bulk(self, *, operations):
            """Record bulk operations and report a successful result for each item."""
            operations = decode_bulk(operations)
            self.operations = operations
            return {
                "errors": False,
                "items": [
                    {"index": {"status": 201}}
                    for _ in operations[::2]
                ],
            }

    statistics = IndexStatistics(
        index="logs-000001",
        timestamp=datetime(2026, 1, 1, tzinfo=UTC),
        cluster_uuid="cluster-uuid",
    )
    client = BulkClient()

    update_last_seen_and_bulk_index(client, [("statistics", statistics)])

    assert statistics.last_seen is not None
    assert statistics.last_update == statistics.last_seen
    assert client.operations[0] == {
        "index": {"_index": "statistics", "_id": "cluster-uuid#logs-000001"}
    }
    assert client.operations[1]["last_seen"] == format_datetime_as_utc(
        statistics.last_seen
    )


@pytest.mark.unit
def test_bulk_index_documents_raises_when_elasticsearch_reports_an_item_error():
    """Verify bulk item failures cannot be silently treated as successful writes."""
    class FailingBulkClient:
        """Return a failed item in an otherwise valid bulk response."""

        def bulk(self, *, operations):
            """Return one failed index operation."""
            assert operations
            return {
                "errors": True,
                "items": [
                    {
                        "index": {
                            "status": 403,
                            "error": {"reason": "forbidden"},
                        }
                    }
                ],
            }

    statistics = IndexStatistics(
        index="logs-000001",
        timestamp=datetime(2026, 1, 1, tzinfo=UTC),
        cluster_uuid="cluster-uuid",
    )

    with pytest.raises(RuntimeError, match="forbidden"):
        bulk_index_documents(FailingBulkClient(), [("statistics", statistics)])


@pytest.mark.unit
@pytest.mark.parametrize("alias_exists", [False, True])
@pytest.mark.parametrize("ilm_policy", [None, {"policy": {"phases": {"hot": {"actions": {}}}}}])
def test_failed_setup_logs_only_to_an_initialized_alias(
    monkeypatch, caplog, alias_exists, ilm_policy,
):
    """Finalization cannot auto-create a plain log index after setup fails."""
    statistics_client = Mock()
    statistics_client.indices.exists_alias.return_value = alias_exists
    statistics_client.bulk.return_value = {
        "errors": False, "items": [{"index": {"status": 201}}],
    }
    clients = iter((object(), statistics_client))
    monkeypatch.setattr(common, "create_elasticsearch_client", lambda _: next(clients))
    setup_error = ConfigurationError("setup could not initialize storage")

    def failed_setup(_client, _config):
        raise setup_error

    with pytest.raises(ConfigurationError) as raised:
        run_statistics_script(
            failed_setup,
            connection_config(
                log_level="WARNING",
                indices_statistics_log="statistics-runs",
                elastic_statistics_log_ilm_policy=ilm_policy,
            ),
            record_run=True,
            module_name="setup",
        )

    assert raised.value is setup_error
    statistics_client.indices.exists_alias.assert_called_once_with(name="statistics-runs")
    if alias_exists:
        lines = decode_bulk(statistics_client.bulk.call_args.kwargs["operations"])
        assert lines[0] == {"index": {"_index": "statistics-runs", "require_alias": True}}
        assert lines[1]["result"] == "error"
        assert lines[1]["result_detail"] == str(setup_error)
    else:
        statistics_client.bulk.assert_not_called()
        assert "Skipping run log: write alias statistics-runs is not initialized" in caplog.text


@pytest.mark.unit
def test_run_statistics_script_records_warnings_in_the_optional_run_log(monkeypatch):
    """Verify a warning produces a warning run result with its message."""
    class StatisticsClient(BulkRecordingClient):
        """Capture run-log indexing requests."""

        def __init__(self):
            """Initialize without recorded requests."""
            self.requests = []
            self.indices = Mock()
            self.indices.exists_alias.return_value = True

        def index(self, **kwargs):
            """Record the optional run-log document."""
            self.requests.append(kwargs)

    statistics_client = StatisticsClient()
    clients = iter((object(), statistics_client))
    monkeypatch.setattr(
        common,
        "create_elasticsearch_client",
        lambda _settings: next(clients),
    )

    def run_method(_client, _config):
        """Emit a recoverable warning while collecting statistics."""
        logging.getLogger(__name__).warning("one index was unavailable")

    run_statistics_script(
        run_method,
        connection_config(
            log_level="WARNING",
            indices_statistics_log="statistics-runs",
        ),
        record_run=True,
    )

    assert statistics_client.requests[0]["index"] == "statistics-runs"
    document = statistics_client.requests[0]["document"]
    assert document["statistics_version"] == common.get_application_version()
    assert "version" not in document
    assert document["module"] == __name__
    assert document["@timestamp"] == document["started"]
    assert document["result"] == "warning"
    assert document["result_detail"] == "WARNING: one index was unavailable"
    assert document["started"] <= document["ended"]


@pytest.mark.unit
def test_run_statistics_script_records_each_warning_only_once(monkeypatch):
    """Verify duplicate warnings occur once in the persisted run detail."""
    class StatisticsClient(BulkRecordingClient):
        """Capture the run-log document created by the shared runner."""

        def __init__(self):
            """Initialize without recorded indexing requests."""
            self.requests = []
            self.indices = Mock()
            self.indices.exists_alias.return_value = True

        def index(self, **kwargs):
            """Record the run-log index request."""
            self.requests.append(kwargs)

    statistics_client = StatisticsClient()
    clients = iter((object(), statistics_client))
    monkeypatch.setattr(
        common,
        "create_elasticsearch_client",
        lambda _settings: next(clients),
    )

    def run_method(_client, _config):
        """Emit repeated and distinct warnings during one run."""
        logger = logging.getLogger(__name__)
        logger.warning("cannot parse index metadata")
        logger.warning("cannot parse index metadata")
        logger.warning("index access denied")
        logger.warning("cannot parse index metadata")

    run_statistics_script(
        run_method,
        connection_config(
            log_level="WARNING",
            indices_statistics_log="statistics-runs",
        ),
        record_run=True,
    )

    assert statistics_client.requests[0]["document"]["result_detail"] == (
        "WARNING: cannot parse index metadata\nWARNING: index access denied"
    )


@pytest.mark.unit
def test_run_statistics_script_records_an_error_before_reraising(monkeypatch):
    """Verify a failed command records an error result and still fails its caller."""
    class StatisticsClient(BulkRecordingClient):
        """Capture the log document written from the runner's finalization step."""

        def __init__(self):
            """Initialize without recorded indexing requests."""
            self.requests = []
            self.indices = Mock()
            self.indices.exists_alias.return_value = True

        def index(self, **kwargs):
            """Record one optional run-log indexing request."""
            self.requests.append(kwargs)

    statistics_client = StatisticsClient()
    clients = iter((object(), statistics_client))
    monkeypatch.setattr(
        common,
        "create_elasticsearch_client",
        lambda _settings: next(clients),
    )

    def run_method(_client, _config):
        """Raise the error that should be captured by the run log."""
        raise RuntimeError("statistics storage is unavailable")

    with pytest.raises(RuntimeError, match="statistics storage is unavailable"):
        run_statistics_script(
            run_method,
            connection_config(
                log_level="WARNING",
                indices_statistics_log="statistics-runs",
            ),
            record_run=True,
        )

    document = statistics_client.requests[0]["document"]
    assert document["result"] == "error"
    assert document["result_detail"] == "statistics storage is unavailable"


@pytest.mark.unit
def test_run_pending_upgrades_executes_each_missing_version_in_order(monkeypatch):
    """Verify upgrades between the last and current versions run sequentially."""
    class StatisticsClient(BulkRecordingClient):
        """Return a completed run from version 0.5.0."""

        def __init__(self):
            """Expose the index namespace expected by the upgrade lookup."""
            self.indices = self
            self.search_request = None

        def exists(self, *, index):
            """Report that the optional run-log index exists."""
            assert index == "statistics-runs"
            return True

        def search(self, **kwargs):
            """Return the latest successful run document."""
            self.search_request = kwargs
            return {"hits": {"hits": [{"_source": {"statistics_version": "0.5.0"}}]}}

    executed_versions = []

    def upgrade_0_6_0(_client, _config):
        """Record the first required upgrade."""
        executed_versions.append("0.6.0")

    def upgrade_0_6_1(_client, _config):
        """Record the second required upgrade."""
        executed_versions.append("0.6.1")

    monkeypatch.setattr(common, "get_application_version", lambda: "0.6.1")
    monkeypatch.setattr(
        common,
        "get_upgrade_scripts",
        lambda: (
            ("0.6.1", upgrade_0_6_1),
            ("0.6.0", upgrade_0_6_0),
        ),
    )
    client = StatisticsClient()

    run_pending_upgrades(client, {"indices_statistics_log": "statistics-runs"})

    assert executed_versions == ["0.6.0", "0.6.1"]
    assert client.search_request["sort"] == [{"ended": {"order": "desc"}}]


@pytest.mark.unit
def test_get_last_successful_run_version_uses_a_legacy_baseline_without_version():
    """Verify pre-versioned run logs trigger all registered future upgrades."""
    class StatisticsClient(BulkRecordingClient):
        """Return a successful legacy run-log document without a version field."""

        def __init__(self):
            """Expose the index API used before searching the log index."""
            self.indices = self

        def exists(self, *, index):
            """Report the requested log index as present."""
            return index == "statistics-runs"

        def search(self, **_kwargs):
            """Return one legacy log document."""
            return {"hits": {"hits": [{"_source": {"result": "ok"}}]}}

    assert (
        get_last_successful_run_version(StatisticsClient(), "statistics-runs")
        == "0.0.0"
    )


@pytest.mark.unit
@pytest.mark.parametrize("log_index", ["statistics-runs", None])
def test_upgrade_0_17_0_migrates_existing_indices_before_version_lookup(monkeypatch, log_index):
    """Update aliases and plain indices even without a configured run log."""
    monkeypatch.setattr(common, "get_application_version", lambda: "0.17.0")
    client = Mock()
    version_mapping = {"type": "keyword"}
    mappings = {
        "statistics": {"dynamic": "strict", "properties": {}},
        "hourly-000001": {"dynamic": "strict", "properties": {"version": version_mapping}},
        "snapshots": {"dynamic": "strict", "properties": {"statistics_version": version_mapping}},
    }
    if log_index:
        mappings["statistics-runs-000002"] = {
            "dynamic": "strict", "properties": {"version": version_mapping},
            "_meta": {"owner": "elastic-statistics"},
        }
    client.indices.get_mapping.return_value = {
        index: {"mappings": mapping} for index, mapping in mappings.items()
    }
    client.indices.exists.return_value = True
    client.search.return_value = {"hits": {"hits": [{"_source": {"statistics_version": "0.16.0"}}]}}
    template = {
        "index_patterns": ["hourly-*"],
        "version": 7,
        "_meta": {"created_date": "user-defined"},
        "created_date": "2024-01-01T00:00:00.000Z",
        "created_date_millis": 1704067200000,
        "modified_date": "2025-01-01T00:00:00.000Z",
        "modified_date_millis": 1735689600000,
        "template": {
            "settings": {"index.lifecycle.rollover_alias": "hourly"},
            "mappings": {"dynamic": "strict", "properties": {"version": version_mapping}},
        },
    }

    def get_template(*, name):
        """Only the hourly destination has a rollover template in this fixture."""
        definitions = [{"name": name, "index_template": template}] if name == "hourly-template" else []
        return {"index_templates": definitions}

    def put_mapping(*, index, properties=None, meta=None):
        """Apply mapping changes for the next migration pass."""
        if properties:
            mappings[index]["properties"].update(properties)
        if meta:
            mappings[index]["_meta"] = meta

    client.indices.get_index_template.side_effect = get_template
    client.indices.put_mapping.side_effect = put_mapping
    client.options.return_value = client
    client.update_by_query.return_value = {
        "timed_out": False, "failures": [], "version_conflicts": 0, "updated": 1,
    }
    config = {
        "indices_statistics_index_name": "statistics",
        "indices_statistics_hourly_index_name": "hourly",
        "snapshot_statistics_index_name": "snapshots",
        "indices_statistics_log": log_index,
        "log_hourly": False,
    }

    run_pending_upgrades(client, config)
    run_pending_upgrades(client, config)

    expected_names = ("statistics", "hourly", "snapshots") + ((log_index,) if log_index else ())
    assert client.indices.get_mapping.call_args.kwargs["index"] == expected_names
    assert client.indices.put_mapping.call_args_list[0] == call(
        index="statistics", properties={"statistics_version": version_mapping}
    )
    expected_rewrites = ["hourly-000001"]
    if log_index:
        expected_rewrites.append("statistics-runs-000002")
        assert mappings["statistics-runs-000002"]["_meta"]["owner"] == "elastic-statistics"
        method_names = [name for name, _, _ in client.mock_calls]
        assert method_names.index("update_by_query") < method_names.index("search")
    else:
        client.search.assert_not_called()
    assert [request.kwargs["index"] for request in client.update_by_query.call_args_list] == expected_rewrites
    for request in client.update_by_query.call_args_list:
        assert request.kwargs["conflicts"] == "abort"
        assert request.kwargs["refresh"] is True
        script = request.kwargs["script"]["source"]
        assert "ctx._source.remove('version')" in script
        assert "ctx._source.statistics_version = previousVersion" in script
    client.indices.put_index_template.assert_called_once_with(
        name="hourly-template",
        body={
            "index_patterns": ["hourly-*"],
            "version": 7,
            "_meta": {"created_date": "user-defined"},
            "template": {
                "settings": {"index.lifecycle.rollover_alias": "hourly"},
                "mappings": {
                    "dynamic": "strict",
                    "properties": {"statistics_version": version_mapping},
                },
            },
        },
    )


@pytest.mark.unit
def test_upgrade_0_17_0_keeps_a_failed_rename_pending(monkeypatch):
    """A partial update must fail the upgrade so the next run can retry it."""
    monkeypatch.setattr(common, "get_application_version", lambda: "0.17.0")
    client = Mock()
    client.indices.get_mapping.return_value = {
        "statistics-runs-000001": {"mappings": {
            "dynamic": "strict",
            "properties": {"version": {"type": "keyword"}, "statistics_version": {"type": "keyword"}},
        }},
    }
    client.indices.get_index_template.return_value = {"index_templates": []}
    client.options.return_value = client
    client.update_by_query.side_effect = [
        {"timed_out": False, "failures": [{"cause": "failure"}], "version_conflicts": 0},
        {"timed_out": False, "failures": [], "version_conflicts": 0, "updated": 1},
    ]
    config = {"indices_statistics_log": "statistics-runs"}
    client.indices.exists.return_value = False

    with pytest.raises(RuntimeError, match="did not complete for statistics-runs-000001"):
        run_pending_upgrades(client, config)
    client.indices.put_mapping.assert_not_called()
    client.search.assert_not_called()

    run_pending_upgrades(client, config)

    assert client.update_by_query.call_count == 2
    client.indices.put_mapping.assert_called_once_with(
        index="statistics-runs-000001", meta={upgrades.STATISTICS_VERSION_MIGRATION: True}
    )


@pytest.mark.unit
def test_upgrade_0_18_0_retries_incomplete_generations_and_migrates_disabled_hourly(monkeypatch):
    """Update templates and both aliases without depending on a run log."""
    monkeypatch.setattr(common, "get_application_version", lambda: "0.18.0")
    client = Mock()
    client.options.return_value = client
    config = {
        "indices_statistics_index_name": "primary",
        "indices_statistics_hourly_index_name": "hourly",
        "log_hourly": False,
    }
    mappings = {}
    templates = {}
    for alias, field in (("primary", "mb_per_hour"), ("hourly", "avg_log_size_in_mb")):
        properties = {"statistics_version": {"type": "keyword"}, field: {"type": "double"}}
        if alias == "primary":
            properties["timestamp_min"] = {"type": "date"}
        templates[alias + "-template"] = {
            "created_date_millis": 123,
            "template": {"mappings": {"properties": properties.copy()}},
        }
        for suffix in ("000001", "000002"):
            mappings[f"{alias}-{suffix}"] = {
                "dynamic": "strict", "properties": properties.copy(), "_meta": {"owner": "keep"},
            }

    def get_mapping(*, index, **kwargs):
        return {
            name: {"mappings": mapping} for name, mapping in mappings.items()
            if isinstance(index, tuple) or name.startswith(index + "-")
        }

    def put_mapping(*, index, properties=None, meta=None):
        mappings[index]["properties"].update(properties or {})
        if meta:
            mappings[index]["_meta"] = meta

    client.indices.get_mapping.side_effect = get_mapping
    client.indices.put_mapping.side_effect = put_mapping
    client.indices.get_index_template.side_effect = lambda name: {
        "index_templates": [{"name": name, "index_template": templates[name]}]
    }
    success = {"timed_out": False, "failures": [], "version_conflicts": 0, "updated": 2}
    client.update_by_query.side_effect = [success, {**success, "timed_out": True}, success, success, success]
    with pytest.raises(RuntimeError, match="0.18.0 did not complete for primary-000002"):
        run_pending_upgrades(client, config)
    assert mappings["primary-000002"]["_meta"] == {"owner": "keep"}
    run_pending_upgrades(client, config)
    run_pending_upgrades(client, config)
    assert [c.kwargs["index"] for c in client.update_by_query.call_args_list] == [
        "primary-000001", "primary-000002", "primary-000002", "hourly-000001", "hourly-000002",
    ]
    assert client.indices.put_index_template.call_count == 2
    for template in templates.values():
        assert "created_date_millis" not in template
        properties = template["template"]["mappings"]["properties"]
        assert not {"timestamp_min", "mb_per_hour", "avg_log_size_in_mb"}.intersection(properties)
    for name, mapping in mappings.items():
        assert mapping["_meta"] == {"owner": "keep", upgrades.BYTE_SIZE_MIGRATION: True}
        field = "avg_log_size_in_bytes" if name.startswith("hourly") else "bytes_per_hour"
        assert mapping["properties"][field] == {"type": "double"}
    client.search.assert_not_called()
