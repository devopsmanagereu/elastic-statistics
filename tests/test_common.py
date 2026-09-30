"""Unit tests for shared configuration and runtime helpers."""

import logging
from io import BytesIO
from urllib.error import HTTPError

import pytest

import common
from common import ConfigurationError
from common import create_elasticsearch_client
from common import create_kibana_client
from common import create_ssl_context
from common import ensure_index_exists
from common import get_cluster_uuid
from common import get_elasticsearch_settings
from common import get_log_level
from common import get_statistics_elasticsearch_client
from common import get_statistics_elasticsearch_settings
from common import get_statistics_kibana_settings
from common import KibanaClient
from common import KibanaRequestError
from common import KibanaSettings
from common import run_statistics_script
from common import STATISTICS_CLIENT_CONFIG_KEY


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
