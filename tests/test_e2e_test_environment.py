"""Unit tests for end-to-end environment resource creation."""

import argparse
from unittest.mock import Mock, call

import pytest

import e2e_tests.e2e_test_environment as environment
from common import ConfigurationError


@pytest.mark.unit
def test_init_generates_certificates_before_compose_and_reuses_them(tmp_path, monkeypatch):
    """Only the first init needs to generate the four TLS files."""
    monkeypatch.setattr(environment, "E2E_TESTS_DIRECTORY", tmp_path)
    monkeypatch.setattr(environment, "parse_arguments", lambda: argparse.Namespace(command="init"))
    calls = Mock()

    def generate(output_dir):
        for path in environment.certs.FILES:
            target = output_dir / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.touch()

    calls.generate.side_effect = generate
    monkeypatch.setattr(environment.certs, "generate_certificates", calls.generate)
    monkeypatch.setattr(environment.subprocess, "run", calls.run)

    assert environment.main() == 0
    assert environment.main() == 0
    start = call.run(["docker", "compose", "up", "-d"], cwd=tmp_path, check=True)
    assert calls.mock_calls == [call.generate(tmp_path / "certs"), start, start]


@pytest.mark.unit
def test_init_preserves_incomplete_certificates_and_stops_before_compose(tmp_path, monkeypatch):
    """A missing file must not cause an existing private key to be replaced."""
    key = tmp_path / "certs/ca/ca.key"
    key.parent.mkdir(parents=True)
    key.write_bytes(b"existing")
    monkeypatch.setattr(environment, "E2E_TESTS_DIRECTORY", tmp_path)
    monkeypatch.setattr(environment, "parse_arguments", lambda: argparse.Namespace(command="init"))
    run = Mock()
    monkeypatch.setattr(environment.subprocess, "run", run)

    assert environment.main() == 1
    run.assert_not_called()
    assert key.read_bytes() == b"existing"


class ElasticsearchClientWithSnapshotApi:
    """Record snapshot repository creation requests."""

    def __init__(self):
        """Initialize the client with its snapshot API stub."""
        self.snapshot = self
        self.requests = []

    def create_repository(self, *, name: str, body: dict) -> None:
        """Record one snapshot repository creation request."""
        self.requests.append({"name": name, "body": body})


@pytest.mark.unit
def test_create_s3_repository_creates_every_configured_repository():
    """Verify e2e setup creates one Elasticsearch repository per configured name."""
    # setup (init)
    client = ElasticsearchClientWithSnapshotApi()
    config = {
        "s3_repository_name": ["data", "archive1", "archive2"],
        "s3_repository_endpoint": "http://minio:9000",
    }

    # run
    environment.create_s3_repository(client, config)

    # destroy
    assert client.requests == [
        {
            "name": "data",
            "body": {
                "type": "s3",
                "settings": {
                    "bucket": "data",
                    "endpoint": "http://minio:9000",
                    "path_style_access": "true",
                },
            },
        },
        {
            "name": "archive1",
            "body": {
                "type": "s3",
                "settings": {
                    "bucket": "archive1",
                    "endpoint": "http://minio:9000",
                    "path_style_access": "true",
                },
            },
        },
        {
            "name": "archive2",
            "body": {
                "type": "s3",
                "settings": {
                    "bucket": "archive2",
                    "endpoint": "http://minio:9000",
                    "path_style_access": "true",
                },
            },
        },
    ]


@pytest.mark.unit
def test_setup_validation_allows_https_hosts_without_a_ca_certificate():
    """Verify CA_CERTS is optional when the system trust store is sufficient."""
    # setup (init)
    config = {
        "ca_certs": (),
        "elastic_host": "https://elasticsearch.test",
        "indices_statistics_elastic_host": "https://statistics.test",
        "kibana_host": "https://kibana.test",
    }

    # run
    environment.validate_e2e_setup_configuration(config)

    # validation and destroy


@pytest.mark.unit
def test_setup_validation_surfaces_a_ca_certificate_loading_error(monkeypatch):
    """Verify setup propagates a failure while reading the local CA certificate."""
    # setup (init)
    config = {"ca_certs": ("/unreadable/ca.crt",)}

    def fail_to_load_ca(_ca_certs):
        raise ConfigurationError("CA_CERTS file is not a valid CA certificate.")

    monkeypatch.setattr(environment, "create_ssl_context", fail_to_load_ca)

    # run and validation
    with pytest.raises(ConfigurationError, match="not a valid CA certificate"):
        environment.validate_e2e_setup_configuration(config)

    # destroy


@pytest.mark.unit
def test_run_setup_script_uses_values_from_the_e2e_dotenv_file(monkeypatch):
    """Verify environment setup invokes the application setup script with e2e config."""
    # setup (init)
    recorded_calls = []
    monkeypatch.setattr(
        environment,
        "dotenv_values",
        lambda _: {
            "ELASTIC_HOST": "https://localhost",
            "ELASTIC_PASSWORD": "test-password",
            "CA_CERTS": "./certs/ca/ca.crt,/absolute/ca.crt",
            "EMPTY_VALUE": None,
        },
    )

    def record_subprocess(command, *, cwd, env, check):
        recorded_calls.append(
            {"command": command, "cwd": cwd, "env": env, "check": check}
        )

    monkeypatch.setattr(environment.subprocess, "run", record_subprocess)

    # run
    environment.run_setup_script()

    # validation
    assert recorded_calls == [
        {
            "command": [
                environment.sys.executable,
                str(environment.SETUP_SCRIPT_PATH),
            ],
            "cwd": environment.TESTS_DIRECTORY,
            "env": {
                **environment.os.environ,
                "PYTHON_DOTENV_DISABLED": "1",
                "ELASTIC_HOST": "https://localhost",
                "ELASTIC_PASSWORD": "test-password",
                "CA_CERTS": (
                    f"{(environment.E2E_DOTENV_PATH.parent / 'certs/ca/ca.crt').resolve()},"
                    "/absolute/ca.crt"
                ),
            },
            "check": True,
        }
    ]

    # destroy


@pytest.mark.unit
def test_setup_command_returns_an_error_status_when_resource_setup_fails(monkeypatch):
    """Verify a setup failure produces a non-zero process exit status."""
    # setup (init)
    monkeypatch.setattr(
        environment,
        "parse_arguments",
        lambda: argparse.Namespace(command="setup"),
    )

    def fail_setup():
        raise ConfigurationError("CA_CERTS file does not exist.")

    monkeypatch.setattr(environment, "setup_e2e_resources", fail_setup)

    # run
    result = environment.main()

    # validation and destroy
    assert result == 1
