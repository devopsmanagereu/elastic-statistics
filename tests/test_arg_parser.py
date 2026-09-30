"""Unit tests for application configuration parsing and validation."""

import pytest

from arg_parser import ArgParser
from common import ConfigurationError


APPLICATION_ENVIRONMENT_VARIABLES = (
    "ELASTIC_HOST",
    "ES_PORT",
    "ELASTIC_USERNAME",
    "ELASTIC_PASSWORD",
    "CA_CERTS",
    "INDICES_STATISTICS_ELASTIC_HOST",
    "INDICES_STATISTICS_ES_PORT",
    "INDICES_STATISTICS_ELASTIC_USERNAME",
    "INDICES_STATISTICS_ELASTIC_PASSWORD",
    "INDICES_STATISTICS_KIBANA_HOST",
    "INDICES_STATISTICS_KIBANA_PORT",
    "LOG_LEVEL",
    "INDEX",
    "ACTIONS",
    "S3_REPOSITORY_NAME",
    "S3_REPOSITORY_ENDPOINT",
    "INDICES_STATISTICS_INDEX_NAME",
    "INDICES_STATISTICS_HOURLY_INDEX_NAME",
    "INDICES_STATISTICS_BACKUP_INDEX_NAME",
    "SNAPSHOT_STATISTICS_INDEX_NAME",
    "LOG_HOURLY",
)


@pytest.fixture
def dotenv_file(tmp_path, monkeypatch):
    """Provide an isolated ``.env`` file without inherited application settings."""
    for variable_name in APPLICATION_ENVIRONMENT_VARIABLES:
        monkeypatch.delenv(variable_name, raising=False)

    path = tmp_path / ".env"
    path.write_text(
        "\n".join(
            (
                "ELASTIC_HOST=https://dotenv-host",
                "ES_PORT=9243",
                "ELASTIC_USERNAME=dotenv-user",
                "ELASTIC_PASSWORD=dotenv-password",
                "LOG_LEVEL=DEBUG",
                "INDEX=dotenv-*",
                "ACTIONS=is",
            )
        )
        + "\n"
    )
    return path


@pytest.mark.unit
def test_get_config_uses_dotenv_values_and_command_line_overrides(dotenv_file):
    """Verify that explicit command-line values take precedence over ``.env``."""
    config = ArgParser(
        ArgParser.INDICES_STATISTICS,
        argv=["--host", "https://cli-host", "--actions", "zero", "--log-level", "warning"],
        dotenv_path=dotenv_file,
    ).get_config()

    assert config["elastic_host"] == "https://cli-host"
    assert config["es_port"] == "9243"
    assert config["elastic_username"] == "dotenv-user"
    assert config["indices_statistics_elastic_host"] == "https://cli-host"
    assert config["indices_statistics_es_port"] == "9243"
    assert config["indices_statistics_elastic_username"] == "dotenv-user"
    assert config["indices_statistics_elastic_password"] == "dotenv-password"
    assert config["index"] == "dotenv-*"
    assert config["actions"] == ["zero"]
    assert config["log_level"] == "WARNING"


@pytest.mark.unit
def test_setup_config_reads_a_distinct_statistics_storage_connection(dotenv_file):
    """Verify Kibana setup may use its own statistics storage connection."""
    dotenv_file.write_text(
        dotenv_file.read_text()
        + "\n".join(
            (
                "INDICES_STATISTICS_ELASTIC_HOST=https://statistics-dotenv-host",
                "INDICES_STATISTICS_ES_PORT=9343",
                "INDICES_STATISTICS_ELASTIC_USERNAME=statistics-dotenv-user",
                "INDICES_STATISTICS_ELASTIC_PASSWORD=statistics-dotenv-password",
                "INDICES_STATISTICS_KIBANA_HOST=https://kibana-dotenv-host",
                "INDICES_STATISTICS_KIBANA_PORT=5601",
                "",
            )
        )
    )

    config = ArgParser(
        ArgParser.SETUP,
        argv=["--statistics-host", "https://statistics-cli-host"],
        dotenv_path=dotenv_file,
    ).get_config()

    assert config["elastic_host"] == "https://dotenv-host"
    assert config["indices_statistics_elastic_host"] == "https://statistics-cli-host"
    assert config["indices_statistics_es_port"] == "9343"
    assert config["indices_statistics_elastic_username"] == "statistics-dotenv-user"
    assert config["indices_statistics_elastic_password"] == "statistics-dotenv-password"
    assert config["indices_statistics_kibana_host"] == "https://kibana-dotenv-host"
    assert config["indices_statistics_kibana_port"] == "5601"


@pytest.mark.unit
def test_get_config_requires_http_or_https_for_host_values(dotenv_file):
    """Verify endpoint hosts cannot omit their HTTP(S) scheme."""
    with pytest.raises(SystemExit):
        ArgParser(
            ArgParser.INDICES_STATISTICS,
            argv=["--host", "dotenv-host"],
            dotenv_path=dotenv_file,
        ).get_config()


@pytest.mark.unit
def test_get_config_resolves_all_ca_certificates_from_the_dotenv_directory(
    dotenv_file,
):
    """Verify a comma-separated CA_CERTS value becomes absolute certificate paths."""
    first_ca = dotenv_file.parent / "first-ca.crt"
    second_ca = dotenv_file.parent / "second-ca.crt"
    first_ca.touch()
    second_ca.touch()
    dotenv_file.write_text(
        dotenv_file.read_text() + "CA_CERTS=first-ca.crt, second-ca.crt\n"
    )

    config = ArgParser(
        ArgParser.INDICES_STATISTICS,
        argv=[],
        dotenv_path=dotenv_file,
    ).get_config()

    assert config["ca_certs"] == (str(first_ca), str(second_ca))


@pytest.mark.unit
def test_get_config_does_not_require_s3_for_non_snapshot_actions(dotenv_file):
    """Verify that the ``is`` action does not require a snapshot repository."""
    config = ArgParser(
        ArgParser.INDICES_STATISTICS,
        argv=["--actions", "is"],
        dotenv_path=dotenv_file,
    ).get_config()

    assert config["s3_repository_name"] is None


@pytest.mark.unit
def test_get_config_requires_s3_for_snapshot_actions(dotenv_file):
    """Verify that snapshot actions require the repository name."""
    with pytest.raises(ConfigurationError, match="S3_REPOSITORY_NAME"):
        ArgParser(
            ArgParser.INDICES_STATISTICS,
            argv=["--actions", "is,ps"],
            dotenv_path=dotenv_file,
        ).get_config()


@pytest.mark.unit
def test_get_config_does_not_require_s3_for_elasticsearch_setup(dotenv_file):
    """Verify Elasticsearch setup does not create snapshot repositories."""
    config = ArgParser(
        ArgParser.SETUP_ELASTICSEARCH,
        argv=[],
        dotenv_path=dotenv_file,
    ).get_config()

    assert "s3_repository_name" not in config


@pytest.mark.unit
def test_get_config_requires_kibana_for_the_full_setup_endpoint(dotenv_file):
    """Verify full setup requires the Kibana endpoint it is going to configure."""
    with pytest.raises(ConfigurationError, match="INDICES_STATISTICS_KIBANA_HOST"):
        ArgParser(ArgParser.SETUP, argv=[], dotenv_path=dotenv_file).get_config()


@pytest.mark.unit
def test_get_config_requires_kibana_for_the_kibana_setup_endpoint(dotenv_file):
    """Verify the standalone Kibana setup validates its connection settings."""
    with pytest.raises(ConfigurationError, match="INDICES_STATISTICS_KIBANA_HOST"):
        ArgParser(ArgParser.SETUP_KIBANA, argv=[], dotenv_path=dotenv_file).get_config()


@pytest.mark.unit
def test_get_config_accepts_s3_for_snapshot_actions(dotenv_file):
    """Verify that a repository name satisfies the snapshot-action requirement."""
    config = ArgParser(
        ArgParser.INDICES_STATISTICS,
        argv=[
            "--actions",
            "rsid,ps",
            "--s3-repository-name",
            "data, archive1,archive2",
        ],
        dotenv_path=dotenv_file,
    ).get_config()

    assert config["actions"] == ["rsid", "ps"]
    assert config["s3_repository_name"] == ["data", "archive1", "archive2"]
