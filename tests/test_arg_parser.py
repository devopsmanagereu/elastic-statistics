"""Unit tests for application configuration parsing and validation."""

import pytest
import json
from unittest.mock import Mock

from arg_parser import ArgParser
from common import ConfigurationError
from indices_statistics import parse_regular_index_metadata
from setup import create_indices_statistics_log_index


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
    "INDICES",
    "IGNORED_INDICES",
    "SNAPSHOTS",
    "IGNORED_SNAPSHOTS",
    "MODULES",
    "S3_REPOSITORY_NAME",
    "S3_REPOSITORY_ENDPOINT",
    "INDICES_STATISTICS_INDEX_NAME",
    "INDICES_STATISTICS_HOURLY_INDEX_NAME",
    "INDICES_STATISTICS_BACKUP_INDEX_NAME",
    "ELASTIC_STATISTICS_LOG",
    "INDICES_STATISTICS_ILM_POLICY",
    "SNAPSHOT_STATISTICS_ILM_POLICY",
    "INDICES_STATISTICS_HOURLY_ILM_POLICY",
    "ELASTIC_STATISTICS_LOG_ILM_POLICY",
    "SNAPSHOT_STATISTICS_INDEX_NAME",
    "LOG_HOURLY",
    "INDEX_METADATA_SEPARATOR",
    "INDEX_METADATA_NAME_PREFIX",
    "INDEX_METADATA_NAME_APPLICATION",
    "INDEX_METADATA_NAME_ILMSEQNUM",
    "INDEX_METADATA_NAME_ILMSEQDATE",
    "OVERWRITE_ASSETS",
    "BACKUP_ASSETS",
)


@pytest.mark.unit
@pytest.mark.parametrize("variable_name", (
    "INDICES_STATISTICS_ILM_POLICY",
    "SNAPSHOT_STATISTICS_ILM_POLICY",
    "INDICES_STATISTICS_HOURLY_ILM_POLICY",
    "ELASTIC_STATISTICS_LOG_ILM_POLICY",
))
def test_ilm_policy_is_parsed_from_environment(dotenv_file, monkeypatch, variable_name):
    """Load the full JSON request body without changing any lifecycle actions."""
    policy = {"policy": {"phases": {
        "hot": {"min_age": "0ms", "actions": {"rollover": {
            "max_age": "3m", "max_primary_shard_size": "1mb",
        }}},
        "delete": {"min_age": "10m", "actions": {"delete": {
            "delete_searchable_snapshot": True,
        }}},
    }}}
    monkeypatch.setenv(variable_name, json.dumps(policy))

    config = ArgParser(
        ArgParser.SETUP_ELASTICSEARCH, argv=[], dotenv_path=dotenv_file,
    ).get_config()

    assert config[variable_name.lower()] == policy


@pytest.mark.unit
def test_log_setup_applies_the_policy_from_dotenv(dotenv_file):
    """The configured JSON controls both the initial log index and rollover template."""
    policy_json = (
        '{"policy":{"phases":{"hot":{"min_age":"0ms","actions":{"rollover":'
        '{"max_age":"3m","max_primary_shard_size":"1mb"}}},"delete":'
        '{"min_age":"10m","actions":{"delete":{"delete_searchable_snapshot":true}}}}}}'
    )
    dotenv_file.write_text(dotenv_file.read_text() + (
        "ELASTIC_STATISTICS_LOG=elastic_statistics_log\n"
        f"ELASTIC_STATISTICS_LOG_ILM_POLICY={policy_json}\n"
    ))
    config = ArgParser(
        ArgParser.SETUP_ELASTICSEARCH, argv=[], dotenv_path=dotenv_file,
    ).get_config()
    client = Mock()
    client.cluster.health.return_value = {"number_of_nodes": 1}
    client.indices.exists_alias.return_value = False
    client.indices.exists.return_value = False

    create_indices_statistics_log_index(client, config)

    client.ilm.put_lifecycle.assert_called_once_with(
        name="elastic_statistics_log-policy", body=json.loads(policy_json),
    )
    settings = {
        "number_of_replicas": 0,
        "index.lifecycle.name": "elastic_statistics_log-policy",
        "index.lifecycle.rollover_alias": "elastic_statistics_log",
    }
    created = client.indices.create.call_args.kwargs
    assert created["index"] == "elastic_statistics_log-000001"
    assert created["aliases"] == {"elastic_statistics_log": {"is_write_index": True}}
    assert created["settings"] == settings
    template = client.indices.put_index_template.call_args.kwargs
    assert template["index_patterns"] == ["elastic_statistics_log-*"]
    assert template["template"]["settings"] == settings


@pytest.mark.unit
@pytest.mark.parametrize("value", ["invalid-json", "[]", "null", "{}",
                                      '{"policy":{"phases":[]}}'])
def test_ilm_policy_rejects_invalid_configuration(dotenv_file, monkeypatch, value):
    """Fail locally before attempting to create resources from invalid JSON."""
    monkeypatch.setenv("INDICES_STATISTICS_ILM_POLICY", value)
    with pytest.raises(ConfigurationError, match="ILM policy"):
        ArgParser(
            ArgParser.SETUP_ELASTICSEARCH, argv=[], dotenv_path=dotenv_file,
        ).get_config()


@pytest.mark.unit
def test_unset_or_empty_ilm_policy_disables_rollover(dotenv_file, monkeypatch):
    """Keep plain indices available when no lifecycle policy is configured."""
    monkeypatch.setenv("INDICES_STATISTICS_ILM_POLICY", "")
    config = ArgParser(
        ArgParser.SETUP_ELASTICSEARCH, argv=[], dotenv_path=dotenv_file,
    ).get_config()
    assert config["indices_statistics_ilm_policy"] is None
    assert config["snapshot_statistics_ilm_policy"] is None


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
                "INDICES=dotenv-*",
                "IGNORED_INDICES=ignored-*",
                "SNAPSHOTS=snapshot-*",
                "IGNORED_SNAPSHOTS=ignored-snapshot-*",
                "MODULES=indices_statistics",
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
        argv=[
            "--host",
            "https://cli-host",
            "--modules",
            "data_analytics[zero]",
            "--log-level",
            "warning",
        ],
        dotenv_path=dotenv_file,
    ).get_config()

    assert config["elastic_host"] == "https://cli-host"
    assert config["es_port"] == "9243"
    assert config["elastic_username"] == "dotenv-user"
    assert config["indices_statistics_elastic_host"] == "https://cli-host"
    assert config["indices_statistics_es_port"] == "9243"
    assert config["indices_statistics_elastic_username"] == "dotenv-user"
    assert config["indices_statistics_elastic_password"] == "dotenv-password"
    assert config["indices"] == ("dotenv-*",)
    assert config["ignored_indices"] == ("ignored-*",)
    assert config["snapshots"] == ("snapshot-*",)
    assert config["ignored_snapshots"] == ("ignored-snapshot-*",)
    assert config["modules"] == {"data_analytics": ("zero",)}
    assert config["log_level"] == "WARNING"


@pytest.mark.unit
def test_get_config_parses_index_and_snapshot_include_and_ignore_patterns(dotenv_file):
    """Verify source selectors accept comma-separated include and ignore patterns."""
    config = ArgParser(
        ArgParser.INDICES_STATISTICS,
        argv=[
            "--indices",
            "logs-*,metrics-*",
            "--ignored-indices",
            "logs-debug-*",
            "--snapshots",
            "daily-*,weekly-*",
            "--ignored-snapshots",
            "daily-test-*",
        ],
        dotenv_path=dotenv_file,
    ).get_config()

    assert config["indices"] == ("logs-*", "metrics-*")
    assert config["ignored_indices"] == ("logs-debug-*",)
    assert config["snapshots"] == ("daily-*", "weekly-*")
    assert config["ignored_snapshots"] == ("daily-test-*",)


@pytest.mark.unit
def test_get_config_uses_legacy_index_only_when_indices_is_not_defined(dotenv_file):
    """Verify legacy ``INDEX`` remains a safe fallback for existing deployments."""
    dotenv_file.write_text(dotenv_file.read_text().replace("INDICES=dotenv-*", "INDEX=legacy-*"))

    config = ArgParser(
        ArgParser.INDICES_STATISTICS,
        argv=[],
        dotenv_path=dotenv_file,
    ).get_config()

    assert config["indices"] == ("legacy-*",)


@pytest.mark.unit
def test_get_config_reads_index_metadata_settings(dotenv_file):
    """Verify regular-index metadata field names are read from ``.env``."""
    dotenv_file.write_text(
        dotenv_file.read_text()
        + "\n".join(
            (
                "INDEX_METADATA_SEPARATOR=-",
                "INDEX_METADATA_NAME_PREFIX=prefix",
                "INDEX_METADATA_NAME_APPLICATION=application",
                "INDEX_METADATA_NAME_ILMSEQNUM=ilm_seq_num",
                "INDEX_METADATA_NAME_ILMSEQDATE=ilm_seq_date",
                "",
            )
        )
    )

    config = ArgParser(
        ArgParser.INDICES_STATISTICS,
        argv=[],
        dotenv_path=dotenv_file,
    ).get_config()

    assert config["index_metadata_separator"] == "-"
    assert config["index_metadata_name_prefix"] == "prefix"
    assert parse_regular_index_metadata("logz-app_name2-000740", config) == {
        "prefix": "logz",
        "application": "app_name2",
        "ilm_seq_num": "000740",
    }
    assert config["index_metadata_name_application"] == "application"
    assert config["index_metadata_name_ilmseqnum"] == "ilm_seq_num"
    assert config["index_metadata_name_ilmseqdate"] == "ilm_seq_date"


@pytest.mark.unit
def test_get_config_removes_docker_env_file_quotes_from_index_metadata_settings(
    dotenv_file,
    monkeypatch,
):
    """Verify Docker-provided quote characters do not become part of metadata."""
    monkeypatch.setenv("INDEX_METADATA_SEPARATOR", '"-"')
    monkeypatch.setenv("INDEX_METADATA_NAME_PREFIX", '"prefix"')

    config = ArgParser(
        ArgParser.INDICES_STATISTICS,
        argv=[],
        dotenv_path=dotenv_file,
    ).get_config()

    assert config["index_metadata_separator"] == "-"
    assert config["index_metadata_name_prefix"] == "prefix"


@pytest.mark.unit
def test_get_config_rejects_duplicate_index_metadata_field_names(dotenv_file):
    """Verify regular-index metadata cannot overwrite itself."""
    dotenv_file.write_text(
        dotenv_file.read_text()
        + "INDEX_METADATA_NAME_PREFIX=metadata\n"
        + "INDEX_METADATA_NAME_APPLICATION=metadata\n"
    )

    with pytest.raises(ConfigurationError, match="distinct field names"):
        ArgParser(
            ArgParser.INDICES_STATISTICS,
            argv=[],
            dotenv_path=dotenv_file,
        ).get_config()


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
                "ELASTIC_STATISTICS_LOG=elastic-statistics-runs",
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
    assert config["indices_statistics_log"] == "elastic-statistics-runs"
    assert config["overwrite_assets"] is False
    assert config["backup_assets"] is False


@pytest.mark.unit
def test_kibana_setup_config_reads_asset_overwrite_and_backup_settings(dotenv_file):
    """Verify Kibana setup parses asset replacement and backup settings."""
    backup_directory = dotenv_file.parent / "asset-backups"
    backup_directory.mkdir()
    dotenv_file.write_text(
        dotenv_file.read_text()
        + "\n".join(
            (
                "INDICES_STATISTICS_KIBANA_HOST=https://kibana-dotenv-host",
                "INDICES_STATISTICS_KIBANA_PORT=5601",
                "OVERWRITE_ASSETS=true",
                f"BACKUP_ASSETS={backup_directory}",
                "",
            )
        )
    )

    config = ArgParser(
        ArgParser.SETUP_KIBANA,
        argv=[],
        dotenv_path=dotenv_file,
    ).get_config()

    assert config["overwrite_assets"] is True
    assert config["backup_assets"] == str(backup_directory)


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
def test_get_config_does_not_require_s3_for_non_snapshot_modules(dotenv_file):
    """Verify that index-only modules do not require a snapshot repository."""
    config = ArgParser(
        ArgParser.INDICES_STATISTICS,
        argv=["--modules", "indices_statistics"],
        dotenv_path=dotenv_file,
    ).get_config()

    assert config["s3_repository_name"] is None


@pytest.mark.unit
def test_get_config_requires_s3_for_snapshot_modules(dotenv_file):
    """Verify that snapshot module methods require the repository name."""
    with pytest.raises(ConfigurationError, match="S3_REPOSITORY_NAME"):
        ArgParser(
            ArgParser.INDICES_STATISTICS,
            argv=["--modules", "indices_statistics,data_analytics[ps]"],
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
def test_get_config_accepts_s3_for_snapshot_modules(dotenv_file):
    """Verify that a repository name satisfies the snapshot-module requirement."""
    config = ArgParser(
        ArgParser.INDICES_STATISTICS,
        argv=[
            "--modules",
            "data_analytics[rsid,ps]",
            "--s3-repository-name",
            "data, archive1,archive2",
        ],
        dotenv_path=dotenv_file,
    ).get_config()

    assert config["modules"] == {"data_analytics": ("rsid", "ps")}
    assert config["s3_repository_name"] == ["data", "archive1", "archive2"]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("value", "expected"),
    (
        (
            "indices_statistics,snapshot_statistics,data_analytics[analysis1]",
            {
                "indices_statistics": None,
                "snapshot_statistics": None,
                "data_analytics": ("analysis1",),
            },
        ),
        (
            "indices_statistics[run1,run2],snapshot_statistics[run3,run4],"
            "data_analytics[analysis1,analysis2]",
            {
                "indices_statistics": ("run1", "run2"),
                "snapshot_statistics": ("run3", "run4"),
                "data_analytics": ("analysis1", "analysis2"),
            },
        ),
    ),
)
def test_get_config_parses_module_method_selections(dotenv_file, value, expected):
    """Verify module definitions preserve their optional method selections."""
    config = ArgParser(
        ArgParser.INDICES_STATISTICS,
        argv=["--modules", value, "--s3-repository-name", "data"],
        dotenv_path=dotenv_file,
    ).get_config()

    assert config["modules"] == expected


@pytest.mark.unit
def test_upgrades_accepts_optional_kibana_connection(dotenv_file):
    config = ArgParser(ArgParser.UPGRADES, argv=[], dotenv_path=dotenv_file).get_config()
    assert config["indices_statistics_kibana_host"] is None
    config = ArgParser(
        ArgParser.UPGRADES, dotenv_path=dotenv_file,
        argv=["--statistics-kibana-host", "https://example.test", "--statistics-kibana-port", "5601"],
    ).get_config()
    assert config["indices_statistics_kibana_host"] == "https://example.test"
    assert config["indices_statistics_kibana_port"] == "5601"
