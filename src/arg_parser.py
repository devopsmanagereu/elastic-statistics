"""Centralized application configuration from ``.env`` and command-line options."""

import argparse
from collections.abc import Callable, Sequence
from dataclasses import dataclass
import os
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from action_registry import SNAPSHOT_REPOSITORY_ACTIONS
from action_registry import VALID_ACTIONS
from common import ConfigurationError
from common import LOG_LEVELS
from common import normalize_http_host
from common import parse_ca_certs


Config = dict[str, Any]
RequiredWhen = Callable[[Config], bool]


def never_required(_config: Config) -> bool:
    """Indicate that a setting is optional because it has a safe default."""
    return False


def always_required(_config: Config) -> bool:
    """Indicate that a setting is required for every invocation of a profile."""
    return True


def required_for_snapshot_actions(config: Config) -> bool:
    """Require a setting when the selected actions operate on snapshots."""
    return bool(SNAPSHOT_REPOSITORY_ACTIONS.intersection(config["actions"]))


def parse_boolean(value: str | bool) -> bool:
    """Convert a configuration value to a boolean or raise a configuration error."""
    if isinstance(value, bool):
        return value

    normalized_value = value.strip().lower()
    if normalized_value in {"1", "true", "yes", "on"}:
        return True
    if normalized_value in {"0", "false", "no", "off"}:
        return False
    raise ConfigurationError(f"Expected a boolean value, received {value!r}.")


def parse_repository_names(value: str | Sequence[str]) -> list[str]:
    """Split a comma-separated repository setting into non-empty names."""
    values = value.split(",") if isinstance(value, str) else value
    return [repository_name.strip() for repository_name in values if repository_name.strip()]


@dataclass(frozen=True)
class ConfigField:
    """Describe one configuration value, its source, and its requiredness rule."""

    key: str
    environment_variable: str
    flags: tuple[str, ...]
    help_text: str
    default: Any = None
    required_when: RequiredWhen = never_required
    required_description: str = "it has a default value"
    converter: Callable[[str], Any] | None = None
    choices: tuple[str, ...] | None = None

    def get_environment_value(self) -> Any:
        """Return the environment value for this field, falling back to its default."""
        value = os.getenv(self.environment_variable, self.default)
        return self.converter(value) if value is not None and self.converter else value

    def add_to(self, parser: argparse.ArgumentParser) -> None:
        """Register this field as an optional command-line argument when it has flags."""
        if not self.flags:
            return

        parser.add_argument(
            *self.flags,
            dest=self.key,
            default=self.get_environment_value(),
            type=self.converter,
            choices=self.choices,
            help=(
                f"{self.help_text} "
                f"(defaults to {self.environment_variable} from .env)"
            ),
        )


class ArgParser:
    """Build and validate configuration maps for the application's command profiles."""

    INDICES_STATISTICS = "indices_statistics"
    SETUP = "setup"
    SETUP_ELASTICSEARCH = "setup_elasticsearch"
    SETUP_KIBANA = "setup_kibana"
    VALID_ACTIONS = tuple(sorted(VALID_ACTIONS))

    RUNTIME_FIELDS = (
        ConfigField(
            key="indices_statistics_index_name",
            environment_variable="INDICES_STATISTICS_INDEX_NAME",
            flags=(),
            help_text="Name of the primary statistics index.",
            default="indices_statistics",
        ),
        ConfigField(
            key="indices_statistics_hourly_index_name",
            environment_variable="INDICES_STATISTICS_HOURLY_INDEX_NAME",
            flags=(),
            help_text="Name of the hourly statistics index.",
            default="indices_statistics_hourly",
        ),
        ConfigField(
            key="indices_statistics_backup_index_name",
            environment_variable="INDICES_STATISTICS_BACKUP_INDEX_NAME",
            flags=(),
            help_text="Name of the statistics backup index.",
            default="indices_statistics-backup",
        ),
        ConfigField(
            key="snapshot_statistics_index_name",
            environment_variable="SNAPSHOT_STATISTICS_INDEX_NAME",
            flags=(),
            help_text="Name of the snapshot statistics index.",
            default="snapshot_statistics",
        ),
        ConfigField(
            key="s3_repository_endpoint",
            environment_variable="S3_REPOSITORY_ENDPOINT",
            flags=(),
            help_text="S3 repository endpoint used by the e2e environment.",
            default="http://minio:9000",
        ),
        ConfigField(
            key="log_hourly",
            environment_variable="LOG_HOURLY",
            flags=(),
            help_text="Whether hourly statistics should be indexed.",
            default=False,
            converter=parse_boolean,
        ),
    )

    COMMON_FIELDS = (
        ConfigField(
            key="elastic_host",
            environment_variable="ELASTIC_HOST",
            flags=("--host", "--elastic-host"),
            help_text="Elasticsearch host.",
            default="http://localhost",
            converter=normalize_http_host,
        ),
        ConfigField(
            key="es_port",
            environment_variable="ES_PORT",
            flags=("--port", "--es-port"),
            help_text="Elasticsearch port.",
            default="9200",
        ),
        ConfigField(
            key="elastic_username",
            environment_variable="ELASTIC_USERNAME",
            flags=("--username", "--elastic-username"),
            help_text="Elasticsearch username.",
            required_when=always_required,
            required_description="an Elasticsearch connection is always required",
        ),
        ConfigField(
            key="elastic_password",
            environment_variable="ELASTIC_PASSWORD",
            flags=("--password", "--elastic-password"),
            help_text="Elasticsearch password.",
            required_when=always_required,
            required_description="an Elasticsearch connection is always required",
        ),
        ConfigField(
            key="log_level",
            environment_variable="LOG_LEVEL",
            flags=("--log-level",),
            help_text="Logging level.",
            default="INFO",
            converter=str.upper,
            choices=tuple(LOG_LEVELS),
        ),
        ConfigField(
            key="ca_certs",
            environment_variable="CA_CERTS",
            flags=("--ca-certs",),
            help_text="Comma-separated CA certificate files trusted for TLS.",
            default=(),
            converter=parse_ca_certs,
        ),
    )

    STATISTICS_STORAGE_FIELDS = (
        ConfigField(
            key="indices_statistics_elastic_host",
            environment_variable="INDICES_STATISTICS_ELASTIC_HOST",
            flags=("--statistics-host",),
            help_text="Elasticsearch host that stores statistics documents.",
            converter=normalize_http_host,
        ),
        ConfigField(
            key="indices_statistics_es_port",
            environment_variable="INDICES_STATISTICS_ES_PORT",
            flags=("--statistics-port",),
            help_text="Elasticsearch port for the statistics storage host.",
        ),
        ConfigField(
            key="indices_statistics_elastic_username",
            environment_variable="INDICES_STATISTICS_ELASTIC_USERNAME",
            flags=("--statistics-username",),
            help_text="Username for the Elasticsearch statistics storage host.",
        ),
        ConfigField(
            key="indices_statistics_elastic_password",
            environment_variable="INDICES_STATISTICS_ELASTIC_PASSWORD",
            flags=("--statistics-password",),
            help_text="Password for the Elasticsearch statistics storage host.",
        ),
    )

    KIBANA_FIELDS = (
        ConfigField(
            key="indices_statistics_kibana_host",
            environment_variable="INDICES_STATISTICS_KIBANA_HOST",
            flags=("--statistics-kibana-host",),
            help_text="Kibana host for the statistics storage environment.",
            required_when=always_required,
            required_description="Kibana setup was selected",
            converter=normalize_http_host,
        ),
        ConfigField(
            key="indices_statistics_kibana_port",
            environment_variable="INDICES_STATISTICS_KIBANA_PORT",
            flags=("--statistics-kibana-port",),
            help_text="Kibana port for the statistics storage environment.",
            required_when=always_required,
            required_description="Kibana setup was selected",
        ),
    )

    INDICES_FIELDS = (
        ConfigField(
            key="index",
            environment_variable="INDEX",
            flags=("-i", "--index"),
            help_text="Index pattern to process.",
            default="*",
        ),
        ConfigField(
            key="actions",
            environment_variable="ACTIONS",
            flags=("-a", "--actions"),
            help_text="Comma-separated actions to run.",
            default="is",
        ),
        ConfigField(
            key="s3_repository_name",
            environment_variable="S3_REPOSITORY_NAME",
            flags=("--s3-repository-name",),
            help_text="Comma-separated Elasticsearch snapshot repository names.",
            required_when=required_for_snapshot_actions,
            required_description="a snapshot action was selected",
            converter=parse_repository_names,
        ),
    )

    SETUP_FIELDS: tuple[ConfigField, ...] = ()

    def __init__(
        self,
        profile: str,
        argv: Sequence[str] | None = None,
        dotenv_path: str | Path | None = None,
    ) -> None:
        """Initialize a parser for one supported command profile."""
        if profile not in {
            self.INDICES_STATISTICS,
            self.SETUP,
            self.SETUP_ELASTICSEARCH,
            self.SETUP_KIBANA,
        }:
            raise ValueError(f"Unsupported configuration profile: {profile}.")
        self.profile = profile
        self.argv = argv
        self.dotenv_path = dotenv_path

    @classmethod
    def get_environment_value(cls, key: str) -> Any:
        """Return a runtime-only environment value defined by the shared schema."""
        load_dotenv(override=False)
        for field in cls.RUNTIME_FIELDS:
            if field.key == key:
                return field.get_environment_value()
        raise KeyError(f"Unknown runtime configuration key: {key}.")

    def get_config(self) -> Config:
        """Return validated configuration, with command-line values overriding ``.env``."""
        load_dotenv(dotenv_path=self.dotenv_path, override=False)
        parser = argparse.ArgumentParser(description=self._description())
        fields = self._fields()
        for field in fields:
            field.add_to(parser)

        config = vars(parser.parse_args(self.argv))
        for field in fields:
            if not field.flags:
                config[field.key] = field.get_environment_value()

        if self.profile == self.INDICES_STATISTICS:
            config["actions"] = self._parse_actions(config["actions"])
        self._apply_statistics_storage_defaults(config)
        self._resolve_ca_cert_paths(config)
        self._validate_required_fields(config, fields)
        return config

    def _description(self) -> str:
        """Return the command-line description for the selected profile."""
        if self.profile == self.INDICES_STATISTICS:
            return "Collect Elasticsearch index statistics."
        if self.profile == self.SETUP_ELASTICSEARCH:
            return "Create the Elasticsearch statistics indices."
        if self.profile == self.SETUP_KIBANA:
            return "Create the Kibana statistics data view and dashboards."
        return "Create Elasticsearch statistics indices and Kibana dashboards."

    def _fields(self) -> tuple[ConfigField, ...]:
        """Return the schema fields enabled for the selected profile."""
        if self.profile == self.INDICES_STATISTICS:
            profile_fields = self.INDICES_FIELDS
        elif self.profile == self.SETUP_ELASTICSEARCH:
            profile_fields = self.SETUP_FIELDS
        else:
            profile_fields = self.SETUP_FIELDS + self.KIBANA_FIELDS
        return (
            self.RUNTIME_FIELDS
            + self.COMMON_FIELDS
            + self.STATISTICS_STORAGE_FIELDS
            + profile_fields
        )

    @staticmethod
    def _apply_statistics_storage_defaults(config: Config) -> None:
        """Reuse source connection values when a separate storage host is omitted."""
        storage_defaults = {
            "indices_statistics_elastic_host": config["elastic_host"],
            "indices_statistics_es_port": config["es_port"],
            "indices_statistics_elastic_username": config["elastic_username"],
            "indices_statistics_elastic_password": config["elastic_password"],
        }
        for key, default_value in storage_defaults.items():
            if not config.get(key):
                config[key] = default_value

    def _resolve_ca_cert_paths(self, config: Config) -> None:
        """Resolve relative CA certificate paths from the selected dotenv file."""
        if not config["ca_certs"]:
            return
        base_path = (
            Path(self.dotenv_path).parent
            if self.dotenv_path is not None
            else Path.cwd()
        )
        config["ca_certs"] = tuple(
            str((base_path / ca_cert).resolve()) if not Path(ca_cert).is_absolute()
            else ca_cert
            for ca_cert in config["ca_certs"]
        )

    def _parse_actions(self, value: str | Sequence[str]) -> list[str]:
        """Normalize and validate the comma-separated index-statistics actions."""
        values = value if not isinstance(value, str) else value.split(",")
        actions = [action.strip() for action in values if action.strip()]
        if not actions:
            raise ConfigurationError("ACTIONS must select at least one action.")

        invalid_actions = sorted(set(actions).difference(self.VALID_ACTIONS))
        if invalid_actions:
            raise ConfigurationError(
                "Unsupported actions: " + ", ".join(invalid_actions) + "."
            )
        return actions

    @staticmethod
    def _validate_required_fields(config: Config, fields: Sequence[ConfigField]) -> None:
        """Raise a helpful error when a conditionally required field is absent."""
        missing_fields = [
            f"{field.environment_variable} ({field.required_description})"
            for field in fields
            if field.required_when(config) and not config.get(field.key)
        ]
        if missing_fields:
            raise ConfigurationError(
                "Missing required configuration: " + "; ".join(missing_fields) + "."
            )
