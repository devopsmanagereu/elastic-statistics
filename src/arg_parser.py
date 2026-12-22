"""Centralized application configuration from ``.env`` and command-line options."""

import argparse
import json
import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
import os
from pathlib import Path
import re
from typing import Any

from dotenv import load_dotenv

from action_registry import COMPARE_IDS_MODULE
from action_registry import COMPARE_S3_MODULE
from action_registry import DATA_ANALYTICS_MODULE
from action_registry import MIGRATE_MODULE
from action_registry import REINDEX_ACTIONS, REINDEX_MODULE
from action_registry import MODULES
from action_registry import SNAPSHOT_REPOSITORY_ANALYTICS_METHODS
from action_registry import SNAPSHOT_STATISTICS_MODULE
from action_registry import VERIFY_SNAPSHOTS_MODULE
from common import ConfigurationError
from common import LOG_LEVELS
from common import normalize_http_host
from common import parse_ca_certs
from common import parse_name_patterns


LOGGER = logging.getLogger(__name__)
Config = dict[str, Any]
RequiredWhen = Callable[[Config], bool]
MIGRATION_MODES = ("stop", "overwrite_older", "overwrite_always")


def never_required(_config: Config) -> bool:
    """Indicate that a setting is optional because it has a safe default."""
    LOGGER.debug("Running never_required")
    return False


def always_required(_config: Config) -> bool:
    """Indicate that a setting is required for every invocation of a profile."""
    LOGGER.debug("Running always_required")
    return True


def required_for_snapshot_modules(config: Config) -> bool:
    """Require a repository when selected module methods need snapshots."""
    LOGGER.debug("Running required_for_snapshot_modules")
    modules = config["modules"]
    if SNAPSHOT_STATISTICS_MODULE in modules:
        return True
    if DATA_ANALYTICS_MODULE not in modules:
        return False
    analytics_methods = modules.get(DATA_ANALYTICS_MODULE)
    return analytics_methods is None or bool(
        SNAPSHOT_REPOSITORY_ANALYTICS_METHODS.intersection(analytics_methods or ())
    )


def parse_boolean(value: str | bool) -> bool:
    """Convert a configuration value to a boolean or raise a configuration error."""
    LOGGER.debug("Running parse_boolean")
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
    LOGGER.debug("Running parse_repository_names")
    values = value.split(",") if isinstance(value, str) else value
    return [repository_name.strip() for repository_name in values if repository_name.strip()]


def parse_configuration_text(value: str) -> str:
    """Normalize a text setting, including Docker env-file quote characters."""
    LOGGER.debug("Running parse_configuration_text")
    normalized_value = value.strip()
    if (
        len(normalized_value) >= 2
        and normalized_value[0] == normalized_value[-1]
        and normalized_value[0] in {"'", '"'}
    ):
        return normalized_value[1:-1]
    return normalized_value


def parse_backup_assets(value: str | bool) -> str | bool:
    """Return a backup base directory, or ``False`` when asset backups are disabled."""
    LOGGER.debug("Running parse_backup_assets")
    if isinstance(value, bool):
        if value:
            raise ConfigurationError(
                "BACKUP_ASSETS must contain an existing directory path, not only a boolean."
            )
        return False

    normalized_value = parse_configuration_text(value)
    if not normalized_value or normalized_value.lower() in {"0", "false", "no", "off"}:
        return False
    if normalized_value.lower() in {"1", "true", "yes", "on"}:
        raise ConfigurationError(
            "BACKUP_ASSETS must contain an existing directory path, not only a boolean."
        )
    return normalized_value


def parse_ilm_policy(value: str) -> dict[str, Any] | None:
    """Parse an optional ILM request body from an environment setting."""
    LOGGER.debug("Running parse_ilm_policy")
    normalized_value = parse_configuration_text(value)
    if not normalized_value:
        return None
    try:
        body = json.loads(normalized_value)
    except json.JSONDecodeError as error:
        raise ConfigurationError("ILM policy must contain valid JSON.") from error
    if (
        not isinstance(body, dict)
        or not isinstance(body.get("policy"), dict)
        or not isinstance(body["policy"].get("phases"), dict)
        or not body["policy"]["phases"]
    ):
        raise ConfigurationError("ILM policy must define a non-empty policy.phases object.")
    return body


def validate_migration_index(name: str) -> str:
    """Keep migration targets and metadata lookups limited to literal names."""
    if not isinstance(name, str) or not name.strip() or name == "_all" or any(
        c in name for c in ",*?[]:<> "
    ):
        raise ConfigurationError(f"Expected a single index or alias, received {name!r}.")
    return name


def validate_snapshot_parameters(module: str, repositories: Sequence[str], percent: str | None) -> None:
    """Keep snapshot reports limited to literal repository names and decimal percentages."""
    if any(not name or name == "_all" or any(c in name for c in ",*?[]") for name in repositories):
        raise ConfigurationError(f"{module} requires literal repository names.")
    if percent is not None and not re.fullmatch(r"[0-9]+(?:[.,][0-9]+)?", percent):
        raise ConfigurationError(f"{module} requires a non-negative percentage, e.g. 0,1.")


def parse_snapshot_reports(module: str, value: str) -> list[str]:
    """Keep requested tables in order and reject unknown or repeated names."""
    reports = [report.strip() for report in value.split(",")]
    if len(set(reports)) != len(reports) or not set(reports) <= {"left", "inner", "right"}:
        raise ConfigurationError(f"Select each {module} report at most once from left, inner, right.")
    return reports


def parse_verify_snapshots(expression: str) -> tuple[str, ...]:
    """Keep the repository list separate from the decimal comma in the tolerance."""
    parts = expression.split(";")
    if len(parts) not in (2, 3):
        raise ConfigurationError("Expected verify_snapshots[left,inner,right;repo1,repo2;0,1].")
    repositories = list(dict.fromkeys(name.strip() for name in parts[-2].split(",")))
    percent = parts[-1].strip()
    validate_snapshot_parameters(VERIFY_SNAPSHOTS_MODULE, repositories, percent)
    if len(parts) == 3:
        reports = parse_snapshot_reports(VERIFY_SNAPSHOTS_MODULE, parts[0])
        return ",".join(reports), ",".join(repositories), percent
    return ",".join(repositories), percent


def parse_compare_s3(expression: str) -> tuple[str, ...]:
    """Validate report choices, two repository names and the optional tolerance."""
    parts = tuple(part.strip() for part in expression.split(";"))
    if len(parts) not in (3, 4):
        raise ConfigurationError("Expected compare_s3[<reports>;<repo1>;<repo2>[;<percent>]].")
    reports = parse_snapshot_reports(COMPARE_S3_MODULE, parts[0])
    if "inner" in reports and len(parts) != 4:
        raise ConfigurationError("compare_s3 requires a percentage when inner is selected.")
    validate_snapshot_parameters(COMPARE_S3_MODULE, parts[1:3], parts[3] if len(parts) == 4 else None)
    return (",".join(reports), *parts[1:])


def parse_modules(value: str | Sequence[str]) -> dict[str, tuple[str, ...] | None]:
    """Parse ``MODULES`` into ordered module names and optional method selections."""
    LOGGER.debug("Running parse_modules")
    raw_value = value if isinstance(value, str) else ",".join(value)
    definitions = []
    current_definition = []
    bracket_depth = 0
    for character in raw_value:
        if character == "[":
            bracket_depth += 1
            if bracket_depth > 1:
                raise ConfigurationError(
                    "MODULES does not support nested method lists."
                )
        elif character == "]":
            bracket_depth -= 1
        if bracket_depth < 0:
            raise ConfigurationError("MODULES contains an unexpected closing bracket.")
        if character == "," and bracket_depth == 0:
            definitions.append("".join(current_definition).strip())
            current_definition = []
            continue
        current_definition.append(character)
    if bracket_depth:
        raise ConfigurationError("MODULES contains an unclosed method list.")
    definitions.append("".join(current_definition).strip())

    modules: dict[str, tuple[str, ...] | None] = {}
    for definition in definitions:
        if not definition:
            raise ConfigurationError("MODULES must not contain an empty module definition.")
        module_name, separator, method_expression = definition.partition("[")
        module_name = module_name.strip()
        if not module_name or (separator and not method_expression.endswith("]")):
            raise ConfigurationError(
                f"Invalid MODULES definition: {definition!r}."
            )
        if module_name not in MODULES:
            raise ConfigurationError(f"Unsupported module: {module_name}.")
        if module_name in modules:
            raise ConfigurationError(f"MODULES defines {module_name!r} more than once.")
        if module_name == REINDEX_MODULE:
            action = method_expression[:-1].strip()
            if len(definitions) != 1 or action not in REINDEX_ACTIONS:
                raise ConfigurationError(
                    f"Select reindex[<action>] on its own. Actions: {', '.join(REINDEX_ACTIONS)}."
                )
            modules[module_name] = (action,)
            continue
        if module_name == COMPARE_IDS_MODULE:
            names = tuple(dict.fromkeys(name.strip() for name in method_expression[:-1].split(",")))
            if any(not name or name == "_all" or any(c in name for c in "*?[]:<> ;") for name in names):
                raise ConfigurationError("Specify compare_ids[index_or_alias,...] with literal names.")
            modules[module_name] = names
            continue
        if module_name == COMPARE_S3_MODULE:
            modules[module_name] = parse_compare_s3(method_expression[:-1])
            continue
        if module_name == VERIFY_SNAPSHOTS_MODULE:
            modules[module_name] = parse_verify_snapshots(method_expression[:-1])
            continue
        if module_name == MIGRATE_MODULE:
            expression, comma, mode = method_expression[:-1].partition(",")
            parts = tuple(part.strip() for part in expression.split(";"))
            if len(definitions) == 1 and not comma and parts in (("deleted",), ("docs_count_zero",)):
                modules[module_name] = parts
                continue
            if len(definitions) != 1 or len(parts) != 3 or parts[0] != "indices":
                raise ConfigurationError(
                    "Select migrate[deleted], migrate[docs_count_zero] or "
                    "migrate[indices;<old_index>;<new_index>,<mode>] on its own."
                )
            for name in parts[1:]:
                validate_migration_index(name)
            if parts[1] == parts[2]:
                raise ConfigurationError("Migration source and destination must be different.")
            if comma:
                mode = mode.strip()
                if mode not in MIGRATION_MODES:
                    raise ConfigurationError(f"Expected migration mode in {MIGRATION_MODES}.")
                parts = (*parts, mode)
            modules[module_name] = parts
            continue
        if not separator:
            modules[module_name] = None
            continue

        method_names = tuple(
            method_name.strip()
            for method_name in method_expression[:-1].split(",")
            if method_name.strip()
        )
        if not method_names:
            raise ConfigurationError(
                f"MODULES method list for {module_name!r} must not be empty."
            )
        modules[module_name] = method_names

    return modules


@dataclass(frozen=True)
class ConfigField:
    """Describe one configuration value, its source, and its requiredness rule."""

    key: str
    environment_variable: str
    flags: tuple[str, ...]
    help_text: str
    default: Any = None
    legacy_environment_variables: tuple[str, ...] = ()
    required_when: RequiredWhen = never_required
    required_description: str = "it has a default value"
    converter: Callable[[str], Any] | None = None
    choices: tuple[str, ...] | None = None

    def get_environment_value(self) -> Any:
        """Return the environment value for this field, falling back to its default."""
        LOGGER.debug("Running ConfigField.get_environment_value")
        value = os.getenv(self.environment_variable)
        if value is None:
            for legacy_environment_variable in self.legacy_environment_variables:
                value = os.getenv(legacy_environment_variable)
                if value is not None:
                    break
        if value is None:
            value = self.default
        return self.converter(value) if value is not None and self.converter else value

    def add_to(self, parser: argparse.ArgumentParser) -> None:
        """Register this field as an optional command-line argument when it has flags."""
        LOGGER.debug("Running ConfigField.add_to")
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
    UPGRADES = "upgrades"
    MIGRATE = MIGRATE_MODULE
    REINDEX = REINDEX_MODULE
    MODULES_FIELD = ConfigField(
        key="modules",
        environment_variable="MODULES",
        flags=("-m", "--modules"),
        help_text=(
            "Comma-separated modules including compare_ids[index_or_alias,...], "
            "verify_snapshots[left,inner,right;repo1,repo2;0,1] and "
            "compare_s3[left,inner,right;repo1;repo2;0,1] (percentage required for inner) "
            "or a standalone reindex[plan], reindex[run] or migration: migrate[deleted], "
            "migrate[docs_count_zero], migrate[indices;<old_index>;<new_index>,<mode>]. "
            "Migration modes are stop (default), overwrite_older and overwrite_always."
        ),
        default="indices_statistics",
        converter=parse_modules,
    )
    RUNTIME_FIELDS = (
        ConfigField(
            key="reindex_statistics_index_name",
            environment_variable="REINDEX_STATISTICS_INDEX_NAME",
            flags=(),
            help_text="Persistent reindex task history on the statistics cluster.",
            default="reindex_statistics",
            converter=validate_migration_index,
        ),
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
            key="indices_statistics_log",
            environment_variable="ELASTIC_STATISTICS_LOG",
            flags=(),
            help_text="Optional index used to record statistics command runs.",
        ),
        ConfigField(
            key="snapshot_statistics_index_name",
            environment_variable="SNAPSHOT_STATISTICS_INDEX_NAME",
            flags=(),
            help_text="Name of the snapshot statistics index.",
            default="snapshot_statistics",
        ),
        *(
            ConfigField(
                key=environment_variable.lower(),
                environment_variable=environment_variable,
                flags=(),
                help_text="Optional JSON ILM policy for the statistics write alias.",
                converter=parse_ilm_policy,
            )
            for environment_variable in (
                "INDICES_STATISTICS_ILM_POLICY",
                "SNAPSHOT_STATISTICS_ILM_POLICY",
                "INDICES_STATISTICS_HOURLY_ILM_POLICY",
                "ELASTIC_STATISTICS_LOG_ILM_POLICY",
            )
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
        ConfigField(
            key="index_metadata_separator",
            environment_variable="INDEX_METADATA_SEPARATOR",
            flags=(),
            help_text="Separator used to parse regular index metadata.",
            default="-",
            converter=parse_configuration_text,
        ),
        ConfigField(
            key="index_metadata_name_prefix",
            environment_variable="INDEX_METADATA_NAME_PREFIX",
            flags=(),
            help_text="Stored field name for the regular-index prefix.",
            default="prefix",
            converter=parse_configuration_text,
        ),
        ConfigField(
            key="index_metadata_name_application",
            environment_variable="INDEX_METADATA_NAME_APPLICATION",
            flags=(),
            help_text="Stored field name for the regular-index application.",
            default="application",
            converter=parse_configuration_text,
        ),
        ConfigField(
            key="index_metadata_name_ilmseqnum",
            environment_variable="INDEX_METADATA_NAME_ILMSEQNUM",
            flags=(),
            help_text="Stored field name for the ILM sequence number.",
            default="ilm_seq_num",
            converter=parse_configuration_text,
        ),
        ConfigField(
            key="index_metadata_name_ilmseqdate",
            environment_variable="INDEX_METADATA_NAME_ILMSEQDATE",
            flags=(),
            help_text="Stored field name for the data-stream ILM sequence date.",
            default="ilm_seq_date",
            converter=parse_configuration_text,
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
            help_text="Kibana URL for statistics storage, optionally including a base path.",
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

    INDEX_SELECTION = ConfigField(
        key="indices",
        environment_variable="INDICES",
        flags=("-i", "--indices", "--index"),
        help_text="Comma-separated index patterns to process.",
        default="*",
        legacy_environment_variables=("INDEX",),
        converter=parse_name_patterns,
    )
    INDEX_EXCLUSIONS = ConfigField(
        key="ignored_indices",
        environment_variable="IGNORED_INDICES",
        flags=("--ignored-indices",),
        help_text="Comma-separated index patterns to exclude.",
        default=(),
        converter=parse_name_patterns,
    )
    INDICES_FIELDS = (
        INDEX_SELECTION, INDEX_EXCLUSIONS,
        ConfigField(
            key="snapshots",
            environment_variable="SNAPSHOTS",
            flags=("--snapshots",),
            help_text="Comma-separated snapshot patterns to process.",
            default="*",
            converter=parse_name_patterns,
        ),
        ConfigField(
            key="ignored_snapshots",
            environment_variable="IGNORED_SNAPSHOTS",
            flags=("--ignored-snapshots",),
            help_text="Comma-separated snapshot patterns to exclude.",
            default=(),
            converter=parse_name_patterns,
        ),
        MODULES_FIELD,
        ConfigField(
            key="s3_repository_name",
            environment_variable="S3_REPOSITORY_NAME",
            flags=("--s3-repository-name",),
            help_text="Comma-separated Elasticsearch snapshot repository names.",
            required_when=required_for_snapshot_modules,
            required_description="a selected module method needs snapshots",
            converter=parse_repository_names,
        ),
    )

    REINDEX_FIELDS = tuple(
        ConfigField(
            key=f"reindex_{name}",
            environment_variable=f"REINDEX_{name.upper()}",
            flags=(f"--reindex-{name.replace('_', '-')}",),
            help_text=description,
            default=default,
            converter=converter,
        )
        for name, default, converter, description in (
            ("suffix", "_reindex", str, "Destination name suffix."),
            ("number_of_shards", 1, int, "Primary shards in the destination."),
            ("number_of_replicas", 0, int, "Destination replicas after verification."),
            ("slices", "auto", str, "Parallel slices per task or auto."),
            ("source_size", 5000, int, "Source batch size."),
            ("requests_per_second", -1, float, "Reindex rate limit or -1."),
            ("max_concurrent", 2, int, "Maximum simultaneous reindex tasks."),
            ("tier_preference", "data_hot", str, "Destination allocation tier."),
            ("refresh_interval", "-1", str, "Refresh interval during copying."),
            ("total_fields_limit", 10000, int, "Destination mapping field limit."),
            ("dynamic", "false", str, "Destination dynamic mapping mode."),
            ("copy_aliases", False, parse_boolean, "Permit an explicit alias switch."),
            ("copy_lifecycle", False, parse_boolean, "Restore ILM during finalization."),
            ("allow_write_index", False, parse_boolean, "Allow copying a write index."),
            ("poll_interval", 10, float, "Seconds between task polls."),
            ("stop_on_error", True, parse_boolean, "Stop scheduling new tasks on failure."),
        )
    )

    ASSET_FIELDS = (
        ConfigField(
            key="overwrite_assets",
            environment_variable="OVERWRITE_ASSETS",
            flags=("--overwrite-assets",),
            help_text="Replace managed Kibana saved objects that differ from bundled assets.",
            default=False,
            converter=parse_boolean,
        ),
        ConfigField(
            key="backup_assets",
            environment_variable="BACKUP_ASSETS",
            flags=("--backup-assets",),
            help_text="Existing directory in which to save managed Kibana assets before setup.",
            default=False,
            converter=parse_backup_assets,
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
        LOGGER.debug("Running ArgParser.__init__")
        if profile not in {
            self.INDICES_STATISTICS,
            self.SETUP,
            self.SETUP_ELASTICSEARCH,
            self.SETUP_KIBANA,
            self.UPGRADES,
            self.MIGRATE,
            self.REINDEX,
        }:
            raise ValueError(f"Unsupported configuration profile: {profile}.")
        self.profile = profile
        self.argv = argv
        self.dotenv_path = dotenv_path

    @classmethod
    def get_module_selection(
        cls, argv: Sequence[str]
    ) -> tuple[dict[str, tuple[str, ...] | None], list[str]]:
        """Parse the module selector and leave command-specific options to its runner."""
        LOGGER.debug("Running ArgParser.get_module_selection")
        load_dotenv(override=False)
        parser = argparse.ArgumentParser(add_help=False)
        cls.MODULES_FIELD.add_to(parser)
        selection, remaining_arguments = parser.parse_known_args(argv)
        return selection.modules, remaining_arguments

    @classmethod
    def get_environment_value(cls, key: str) -> Any:
        """Return a runtime-only environment value defined by the shared schema."""
        LOGGER.debug("Running ArgParser.get_environment_value")
        load_dotenv(override=False)
        for field in cls.RUNTIME_FIELDS:
            if field.key == key:
                return field.get_environment_value()
        raise KeyError(f"Unknown runtime configuration key: {key}.")

    def get_config(self) -> Config:
        """Return validated configuration, with command-line values overriding ``.env``."""
        LOGGER.debug("Running ArgParser.get_config")
        load_dotenv(dotenv_path=self.dotenv_path, override=False)
        parser = argparse.ArgumentParser(description=self._description())
        fields = self._fields()
        for field in fields:
            field.add_to(parser)

        config = vars(parser.parse_args(self.argv))
        for field in fields:
            if not field.flags:
                config[field.key] = field.get_environment_value()

        self._validate_index_metadata_settings(config)
        self._validate_collection_patterns(config)

        self._apply_statistics_storage_defaults(config)
        self._resolve_ca_cert_paths(config)
        self._validate_required_fields(config, fields)
        return config

    def _description(self) -> str:
        """Return the command-line description for the selected profile."""
        LOGGER.debug("Running ArgParser._description")
        if self.profile == self.INDICES_STATISTICS:
            return "Collect Elasticsearch index statistics."
        if self.profile == self.SETUP_ELASTICSEARCH:
            return "Create the Elasticsearch statistics indices."
        if self.profile == self.SETUP_KIBANA:
            return "Create the Kibana statistics data view and dashboards."
        if self.profile == self.UPGRADES:
            return "Upgrade stored statistics and optionally the configured Kibana assets."
        if self.profile == self.MIGRATE:
            return "Migrate stored index states or copy statistics to a new index."
        if self.profile == self.REINDEX:
            return "Reindex selected indices and verify the resulting copies."
        return "Create Elasticsearch statistics indices and Kibana dashboards."

    def _fields(self) -> tuple[ConfigField, ...]:
        """Return the schema fields enabled for the selected profile."""
        LOGGER.debug("Running ArgParser._fields")
        if self.profile == self.INDICES_STATISTICS:
            profile_fields = self.INDICES_FIELDS
        elif self.profile == self.REINDEX:
            profile_fields = (
                replace(self.INDEX_SELECTION, default=None, legacy_environment_variables=()),
                self.INDEX_EXCLUSIONS, self.MODULES_FIELD, *self.REINDEX_FIELDS,
            )
        elif self.profile == self.MIGRATE:
            profile_fields = (self.MODULES_FIELD,)
        elif self.profile == self.SETUP_ELASTICSEARCH:
            profile_fields = self.SETUP_FIELDS
        elif self.profile == self.UPGRADES:
            profile_fields = tuple(
                replace(field, required_when=never_required) for field in self.KIBANA_FIELDS
            ) + self.ASSET_FIELDS
        else:
            profile_fields = self.SETUP_FIELDS + self.KIBANA_FIELDS + self.ASSET_FIELDS
        return (
            self.RUNTIME_FIELDS
            + self.COMMON_FIELDS
            + self.STATISTICS_STORAGE_FIELDS
            + profile_fields
        )

    @staticmethod
    def _apply_statistics_storage_defaults(config: Config) -> None:
        """Reuse source connection values when a separate storage host is omitted."""
        LOGGER.debug("Running ArgParser._apply_statistics_storage_defaults")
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
        LOGGER.debug("Running ArgParser._resolve_ca_cert_paths")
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

    @staticmethod
    def _validate_index_metadata_settings(config: Config) -> None:
        """Validate field names used for index and data-stream metadata."""
        LOGGER.debug("Running ArgParser._validate_index_metadata_settings")
        if not config["index_metadata_separator"]:
            raise ConfigurationError(
                "INDEX_METADATA_SEPARATOR must not be empty."
            )

        configuration_keys = (
            "index_metadata_name_prefix",
            "index_metadata_name_application",
            "index_metadata_name_ilmseqnum",
            "index_metadata_name_ilmseqdate",
        )
        field_names = []
        for key in configuration_keys:
            field_name = str(config[key]).strip()
            if not field_name:
                environment_variable = next(
                    field.environment_variable
                    for field in ArgParser.RUNTIME_FIELDS
                    if field.key == key
                )
                raise ConfigurationError(
                    f"{environment_variable} must contain a field name."
                )
            config[key] = field_name
            field_names.append(field_name)

        if len(field_names) != len(set(field_names)):
            raise ConfigurationError(
                "INDEX_METADATA_NAME_PREFIX, INDEX_METADATA_NAME_APPLICATION, and "
                "INDEX_METADATA_NAME_ILMSEQNUM, and INDEX_METADATA_NAME_ILMSEQDATE "
                "must use distinct field names."
            )

    @staticmethod
    def _validate_collection_patterns(config: Config) -> None:
        """Ensure configured index and snapshot selectors are not empty."""
        LOGGER.debug("Running ArgParser._validate_collection_patterns")
        for key, environment_variable in (
            ("indices", "INDICES"),
            ("snapshots", "SNAPSHOTS"),
        ):
            if key in config and not config[key]:
                raise ConfigurationError(
                    f"{environment_variable} must select at least one pattern."
                )

    @staticmethod
    def _validate_required_fields(config: Config, fields: Sequence[ConfigField]) -> None:
        """Raise a helpful error when a conditionally required field is absent."""
        LOGGER.debug("Running ArgParser._validate_required_fields")
        missing_fields = [
            f"{field.environment_variable} ({field.required_description})"
            for field in fields
            if field.required_when(config) and not config.get(field.key)
        ]
        if missing_fields:
            raise ConfigurationError(
                "Missing required configuration: " + "; ".join(missing_fields) + "."
            )
