"""Shared connection setup and runtime support for statistics scripts."""

from collections.abc import Callable, Mapping, Sequence
from base64 import b64encode
from dataclasses import dataclass
from datetime import UTC, datetime
from fnmatch import fnmatchcase
from functools import cache
import json
import logging
from pathlib import Path
import ssl
import tomllib
import traceback
from typing import Any
from urllib.parse import urlsplit
from urllib.error import HTTPError
from urllib.error import URLError
from urllib.request import Request
from urllib.request import urlopen

import elasticsearch9
from elasticsearch9 import exceptions
from elasticsearch9.helpers import scan

from bulk_writer import bulk_write_session, queue_document
from BaseStatistics import BaseStatistics
from IndexStatistics import IndexStatistics
from RunLog import RunLog
from upgrades import get_upgrade_scripts
from upgrades import version_key

LOGGER = logging.getLogger(__name__)

Config = Mapping[str, Any]
RunMethod = Callable[[elasticsearch9.Elasticsearch, Config], None]
STATISTICS_CLIENT_CONFIG_KEY = "_statistics_elasticsearch_client"
LOG_LEVELS = {
    "CRITICAL": logging.CRITICAL,
    "ERROR": logging.ERROR,
    "WARNING": logging.WARNING,
    "INFO": logging.INFO,
    "DEBUG": logging.DEBUG,
}
PROJECT_FILE = Path(__file__).resolve().parent.parent / "pyproject.toml"


def parse_name_patterns(value: str | Sequence[str] | None) -> tuple[str, ...]:
    """Return non-empty comma-separated wildcard patterns as an ordered tuple."""
    LOGGER.debug("Running parse_name_patterns")
    if value is None:
        return ()
    values = value.split(",") if isinstance(value, str) else value
    return tuple(pattern.strip() for pattern in values if pattern.strip())


def is_name_selected(
    name: str,
    included_patterns: str | Sequence[str] | None = ("*",),
    ignored_patterns: str | Sequence[str] | None = (),
) -> bool:
    """Return whether a name matches an included pattern and no ignored pattern."""
    LOGGER.debug("Running is_name_selected")
    included = parse_name_patterns(included_patterns)
    ignored = parse_name_patterns(ignored_patterns)
    return bool(included) and any(
        fnmatchcase(name, pattern) for pattern in included
    ) and not any(fnmatchcase(name, pattern) for pattern in ignored)


@dataclass(frozen=True)
class ElasticsearchSettings:
    """Connection settings required by the Elasticsearch client."""

    host: str
    port: str
    username: str
    password: str
    ca_certs: tuple[str, ...] = ()

    @property
    def url(self) -> str:
        """Return the configured HTTP(S) host with its Elasticsearch port."""
        LOGGER.debug("Running ElasticsearchSettings.url")
        return f"{self.host}:{self.port}"

    @property
    def basic_auth(self) -> tuple[str, str]:
        """Return the credentials in the format required by the Elasticsearch client."""
        LOGGER.debug("Running ElasticsearchSettings.basic_auth")
        return self.username, self.password


class ConfigurationError(ValueError):
    """Raised when required runtime configuration is missing."""


class KibanaRequestError(RuntimeError):
    """Raised when Kibana rejects or cannot receive an API request."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        """Initialize the error with an optional HTTP status code."""
        LOGGER.debug("Running KibanaRequestError.__init__")
        super().__init__(message)
        self.status_code = status_code


@dataclass(frozen=True)
class KibanaSettings:
    """Connection settings for the Kibana instance paired with statistics storage."""

    host: str
    port: str
    ca_certs: tuple[str, ...] = ()

    @property
    def url(self) -> str:
        """Return the configured HTTP(S) Kibana endpoint with its base path."""
        LOGGER.debug("Running KibanaSettings.url")
        endpoint = urlsplit(self.host)
        return endpoint._replace(
            netloc=f"{endpoint.netloc}:{self.port}",
            path=endpoint.path.rstrip("/"),
        ).geturl()


class KibanaClient:
    """Make authenticated JSON requests to the public Kibana HTTP API."""

    def __init__(
        self,
        settings: KibanaSettings,
        basic_auth: tuple[str, str],
    ) -> None:
        """Initialize a client with TLS verification and basic authentication."""
        LOGGER.debug("Running KibanaClient.__init__")
        self.url = settings.url
        encoded_auth = b64encode(":".join(basic_auth).encode("utf-8")).decode("ascii")
        self.headers = {
            "Accept": "application/json",
            "Authorization": f"Basic {encoded_auth}",
            "kbn-xsrf": "elastic-statistics",
        }
        self.ssl_context = (
            create_ssl_context(settings.ca_certs)
            if settings.host.startswith("https://")
            else None
        )

    def request_json(
        self,
        method: str,
        path: str,
        body: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Send a JSON request and return the decoded Kibana response body."""
        LOGGER.debug("Running KibanaClient.request_json")
        payload = json.dumps(body).encode("utf-8") if body is not None else None
        response_body = self._request(
            method,
            path,
            payload,
            content_type="application/json" if payload is not None else None,
        )
        if not response_body:
            return {}
        try:
            return json.loads(response_body)
        except json.JSONDecodeError as error:
            raise KibanaRequestError(
                f"Kibana request {method} {path} returned invalid JSON."
            ) from error

    def import_saved_objects(
        self,
        asset_name: str,
        asset_contents: bytes,
        *,
        overwrite: bool = False,
    ) -> dict[str, Any]:
        """Import one NDJSON saved-object archive, optionally replacing its objects."""
        LOGGER.debug("Running KibanaClient.import_saved_objects")
        boundary = "----elastic-statistics-dashboard-import"
        payload = b"".join(
            (
                f"--{boundary}\r\n".encode("ascii"),
                (
                    "Content-Disposition: form-data; name=\"file\"; "
                    f"filename=\"{asset_name}\"\r\n"
                ).encode("utf-8"),
                b"Content-Type: application/x-ndjson\r\n\r\n",
                asset_contents,
                b"\r\n",
                f"--{boundary}--\r\n".encode("ascii"),
            )
        )
        response_body = self._request(
            "POST",
            f"/api/saved_objects/_import?overwrite={str(overwrite).lower()}",
            payload,
            content_type=f"multipart/form-data; boundary={boundary}",
        )
        try:
            response = json.loads(response_body)
        except json.JSONDecodeError as error:
            raise KibanaRequestError(
                f"Kibana could not import dashboard asset {asset_name}: invalid JSON response."
            ) from error
        if not response.get("success"):
            raise KibanaRequestError(
                f"Kibana could not import dashboard asset {asset_name}: "
                f"{json.dumps(response.get('errors', response), sort_keys=True)}"
            )
        return response

    def export_saved_objects(self, objects: Sequence[Mapping[str, str]]) -> bytes:
        """Export the requested saved objects as an NDJSON archive for a backup."""
        LOGGER.debug("Running KibanaClient.export_saved_objects")
        payload = json.dumps(
            {"objects": list(objects), "includeReferencesDeep": True}
        ).encode("utf-8")
        return self._request(
            "POST",
            "/api/saved_objects/_export",
            payload,
            content_type="application/json",
        )

    def _request(
        self,
        method: str,
        path: str,
        payload: bytes | None = None,
        content_type: str | None = None,
    ) -> bytes:
        """Perform one request and return its raw response body."""
        LOGGER.debug("Running KibanaClient._request")
        request_headers = dict(self.headers)
        if content_type is not None:
            request_headers["Content-Type"] = content_type
        request = Request(
            f"{self.url}{path}",
            data=payload,
            headers=request_headers,
            method=method,
        )
        try:
            with urlopen(
                request,
                context=self.ssl_context,
                timeout=55,
            ) as response:
                response_body = response.read()
        except HTTPError as error:
            response_body = error.read().decode("utf-8", errors="replace")
            raise KibanaRequestError(
                f"Kibana request {method} {path} failed with HTTP {error.code}: "
                f"{response_body}",
                status_code=error.code,
            ) from error
        except URLError as error:
            raise KibanaRequestError(
                f"Kibana request {method} {path} could not reach {self.url}: "
                f"{error.reason}"
            ) from error
        return response_body


def normalize_http_host(value: str) -> str:
    """Validate an HTTP(S) host with an optional base path and a separate port."""
    LOGGER.debug("Running normalize_http_host")
    host = value.strip().rstrip("/")
    parsed_host = urlsplit(host)
    if parsed_host.scheme not in {"http", "https"} or not parsed_host.netloc:
        raise ConfigurationError(
            "Host values must start with http:// or https://, for example "
            "https://elasticsearch.example.com."
        )
    if (
        parsed_host.username
        or parsed_host.password
        or parsed_host.query
        or parsed_host.fragment
    ):
        raise ConfigurationError(
            "Host values may contain only the HTTP(S) scheme, hostname, and an "
            "optional base path. Configure the port separately."
        )
    try:
        if parsed_host.port is not None:
            raise ConfigurationError(
                "Host values may not include a port; configure it in the matching "
                "*_PORT variable."
            )
    except ValueError as error:
        raise ConfigurationError(f"Invalid host value {value!r}.") from error
    return host


def parse_ca_certs(value: str | Sequence[str] | None) -> tuple[str, ...]:
    """Parse comma-separated CA certificate paths into an immutable sequence."""
    LOGGER.debug("Running parse_ca_certs")
    if value is None:
        return ()
    raw_paths = value.split(",") if isinstance(value, str) else value
    return tuple(path.strip() for path in raw_paths if path.strip())


def create_ssl_context(ca_certs: Sequence[str]) -> ssl.SSLContext | None:
    """Build a TLS context that trusts system roots and every configured CA file."""
    LOGGER.debug("Running create_ssl_context")
    if not ca_certs:
        return None

    ssl_context = ssl.create_default_context()
    for ca_cert in ca_certs:
        ca_cert_path = Path(ca_cert)
        if not ca_cert_path.is_file():
            raise ConfigurationError(
                f"CA_CERTS file does not exist or is not a file: {ca_cert_path}."
            )
        try:
            ssl_context.load_verify_locations(cafile=str(ca_cert_path))
        except (OSError, ssl.SSLError) as error:
            raise ConfigurationError(
                f"CA_CERTS file is not a valid CA certificate: {ca_cert_path}."
            ) from error
    return ssl_context


def get_elasticsearch_settings(config: Config) -> ElasticsearchSettings:
    """Build validated source-cluster settings from a parsed configuration map."""
    LOGGER.debug("Running get_elasticsearch_settings")
    username = config.get("elastic_username")
    password = config.get("elastic_password")
    if not username or not password:
        raise ConfigurationError(
            "Authentication is required. Set ELASTIC_USERNAME and "
            "ELASTIC_PASSWORD in .env or pass --username and --password."
        )
    return ElasticsearchSettings(
        host=normalize_http_host(str(config["elastic_host"])),
        port=str(config["es_port"]),
        username=str(username),
        password=str(password),
        ca_certs=parse_ca_certs(config.get("ca_certs")),
    )


def get_statistics_elasticsearch_settings(config: Config) -> ElasticsearchSettings:
    """Build validated settings for the cluster that stores statistics documents."""
    LOGGER.debug("Running get_statistics_elasticsearch_settings")
    username = config.get("indices_statistics_elastic_username") or config.get(
        "elastic_username"
    )
    password = config.get("indices_statistics_elastic_password") or config.get(
        "elastic_password"
    )
    if not username or not password:
        raise ConfigurationError(
            "Statistics storage authentication is required. Set "
            "INDICES_STATISTICS_ELASTIC_USERNAME and "
            "INDICES_STATISTICS_ELASTIC_PASSWORD."
        )
    return ElasticsearchSettings(
        host=normalize_http_host(
            str(
                config.get("indices_statistics_elastic_host")
                or config["elastic_host"]
            )
        ),
        port=str(config.get("indices_statistics_es_port") or config["es_port"]),
        username=str(username),
        password=str(password),
        ca_certs=parse_ca_certs(config.get("ca_certs")),
    )


def get_statistics_kibana_settings(config: Config) -> KibanaSettings | None:
    """Build optional Kibana settings for the statistics storage environment."""
    LOGGER.debug("Running get_statistics_kibana_settings")
    host = config.get("indices_statistics_kibana_host")
    port = config.get("indices_statistics_kibana_port")
    if host is None and port is None:
        return None
    if not host or not port:
        raise ConfigurationError(
            "Set both INDICES_STATISTICS_KIBANA_HOST and "
            "INDICES_STATISTICS_KIBANA_PORT when configuring Kibana."
        )
    return KibanaSettings(
        host=normalize_http_host(str(host)),
        port=str(port),
        ca_certs=parse_ca_certs(config.get("ca_certs")),
    )


def create_kibana_client(config: Config) -> KibanaClient:
    """Create the Kibana client configured for statistics dashboards."""
    LOGGER.debug("Running create_kibana_client")
    kibana_settings = get_statistics_kibana_settings(config)
    if kibana_settings is None:
        raise ConfigurationError(
            "Set INDICES_STATISTICS_KIBANA_HOST and "
            "INDICES_STATISTICS_KIBANA_PORT before running setup_kibana."
        )
    statistics_settings = get_statistics_elasticsearch_settings(config)
    return KibanaClient(kibana_settings, statistics_settings.basic_auth)


def create_elasticsearch_client(settings: ElasticsearchSettings):
    """Create a client with the connection settings shared by all scripts."""
    LOGGER.debug("Running create_elasticsearch_client")
    client_settings = {
        "verify_certs": True,
        "basic_auth": settings.basic_auth,
        "ssl_show_warn": False,
        "request_timeout": 55,
        "max_retries": 10,
        "retry_on_timeout": True,
        "retry_on_status": (502, 503, 504, 401, 403),
    }
    ssl_context = create_ssl_context(settings.ca_certs)
    if ssl_context is not None:
        client_settings["ssl_context"] = ssl_context
    return elasticsearch9.Elasticsearch(
        settings.url,
        **client_settings,
    )


def get_statistics_elasticsearch_client(collection_es_client, config: Config):
    """Return the client used to read and write statistics documents.

    The shared runner injects the storage client into the runtime map.  The
    fallback also supports callers that invoke a runner directly with a fully
    parsed configuration map, such as the e2e environment manager.
    """
    LOGGER.debug("Running get_statistics_elasticsearch_client")
    injected_client = config.get(STATISTICS_CLIENT_CONFIG_KEY)
    if injected_client is not None:
        return injected_client

    storage_fields = (
        "indices_statistics_elastic_host",
        "indices_statistics_elastic_username",
        "indices_statistics_elastic_password",
    )
    if all(config.get(field) for field in storage_fields):
        return create_elasticsearch_client(get_statistics_elasticsearch_settings(config))
    return collection_es_client


def get_cluster_uuid(es_client) -> str:
    """Return the non-empty cluster UUID reported by Elasticsearch."""
    LOGGER.debug("Running get_cluster_uuid")
    cluster_uuid = es_client.info().get("cluster_uuid")
    if not cluster_uuid:
        raise ConfigurationError("Elasticsearch did not return a cluster_uuid.")
    return str(cluster_uuid)


def get_log_level(config: Config) -> int:
    """Return the numeric logging level selected in a configuration map."""
    LOGGER.debug("Running get_log_level")
    log_level_name = str(config.get("log_level", "INFO")).upper()
    try:
        return LOG_LEVELS[log_level_name]
    except KeyError as error:
        valid_levels = ", ".join(LOG_LEVELS)
        raise ConfigurationError(
            f"LOG_LEVEL must be one of: {valid_levels}."
        ) from error


def index_document(
    es_client, target_index, statistics: BaseStatistics, doc_id=None, *, operation="index"
) -> None:
    """Stage a statistics model with the application version writing the document."""
    LOGGER.debug("Running index_document")
    document = statistics.to_document()
    document["statistics_version"] = get_application_version()
    queue_document(
        es_client, target_index, document, doc_id or statistics.document_id,
        operation=operation, replace=operation == "update",
    )


def bulk_index_documents(
    es_client, documents: Sequence[tuple[str, BaseStatistics]], *, operation="index"
) -> None:
    """Stage statistics writes, preserving each document's physical target index."""
    LOGGER.debug("Running bulk_index_documents")
    with bulk_write_session(es_client):
        for target_index, statistics in documents:
            index_document(es_client, target_index, statistics, operation=operation)


def update_last_seen_and_bulk_index(
    es_client, documents: Sequence[tuple[str, BaseStatistics]], *, operation="index"
) -> None:
    """Set ``last_seen`` and ``last_update`` for observed objects and bulk index them."""
    LOGGER.debug("Running update_last_seen_and_bulk_index")
    observed_at = datetime.now(UTC)
    documents = tuple(documents)
    for _target_index, statistics in documents:
        statistics.last_seen = observed_at
        statistics.last_update = observed_at
    bulk_index_documents(es_client, documents, operation=operation)


def index_run_log(es_client, target_index: str, run_log: RunLog, config=None) -> None:
    """Write one optional run-status document to its configured log index."""
    LOGGER.debug("Running index_run_log")
    if not es_client.indices.exists_alias(name=target_index):
        LOGGER.warning(
            "Skipping run log: write alias %s is not initialized. "
            "Run setup with an available alias name; an existing index must be "
            "migrated or a different log name configured.",
            target_index,
        )
        return
    with bulk_write_session(es_client, config):
        queue_document(
            es_client, target_index, run_log.to_document(), require_alias=True
        )


@cache
def get_application_version() -> str:
    """Read the application version declared in the project metadata."""
    LOGGER.debug("Running get_application_version")
    try:
        with PROJECT_FILE.open("rb") as project_file:
            project_metadata = tomllib.load(project_file)
        return str(project_metadata["project"]["version"])
    except (OSError, KeyError, tomllib.TOMLDecodeError) as error:
        raise ConfigurationError(
            f"Cannot read the application version from {PROJECT_FILE}."
        ) from error


def get_last_successful_run_version(es_client, log_index: str) -> str | None:
    """Return the version of the most recent non-error run, or a legacy baseline."""
    LOGGER.debug("Running get_last_successful_run_version")
    if not es_client.indices.exists(index=log_index):
        return None
    response = es_client.search(
        index=log_index,
        size=1,
        query={
            "bool": {
                "filter": [
                    {"terms": {"result": ["ok", "warning"]}},
                ]
            }
        },
        sort=[{"ended": {"order": "desc"}}],
    )
    hits = response.get("hits", {}).get("hits", [])
    if not hits:
        return None
    version = hits[0].get("_source", {}).get("statistics_version")
    # Run logs created before versioning identify a pre-upgrade baseline.
    return str(version) if version else "0.0.0"


def run_pending_upgrades(es_client, config: Config) -> None:
    """Apply schema upgrades, then any upgrades after the last successful run."""
    LOGGER.debug("Running run_pending_upgrades")
    current_version = get_application_version()
    current_key = version_key(current_version)
    versioned_upgrades = []
    for upgrade_version, upgrade_script in get_upgrade_scripts():
        upgrade_key = version_key(upgrade_version)
        if upgrade_key > current_key:
            continue
        if getattr(upgrade_script, "before_version_lookup", False):
            upgrade_script(es_client, config)
        else:
            versioned_upgrades.append((upgrade_key, upgrade_version, upgrade_script))

    log_index = config.get("indices_statistics_log")
    if not log_index:
        return

    previous_version = get_last_successful_run_version(es_client, str(log_index))
    if previous_version is None:
        LOGGER.info("No previous successful run was found; no upgrades are needed.")
        return

    previous_key = version_key(previous_version)
    if previous_key >= current_key:
        if previous_key > current_key:
            LOGGER.warning(
                "The last successful run used newer version %s than this application %s; "
                "upgrades are skipped.",
                previous_version,
                current_version,
            )
        return

    for upgrade_key, upgrade_version, upgrade_script in sorted(
        versioned_upgrades, key=lambda item: item[0]
    ):
        if previous_key < upgrade_key:
            LOGGER.info(
                "Running upgrade %s: %s",
                upgrade_version,
                upgrade_script.__name__,
            )
            upgrade_script(es_client, config)


def ensure_index_exists(es_client, index_name: str) -> bool:
    """Return whether an Elasticsearch index or alias exists, with setup guidance."""
    LOGGER.debug("Running ensure_index_exists")
    if es_client.indices.exists(index=index_name):
        return True

    LOGGER.error(
        "Required index or alias %s does not exist. Run 'setup' first.",
        index_name,
    )
    return False


def print_table(headers: Sequence[str], rows: Sequence[Sequence[str]]) -> None:
    """Print an aligned report, including a placeholder for an empty result."""
    if not rows:
        rows = [("(none)",) + ("",) * (len(headers) - 1)]
    widths = [
        max(len(header), max(len(row[column]) for row in rows))
        for column, header in enumerate(headers)
    ]
    border = "+-" + "-+-".join("-" * width for width in widths) + "-+"

    def print_row(values):
        print("| " + " | ".join(
            value.ljust(width) for value, width in zip(values, widths)
        ) + " |")

    print(border)
    print_row(headers)
    print(border)
    for row in rows:
        print_row(row)
    print(border)


def format_collection_for_report(collection):
    """Format index names from an Elasticsearch response or hit collection as lines."""
    LOGGER.debug("Running format_collection_for_report")
    hits = (
        collection.get("hits", {}).get("hits", [])
        if isinstance(collection, dict)
        else collection
    )
    return "".join(
        f"{IndexStatistics.from_source(item['_source']).index}\n" for item in hits
    )


def write_to_file(filename, text):
    """Append text to a report file."""
    LOGGER.debug("Running write_to_file")
    f = open(filename, "a")
    f.write(text)
    f.close()


def load_with_scroll(es_client, config, index_name: str | None = None):
    """Return this cluster's documents by scanning a statistics index."""
    LOGGER.debug("Running load_with_scroll")
    return list(
        scan(
            es_client,
            query={"query": {"term": {"cluster_uuid": config["cluster_uuid"]}}},
            index=index_name or config["indices_statistics_index_name"],
        )
    )


class RunWarningCapture(logging.Handler):
    """Collect warning and error messages emitted while one command is running."""

    def __init__(self) -> None:
        """Initialize the in-memory message collection."""
        LOGGER.debug("Running RunWarningCapture.__init__")
        super().__init__(level=logging.WARNING)
        self.messages: list[str] = []
        self.setFormatter(logging.Formatter("%(levelname)s: %(message)s"))

    def emit(self, record: logging.LogRecord) -> None:
        """Store a formatted warning or error record for the final run status."""
        LOGGER.debug("Running RunWarningCapture.emit")
        self.messages.append(self.format(record))


def run_statistics_script(
    run_method: RunMethod,
    config: Config,
    *,
    record_run: bool = False,
    run_upgrades: bool = False,
    module_name: str | None = None,
) -> None:
    """Run a statistics method with optional upgrades and persisted run status."""
    LOGGER.debug("Running run_statistics_script")
    logger = logging.getLogger(run_method.__module__)
    started = datetime.now(UTC)
    statistics_client = None
    caught_error: Exception | None = None
    root_logger = logging.getLogger()
    warning_capture: RunWarningCapture | None = None
    try:
        logging.basicConfig(format='%(asctime)s [%(levelname)s] %(message)s')
        root_logger.setLevel(get_log_level(config))
        if record_run and config.get("indices_statistics_log"):
            warning_capture = RunWarningCapture()
            root_logger.addHandler(warning_capture)
        logger.info("Method %s started", run_method.__name__)
        collection_settings = get_elasticsearch_settings(config)
        statistics_settings = get_statistics_elasticsearch_settings(config)
        kibana_settings = get_statistics_kibana_settings(config)
        collection_client = create_elasticsearch_client(collection_settings)
        statistics_client = create_elasticsearch_client(statistics_settings)
        runtime_config = dict(config)
        runtime_config[STATISTICS_CLIENT_CONFIG_KEY] = statistics_client
        if run_upgrades:
            run_pending_upgrades(statistics_client, runtime_config)
        logger.info(
            "Collection environment: %s:%s",
            collection_settings.host,
            collection_settings.port,
        )
        logger.info(
            "Statistics storage environment: %s:%s",
            statistics_settings.host,
            statistics_settings.port,
        )
        if kibana_settings is not None:
            if kibana_settings.host.startswith("https://"):
                create_ssl_context(kibana_settings.ca_certs)
            logger.info("Statistics Kibana environment: %s", kibana_settings.url)
        run_method(collection_client, runtime_config)
    except ConfigurationError as error:
        caught_error = error
        logger.error("Configuration error: %s", error)
        raise
    except exceptions.NotFoundError as error:
        caught_error = error
        logger.error("Exception NotFoundError occurred: %s", error)
        traceback.print_exc()
        raise
    except Exception as error:
        caught_error = error
        logger.error("Exception occurred: %s, %s", error, type(error))
        traceback.print_exc()
        raise
    finally:
        if warning_capture is not None:
            root_logger.removeHandler(warning_capture)
        log_index = config.get("indices_statistics_log")
        if record_run and statistics_client is not None and log_index:
            result = "error" if caught_error is not None else "ok"
            result_detail = str(caught_error) if caught_error is not None else None
            if caught_error is None and warning_capture and warning_capture.messages:
                result = "warning"
                result_detail = "\n".join(
                    dict.fromkeys(warning_capture.messages)
                )
            try:
                index_run_log(
                    statistics_client,
                    str(log_index),
                    RunLog(
                        timestamp=started,
                        started=started,
                        ended=datetime.now(UTC),
                        module=module_name or run_method.__module__,
                        statistics_version=get_application_version(),
                        result=result,
                        result_detail=result_detail,
                    ),
                    config,
                )
            except Exception:
                logger.exception("Unable to write run log to %s", log_index)
        logger.debug("Method %s has reached its finalization step", run_method.__name__)

    logger.info("Method %s ended", run_method.__name__)
