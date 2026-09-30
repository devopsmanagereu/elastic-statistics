"""Shared connection setup and runtime support for statistics scripts."""

from collections.abc import Callable, Mapping, Sequence
from base64 import b64encode
from dataclasses import dataclass
import json
import logging
from pathlib import Path
import ssl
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

from BaseStatistics import BaseStatistics
from IndexStatistics import IndexStatistics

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
        return f"{self.host}:{self.port}"

    @property
    def basic_auth(self) -> tuple[str, str]:
        """Return the credentials in the format required by the Elasticsearch client."""
        return self.username, self.password


class ConfigurationError(ValueError):
    """Raised when required runtime configuration is missing."""


class KibanaRequestError(RuntimeError):
    """Raised when Kibana rejects or cannot receive an API request."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        """Initialize the error with an optional HTTP status code."""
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
        """Return the configured HTTP(S) Kibana endpoint."""
        return f"{self.host}:{self.port}"


class KibanaClient:
    """Make authenticated JSON requests to the public Kibana HTTP API."""

    def __init__(
        self,
        settings: KibanaSettings,
        basic_auth: tuple[str, str],
    ) -> None:
        """Initialize a client with TLS verification and basic authentication."""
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

    def import_saved_objects(self, asset_name: str, asset_contents: bytes) -> dict[str, Any]:
        """Import one NDJSON saved-object archive and overwrite matching objects."""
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
            "/api/saved_objects/_import?overwrite=true",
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

    def _request(
        self,
        method: str,
        path: str,
        payload: bytes | None = None,
        content_type: str | None = None,
    ) -> bytes:
        """Perform one request and return its raw response body."""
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
    """Validate and normalize an HTTP(S) host value without a port or path."""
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
        or parsed_host.path
        or parsed_host.query
        or parsed_host.fragment
    ):
        raise ConfigurationError(
            "Host values may contain only the HTTP(S) scheme and hostname; "
            "configure the port separately."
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
    if value is None:
        return ()
    raw_paths = value.split(",") if isinstance(value, str) else value
    return tuple(path.strip() for path in raw_paths if path.strip())


def create_ssl_context(ca_certs: Sequence[str]) -> ssl.SSLContext | None:
    """Build a TLS context that trusts system roots and every configured CA file."""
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
    cluster_uuid = es_client.info().get("cluster_uuid")
    if not cluster_uuid:
        raise ConfigurationError("Elasticsearch did not return a cluster_uuid.")
    return str(cluster_uuid)


def get_log_level(config: Config) -> int:
    """Return the numeric logging level selected in a configuration map."""
    log_level_name = str(config.get("log_level", "INFO")).upper()
    try:
        return LOG_LEVELS[log_level_name]
    except KeyError as error:
        valid_levels = ", ".join(LOG_LEVELS)
        raise ConfigurationError(
            f"LOG_LEVEL must be one of: {valid_levels}."
        ) from error


def index_document(es_client, target_index, statistics: BaseStatistics, doc_id=None):
    """Index any shared statistics model as an Elasticsearch document."""
    es_client.index(
        index=target_index,
        document=statistics.to_document(),
        id=doc_id or statistics.document_id,
    )


def ensure_index_exists(es_client, index_name: str) -> bool:
    """Return whether an Elasticsearch index or alias exists, with setup guidance."""
    if es_client.indices.exists(index=index_name):
        return True

    logging.getLogger(__name__).error(
        "Required index or alias %s does not exist. Run 'setup' first.",
        index_name,
    )
    return False


def format_collection_for_report(collection):
    """Format index names from an Elasticsearch response or hit collection as lines."""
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
    f = open(filename, "a")
    f.write(text)
    f.close()


def load_with_scroll(es_client, config):
    """Return this cluster's statistics documents by scanning the statistics index."""
    return list(
        scan(
            es_client,
            query={"query": {"term": {"cluster_uuid": config["cluster_uuid"]}}},
            index=config["indices_statistics_index_name"],
        )
    )


def run_statistics_script(run_method: RunMethod, config: Config) -> None:
    """Run a statistics method with its parsed configuration map."""
    logger = logging.getLogger(run_method.__module__)
    try:
        logging.basicConfig(format='%(asctime)s [%(levelname)s] %(message)s')
        logging.getLogger().setLevel(get_log_level(config))
        logger.info("Method %s started", run_method.__name__)
        collection_settings = get_elasticsearch_settings(config)
        statistics_settings = get_statistics_elasticsearch_settings(config)
        kibana_settings = get_statistics_kibana_settings(config)
        collection_client = create_elasticsearch_client(collection_settings)
        statistics_client = create_elasticsearch_client(statistics_settings)
        runtime_config = dict(config)
        runtime_config[STATISTICS_CLIENT_CONFIG_KEY] = statistics_client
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
        logger.error("Configuration error: %s", error)
        raise
    except exceptions.NotFoundError as error:
        logger.error("Exception NotFoundError occurred: %s", error)
        traceback.print_exc()
        raise
    except Exception as error:
        logger.error("Exception occurred: %s, %s", error, type(error))
        traceback.print_exc()
        raise
    finally:
        logger.debug("Method %s has reached its finalization step", run_method.__name__)

    logger.info("Method %s ended", run_method.__name__)
