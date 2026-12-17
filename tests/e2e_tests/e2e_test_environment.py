"""Manage the local Docker services required by end-to-end tests."""

import argparse
import logging
import os
from pathlib import Path
import subprocess
import sys

from dotenv import dotenv_values

if __package__:
    from . import certs
else:
    import certs


E2E_TESTS_DIRECTORY = Path(__file__).resolve().parent
TESTS_DIRECTORY = E2E_TESTS_DIRECTORY.parent
CREATED_RESOURCES_PATH = E2E_TESTS_DIRECTORY / ".created_resources.json"
PROJECT_DIRECTORY = E2E_TESTS_DIRECTORY.parent.parent
SOURCE_DIRECTORY = PROJECT_DIRECTORY / "src"
E2E_DOTENV_PATH = E2E_TESTS_DIRECTORY / ".env"
SETUP_SCRIPT_PATH = SOURCE_DIRECTORY / "setup.py"
LOGGER = logging.getLogger(__name__)

if str(SOURCE_DIRECTORY) not in sys.path:
    sys.path.insert(0, str(SOURCE_DIRECTORY))

from arg_parser import ArgParser
from common import ConfigurationError
from common import create_elasticsearch_client
from common import create_ssl_context
from common import get_elasticsearch_settings
from common import parse_ca_certs


def parse_arguments() -> argparse.Namespace:
    """Return the requested environment-management command."""
    parser = argparse.ArgumentParser(
        description="Start or remove the Docker environment for e2e tests."
    )
    parser.add_argument(
        "command",
        nargs="?",
        choices=("init", "setup", "teardown"),
        help=(
            "init prepares TLS certificates and starts services; setup creates e2e Elasticsearch resources; "
            "teardown stops services and deletes volumes."
        ),
    )
    arguments = parser.parse_args()
    if arguments.command is None:
        parser.print_help()
    return arguments


def create_s3_repository(es_client, config) -> None:
    """Create every configured MinIO-backed repository for the e2e environment."""
    for repository_name in config["s3_repository_name"]:
        es_client.snapshot.create_repository(
            name=repository_name,
            body={
                "type": "s3",
                "settings": {
                    "bucket": repository_name,
                    "endpoint": config["s3_repository_endpoint"],
                    "path_style_access": "true",
                },
            },
        )
        LOGGER.info("Created or updated e2e S3 repository %s", repository_name)


def validate_e2e_setup_configuration(config) -> None:
    """Validate local TLS prerequisites before changing Elasticsearch resources."""
    ca_certs = config["ca_certs"]
    if not ca_certs:
        return

    # Build the context before making any Elasticsearch or repository changes. This
    # opens every configured certificate file and rejects unreadable or invalid CAs.
    create_ssl_context(ca_certs)


def run_setup_script() -> None:
    """Run the application setup script with variables from the e2e ``.env`` file."""
    dotenv_values_map = dotenv_values(E2E_DOTENV_PATH)
    e2e_environment = {
        key: value for key, value in dotenv_values_map.items() if value is not None
    }
    # The child already receives the selected e2e environment. Loading src/.env
    # again would silently mix in unrelated local policies and asset settings.
    e2e_environment["PYTHON_DOTENV_DISABLED"] = "1"
    if e2e_environment.get("CA_CERTS"):
        e2e_environment["CA_CERTS"] = ",".join(
            str((E2E_DOTENV_PATH.parent / path).resolve())
            if not Path(path).is_absolute() else path
            for path in parse_ca_certs(e2e_environment["CA_CERTS"])
        )
    subprocess.run(
        [sys.executable, str(SETUP_SCRIPT_PATH)],
        cwd=TESTS_DIRECTORY,
        env=os.environ | e2e_environment,
        check=True,
    )


def setup_e2e_resources() -> None:
    """Create all e2e resources defined by the e2e ``.env`` configuration."""
    if not E2E_DOTENV_PATH.is_file():
        raise FileNotFoundError(
            f"E2E environment file is missing or is not a file: {E2E_DOTENV_PATH}."
        )

    config = ArgParser(
        ArgParser.INDICES_STATISTICS,
        argv=["--modules", "snapshot_statistics"],
        dotenv_path=E2E_DOTENV_PATH,
    ).get_config()
    validate_e2e_setup_configuration(config)
    run_setup_script()
    es_client = create_elasticsearch_client(get_elasticsearch_settings(config))
    create_s3_repository(es_client, config)


def main() -> int:
    """Execute the selected Docker Compose command."""
    arguments = parse_arguments()
    if arguments.command is None:
        return 0

    try:
        if arguments.command == "setup":
            setup_e2e_resources()
            return 0

        if arguments.command == "init":
            certs_dir = E2E_TESTS_DIRECTORY / "certs"
            if not all((certs_dir / path).is_file() for path in certs.FILES):
                certs.generate_certificates(certs_dir)
            compose_command = ["docker", "compose", "up", "-d"]
        else:
            compose_command = ["docker", "compose", "down", "-v"]
        subprocess.run(compose_command, cwd=E2E_TESTS_DIRECTORY, check=True)
        if arguments.command == "teardown":
            CREATED_RESOURCES_PATH.unlink(missing_ok=True)
            print("Removed the e2e created-resources registry.")
    except Exception:
        LOGGER.exception("E2E environment command %r failed.", arguments.command)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
