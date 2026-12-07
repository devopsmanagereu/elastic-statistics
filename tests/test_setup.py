"""Shared fixtures, resource tracking, and runners for end-to-end tests."""

from collections.abc import Collection
from collections.abc import Mapping
import json
import logging
from pathlib import Path

import pytest
from elasticsearch9 import exceptions

from arg_parser import ArgParser
from common import (
    ConfigurationError,
    create_elasticsearch_client,
    get_elasticsearch_settings,
)
from setup import setup_elasticsearch


RESOURCE_CATALOG_PATH = Path(__file__).parent / "e2e_tests" / ".created_resources.json"
E2E_DOTENV_PATH = RESOURCE_CATALOG_PATH.parent / ".env"
RESOURCE_TYPES = (
    "indices",
    "index_templates",
    "ilm_policies",
    "slm_policies",
    "snapshot_repositories",
    "snapshots",
)
CREATED_RESOURCES: dict[str, dict[str, set[str]]] = {}
RESOURCE_CLUSTER_UUID: str | None = None
LOGGER = logging.getLogger(__name__)


def get_e2e_config(profile: str, argv: list[str] | None = None) -> dict:
    """Load an e2e configuration from the environment beside its Compose file."""
    return ArgParser(
        profile,
        argv=argv or [],
        dotenv_path=E2E_DOTENV_PATH,
    ).get_config()


def _empty_resource_groups() -> dict[str, set[str]]:
    """Create the empty resource groups stored for one e2e scenario."""
    return {resource_type: set() for resource_type in RESOURCE_TYPES}


def _load_created_resources() -> None:
    """Load the on-disk registry so standalone e2e runs share their state."""
    global RESOURCE_CLUSTER_UUID
    CREATED_RESOURCES.clear()
    RESOURCE_CLUSTER_UUID = None
    if not RESOURCE_CATALOG_PATH.exists():
        return

    persisted_resources = json.loads(RESOURCE_CATALOG_PATH.read_text())
    if "cluster_uuid" in persisted_resources and "resources" in persisted_resources:
        RESOURCE_CLUSTER_UUID = persisted_resources["cluster_uuid"]
        persisted_resources = persisted_resources["resources"]
    for origin_test, resources in persisted_resources.items():
        resource_groups = _empty_resource_groups()
        for resource_type, names in resources.items():
            resource_groups[resource_type].update(names)
        CREATED_RESOURCES[origin_test] = resource_groups


def _save_created_resources() -> None:
    """Persist the registry for e2e scenarios launched in later processes."""
    RESOURCE_CATALOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    serialized_resources = {
        origin_test: {
            resource_type: sorted(names)
            for resource_type, names in resources.items()
            if names
        }
        for origin_test, resources in CREATED_RESOURCES.items()
    }
    RESOURCE_CATALOG_PATH.write_text(
        json.dumps(
            {"cluster_uuid": RESOURCE_CLUSTER_UUID, "resources": serialized_resources},
            indent=2,
            sort_keys=True,
        ) + "\n"
    )


def initialize_resource_registry(cluster_uuid: str) -> None:
    """Keep prerequisites only when they were recorded for this exact cluster."""
    global RESOURCE_CLUSTER_UUID
    if not cluster_uuid:
        raise ConfigurationError("Elasticsearch did not return a cluster_uuid.")
    _load_created_resources()
    if RESOURCE_CLUSTER_UUID == cluster_uuid:
        return
    if CREATED_RESOURCES:
        LOGGER.warning(
            "Discarding the local e2e resource registry for cluster %s; "
            "the current cluster is %s. Elasticsearch resources are unchanged.",
            RESOURCE_CLUSTER_UUID or "unknown (legacy registry)",
            cluster_uuid,
        )
    CREATED_RESOURCES.clear()
    RESOURCE_CLUSTER_UUID = cluster_uuid
    _save_created_resources()


def register_resources(
    origin_test: str,
    resources: Mapping[str, Collection[str]],
) -> None:
    """Record resources created by one test using ``{resource_type: names}``."""
    _load_created_resources()
    unsupported_types = set(resources).difference(RESOURCE_TYPES)
    if unsupported_types:
        unsupported = ", ".join(sorted(unsupported_types))
        raise ValueError(f"Unsupported e2e resource types: {unsupported}.")

    resource_groups = CREATED_RESOURCES.setdefault(
        origin_test,
        _empty_resource_groups(),
    )
    for resource_type, names in resources.items():
        resource_groups[resource_type].update(names)
    _save_created_resources()


def resource_exists(get_resource) -> bool:
    """Return whether an Elasticsearch resource exists without raising for 404."""
    try:
        get_resource()
    except exceptions.NotFoundError:
        return False
    return True


def require_resources(es_client, origin_test: str) -> dict[str, set[str]]:
    """Return and validate all resources registered by a prerequisite e2e test."""
    _load_created_resources()
    resources = CREATED_RESOURCES.get(origin_test)
    if resources is None:
        pytest.fail(
            f"Required resources from {origin_test} are not registered. "
            f"Run {origin_test} first."
        )

    missing_resources = []
    for name in resources["indices"]:
        if not es_client.indices.exists(index=name):
            missing_resources.append(f"indices:{name}")
    for name in resources["index_templates"]:
        if not es_client.indices.exists_index_template(name=name):
            missing_resources.append(f"index_templates:{name}")
    for name in resources["ilm_policies"]:
        if not resource_exists(lambda: es_client.ilm.get_lifecycle(name=name)):
            missing_resources.append(f"ilm_policies:{name}")
    for policy_id in resources["slm_policies"]:
        if not resource_exists(
            lambda: es_client.slm.get_lifecycle(policy_id=policy_id)
        ):
            missing_resources.append(f"slm_policies:{policy_id}")
    for name in resources["snapshot_repositories"]:
        if not resource_exists(
            lambda: es_client.snapshot.get_repository(name=name)
        ):
            missing_resources.append(f"snapshot_repositories:{name}")
    for snapshot_reference in resources["snapshots"]:
        repository_name, snapshot_name = snapshot_reference.split("#", maxsplit=1)
        if not resource_exists(
            lambda: es_client.snapshot.get(
                repository=repository_name,
                snapshot=snapshot_name,
            )
        ):
            missing_resources.append(f"snapshots:{snapshot_reference}")

    if missing_resources:
        pytest.fail(
            f"Resources from {origin_test} are missing: "
            + ", ".join(sorted(missing_resources))
        )
    return resources


def clean_up(es_client, origin_test: str | None = None) -> None:
    """Delete registered resources for one scenario or every registered scenario."""
    _load_created_resources()
    origin_tests = [origin_test] if origin_test else list(CREATED_RESOURCES)
    delete_operations = {
        "indices": lambda name: es_client.indices.delete(
            index=name,
            ignore_unavailable=True,
        ),
        "index_templates": lambda name: es_client.indices.delete_index_template(
            name=name,
        ),
        "ilm_policies": lambda name: es_client.ilm.delete_lifecycle(name=name),
        "slm_policies": lambda policy_id: es_client.slm.delete_lifecycle(
            policy_id=policy_id,
        ),
        "snapshots": lambda reference: es_client.snapshot.delete(
            repository=reference.split("#", maxsplit=1)[0],
            snapshot=reference.split("#", maxsplit=1)[1],
            wait_for_completion=True,
        ),
        "snapshot_repositories": lambda name: es_client.snapshot.delete_repository(
            name=name,
        ),
    }
    failures = []

    for registered_test in origin_tests:
        resources = CREATED_RESOURCES.get(registered_test)
        if resources is None:
            continue
        for resource_type, delete_resource in delete_operations.items():
            for name in tuple(resources[resource_type]):
                try:
                    delete_resource(name)
                except exceptions.NotFoundError:
                    pass
                except Exception as error:
                    failures.append(
                        f"{registered_test}:{resource_type}:{name} ({error})"
                    )
                    continue
                resources[resource_type].remove(name)
        if not any(resources.values()):
            del CREATED_RESOURCES[registered_test]

    _save_created_resources()
    if failures:
        raise AssertionError("Unable to clean up e2e resources: " + "; ".join(failures))


def run_e2e_test_file(test_file: Path) -> int:
    """Run the single end-to-end scenario contained in one test file."""
    resolved_test_file = test_file.resolve()
    return pytest.main(
        [
            "--log-cli-level=INFO",
            str(resolved_test_file),
        ]
    )


@pytest.fixture(scope="session")
def es_client():
    """Return a verified local client, or skip e2e tests when it is unavailable."""
    try:
        config = get_e2e_config(ArgParser.INDICES_STATISTICS)
        client = create_elasticsearch_client(get_elasticsearch_settings(config))
        info = client.options(
            request_timeout=5,
            max_retries=0,
            retry_on_timeout=False,
        ).info()
    except (ConfigurationError, exceptions.ConnectionError) as error:
        pytest.skip(f"Elasticsearch is required for e2e tests: {error}")
    initialize_resource_registry(info.get("cluster_uuid"))
    return client
