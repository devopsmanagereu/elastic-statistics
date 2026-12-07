"""Keep e2e prerequisite metadata isolated across recreated clusters."""

import json

import pytest

import test_setup as resources


pytestmark = pytest.mark.unit


@pytest.fixture(autouse=True)
def isolated_registry(monkeypatch, tmp_path):
    monkeypatch.setattr(resources, "RESOURCE_CATALOG_PATH", tmp_path / "resources.json")
    monkeypatch.setattr(resources, "CREATED_RESOURCES", {})
    monkeypatch.setattr(resources, "RESOURCE_CLUSTER_UUID", None)


def test_new_cluster_discards_old_snapshot_references_before_first_scenario():
    resources.initialize_resource_registry("old-cluster")
    resources.register_resources("multiple-indices", {"snapshots": ("data#old-snapshot",)})

    resources.initialize_resource_registry("fresh-cluster")
    resources.register_resources("multiple-indices", {"snapshots": ("data#new-snapshot",)})

    class SnapshotClient:
        def __init__(self):
            self.snapshot = self
            self.requested = []

        def get(self, *, repository, snapshot):
            self.requested.append((repository, snapshot))
            assert snapshot == "new-snapshot", "A first run must not require old-cluster snapshots"
            return {}

    client = SnapshotClient()
    current = resources.require_resources(client, "multiple-indices")
    assert current["snapshots"] == {"data#new-snapshot"}
    assert client.requested == [("data", "new-snapshot")]
    assert json.loads(resources.RESOURCE_CATALOG_PATH.read_text())["cluster_uuid"] == "fresh-cluster"


def test_same_cluster_preserves_prerequisites_between_processes():
    resources.initialize_resource_registry("same-cluster")
    resources.register_resources("first-scenario", {"indices": ("e2e-first",)})
    resources.CREATED_RESOURCES.clear()
    resources.RESOURCE_CLUSTER_UUID = None

    resources.initialize_resource_registry("same-cluster")
    resources.register_resources("second-scenario", {"snapshots": ("data#new-snapshot",)})

    assert resources.CREATED_RESOURCES["first-scenario"]["indices"] == {"e2e-first"}
    assert resources.CREATED_RESOURCES["second-scenario"]["snapshots"] == {"data#new-snapshot"}


def test_legacy_registry_is_invalidated_when_its_cluster_cannot_be_verified(caplog):
    resources.RESOURCE_CATALOG_PATH.write_text(json.dumps({
        "multiple-indices": {"snapshots": ["data#deleted-snapshot"]},
    }))

    resources.initialize_resource_registry("current-cluster")

    assert resources.CREATED_RESOURCES == {}
    assert "legacy registry" in caplog.text
    saved = json.loads(resources.RESOURCE_CATALOG_PATH.read_text())
    assert saved == {"cluster_uuid": "current-cluster", "resources": {}}


def test_removed_registry_cannot_leave_prerequisites_cached_in_memory():
    resources.initialize_resource_registry("cluster")
    resources.register_resources("scenario", {"indices": ("e2e-first",)})
    resources.RESOURCE_CATALOG_PATH.unlink()

    resources._load_created_resources()

    assert resources.CREATED_RESOURCES == {}
    assert resources.RESOURCE_CLUSTER_UUID is None


def test_current_cluster_still_rejects_a_missing_required_snapshot(monkeypatch):
    resources.initialize_resource_registry("current-cluster")
    resources.register_resources("scenario", {"snapshots": ("data#missing-snapshot",)})
    monkeypatch.setattr(resources, "resource_exists", lambda get_resource: False)

    with pytest.raises(pytest.fail.Exception, match="snapshots:data#missing-snapshot"):
        resources.require_resources(object(), "scenario")
