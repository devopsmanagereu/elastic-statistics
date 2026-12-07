"""Recording clients and isolated file storage for bulk-writing tests."""

import json

import pytest

import bulk_writer


def decode_bulk(operations):
    """Decode the actual NDJSON request bytes received by a test client."""
    assert isinstance(operations, bytes)
    assert operations.endswith(b"\n")
    return [json.loads(line) for line in operations.splitlines()]


class BulkRecordingClient:
    """Expose bulk requests through existing document assertions in tests."""

    def bulk(self, *, operations):
        lines = decode_bulk(operations)
        items = []
        for metadata, payload in zip(lines[::2], lines[1::2]):
            action, target = next(iter(metadata.items()))
            document = (
                payload["script"]["params"]["document"]
                if "script" in payload else payload.get("doc", payload)
            )
            request = {"index": target["_index"], "document": document}
            if "_id" in target:
                request["id"] = target["_id"]
            self.index(**request)
            items.append({action: {"status": 200}})
        return {"errors": False, "items": items}


@pytest.fixture(autouse=True)
def isolated_bulk_directory(monkeypatch, tmp_path):
    """Keep test requests and failed responses outside the working directory."""
    monkeypatch.setattr(bulk_writer, "BULK_DIRECTORY", tmp_path / "bulk")
