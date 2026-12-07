"""Verify staging boundaries, response validation, and artifact retention."""

import json

import pytest
from elastic_transport import ObjectApiResponse, ApiResponseMeta, HttpHeaders, NodeConfig
from elasticsearch9 import Elasticsearch

import bulk_writer
from bulk_writer import BulkWriter, bulk_write_session, queue_document
from bulk_test_support import decode_bulk, isolated_bulk_directory


pytestmark = pytest.mark.unit


def successful_response(operations):
    return {
        "errors": False,
        "items": [{next(iter(item)): {"status": 200}} for item in decode_bulk(operations)[::2]],
    }


@pytest.mark.parametrize("count, sizes", [(0, []), (1000, [1000]), (1001, [1000, 1]), (2001, [1000, 1000, 1])])
def test_all_files_are_prepared_before_first_request(tmp_path, count, sizes):
    requests = []
    writer = None

    class Client:
        def bulk(self, *, operations):
            assert len(list(writer.directory.glob("*.ndjson"))) == len(sizes)
            requests.append(decode_bulk(operations))
            return successful_response(operations)

    writer = BulkWriter(Client(), log_level="DEBUG", directory=tmp_path)
    for number in range(count):
        writer.add("index" if number % 2 == 0 else "update", "statistics", {"n": number}, str(number))
    assert requests == []
    assert [path.name for path in writer.files] == [f"bulk-{n:03d}.ndjson" for n in range(1, len(sizes) + 1)]

    writer.submit()

    assert [len(lines) // 2 for lines in requests] == sizes
    assert [next(iter(metadata.values()))["_id"] for lines in requests for metadata in lines[::2]] == [str(n) for n in range(count)]
    for path in writer.files:
        assert path.read_bytes().endswith(b"\n")
        assert json.loads(path.with_name(f"{path.stem}-result.json").read_text())["errors"] is False
    if count == 0:
        assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("level, retained", [("DEBUG", True), ("debug", True), ("INFO", False), ("WARNING", False)])
def test_successful_file_pair_cleanup(tmp_path, level, retained, caplog):
    class Client:
        def bulk(self, *, operations):
            return successful_response(operations)

    writer = BulkWriter(Client(), log_level=level, directory=tmp_path)
    writer.add("index", "statistics", {"message": "příliš\nžluťoučký"}, "one")
    with caplog.at_level("INFO"):
        writer.submit()
    assert "1 operations completed without errors" in caplog.text
    assert writer.files[0].exists() is retained
    assert writer.files[0].with_name("bulk-001-result.json").exists() is retained


@pytest.mark.parametrize("failure_kind", ["item", "transport", "http", "invalid"])
def test_failed_batch_is_retained_and_later_batches_still_run(tmp_path, caplog, failure_kind):
    requests = []
    failure_response = {"errors": False, "items": [{"update": {"status": 409, "error": {"reason": "conflict"}}}]}

    class HttpFailure(Exception):
        body = {"error": {"reason": "forbidden"}, "status": 403}

    class Client:
        def bulk(self, *, operations):
            requests.append(operations)
            if len(requests) == 1:
                if failure_kind == "transport":
                    raise ConnectionError("connection lost")
                if failure_kind == "http":
                    raise HttpFailure("forbidden")
                if failure_kind == "invalid":
                    return None
                return failure_response
            return successful_response(operations)

    writer = BulkWriter(Client(), directory=tmp_path)
    for n in range(1001):
        writer.add("index", "statistics", {"n": n}, str(n))
    with pytest.raises(RuntimeError, match="bulk-001.ndjson"):
        writer.submit()
    assert len(requests) == 2
    assert writer.files[0].exists()
    result_path = writer.files[0].with_name("bulk-001-result.json")
    result = json.loads(result_path.read_text())
    if failure_kind == "item":
        assert result == failure_response
        assert "conflict" in caplog.text
    if failure_kind == "http":
        assert result["response"] == HttpFailure.body
    assert "ERROR" in caplog.text
    assert not writer.files[1].exists()
    assert not writer.files[1].with_name("bulk-002-result.json").exists()


@pytest.mark.parametrize("response", [
    {}, [], {"errors": False, "items": []},
    {"errors": False, "items": [None]},
    {"errors": False, "items": [{"index": None}]},
    {"errors": False, "items": [{"index": {}}]},
    {"errors": False, "items": [{"index": {"status": "200"}}]},
    {"errors": True, "items": [{"index": {"status": 200}}]},
    {"items": [{"index": {"status": 200}}]},
])
def test_malformed_responses_cannot_trigger_cleanup(tmp_path, response):
    class Client:
        def bulk(self, *, operations):
            return response

    writer = BulkWriter(Client(), directory=tmp_path)
    writer.add("index", "statistics", {"value": 1})
    with pytest.raises(RuntimeError):
        writer.submit()
    assert writer.files[0].exists()
    assert writer.files[0].with_name("bulk-001-result.json").exists()


def test_sessions_share_queue_and_preserve_previous_runs():
    requests = []

    class Client:
        def bulk(self, *, operations):
            requests.append(operations)
            return successful_response(operations)

    client = Client()
    for _ in range(2):
        with bulk_write_session(client, {"log_level": "DEBUG"}) as writer:
            queue_document(client, "statistics", {"value": 1}, "one")
            with bulk_write_session(client) as nested:
                assert writer is nested
                queue_document(client, "statistics", {"value": 2}, "two", operation="update")
            assert len(requests) == _
    assert len(requests) == 2
    directories = list(bulk_writer.BULK_DIRECTORY.iterdir())
    assert len(directories) == 2
    assert all((directory / "bulk-001-result.json").exists() for directory in directories)


def test_collection_failure_keeps_prepared_files_without_submitting():
    class Client:
        def bulk(self, **kwargs):
            pytest.fail("An interrupted collection must not submit writes")

    with pytest.raises(ValueError, match="collection failed"):
        with bulk_write_session(Client()) as writer:
            writer.add("index", "statistics", {"value": 1})
            raise ValueError("collection failed")
    assert writer.files[0].exists()
    assert not writer.files[0].with_name("bulk-001-result.json").exists()


def test_client_sends_file_bytes_as_ndjson(monkeypatch, tmp_path):
    client = Elasticsearch("http://localhost:9200")
    captured = []

    def perform_request(method, target, *, body, headers, **kwargs):
        captured.append((method, target, body, headers))
        return ObjectApiResponse(
            successful_response(body),
            ApiResponseMeta(200, "1.1", HttpHeaders(), 0, NodeConfig("http", "localhost", 9200)),
        )

    monkeypatch.setattr(client, "perform_request", perform_request)
    writer = BulkWriter(client, log_level="DEBUG", directory=tmp_path)
    writer.add("update", "statistics-000001", {"state": "active"}, "one")
    writer.submit()
    _, target, body, headers = captured[0]
    assert target == "/_bulk"
    assert body == writer.files[0].read_bytes()
    assert headers["content-type"] == "application/x-ndjson"
    assert decode_bulk(body) == [
        {"update": {"_index": "statistics-000001", "_id": "one"}},
        {"doc": {"state": "active"}},
    ]
    client.close()
