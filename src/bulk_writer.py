"""Stage Elasticsearch writes on disk before submitting bounded bulk requests."""

from collections.abc import Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime
import json
import logging
from pathlib import Path
from tempfile import mkdtemp


LOGGER = logging.getLogger(__name__)
BULK_DIRECTORY = Path("bulk")
MAX_OPERATIONS = 1000
_ACTIVE_WRITER = ContextVar("bulk_writer", default=None)


def bulk_response_errors(response, expected_operations: int) -> list[str]:
    """Check every item, including malformed or incomplete responses."""
    LOGGER.debug("Running bulk_response_errors")
    if not isinstance(response, Mapping):
        return ["Invalid bulk response: expected a JSON object"]
    items = response.get("items")
    if not isinstance(items, list):
        return ["Invalid bulk response: missing items array"]
    failures = []
    if len(items) != expected_operations:
        failures.append(f"Expected {expected_operations} results, received {len(items)}")
    for position, item in enumerate(items, start=1):
        if not isinstance(item, Mapping) or len(item) != 1:
            failures.append(f"Item {position}: invalid bulk item response")
            continue
        operation, result = next(iter(item.items()))
        if not isinstance(result, Mapping):
            failures.append(f"Item {position}: invalid {operation} result")
            continue
        status = result.get("status")
        if not isinstance(status, int) or not 200 <= status < 300 or result.get("error"):
            failures.append(
                f"{operation} {result.get('_index', '?')}/{result.get('_id', '?')} "
                f"({status}): {result.get('error', 'invalid or unsuccessful status')}"
            )
    if response.get("errors") and not failures:
        failures.append("Elasticsearch reported an unspecified bulk error")
    if response.get("errors") is not False and not failures:
        failures.append("Invalid bulk response: missing errors=false")
    return failures


class BulkWriter:
    """Create files of at most 1000 operations and submit them after collection."""

    def __init__(self, es_client, *, log_level="INFO", directory=None):
        LOGGER.debug("Running BulkWriter.__init__")
        self.es_client = es_client
        self.keep_successful_files = str(log_level).upper() == "DEBUG"
        self.root = Path(directory) if directory is not None else BULK_DIRECTORY
        self.directory = None
        self.files = []
        self.operation_count = 0

    def add(
        self, operation, target_index, document, document_id=None, *,
        replace=False, require_alias=False, if_seq_no=None, if_primary_term=None,
    ):
        """Append one complete create, index or update operation without sending it."""
        LOGGER.debug("Running BulkWriter.add")
        if operation not in {"create", "index", "update"}:
            raise ValueError(f"Unsupported bulk operation: {operation}")
        if operation == "update" and document_id is None:
            raise ValueError("Bulk updates require a document ID")
        metadata = {"_index": target_index}
        if require_alias:
            metadata["require_alias"] = True
        if document_id is not None:
            metadata["_id"] = document_id
        if if_seq_no is not None or if_primary_term is not None:
            if if_seq_no is None or if_primary_term is None:
                raise ValueError("Conditional writes require both if_seq_no and if_primary_term")
            metadata.update(if_seq_no=if_seq_no, if_primary_term=if_primary_term)
        payload = {"doc": document} if operation == "update" else document
        if operation == "update" and replace:
            # Statistics are complete models. Replacing the source also removes
            # obsolete fields and optional metadata that disappeared this run.
            payload = {"script": {
                "lang": "painless",
                "source": "ctx._source = params.document",
                "params": {"document": document},
            }}
        # Serialize before opening the file so a bad document cannot leave half an action.
        lines = "".join(
            json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n"
            for value in ({operation: metadata}, payload)
        )
        if self.directory is None:
            self.root.mkdir(parents=True, exist_ok=True)
            timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
            self.directory = Path(mkdtemp(prefix=f"bulk-{timestamp}-", dir=self.root))
            LOGGER.info("Staging bulk files in %s", self.directory.resolve())
        if self.operation_count % MAX_OPERATIONS == 0:
            self.files.append(self.directory / f"bulk-{len(self.files) + 1:03d}.ndjson")
        with self.files[-1].open("a", encoding="utf-8", newline="\n") as stream:
            stream.write(lines)
        self.operation_count += 1

    def submit(self):
        """Send every staged file, persist responses, and retain failed file pairs."""
        LOGGER.debug("Running BulkWriter.submit")
        failed_files = []
        for position, path in enumerate(self.files):
            result_path = path.with_name(f"{path.stem}-result.json")
            expected = min(MAX_OPERATIONS, self.operation_count - position * MAX_OPERATIONS)
            try:
                response = self.es_client.bulk(operations=path.read_bytes())
                response_body = getattr(response, "body", response)
            except Exception as error:
                # HTTP errors have a response body; transport failures do not.
                response_body = {
                    "errors": True,
                    "error": str(error),
                    "exception": type(error).__name__,
                    "response": getattr(error, "body", None),
                }
            result_path.write_text(
                json.dumps(response_body, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
            )
            # Validate the persisted response, which is also available for diagnostics.
            result = json.loads(result_path.read_text(encoding="utf-8"))
            failures = bulk_response_errors(result, expected)
            if failures:
                failed_files.append(f"{path.name}: {failures[0]}")
                for failure in failures:
                    LOGGER.error("Bulk %s: %s", path, failure)
                if isinstance(result, Mapping) and result.get("error"):
                    LOGGER.error("Bulk %s request failed: %s", path, result["error"])
            else:
                LOGGER.info("Bulk %s: %s operations completed without errors", path, expected)
                if not self.keep_successful_files:
                    path.unlink()
                    result_path.unlink()
        if self.directory is not None and not any(self.directory.iterdir()):
            self.directory.rmdir()
        if failed_files:
            raise RuntimeError("Bulk writes failed: " + ", ".join(failed_files))


@contextmanager
def bulk_write_session(es_client, config=None):
    """Share one staging queue across all writes in a collection run."""
    LOGGER.debug("Running bulk_write_session")
    active = _ACTIVE_WRITER.get()
    if active is not None and active.es_client is es_client:
        yield active
        return
    writer = BulkWriter(es_client, log_level=(config or {}).get("log_level", "INFO"))
    token = _ACTIVE_WRITER.set(writer)
    try:
        yield writer
        writer.submit()
    finally:
        _ACTIVE_WRITER.reset(token)


def queue_document(
    es_client, target_index, document, document_id=None, *,
    operation="index", replace=False, require_alias=False,
):
    """Stage a write in the current run, or submit a standalone write via a file."""
    LOGGER.debug("Running queue_document")
    with bulk_write_session(es_client) as writer:
        writer.add(
            operation, target_index, document, document_id,
            replace=replace, require_alias=require_alias,
        )
