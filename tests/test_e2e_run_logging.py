"""Exercise E2E logging through real pytest setup, call, and teardown reports."""

from datetime import datetime
import json
from pathlib import Path

import pytest


pytest_plugins = ["pytester"]
pytestmark = pytest.mark.unit
TESTS_DIRECTORY = Path(__file__).resolve().parent


def configure_logging(pytester, *, fail_writes=False):
    """Use the actual hooks and bulk writer with a recording storage transport."""
    log_path = pytester.path / "run-logs.jsonl"
    pytester.makeini("[pytest]\nmarkers = e2e: synthetic end-to-end test\n")
    pytester.makeconftest(f'''
import json
from pathlib import Path
import sys

sys.path.insert(0, {str(TESTS_DIRECTORY)!r})
sys.path.insert(0, {str(TESTS_DIRECTORY.parent / "src")!r})
from e2e_tests import conftest as run_logging

pytest_runtest_makereport = run_logging.pytest_runtest_makereport
pytest_sessionfinish = run_logging.pytest_sessionfinish

class Client:
    def __init__(self):
        self.indices = self

    def exists_alias(self, *, name):
        assert name == "elastic_statistics_log"
        return True

    def bulk(self, *, operations):
        if {fail_writes!r}:
            raise RuntimeError("run-log storage unavailable")
        lines = [json.loads(line) for line in operations.splitlines()]
        assert lines[0] == {{"index": {{
            "_index": "elastic_statistics_log", "require_alias": True,
        }}}}
        with Path({str(log_path)!r}).open("a") as stream:
            stream.write(json.dumps(lines[1]) + "\\n")
        return {{"errors": False, "items": [{{"index": {{"status": 201}}}}]}}

    def close(self):
        Path("log-client-closed").touch()

run_logging.get_e2e_config = lambda profile: {{
    "elastic_host": "https://source.example.test", "es_port": "9200",
    "elastic_username": "user", "elastic_password": "password",
    "indices_statistics_elastic_host": "https://storage.example.test",
    "indices_statistics_es_port": "9243",
    "indices_statistics_elastic_username": "writer",
    "indices_statistics_elastic_password": "writer-password",
    "indices_statistics_log": "elastic_statistics_log",
}}

def create_client(settings):
    assert settings.url == "https://storage.example.test:9243"
    return Client()

run_logging.create_elasticsearch_client = create_client
''')
    return log_path


def test_each_e2e_test_records_its_complete_outcome(pytester):
    """Keep passing, failing, skipped, and parametrized executions distinguishable."""
    log_path = configure_logging(pytester)
    pytester.makepyfile('''
import pytest

@pytest.fixture
def broken_setup():
    raise RuntimeError("setup failed")

@pytest.fixture
def broken_teardown():
    yield
    raise RuntimeError("teardown failed")

@pytest.mark.e2e
def test_passed():
    pass

@pytest.mark.e2e
@pytest.mark.parametrize("value", [1, 2])
def test_parametrized(value):
    assert value > 0

@pytest.mark.e2e
def test_failed():
    assert False, "assertion failed"

@pytest.mark.e2e
def test_setup_error(broken_setup):
    pass

@pytest.mark.e2e
def test_teardown_error(broken_teardown):
    pass

@pytest.mark.e2e
def test_skipped():
    pytest.skip("prerequisite unavailable")

@pytest.mark.e2e
@pytest.mark.xfail(reason="known failure")
def test_expected_failure():
    assert False

def test_not_e2e():
    pass
''')

    result = pytester.runpytest_subprocess("-q")

    result.assert_outcomes(passed=5, failed=1, errors=2, skipped=1, xfailed=1)
    documents = [json.loads(line) for line in log_path.read_text().splitlines()]
    assert len(documents) == 8
    by_test = {doc["module"].split("::")[-1]: doc for doc in documents}
    for name in ("test_passed", "test_parametrized[1]", "test_parametrized[2]"):
        assert by_test[name]["result"] == "ok"
        assert by_test[name]["result_detail"] == "PASSED"
    for name, phase in (("test_failed", "call"), ("test_setup_error", "setup"),
                        ("test_teardown_error", "teardown")):
        assert by_test[name]["result"] == "error"
        assert phase + ": failed" in by_test[name]["result_detail"]
    assert "assertion failed" in by_test["test_failed"]["result_detail"]
    assert "setup failed" in by_test["test_setup_error"]["result_detail"]
    assert "teardown failed" in by_test["test_teardown_error"]["result_detail"]
    assert by_test["test_skipped"]["result"] == "warning"
    assert "prerequisite unavailable" in by_test["test_skipped"]["result_detail"]
    assert by_test["test_expected_failure"]["result"] == "warning"
    assert "known failure" in by_test["test_expected_failure"]["result_detail"]
    for doc in documents:
        assert doc["module"].startswith("e2e:")
        assert doc["statistics_version"]
        assert doc["@timestamp"] == doc["started"]
        assert datetime.fromisoformat(doc["started"]) <= datetime.fromisoformat(doc["ended"])
    assert (pytester.path / "log-client-closed").exists()


def test_log_storage_failure_preserves_the_test_result(pytester):
    """A logging outage must not turn a passing test into a pytest internal error."""
    configure_logging(pytester, fail_writes=True)
    pytester.makepyfile('''
import pytest

@pytest.mark.e2e
def test_passed():
    pass
''')

    result = pytester.runpytest_subprocess("-q")

    result.assert_outcomes(passed=1)
    assert (pytester.path / "log-client-closed").exists()
