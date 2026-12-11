"""Persist one run-log document for every executed E2E test."""

from datetime import UTC, datetime
import logging
from pathlib import Path
import sys

import pytest


TESTS_DIRECTORY = Path(__file__).resolve().parents[1]
if str(TESTS_DIRECTORY) not in sys.path:
    sys.path.insert(0, str(TESTS_DIRECTORY))

from arg_parser import ArgParser
from common import create_elasticsearch_client
from common import get_application_version
from common import get_statistics_elasticsearch_settings
from common import index_run_log
from RunLog import RunLog
from test_setup import get_e2e_config


LOGGER = logging.getLogger(__name__)
REPORTS_KEY = pytest.StashKey[list]()
LOG_CLIENT_KEY = pytest.StashKey[tuple]()


def record_test_run(item, reports) -> None:
    """Write the combined setup, call, and teardown outcome through the log alias."""
    if LOG_CLIENT_KEY not in item.config.stash:
        config = get_e2e_config(ArgParser.INDICES_STATISTICS)
        client = (
            create_elasticsearch_client(get_statistics_elasticsearch_settings(config))
            if config.get("indices_statistics_log") else None
        )
        item.config.stash[LOG_CLIENT_KEY] = (config, client)
    config, client = item.config.stash[LOG_CLIENT_KEY]
    if client is None:
        return

    failures = [report for report in reports if report.failed]
    skipped = [report for report in reports if report.skipped]
    expected_failures = [report for report in reports if hasattr(report, "wasxfail")]
    result = "error" if failures else "warning" if skipped or expected_failures else "ok"
    details = []
    for report in reports:
        if report.failed or report.skipped:
            details.append(f"{report.when}: {report.outcome}\n{report.longreprtext}")
        if hasattr(report, "wasxfail"):
            details.append(f"{report.when}: xfail/xpass: {report.wasxfail}")

    started = datetime.fromtimestamp(reports[0].start, UTC)
    index_run_log(
        client,
        str(config["indices_statistics_log"]),
        RunLog(
            timestamp=started,
            started=started,
            ended=datetime.fromtimestamp(reports[-1].stop, UTC),
            module=f"e2e:{item.nodeid}",
            statistics_version=get_application_version(),
            result=result,
            result_detail="\n".join(details) or "PASSED",
        ),
        config,
    )


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(item, call):
    """Log after teardown so fixture failures are included in the final result."""
    report = yield
    if item.get_closest_marker("e2e") is not None:
        reports = item.stash.setdefault(REPORTS_KEY, [])
        reports.append(report)
        if report.when == "teardown":
            try:
                record_test_run(item, reports)
            except Exception:
                LOGGER.exception("Unable to write E2E run log for %s", item.nodeid)
    return report


def pytest_sessionfinish(session):
    """Close the storage connection owned by E2E run logging."""
    state = session.config.stash.get(LOG_CLIENT_KEY, None)
    if state is not None and state[1] is not None:
        try:
            state[1].close()
        except Exception:
            LOGGER.exception("Unable to close E2E run-log client")
