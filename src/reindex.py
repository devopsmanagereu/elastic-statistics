"""Schedule, monitor and verify local Elasticsearch reindex tasks."""

from collections import Counter, deque
from datetime import UTC, datetime
import logging
from time import sleep
from uuid import uuid4

from elasticsearch9 import ConflictError, NotFoundError
from elasticsearch9.helpers import scan

from action_registry import REINDEX_MODULE
from arg_parser import ArgParser
from common import (
    ConfigurationError, get_application_version, get_cluster_uuid,
    get_statistics_elasticsearch_client, is_name_selected, print_table, run_statistics_script,
)
from reindex_indices import (
    finalize_copy, plan_indices, prepare_target, show_plan, switch_aliases,
    validate_options, verify_copy,
)
from setup import REINDEX_MAPPINGS, create_or_validate_index, get_replica_count


LOGGER = logging.getLogger(__name__)
ACTIVE = {"running", "cancelling"}
FAILED = {"failed", "verification_failed", "finalization_failed"}
UNCERTAIN = {"preparing", "submitting", "submission_unknown", "task_unknown"}
RESUMABLE = ACTIVE | {"pending", "copied", "verified", "verifying", "finalizing", "finalization_failed"}


def now():
    return datetime.now(UTC).isoformat()


class History:
    """Store one document per attempt and guard updates against concurrent commands."""

    def __init__(self, storage, index, cluster_uuid):
        self.storage = storage
        self.index = index
        self.cluster_uuid = cluster_uuid
        self.versions = {}

    def latest(self, suffix):
        if not self.storage.indices.exists(index=self.index):
            return {}
        query = {"bool": {"filter": [
            {"term": {"cluster_uuid": self.cluster_uuid}}, {"term": {"suffix": suffix}},
        ]}}
        latest = {}
        for hit in scan(self.storage, index=self.index, query={"query": query}, seq_no_primary_term=True):
            job = hit["_source"]
            name = job["source_index"]
            if name not in latest or job["@timestamp"] > latest[name]["@timestamp"]:
                latest[name] = job
                self.versions[name] = {
                    "id": hit["_id"], "if_seq_no": hit["_seq_no"], "if_primary_term": hit["_primary_term"],
                }
        return latest

    def add(self, job, run_id):
        job.update({
            "@timestamp": now(), "cluster_uuid": self.cluster_uuid, "run_id": run_id,
            "statistics_version": get_application_version(), "progress_percent": 0.0,
        })
        self.versions[job["source_index"]] = {"id": uuid4().hex, "op_type": "create"}
        self.save(job)

    def save(self, job, **changes):
        previous = job["state"]
        job.update(changes, last_update=now())
        job["progress_ratio"] = job["progress_percent"] / 100
        name = job["source_index"]
        try:
            result = self.storage.index(
                index=self.index, document=job, refresh=True, **self.versions[name]
            )
        except ConflictError:
            # A concurrent status/cancel command may have advanced this task.
            # Never repeat a state-changing operation or replace newer progress.
            if previous not in ACTIVE:
                raise
            result = self.storage.get(index=self.index, id=self.versions[name]["id"])
            job.clear()
            job.update(result["_source"])
        self.versions[name] = {
            "id": result["_id"], "if_seq_no": result["_seq_no"], "if_primary_term": result["_primary_term"],
        }


def fail(history, job, error, state="failed"):
    LOGGER.error("%s: %s", job["source_index"], error)
    history.save(job, state=state, error=str(error)[:1000], finished=now())


def submit(client, history, job):
    """Claim the job before creating the destination, then submit exactly one request."""
    history.save(job, state="preparing", started=now())
    try:
        prepare_target(client, job)
    except Exception as exc:
        fail(history, job, exc)
        return
    history.save(job, state="submitting")
    options = job["options"]
    try:
        # A transport timeout can leave a live task. Never repeat this POST automatically.
        response = client.options(max_retries=0, retry_on_timeout=False).reindex(
            source={"index": job["source_index"], "size": job["batch_size"]},
            dest={"index": job["target_index"], "op_type": "create"},
            slices="auto" if job["slices"] == "auto" else int(job["slices"]),
            requests_per_second=options["requests_per_second"],
            wait_for_completion=False, conflicts="abort",
        )
        task_id = response["task"]
        if not task_id:
            raise RuntimeError("Missing reindex task ID.")
    except Exception as exc:
        # A rejected request is safe to retry. An ambiguous response needs inspection.
        status = getattr(exc, "status_code", None)
        state = "failed" if status and 400 <= status < 500 and status != 408 else "submission_unknown"
        fail(history, job, exc, state)
        return
    LOGGER.info("Submitted %s -> %s as task %s", job["source_index"], job["target_index"], task_id)
    history.save(job, state="running", task_id=task_id)


def poll(client, history, job):
    """Record task progress, distinguishing a completed task from a successful copy."""
    try:
        result = client.get_reindex(task_id=job["task_id"])
    except NotFoundError as exc:
        fail(history, job, exc, "task_unknown")
        return
    done = result["completed"]
    response = result.get("response") or {}
    status = response or result.get("status", {})
    for key in ("created", "updated", "version_conflicts"):
        job[key] = status.get(key, 0)
    failures = status.get("failures", [])
    job["failures"] = len(failures)
    elapsed = result.get("running_time_in_nanos", 0) / 1e9 or response.get("took", 0) / 1000
    job["duration_seconds"] = elapsed
    job["docs_per_second"] = round(job["created"] / elapsed, 1) if elapsed else 0
    expected = job["source_docs_count"]
    job["progress_percent"] = min(100, 100 * job["created"] / expected) if expected else 0
    if not done:
        if job["state"] == "task_unknown":
            history.save(job, state="running", finished=None, error=None)
        else:
            history.save(job)
    elif result.get("cancelled") or status.get("canceled"):
        history.save(job, state="cancelled", finished=now())
    elif result.get("error") or failures or not response or response.get("timed_out"):
        fail(history, job, result.get("error") or failures or "Timed out or missing task response.")
    elif job["version_conflicts"] or job["updated"] or response.get("deleted") or response.get("noops"):
        fail(history, job, "Unexpected conflicts, updates, deletes or skipped documents.")
    else:
        history.save(job, state="copied", progress_percent=100.0, error=None, finished=None)


def verify_and_finalize(client, history, job, finalize):
    """Never enable production settings until the current copy passes verification."""
    completed = job["state"] == "completed"
    history.save(job, state="verifying", error=None)
    try:
        verify_copy(client, job)
    except Exception as exc:
        fail(history, job, exc, "verification_failed")
        return
    if not finalize:
        history.save(job, state="completed" if completed else "verified")
        return
    history.save(job, state="finalizing")
    try:
        finalize_copy(client, job)
    except Exception as exc:
        fail(history, job, exc, "finalization_failed")
        return
    history.save(job, state="completed", finished=now())


def process_actions(client, history, jobs, action):
    """Operate only on known tasks selected for this cluster and suffix."""
    for job in jobs:
        state = job["state"]
        if action == "cancel":
            if state == "pending":
                history.save(job, state="cancelled", finished=now())
            elif state == "running":
                poll(client, history, job)
                if job["state"] == "running":
                    client.cancel_reindex(task_id=job["task_id"], wait_for_completion=False)
                    history.save(job, state="cancelling")
            continue
        if state in ACTIVE or state == "task_unknown":
            poll(client, history, job)
        if action == "verify" and job["state"] == "completed":
            verify_and_finalize(client, history, job, False)
        elif action in ("verify", "finalize", "run") and (
            job["state"] in {"copied", "verified", "verifying", "finalizing", "finalization_failed"}
            or (action != "run" and job["state"] == "verification_failed")
        ):
            verify_and_finalize(client, history, job, action != "verify")
        if action == "aliases" and job["state"] == "completed" and not job.get("aliases_switched"):
            switch_aliases(client, job)
            history.save(job, aliases_switched=True)


def schedule(client, history, jobs, action, config):
    """Fill free slots and drain running tasks before exiting on a stop-on-error run."""
    wait = action in ("run", "retry")
    queue = deque(job for job in jobs if job["state"] == "pending")
    if wait:
        process_actions(client, history, [job for job in jobs if job["state"] not in ACTIVE | UNCERTAIN], "run")
    active = [job for job in jobs if job["state"] in ACTIVE or job["state"] == "task_unknown"]
    stop_states = UNCERTAIN | FAILED if config["reindex_stop_on_error"] else UNCERTAIN
    if any(job["state"] in stop_states - {"task_unknown"} for job in jobs):
        queue.clear()
    while True:
        process_actions(client, history, active, "run" if wait else "status")
        if any(job["state"] in stop_states for job in active):
            queue.clear()
        active = [job for job in active if job["state"] in ACTIVE]
        while queue and len(active) < config["reindex_max_concurrent"]:
            job = queue.popleft()
            submit(client, history, job)
            if job["state"] in ACTIVE:
                active.append(job)
            elif job["state"] in stop_states:
                queue.clear()
        if not active or (not queue and not wait):
            return
        sleep(config["reindex_poll_interval"])


def show_jobs(jobs):
    print_table(
        ("Source", "Target", "State", "Task", "Source docs", "Created", "Target docs",
         "Source bytes", "Target bytes", "Progress", "Failures", "Error"),
        [
            (j["source_index"], j["target_index"], j["state"], j.get("task_id", "-"),
             str(j.get("source_docs_count", "-")), str(j.get("created", "-")),
             str(j.get("target_docs_count", "-")), str(j.get("source_size_in_bytes", "-")),
             str(j.get("target_size_in_bytes", "-")), f"{j['progress_percent']:.1f}%",
             str(j.get("failures", 0)), j.get("error") or "")
            for j in jobs
        ],
    )
    print("Total:", len(jobs), dict(Counter(j["state"] for j in jobs)))


def run_reindex(client, config):
    """Plan a batch or continue the latest attempt for each selected source."""
    validate_options(config)
    selection = config["modules"].get(REINDEX_MODULE)
    if not selection:
        raise ConfigurationError("Select a single reindex action.")
    action, = selection
    if action == "plan":
        show_plan(plan_indices(client, config))
        return
    if action == "aliases" and not config["reindex_copy_aliases"]:
        raise ConfigurationError("Alias switching requires REINDEX_COPY_ALIASES=true.")
    storage = get_statistics_elasticsearch_client(client, config)
    index = config["reindex_statistics_index_name"]
    history = History(storage, index, get_cluster_uuid(client))
    suffix = config["reindex_suffix"]
    latest = history.latest(suffix)
    selected = {
        name: job for name, job in latest.items()
        if is_name_selected(name, config["indices"], config["ignored_indices"])
    }
    if action in ("run", "start", "retry"):
        run_id = uuid4().hex
        retry_targets = None
        if action == "retry":
            retry_targets = {
                name: f"{name}_retry_{run_id[:10]}{suffix}"
                for name, job in selected.items()
                if job["state"] in ("failed", "cancelled", "verification_failed")
            }
        resume_states = RESUMABLE | UNCERTAIN
        if action == "retry":
            resume_states = ACTIVE | UNCERTAIN | {"finalization_failed"}
        resumed = {name: job for name, job in selected.items() if job["state"] in resume_states}
        plan = plan_indices(client, config, retry_targets, resuming=resumed)
        if plan or not resumed:
            show_plan(plan)
        if plan and not storage.indices.exists(index=index):
            create_or_validate_index(storage, index, REINDEX_MAPPINGS, replicas=get_replica_count(storage))
        jobs = list(resumed.values())
        for row in plan:
            previous = selected.get(row["source_index"])
            if previous and row["state"] == "skipped":
                LOGGER.info("Preserving existing task history for %s", row["source_index"])
                jobs.append(previous)
                continue
            history.add(row, run_id)
            jobs.append(row)
        jobs.sort(key=lambda job: job["source_index"])
        schedule(client, history, jobs, action, config)
    else:
        jobs = [selected[name] for name in sorted(selected)]
        process_actions(client, history, jobs, action)
    show_jobs(jobs)
    if action in ("verify", "finalize", "aliases"):
        expected = {"completed", "skipped"}
        if action == "verify":
            expected.add("verified")
        if any(job["state"] not in expected for job in jobs):
            raise RuntimeError(f"Some selected jobs are not ready for {action}. Check the task history.")
    if action not in ("status", "cancel") and any(job["state"] in FAILED | UNCERTAIN for job in jobs):
        raise RuntimeError("Reindex did not complete successfully. Check the task history.")


def main():
    config = ArgParser(ArgParser.REINDEX).get_config()
    run_statistics_script(run_reindex, config, module_name=REINDEX_MODULE)


if __name__ == "__main__":
    main()
