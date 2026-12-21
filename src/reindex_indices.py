"""Plan and verify local Elasticsearch copies without changing the source index."""

from copy import deepcopy
from itertools import batched
import json
import math
import re

from arg_parser import validate_migration_index
from common import ConfigurationError, is_name_selected, print_table
from migrate import METADATA_BATCH_SIZE, current_index_states, refreshed_count
from setup import get_managed_index_names


def validate_options(config):
    """Reject implicit cluster-wide selections and invalid resource limits before writes."""
    if not config.get("indices") or any(
        name == "_all" or not name.strip("*?") for name in config["indices"]
    ):
        raise ConfigurationError("Set INDICES to explicit names or scoped patterns such as logs-*.")
    validate_migration_index(config["reindex_statistics_index_name"])
    suffix = config["reindex_suffix"]
    if not re.fullmatch(r"[a-z0-9._-]+", suffix):
        raise ConfigurationError("REINDEX_SUFFIX must be a non-empty literal lowercase suffix.")
    for key in ("number_of_shards", "source_size", "max_concurrent", "total_fields_limit"):
        if config["reindex_" + key] < 1:
            raise ConfigurationError(f"REINDEX_{key.upper()} must be positive.")
    if config["reindex_number_of_replicas"] < 0:
        raise ConfigurationError("REINDEX_NUMBER_OF_REPLICAS cannot be negative.")
    for key in ("poll_interval", "requests_per_second"):
        value = config["reindex_" + key]
        if key == "requests_per_second" and value == -1:
            continue
        if not math.isfinite(value) or value <= 0:
            raise ConfigurationError(f"Invalid REINDEX_{key.upper()}.")
    slices = config["reindex_slices"]
    if slices != "auto" and (not slices.isdecimal() or int(slices) < 1):
        raise ConfigurationError("REINDEX_SLICES must be auto or a positive integer.")
    if config["reindex_dynamic"].lower() not in ("true", "false", "strict", "runtime"):
        raise ConfigurationError("Invalid REINDEX_DYNAMIC.")


def target_definition(source, options):
    """Copy user mappings and portable settings, excluding identity, ILM and aliases."""
    original = source["settings"]["index"]
    settings = {
        key: deepcopy(original[key]) for key in (
            "analysis", "similarity", "sort", "codec", "mapping", "max_ngram_diff",
            "max_shingle_diff", "max_result_window", "max_inner_result_window",
            "max_terms_count", "query", "highlight", "default_field",
        ) if key in original
    }
    settings.setdefault("mapping", {}).setdefault("total_fields", {})["limit"] = options["total_fields_limit"]
    settings.update(
        number_of_shards=options["number_of_shards"], number_of_replicas=0,
        refresh_interval=options["refresh_interval"],
        routing={"allocation": {"include": {"_tier_preference": options["tier_preference"]}}},
    )
    mappings = deepcopy(source["mappings"])
    if str(mappings.get("_source", {}).get("enabled", True)).lower() == "false":
        raise ConfigurationError("SOURCE_DISABLED")
    dynamic = options["dynamic"].lower()
    mappings["dynamic"] = {"true": True, "false": False}.get(dynamic, dynamic)
    for template in mappings.get("dynamic_templates", []):
        for definition in template.values():
            mapping = definition.get("mapping", {})
            if mapping.get("type") != "object":
                mapping.pop("enabled", None)
    return {"mappings": mappings, "settings": settings}


def index_stats(client, name, shard_count, uuid):
    """Read primary byte size and sequence numbers, rejecting partial shard responses."""
    stats = client.indices.stats(index=name, metric="store", level="shards")
    index = stats["indices"][name]
    primary = {
        shard: copy["seq_no"]["max_seq_no"]
        for shard, copies in index["shards"].items() for copy in copies
        if copy["routing"]["primary"] and copy["routing"]["state"] in ("STARTED", "RELOCATING")
    }
    if stats["_shards"]["failed"] or len(primary) != shard_count or index["uuid"] != uuid:
        raise RuntimeError(f"Index {name} changed identity or has unavailable shards.")
    return index["primaries"]["store"]["size_in_bytes"], json.dumps(primary, sort_keys=True)


def check_template(client, target):
    """Do not let matching index templates publish the target or transform copied data."""
    template = client.indices.simulate_index_template(name=target).get("template", {})
    settings = template.get("settings", {}).get("index", {})
    if template.get("aliases") or settings.get("lifecycle"):
        raise ConfigurationError(f"Target template for {target} adds aliases or ILM.")
    if any(settings.get(key, "_none") != "_none" for key in ("default_pipeline", "final_pipeline")):
        raise ConfigurationError(f"Target template for {target} adds an ingest pipeline.")


def plan_indices(client, config, retry_targets=None, *, resuming=()):
    """Build a read-only plan from concrete, selected indices and available tier capacity."""
    suffix = config["reindex_suffix"]
    patterns = config["indices"]
    managed = get_managed_index_names(config)
    indices = sorted({
        item["index"] for item in client.cat.indices(
            index=",".join(patterns), format="json", h="index", expand_wildcards="open,hidden"
        )
        if is_name_selected(item["index"], patterns, config["ignored_indices"])
        and not item["index"].endswith(suffix)
        and item["index"] not in managed
        and item["index"] not in resuming
        and (retry_targets is None or item["index"] in retry_targets)
    })
    if not indices:
        return []
    tier = config["reindex_tier_preference"]
    nodes = client.nodes.stats(metric="fs", filter_path="nodes.*.roles,nodes.*.fs.total.available_in_bytes")
    available = sum(
        node["fs"]["total"]["available_in_bytes"] for node in nodes["nodes"].values()
        if "data" in node["roles"] or tier in node["roles"]
    )
    options = {k.removeprefix("reindex_"): v for k, v in config.items() if k.startswith("reindex_")}
    plan = []
    for batch in batched(indices, METADATA_BATCH_SIZE):
        states = current_index_states(client, batch)
        for name in batch:
            target = retry_targets[name] if retry_targets else name + suffix
            row = dict(source_index=name, target_index=target, state="pending", suffix=suffix,
                       target_shards=options["number_of_shards"], target_replicas=options["number_of_replicas"],
                       slices=options["slices"], batch_size=options["source_size"], options=options)
            plan.append(row)
            if target in managed or client.indices.exists(index=target):
                row.update(state="skipped", error="TARGET_EXISTS")
                continue
            if states.get(name) == "is_write_index" and not options["allow_write_index"]:
                row.update(state="skipped", error="WRITE_INDEX")
                continue
            source = client.indices.get(index=name)[name]
            settings = source["settings"]["index"]
            try:
                target_definition(source, options)
                check_template(client, target)
            except ConfigurationError as exc:
                row.update(state="skipped", error=str(exc))
                continue
            count = client.count(index=name)
            if count["_shards"]["failed"]:
                raise RuntimeError(f"Partial count for {name}.")
            size, _ = index_stats(client, name, int(settings["number_of_shards"]), settings["uuid"])
            row.update(source_uuid=settings["uuid"], source_docs_count=count["count"],
                       source_size_in_bytes=size, source_shards=int(settings["number_of_shards"]))
            required = size * (1 + options["number_of_replicas"])
            if not available or required > available:
                row.update(state="skipped", error="INSUFFICIENT_DISK_OR_TIER")
            else:
                available -= required
    return plan


def show_plan(plan):
    """Display all exclusions and totals for eligible sources."""
    print_table(("Source index", "Target index", "Docs", "Primary bytes", "Shards", "Status"), [
        (r["source_index"], r["target_index"], str(r.get("source_docs_count", "-")),
         str(r.get("source_size_in_bytes", "-")), f"{r.get('source_shards', '-')} → {r['target_shards']}",
         r.get("error", "READY")) for r in plan
    ])
    ready = [r for r in plan if r["state"] == "pending"]
    print(f"Total indices: {len(plan)}  Ready: {len(ready)}  Skipped: {len(plan) - len(ready)}")
    print(f"Total documents: {sum(r['source_docs_count'] for r in ready)}  "
          f"Total primary bytes: {sum(r['source_size_in_bytes'] for r in ready)}")


def checked_index(client, job, side):
    """Prevent follow-up operations on an index recreated under the same name."""
    name = job[f"{side}_index"]
    index = client.indices.get(index=name)[name]
    if index["settings"]["index"]["uuid"] != job[f"{side}_uuid"]:
        raise RuntimeError(f"Index UUID changed for {name}.")
    return index


def prepare_target(client, job):
    """Recheck eligibility and create a private, empty destination before submitting a task."""
    source, target, options = job["source_index"], job["target_index"], job["options"]
    definition = checked_index(client, job, "source")
    if not options["allow_write_index"] and current_index_states(client, [source])[source] == "is_write_index":
        raise RuntimeError(f"{source} became a write index.")
    if client.indices.exists(index=target):
        raise RuntimeError(f"Target {target} already exists.")
    check_template(client, target)
    job["source_size_in_bytes"], job["source_checkpoint"] = index_stats(
        client, source, job["source_shards"], job["source_uuid"]
    )
    job["source_docs_count"] = refreshed_count(client, source)
    created = client.indices.create(index=target, **target_definition(definition, options))
    if not created["acknowledged"] or not created["shards_acknowledged"]:
        raise RuntimeError(f"Target {target} was not fully acknowledged.")
    actual = client.indices.get(index=target)[target]
    settings = actual["settings"]["index"]
    job["target_uuid"] = settings["uuid"]
    if actual["aliases"] or settings.get("lifecycle") or any(
        settings.get(key, "_none") != "_none" for key in ("default_pipeline", "final_pipeline")
    ):
        raise RuntimeError(f"Unexpected aliases, ILM or ingest pipeline applied to {target}.")


def verify_copy(client, job):
    """Verify task accounting, refreshed counts, index UUIDs and source stability."""
    source, target = job["source_index"], job["target_index"]
    checked_index(client, job, "source")
    checked_index(client, job, "target")
    source_count = refreshed_count(client, source)
    job["target_docs_count"] = refreshed_count(client, target)
    _, checkpoint = index_stats(client, source, job["source_shards"], job["source_uuid"])
    job["target_size_in_bytes"], target_checkpoint = index_stats(
        client, target, job["target_shards"], job["target_uuid"]
    )
    if checkpoint != job["source_checkpoint"] or source_count != job["source_docs_count"]:
        raise RuntimeError(f"Source {source} changed during reindexing.")
    if job["created"] != source_count or job["target_docs_count"] != source_count:
        raise RuntimeError(f"Count mismatch for {source}: expected {source_count}, "
                           f"created {job['created']}, found {job['target_docs_count']}.")
    if "target_checkpoint" in job and job["target_checkpoint"] != target_checkpoint:
        raise RuntimeError(f"Target {target} changed since verification.")
    job["target_checkpoint"] = target_checkpoint
    job["saved_bytes"] = job["source_size_in_bytes"] - job["target_size_in_bytes"]


def finalize_copy(client, job):
    """Restore refresh behavior, desired replicas and optionally the source ILM policy."""
    source = checked_index(client, job, "source")["settings"]["index"]
    checked_index(client, job, "target")
    settings = {"refresh_interval": source.get("refresh_interval"), "number_of_replicas": job["target_replicas"]}
    if job["options"]["copy_lifecycle"] and source.get("lifecycle", {}).get("name"):
        settings["lifecycle"] = {k: v for k, v in source["lifecycle"].items() if k != "indexing_complete"}
    target = job["target_index"]
    if not client.indices.put_settings(index=target, settings=settings)["acknowledged"]:
        raise RuntimeError(f"Settings were not acknowledged for {target}.")
    if client.indices.refresh(index=target)["_shards"]["failed"]:
        raise RuntimeError(f"Refresh failed for {target}.")
    health = client.cluster.health(index=target, wait_for_status="yellow", timeout="30s")
    if health["timed_out"] or health["active_primary_shards"] != job["target_shards"]:
        raise RuntimeError(f"Primary shards unavailable for {target}.")


def switch_aliases(client, job):
    """Move source aliases in one atomic operation, only after explicit selection."""
    verify_copy(client, job)
    if not job["options"]["allow_write_index"]:
        name = job["source_index"]
        if current_index_states(client, [name])[name] == "is_write_index":
            raise RuntimeError(f"Refusing to switch aliases on active write index {name}.")
    aliases = checked_index(client, job, "source")["aliases"]
    actions = []
    for alias, attributes in aliases.items():
        actions.extend([
            {"remove": {"index": job["source_index"], "alias": alias, "must_exist": True}},
            {"add": {"index": job["target_index"], "alias": alias, **attributes}},
        ])
    if actions:
        result = client.indices.update_aliases(actions=actions)
        if not result["acknowledged"] or result.get("errors"):
            raise RuntimeError("Alias switch failed.")
