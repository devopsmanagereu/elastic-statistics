"""Verify index backups against snapshots in one or more Elasticsearch repositories."""

from collections import Counter, defaultdict

from action_registry import VERIFY_SNAPSHOTS_MODULE
from arg_parser import ArgParser
from common import (
    ConfigurationError,
    is_name_selected,
    parse_name_patterns,
    print_table,
    run_statistics_script,
)
from snapshot_comparison import compare_sizes, repository_snapshots, tolerance_fraction


def primary_sizes(es_client, patterns) -> dict[str, int | None]:
    """Read primary store sizes once and keep indices with unavailable sizes visible."""
    response = es_client.cat.indices(
        index=",".join(patterns), h="index,pri.store.size", bytes="b",
        format="json", s="index", expand_wildcards="all",
    )
    sizes = {}
    for item in response:
        value = str(item.get("pri.store.size", "")).strip()
        sizes[item["index"]] = int(value) if value.isdecimal() else None
    return sizes


def print_summary(counts: Counter) -> None:
    """Count only measured pairs in the tolerance totals."""
    print(f"Total snapshots compared: {counts['within'] + counts['outside']}")
    print(f"Within tolerance: {counts['within']}")
    print(f"Outside tolerance: {counts['outside']}")
    print(f"Missing snapshots: {counts['missing']}")
    if "missing_indices" in counts:
        print(f"Missing indices: {counts['missing_indices']}")
    print(f"Unsuccessful snapshots: {counts['unsuccessful']}")
    print(f"Size unavailable: {counts['unavailable']}")


def print_repository_report(repository, indices, selected, snapshots, percent, reports) -> Counter:
    """Compare each displayed name once, even when it occurs in several tables."""
    names = {"left": selected, "right": snapshots.keys()}
    if "inner" in reports:
        names["inner"] = selected & snapshots.keys()
    tolerance = tolerance_fraction(percent)
    counts = Counter()
    if "right" in reports:
        counts["missing_indices"] = len(snapshots.keys() - indices.keys())
    results = {}
    displayed = set().union(*(names[report] for report in reports)) if reports else selected
    for name in displayed:
        primary_size = indices.get(name)
        state, snapshot_size = snapshots.get(name, ("MISSING", None))
        if state != "SUCCESS":
            counts["missing" if state == "MISSING" else "unsuccessful"] += 1
            result = f"{state} ✗"
        elif name not in indices:
            result = "Missing index"
        elif primary_size is None or snapshot_size is None:
            counts["unavailable"] += 1
            result = "Size unavailable"
        else:
            result, within = compare_sizes(primary_size, snapshot_size, tolerance)
            counts["within" if within else "outside"] += 1
        results[name] = (
            str(primary_size) if primary_size is not None else "-",
            str(snapshot_size) if snapshot_size is not None else "-",
            result,
        )

    print(f"Repository: {repository}")
    columns = ("pri.store.size (bytes)", "snapshot.size_in_bytes", f"difference [{percent} %]")
    if not reports:
        # Preserve the original four-column left report for the two-argument selector.
        print_table(("Index", *columns), [(name, *results[name]) for name in sorted(selected)])
    for report in reports:
        print(report)
        if report == "left":
            headers = ("Index", "Snapshot exists", *columns)
            counterpart = snapshots
        else:
            headers = ("Snapshot", "Index exists", *columns)
            counterpart = indices
        rows = [
            (name, "yes" if name in counterpart else "no", *results[name])
            for name in sorted(names[report])
        ]
        print_table(headers, rows)
    print_summary(counts)
    return counts


def run_verify_snapshots(es_client, config) -> None:
    """Compare live indices with each repository and identify repeated snapshot names."""
    selection = config["modules"].get(VERIFY_SNAPSHOTS_MODULE)
    if not selection:
        raise ConfigurationError("Specify verify_snapshots[left,inner,right;repo1,repo2;0,1].")
    reports = selection[0].split(",") if len(selection) == 3 else []
    repository_list, percent = selection[-2:]
    repositories = repository_list.split(",")
    patterns = parse_name_patterns(config.get("indices", ("*",)))
    ignored = config.get("ignored_indices", ())
    # Right reports need actual index presence even outside the selected patterns.
    indices = primary_sizes(es_client, ("*",) if "right" in reports else patterns)
    selected = {name for name in indices if is_name_selected(name, patterns, ignored)}
    locations = defaultdict(list)
    totals = Counter()
    for repository in repositories:
        snapshots = {}
        for name, state, size in repository_snapshots(es_client, repository):
            snapshots[name] = (state, size)
            if state == "SUCCESS":
                locations[name].append(repository)
        totals.update(print_repository_report(repository, indices, selected, snapshots, percent, reports))
        print()

    duplicates = [
        (name, ", ".join(locations[name]))
        for name in sorted(locations) if len(locations[name]) > 1
    ]
    if duplicates:
        print("Snapshots in multiple repositories")
        print_table(("Snapshot", "Repositories"), duplicates)
        print()
    if len(repositories) > 1:
        print("All repositories")
        print_summary(totals)


def main() -> None:
    """Run a read-only backup report against the source cluster."""
    config = ArgParser(ArgParser.INDICES_STATISTICS).get_config()
    run_statistics_script(run_verify_snapshots, config, module_name=VERIFY_SNAPSHOTS_MODULE)


if __name__ == "__main__":
    main()
