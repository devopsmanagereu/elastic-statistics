"""List unique snapshots and compare common snapshots in two repositories."""

from action_registry import COMPARE_S3_MODULE
from arg_parser import ArgParser
from common import ConfigurationError, print_table, run_statistics_script
from snapshot_comparison import compare_sizes, repository_snapshots, tolerance_fraction


def snapshot_sizes(es_client, repository: str) -> dict[str, int | None]:
    """Keep all names for matching, with a size only for eligible snapshots."""
    return {name: size for name, _, size in repository_snapshots(es_client, repository)}


def print_unique_snapshots(source, other) -> None:
    """Show eligible snapshots whose names are absent from the other repository."""
    rows = [
        (name, str(source[name]))
        for name in sorted(source.keys() - other.keys())
        if source[name] is not None
    ]
    print_table(("Snapshot", "size_in_bytes"), rows)
    print(f"Total snapshots: {len(rows)}")


def print_common_snapshots(repo1, repo2, first, second, percent: str) -> None:
    """Print byte differences relative to the first repository in snapshot name order."""
    tolerance = tolerance_fraction(percent)
    rows = []
    within_tolerance = 0
    for name in sorted(first.keys() & second.keys()):
        size1, size2 = first[name], second[name]
        if size1 is None or size2 is None:
            continue
        difference, within = compare_sizes(size1, size2, tolerance)
        within_tolerance += within
        rows.append((name, str(size1), str(size2), difference))
    print_table(
        ("Snapshot", f"{repo1}.size_in_bytes", f"{repo2}.size_in_bytes", f"difference [{percent} %]"),
        rows,
    )
    print(f"Total snapshots: {len(rows)}")
    print(f"Within tolerance: {within_tolerance}")
    print(f"Outside tolerance: {len(rows) - within_tolerance}")


def run_compare_s3(es_client, config) -> None:
    """Read each repository once and print the reports in the requested order."""
    selection = config["modules"].get(COMPARE_S3_MODULE)
    if not selection:
        raise ConfigurationError("Specify compare_s3[left,inner,right;repo1;repo2;0,1].")
    reports, repo1, repo2, *percentage = selection
    first = snapshot_sizes(es_client, repo1)
    second = snapshot_sizes(es_client, repo2)
    for position, report in enumerate(reports.split(",")):
        if position:
            print()
        if report == "inner":
            print(f"inner ({repo1}, {repo2})")
            print_common_snapshots(repo1, repo2, first, second, percentage[0])
        elif report == "left":
            print(f"left ({repo1})")
            print_unique_snapshots(first, second)
        elif report == "right":
            print(f"right ({repo2})")
            print_unique_snapshots(second, first)


def main() -> None:
    """Compare snapshot repositories without running statistics upgrades."""
    config = ArgParser(ArgParser.INDICES_STATISTICS).get_config()
    run_statistics_script(run_compare_s3, config, module_name=COMPARE_S3_MODULE)


if __name__ == "__main__":
    main()
