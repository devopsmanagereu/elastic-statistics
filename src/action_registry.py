"""Central definitions of actions supported by each statistics runner."""

INDICES_STATISTICS_ACTIONS = frozenset({"is"})
SNAPSHOTS_STATISTICS_ACTIONS = frozenset({"ss"})
DATA_ANALYTICS_ACTIONS = frozenset({"ps", "rsid", "nolc", "zero", "custom"})

VALID_ACTIONS = (
    INDICES_STATISTICS_ACTIONS
    | SNAPSHOTS_STATISTICS_ACTIONS
    | DATA_ANALYTICS_ACTIONS
)
SNAPSHOT_REPOSITORY_ACTIONS = frozenset({"ps", "rsid", "ss"})
