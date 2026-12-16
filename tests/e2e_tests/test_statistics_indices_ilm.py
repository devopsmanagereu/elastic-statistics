"""Verify all e2e statistics destinations use ILM and cluster-dependent replica counts."""

import pytest

from arg_parser import ArgParser
from test_setup import es_client, get_e2e_config


@pytest.mark.e2e
@pytest.mark.parametrize(("name_key", "policy_key"), (
    ("indices_statistics_log", "elastic_statistics_log_ilm_policy"),
    ("indices_statistics_index_name", "indices_statistics_ilm_policy"),
    ("indices_statistics_hourly_index_name", "indices_statistics_hourly_ilm_policy"),
    ("snapshot_statistics_index_name", "snapshot_statistics_ilm_policy"),
))
def test_statistics_aliases_use_ilm_and_cluster_replica_count_after_rollover(
    es_client, name_key, policy_key,
):
    """Bootstrap and rolled-over generations must inherit the declared settings."""
    config = get_e2e_config(ArgParser.SETUP)
    alias = config[name_key]
    assert alias, f"Missing e2e index name for {name_key}"
    assert config[policy_key], f"Missing e2e ILM policy for {alias}"
    policy_name = f"{alias}-policy"
    assert es_client.ilm.get_lifecycle(name=policy_name)[policy_name]["policy"] == config[policy_key]["policy"]

    indices = es_client.indices.get_alias(name=alias)
    assert alias not in indices, f"{alias} must be a write alias, not a plain index"
    write_indices = [
        name for name, definition in indices.items()
        if definition["aliases"][alias].get("is_write_index") is True
    ]
    assert len(write_indices) == 1

    rollover = es_client.indices.rollover(alias=alias)
    assert rollover["rolled_over"] is True
    assert rollover["old_index"] == write_indices[0]
    assert rollover["new_index"] != rollover["old_index"]
    indices_after_rollover = es_client.indices.get_alias(name=alias)
    assert indices_after_rollover[rollover["new_index"]]["aliases"][alias]["is_write_index"] is True

    replicas = "0" if es_client.cluster.health()["number_of_nodes"] == 1 else "1"
    for name in indices_after_rollover:
        settings = es_client.indices.get_settings(index=name)[name]["settings"]["index"]
        assert settings["number_of_replicas"] == replicas
        assert settings["lifecycle"]["name"] == policy_name
        assert settings["lifecycle"]["rollover_alias"] == alias
        assert es_client.ilm.explain_lifecycle(index=name)["indices"][name]["managed"] is True
