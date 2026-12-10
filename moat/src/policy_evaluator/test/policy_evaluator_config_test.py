from ..src.policy_evaluator_config import PolicyEvaluatorConfig


def test_defaults() -> None:
    config = PolicyEvaluatorConfig()
    assert config.batch_size == 500
    assert config.platform == "trino"
    assert config.opa_batch_path == "/v1/data/moat/trino/batch"
    assert config.special_users == ""
    assert config.max_workers == 4
    assert config.evaluate_columns is False
    assert config.opa_column_mask_batch_path == "/v1/data/moat/trino/batchcolumnmask"


def test_load_falls_back_to_defaults() -> None:
    # the unittest config file does not define any policy_evaluator.* keys, so
    # load() must leave the code defaults in place
    config = PolicyEvaluatorConfig().load()
    assert config.batch_size == 500
    assert config.platform == "trino"
    assert config.opa_batch_path == "/v1/data/moat/trino/batch"
    assert config.special_users == ""
    assert config.max_workers == 4
    assert config.evaluate_columns is False
