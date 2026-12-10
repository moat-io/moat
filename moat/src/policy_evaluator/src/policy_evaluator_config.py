from app_config import AppConfigModelBase


class PolicyEvaluatorConfig(AppConfigModelBase):
    CONFIG_PREFIX: str = "policy_evaluator"

    batch_size: int = 500
    platform: str = "trino"
    opa_batch_path: str = "/v1/data/moat/trino/batch"
    evaluate_columns: bool = False
    opa_column_mask_batch_path: str = "/v1/data/moat/trino/batchcolumnmask"
    # comma separated user_names evaluated individually instead of by cohort
    special_users: str = ""
    # number of concurrent OPA batch requests
    max_workers: int = 4
    # group users and tables OPA cannot tell apart and evaluate one of each; false evaluates every pair
    group_profiles: bool = True
    # private: start a local OPA on the evaluated bundle (needs opa on the PATH); shared: use opa_client.*
    opa: str = "private"
