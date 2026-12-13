from app_config import AppConfigModelBase


class PolicyEvaluatorConfig(AppConfigModelBase):
    CONFIG_PREFIX: str = "policy_evaluator"

    batch_size: int = 500
    platform: str = "trino"
    opa_batch_path: str = "/v1/data/moat/trino/batch"
    # comma separated user_names evaluated individually instead of by cohort
    special_users: str = ""
    # number of concurrent OPA batch requests
    max_workers: int = 4
    # group users and tables OPA cannot tell apart and evaluate one of each; false evaluates every pair
    group_profiles: bool = True
    # private: start a local OPA on the evaluated bundle (needs opa on the PATH); shared: use opa_client.*
    opa: str = "private"
    # Postgres only: false disables nested-loop joins for the transactions that merge or
    # activate results (SET LOCAL); MySQL ignores it
    postgres_enable_nestloop: bool = True
    # evaluation snapshots kept for history, diff and rollback, besides the active one
    snapshot_retention: int = 20
