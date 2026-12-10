from unittest.mock import patch

from adapters.sync_controller import SyncControllerConfig
from app_config import AppConfigModelBase


def test_loads_platform_scoped_adapter_config():
    config_data = {
        "adapter.sales_pg.type": "postgres",
        "adapter.sales_pg.role_prefix": "sales_",
        "adapter.sales_pg.dry_run": "true",
        "adapter.hr_pg.type": "mysql",
    }
    with patch.object(AppConfigModelBase, "_load_yaml_file", return_value=config_data):
        config = SyncControllerConfig.load_by_platform("sales_pg")
    assert config.type == "postgres"
    assert config.role_prefix == "sales_"
    assert config.dry_run is True


def test_sync_controller_config_defaults():
    config = SyncControllerConfig()
    assert config.type is None
    assert config.role_prefix == "moat_"
    assert config.dry_run is False
