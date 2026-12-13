from app_config import AppConfigModelBase


class SyncControllerConfig(AppConfigModelBase):
    CONFIG_PREFIX: str = "sync_controller"

    type: str | None = None
    role_prefix: str = "moat_"
    dry_run: bool = False

    @classmethod
    def load_by_platform(cls, platform: str) -> "SyncControllerConfig":
        return cls.load(config_prefix=f"{cls.CONFIG_PREFIX}.{platform}")
