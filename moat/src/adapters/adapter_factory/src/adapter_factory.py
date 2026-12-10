from importlib.metadata import entry_points

from adapters.adapter_base import AdapterBase
from app_logger import Logger, get_logger

logger: Logger = get_logger("adapters.adapter_factory")
CONTRACT_VERSION: int = 1
ENTRY_POINT_GROUP: str = "moat.adapters"


class AdapterFactory:
    @staticmethod
    def _subclasses(adapter_class: type[AdapterBase]) -> list[type[AdapterBase]]:
        classes: list[type[AdapterBase]] = []
        for subclass in adapter_class.__subclasses__():
            classes.append(subclass)
            classes.extend(AdapterFactory._subclasses(subclass))
        return classes

    @staticmethod
    def create_by_name(adapter_name: str, platform: str, config=None) -> AdapterBase:
        matches: list[type] = [
            cls
            for cls in AdapterFactory._subclasses(AdapterBase)
            if getattr(cls, "ADAPTER_NAME", None) == adapter_name
        ]
        if not matches:
            matches = [
                plugin.load()
                for plugin in entry_points(group=ENTRY_POINT_GROUP, name=adapter_name)
            ]

        if len(matches) != 1:
            raise ValueError(
                f"Expected one adapter named {adapter_name!r}, found {len(matches)}"
            )

        adapter_class: type = matches[0]
        if not isinstance(adapter_class, type) or not issubclass(
            adapter_class, AdapterBase
        ):
            raise TypeError(f"Adapter {adapter_class!r} is not an AdapterBase subclass")
        if adapter_class.ADAPTER_NAME != adapter_name:
            raise ValueError(
                f"Adapter entry point {adapter_name!r} declares name "
                f"{adapter_class.ADAPTER_NAME!r}"
            )
        if adapter_class.CONTRACT_VERSION != CONTRACT_VERSION:
            raise ValueError(
                f"Adapter {adapter_name!r} uses contract version "
                f"{adapter_class.CONTRACT_VERSION}; Moat supports {CONTRACT_VERSION}"
            )

        logger.debug(f"Creating adapter {adapter_name!r} for {platform!r}")
        return adapter_class(platform=platform, config=config)
