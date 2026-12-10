from unittest.mock import Mock, patch

import pytest
from adapters.adapter_base import AdapterBase
from adapters.adapter_factory import AdapterFactory


class BuiltinAdapter(AdapterBase):
    ADAPTER_NAME = "test-builtin"


def test_factory_creates_loaded_subclass():
    adapter = AdapterFactory.create_by_name("test-builtin", "sales")
    assert isinstance(adapter, BuiltinAdapter)
    assert adapter.platform == "sales"


def test_factory_loads_entry_point():
    plugin = Mock()
    plugin.load.side_effect = lambda: type(
        "TestPlugin", (AdapterBase,), {"ADAPTER_NAME": "test-plugin"}
    )
    with patch(
        "adapters.adapter_factory.src.adapter_factory.entry_points",
        return_value=[plugin],
    ):
        adapter = AdapterFactory.create_by_name("test-plugin", "sales", config={"x": 1})
    assert isinstance(adapter, AdapterBase)
    assert adapter.config == {"x": 1}
    plugin.load.assert_called_once_with()


def test_factory_rejects_unknown_adapter():
    with patch(
        "adapters.adapter_factory.src.adapter_factory.entry_points", return_value=[]
    ):
        with pytest.raises(ValueError, match="found 0"):
            AdapterFactory.create_by_name("not-installed", "sales")


def test_factory_rejects_duplicate_adapter_names():
    class DuplicateAdapterA(AdapterBase):
        ADAPTER_NAME = "test-duplicate"

    class DuplicateAdapterB(AdapterBase):
        ADAPTER_NAME = "test-duplicate"

    with patch(
        "adapters.adapter_factory.src.adapter_factory.entry_points", return_value=[]
    ):
        with pytest.raises(ValueError, match="found 2"):
            AdapterFactory.create_by_name("test-duplicate", "sales")


def test_factory_rejects_non_adapter_entry_point():
    plugin = Mock()
    plugin.load.return_value = object
    with patch(
        "adapters.adapter_factory.src.adapter_factory.entry_points",
        return_value=[plugin],
    ):
        with pytest.raises(TypeError, match="not an AdapterBase"):
            AdapterFactory.create_by_name("test-invalid", "sales")


def test_factory_rejects_incompatible_contract_version():
    plugin = Mock()
    plugin.load.side_effect = lambda: type(
        "OldPlugin",
        (AdapterBase,),
        {"ADAPTER_NAME": "test-old", "CONTRACT_VERSION": 0},
    )
    with patch(
        "adapters.adapter_factory.src.adapter_factory.entry_points",
        return_value=[plugin],
    ):
        with pytest.raises(ValueError, match="contract version 0"):
            AdapterFactory.create_by_name("test-old", "sales")
