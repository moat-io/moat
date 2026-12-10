import os
from app_config.test.common_config_model import TestConfigModel


def test_constructor():
    common_config_model: TestConfigModel = TestConfigModel.load(
        config_file_path="moat/src/app_config/test/config.test.yaml"
    )
    assert common_config_model.db_connection_string == "sqlite:///:memory:"
    assert common_config_model.super_secret == "https:/domain?username=dont-tell-anyone"
    assert common_config_model.overridden == "base"
    assert common_config_model.new_in_layer_2 is None
    assert common_config_model.int_value == 345
    assert common_config_model.str_int_value == 345


def test_constructor_with_override():
    common_config_model: TestConfigModel = TestConfigModel.load(
        config_file_path="moat/src/app_config/test/config.test.override.yaml"
    )
    assert common_config_model.db_connection_string == "sqlite:///:memory:"
    assert common_config_model.super_secret == "https:/domain?username=dont-tell-anyone"
    assert common_config_model.overridden == "override"
    assert common_config_model.new_in_layer_2 is None


def test_constructor_with_override_twice():
    common_config_model: TestConfigModel = TestConfigModel.load(
        config_file_path="moat/src/app_config/test/config.test.override_2.yaml"
    )
    assert common_config_model.db_connection_string == "sqlite:///:memory:"
    assert common_config_model.super_secret == "https:/domain?username=dont-tell-anyone"
    assert common_config_model.overridden == "overridden again"
    assert common_config_model.new_in_layer_2 == "new"


def test_get_value():
    # valid item
    assert TestConfigModel.get_value("logger.root_level", "DEBUG") == "INFO"

    # missing item
    assert TestConfigModel.get_value("logger.thing_that_isnt_there", "DEBUG") == "DEBUG"


def test_boolean_value():
    common_config_model: TestConfigModel = TestConfigModel()
    assert common_config_model.boolean_value == False

    common_config_model: TestConfigModel = TestConfigModel.load(
        config_file_path="moat/src/app_config/test/config.test.yaml"
    )
    assert common_config_model.boolean_value == True


def test_native_yaml_boolean_and_int_coercion(tmp_path):
    true_cfg = tmp_path / "bool_true.yaml"
    true_cfg.write_text("common.boolean_value: true\ncommon.int_value: true\n")
    loaded_true = TestConfigModel.load(config_file_path=str(true_cfg))
    assert loaded_true.boolean_value is True
    # bool must not silently coerce into int 1 on integer fields
    assert loaded_true.int_value is True

    false_cfg = tmp_path / "bool_false.yaml"
    false_cfg.write_text("common.boolean_value: false\ncommon.int_value: '42'\n")
    loaded_false = TestConfigModel.load(config_file_path=str(false_cfg))
    assert loaded_false.boolean_value is False
    assert loaded_false.int_value == 42
    assert type(loaded_false.int_value) is int


def test_split_key_value_pairs():
    assert TestConfigModel.split_key_value_pairs(None) == {}

    assert TestConfigModel.split_key_value_pairs(
        "Api-Key=API_KEY,content-type=application/json"
    ) == {"Api-Key": "API_KEY", "content-type": "application/json"}

    assert TestConfigModel.split_key_value_pairs("eventType=MoatEvent") == {
        "eventType": "MoatEvent"
    }

    assert TestConfigModel.split_key_value_pairs("eventType") == {}

    assert TestConfigModel.split_key_value_pairs("eventType=MoatEvent,hello") == {
        "eventType": "MoatEvent"
    }
