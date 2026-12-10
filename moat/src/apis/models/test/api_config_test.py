from unittest.mock import patch

from app_config import AppConfigModelBase
from ..src.api_config import ApiConfig
from ..src.scim_api_config import ScimApiConfig


def test_load():
    config: ApiConfig = ApiConfig.load_by_api_name(api_name="healthcheck")
    assert config.auth_method == "none"

    config: ApiConfig = ApiConfig.load_by_api_name(api_name="opa")
    assert config.auth_method == "api-key"
    assert config.api_key == "bearer-token"

    config: ApiConfig = ApiConfig.load_by_api_name(api_name="resources")
    assert config.auth_method == "oauth2"
    assert config.oauth2_issuer == "https://idp.com/oauth2/"
    assert config.oauth2_audience == "audience"


def test_scim_api_config_loads_source_and_builds_url_prefix():
    with patch.object(
        AppConfigModelBase,
        "_load_yaml_file",
        return_value={"api.scim.scim_source": "identity-provider"},
    ):
        config: ScimApiConfig = ScimApiConfig.load_by_api_name(api_name="scim")

    assert isinstance(config, ScimApiConfig)
    assert config.scim_source == "identity-provider"
    assert config.url_prefix == "/api/scim/v2/identity-provider/"


def test_scim_api_config_omits_missing_source_from_url_prefix():
    with patch.object(AppConfigModelBase, "_load_yaml_file", return_value={}):
        config: ScimApiConfig = ScimApiConfig.load_by_api_name(api_name="scim")

    assert config.scim_source is None
    assert config.url_prefix == "/api/scim/v2/"
