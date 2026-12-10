from apis.models import ScimApiConfig

api_config: ScimApiConfig = ScimApiConfig.load_by_api_name(api_name="scim")
