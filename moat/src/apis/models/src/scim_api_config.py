from .api_config import ApiConfig


class ScimApiConfig(ApiConfig):
    scim_source: str = None

    @property
    def url_prefix(self) -> str:
        source_path = f"{self.scim_source}/" if self.scim_source else ""
        return f"/api/scim/v2/{source_path}"
