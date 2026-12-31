"""Site hosting connection: where pages go online, set up once and shared by every site and app in the project."""
from typing import Any, Dict, Literal, Optional

import dagster as dg
from pydantic import Field

# This connection's settings that static_site_publish has under the same name.
_PUBLISH = (
    "target", "vercel_team_id", "vercel_token_env_var", "vercel_protection", "vercel_signin", "protection",
    "netlify_token_env_var", "cloudflare_account_id", "cloudflare_token_env_var", "lambda_role_arn", "region",
    "azure_resource_group", "azure_subscription_id", "azure_location", "azure_sku", "gcp_project", "cloud_run_region",
)


class SiteHostingResource(dg.ConfigurableResource):
    """The host, its key and who may open the pages, plus the Dagster+ address pages with a form or a chat call.
    Holds the names of environment variables, never a key itself."""

    target: str = "vercel"
    vercel_team_id: Optional[str] = None
    vercel_token_env_var: Optional[str] = None
    vercel_protection: Optional[str] = None
    vercel_signin: Optional[Dict[str, Any]] = None
    protection: Optional[Dict[str, Any]] = None
    netlify_token_env_var: Optional[str] = None
    cloudflare_account_id: Optional[str] = None
    cloudflare_token_env_var: Optional[str] = None
    lambda_role_arn: Optional[str] = None
    region: Optional[str] = None
    azure_resource_group: Optional[str] = None
    azure_subscription_id: Optional[str] = None
    azure_location: Optional[str] = None
    azure_sku: Optional[str] = None
    gcp_project: Optional[str] = None
    cloud_run_region: Optional[str] = None
    graphql_url: Optional[str] = None
    location_name: Optional[str] = None
    token_env_var: str = "DAGSTER_API_TOKEN"
    host_env: Dict[str, str] = {}

    def publish_settings(self) -> Dict[str, Any]:
        """Settings for static_site_publish. The Dagster+ token goes along when the pages call Dagster+."""
        out = {k: getattr(self, k) for k in _PUBLISH if getattr(self, k) is not None}
        env = dict(self.host_env or {})
        if self.graphql_url:
            env.setdefault(self.token_env_var, self.token_env_var)
        if env:
            out["vercel_env" if self.target == "vercel" else "function_env"] = env
        return out

    def dagster_settings(self) -> Dict[str, Any]:
        """Where a page with a form or a chat starts its runs."""
        return {k: v for k, v in {"graphql_url": self.graphql_url, "location_name": self.location_name,
                                  "token_env_var": self.token_env_var}.items() if v}


class SiteHostingResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Where pages go online: the host, its key and who may open them, set up once. static_site_publish and static_site use it
    through hosting_resource_key, so each new site or app only needs its own name."""

    resource_key: str = Field(default="site_hosting", description="Name other steps use for this connection.")
    target: Literal["vercel", "netlify", "cloudflare_pages", "aws_lambda", "azure_static_web_apps", "cloud_run"] = Field(
        default="vercel", description="The host. These run the small functions behind a form, a chat or a live dashboard.")
    # vercel
    vercel_token_env_var: Optional[str] = Field(default=None, description="vercel: env var with an access token (VERCEL_TOKEN when unset).",
                                                json_schema_extra={"ui:widget": "env_var"})
    vercel_team_id: Optional[str] = Field(default=None, description="vercel: team ID, when the pages belong to a team.")
    vercel_protection: Optional[Literal["all", "previews", "off"]] = Field(
        default=None, description="vercel: Vercel's own login. all: only your Vercel team can open the pages. off: no Vercel login.")
    vercel_signin: Optional[Dict[str, Any]] = Field(
        default=None, description="vercel: company sign-in for every page, e.g. {allowed_email_domains: [example.com]}. Takes what "
                                  "static_site_publish's vercel_signin takes.")
    protection: Optional[Dict[str, Any]] = Field(
        default=None, description="Other hosts: a login for every page, e.g. {mode: password, password_env_var: SITE_PASSWORD}. "
                                  "Takes what static_site_publish's protection takes.")
    # the other hosts
    netlify_token_env_var: Optional[str] = Field(default=None, description="netlify: env var with an access token (NETLIFY_AUTH_TOKEN when unset).",
                                                 json_schema_extra={"ui:widget": "env_var"})
    cloudflare_account_id: Optional[str] = Field(default=None, description="cloudflare_pages: account ID.")
    cloudflare_token_env_var: Optional[str] = Field(default=None, description="cloudflare_pages: env var with an API token (CLOUDFLARE_API_TOKEN when unset).",
                                                    json_schema_extra={"ui:widget": "env_var"})
    lambda_role_arn: Optional[str] = Field(default=None, description="aws_lambda: execution role ARN for new functions.")
    region: Optional[str] = Field(default=None, description="aws_lambda: AWS region.")
    azure_resource_group: Optional[str] = Field(default=None, description="azure_static_web_apps: resource group.")
    azure_subscription_id: Optional[str] = Field(default=None, description="azure_static_web_apps: subscription ID.")
    azure_location: Optional[str] = Field(default=None, description="azure_static_web_apps: region for new apps.")
    azure_sku: Optional[Literal["Free", "Standard"]] = Field(default=None, description="azure_static_web_apps: plan for new apps.")
    gcp_project: Optional[str] = Field(default=None, description="cloud_run: Google Cloud project.")
    cloud_run_region: Optional[str] = Field(default=None, description="cloud_run: region.")
    # what the pages call
    graphql_url: Optional[str] = Field(default=None, description="For pages with a form or a chat: the Dagster+ GraphQL address they call, "
                                                                 "e.g. https://<org>.dagster.cloud/<deployment>/graphql.")
    location_name: Optional[str] = Field(default=None, description="For pages with a form or a chat: this project's code location in Dagster+.")
    token_env_var: str = Field(default="DAGSTER_API_TOKEN", description="Env var with the Dagster+ token those pages use. It is copied to the host "
                               "when a page is published, so there is nothing to enter there.", json_schema_extra={"ui:widget": "env_var"})
    host_env: Optional[Dict[str, str]] = Field(default=None, description="More variables every page gets on the host: {NAME_ON_HOST: ENV_VAR_HERE}. "
                                                                         "Names only, never values.")

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        values = {k: getattr(self, k) for k in type(self).model_fields if k != "resource_key" and getattr(self, k) is not None}
        return dg.Definitions(resources={self.resource_key: SiteHostingResource(**values)})
