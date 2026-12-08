"""Google Sheets Resource component."""
from typing import Optional
import json
import dagster as dg
from dagster import ConfigurableResource
from pydantic import Field


class GoogleSheetsResource(ConfigurableResource):
    """Dagster resource wrapping the gspread client."""

    gcp_credentials_json: str = Field(
        description="Service account JSON string. Pass via dg.EnvVar at construction time."
    )
    scopes: str = Field(
        default="https://www.googleapis.com/auth/spreadsheets",
        description="OAuth scopes for the Google Sheets API",
    )

    def get_client(self):
        import gspread
        credentials_json = json.loads(self.gcp_credentials_json or "{}")
        return gspread.service_account_from_dict(credentials_json)

    def open_worksheet(self, spreadsheet_id: str, worksheet_name: str):
        """Open a worksheet by spreadsheet ID + tab name. Returns a gspread
        Worksheet -- callers can use its full read/write API directly
        (get_all_records, append_rows, update, batch_update, etc.).
        """
        client = self.get_client()
        sh = client.open_by_key(spreadsheet_id)
        return sh.worksheet(worksheet_name)


class GoogleSheetsResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a GoogleSheetsResource for use by other components."""

    resource_key: str = Field(
        default="google_sheets_resource",
        description="Key used to register this resource. Other components reference it via resource_key.",
    )
    gcp_credentials_env_var: str = Field(
        description="Env var holding GCP service account JSON string",
        json_schema_extra={"ui:widget": "env_var"},
    )
    scopes: Optional[str] = Field(
        default="https://www.googleapis.com/auth/spreadsheets",
        description="OAuth scopes for the Google Sheets API",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Google Sheets Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = GoogleSheetsResource(
            gcp_credentials_json=dg.EnvVar(self.gcp_credentials_env_var),
            scopes=self.scopes or "https://www.googleapis.com/auth/spreadsheets",
        )
        return dg.Definitions(resources={self.resource_key: resource})
