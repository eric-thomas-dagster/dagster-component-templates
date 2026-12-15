"""One field contract for every dlt-based ingestion component.

Each component in `assets/ingestion` whose component.py imports dlt (plus the dlt sink and
`integrations/dlt_pipeline_assets`) belongs to one FAMILY. Each family has a set of fields
every member must declare. A member may skip a field only for a reason written down here:

- KNOWN_GAPS: fields a member is still missing. This list only shrinks. Fixing a gap means
  adding the field (wired, documented, tested) AND deleting it from KNOWN_GAPS; the test fails
  if a listed gap has been fixed but not deleted, and if a new gap appears that isn't listed.
- NOT_APPLICABLE: fields that make no sense for one member, each with its reason.

Beyond the field sets, every member must also:
- keep schema.json's attributes and the component's pydantic fields identical,
- read every field it declares (no field that is accepted and silently ignored), and
- give every credential field (api_key, access_token, client_secret, ...) a `<field>_env_var`
  sibling naming an env var, so a secret never has to be written into YAML.

Families:
- api: a vendor API source (the large majority).
- documents: page / document crawlers that load a document table (`*_documents`, crawlers).
- file_arrival: the sensor-driven file sources (one run per arrived file; see
  test_ingestion_watcher_contract_drift.py for their own shared contract).
- framework: generic dlt building blocks (bring-your-own source / writer). They define no
  vendor fields, so only the three general rules apply to them.
"""
import ast
import json
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent

FRAMEWORK = {"dlt_pipeline_assets", "dlt_dataframe_writer", "dlt_load_collection", "dlt_rest_api_source"}
FILE_ARRIVAL = {"sftp_ingestion", "s3_ingestion", "gcs_ingestion", "adls_ingestion"}
DOCUMENTS = {
    "cloud_documents", "confluence_documents", "forgejo_documents", "github_documents", "gitlab_documents",
    "notion_documents", "notion_mcp_documents", "firecrawl_ingestion", "jina_reader_ingestion",
    "sitemap_crawler_ingestion", "tavily_ingestion",
}

IDENTITY = {"asset_name", "group_name", "description", "owners", "kinds", "asset_tags", "deps"}
RUN = {"retry_policy_max_retries", "retry_policy_delay_seconds", "retry_policy_backoff", "pool",
       "freshness_max_lag_minutes", "freshness_cron"}
DESTINATION = {"destination", "dataset_name", "destination_credentials_url", "destination_credentials_env_var",
               "bucket_url", "athena_query_result_bucket", "persist_only", "write_disposition"}
SHAPE = {"on_schema_change", "include_preview_metadata", "preview_rows", "column_lineage",
         "hash_columns", "hash_salt", "hash_salt_env_var", "exclude_columns", "max_rows_per_resource"}
PARTITIONS = {"partition_type", "partition_start", "partition_values", "dynamic_partition_name",
              "partition_dimensions", "partition_cron_schedule", "partition_cron_fmt", "partition_end_offset",
              "partition_timezone", "backfill_policy", "backfill_policy_max_partitions_per_run"}
ROW_FILTER = {"partition_date_column", "partition_static_column"}
API_WINDOW = {"partition_window_params", "partition_window_resources"}
STREAMS = {"resources", "asset_shape"}

REQUIRED = {
    "api": IDENTITY | RUN | DESTINATION | SHAPE | PARTITIONS | ROW_FILTER | API_WINDOW | STREAMS,
    "documents": IDENTITY | RUN | DESTINATION | SHAPE | PARTITIONS | ROW_FILTER,
    "file_arrival": IDENTITY | RUN | DESTINATION | SHAPE,
    "framework": set(),
}

SECRET = re.compile(r"(^|_)(api_key|api_secret|access_token|api_token|bearer_token|developer_token|client_secret|"
                    r"refresh_token|password|secret|token|private_key|sas_token|app_secret)$")

# {component: {field: reason}} -- a field that makes no sense for this one component.
NOT_APPLICABLE: dict = {
    'airtable_ingestion': {
        'partition_window_params': 'the dlt verified airtable_source takes only base_id/table_names/access_token -- there is no request parameter to push a date window into',
        'partition_window_resources': 'only meaningful alongside partition_window_params, which airtable_source cannot honour (no date-range request parameter)',
        'resources': 'streams are selected by table_names (Airtable table names/IDs in the base); a separate resources list would duplicate it',
    },
    'amazon_ads_ingestion': {
        'partition_window_params': 'The Amazon Ads v2 endpoints this component calls (/v2/profiles, /v2/sp|sb|sd/campaigns) take no date-range request parameter; campaign lists are not time-windowed.',
        'partition_window_resources': 'Only meaningful alongside partition_window_params, which the Amazon Ads v2 profile/campaign list endpoints cannot honour (no date-range parameter).',
    },
    'anthropic_usage_ingestion': {
        'partition_window_params': "the partition window is already pushed natively as the API's own starting_at/ending_at params on every request; there is no other time parameter to map",
        'partition_window_resources': 'the partition window is already pushed natively as starting_at/ending_at to every report endpoint, so there is no per-resource window choice to make',
    },
    'asana_ingestion': {
        'partition_window_params': 'the dlt verified asana_source builds its own requests (incremental on modified_at) and exposes no request-parameter hook to push a date window into',
        'partition_window_resources': 'only meaningful alongside partition_window_params, which asana_source cannot honour (no request-parameter hook)',
    },
    'basecamp_ingestion': {
        'asset_shape': 'only one stream (projects) is implemented, so there is nothing to split into per-resource assets',
    },
    'chatgpt_enterprise_ingestion': {
        'partition_window_params': "the Compliance Logs list endpoint takes only an `after` start timestamp (no end bound), and the partition window's start is already sent natively as `after`",
        'partition_window_resources': 'only the logs list endpoint takes a time param (`after`, already set from the partition window); logs_detail is a per-id child fetch',
        'resources': 'the streams are fixed: the logs list plus its per-log detail child, toggled by fetch_log_detail; a resources list would duplicate that toggle',
    },
    'criteo_ingestion': {
        'partition_window_params': "Criteo's only date-ranged endpoint (statistics/report) takes startDate/endDate in a POST JSON body, not as query params; advertisers/me takes no dates. The shared window helper only writes query params.",
        'partition_window_resources': 'No resource takes partition_window_params (see partition_window_params): statistics dates live in the POST body.',
    },
    'docusign_ingestion': {
        'partition_window_params': 'The envelopes resource is already bound to the partition window natively (from_date/to_date from context.partition_time_window); templates and users have no date filter.',
        'partition_window_resources': 'Only envelopes takes a window, and it is already wired natively (see partition_window_params).',
    },
    'dropbox_ingestion': {
        'asset_shape': 'Exactly one stream (files): a multi_asset shape would produce the same single asset.',
        'partition_window_params': 'Dropbox files/list_folder (POST JSON body, cursor continuation) has no modified-time filter, so there is nothing to push a partition window into.',
        'partition_window_resources': 'No resource takes partition_window_params (see partition_window_params).',
    },
    'dv360_ingestion': {
        'partition_window_params': 'DV360 list endpoints filter by time only through one `filter` expression string (e.g. updateTime>=...), not separate start/end query params the window helper can write.',
        'partition_window_resources': 'No resource takes partition_window_params (see partition_window_params).',
    },
    'ebay_ingestion': {
        'partition_window_params': "eBay's Sell APIs take a date range only inside one `filter` param (filter=creationdate:[start..end]); inventory items and fulfillment policies have no date filter. No separate start/end params.",
        'partition_window_resources': 'No resource takes partition_window_params (see partition_window_params).',
    },
    'eclinicalworks_ingestion': {
        'partition_window_params': 'FHIR search expresses a range as the same parameter twice with comparison prefixes (_lastUpdated=ge...&_lastUpdated=lt...); the window helper writes one bare value per param name, which FHIR reads as equality.',
        'partition_window_resources': 'No resource takes partition_window_params (see partition_window_params).',
    },
    'facebook_ads_ingestion': {
        'partition_window_params': "Built on dlt's verified facebook_ads/facebook_insights sources, not a rest_api config; the window helper writes rest_api endpoint params, which these sources do not take (insights uses initial_load_past_days).",
        'partition_window_resources': 'No resource takes partition_window_params (see partition_window_params).',
    },
    'forgejo_documents': {
        'column_lineage': 'Deliberately omitted, like github_documents/gitlab_documents: files rows and issues/pulls rows carry different extra columns and can be several independently-schemaed assets, so one column mapping cannot describe them.',
    },
    'freshdesk_ingestion': {
        'partition_window_params': "Built on dlt's verified freshdesk source (its own incremental updated_at cursor), not a rest_api config; there are no per-request endpoint params for the window helper to write.",
        'partition_window_resources': 'No resource takes partition_window_params (see partition_window_params).',
    },
    'github_ingestion': {
        'partition_window_params': "uses dlt's verified `github` source, which builds its own requests; there is no rest_api endpoint config to write per-request window params into",
        'partition_window_resources': "uses dlt's verified `github` source, which builds its own requests; there is no rest_api endpoint config to write per-request window params into (so no per-resource window either)",
    },
    'gitlab_ingestion': {
        'resources': 'The stream list is the existing `tables` field (projects, issues, merge_requests, commits; each becomes one dlt resource/table); a separate `resources` field would only duplicate it.',
    },
    'google_ads_ingestion': {
        'partition_window_params': "uses dlt's verified `google_ads` source, which builds its own requests; there is no rest_api endpoint config to write per-request window params into; its date range is the component's own start_date/end_date",
        'partition_window_resources': "uses dlt's verified `google_ads` source, which builds its own requests; there is no rest_api endpoint config to write per-request window params into (so no per-resource window either)",
    },
    'google_analytics_ingestion': {
        'asset_shape': 'loads exactly one stream (the single GA4 `ga4_data` report), so a multi_asset split would have one output, identical to the single asset',
        'partition_window_params': "uses dlt's verified `google_analytics` source, which builds its own requests; there is no rest_api endpoint config to write per-request window params into; its date range is the component's own start_date/end_date",
        'partition_window_resources': "uses dlt's verified `google_analytics` source, which builds its own requests; there is no rest_api endpoint config to write per-request window params into (so no per-resource window either)",
        'resources': 'loads exactly one stream: the single GA4 report (`ga4_data`) built from the dimensions/metrics fields, so there is nothing to select between',
    },
    'google_sheets_ingestion': {
        'partition_window_params': 'The Sheets values API (spreadsheets.values.get) reads a sheet or A1 range and has no date-range request parameters, so there is nothing to send a partition window to; partitioning is done by row filter (partition_date_column).',
        'partition_window_resources': 'Same reason: the Sheets values API has no date-range request parameters to scope per resource.',
        'resources': 'The stream list is the existing required `sheet_names` field (each sheet becomes one dlt resource/table); a separate `resources` field would only duplicate it.',
    },
    'honeycomb_ingestion': {
        'asset_shape': 'loads exactly one stream (`datasets` is the only resource), so a multi_asset split would have one output, identical to the single asset',
    },
    'hubspot_ingestion': {
        'partition_window_params': "uses dlt's verified `hubspot` source, which builds its own requests; there is no rest_api endpoint config to write per-request window params into",
        'partition_window_resources': "uses dlt's verified `hubspot` source, which builds its own requests; there is no rest_api endpoint config to write per-request window params into (so no per-resource window either)",
    },
    'jira_ingestion': {
        'partition_window_params': "uses dlt's verified `jira` source, which builds its own requests; there is no rest_api endpoint config to write per-request window params into",
        'partition_window_resources': "uses dlt's verified `jira` source, which builds its own requests; there is no rest_api endpoint config to write per-request window params into (so no per-resource window either)",
    },
    'linear_ingestion': {
        'partition_window_params': 'Linear is a GraphQL API, not a rest_api config with query params; a time-partitioned run already pushes its window into the GraphQL `filter: {createdAt: {gte, lt}}` of the resources that support it',
        'partition_window_resources': 'Linear is GraphQL, not per-endpoint query params; which resources take the createdAt window filter is fixed by the GraphQL schema (supports_filter per query)',
    },
    'linkedin_ads_ingestion': {
        'partition_window_params': "The partition's time window is already pushed natively into the adAnalytics dateRange start/end params; the other resources (accounts, campaigns, creatives) take no date filter.",
        'partition_window_resources': 'No partition_window_params for this component (see that reason), so there is no window to scope to resources.',
    },
    'market_data_ingestion': {
        'asset_shape': 'One stream only (OHLCV bars), so there is nothing to split into a multi_asset.',
        'partition_window_params': "Every time partition's window is always pushed natively into the provider request (yfinance start/end, Alpaca start/end); there is no REST request config to inject window params into.",
        'partition_window_resources': 'No partition_window_params for this component (see that reason), so there is no window to scope to resources.',
        'resources': 'One stream only: OHLCV bars for the configured symbols (which are chosen by `symbols`).',
    },
    'matomo_ingestion': {
        'partition_window_params': "Uses dlt's verified matomo_reports source, whose queries carry Matomo's own date/period spec; there is no rest_api config with request params to inject a window into.",
        'partition_window_resources': 'No partition_window_params for this component (see that reason), so there is no window to scope to resources.',
        'resources': 'Streams are selected by the existing `reports` field (Matomo report names); a second `resources` field would duplicate it.',
    },
    'microsoft_advertising_ingestion': {
        'partition_window_params': 'The Campaign Management entity endpoints it reads (campaigns, ad_groups, ads) are POST calls with JSON bodies that accept no date range.',
        'partition_window_resources': 'No partition_window_params for this component (see that reason), so there is no window to scope to resources.',
    },
    'monday_ingestion': {
        'partition_window_params': 'monday.com is a GraphQL API: every request is a POST with a query body, so there are no request params to carry a window; boards and items are read whole.',
        'partition_window_resources': 'No partition_window_params for this component (see that reason), so there is no window to scope to resources.',
    },
    'mongodb_ingestion': {
        'partition_window_params': "A database source (dlt's verified mongodb source over pymongo), not an HTTP API: there are no request params to carry a window.",
        'partition_window_resources': 'No partition_window_params for this component (see that reason), so there is no window to scope to resources.',
        'resources': 'Collections are selected by the existing `collection_names` field; a second `resources` field would duplicate it.',
    },
    'notion_ingestion': {
        'partition_window_params': "Uses dlt's verified notion_databases source (database queries are POST bodies), so there are no request params to carry a window.",
        'partition_window_resources': 'No partition_window_params for this component (see that reason), so there is no window to scope to resources.',
        'resources': 'Databases are selected by the existing `database_ids` field; a second `resources` field would duplicate it.',
    },
    'onedrive_ingestion': {
        'asset_shape': "Exactly one stream (`files`, the drive's root children), so there is nothing to split into a multi_asset.",
    },
    'openai_usage_ingestion': {
        'partition_window_params': "The partition's time window is already pushed natively into every usage/cost endpoint's start_time/end_time params.",
        'partition_window_resources': 'No partition_window_params for this component (see that reason), so there is no window to scope to resources.',
    },
    'pagerduty_events_ingestion': {
        'partition_window_params': "The partition's time window is already pushed natively into the incidents endpoint's since/until params; the other resources take no date filter.",
        'partition_window_resources': 'No partition_window_params for this component (see that reason), so there is no window to scope to resources.',
    },
    'paypal_ingestion': {
        'partition_window_params': "The partition's time window is already pushed natively into the transactions endpoint's required start_date/end_date params; invoices take no date filter.",
        'partition_window_resources': 'No partition_window_params for this component (see that reason), so there is no window to scope to resources.',
    },
    'personio_ingestion': {
        'partition_window_params': "Uses dlt's verified personio_source, which builds its own requests (with its own incremental cursors); there is no rest_api config to inject window params into.",
        'partition_window_resources': 'No partition_window_params for this component (see that reason), so there is no window to scope to resources.',
    },
    'pipedrive_ingestion': {
        'partition_window_params': "Built on dlt's verified pipedrive_source, which issues its own requests (incremental through its own state); it exposes no raw request params for partition_window_params to name.",
        'partition_window_resources': "Built on dlt's verified pipedrive_source, which issues its own requests; there are no rest_api resource configs for a window to be written into.",
    },
    'salesforce_ingestion': {
        'partition_window_params': 'Reads Salesforce objects through SOQL (simple_salesforce), not REST request params; time slicing is expressed with where_clause / incremental_field instead.',
        'partition_window_resources': 'Reads Salesforce objects through SOQL (simple_salesforce), not rest_api resource configs, so there is nothing per resource to put a window into.',
        'resources': "Streams are chosen with sf_objects (Salesforce object names), this component's existing equivalent of resources.",
    },
    'servicenow_ingestion': {
        'resources': "Streams are chosen with tables (ServiceNow table names), this component's existing equivalent of resources.",
    },
    'shopify_ingestion': {
        'partition_window_params': "Built on dlt's verified shopify_source, which issues its own requests (it takes start_date/end_date, not raw request params), so there are no request params to name.",
        'partition_window_resources': "Built on dlt's verified shopify_source, which issues its own requests; there are no rest_api resource configs for a window to be written into.",
    },
    'slack_ingestion': {
        'partition_window_params': "Built on dlt's verified slack_source, which issues its own requests (it takes start_date/end_date, not raw request params), so there are no request params to name.",
        'partition_window_resources': "Built on dlt's verified slack_source, which issues its own requests; there are no rest_api resource configs for a window to be written into.",
    },
    'stripe_ingestion': {
        'partition_window_params': "Built on dlt's verified stripe_analytics source, and a time partition's window is already passed to it as start_date/end_date; there are no raw request params to name.",
        'partition_window_resources': "Built on dlt's verified stripe_analytics source, which already gets the partition window for every endpoint; there are no rest_api resource configs to pick from.",
    },
    'support_ticket_ingestion': {
        'asset_shape': 'Loads exactly one stream (Zendesk tickets), so there is no per-resource multi_asset shape to choose.',
        'partition_window_params': "Built on dlt's verified zendesk_support source, which issues its own requests; it exposes no raw request params for partition_window_params to name.",
        'partition_window_resources': "Built on dlt's verified zendesk_support source and loads a single stream, so there are no resources to pick a window for.",
        'resources': "Loads exactly one stream (Zendesk tickets, the source's tickets resource); there is no list of streams to choose from.",
    },
    'tealium_ingestion': {
        'resources': 'Tealium has no list-style endpoints to choose from: one visitor-profile resource is generated per identifier in lookup_values (plus a historical one with include_historical), so lookup_values plays the role of resources.',
    },
    'tiktok_ads_ingestion': {
        'partition_window_params': "The partition window is already pushed natively into the reports endpoint's start_date/end_date; TikTok's entity list endpoints (campaigns, ad groups, ads, creatives) take no date-range query params.",
        'partition_window_resources': 'No partition_window_params to scope: the reports endpoint already receives the partition window natively and the entity endpoints take no date range.',
    },
    'trade_desk_ingestion': {
        'partition_window_params': 'The Trade Desk advertiser/campaign queries are POST-with-JSON-body entity lists with no date-range filter, so there is no request param to push a window into.',
        'partition_window_resources': 'No partition_window_params to scope: the TTD entity query endpoints take no date range.',
    },
    'twitter_ads_ingestion': {
        'partition_window_params': "The partition window is already pushed natively into the stats endpoint's start_time/end_time; the X Ads entity endpoints (campaigns, line items, promoted tweets) take no date-range query params.",
        'partition_window_resources': 'No partition_window_params to scope: the stats endpoint already receives the partition window natively and the entity endpoints take no date range.',
    },
    'workable_ingestion': {
        'partition_window_params': "Built on dlt's verified workable_source (not a rest_api config), so there are no per-request params to write a window into; the source's own incremental cursor scopes the extract.",
        'partition_window_resources': 'No partition_window_params to scope: the verified workable_source has no rest_api endpoint params.',
    },
    'workday_ingestion': {
        'asset_shape': 'Only one resource (workers) is wired up, so there is nothing to split into per-resource assets; the single asset is the whole extract.',
    },
    'zendesk_ingestion': {
        'partition_window_params': "Built on dlt's verified zendesk_support source (not a rest_api config), so there are no per-request params to write a window into; the source's own incremental cursors scope the extract.",
        'partition_window_resources': 'No partition_window_params to scope: the verified zendesk_support source has no rest_api endpoint params.',
    },
}

# {component: [field, ...]} -- what each member still lacks. Only ever delete from this.
KNOWN_GAPS: dict = {}


def _members():
    paths = sorted(ROOT.glob("assets/ingestion/*/component.py")) + [
        ROOT / "assets/sinks/dlt_dataframe_writer/component.py",
        ROOT / "integrations/dlt_pipeline_assets/component.py",
    ]
    return [p.parent for p in paths
            if p.parent.name in FRAMEWORK or re.search(r"^\s*(import dlt|from dlt)", p.read_text(encoding="utf-8"), re.M)]


def _family(name):
    if name in FRAMEWORK:
        return "framework"
    if name in FILE_ARRIVAL:
        return "file_arrival"
    if name in DOCUMENTS:
        return "documents"
    return "api"


def _component_fields(src):
    fields = set()
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, ast.ClassDef) and node.name.endswith("Component"):
            for st in node.body:
                if isinstance(st, ast.AnnAssign) and isinstance(st.target, ast.Name) and not st.target.id.startswith("_"):
                    fields.add(st.target.id)
    fields.discard("model_config")
    return fields


def _schema_fields(d):
    return set(json.loads((d / "schema.json").read_text(encoding="utf-8")).get("attributes") or {})


def _is_read(src, field):
    return bool(re.search(r"\.\s*" + re.escape(field) + r"\b", src) or re.search(r"[\"']" + re.escape(field) + r"[\"']", src))


MEMBERS = _members()
IDS = [d.name for d in MEMBERS]


def test_found_every_member():
    assert len(MEMBERS) >= 190, len(MEMBERS)
    for name in FRAMEWORK | FILE_ARRIVAL | DOCUMENTS:
        assert name in IDS, f"{name} is listed in a family but is not a dlt ingestion component"


def test_exemption_lists_name_real_members_and_fields():
    for table in (NOT_APPLICABLE, KNOWN_GAPS):
        for name, fields in table.items():
            assert name in IDS, name
            assert set(fields) <= REQUIRED[_family(name)], (name, set(fields) - REQUIRED[_family(name)])
    for name, reasons in NOT_APPLICABLE.items():
        assert all(isinstance(r, str) and len(r) > 20 for r in reasons.values()), f"{name}: give each a real reason"
        assert not set(reasons) & set(KNOWN_GAPS.get(name, [])), f"{name}: a field is both a gap and not applicable"


@pytest.mark.parametrize("d", MEMBERS, ids=IDS)
def test_family_fields(d):
    src = (d / "component.py").read_text(encoding="utf-8")
    have = _component_fields(src)
    missing = REQUIRED[_family(d.name)] - have - set(NOT_APPLICABLE.get(d.name, {}))
    listed = set(KNOWN_GAPS.get(d.name, []))
    assert not missing - listed, f"{d.name} ({_family(d.name)}) lacks {sorted(missing - listed)}"
    assert not listed - missing, f"{d.name}: {sorted(listed - missing)} are fixed -- delete them from KNOWN_GAPS"
    na_present = set(NOT_APPLICABLE.get(d.name, {})) & have
    assert not na_present, f"{d.name}: {sorted(na_present)} are marked not applicable but declared"


@pytest.mark.parametrize("d", MEMBERS, ids=IDS)
def test_schema_matches_component(d):
    src = (d / "component.py").read_text(encoding="utf-8")
    comp, schema = _component_fields(src), _schema_fields(d)
    assert comp == schema, f"{d.name}: only in schema.json {sorted(schema - comp)}, only in component.py {sorted(comp - schema)}"


@pytest.mark.parametrize("d", MEMBERS, ids=IDS)
def test_every_declared_field_is_read(d):
    src = (d / "component.py").read_text(encoding="utf-8")
    unread = sorted(f for f in _component_fields(src) if not _is_read(src, f))
    assert not unread, f"{d.name}: declared but never read: {unread}"


@pytest.mark.parametrize("d", MEMBERS, ids=IDS)
def test_credentials_have_env_var_fields(d):
    have = _component_fields((d / "component.py").read_text(encoding="utf-8"))
    lacking = sorted(f for f in have if SECRET.search(f) and not f.endswith("_env_var") and f"{f}_env_var" not in have)
    assert not lacking, f"{d.name}: credential fields without a <field>_env_var sibling: {lacking}"
