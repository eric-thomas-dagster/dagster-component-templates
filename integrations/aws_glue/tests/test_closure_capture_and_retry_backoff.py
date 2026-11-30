"""Two independently-found bugs, fixed in the same pass:

1. `retry_policy_backoff="fixed"` crashed with `KeyError` (same bug class as
   shell_command_asset's -- `dagster.Backoff` has no FIXED member; "fixed"
   now means no `backoff=` kwarg at all).
2. Five of the six asset-generator loops (catalog tables, crawlers,
   workflows, DataBrew jobs, data quality rulesets) built their `@asset`/
   `@observable_source_asset` compute functions INLINE with `x=x`-style
   default-param loop-variable capture -- Dagster's asset machinery treats
   every non-`context` parameter with a default value as a phantom upstream
   asset dependency, not a plain closure (confirmed empirically; this is the
   exact bug class `_make_glue_job_asset`'s own docstring already describes
   as fixed elsewhere in this repo, but which had regressed back into this
   same file for everything except the job assets). Fixed via proper factory
   functions, matching `_make_glue_job_asset`'s existing pattern.

Only the boto3 Glue/DataBrew client boundary is mocked.
"""
from unittest.mock import MagicMock

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()

CREDS = dict(region_name="us-east-1", aws_access_key_id=None, aws_secret_access_key=None, aws_session_token=None)


def _state_with_one_of_each():
    return {
        "jobs": [],
        "crawlers": [{"name": "c1", "description": None, "role": None, "database_name": None}],
        "workflows": [{"name": "w1", "description": None}],
        "databrew_jobs": [{"name": "d1", "description": None, "type": None, "recipe_name": None}],
        "data_quality_rulesets": [{"name": "r1", "target_table": None}],
        "catalog_tables": [{"database": "db1", "table": "t1", "location": None}],
    }


def _build(**kw):
    defaults = dict(
        state=_state_with_one_of_each(), group_name="aws_glue", key_prefix=None, poll_interval_seconds=0,
        generate_sensor=False, import_catalog_tables=True, catalog_database_filter=None,
        filter_by_name_pattern=None, exclude_name_pattern=None, filter_by_tags=None,
    )
    defaults.update(CREDS)
    defaults.update(kw)
    return mod._build_glue_defs(**defaults)


# --------------------------------------------------------------------------
# No phantom asset-input dependencies on any of the 5 previously-broken types
# --------------------------------------------------------------------------


def test_no_asset_has_phantom_input_dependencies():
    defs = _build()
    assert len(defs.assets) == 5
    for a in defs.assets:
        # `@asset` -> AssetsDefinition (has keys_by_input_name); `@observable_source_asset`
        # -> SourceAsset (no keys_by_input_name, but still has .op.input_defs).
        if hasattr(a, "keys_by_input_name"):
            assert a.keys_by_input_name == {}, f"{a.key} has phantom input deps: {a.keys_by_input_name}"
        assert [i.name for i in a.op.input_defs] == [], f"{a.key} has phantom op inputs: {a.op.input_defs}"


def test_catalog_and_dq_assets_are_observable_source_assets_with_no_inputs():
    defs = _build()
    by_key = {a.key.to_user_string(): a for a in defs.assets}
    catalog = by_key["glue_table_db1_t1"]
    dq = by_key["data_quality_r1"]
    assert isinstance(catalog, dg.SourceAsset)
    assert isinstance(dq, dg.SourceAsset)
    assert [i.name for i in catalog.op.input_defs] == []
    assert [i.name for i in dq.op.input_defs] == []


# --------------------------------------------------------------------------
# Each of the 5 asset bodies still does real work (closures captured correctly)
# --------------------------------------------------------------------------


def test_crawler_asset_starts_the_right_crawler(monkeypatch):
    client = MagicMock()
    client.get_crawler.return_value = {"Crawler": {"State": "RUNNING", "LastCrawl": {}}}
    monkeypatch.setattr(mod, "_make_glue_client", lambda **kw: client)

    defs = _build(import_catalog_tables=False, state={**_state_with_one_of_each(), "catalog_tables": []})
    result = dg.materialize(defs.assets, selection=["glue_crawler_c1"])
    assert result.success
    client.start_crawler.assert_called_once_with(Name="c1")


def test_workflow_asset_starts_the_right_workflow(monkeypatch):
    client = MagicMock()
    client.start_workflow_run.return_value = {"RunId": "run-1"}
    client.get_workflow_run.return_value = {"Run": {"Status": "RUNNING"}}
    monkeypatch.setattr(mod, "_make_glue_client", lambda **kw: client)

    defs = _build(import_catalog_tables=False, state={**_state_with_one_of_each(), "catalog_tables": []})
    result = dg.materialize(defs.assets, selection=["glue_workflow_w1"])
    assert result.success
    client.start_workflow_run.assert_called_once_with(Name="w1")


def test_databrew_asset_starts_the_right_job(monkeypatch):
    client = MagicMock()
    client.start_job_run.return_value = {"RunId": "run-1"}
    monkeypatch.setattr(mod, "_make_databrew_client", lambda **kw: client)

    defs = _build(import_catalog_tables=False, state={**_state_with_one_of_each(), "catalog_tables": []})
    result = dg.materialize(defs.assets, selection=["databrew_job_d1"])
    assert result.success
    client.start_job_run.assert_called_once_with(Name="d1")


def test_catalog_asset_reads_the_right_table(monkeypatch):
    client = MagicMock()
    client.get_table.return_value = {"Table": {"StorageDescriptor": {"Location": "s3://bucket/t1"}}}
    monkeypatch.setattr(mod, "_make_glue_client", lambda **kw: client)

    defs = _build(state={**_state_with_one_of_each(), "crawlers": [], "workflows": [], "databrew_jobs": [], "data_quality_rulesets": []})
    result = dg.materialize(defs.assets, selection=["glue_table_db1_t1"])
    assert result.success
    client.get_table.assert_called_once_with(DatabaseName="db1", Name="t1")


def test_dq_asset_checks_the_right_ruleset(monkeypatch):
    client = MagicMock()
    monkeypatch.setattr(mod, "_make_glue_client", lambda **kw: client)

    defs = _build(import_catalog_tables=False, state={**_state_with_one_of_each(), "catalog_tables": [], "crawlers": [], "workflows": [], "databrew_jobs": []})
    result = dg.materialize(defs.assets, selection=["data_quality_r1"])
    assert result.success
    client.get_data_quality_ruleset.assert_called_once_with(Name="r1")


# --------------------------------------------------------------------------
# retry_policy_backoff="fixed" no longer crashes
# --------------------------------------------------------------------------


def test_retry_policy_backoff_fixed_does_not_crash():
    defs = _build(
        import_catalog_tables=False,
        state={**_state_with_one_of_each(), "catalog_tables": [], "workflows": [], "databrew_jobs": [], "data_quality_rulesets": []},
        retry_policy_max_retries=3,
        retry_policy_backoff="fixed",
    )
    crawler_asset = next(a for a in defs.assets if a.key.to_user_string() == "glue_crawler_c1")
    spec = crawler_asset.get_asset_spec()
    assert spec.auto_materialize_policy is None  # sanity: didn't blow up building the spec
    # The underlying op's retry_policy carries backoff=None for "fixed".
    retry_policy = crawler_asset.node_def.retry_policy
    assert retry_policy is not None
    assert retry_policy.backoff is None
    assert retry_policy.max_retries == 3


def test_retry_policy_backoff_exponential_still_works():
    defs = _build(
        import_catalog_tables=False,
        state={**_state_with_one_of_each(), "catalog_tables": [], "workflows": [], "databrew_jobs": [], "data_quality_rulesets": []},
        retry_policy_max_retries=2,
        retry_policy_backoff="exponential",
    )
    crawler_asset = next(a for a in defs.assets if a.key.to_user_string() == "glue_crawler_c1")
    retry_policy = crawler_asset.node_def.retry_policy
    assert retry_policy.backoff == dg.Backoff.EXPONENTIAL
