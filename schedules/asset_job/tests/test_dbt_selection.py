"""DBT1: dbt_selection resolved at definitions load against the dbt manifest, with indirect exclusion.

Builds a three-model dbt-duckdb project, runs `dbt parse` for a real manifest and wraps it in
@dbt_assets (what a DbtProjectComponent produces). Skipped when dbt-core / dagster-dbt are absent.
"""
import importlib.util
import pathlib
import shutil
import subprocess
import sys
import textwrap

import dagster as dg
import pytest

pytest.importorskip("dagster_dbt")
pytest.importorskip("dbt.version")
pytest.importorskip("dbt.adapters.duckdb")

_HERE = pathlib.Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("asset_job_component_dbtsel", _HERE / "component.py")
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)
AssetJobComponent = _mod.AssetJobComponent

MODELS_YML = """
version: 2
models:
  - name: customers
    config: {tags: [weekly]}
  - name: orders
    config: {tags: [finance]}
    columns:
      - name: id
        tests: [not_null]
      - name: customer_id
        tests:
          - relationships: {to: ref('customers'), field: id}
  - name: revenue
    config: {tags: [finance]}
"""

STAGING_YML = """
version: 2
models:
  - name: stg_orders
    columns:
      - name: id
        tests: [unique]
"""


def _write_project(root: pathlib.Path, extra_finance_model: bool = False, staging_model: bool = False) -> pathlib.Path:
    (root / "models").mkdir(parents=True)
    (root / "dbt_project.yml").write_text(
        "name: shop\nversion: '1.0'\nprofile: shop\nconfig-version: 2\n", encoding="utf-8")
    (root / "profiles.yml").write_text(textwrap.dedent(f"""
        shop:
          target: dev
          outputs:
            dev: {{type: duckdb, path: '{(root / "shop.duckdb").as_posix()}'}}
    """), encoding="utf-8")
    (root / "models" / "customers.sql").write_text("select 1 as id", encoding="utf-8")
    (root / "models" / "orders.sql").write_text("select 1 as id, 1 as customer_id", encoding="utf-8")
    (root / "models" / "revenue.sql").write_text("select * from {{ ref('orders') }}", encoding="utf-8")
    if staging_model:
        (root / "models" / "staging").mkdir()
        (root / "models" / "staging" / "stg_orders.sql").write_text(
            "select * from {{ ref('orders') }}", encoding="utf-8")
        (root / "models" / "staging" / "schema.yml").write_text(STAGING_YML, encoding="utf-8")
    if extra_finance_model:
        (root / "models" / "margins.sql").write_text(
            "{{ config(tags=['finance']) }} select * from {{ ref('orders') }}", encoding="utf-8")
    (root / "models" / "schema.yml").write_text(MODELS_YML, encoding="utf-8")
    dbt = shutil.which("dbt") or str(pathlib.Path(sys.executable).parent / "dbt")
    subprocess.run([dbt, "parse", "--project-dir", str(root), "--profiles-dir", str(root)],
                   check=True, capture_output=True)
    return root / "target" / "manifest.json"


def _defs(manifest_path, comp, project=None):
    from dagster_dbt import dbt_assets

    @dbt_assets(manifest=manifest_path, project=project)
    def shop_dbt(context):
        yield from ()

    (job,) = comp.build_defs(None).jobs
    defs = dg.Definitions(assets=[shop_dbt], jobs=[job])
    graph = defs.resolve_asset_graph()
    return job.selection.resolve(graph), job.selection.resolve_checks(graph)


def _names(keys):
    return {k.to_user_string() for k in keys}


def test_select_by_tag_resolves_models_and_their_tests(tmp_path):
    manifest = _write_project(tmp_path / "p")
    keys, checks = _defs(manifest, AssetJobComponent(job_name="fin", dbt_selection={"select": "tag:finance"}))
    assert _names(keys) == {"orders", "revenue"}
    assert {c.name for c in checks} >= {"not_null_orders_id"}


def test_a_new_tagged_model_joins_without_editing_yaml(tmp_path):
    manifest = _write_project(tmp_path / "p", extra_finance_model=True)
    keys, _ = _defs(manifest, AssetJobComponent(job_name="fin", dbt_selection={"select": "tag:finance"}))
    assert _names(keys) == {"orders", "revenue", "margins"}


def test_indirect_exclusion_drops_a_test_whose_parent_is_excluded(tmp_path):
    manifest = _write_project(tmp_path / "p")
    comp = AssetJobComponent(job_name="nightly", dbt_selection={"select": "fqn:*", "exclude": "tag:weekly"})
    keys, checks = _defs(manifest, comp)
    assert "customers" not in _names(keys)
    names = {c.name for c in checks}
    assert "not_null_orders_id" in names
    assert not any(n.startswith("relationships_orders_customer_id") for n in names)


def test_unknown_project_fails_at_load(tmp_path):
    manifest = _write_project(tmp_path / "p")
    comp = AssetJobComponent(job_name="fin", dbt_selection={"select": "tag:finance", "project": "other"})
    with pytest.raises(Exception, match="no dbt assets"):
        _defs(manifest, comp)


def test_project_filter_and_union_with_asset_keys(tmp_path):
    manifest = _write_project(tmp_path / "p")
    comp = AssetJobComponent(job_name="fin", asset_keys=["customers"],
                             dbt_selection={"select": "tag:finance", "project": "shop"})
    keys, _ = _defs(manifest, comp)
    assert _names(keys) == {"customers", "orders", "revenue"}


def test_validation():
    with pytest.raises(Exception, match="select"):
        AssetJobComponent(job_name="j", dbt_selection={"exclude": "tag:x"})
    with pytest.raises(Exception, match="unknown keys"):
        AssetJobComponent(job_name="j", dbt_selection={"select": "a", "slect": "b"})


@pytest.mark.parametrize("dagster_dbt_sets_project_root", [True, False])
def test_path_selection_resolves_against_the_dbt_project_dir(tmp_path, monkeypatch, dagster_dbt_sets_project_root):
    """dbt evaluates path: terms against its project_root (else the cwd); the Dagster process runs
    elsewhere. dagster-dbt 0.28.x never set project_root, simulated by the False case."""
    import contextlib

    import dagster_dbt.utils
    from dagster_dbt import DbtProject

    if not dagster_dbt_sets_project_root:
        monkeypatch.setattr(dagster_dbt.utils, "_dbt_selector_project_root",
                            lambda project: contextlib.nullcontext(), raising=False)

    root = tmp_path / "p"
    manifest = _write_project(root, staging_model=True)
    elsewhere = tmp_path / "dagster_project"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    project = DbtProject(project_dir=root, profiles_dir=root)

    comp = AssetJobComponent(job_name="stg", dbt_selection={"select": "path:models/staging"})
    keys, checks = _defs(manifest, comp, project=project)
    assert _names(keys) == {"stg_orders"}
    assert {c.name for c in checks} == {"unique_stg_orders_id"}

    comp = AssetJobComponent(job_name="stg_tests",
                             dbt_selection={"select": "path:models/staging,resource_type:test"})
    keys, checks = _defs(manifest, comp, project=project)
    assert {c.name for c in checks} == {"unique_stg_orders_id"}

    comp = AssetJobComponent(job_name="no_stg", dbt_selection={"select": "fqn:*", "exclude": "models/staging"})
    keys, _ = _defs(manifest, comp, project=project)
    assert "stg_orders" not in _names(keys) and "orders" in _names(keys)
    assert pathlib.Path.cwd() == elsewhere  # the process cwd is restored
