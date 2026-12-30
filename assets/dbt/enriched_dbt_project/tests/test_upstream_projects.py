"""`upstream_projects`: refs to models of another dbt project, resolved with dbt-loom."""
import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from .conftest import load_component_module

mod = load_component_module()


def _node(name, package="core", **extra):
    return {"name": name, "package_name": package, "resource_type": "model", "alias": name,
            "config": {"schema": "marts", "group": "g"}, "group": "g", "depends_on": {"nodes": ["x"], "macros": []}, **extra}


def _manifest():
    return {
        "metadata": {"project_name": "core"},
        "nodes": {
            "model.core.a": _node("a"),
            "model.other.b": _node("b", package="other"),
            "test.core.t": _node("t", resource_type="test"),
        },
    }


def test_only_the_projects_own_nodes_are_shared_and_without_their_group():
    out = mod._upstream_manifest(_manifest(), "core")
    assert list(out["nodes"]) == ["model.core.a"]
    node = out["nodes"]["model.core.a"]
    assert node["group"] is None and "group" not in node["config"] and node["config"]["schema"] == "marts"


def test_a_manifest_of_another_project_is_refused():
    with pytest.raises(ValueError, match="belongs to the dbt project 'core'"):
        mod._upstream_manifest(_manifest(), "sales")


def test_project_dir_or_manifest_path():
    for kwargs in ({}, {"project_dir": "a", "manifest_path": "b"}):
        with pytest.raises(ValueError, match="project_dir or manifest_path"):
            mod.UpstreamDbtProject(name="core", **kwargs)


def test_upstream_nodes_get_their_config_back(tmp_path):
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps({"nodes": {"model.core.a": {"config": {}}, "model.mine.c": {"config": {}}}}), encoding="utf-8")
    mod._restore_upstream_nodes(path, {"core": mod._upstream_manifest(_manifest(), "core")})
    nodes = json.loads(path.read_text(encoding="utf-8"))["nodes"]
    assert nodes["model.core.a"]["config"] == {"schema": "marts"} and nodes["model.core.a"]["depends_on"]["nodes"] == []
    assert nodes["model.mine.c"] == {"config": {}}
    assert [p.name for p in tmp_path.iterdir()] == ["manifest.json"]


def test_loom_environment_is_restored(tmp_path, monkeypatch):
    monkeypatch.setenv(mod._LOOM_CONFIG_ENV, "before")
    with mod._loom_environment(tmp_path, ["core"]):
        config = json.loads(Path(os.environ[mod._LOOM_CONFIG_ENV]).read_text(encoding="utf-8"))
        assert config["manifests"][0]["config"]["path"] == str((tmp_path / "core.json").absolute())
    assert os.environ[mod._LOOM_CONFIG_ENV] == "before"
    with mod._loom_environment(tmp_path, []):
        assert os.environ[mod._LOOM_CONFIG_ENV] == "before"


# ─── Two real projects on DuckDB ──────────────────────────────────────

needs_dbt = pytest.mark.skipif(
    any(importlib.util.find_spec(m) is None for m in ("dagster_dbt", "dbt_loom", "dbt.adapters.duckdb"))
    if importlib.util.find_spec("dbt") else True,
    reason="requires dagster-dbt, dbt-duckdb and dbt-loom",
)

CHECK = '''
import json, sys
from pathlib import Path
import dagster as dg
root = Path(sys.argv[1])
defs = dg.load_from_defs_folder(path_within_project=root / "src" / "shop" / "defs")
repo = defs.get_repository_def()
graph = repo.asset_graph
out = {
    "assets": sorted(k.to_user_string() for k in graph.executable_asset_keys),
    "deps": {k.to_user_string(): sorted(p.to_user_string() for p in graph.get(k).parent_keys) for k in graph.get_all_asset_keys()},
    "job": sorted(k.to_user_string() for k in repo.get_job("sales_all").asset_layer.selected_asset_keys),
}
instance = dg.DagsterInstance.ephemeral()
for job in ("core_all", "sales_all"):
    result = defs.resolve_job_def(job).execute_in_process(instance=instance)
    out[job] = sorted(e.asset_key.to_user_string() for e in result.get_asset_materialization_events())
print("RESULT" + json.dumps(out))
'''


@needs_dbt
def test_two_projects_share_lineage_and_only_build_their_own_models(tmp_path):
    def write(path, text):
        path = tmp_path / path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    db = (tmp_path / "db.duckdb").as_posix()
    for name in ("core", "sales"):
        write(f"dbt/{name}/dbt_project.yml",
              f"name: {name}\nversion: '1.0'\nprofile: p\nmodels:\n  {name}:\n    +schema: marts\n    +materialized: table\n")
        write(f"dbt/{name}/profiles.yml",
              f"p:\n  target: d\n  outputs:\n    d: {{type: duckdb, path: '{db}', schema: {name}, threads: 1}}\n")
    write("dbt/core/models/orders_v2.sql", "select 1 as id")
    write("dbt/core/models/schema.yml",
          "groups:\n  - name: g\n    owner: {email: a@example.com}\n"
          "models:\n  - name: orders\n    latest_version: 2\n    config: {access: public, group: g}\n    versions: [{v: 2}]\n"
          "  - name: customers\n    config: {access: public, group: g}\n")
    write("dbt/core/models/customers.sql", "select 1 as id")
    write("dbt/sales/dependencies.yml", "projects:\n  - name: core\n")
    write("dbt/sales/models/revenue.sql",
          "select c.id from {{ ref('core', 'customers') }} c join {{ ref('core', 'orders', v=2) }} o using (id)")
    write("pyproject.toml", '[project]\nname = "shop"\nversion = "0"\n[tool.dg]\ndirectory_type = "project"\n[tool.dg.project]\nroot_module = "shop"\n')
    write("src/shop/__init__.py", "")
    write("src/shop/defs/__init__.py", "")
    component = Path(mod.__file__).as_posix()
    write("src/shop/comp.py",
          "import importlib.util, sys\n"
          f"spec = importlib.util.spec_from_file_location('enriched_under_test', {component!r})\n"
          "m = importlib.util.module_from_spec(spec); sys.modules['enriched_under_test'] = m; spec.loader.exec_module(m)\n"
          "class Dbt(m.EnrichedDbtProjectComponent):\n    pass\n")
    dbt = "type: shop.comp.Dbt\nattributes:\n  project: {{project_dir: '{{{{ project_root }}}}/dbt/{0}', profiles_dir: '{{{{ project_root }}}}/dbt/{0}'}}\n  op: {{name: {0}_dbt}}\n"
    job = "---\ntype: dagster_community_components.AssetJobComponent\nattributes:\n  job_name: {0}_all\n  dbt_selection: {{select: 'fqn:*', project: {0}}}\n"
    write("src/shop/defs/z_core/defs.yaml", dbt.format("core") + job.format("core"))  # loads after `sales`
    write("src/shop/defs/sales/defs.yaml", dbt.format("sales")
          + "  upstream_projects:\n    - name: core\n      project_dir: '{{ project_root }}/dbt/core'\n      profiles_dir: '{{ project_root }}/dbt/core'\n"
          + job.format("sales"))
    write("check.py", CHECK)
    env = {**os.environ, "PYTHONPATH": str(tmp_path / "src"), "DAGSTER_IS_DEV_CLI": "1", "PYTHONUTF8": "1",
           "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    done = subprocess.run([sys.executable, "check.py", str(tmp_path)], cwd=tmp_path, env=env, capture_output=True,
                          text=True, encoding="utf-8", timeout=300)
    line = [x for x in done.stdout.splitlines() if x.startswith("RESULT")]
    assert line, done.stdout[-3000:] + done.stderr[-3000:]
    out = json.loads(line[0][len("RESULT"):])
    assert out["assets"] == ["marts/customers", "marts/revenue", "orders_v2"]
    assert out["deps"]["marts/revenue"] == ["marts/customers", "orders_v2"]
    assert out["job"] == ["marts/revenue"] == out["sales_all"]
    assert out["core_all"] == ["marts/customers", "orders_v2"]
    assert (tmp_path / "dbt/core/dbt_loom.config.yml").exists() is False
