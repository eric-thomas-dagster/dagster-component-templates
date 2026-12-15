"""AF24: the partitioned DbtProjectComponent recipe in docs/partition_patterns.md, run for real.

Builds a defs folder exactly as the doc shows (template_vars.py + defs.yaml with post_processing
partitions and cli_args --vars from partition_time_window) around a one-model dbt-duckdb project,
loads it with Dagster's component loader, materializes one partition and reads the table back.
Skipped without dagster-dbt + dbt-duckdb."""
import pathlib
import shutil
import subprocess
import sys
import textwrap

import dagster as dg
import pytest

pytest.importorskip("dagster_dbt")
pytest.importorskip("dbt.adapters.duckdb")
duckdb = pytest.importorskip("duckdb")


DEFS_YAML = """
type: dagster_dbt.DbtProjectComponent

template_vars_module: .template_vars
attributes:
  project: '{{ context.project_root }}/dbt'
  cli_args:
    - build
    - --vars:
        ds: "{{ partition_time_window.start.strftime('%Y-%m-%d') }}"
        data_interval_start: "{{ partition_time_window.start.isoformat() }}"
        data_interval_end: "{{ partition_time_window.end.isoformat() }}"

post_processing:
  assets:
    - target: "*"
      attributes:
        partitions_def: "{{ daily_partitions_def }}"
"""

TEMPLATE_VARS = '''
import dagster as dg


@dg.template_var
def daily_partitions_def() -> dg.DailyPartitionsDefinition:
    return dg.DailyPartitionsDefinition(start_date="2024-01-01")
'''


def _project(root: pathlib.Path) -> pathlib.Path:
    dbt = root / "dbt"
    (dbt / "models").mkdir(parents=True)
    db = (root / "wh.duckdb").as_posix()
    (dbt / "dbt_project.yml").write_text("name: shop\nversion: '1.0'\nprofile: shop\nconfig-version: 2\n",
                                         encoding="utf-8")
    (dbt / "profiles.yml").write_text(textwrap.dedent(f"""
        shop:
          target: dev
          outputs:
            dev: {{type: duckdb, path: '{db}'}}
    """), encoding="utf-8")
    (dbt / "models" / "daily_orders.sql").write_text(
        "select '{{ var(\"ds\") }}' as ds, '{{ var(\"data_interval_start\") }}' as start_ts, "
        "'{{ var(\"data_interval_end\") }}' as end_ts", encoding="utf-8")
    (root / "pyproject.toml").write_text(
        '[project]\nname = "recipe_proj"\nversion = "0.0.1"\n\n[tool.dg]\ndirectory_type = "project"\n\n'
        '[tool.dg.project]\nroot_module = "recipe_proj"\n', encoding="utf-8")
    pkg = root / "recipe_proj"
    defs = pkg / "defs" / "dbt_nightly"
    defs.mkdir(parents=True)
    (pkg / "__init__.py").write_text("", encoding="utf-8")
    (pkg / "defs" / "__init__.py").write_text("", encoding="utf-8")
    (defs / "defs.yaml").write_text(DEFS_YAML, encoding="utf-8")
    (defs / "template_vars.py").write_text(TEMPLATE_VARS, encoding="utf-8")
    # what `dagster-dbt project prepare-and-package` / `dg dev` does before load: write the manifest
    exe = shutil.which("dbt") or str(pathlib.Path(sys.executable).parent / "dbt")
    subprocess.run([exe, "parse", "--project-dir", str(dbt), "--profiles-dir", str(dbt)], check=True,
                   capture_output=True)
    return root


def test_recipe_materializes_one_partition_with_the_window_as_vars(tmp_path, monkeypatch):
    root = _project(tmp_path / "proj")
    monkeypatch.setenv("DBT_PROFILES_DIR", str(root / "dbt"))
    monkeypatch.chdir(root)
    monkeypatch.syspath_prepend(str(root))
    defs = dg.components.load_from_defs_folder(path_within_project=root)
    key = dg.AssetKey("daily_orders")
    node = defs.resolve_asset_graph().get(key)
    assert isinstance(node.partitions_def, dg.DailyPartitionsDefinition)

    result = dg.materialize(
        [a for a in defs.assets if isinstance(a, dg.AssetsDefinition) and key in a.keys],
        partition_key="2024-03-02",
        resources=dict(defs.resources or {}),
    )
    assert result.success
    con = duckdb.connect(str(root / "wh.duckdb"), read_only=True)
    row = con.execute("select ds, start_ts, end_ts from daily_orders").fetchone()
    con.close()
    assert row[0] == "2024-03-02"
    assert row[1].startswith("2024-03-02T00:00:00") and row[2].startswith("2024-03-03T00:00:00")
