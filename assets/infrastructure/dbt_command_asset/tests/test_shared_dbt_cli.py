"""dbt_command_asset uses the inlined "shared dbt CLI" block (identical to
resources/dbt_command_resource's copy; see tests/test_dbt_cli_drift.py) and loads no other file."""


def test_shared_functions_are_inlined(mod):
    for name in ("build_dbt_args", "run_dbt_process", "run_dbt_in_process", "summarise_dbt_artifact"):
        assert callable(getattr(mod, name))
        assert getattr(mod, name).__module__ == mod.__name__


def test_args_match_the_shared_builder(mod):
    comp = mod.DbtCommandAssetComponent(
        asset_name="a", command="build", project_dir="/p", select="tag:x +y", vars={"b": 1, "a": 2},
        threads=2, depends_on_past=False,
    )
    args = mod._build_dbt_args(comp)
    assert args == ["build", "--project-dir", "/p", "--select", "tag:x", "+y", "--vars", '{"a": 2, "b": 1}', "--threads", "2"]
