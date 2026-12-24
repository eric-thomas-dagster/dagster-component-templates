"""dbt_command_asset builds and runs dbt through the shared implementation in
resources/dbt_command_resource (the same code DbtCommandResource.run uses)."""
import pathlib


def test_loads_the_sibling_resource_module(mod):
    cli = mod._dbt_cli()
    expected = pathlib.Path(mod.__file__).resolve().parents[3] / "resources" / "dbt_command_resource" / "component.py"
    assert pathlib.Path(cli.__file__).resolve() == expected
    assert hasattr(cli, "DbtCommandResource")


def test_args_match_the_shared_builder(mod):
    comp = mod.DbtCommandAssetComponent(
        asset_name="a", command="build", project_dir="/p", select="tag:x +y", vars={"b": 1, "a": 2},
        threads=2, depends_on_past=False,
    )
    args = mod._build_dbt_args(comp)
    assert args == ["build", "--project-dir", "/p", "--select", "tag:x", "+y", "--vars", '{"a": 2, "b": 1}', "--threads", "2"]
