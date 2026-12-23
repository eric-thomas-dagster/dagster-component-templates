"""dbt_artifacts_store against local fsspec paths: upload after the dbt assets, skip when they fail, download at load."""
import importlib.util
import json
import pathlib

import dagster as dg
import pytest

_spec = importlib.util.spec_from_file_location("_dbt_artifacts_store", pathlib.Path(__file__).resolve().parent.parent / "component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


def _project(tmp_path, with_results=True):
    proj = tmp_path / "proj"
    (proj / "target").mkdir(parents=True)
    (proj / "target" / "manifest.json").write_text(json.dumps({"metadata": {"generated_at": "2026-12-14T00:00:00Z",
                                                                            "invocation_id": "abc"}}), encoding="utf-8")
    if with_results:
        (proj / "target" / "run_results.json").write_text("{}", encoding="utf-8")
    return proj


def _dbt_asset(fail=False):
    @dg.asset(key=["dbt", "orders"])
    def orders():
        if fail:
            raise Exception("dbt failed")
        return 1

    return orders


def test_upload_after_dbt_assets(tmp_path):
    proj, store = _project(tmp_path), tmp_path / "store"
    comp = mod.DbtArtifactsStoreComponent(asset_name="dbt_state_upload", store_url=str(store), project_dir=str(proj),
                                          after_asset_keys=["dbt/orders"])
    (upload,) = comp.build_defs(None).assets
    assert dg.AssetKey(["dbt", "orders"]) in upload.asset_deps[dg.AssetKey("dbt_state_upload")]
    result = dg.materialize([_dbt_asset(), upload])
    assert result.success
    assert json.loads((store / "manifest.json").read_text(encoding="utf-8"))["metadata"]["invocation_id"] == "abc"
    assert (store / "run_results.json").exists()
    md = result.asset_materializations_for_node("dbt_state_upload")[0].metadata
    assert [u["name"] for u in md["uploaded"].value] == ["manifest.json", "run_results.json"]
    assert md["dbt_invocation_id"].value == "abc"


def test_upload_skipped_when_dbt_fails(tmp_path):
    proj, store = _project(tmp_path), tmp_path / "store"
    comp = mod.DbtArtifactsStoreComponent(asset_name="up", store_url=str(store), project_dir=str(proj),
                                          after_asset_keys=["dbt/orders"])
    result = dg.materialize([_dbt_asset(fail=True), *comp.build_defs(None).assets], raise_on_error=False)
    assert not result.success
    assert not store.exists()


def test_missing_manifest_fails_and_optional_files_are_skipped(tmp_path):
    proj = _project(tmp_path, with_results=False)
    copied = mod.upload_dbt_artifacts(str(proj / "target"), str(tmp_path / "s"))
    assert [c["name"] for c in copied] == ["manifest.json"]
    (proj / "target" / "manifest.json").unlink()
    with pytest.raises(FileNotFoundError, match="manifest.json"):
        mod.upload_dbt_artifacts(str(proj / "target"), str(tmp_path / "s"))


def test_download_at_load_fills_state_path(tmp_path):
    store = tmp_path / "store"
    store.mkdir()
    (store / "manifest.json").write_text('{"nodes": {}}', encoding="utf-8")
    proj = tmp_path / "proj"
    proj.mkdir()
    comp = mod.DbtArtifactsStoreComponent(asset_name="up", store_url=store.as_uri(), project_dir=str(proj),
                                          after_asset_keys=["dbt/orders"], download_at_load=True)
    comp.build_defs(None)
    assert (proj / "state" / "manifest.json").read_text(encoding="utf-8") == '{"nodes": {}}'
    assert not (proj / "state" / "run_results.json").exists()  # not in the store: skipped


def test_download_at_load_with_no_store_does_not_break_loading(tmp_path):
    comp = mod.DbtArtifactsStoreComponent(asset_name="up", store_url=str(tmp_path / "nothing-here"),
                                          project_dir=str(tmp_path), after_asset_keys=["a"], download_at_load=True)
    assert comp.build_defs(None).assets


def test_storage_options_env_vars(monkeypatch):
    monkeypatch.setenv("MY_KEY", "k1")
    assert mod._storage_options({"region_name": "us-east-1"}, {"key": "MY_KEY"}) == {
        "key": "k1", "client_kwargs": {"region_name": "us-east-1"}}
    with pytest.raises(ValueError, match="NOT_SET_VAR"):
        mod._storage_options(None, {"secret": "NOT_SET_VAR"})


def test_static_methods():
    assert mod.DbtArtifactsStoreComponent.download_dbt_artifacts is mod.download_dbt_artifacts
    assert "upload_dbt_artifacts" not in mod.DbtArtifactsStoreComponent.model_fields
