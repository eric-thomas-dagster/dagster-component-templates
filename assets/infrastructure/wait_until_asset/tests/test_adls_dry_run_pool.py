"""adls_path_exists (faked azure ContainerClient -- never a live storage account), minimum_size,
child_items, dry_run and pool."""
import pytest

from .conftest import materialize


class _NotFound(Exception):
    status_code = 404


class _FakeBlobClient:
    def __init__(self, store, name):
        self.store, self.name = store, name

    def get_blob_properties(self):
        if self.name not in self.store:
            raise _NotFound(self.name)
        return self.store[self.name]


class _FakeContainer:
    """store: blob name -> {"name", "size", "metadata"}. `sizes` lets a test grow a blob between polls."""

    def __init__(self, blobs):
        self.store = {}
        for name, size, *meta in blobs:
            self.store[name] = {"name": name, "size": size, "metadata": meta[0] if meta else {}}
        self.polls = 0

    def get_blob_client(self, name):
        self.polls += 1
        return _FakeBlobClient(self.store, name)

    def list_blobs(self, name_starts_with="", include=None):
        return [b for n, b in sorted(self.store.items()) if n.startswith(name_starts_with)]


def _component(mod, **kw):
    base = dict(asset_name="t", condition="adls_path_exists", azure_account_name="acct", azure_container="raw",
                poll_seconds=0.01, timeout_seconds=0.3)
    base.update(kw)
    return mod.WaitUntilAssetComponent(**base)


def _patch(monkeypatch, mod, container):
    built = []

    def _fake(component):
        built.append(component)
        return container

    monkeypatch.setattr(mod, "_azure_container_client", _fake)
    return built


def test_minimum_size_waits_on_5_byte_blob_and_passes_on_20_byte(mod, monkeypatch):
    container = _FakeContainer([("in/data.csv", 5)])
    _patch(monkeypatch, mod, container)
    small = materialize(_component(mod, azure_path="in/data.csv", minimum_size=10), raise_on_error=False)
    assert not small.success  # timed out: 5 bytes < 10

    container.store["in/data.csv"]["size"] = 20
    big = materialize(_component(mod, azure_path="in/data.csv", minimum_size=10))
    assert big.success


def test_minimum_size_met_after_the_blob_grows_between_polls(mod, monkeypatch):
    container = _FakeContainer([("in/data.csv", 5)])
    real_get = container.get_blob_client

    def growing(name):
        if container.polls >= 2:
            container.store["in/data.csv"]["size"] = 20
        return real_get(name)

    container.get_blob_client = growing
    _patch(monkeypatch, mod, container)
    result = materialize(_component(mod, azure_path="in/data.csv", minimum_size=10, timeout_seconds=5))
    assert result.success


def test_missing_file_waits_then_times_out(mod, monkeypatch):
    _patch(monkeypatch, mod, _FakeContainer([]))
    assert not materialize(_component(mod, azure_path="in/nope.csv"), raise_on_error=False).success


def test_child_items_false_passes_on_empty_hns_folder(mod, monkeypatch):
    _patch(monkeypatch, mod, _FakeContainer([("landing/empty", 0, {"hdi_isfolder": "true"})]))
    assert materialize(_component(mod, azure_path="landing/empty", child_items=False)).success


def test_child_items_false_waits_while_folder_has_items(mod, monkeypatch):
    _patch(monkeypatch, mod, _FakeContainer([("landing/f", 0, {"hdi_isfolder": "true"}), ("landing/f/a.csv", 3)]))
    assert not materialize(_component(mod, azure_path="landing/f", child_items=False), raise_on_error=False).success


def test_child_items_true_needs_at_least_one_item(mod, monkeypatch):
    _patch(monkeypatch, mod, _FakeContainer([("landing/empty", 0, {"hdi_isfolder": "true"})]))
    assert not materialize(_component(mod, azure_path="landing/empty", child_items=True), raise_on_error=False).success
    _patch(monkeypatch, mod, _FakeContainer([("landing/f/a.csv", 3)]))  # virtual folder (flat namespace)
    assert materialize(_component(mod, azure_path="landing/f", child_items=True)).success


def test_folder_unset_child_items_just_needs_to_exist(mod, monkeypatch):
    _patch(monkeypatch, mod, _FakeContainer([("landing/f/a.csv", 3)]))
    assert materialize(_component(mod, azure_path="landing/f/")).success


def test_wildcard_and_prefix_modes(mod, monkeypatch):
    container = _FakeContainer([("in/2026/a.txt", 50), ("in/2026/b.csv", 2), ("in/2026/c.csv", 30)])
    _patch(monkeypatch, mod, container)
    assert materialize(_component(mod, azure_path="in/2026/*.csv", azure_match_mode="wildcard", minimum_size=10)).success
    assert not materialize(
        _component(mod, azure_path="in/2026/*.csv", azure_match_mode="wildcard", minimum_size=100), raise_on_error=False,
    ).success
    assert materialize(_component(mod, azure_path="in/2026/b", azure_match_mode="prefix")).success


def test_adls_validation(mod):
    with pytest.raises(Exception, match="requires `azure_container`"):
        mod.WaitUntilAssetComponent(asset_name="t", condition="adls_path_exists", azure_account_name="a")
    with pytest.raises(Exception, match="requires `azure_account_name`"):
        mod.WaitUntilAssetComponent(asset_name="t", condition="adls_path_exists", azure_container="c", azure_path="p")
    with pytest.raises(Exception, match="all three"):
        mod.WaitUntilAssetComponent(
            asset_name="t", condition="adls_path_exists", azure_account_name="a", azure_container="c", azure_path="p",
            azure_tenant_id_env_var="T",
        )
    mod.WaitUntilAssetComponent(
        asset_name="t", condition="adls_path_exists", azure_connection_string_env_var="CS", azure_container="c", azure_path="p",
    )


def test_dry_run_returns_immediately_and_builds_no_client(mod, monkeypatch):
    built = _patch(monkeypatch, mod, _FakeContainer([]))
    component = _component(mod, azure_path="in/nope.csv", dry_run=True, timeout_seconds=60, poll_seconds=30)
    result = materialize(component)
    assert result.success
    assert built == []
    md = result.asset_materializations_for_node(result.all_node_events[0].node_name)[0].metadata
    assert md["dry_run"].value is True


def test_real_run_marks_dry_run_false(mod, tmp_path):
    f = tmp_path / "x.txt"
    f.write_text("hello", encoding="utf-8")
    result = materialize(mod.WaitUntilAssetComponent(asset_name="t", condition="file_exists", file_pattern=str(f)))
    md = result.asset_materializations_for_node(result.all_node_events[0].node_name)[0].metadata
    assert md["dry_run"].value is False


def test_file_exists_minimum_size(mod, tmp_path):
    f = tmp_path / "x.txt"
    f.write_text("12345", encoding="utf-8")
    small = mod.WaitUntilAssetComponent(
        asset_name="t", condition="file_exists", file_pattern=str(f), minimum_size=10, poll_seconds=0.01, timeout_seconds=0.2,
    )
    assert not materialize(small, raise_on_error=False).success
    f.write_text("x" * 20, encoding="utf-8")
    assert materialize(small).success


def test_pool_default_none_and_wires_through(mod):
    plain = mod.WaitUntilAssetComponent(asset_name="t", condition="delay", delay_seconds=1)
    assert plain.build_defs(context=None).assets[0].op.pool is None
    pooled = mod.WaitUntilAssetComponent(asset_name="t", condition="delay", delay_seconds=1, pool="waiters")
    assert pooled.build_defs(context=None).assets[0].op.pool == "waiters"


def test_azure_client_uses_sas_token(mod, monkeypatch):
    pytest.importorskip("azure.storage.blob")
    monkeypatch.setenv("SAS", "?sv=2024&sig=abc")
    component = _component(mod, azure_path="p", azure_sas_token_env_var="SAS")
    client = mod._azure_container_client(component)
    assert client.container_name == "raw"
    assert client.url.startswith("https://acct.blob.core.windows.net/raw")
