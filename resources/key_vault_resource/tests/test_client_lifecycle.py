"""get/set/list_names reuse ONE SecretClient (and credential) per resource instance; both
are closed at teardown."""
import dagster as dg


def _resource(mod):
    return mod.KeyVaultResource(vault_url="https://kv.vault.azure.net")


def _materialize(mod, body):
    @dg.asset
    def uses_kv(kv: mod.KeyVaultResource):
        body(kv)

    return dg.materialize([uses_kv], resources={"kv": _resource(mod)}, raise_on_error=False)


def test_helpers_reuse_one_client_and_credential(mod, fake_azure):
    r = _resource(mod)
    assert r.get("a") == "v-a"
    assert r.try_get("b") == "v-b"
    r.set("c", "x")
    assert r.list_names() == ["a", "b"]
    assert len(fake_azure.clients) == 1 and len(fake_azure.credentials) == 1
    assert fake_azure.clients[0].credential is fake_azure.credentials[0]
    fake_azure.clients[0].close.assert_not_called()


def test_client_and_credential_closed_after_a_successful_run(mod, fake_azure):
    assert _materialize(mod, lambda kv: (kv.get("a"), kv.list_names())).success
    fake_azure.clients[0].close.assert_called_once_with()
    fake_azure.credentials[0].close.assert_called_once_with()


def test_closed_when_the_asset_fails(mod, fake_azure):
    def body(kv):
        kv.get("a")
        raise RuntimeError("boom")

    assert not _materialize(mod, body).success
    fake_azure.clients[0].close.assert_called_once_with()
    fake_azure.credentials[0].close.assert_called_once_with()


def test_teardown_is_a_noop_when_nothing_ran(mod, fake_azure):
    assert _materialize(mod, lambda kv: None).success
    assert fake_azure.clients == [] and fake_azure.credentials == []


def test_teardown_never_raises_and_still_closes_the_credential(mod, fake_azure):
    def body(kv):
        kv.get("a")
        fake_azure.clients[0].close.side_effect = RuntimeError("close failed")

    assert _materialize(mod, body).success
    fake_azure.credentials[0].close.assert_called_once_with()
