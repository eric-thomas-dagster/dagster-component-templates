"""Real, committed tests for three enhancements confirmed during an active customer
technical review this session (precision matters here, same as the 3-bug fix this builds on):

1. Managed Identity on Dagster+ Hybrid: `DefaultAzureCredential()` is still what gets
   constructed when tenant_id/client_id/client_secret are all unset -- the documented claim
   that a Hybrid agent's Managed Identity authenticates with no stored secret stays provably
   true over time, not just asserted in a docstring.
2. Sovereign cloud support (`azure_cloud: 'public'|'government'|'china'`): confirmed against
   the real, installed azure-identity/azure-mgmt-core packages (AzureAuthorityHosts /
   azure.mgmt.core.tools.AzureClouds each define exactly public/government/china -- no
   'germany' member in either, since that sovereign cloud was decommissioned by Microsoft).
   'public' (the default) must be byte-identical to pre-change behavior: no `authority`/
   `cloud_setting` kwarg passed at all.
3. Duplicate-run guard on the direct `pipelines.create_run` path: the Data-Factory-native
   trigger path already no-ops when its trigger is already running; `create_run` had no
   equivalent check at all. Best-effort (check-then-trigger, not a lock), same honestly
   acknowledged limitation as everywhere else in this repo.
"""
import importlib.util
import pathlib
import sys
import types

import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_COMPONENT_PY = _HERE / "component.py"
_spec = importlib.util.spec_from_file_location("adf_mi_sovereign_dedup_test", _COMPONENT_PY)
assert _spec is not None and _spec.loader is not None
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


# ── Fake azure SDK (real package isn't installed in this test environment) ─────────────────

class _FakeClientSecretCredential:
    def __init__(self, tenant_id, client_id, client_secret, **kwargs):
        self.tenant_id = tenant_id
        self.client_id = client_id
        self.client_secret = client_secret
        self.kwargs = kwargs


class _FakeDefaultAzureCredential:
    def __init__(self, **kwargs):
        self.kwargs = kwargs


class _FakeAzureAuthorityHosts:
    AZURE_PUBLIC_CLOUD = "login.microsoftonline.com"
    AZURE_GOVERNMENT = "login.microsoftonline.us"
    AZURE_CHINA = "login.chinacloudapi.cn"


class _FakeAzureClouds:
    AZURE_PUBLIC_CLOUD = "AzureClouds.AZURE_PUBLIC_CLOUD"
    AZURE_US_GOVERNMENT = "AzureClouds.AZURE_US_GOVERNMENT"
    AZURE_CHINA_CLOUD = "AzureClouds.AZURE_CHINA_CLOUD"


class _FakeDataFactoryManagementClient:
    """Records every construction so tests can assert on credential + cloud_setting."""
    last_instance = None

    def __init__(self, credential, subscription_id, **kwargs):
        self.credential = credential
        self.subscription_id = subscription_id
        self.kwargs = kwargs
        _FakeDataFactoryManagementClient.last_instance = self


class _FakeRunFilterParameters:
    def __init__(self, last_updated_after=None, last_updated_before=None, filters=None):
        self.last_updated_after = last_updated_after
        self.last_updated_before = last_updated_before
        self.filters = filters


class _FakeRunQueryFilter:
    def __init__(self, operand=None, operator=None, values_property=None):
        self.operand = operand
        self.operator = operator
        self.values_property = values_property


class _FakeRunQueryFilterOperand:
    PIPELINE_NAME = "PipelineName"


class _FakeRunQueryFilterOperator:
    EQUALS = "Equals"


@pytest.fixture(autouse=True)
def _fake_azure_sdk(monkeypatch):
    def _ensure_module(name, parent_name=None, parent_attr=None):
        if name in sys.modules:
            m = sys.modules[name]
        else:
            m = types.ModuleType(name)
            monkeypatch.setitem(sys.modules, name, m)
            if parent_name is not None:
                monkeypatch.setattr(sys.modules[parent_name], parent_attr, m, raising=False)
        return m

    azure_mod = _ensure_module("azure")
    _ensure_module("azure.mgmt", "azure", "mgmt")
    df_mod = _ensure_module("azure.mgmt.datafactory", "azure.mgmt", "datafactory")
    models_mod = _ensure_module("azure.mgmt.datafactory.models", "azure.mgmt.datafactory", "models")
    identity_mod = _ensure_module("azure.identity", "azure", "identity")
    core_mod = _ensure_module("azure.mgmt.core", "azure.mgmt", "core")
    tools_mod = _ensure_module("azure.mgmt.core.tools", "azure.mgmt.core", "tools")

    identity_mod.ClientSecretCredential = _FakeClientSecretCredential
    identity_mod.DefaultAzureCredential = _FakeDefaultAzureCredential
    identity_mod.AzureAuthorityHosts = _FakeAzureAuthorityHosts
    tools_mod.AzureClouds = _FakeAzureClouds
    df_mod.DataFactoryManagementClient = _FakeDataFactoryManagementClient
    models_mod.RunFilterParameters = _FakeRunFilterParameters
    models_mod.RunQueryFilter = _FakeRunQueryFilter
    models_mod.RunQueryFilterOperand = _FakeRunQueryFilterOperand
    models_mod.RunQueryFilterOperator = _FakeRunQueryFilterOperator
    _FakeDataFactoryManagementClient.last_instance = None


# ── 1. Managed Identity: DefaultAzureCredential is still what gets constructed ──────────────

def test_default_azure_credential_used_when_all_three_env_vars_unset():
    credential, cloud_setting = mod._build_azure_credential_and_cloud(
        "public", None, None, None,
    )
    assert isinstance(credential, _FakeDefaultAzureCredential)
    assert cloud_setting is None


def test_client_secret_credential_used_when_all_three_values_present():
    credential, _ = mod._build_azure_credential_and_cloud(
        "public", "tenant-1", "client-1", "secret-1",
    )
    assert isinstance(credential, _FakeClientSecretCredential)
    assert (credential.tenant_id, credential.client_id, credential.client_secret) == (
        "tenant-1", "client-1", "secret-1",
    )


def test_default_azure_credential_used_when_only_some_of_the_three_are_present():
    # Partial config (e.g. tenant_id set but not client_secret) falls back to
    # DefaultAzureCredential, same as today -- not a partial/broken ClientSecretCredential.
    credential, _ = mod._build_azure_credential_and_cloud("public", "tenant-1", "client-1", None)
    assert isinstance(credential, _FakeDefaultAzureCredential)


# ── 2. Sovereign cloud support ───────────────────────────────────────────────────────────

def test_public_cloud_is_byte_identical_to_prior_behavior_no_extra_kwargs():
    credential, cloud_setting = mod._build_azure_credential_and_cloud(
        "public", None, None, None,
    )
    assert cloud_setting is None
    assert credential.kwargs == {}  # no `authority` kwarg at all for the default cloud


def test_government_cloud_wires_the_real_authority_and_cloud_setting():
    credential, cloud_setting = mod._build_azure_credential_and_cloud(
        "government", None, None, None,
    )
    assert credential.kwargs == {"authority": "login.microsoftonline.us"}
    assert cloud_setting == _FakeAzureClouds.AZURE_US_GOVERNMENT


def test_china_cloud_wires_the_real_authority_and_cloud_setting():
    credential, cloud_setting = mod._build_azure_credential_and_cloud(
        "china", None, None, None,
    )
    assert credential.kwargs == {"authority": "login.chinacloudapi.cn"}
    assert cloud_setting == _FakeAzureClouds.AZURE_CHINA_CLOUD


def test_government_cloud_also_wires_authority_for_client_secret_credential():
    credential, cloud_setting = mod._build_azure_credential_and_cloud(
        "government", "tenant-1", "client-1", "secret-1",
    )
    assert isinstance(credential, _FakeClientSecretCredential)
    assert credential.kwargs == {"authority": "login.microsoftonline.us"}
    assert cloud_setting == _FakeAzureClouds.AZURE_US_GOVERNMENT


def test_invalid_azure_cloud_raises_a_clear_error_no_germany_option():
    with pytest.raises(ValueError, match="azure_cloud must be one of"):
        mod._build_azure_credential_and_cloud("germany", None, None, None)


def test_get_adf_client_passes_cloud_setting_kwarg_only_when_non_public():
    mod._get_adf_client("sub-1", None, None, None, azure_cloud="public")
    assert _FakeDataFactoryManagementClient.last_instance.kwargs == {}

    mod._get_adf_client("sub-1", None, None, None, azure_cloud="government")
    assert _FakeDataFactoryManagementClient.last_instance.kwargs == {
        "cloud_setting": _FakeAzureClouds.AZURE_US_GOVERNMENT,
    }


def test_resource_get_client_reads_azure_cloud_field():
    resource = mod.AzureDataFactoryResource(
        subscription_id="sub-1", resource_group_name="rg-1", factory_name="factory-1",
        azure_cloud="china",
    )
    resource.get_client()
    assert _FakeDataFactoryManagementClient.last_instance.kwargs == {
        "cloud_setting": _FakeAzureClouds.AZURE_CHINA_CLOUD,
    }


def test_resource_azure_cloud_defaults_to_public():
    resource = mod.AzureDataFactoryResource(
        subscription_id="sub-1", resource_group_name="rg-1", factory_name="factory-1",
    )
    assert resource.azure_cloud == "public"
    resource.get_client()
    assert _FakeDataFactoryManagementClient.last_instance.kwargs == {}


def test_get_adf_client_component_method_reads_workspace_azure_cloud_without_signature_change():
    """get_adf_client's own public signature is unchanged (no azure_cloud parameter) so an
    existing subclass override keeps working -- it reads self.workspace.azure_cloud instead."""
    component = mod.AzureDataFactoryComponent(
        workspace=mod.AzureDataFactoryResource(
            subscription_id="sub-1", resource_group_name="rg-1", factory_name="factory-1",
            azure_cloud="government",
        ),
        import_pipelines=True, import_triggers=False,
    )
    component.get_adf_client("sub-1", None, None, None)
    assert _FakeDataFactoryManagementClient.last_instance.kwargs == {
        "cloud_setting": _FakeAzureClouds.AZURE_US_GOVERNMENT,
    }


# ── 3. Duplicate-run guard ───────────────────────────────────────────────────────────────

class _FakeRun:
    def __init__(self, status, run_id):
        self.status = status
        self.run_id = run_id
        self.run_start = None
        self.run_end = None
        self.message = None


class _FakeRunsResponse:
    def __init__(self, runs):
        self.value = runs


class _FakePipelineRunsClient:
    def __init__(self, runs):
        self._runs = runs
        self.calls = []

    def query_by_factory(self, rg, factory, filter_params):
        self.calls.append((rg, factory, filter_params))
        return _FakeRunsResponse(self._runs)


class _FakeAdfClient:
    def __init__(self, runs):
        self.pipeline_runs = _FakePipelineRunsClient(runs)


def test_find_active_pipeline_run_returns_none_when_no_runs():
    client = _FakeAdfClient([])
    assert mod._find_active_pipeline_run(client, "rg-1", "factory-1", "my_pipeline") is None


def test_find_active_pipeline_run_returns_none_when_all_terminal():
    client = _FakeAdfClient([_FakeRun("Succeeded", "run-1"), _FakeRun("Failed", "run-2")])
    assert mod._find_active_pipeline_run(client, "rg-1", "factory-1", "my_pipeline") is None


def test_find_active_pipeline_run_returns_the_active_run():
    client = _FakeAdfClient([_FakeRun("Succeeded", "run-1"), _FakeRun("InProgress", "run-2")])
    active = mod._find_active_pipeline_run(client, "rg-1", "factory-1", "my_pipeline")
    assert active is not None and active.run_id == "run-2"


def test_find_active_pipeline_run_filters_by_pipeline_name():
    client = _FakeAdfClient([_FakeRun("InProgress", "run-1")])
    mod._find_active_pipeline_run(client, "rg-1", "factory-1", "my_pipeline")
    rg, factory, filter_params = client.pipeline_runs.calls[0]
    assert (rg, factory) == ("rg-1", "factory-1")
    assert len(filter_params.filters) == 1
    assert filter_params.filters[0].values_property == ["my_pipeline"]
    assert filter_params.filters[0].operand == "PipelineName"
    assert filter_params.filters[0].operator == "Equals"


def test_pipeline_asset_skips_create_run_when_an_active_run_exists():
    AzureDataFactoryComponent = mod.AzureDataFactoryComponent
    AzureDataFactoryResource = mod.AzureDataFactoryResource

    create_run_calls = []

    class _Pipelines:
        def create_run(self, rg, factory, name, **kwargs):
            create_run_calls.append(name)
            raise AssertionError("create_run should have been skipped -- an active run exists")

    class _FullFakeClient:
        def __init__(self):
            self.pipelines = _Pipelines()
            self.pipeline_runs = _FakePipelineRunsClient([_FakeRun("InProgress", "already-running-1")])
            self.pipeline_runs.get = lambda rg, factory, run_id: _FakeRun("Succeeded", run_id)

    fake = _FullFakeClient()

    class _DemoComponent(AzureDataFactoryComponent):
        def get_adf_client(self, subscription_id, tenant_id, client_id, client_secret):
            return fake

    component = _DemoComponent(
        workspace=AzureDataFactoryResource(
            subscription_id="sub-1", resource_group_name="rg-1", factory_name="factory-1",
        ),
        import_pipelines=True, import_triggers=False, polling_sensor=False,
    )

    defs = mod._build_adf_defs(
        pipelines=[{"name": "my_pipeline", "description": "", "parameters": [], "activities_count": 0}],
        trigger_names=[],
        subscription_id="sub-1", resource_group_name="rg-1", factory_name="factory-1",
        tenant_id=None, client_id=None, client_secret=None,
        group_name="azure_data_factory",
        import_pipelines=True, import_triggers=False,
        generate_sensor=False, poll_interval_seconds=60,
        filter_by_name_pattern=None, exclude_name_pattern=None,
        get_client_fn=component.get_adf_client,
    )
    asset_def = defs.assets[0]
    import dagster as dg
    result = list(dg.materialize([asset_def]).get_asset_materialization_events())
    assert not create_run_calls
    metadata = result[-1].materialization.metadata
    assert (metadata["outcome"].text, metadata["run_id"].text, metadata["status"].text) == ("joined_active_run", "already-running-1", "Succeeded")


def test_pipeline_asset_proceeds_normally_when_no_active_run():
    AzureDataFactoryComponent = mod.AzureDataFactoryComponent
    AzureDataFactoryResource = mod.AzureDataFactoryResource

    create_run_calls = []

    class _CreatedRun:
        run_id = "new-run-1"

    class _Pipelines:
        def create_run(self, rg, factory, name, **kwargs):
            create_run_calls.append(name)
            return _CreatedRun()

    class _PipelineRunsGet:
        def get(self, rg, factory, run_id):
            return _FakeRun("Succeeded", run_id)

    class _FullFakeClient:
        def __init__(self):
            self.pipelines = _Pipelines()
            query_client = _FakePipelineRunsClient([])  # no active runs
            query_client.get = _PipelineRunsGet().get
            self.pipeline_runs = query_client

    fake = _FullFakeClient()

    class _DemoComponent(AzureDataFactoryComponent):
        def get_adf_client(self, subscription_id, tenant_id, client_id, client_secret):
            return fake

    component = _DemoComponent(
        workspace=AzureDataFactoryResource(
            subscription_id="sub-1", resource_group_name="rg-1", factory_name="factory-1",
        ),
        import_pipelines=True, import_triggers=False, polling_sensor=False,
    )

    defs = mod._build_adf_defs(
        pipelines=[{"name": "my_pipeline", "description": "", "parameters": [], "activities_count": 0}],
        trigger_names=[],
        subscription_id="sub-1", resource_group_name="rg-1", factory_name="factory-1",
        tenant_id=None, client_id=None, client_secret=None,
        group_name="azure_data_factory",
        import_pipelines=True, import_triggers=False,
        generate_sensor=False, poll_interval_seconds=60,
        filter_by_name_pattern=None, exclude_name_pattern=None,
        get_client_fn=component.get_adf_client,
    )
    asset_def = defs.assets[0]
    import dagster as dg
    result = list(dg.materialize([asset_def]).get_asset_materialization_events())
    assert create_run_calls == ["my_pipeline"]
    outcome = result[-1].materialization.metadata.get("outcome")
    assert outcome is None  # the normal success path doesn't set "outcome" at all
