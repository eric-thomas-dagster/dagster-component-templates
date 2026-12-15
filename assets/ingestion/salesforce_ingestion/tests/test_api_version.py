"""api_version: any Salesforce API version string (e.g. '43.0', which a StreamSets
Salesforce origin migration pinned) is accepted and handed to simple_salesforce as
`version=`; unset keeps simple_salesforce's own default (no `version=` passed)."""
import sys

import dagster as dg
import pytest

from .conftest import FakeSalesforce, load_component_module, install_fake_dlt


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.mark.parametrize("raw,expected", [("'43.0'", "43.0"), ("'62.0'", "62.0"), ("v61.0", "61.0")])
def test_yaml_api_version_accepted(mod, raw, expected):
    comp = mod.SalesforceIngestionComponent.resolve_from_yaml(f"asset_name: a\napi_version: {raw}\n")
    assert comp.api_version == expected


def test_api_version_default_unset(mod):
    assert mod.SalesforceIngestionComponent(asset_name="a").api_version is None


@pytest.mark.parametrize("bad", ["abc", "43", "latest", ""])
def test_invalid_api_version_rejected(mod, bad):
    with pytest.raises(Exception, match="Salesforce API version"):
        mod.SalesforceIngestionComponent(asset_name="a", api_version=bad)


@pytest.mark.parametrize("api_version,expected_kwargs", [("43.0", {"version": "43.0"}), (None, {})])
def test_api_version_passed_to_simple_salesforce(mod, monkeypatch, api_version, expected_kwargs):
    install_fake_dlt(monkeypatch, mod)
    calls = []
    fake_client = FakeSalesforce(describe_by_object={})

    def _ctor(**kwargs):
        calls.append(kwargs)
        return fake_client

    monkeypatch.setattr(sys.modules["simple_salesforce"], "Salesforce", _ctor)
    comp = mod.SalesforceIngestionComponent(
        asset_name="sf", sf_objects=["Account"], username="u", password="p", security_token="t",
        api_version=api_version,
    )
    dg.materialize(comp.build_defs(context=None).assets, raise_on_error=False)
    assert len(calls) == 1
    extra = {k: v for k, v in calls[0].items() if k not in ("username", "password", "security_token")}
    assert extra == expected_kwargs
