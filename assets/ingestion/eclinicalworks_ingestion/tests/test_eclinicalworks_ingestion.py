"""EClinicalWorksIngestionComponent: build_defs, pagination config, destination
resolution, resource validation, and the environment-vs-data error-class split.
Real HTTP call never made here -- rest_api_source is only built, then materialized
against a faked dlt.pipeline().run() that never iterates the resource generators
(plus faked discovery/token HTTP calls); same convention as auth0_management_ingestion's
tests. The JWT itself is tested for real (signed + decoded) in
test_eclinicalworks_smart_auth.py.
"""
import dagster as dg
import pytest
import requests

from .conftest import install_fake_dlt_and_http, load_component_module, generate_rsa_keypair

mod = load_component_module()


def _base_kwargs(private_key):
    return dict(
        asset_name="test_asset",
        base_url="https://fhir4.eclinicalworks.com/fhir/r4/PRACTICE1",
        client_id="client-123",
        private_key=private_key,
    )


def _materialize(monkeypatch, **overrides):
    private_pem, _ = generate_rsa_keypair()
    fake_pipeline = install_fake_dlt_and_http(monkeypatch, mod)
    kwargs = _base_kwargs(private_pem)
    kwargs.update(overrides)
    component = mod.EClinicalWorksIngestionComponent(**kwargs)
    defs = component.build_defs(context=None)
    dg.materialize(list(defs.assets), resources=defs.resources)
    return fake_pipeline


def test_build_defs_single_shape_materializes(monkeypatch):
    fake_pipeline = _materialize(monkeypatch, resources="Patient,Encounter")
    assert len(fake_pipeline.run_calls) == 1


def test_multi_asset_shape_builds_one_asset_per_resource(monkeypatch):
    private_pem, _ = generate_rsa_keypair()
    component = mod.EClinicalWorksIngestionComponent(
        **_base_kwargs(private_pem), resources="Patient,Encounter", asset_shape="multi_asset",
    )
    defs = component.build_defs(context=None)
    keys = {k.to_user_string() for spec in defs.assets for k in spec.keys}
    assert "test_asset_Patient" in keys and "test_asset_Encounter" in keys


def test_unknown_resource_raises_clear_error():
    private_pem, _ = generate_rsa_keypair()
    with pytest.raises(ValueError, match="unrecognized FHIR resource type"):
        mod.EClinicalWorksIngestionComponent(**_base_kwargs(private_pem), resources="Patient,NotARealResource")


def test_known_resources_all_validate():
    private_pem, _ = generate_rsa_keypair()
    all_resources = ",".join(sorted(mod._FHIR_RESOURCE_TYPES))
    component = mod.EClinicalWorksIngestionComponent(**_base_kwargs(private_pem), resources=all_resources)
    assert len(component.resources.split(",")) == len(mod._FHIR_RESOURCE_TYPES)


def test_practice_code_appended_to_base_url():
    private_pem, _ = generate_rsa_keypair()
    component = mod.EClinicalWorksIngestionComponent(
        asset_name="t", base_url="https://fhir4.eclinicalworks.com/fhir/r4", client_id="c",
        private_key=private_pem, practice_code="PRACTICE1",
    )
    assert component._resolved_base_url() == "https://fhir4.eclinicalworks.com/fhir/r4/PRACTICE1"


def test_base_url_used_as_is_without_practice_code():
    private_pem, _ = generate_rsa_keypair()
    component = mod.EClinicalWorksIngestionComponent(**_base_kwargs(private_pem))
    assert component._resolved_base_url() == "https://fhir4.eclinicalworks.com/fhir/r4/PRACTICE1"


def test_rest_api_config_uses_fhir_bundle_pagination_and_data_selector():
    private_pem, _ = generate_rsa_keypair()
    component = mod.EClinicalWorksIngestionComponent(**_base_kwargs(private_pem), resources="Patient")
    config = component._build_rest_api_config(["Patient"], "fake-token")
    assert config["resources"][0]["endpoint"]["path"] == "/Patient"
    assert config["resources"][0]["endpoint"]["data_selector"] == "entry[*].resource"
    paginator = config["client"]["paginator"]
    assert paginator is not None


def test_pagination_follows_real_fhir_bundle_next_link():
    """Exercises the actual JSONLinkPaginator against a realistic FHIR Bundle shape
    (link[] array with relation/url entries) -- proves the filter-expression
    next_url_path really extracts the "next" relation's url, not just that a
    paginator object was constructed."""
    from unittest.mock import MagicMock

    private_pem, _ = generate_rsa_keypair()
    component = mod.EClinicalWorksIngestionComponent(**_base_kwargs(private_pem), resources="Patient")
    config = component._build_rest_api_config(["Patient"], "fake-token")
    paginator = config["client"]["paginator"]

    bundle = {
        "resourceType": "Bundle",
        "entry": [{"resource": {"resourceType": "Patient", "id": "1"}}],
        "link": [
            {"relation": "self", "url": "https://fhir4.eclinicalworks.com/fhir/r4/PRACTICE1/Patient?page=1"},
            {"relation": "next", "url": "https://fhir4.eclinicalworks.com/fhir/r4/PRACTICE1/Patient?page=2"},
        ],
    }
    fake_response = MagicMock()
    fake_response.json.return_value = bundle
    paginator.update_state(fake_response, data=bundle["entry"])
    assert paginator._next_reference == "https://fhir4.eclinicalworks.com/fhir/r4/PRACTICE1/Patient?page=2"


def test_pagination_stops_when_no_next_link():
    from unittest.mock import MagicMock

    private_pem, _ = generate_rsa_keypair()
    component = mod.EClinicalWorksIngestionComponent(**_base_kwargs(private_pem), resources="Patient")
    config = component._build_rest_api_config(["Patient"], "fake-token")
    paginator = config["client"]["paginator"]

    bundle = {
        "resourceType": "Bundle",
        "entry": [],
        "link": [{"relation": "self", "url": "https://x/Patient?page=3"}],
    }
    fake_response = MagicMock()
    fake_response.json.return_value = bundle
    paginator.update_state(fake_response, data=[])
    assert paginator._next_reference is None


def test_page_size_sets_count_param():
    private_pem, _ = generate_rsa_keypair()
    component = mod.EClinicalWorksIngestionComponent(**_base_kwargs(private_pem), resources="Patient", page_size=50)
    config = component._build_rest_api_config(["Patient"], "fake-token")
    assert config["resources"][0]["endpoint"]["params"]["_count"] == 50


def test_destination_defaults_to_duckdb():
    private_pem, _ = generate_rsa_keypair()
    component = mod.EClinicalWorksIngestionComponent(**_base_kwargs(private_pem))
    assert component._resolve_destination() == "duckdb"


def test_token_acquisition_failure_raises_environment_error_not_quarantine(monkeypatch):
    """A failed token exchange (e.g. bad credentials, network error) is an
    environment/auth error -- it must surface as a run failure Dagster's own
    retry_policy can act on, never silently treated as a bad-data case."""
    private_pem, _ = generate_rsa_keypair()

    class FailingResp:
        def raise_for_status(self):
            raise requests.HTTPError("401 unauthorized")

    monkeypatch.setattr(requests, "get", lambda *a, **kw: FailingResp())
    monkeypatch.setattr(requests, "post", lambda *a, **kw: FailingResp())

    component = mod.EClinicalWorksIngestionComponent(**_base_kwargs(private_pem))
    defs = component.build_defs(context=None)
    with pytest.raises(RuntimeError, match="environment/auth error"):
        dg.materialize(list(defs.assets), resources=defs.resources)


def test_retry_policy_backoff_fixed_builds_without_crash(monkeypatch):
    """The exact regression class fixed repo-wide this session -- 'fixed' must not
    raise KeyError('FIXED')."""
    fake_pipeline = _materialize(
        monkeypatch, resources="Patient", retry_policy_max_retries=2, retry_policy_backoff="fixed",
    )
    assert len(fake_pipeline.run_calls) == 1


def test_extra_resource_types_allows_a_resource_outside_the_builtin_list():
    private_pem, _ = generate_rsa_keypair()
    component = mod.EClinicalWorksIngestionComponent(
        **_base_kwargs(private_pem), resources="Patient,Practitioner", extra_resource_types=["Practitioner"],
    )
    assert component.resources == "Patient,Practitioner"


def test_extra_resource_types_does_not_relax_validation_for_other_unknowns():
    private_pem, _ = generate_rsa_keypair()
    with pytest.raises(ValueError, match="unrecognized FHIR resource type"):
        mod.EClinicalWorksIngestionComponent(
            **_base_kwargs(private_pem), resources="Patient,NotARealResource", extra_resource_types=["Practitioner"],
        )


def test_write_disposition_defaults_to_merge_keyed_on_id():
    private_pem, _ = generate_rsa_keypair()
    component = mod.EClinicalWorksIngestionComponent(**_base_kwargs(private_pem), resources="Patient")
    config = component._build_rest_api_config(["Patient"], "fake-token")
    assert config["resources"][0]["write_disposition"] == "merge"
    assert config["resources"][0]["primary_key"] == "id"


def test_write_disposition_append_sets_no_primary_key():
    private_pem, _ = generate_rsa_keypair()
    component = mod.EClinicalWorksIngestionComponent(**_base_kwargs(private_pem), resources="Patient", write_disposition="append")
    config = component._build_rest_api_config(["Patient"], "fake-token")
    assert config["resources"][0]["write_disposition"] == "append"
    assert "primary_key" not in config["resources"][0]


def test_asset_key_by_resource_overrides_the_default_multi_asset_key():
    private_pem, _ = generate_rsa_keypair()
    component = mod.EClinicalWorksIngestionComponent(
        **_base_kwargs(private_pem), resources="Patient,Encounter", asset_shape="multi_asset",
        asset_key_by_resource={"Patient": "fhir/patients"},
    )
    defs = component.build_defs(context=None)
    keys = {k.to_user_string() for spec in defs.assets for k in spec.keys}
    assert "fhir/patients" in keys
    assert "test_asset_Encounter" in keys
    assert "test_asset_Patient" not in keys


def test_asset_key_by_resource_materializes_under_the_overridden_key(monkeypatch):
    private_pem, _ = generate_rsa_keypair()
    install_fake_dlt_and_http(monkeypatch, mod)
    component = mod.EClinicalWorksIngestionComponent(
        **_base_kwargs(private_pem), resources="Patient", asset_shape="multi_asset",
        asset_key_by_resource={"Patient": "fhir/patients"}, persist_only=True,
    )
    defs = component.build_defs(context=None)
    result = dg.materialize(list(defs.assets), resources=defs.resources)
    materialized_keys = {e.asset_key for e in result.get_asset_materialization_events()}
    assert dg.AssetKey.from_user_string("fhir/patients") in materialized_keys


def test_explicit_token_endpoint_skips_discovery(monkeypatch):
    discovery_called = {"value": False}

    def fake_get(*a, **kw):
        discovery_called["value"] = True
        raise AssertionError("discovery should not be called when token_endpoint is set explicitly")

    monkeypatch.setattr(requests, "get", fake_get)
    monkeypatch.setattr(requests, "post", lambda *a, **kw: type("R", (), {"raise_for_status": lambda self: None, "json": lambda self: {"access_token": "tok"}})())

    private_pem, _ = generate_rsa_keypair()
    component = mod.EClinicalWorksIngestionComponent(
        **_base_kwargs(private_pem), token_endpoint="https://fhir4.eclinicalworks.com/oauth/token",
    )
    token = component._get_access_token()
    assert token == "tok"
    assert discovery_called["value"] is False
