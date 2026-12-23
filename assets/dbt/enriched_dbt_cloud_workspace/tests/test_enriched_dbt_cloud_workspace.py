"""Committed regression tests for the changes made to
EnrichedDbtCloudWorkspaceComponent in response to a customer report that
dbt-mesh cross-project lineage overrides were fragile, and that automation
conditions could only be changed by patching the component:

1. Per-model `meta.dagster.automation_condition` support -- this component
   previously had NONE at all (unlike its Core sibling); the base
   DbtCloudComponent's translator only reads the older, narrower
   `meta.dagster.auto_materialize_policy: {type: eager|lazy}` shape.
2. `default_automation_condition` -- a YAML-settable fallback, lowest
   precedence (per-model meta, freshness-failure, lag-tolerance all win).
3. `external_packages` mesh stub keys now go through this component's own
   configured translator (`get_asset_spec`) instead of a bare model-name
   guess, so they respect schema nesting like every other dagster-dbt key.
4. `asset_overrides` can be keyed by dbt `unique_id` in addition to the
   serialized AssetKey string, and its `asset_key:` field can force a
   mesh stub's own key to a specific value when the two projects'
   manifests resolve the same model's `config.schema` differently (a
   real customer-reported cross-manifest mismatch the translator fix
   alone can't close).
5. `_build_child_map`: dbt v2 / Fusion manifests omit the top-level
   `child_map` key entirely (confirmed against dagster_dbt's own identical
   workaround) -- include_exposures/include_metrics/include_semantic_models
   must still find their children by walking `depends_on.nodes` instead.
6. `_patch_dbt_selector_for_missing_config`: a real customer bug (hooks
   with no `config` block crashed `select`/`exclude` resolution with
   `AttributeError: 'NoneType' object has no attribute 'enabled'` --
   dagster_dbt's manifest-selection shim doesn't default `config` the way
   dbt-core's own node parsing does). Applies once, idempotent, fixes the
   exact crash end-to-end via `dagster_dbt.utils._select_unique_ids_from_manifest`.
"""
import dagster as dg
import pytest

from .conftest import load_component_module, make_component, requires_dagster_dbt

pytestmark = requires_dagster_dbt


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def component(mod):
    from dagster_dbt import DbtCloudWorkspace

    workspace = DbtCloudWorkspace(account_id=1, token="fake-token", project_id=1, environment_id=1)
    return make_component(mod, workspace=workspace)


def _model_spec(mod, unique_id: str, key=("my_model",)) -> dg.AssetSpec:
    return dg.AssetSpec(key=dg.AssetKey(list(key)), metadata={mod._UNIQUE_ID_KEY: unique_id})


# --- per-model meta.dagster.automation_condition (new capability) ------

def test_per_model_meta_automation_condition_now_works(mod, component):
    """Previously a no-op in this component -- the only way to set a
    per-model automation condition was patching the component itself."""
    manifest = {
        "nodes": {
            "model.test_project.my_model": {
                "resource_type": "model",
                "unique_id": "model.test_project.my_model",
                "meta": {"dagster": {"automation_condition": {"preset": "on_missing"}}},
                "config": {},
            }
        }
    }
    spec = _model_spec(mod, "model.test_project.my_model")
    enriched = component._enrich_spec(spec, manifest)
    assert enriched.automation_condition == dg.AutomationCondition.on_missing()


# --- default_automation_condition precedence ---------------------------

def test_default_automation_condition_applies_when_nothing_else_set(mod, component):
    component.default_automation_condition = {"preset": "eager"}
    manifest = {
        "nodes": {
            "model.test_project.my_model": {
                "resource_type": "model",
                "unique_id": "model.test_project.my_model",
                "meta": {},
                "config": {},
            }
        }
    }
    spec = _model_spec(mod, "model.test_project.my_model")
    enriched = component._enrich_spec(spec, manifest)
    assert enriched.automation_condition == dg.AutomationCondition.eager()


def test_default_automation_condition_does_not_override_per_model_meta(mod, component):
    component.default_automation_condition = {"preset": "eager"}
    manifest = {
        "nodes": {
            "model.test_project.my_model": {
                "resource_type": "model",
                "unique_id": "model.test_project.my_model",
                "meta": {"dagster": {"automation_condition": {"preset": "on_missing"}}},
                "config": {},
            }
        }
    }
    spec = _model_spec(mod, "model.test_project.my_model")
    enriched = component._enrich_spec(spec, manifest)
    assert enriched.automation_condition == dg.AutomationCondition.on_missing()


def test_default_automation_condition_does_not_override_freshness_failed(mod, component):
    component.derive_freshness_policies = True
    component.auto_trigger_on_freshness_failure = True
    component.default_automation_condition = {"preset": "eager"}
    manifest = {
        "nodes": {
            "model.test_project.my_model": {
                "resource_type": "model",
                "unique_id": "model.test_project.my_model",
                "meta": {},
                "config": {"freshness": {"build_after": {"count": 1, "period": "hour"}}},
            }
        }
    }
    spec = _model_spec(mod, "model.test_project.my_model")
    enriched = component._enrich_spec(spec, manifest)
    assert enriched.automation_condition == dg.AutomationCondition.freshness_failed()


def test_no_default_automation_condition_leaves_it_unset(mod, component):
    manifest = {
        "nodes": {
            "model.test_project.my_model": {
                "resource_type": "model",
                "unique_id": "model.test_project.my_model",
                "meta": {},
                "config": {},
            }
        }
    }
    spec = _model_spec(mod, "model.test_project.my_model")
    enriched = component._enrich_spec(spec, manifest)
    assert enriched.automation_condition is None


# --- external_packages mesh stub key fix --------------------------------

def test_external_package_stub_key_respects_configured_schema(mod, component):
    """Regression test for the actual reported bug: the old bare-alias
    fallback ignored a model's configured schema entirely, so the stub key
    never matched the upstream project's real, schema-nested published key."""
    component.external_packages = ["shared_core"]
    manifest = {
        "nodes": {
            "model.shared_core.customer_summary": {
                "resource_type": "model",
                "unique_id": "model.shared_core.customer_summary",
                "package_name": "shared_core",
                "name": "customer_summary",
                "alias": "customer_summary",
                "description": "Shared customer summary.",
                "meta": {},
                "config": {"schema": "shared"},
                "depends_on": {"nodes": []},
                "fqn": ["shared_core", "customer_summary"],
            }
        }
    }
    specs = component._build_external_package_specs(manifest)
    assert len(specs) == 1
    assert specs[0].key == dg.AssetKey(["shared", "customer_summary"])


def test_external_package_stub_key_honors_meta_asset_key_override(mod, component):
    component.external_packages = ["shared_core"]
    manifest = {
        "nodes": {
            "model.shared_core.customer_summary": {
                "resource_type": "model",
                "unique_id": "model.shared_core.customer_summary",
                "package_name": "shared_core",
                "name": "customer_summary",
                "alias": "customer_summary",
                "meta": {"dagster": {"asset_key": ["custom", "key"]}},
                "config": {"schema": "shared"},
                "depends_on": {"nodes": []},
                "fqn": ["shared_core", "customer_summary"],
            }
        }
    }
    specs = component._build_external_package_specs(manifest)
    assert len(specs) == 1
    assert specs[0].key == dg.AssetKey(["custom", "key"])


def test_external_package_stub_key_no_schema_matches_bare_name(mod, component):
    """No configured schema: translator and the old bare-alias fallback
    agree -- confirms the fix is a no-op for the common unnested case."""
    component.external_packages = ["shared_core"]
    manifest = {
        "nodes": {
            "model.shared_core.widget": {
                "resource_type": "model",
                "unique_id": "model.shared_core.widget",
                "package_name": "shared_core",
                "name": "widget",
                "alias": "widget",
                "meta": {},
                "config": {},
                "depends_on": {"nodes": []},
                "fqn": ["shared_core", "widget"],
            }
        }
    }
    specs = component._build_external_package_specs(manifest)
    assert len(specs) == 1
    assert specs[0].key == dg.AssetKey(["widget"])


# --- asset_overrides unique_id lookup -----------------------------------

def test_resolve_override_deps_by_unique_id(mod):
    overrides = {
        "model.shared_core.customer_summary": mod.AssetOverride(depends_on=["ext/thing"]),
    }
    result = mod._resolve_override_deps(
        overrides, lookup_key="shared/customer_summary", unique_id="model.shared_core.customer_summary"
    )
    assert result == [dg.AssetKey(["ext", "thing"])]


def test_resolve_override_deps_by_asset_key_string_still_works(mod):
    overrides = {
        "shared/customer_summary": mod.AssetOverride(depends_on=["ext/thing"]),
    }
    result = mod._resolve_override_deps(
        overrides, lookup_key="shared/customer_summary", unique_id="model.shared_core.customer_summary"
    )
    assert result == [dg.AssetKey(["ext", "thing"])]


# --- asset_overrides.asset_key: forcing a mismatched mesh stub key ------
#
# Real customer-reported bug: a downstream ("gold") project's manifest can
# legitimately resolve an upstream ("silver") model's config.schema
# differently than the upstream project's own manifest does (two separate
# `dbt parse` runs, same translator logic, different compiled config
# data) -- e.g. gold's compiled node for a mesh model has no config.schema
# at all, so the stub falls back to a bare name, while silver's own code
# location publishes a schema-nested key for the SAME model. Dagster then
# sees two unrelated assets and cross-project lineage silently breaks.
# `asset_overrides` keyed by unique_id, with an `asset_key:` entry, forces
# the stub to the correct value.

def test_external_package_stub_key_forced_via_asset_override(mod, component):
    """The translator computes a bare "filtered_usage_events" key (no
    config.schema on this node, matching the real customer report), but
    asset_overrides forces it to match the upstream project's real
    published key."""
    component.external_packages = ["shared_core"]
    component.asset_overrides = {
        "model.shared_core.filtered_usage_events": mod.AssetOverride(
            asset_key="silver_cursorapi/filtered_usage_events"
        ),
    }
    manifest = {
        "nodes": {
            "model.shared_core.filtered_usage_events": {
                "resource_type": "model",
                "unique_id": "model.shared_core.filtered_usage_events",
                "package_name": "shared_core",
                "name": "filtered_usage_events",
                "alias": "filtered_usage_events",
                "meta": {},
                "config": {},  # no schema -- translator alone would compute a bare key
                "depends_on": {"nodes": []},
                "fqn": ["shared_core", "filtered_usage_events"],
            }
        }
    }
    specs = component._build_external_package_specs(manifest)
    assert len(specs) == 1
    assert specs[0].key == dg.AssetKey(["silver_cursorapi", "filtered_usage_events"])


def test_external_package_stub_key_without_override_stays_bare(mod, component):
    """Non-regression: without an asset_overrides entry, the translator's
    own (possibly-mismatched) key is unchanged -- the override is
    additive, not a behavior change for every other mesh stub."""
    component.external_packages = ["shared_core"]
    manifest = {
        "nodes": {
            "model.shared_core.filtered_usage_events": {
                "resource_type": "model",
                "unique_id": "model.shared_core.filtered_usage_events",
                "package_name": "shared_core",
                "name": "filtered_usage_events",
                "alias": "filtered_usage_events",
                "meta": {},
                "config": {},
                "depends_on": {"nodes": []},
                "fqn": ["shared_core", "filtered_usage_events"],
            }
        }
    }
    specs = component._build_external_package_specs(manifest)
    assert len(specs) == 1
    assert specs[0].key == dg.AssetKey(["filtered_usage_events"])


def test_resolve_override_asset_key_by_unique_id(mod):
    overrides = {
        "model.shared_core.filtered_usage_events": mod.AssetOverride(
            asset_key="silver_cursorapi/filtered_usage_events"
        ),
    }
    result = mod._resolve_override_asset_key(
        overrides, lookup_key="filtered_usage_events", unique_id="model.shared_core.filtered_usage_events"
    )
    assert result == dg.AssetKey(["silver_cursorapi", "filtered_usage_events"])


def test_resolve_override_asset_key_no_match_returns_none(mod):
    overrides = {"other/key": mod.AssetOverride(asset_key="x/y")}
    result = mod._resolve_override_asset_key(overrides, lookup_key="filtered_usage_events", unique_id=None)
    assert result is None


# --- external_package_workspaces: the real-manifest fix ----------------
#
# The most correct fix for the mesh key mismatch: when silver and gold
# share one dbt Cloud account/token (the common setup), fetch silver's
# REAL manifest via a second DbtCloudWorkspace (reusing gold's own
# credentials, different project_id/environment_id) and compute the stub
# key by running the translator against that real manifest directly --
# exact parity by construction, no per-model or per-package guessing.

def test_external_package_workspace_fetches_real_manifest_for_key(mod, component, monkeypatch):
    """The real manifest has config.schema set (silver's own compile
    resolved it); gold's own copy of the node does NOT. Confirms the stub
    key comes from the REAL fetched manifest, not gold's incomplete one."""
    from dagster_dbt.cloud_v2.resources import DbtCloudWorkspace

    real_silver_manifest = {
        "nodes": {
            "model.shared_core.filtered_usage_events": {
                "resource_type": "model",
                "unique_id": "model.shared_core.filtered_usage_events",
                "package_name": "shared_core",
                "name": "filtered_usage_events",
                "alias": "filtered_usage_events",
                "meta": {},
                "config": {"schema": "silver_cursorapi"},
                "depends_on": {"nodes": []},
                "fqn": ["shared_core", "filtered_usage_events"],
            }
        }
    }

    class _FakeWorkspaceData:
        manifest = real_silver_manifest

    monkeypatch.setattr(
        DbtCloudWorkspace, "get_or_fetch_workspace_data", lambda self: _FakeWorkspaceData()
    )

    component.external_packages = ["shared_core"]
    component.external_package_workspaces = {
        "shared_core": mod.ExternalPackageWorkspaceRef(project_id=999, environment_id=888),
    }
    gold_manifest = {
        "nodes": {
            "model.shared_core.filtered_usage_events": {
                "resource_type": "model",
                "unique_id": "model.shared_core.filtered_usage_events",
                "package_name": "shared_core",
                "name": "filtered_usage_events",
                "alias": "filtered_usage_events",
                "meta": {},
                "config": {},  # gold's own incomplete copy -- no schema
                "depends_on": {"nodes": []},
                "fqn": ["shared_core", "filtered_usage_events"],
            }
        }
    }
    specs = component._build_external_package_specs(gold_manifest)
    assert len(specs) == 1
    assert specs[0].key == dg.AssetKey(["silver_cursorapi", "filtered_usage_events"])


def test_external_package_workspace_fetch_failure_falls_back_gracefully(mod, component, monkeypatch):
    """A network error (or any fetch failure) must not crash spec building --
    falls back to the existing schema-default/bare-translator path."""
    from dagster_dbt.cloud_v2.resources import DbtCloudWorkspace

    def _boom(self):
        raise RuntimeError("simulated dbt Cloud API failure")

    monkeypatch.setattr(DbtCloudWorkspace, "get_or_fetch_workspace_data", _boom)

    component.external_packages = ["shared_core"]
    component.external_package_workspaces = {
        "shared_core": mod.ExternalPackageWorkspaceRef(project_id=999, environment_id=888),
    }
    component.external_package_schemas = {"shared_core": "silver_cursorapi"}
    gold_manifest = {
        "nodes": {
            "model.shared_core.filtered_usage_events": {
                "resource_type": "model",
                "unique_id": "model.shared_core.filtered_usage_events",
                "package_name": "shared_core",
                "name": "filtered_usage_events",
                "alias": "filtered_usage_events",
                "meta": {},
                "config": {},
                "depends_on": {"nodes": []},
                "fqn": ["shared_core", "filtered_usage_events"],
            }
        }
    }
    specs = component._build_external_package_specs(gold_manifest)
    assert len(specs) == 1
    # Falls through to the schema-default mechanism, not a crash.
    assert specs[0].key == dg.AssetKey(["silver_cursorapi", "filtered_usage_events"])


def test_external_package_workspace_result_is_cached_per_package(mod, component, monkeypatch):
    """Fetching a real manifest is a dbt Cloud API call (triggers a parse
    job) -- must happen at most once per package per component instance,
    not once per model."""
    from dagster_dbt.cloud_v2.resources import DbtCloudWorkspace

    calls = []

    class _FakeWorkspaceData:
        manifest = {"nodes": {}}

    def _fake_fetch(self):
        calls.append(1)
        return _FakeWorkspaceData()

    monkeypatch.setattr(DbtCloudWorkspace, "get_or_fetch_workspace_data", _fake_fetch)

    component.external_packages = ["shared_core"]
    component.external_package_workspaces = {
        "shared_core": mod.ExternalPackageWorkspaceRef(project_id=999, environment_id=888),
    }
    gold_manifest = {
        "nodes": {
            f"model.shared_core.model_{i}": {
                "resource_type": "model",
                "unique_id": f"model.shared_core.model_{i}",
                "package_name": "shared_core",
                "name": f"model_{i}",
                "alias": f"model_{i}",
                "meta": {},
                "config": {},
                "depends_on": {"nodes": []},
                "fqn": ["shared_core", f"model_{i}"],
            }
            for i in range(3)
        }
    }
    component._build_external_package_specs(gold_manifest)
    assert len(calls) == 1


def test_external_package_workspaces_accepts_env_var_templated_ids(monkeypatch):
    """Real customer regression: `external_package_workspaces` used to be
    declared `Optional[Dict[str, Dict[str, int]]]` -- a generic dict value
    type, not a dedicated Resolvable sub-class. The Resolved framework only
    widens a field's OWN declared type to accept a Jinja template string; it
    doesn't recurse into a generic `Dict[str, int]` value type to widen the
    inner `int` too. So `project_id: "{{ env.X }}"` / `environment_id: "{{
    env.Y }}"` failed real Pydantic validation ("not valid under any of the
    given schemas") the moment the YAML was loaded -- forcing the customer
    to hardcode the literal IDs, which breaks across environments/accounts.

    This goes through the real YAML/Resolvable loading path (not
    `model_construct` + direct attribute assignment, which every other test
    in this file uses and which bypasses resolution entirely) specifically
    because that's the only path that exercises the bug. Stops short of
    `build_defs()` (which would make a real dbt Cloud API call) --
    `tree.load_component` alone fully resolves the YAML, including every
    Jinja template, without touching the network.
    """
    import yaml
    from dagster.components.testing import create_defs_folder_sandbox

    monkeypatch.setenv("TEST_DBT_CLOUD_PROJECT_ID", "12345")
    monkeypatch.setenv("TEST_DBT_CLOUD_ENVIRONMENT_ID", "67890")

    attrs = {
        "workspace": {"account_id": 1, "token": "fake-token", "project_id": 1, "environment_id": 1},
        "external_packages": ["shared_core"],
        "external_package_workspaces": {
            "shared_core": {
                "project_id": "{{ env.TEST_DBT_CLOUD_PROJECT_ID }}",
                "environment_id": "{{ env.TEST_DBT_CLOUD_ENVIRONMENT_ID }}",
            },
        },
    }
    with create_defs_folder_sandbox() as sb:
        d = sb.defs_folder_path / "f"
        d.mkdir()
        (d / "defs.yaml").write_text(yaml.safe_dump({
            "type": "assets.dbt.enriched_dbt_cloud_workspace.component.EnrichedDbtCloudWorkspaceComponent",
            "attributes": attrs,
        }), encoding="utf-8")
        with sb.build_component_tree() as tree:
            component = tree.load_component(d)
            ref = component.external_package_workspaces["shared_core"]
            assert ref.project_id == 12345
            assert ref.environment_id == 67890
            assert isinstance(ref.project_id, int)
            assert isinstance(ref.environment_id, int)


def test_external_package_schema_default_fills_in_missing_schema(mod, component):
    """Scales the single-model asset_key override to a whole package: when
    EVERY model in the package is missing config.schema (the common mesh
    case, not just one or two models), one package-level default fixes all
    of them in one line instead of one asset_overrides entry per model."""
    component.external_packages = ["shared_core"]
    component.external_package_schemas = {"shared_core": "silver_cursorapi"}
    manifest = {
        "nodes": {
            "model.shared_core.filtered_usage_events": {
                "resource_type": "model",
                "unique_id": "model.shared_core.filtered_usage_events",
                "package_name": "shared_core",
                "name": "filtered_usage_events",
                "alias": "filtered_usage_events",
                "meta": {},
                "config": {},
                "depends_on": {"nodes": []},
                "fqn": ["shared_core", "filtered_usage_events"],
            },
            "model.shared_core.other_model": {
                "resource_type": "model",
                "unique_id": "model.shared_core.other_model",
                "package_name": "shared_core",
                "name": "other_model",
                "alias": "other_model",
                "meta": {},
                "config": {},
                "depends_on": {"nodes": []},
                "fqn": ["shared_core", "other_model"],
            },
        }
    }
    specs = component._build_external_package_specs(manifest)
    keys = {spec.key for spec in specs}
    assert keys == {
        dg.AssetKey(["silver_cursorapi", "filtered_usage_events"]),
        dg.AssetKey(["silver_cursorapi", "other_model"]),
    }


def test_external_package_schema_default_does_not_override_existing_schema(mod, component):
    """A model that DOES already carry its own config.schema keeps it --
    the package default only fills in what's missing, it never clobbers
    real data."""
    component.external_packages = ["shared_core"]
    component.external_package_schemas = {"shared_core": "silver_cursorapi"}
    manifest = {
        "nodes": {
            "model.shared_core.customer_summary": {
                "resource_type": "model",
                "unique_id": "model.shared_core.customer_summary",
                "package_name": "shared_core",
                "name": "customer_summary",
                "alias": "customer_summary",
                "meta": {},
                "config": {"schema": "already_set"},
                "depends_on": {"nodes": []},
                "fqn": ["shared_core", "customer_summary"],
            }
        }
    }
    specs = component._build_external_package_specs(manifest)
    assert len(specs) == 1
    assert specs[0].key == dg.AssetKey(["already_set", "customer_summary"])


def test_asset_override_asset_key_wins_over_package_schema_default(mod, component):
    """Precedence check: when both a package-level schema default AND a
    specific asset_overrides.asset_key apply to the same model, the more
    specific per-model override wins."""
    component.external_packages = ["shared_core"]
    component.external_package_schemas = {"shared_core": "silver_cursorapi"}
    component.asset_overrides = {
        "model.shared_core.filtered_usage_events": mod.AssetOverride(
            asset_key="totally_different/key"
        ),
    }
    manifest = {
        "nodes": {
            "model.shared_core.filtered_usage_events": {
                "resource_type": "model",
                "unique_id": "model.shared_core.filtered_usage_events",
                "package_name": "shared_core",
                "name": "filtered_usage_events",
                "alias": "filtered_usage_events",
                "meta": {},
                "config": {},
                "depends_on": {"nodes": []},
                "fqn": ["shared_core", "filtered_usage_events"],
            }
        }
    }
    specs = component._build_external_package_specs(manifest)
    assert len(specs) == 1
    assert specs[0].key == dg.AssetKey(["totally_different", "key"])


def test_resolve_override_asset_key_ignores_depends_on_only_overrides(mod):
    """An override entry with only `depends_on` (no `asset_key`) must not
    be mistaken for a key override -- these two features share the same
    override dict but are independent."""
    overrides = {
        "model.shared_core.filtered_usage_events": mod.AssetOverride(depends_on=["fx_rates"]),
    }
    result = mod._resolve_override_asset_key(
        overrides, lookup_key="filtered_usage_events", unique_id="model.shared_core.filtered_usage_events"
    )
    assert result is None


# --- _build_child_map: dbt v2 / Fusion manifests (no child_map key) -----

_FUSION_SHAPED_MANIFEST = {
    # No "child_map" key at all -- this is exactly what a dbt v2/Fusion
    # manifest looks like; dbt v1 manifests have always included it.
    "nodes": {
        "model.test_project.my_model": {
            "resource_type": "model",
            "unique_id": "model.test_project.my_model",
            "meta": {},
            "config": {},
            "depends_on": {"nodes": []},
        },
    },
    "exposures": {
        "exposure.test_project.my_dashboard": {
            "name": "my_dashboard",
            "type": "dashboard",
            "description": "A dashboard.",
            "maturity": "high",
            "owner": {"email": "a@b.com"},
            "depends_on": {"nodes": ["model.test_project.my_model"]},
        },
    },
}


def test_build_child_map_falls_back_when_manifest_omits_it(mod):
    child_map = mod._build_child_map(_FUSION_SHAPED_MANIFEST)
    assert child_map["model.test_project.my_model"] == ["exposure.test_project.my_dashboard"]


def test_build_child_map_prefers_manifests_own_child_map_when_present(mod):
    manifest = {**_FUSION_SHAPED_MANIFEST, "child_map": {"some_other_id": ["x"]}}
    assert mod._build_child_map(manifest) == {"some_other_id": ["x"]}


def test_include_exposures_still_works_against_a_fusion_shaped_manifest(mod, component):
    component.include_exposures = True
    spec = _model_spec(mod, "model.test_project.my_model")
    enriched = component._enrich_spec(spec, _FUSION_SHAPED_MANIFEST)
    exposures_md = enriched.metadata["dbt_docs/exposures"]
    exposures = exposures_md.value if hasattr(exposures_md, "value") else exposures_md
    assert len(exposures) == 1
    assert exposures[0]["name"] == "my_dashboard"


# --- mirror_jobs: per-run config override + real materializations ------
#
# Previously the mirrored job's trigger op had no config_schema at all
# (steps_override could only be changed by editing job_trigger_defaults in
# the component's own YAML and redeploying -- the opposite of "re-run with
# a different selector for this run only, without editing the job
# definition"), AND emitted no AssetMaterializations for the dbt models it
# actually builds -- a job could genuinely succeed with zero asset tiles
# turning green. Both fixed: steps_override is a real per-run config
# (confirmed against the installed dagster-dbt client -- trigger_job_run
# only accepts job_id + steps_override, nothing else), and a successful run
# now materializes real asset keys derived from that run's own
# run_results.json + manifest.json via this component's own translator --
# not a hand-maintained, driftable asset-key list.

_FAKE_NODE = {
    "resource_type": "model",
    "name": "stg_site_details",
    "package_name": "fuel_and_trading",
    "fqn": ["fuel_and_trading", "staging", "stg_site_details"],
    "unique_id": "model.fuel_and_trading.stg_site_details",
    "config": {"schema": None},
}


class _FakeTriggerClient:
    """Records every trigger_job_run call; no real network access. Mirrors
    the real dagster-dbt cloud_v2 client's actual method signatures."""
    def __init__(self, run_status=10, result_status="success", href=None, runs_batch=None):
        self.calls = []
        self._run_status = run_status  # DbtCloudJobRunStatusType.SUCCESS == 10
        self._result_status = result_status
        self._href = href
        self._runs_batch = runs_batch

    def get_runs_batch(self, **kwargs):
        return (self._runs_batch if self._runs_batch is not None else [{"id": 999, "job_definition_id": 42, "status": 10}], None)

    def trigger_job_run(self, job_id, steps_override=None):
        self.calls.append({"job_id": job_id, "steps_override": steps_override})
        return {"id": 999}

    def poll_run(self, run_id, poll_interval=None, poll_timeout=None):
        details = {"id": run_id, "status": self._run_status}
        if self._href:
            details["href"] = self._href
        return details

    def get_run_results_json(self, run_id):
        return {"results": [{"unique_id": _FAKE_NODE["unique_id"], "status": self._result_status, "execution_time": 1.23}]}

    def get_run_manifest_json(self, run_id):
        return {"nodes": {_FAKE_NODE["unique_id"]: _FAKE_NODE}}


def _build_mirrored_job(mod, component, monkeypatch):
    monkeypatch.setattr(
        mod, "_list_dbt_cloud_jobs_via_client",
        lambda workspace: [{"id": 42, "name": "test_job", "job_type": "other"}],
    )
    defs = component._build_mirror_jobs_addendum()
    (job,) = defs.jobs
    return job


def _mirrored_component(mod, fake_client, **overrides):
    import types
    from dagster_dbt import DagsterDbtTranslator
    return make_component(
        mod,
        workspace=types.SimpleNamespace(client=fake_client),
        mirror_jobs="job",
        translator=DagsterDbtTranslator(),
        **overrides,
    )


def test_mirrored_job_materializes_real_models_from_run_results(mod, monkeypatch):
    fake_client = _FakeTriggerClient()
    component = _mirrored_component(mod, fake_client)
    job = _build_mirrored_job(mod, component, monkeypatch)

    result = job.execute_in_process()
    assert result.success
    assert fake_client.calls == [{"job_id": 42, "steps_override": None}]

    materializations = result.asset_materializations_for_node("trigger_dbt_cloud_test_job")
    assert len(materializations) == 1
    assert materializations[0].asset_key == dg.AssetKey(["stg_site_details"])


def test_mirrored_job_run_config_overrides_steps_without_editing_yaml(mod, monkeypatch):
    fake_client = _FakeTriggerClient()
    component = _mirrored_component(mod, fake_client, job_trigger_defaults={"steps_override": ["dbt build"]})
    job = _build_mirrored_job(mod, component, monkeypatch)

    result = job.execute_in_process(
        run_config={
            "ops": {
                "trigger_dbt_cloud_test_job": {
                    "config": {"steps_override": ["dbt build --select tag:hourly"]}
                }
            }
        }
    )
    assert result.success
    # The per-run override replaces job_trigger_defaults' steps_override for
    # this run only -- no YAML edit, no redeploy.
    assert fake_client.calls == [{"job_id": 42, "steps_override": ["dbt build --select tag:hourly"]}]


def test_mirrored_job_uses_job_trigger_defaults_when_no_run_config_given(mod, monkeypatch):
    fake_client = _FakeTriggerClient()
    component = _mirrored_component(mod, fake_client, job_trigger_defaults={"steps_override": ["dbt build"]})
    job = _build_mirrored_job(mod, component, monkeypatch)

    result = job.execute_in_process()
    assert result.success
    assert fake_client.calls == [{"job_id": 42, "steps_override": ["dbt build"]}]


def test_mirrored_job_fails_when_dbt_cloud_run_status_is_not_success(mod, monkeypatch):
    fake_client = _FakeTriggerClient(run_status=20)  # DbtCloudJobRunStatusType.ERROR
    component = _mirrored_component(mod, fake_client)
    job = _build_mirrored_job(mod, component, monkeypatch)

    result = job.execute_in_process(raise_on_error=False)
    assert not result.success


def test_mirrored_job_fails_when_a_model_errors_even_though_the_run_status_is_success(mod, monkeypatch):
    """A dbt Cloud run can report overall success while individual models
    fail (e.g. with --select flags that don't fail the whole invocation) --
    per-model status from run_results.json is the real source of truth."""
    fake_client = _FakeTriggerClient(result_status="error")
    component = _mirrored_component(mod, fake_client)
    job = _build_mirrored_job(mod, component, monkeypatch)

    result = job.execute_in_process(raise_on_error=False)
    assert not result.success


# --- mirror_jobs: real dbt test results as per-model AssetCheckEvaluations --
#
# Previously silently dropped (run_results.json covers tests too, but the
# per-node loop only ever handled resource_type in model/seed/snapshot --
# a dbt test's own pass/fail/warn result never reached Dagster at all, real
# or synthetic). Now mapped to the parent model via attached_node (or a
# depends_on.nodes fallback) and emitted as a real AssetCheckEvaluation --
# confirmed directly that context.log_event accepts one inside a real op
# with no declared check_spec required, and that it doesn't fail the op
# itself (the overall dbt Cloud run's own status, checked earlier, already
# reflects whatever dbt Cloud's job settings consider run-blocking).

_FAKE_TEST_NODE = {
    "resource_type": "test",
    "name": "not_null_stg_site_details_id",
    "unique_id": "test.fuel_and_trading.not_null_stg_site_details_id",
    "attached_node": _FAKE_NODE["unique_id"],
    "depends_on": {"nodes": [_FAKE_NODE["unique_id"]]},
}

_FAKE_TEST_NODE_NO_ATTACHED = {
    "resource_type": "test",
    "name": "relationships_stg_site_details",
    "unique_id": "test.fuel_and_trading.relationships_stg_site_details",
    # No attached_node (older manifest shape / multi-node relationship test)
    # -- falls back to the first model/seed/snapshot in depends_on.nodes.
    "depends_on": {"nodes": [_FAKE_NODE["unique_id"]]},
}


class _FakeTriggerClientWithTest(_FakeTriggerClient):
    """Same as _FakeTriggerClient, but run_results.json/manifest.json also
    include a real dbt test node alongside the model."""
    def __init__(self, test_node, test_status="pass", **kwargs):
        super().__init__(**kwargs)
        self._test_node = test_node
        self._test_status = test_status

    def get_run_results_json(self, run_id):
        base = super().get_run_results_json(run_id)
        base["results"].append({
            "unique_id": self._test_node["unique_id"],
            "status": self._test_status,
            "execution_time": 0.1,
            "message": None,
        })
        return base

    def get_run_manifest_json(self, run_id):
        base = super().get_run_manifest_json(run_id)
        base["nodes"][self._test_node["unique_id"]] = self._test_node
        return base


def test_passing_dbt_test_emits_a_passed_check_on_the_parent_model(mod, monkeypatch):
    fake_client = _FakeTriggerClientWithTest(_FAKE_TEST_NODE, test_status="pass")
    component = _mirrored_component(mod, fake_client)
    job = _build_mirrored_job(mod, component, monkeypatch)

    result = job.execute_in_process()
    assert result.success

    check_evals = [
        e for e in result.all_events
        if e.event_type_value == "ASSET_CHECK_EVALUATION"
    ]
    assert len(check_evals) == 1
    check = check_evals[0].event_specific_data
    assert check.asset_key == dg.AssetKey(["stg_site_details"])
    assert check.check_name == "not_null_stg_site_details_id"
    assert check.passed is True


def test_failing_dbt_test_emits_a_failed_check_but_does_not_fail_the_op(mod, monkeypatch):
    """A failed dbt TEST is a data-quality signal about an already-built
    model, surfaced as a real (alertable) check -- not escalated into
    failing the whole trigger op the way a failed MODEL build does."""
    fake_client = _FakeTriggerClientWithTest(_FAKE_TEST_NODE, test_status="fail")
    component = _mirrored_component(mod, fake_client)
    job = _build_mirrored_job(mod, component, monkeypatch)

    result = job.execute_in_process()
    assert result.success  # the op itself still succeeds

    check_evals = [
        e for e in result.all_events
        if e.event_type_value == "ASSET_CHECK_EVALUATION"
    ]
    assert len(check_evals) == 1
    assert check_evals[0].event_specific_data.passed is False


def test_dbt_test_without_attached_node_falls_back_to_depends_on(mod, monkeypatch):
    fake_client = _FakeTriggerClientWithTest(_FAKE_TEST_NODE_NO_ATTACHED, test_status="pass")
    component = _mirrored_component(mod, fake_client)
    job = _build_mirrored_job(mod, component, monkeypatch)

    result = job.execute_in_process()
    assert result.success

    check_evals = [
        e for e in result.all_events
        if e.event_type_value == "ASSET_CHECK_EVALUATION"
    ]
    assert len(check_evals) == 1
    assert check_evals[0].event_specific_data.asset_key == dg.AssetKey(["stg_site_details"])


# --- mirror_jobs: 'executable' -- a real, materializable asset per Cloud job --
#
# Previously mirror_jobs='asset'/'both' only ever emitted an observable
# AssetSpec: materializing it did nothing, and only the separate mirrored @job
# actually triggered the Cloud run. 'executable' instead emits a real
# @dg.asset whose body reuses the exact same trigger+poll+report logic as
# mirror_jobs='job' (now a shared function, _trigger_poll_and_report_dbt_cloud_run,
# so the two modes can never silently drift) -- so a migrated orchestration
# chain can express "run extract, then run dbt Cloud job N" as asset steps.

def _executable_component(mod, fake_client, **overrides):
    import types
    from dagster_dbt import DagsterDbtTranslator
    return make_component(
        mod,
        workspace=types.SimpleNamespace(client=fake_client),
        mirror_jobs="executable",
        translator=DagsterDbtTranslator(),
        **overrides,
    )


def _build_executable_asset(mod, component, monkeypatch):
    monkeypatch.setattr(
        mod, "_list_dbt_cloud_jobs_via_client",
        lambda workspace: [{"id": 42, "name": "test_job", "job_type": "other"}],
    )
    defs = component._build_mirror_jobs_addendum()
    (asset,) = defs.assets
    return asset


def test_executable_asset_triggers_and_materializes_real_models(mod, monkeypatch):
    fake_client = _FakeTriggerClient()
    component = _executable_component(mod, fake_client)
    asset = _build_executable_asset(mod, component, monkeypatch)

    result = dg.materialize([asset])
    assert result.success
    assert fake_client.calls == [{"job_id": 42, "steps_override": None}]

    materializations = result.asset_materializations_for_node("test_job")
    # One materialization for the job asset itself, one for the real dbt model
    # reported from this run's own run_results.json/manifest.json.
    by_key = {m.asset_key: m for m in materializations}
    assert dg.AssetKey(["test_job"]) in by_key
    assert dg.AssetKey(["stg_site_details"]) in by_key
    job_meta = by_key[dg.AssetKey(["test_job"])].metadata
    assert job_meta["dry_run"].value is False
    assert job_meta["dbt_cloud/run_id"].value == 999
    assert job_meta["dbt_cloud/status"].value == 10


def test_executable_asset_dry_run_skips_the_trigger(mod, monkeypatch):
    fake_client = _FakeTriggerClient()
    component = _executable_component(mod, fake_client, dry_run=True)
    asset = _build_executable_asset(mod, component, monkeypatch)

    result = dg.materialize([asset])
    assert result.success
    assert fake_client.calls == []  # never triggered
    materializations = result.asset_materializations_for_node("test_job")
    assert materializations[0].metadata["dry_run"].value is True


def test_executable_asset_failure_message_includes_the_run_url(mod, monkeypatch):
    fake_client = _FakeTriggerClient(run_status=20, href="https://cloud.getdbt.com/deploy/1/projects/2/runs/999")
    component = _executable_component(mod, fake_client)
    asset = _build_executable_asset(mod, component, monkeypatch)

    result = dg.materialize([asset], raise_on_error=False)
    assert not result.success
    failure = next(
        e for e in result.all_events
        if e.event_type_value == "STEP_FAILURE"
    )
    assert "https://cloud.getdbt.com/deploy/1/projects/2/runs/999" in str(failure.event_specific_data.error)


def test_executable_asset_accepts_deps_via_post_processing(mod, monkeypatch):
    """post_processing operates on the resolved Definitions by selector, after
    build_defs() returns, via Definitions.map_resolved_asset_specs -- it doesn't
    care whether an asset started life as a plain AssetSpec or a real
    AssetsDefinition, so deps wire up identically for the executable asset."""
    @dg.asset(key=dg.AssetKey(["upstream_extract"]))
    def upstream_extract():
        return 1

    fake_client = _FakeTriggerClient()
    component = _executable_component(mod, fake_client)
    asset = _build_executable_asset(mod, component, monkeypatch)

    defs = dg.Definitions(assets=[upstream_extract, asset])
    defs = defs.map_resolved_asset_specs(
        func=lambda spec: spec.replace_attributes(deps=[dg.AssetKey(["upstream_extract"])]),
        selection=[dg.AssetKey(["test_job"])],
    )
    asset_graph = defs.resolve_asset_graph()
    assert asset_graph.get(dg.AssetKey(["test_job"])).parent_keys == {dg.AssetKey(["upstream_extract"])}


def test_executable_asset_respects_pool_and_retry_policy(mod, monkeypatch):
    fake_client = _FakeTriggerClient()
    component = _executable_component(
        mod, fake_client, pool="dbt_cloud_concurrency",
        retry_policy_max_retries=3, retry_policy_delay_seconds=2, retry_policy_backoff="linear",
    )
    asset = _build_executable_asset(mod, component, monkeypatch)
    assert asset.op.pool == "dbt_cloud_concurrency"
    assert asset.op.retry_policy.max_retries == 3
    assert asset.op.retry_policy.delay == 2


def test_executable_asset_timeout_raises_failure(mod, monkeypatch):
    import time as _time

    class _SlowClient(_FakeTriggerClient):
        def trigger_job_run(self, job_id, steps_override=None):
            _time.sleep(0.2)
            return super().trigger_job_run(job_id, steps_override)

    component = _executable_component(mod, _SlowClient(), timeout_seconds=0.01)
    asset = _build_executable_asset(mod, component, monkeypatch)

    result = dg.materialize([asset], raise_on_error=False)
    assert not result.success
    failure = next(e for e in result.all_events if e.event_type_value == "STEP_FAILURE")
    assert "Exceeded timeout_seconds" in str(failure.event_specific_data.error)


def test_mirror_jobs_executable_does_not_also_emit_a_separate_job(mod, monkeypatch):
    fake_client = _FakeTriggerClient()
    component = _executable_component(mod, fake_client)
    monkeypatch.setattr(
        mod, "_list_dbt_cloud_jobs_via_client",
        lambda workspace: [{"id": 42, "name": "test_job", "job_type": "other"}],
    )
    defs = component._build_mirror_jobs_addendum()
    assert not defs.jobs
    assert len(defs.assets) == 1


def test_select_nothing_gives_one_asset_per_cloud_job(mod, monkeypatch):
    """select/exclude already give 'only one asset per Cloud job' when a team
    doesn't want the per-model dbt assets at all -- mirror_jobs's own job-level
    asset is built independently of the base DbtCloudComponent's per-model
    asset emission, so excluding every model leaves just the job asset(s)."""
    fake_client = _FakeTriggerClient()
    component = _executable_component(mod, fake_client, select="tag:__never_matches__")
    monkeypatch.setattr(
        mod, "_list_dbt_cloud_jobs_via_client",
        lambda workspace: [{"id": 42, "name": "test_job", "job_type": "other"}],
    )
    mirror_defs = component._build_mirror_jobs_addendum()
    assert len(mirror_defs.assets) == 1
    assert mirror_defs.assets[0].key == dg.AssetKey(["test_job"])


# --- sensor dedup: mirror_jobs='executable' and the polling sensor never double-report --

def test_enhanced_sensor_skips_a_run_already_reported_by_the_executable_asset(mod, monkeypatch):
    # Same fake_client instance serves both the asset's trigger call (run_id=999, via
    # trigger_job_run/poll_run) AND the sensor's own run-listing call (get_runs_batch) --
    # built with the matching default runs_batch ([{"id": 999, ...}]) up front, so there is
    # no risk of the sensor accidentally closing over a stale, pre-swap client.
    fake_client = _FakeTriggerClient()
    component = _executable_component(mod, fake_client)
    asset = _build_executable_asset(mod, component, monkeypatch)

    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize([asset], instance=instance)
    assert result.success

    manifest = {"nodes": {_FAKE_NODE["unique_id"]: _FAKE_NODE}}
    sensor = component._build_enhanced_polling_sensor(manifest)
    ctx = dg.build_sensor_context(instance=instance)
    sensor_result = sensor(ctx)
    # The model's latest materialization already carries dbt_cloud/run_id=999 (from the
    # executable asset above) -- the sensor must not emit a second one for the same run.
    assert sensor_result.asset_events == []


def test_enhanced_sensor_still_reports_a_different_run(mod, monkeypatch):
    # runs_batch=[{"id": 1000, ...}] -- a run the executable asset never reported -- must
    # still come through; the dedup only suppresses a run id that's already stored.
    fake_client = _FakeTriggerClient(runs_batch=[{"id": 1000, "job_definition_id": 42, "status": 10}])
    component = _executable_component(mod, fake_client)
    asset = _build_executable_asset(mod, component, monkeypatch)

    instance = dg.DagsterInstance.ephemeral()
    dg.materialize([asset], instance=instance)  # reports run 999

    manifest = {"nodes": {_FAKE_NODE["unique_id"]: _FAKE_NODE}}
    sensor = component._build_enhanced_polling_sensor(manifest)
    ctx = dg.build_sensor_context(instance=instance)
    sensor_result = sensor(ctx)
    assert len(sensor_result.asset_events) == 1


# --- _patch_dbt_selector_for_missing_config -----------------------------

def test_dbt_selector_patch_applies_and_is_idempotent(mod):
    import dbt.graph.selector as dbt_selector_mod

    # The module fixture already imported this component once (patching at
    # module-load time), so the patch should already be in place.
    assert getattr(
        dbt_selector_mod.NodeSelector._is_graph_member, "_dcc_patched", False
    )
    patched_fn = dbt_selector_mod.NodeSelector._is_graph_member

    # Calling it again (simulating a second component instance loading in
    # the same process) must be a safe no-op, not a second wrap.
    mod._patch_dbt_selector_for_missing_config()
    assert dbt_selector_mod.NodeSelector._is_graph_member is patched_fn


def test_dbt_selector_patch_fixes_select_exclude_against_manifest_with_hook_nodes(mod):
    """Reproduces the real customer crash (KDP, 2026-10-14): a manifest
    with an on-run-end hook ("operation") node -- which dbt-core itself
    never gives a `config` block in manifest.json, relying on its own
    dataclass default of `NodeConfig(enabled=True)` -- crashed
    dagster_dbt's `select`/`exclude` resolution the moment ANY selector
    was configured, because dagster_dbt's manifest shim returns bare
    `None` instead of a default-enabled config for a node with no `config`
    key. Confirmed via direct reproduction against the installed
    dagster-dbt/dbt-core before this patch existed.
    """
    from dagster_dbt.utils import _select_unique_ids_from_manifest

    manifest_json = {
        "nodes": {
            "model.pkg.my_model": {
                "resource_type": "model",
                "unique_id": "model.pkg.my_model",
                "config": {"enabled": True},
                "fqn": ["pkg", "my_model"],
                "name": "my_model",
                "package_name": "pkg",
                "path": "my_model.sql",
                "original_file_path": "models/my_model.sql",
                "tags": [],
            },
            "operation.pkg.pkg-on-run-end-0": {
                # No "config" key at all -- matches a real manifest.json's
                # hook/operation nodes.
                "resource_type": "operation",
                "unique_id": "operation.pkg.pkg-on-run-end-0",
                "fqn": ["pkg", "pkg-on-run-end-0"],
                "name": "pkg-on-run-end-0",
                "package_name": "pkg",
                "path": "hooks.sql",
                "original_file_path": "hooks.sql",
                "tags": [],
            },
        },
        "sources": {}, "metrics": {}, "exposures": {}, "semantic_models": {},
        "saved_queries": {}, "selectors": {}, "unit_tests": {}, "functions": {},
        "child_map": {"model.pkg.my_model": [], "operation.pkg.pkg-on-run-end-0": []},
        "parent_map": {"model.pkg.my_model": [], "operation.pkg.pkg-on-run-end-0": []},
    }

    selected = _select_unique_ids_from_manifest(
        select="fqn:*",
        exclude="package:some_other_pkg",
        selector=None,
        manifest_json=manifest_json,
    )

    # Both the real model and the hook node are selected (neither matches
    # the exclude), same as dbt-core's own real parse would produce.
    assert selected == {"model.pkg.my_model", "operation.pkg.pkg-on-run-end-0"}
