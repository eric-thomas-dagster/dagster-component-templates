"""Real, committed tests for the check-only (profile_source) shape of
DataContractComponent: `target_asset_key` + `profile_source` attach plain
@dg.asset_checks to an EXISTING asset whose data lives entirely in an
external system (Dagster never computes it, only orchestrates/observes
it) -- validating a fetched PROFILE (column names/types/null counts/
distinct counts/min/max + optional row_count/profile_timestamp) instead
of requiring an in-process pandas DataFrame.

This component previously had ZERO tests at all (not just for this new
shape) -- pre-existing gap, out of scope to backfill here beyond what
this new shape needs.

Mocks only the unavoidable network/boto3/sqlalchemy/azure-credential
calls per `profile_source.kind` -- never the validation logic itself.
"""
import importlib.util
import pathlib
import unittest.mock as mock
from types import ModuleType

import dagster as dg
import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_COMPONENT_PY = _HERE / "component.py"


def _load_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("data_contract_check_only", _COMPONENT_PY)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return _load_module()


# --------------------------------------------------------------------------
# build_defs() dispatch / validation
# --------------------------------------------------------------------------


def test_target_asset_key_requires_profile_source(mod):
    comp = mod.DataContractComponent(
        target_asset_key="orders",
        contract={"version": "1.0.0", "schema": []},
    )
    with pytest.raises(ValueError, match="requires `profile_source`"):
        comp.build_defs(None)


def test_target_asset_key_mutually_exclusive_with_asset_name(mod):
    comp = mod.DataContractComponent(
        target_asset_key="orders",
        asset_name="orders_new",
        compute={"kind": "python", "python": "x:y"},
        profile_source={"kind": "s3_object", "bucket": "b", "key": "k"},
        contract={"version": "1.0.0", "schema": []},
    )
    with pytest.raises(ValueError, match="mutually exclusive"):
        comp.build_defs(None)


def test_neither_target_asset_key_nor_asset_name_requires_asset_name(mod):
    comp = mod.DataContractComponent(
        contract={"version": "1.0.0", "schema": []},
    )
    with pytest.raises(ValueError, match="asset_name"):
        comp.build_defs(None)


def test_unknown_profile_source_kind_raises(mod):
    comp = mod.DataContractComponent(
        target_asset_key="orders",
        profile_source={"kind": "carrier_pigeon"},
        contract={"version": "1.0.0", "schema": []},
    )
    with pytest.raises(ValueError, match="onelake_file.sql_query.s3_object"):
        comp.build_defs(None)


def test_check_only_build_defs_produces_check_specs(mod):
    comp = mod.DataContractComponent(
        target_asset_key="orders",
        profile_source={"kind": "s3_object", "bucket": "b", "key": "k.json"},
        contract={
            "version": "1.0.0",
            "schema": [
                {"name": "id", "type": "int64", "nullable": False, "unique": True},
                {"name": "amount", "type": "float64", "allowed_values": [1, 2], "regex": "^a$"},
            ],
            "sla_max_row_count_drop_pct": 10,
            "freshness_max_lag_minutes": 60,
        },
    )
    defs = comp.build_defs(None)
    (check_def,) = list(defs.asset_checks)
    names = sorted(s.name for s in check_def.check_specs)
    assert names == sorted([
        "schema_id", "schema_amount", "schema_amount_allowed_values",
        "schema_amount_regex", "sla_row_count", "freshness",
    ])


# --------------------------------------------------------------------------
# check_specs_for_contract_profile
# --------------------------------------------------------------------------


def test_check_specs_for_contract_profile_adds_unverifiable_specs(mod):
    contract = {
        "schema": [
            {"name": "a", "allowed_values": ["x"]},
            {"name": "b", "regex": "^x$"},
            {"name": "c"},
        ],
    }
    base = {s.name for s in mod.check_specs_for_contract(contract, "orders")}
    profile_specs = {s.name for s in mod.check_specs_for_contract_profile(contract, "orders")}
    assert base == {"schema_a", "schema_b", "schema_c"}
    assert profile_specs == base | {"schema_a_allowed_values", "schema_b_regex"}


# --------------------------------------------------------------------------
# _validate_column_from_profile -- column rule coverage against a profile
# --------------------------------------------------------------------------


def _profile(columns, row_count=None, profile_timestamp=None):
    p = {"columns": columns}
    if row_count is not None:
        p["row_count"] = row_count
    if profile_timestamp is not None:
        p["profile_timestamp"] = profile_timestamp
    return p


def test_column_missing_from_profile_fails(mod):
    results = mod._validate_column_from_profile({"name": "id"}, _profile([{"name": "other"}]))
    assert len(results) == 1
    assert results[0]["passed"] is False
    assert "missing from profile" in results[0]["description"]


def test_type_mismatch_fails(mod):
    results = mod._validate_column_from_profile(
        {"name": "id", "type": "int64"},
        _profile([{"name": "id", "type": "string"}]),
    )
    assert results[0]["passed"] is False
    assert "dtype=string" in results[0]["description"]


def test_type_family_match_passes(mod):
    results = mod._validate_column_from_profile(
        {"name": "id", "type": "string"},
        _profile([{"name": "id", "type": "object"}]),
    )
    assert results[0]["passed"] is True


def test_type_missing_from_profile_is_unverifiable_not_silent_pass(mod):
    results = mod._validate_column_from_profile(
        {"name": "id", "type": "int64"},
        _profile([{"name": "id"}]),
    )
    assert results[0]["passed"] is True
    assert "could not verify" in results[0]["description"]
    assert "type" in results[0]["description"]


def test_nullable_violation_fails(mod):
    results = mod._validate_column_from_profile(
        {"name": "id", "nullable": False},
        _profile([{"name": "id", "null_count": 3}]),
    )
    assert results[0]["passed"] is False
    assert "3 null" in results[0]["description"]


def test_nullable_unverifiable_without_null_count(mod):
    results = mod._validate_column_from_profile(
        {"name": "id", "nullable": False},
        _profile([{"name": "id"}]),
    )
    assert results[0]["passed"] is True
    assert "could not verify" in results[0]["description"]


def test_unique_violation_fails(mod):
    results = mod._validate_column_from_profile(
        {"name": "id", "unique": True},
        _profile([{"name": "id", "distinct_count": 90}], row_count=100),
    )
    assert results[0]["passed"] is False
    assert "duplicate" in results[0]["description"]


def test_unique_unverifiable_without_distinct_count_or_row_count(mod):
    results = mod._validate_column_from_profile(
        {"name": "id", "unique": True},
        _profile([{"name": "id", "distinct_count": 90}]),  # no row_count
    )
    assert results[0]["passed"] is True
    assert "could not verify" in results[0]["description"]


def test_min_max_violation_fails(mod):
    results = mod._validate_column_from_profile(
        {"name": "amount", "min": 0, "max": 100},
        _profile([{"name": "amount", "min": -5, "max": 500}]),
    )
    assert results[0]["passed"] is False
    assert "min=-5" in results[0]["description"]
    assert "max=500" in results[0]["description"]


def test_min_max_unverifiable_without_profile_values(mod):
    results = mod._validate_column_from_profile(
        {"name": "amount", "min": 0, "max": 100},
        _profile([{"name": "amount"}]),
    )
    assert results[0]["passed"] is True
    assert "could not verify" in results[0]["description"]


def test_allowed_values_and_regex_emit_separate_warn_results_never_silent(mod):
    results = mod._validate_column_from_profile(
        {"name": "status", "allowed_values": ["a", "b"], "regex": "^[ab]$"},
        _profile([{"name": "status"}]),
    )
    names = {r["name"] for r in results}
    assert "schema_status_allowed_values" in names
    assert "schema_status_regex" in names
    for r in results:
        if r["name"].endswith("_allowed_values") or r["name"].endswith("_regex"):
            assert r["passed"] is False
            assert r["severity"] == "warn"
            assert "cannot verify" in r["description"]
            assert "profile_source" in r["description"]


# --------------------------------------------------------------------------
# _run_contract_from_profile -- custom checks, SLA, freshness
# --------------------------------------------------------------------------


def test_custom_checks_get_unverifiable_warn_result(mod):
    contract = {"schema": [], "checks": [{"name": "totals_match"}]}
    results = mod._run_contract_from_profile(_profile([]), contract, None, dg.AssetKey("t"))
    (r,) = [r for r in results if r["name"] == "totals_match"]
    assert r["passed"] is False
    assert r["severity"] == "warn"
    assert "cannot run from a profile_source" in r["description"]


def test_sla_first_check_passes_when_no_context(mod):
    contract = {"schema": [], "sla_max_row_count_drop_pct": 10}
    results = mod._run_contract_from_profile(_profile([], row_count=100), contract, None, dg.AssetKey("t"))
    (r,) = [r for r in results if r["name"] == "sla_row_count"]
    assert r["passed"] is True
    assert "first profile check" in r["description"]


def test_sla_warns_when_profile_has_no_row_count(mod):
    contract = {"schema": [], "sla_max_row_count_drop_pct": 10}
    results = mod._run_contract_from_profile(_profile([]), contract, None, dg.AssetKey("t"))
    (r,) = [r for r in results if r["name"] == "sla_row_count"]
    assert r["passed"] is False
    assert r["severity"] == "warn"


def test_freshness_fails_when_no_profile_timestamp(mod):
    contract = {"schema": [], "freshness_max_lag_minutes": 60}
    results = mod._run_contract_from_profile(_profile([]), contract, None, dg.AssetKey("t"))
    (r,) = [r for r in results if r["name"] == "freshness"]
    assert r["passed"] is False
    assert "no 'profile_timestamp'" in r["description"]
    # Must be a VISIBLE failed check, not silently skipped/omitted.
    assert r.get("severity") != "warn"


def test_freshness_passes_within_lag(mod):
    import datetime as dt
    now = dt.datetime.now(dt.timezone.utc)
    contract = {"schema": [], "freshness_max_lag_minutes": 60}
    results = mod._run_contract_from_profile(
        _profile([], profile_timestamp=now.isoformat()), contract, None, dg.AssetKey("t"),
    )
    (r,) = [r for r in results if r["name"] == "freshness"]
    assert r["passed"] is True


def test_freshness_fails_when_stale(mod):
    import datetime as dt
    stale = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=5)
    contract = {"schema": [], "freshness_max_lag_minutes": 60}
    results = mod._run_contract_from_profile(
        _profile([], profile_timestamp=stale.isoformat()), contract, None, dg.AssetKey("t"),
    )
    (r,) = [r for r in results if r["name"] == "freshness"]
    assert r["passed"] is False
    assert "exceeded max_lag" in r["description"]


# --------------------------------------------------------------------------
# profile_source fetchers -- mock only the network/SDK boundary
# --------------------------------------------------------------------------


class _FakeToken:
    def __init__(self, token):
        self.token = token


class _FakeCredential:
    def __init__(self, token="fake-token", raise_on_get=False):
        self._token = token
        self._raise = raise_on_get

    def get_token(self, scope):
        if self._raise:
            raise RuntimeError("auth exploded")
        return _FakeToken(self._token)


def test_onelake_profile_happy_path(mod):
    profile_source = {
        "kind": "onelake_file",
        "workspace_id": "ws-guid",
        "lakehouse_id": "lh-guid",
        "path_template": "Files/_dq_profiles/{asset_key}/{date}.json",
    }
    fake_resp = mock.Mock(status_code=200, text='{"row_count": 10, "columns": []}')
    with mock.patch.object(mod, "_onelake_credential", return_value=_FakeCredential()), \
         mock.patch("requests.get", return_value=fake_resp) as m_get:
        profile = mod._read_onelake_profile(profile_source, "orders")
    assert profile == {"row_count": 10, "columns": []}
    called_url = m_get.call_args[0][0]
    assert called_url.startswith("https://onelake.dfs.fabric.microsoft.com/ws-guid/lh-guid/Files/_dq_profiles/orders/")
    assert m_get.call_args[1]["headers"]["Authorization"] == "Bearer fake-token"


def test_onelake_profile_auth_failure_raises_dagster_failure(mod):
    profile_source = {"kind": "onelake_file", "workspace_id": "ws", "lakehouse_id": "lh"}
    with mock.patch.object(mod, "_onelake_credential", return_value=_FakeCredential(raise_on_get=True)):
        with pytest.raises(dg.Failure, match="couldn't acquire a storage-scoped token"):
            mod._read_onelake_profile(profile_source, "orders")


def test_onelake_profile_non_2xx_raises_dagster_failure(mod):
    profile_source = {"kind": "onelake_file", "workspace_id": "ws", "lakehouse_id": "lh"}
    fake_resp = mock.Mock(status_code=404, text="not found")
    with mock.patch.object(mod, "_onelake_credential", return_value=_FakeCredential()), \
         mock.patch("requests.get", return_value=fake_resp):
        with pytest.raises(dg.Failure, match="couldn't read profile"):
            mod._read_onelake_profile(profile_source, "orders")


def test_sql_profile_happy_path(mod):
    profile_source = {
        "kind": "sql_query",
        "connection_url": "sqlite://",
        "query": "SELECT name, type FROM profile_cols",
        "row_count_query": "SELECT COUNT(*) FROM t",
    }

    fake_row = mock.Mock()
    fake_row._mapping = {"name": "id", "type": "int64", "null_count": None}
    fake_conn = mock.MagicMock()
    fake_conn.__enter__.return_value = fake_conn
    fake_conn.execute.return_value = [fake_row]
    fake_engine = mock.Mock()
    fake_engine.connect.return_value = fake_conn

    # First execute() call (the profile query) returns iterable rows; second
    # (row_count_query) returns a result whose .scalar() gives the count.
    scalar_result = mock.Mock()
    scalar_result.scalar.return_value = 42

    def _execute(stmt):
        text_str = str(stmt)
        if "COUNT" in text_str:
            return scalar_result
        return [fake_row]
    fake_conn.execute.side_effect = _execute

    with mock.patch("sqlalchemy.create_engine", return_value=fake_engine):
        profile = mod._read_sql_profile(profile_source)

    assert profile["row_count"] == 42
    assert profile["columns"] == [{"name": "id", "type": "int64"}]  # None values dropped


def test_sql_profile_missing_query_raises(mod):
    with pytest.raises(ValueError, match="requires 'query'"):
        mod._read_sql_profile({"kind": "sql_query", "connection_url": "sqlite://"})


def test_s3_profile_happy_path(mod):
    profile_source = {
        "kind": "s3_object", "bucket": "my-bucket", "key": "profiles/orders.json",
        "region_name": "us-east-1",
    }
    body = mock.Mock()
    body.read.return_value = b'{"row_count": 5, "columns": [{"name": "id"}]}'
    fake_client = mock.Mock()
    fake_client.get_object.return_value = {"Body": body}

    with mock.patch("boto3.client", return_value=fake_client) as m_client:
        profile = mod._read_s3_profile(profile_source)

    assert profile == {"row_count": 5, "columns": [{"name": "id"}]}
    fake_client.get_object.assert_called_once_with(Bucket="my-bucket", Key="profiles/orders.json")
    assert m_client.call_args[1]["region_name"] == "us-east-1"


def test_s3_profile_missing_bucket_or_key_raises(mod):
    with pytest.raises(ValueError, match="requires 'bucket' and 'key'"):
        mod._read_s3_profile({"kind": "s3_object", "bucket": "b"})


def test_fetch_profile_dispatches_by_kind(mod):
    with mock.patch.object(mod, "_read_s3_profile", return_value={"columns": []}) as m:
        mod._fetch_profile({"kind": "s3_object", "bucket": "b", "key": "k"}, "orders")
    m.assert_called_once()


# --------------------------------------------------------------------------
# End-to-end: real Dagster execution (dg.materialize), mocking only
# _fetch_profile (the network boundary) -- proves the check actually runs,
# reports results, enforces on_violation, and persists SLA history via
# real AssetObservations across two separate runs on the same instance.
# --------------------------------------------------------------------------


def _dummy_asset(key: str):
    @dg.asset(key=key)
    def _a():
        return None
    return _a


def test_end_to_end_on_violation_block_raises_on_real_failure(mod):
    comp = mod.DataContractComponent(
        target_asset_key="orders",
        profile_source={"kind": "s3_object", "bucket": "b", "key": "k.json"},
        contract={
            "version": "1.0.0",
            "schema": [{"name": "id", "type": "int64", "nullable": False}],
        },
        on_violation="block",
    )
    defs = comp.build_defs(None)
    (check_def,) = list(defs.asset_checks)
    bad_profile = {"row_count": 10, "columns": [{"name": "id", "type": "int64", "null_count": 2}]}

    with mock.patch.object(mod, "_fetch_profile", return_value=bad_profile):
        instance = dg.DagsterInstance.ephemeral()
        result = dg.materialize([_dummy_asset("orders"), check_def], instance=instance, raise_on_error=False)
    assert result.success is False


def test_end_to_end_on_violation_warn_does_not_raise(mod):
    comp = mod.DataContractComponent(
        target_asset_key="orders",
        profile_source={"kind": "s3_object", "bucket": "b", "key": "k.json"},
        contract={
            "version": "1.0.0",
            "schema": [{"name": "id", "type": "int64", "nullable": False}],
        },
        on_violation="warn",
    )
    defs = comp.build_defs(None)
    (check_def,) = list(defs.asset_checks)
    bad_profile = {"row_count": 10, "columns": [{"name": "id", "type": "int64", "null_count": 2}]}

    with mock.patch.object(mod, "_fetch_profile", return_value=bad_profile):
        instance = dg.DagsterInstance.ephemeral()
        result = dg.materialize([_dummy_asset("orders"), check_def], instance=instance)
    assert result.success is True
    evals = {e.check_name: e.passed for e in result.get_asset_check_evaluations()}
    assert evals["schema_id"] is False


def test_end_to_end_sla_drop_detected_across_two_real_runs(mod):
    """Proves the AssetObservation-based profile_row_count history actually
    works across separate runs -- the first run can't see a prior value,
    the second (same instance) sees the first's row_count and flags the
    drop. This is the mechanism `_prior_profile_row_count` relies on."""
    comp = mod.DataContractComponent(
        target_asset_key="orders",
        profile_source={"kind": "s3_object", "bucket": "b", "key": "k.json"},
        contract={"version": "1.0.0", "schema": [], "sla_max_row_count_drop_pct": 10},
        on_violation="warn",
    )
    defs = comp.build_defs(None)
    (check_def,) = list(defs.asset_checks)
    dummy = _dummy_asset("orders")
    instance = dg.DagsterInstance.ephemeral()

    with mock.patch.object(mod, "_fetch_profile", return_value={"row_count": 100, "columns": []}):
        r1 = dg.materialize([dummy, check_def], instance=instance)
    assert r1.success is True
    first_evals = {e.check_name: e.description for e in r1.get_asset_check_evaluations()}
    assert "first profile check" in first_evals["sla_row_count"]

    with mock.patch.object(mod, "_fetch_profile", return_value={"row_count": 50, "columns": []}):
        r2 = dg.materialize([dummy, check_def], instance=instance)
    second_evals = {e.check_name: (e.passed, e.description) for e in r2.get_asset_check_evaluations()}
    passed, desc = second_evals["sla_row_count"]
    assert passed is False
    assert "drop 50.0%" in desc
    assert "prior profile 100" in desc
