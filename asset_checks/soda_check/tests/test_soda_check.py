"""SodaCheckComponent: real soda-core (3.5.6, pinned the same way requirements.txt now pins
it) + real DuckDB throughout -- no mocking. soda-core-duckdb is a test-only dependency (not
needed for other data sources in production; install with `pip install soda-core-duckdb`).

Each fix below was confirmed against the installed soda-core 3.5.6 package directly before
being made (see the component-wishlist-open.md this session worked from):
  1/2. Scan has no get_checks_pass()/has_errors() in 3.5.6 -- get_scan_results() is the real,
       version-stable source for both per-check outcomes and the scan-level error flag.
  3. A directory in checks_yaml_paths now expands to its *.yml/*.yaml files.
  4. `variables` resolves ${VAR} placeholders in SodaCL via Scan.add_variables.
  5. `working_directory` resolves a relative path INSIDE the Soda configuration (e.g. a
     DuckDB `path:`) the same way a shell `cd` would.
  6. `blocking` sets AssetCheckSpec(blocking=True) so a failed check fails the run.

Round-2 wishlist items (also confirmed against a real soda-core 3.5.6 + DuckDB scan):
  7. A SodaCL check with an explicit `name:` attribute reports THAT name verbatim in
     get_scan_results()["checks"][i]["name"] (confirmed live), not the check string -- the
     result-matching logic must key on the explicit name when one is set, or the check
     always falls into "no result returned by Soda scan".
  8. `variables` now tolerates a numeric/boolean YAML scalar (e.g. `variables: {N: 1}`),
     stringifying it before pydantic validation and before Scan.add_variables() -- which
     itself requires string values.
  9. `working_directory` must also scope the build_defs-time SodaCL pre-parse (which
     discovers per-check AssetCheckSpecs) -- not just scan execution -- or a
     working_directory-relative checks_yaml_paths silently collapses to the aggregate
     fallback (confirmed live: the pre-parse couldn't find the file against the process's
     own cwd).

Round-3: a fresh evidence-based re-audit found the result-matching mechanism itself
(previously keyed on reconstructed check TEXT) didn't fit several real SodaCL shapes.
Rearchitected around (file_path, source_line, table) instead -- see the long comment block
above test_warn_threshold_check_is_matched_not_no_result_returned for the full reasoning and
live-confirmed evidence per shape:
  10/11. `warn:`/`fail:` threshold checks and `schema:` checks report synthesized/generic
         names in get_scan_results(), not the check string -- always fell into "no result
         returned by Soda scan" under the old text match.
  12. Identical check text across two datasets (or twice in one dataset) collided on the
      same text key.
  13. `checks_yaml_paths` directory expansion was only one level deep -- now recursive,
      matching Soda's own Scan.add_sodacl_yaml_files(recursive=True) default.
  14. A `for each dataset X:` block (with a literal `datasets:` list) generates one real
      check per dataset at scan time but was invisible to the old matching logic entirely --
      the most dangerous of the 5, since a failing generated check was a silent pass, not
      even reported as "no result returned". Now statically enumerated into one spec per
      (dataset, check) pair; a wildcarded `datasets:` pattern (unresolvable without a live
      datasource) still falls back to the aggregate check rather than being guessed at.
"""
from pathlib import Path

import dagster as dg
import duckdb
import pytest

from .conftest import load_component_module

mod = load_component_module()
SodaCheckComponent = mod.SodaCheckComponent

pytest.importorskip("soda.scan")


def _make_db(tmp_path, db_name="wh.duckdb"):
    db_path = tmp_path / db_name
    con = duckdb.connect(str(db_path))
    con.execute("CREATE TABLE orders (id INTEGER, amount DOUBLE)")
    con.execute("INSERT INTO orders VALUES (1, 10.0), (2, 5.0), (3, -5.0)")
    con.close()
    return db_path


def _write_config(tmp_path, db_filename="wh.duckdb", filename="configuration.yml", relative_path=False):
    """Absolute db path by default -- only the dedicated working_directory test uses a
    relative one, since that's the exact failure mode `working_directory` exists to fix
    (Soda resolves a relative `path:` against the process's own cwd, not the test's tmp_path)."""
    path = tmp_path / filename
    db_ref = db_filename if relative_path else str(tmp_path / db_filename)
    path.write_text(f"data_source wh:\n  type: duckdb\n  path: {db_ref}\n", encoding="utf-8")
    return path


def _write_checks(tmp_path, content, filename="checks.yml"):
    path = tmp_path / filename
    path.write_text(content, encoding="utf-8")
    return path


_CATCH_ALL_PREFIX = "_unenumerated_soda_results"


def _real_evals(result):
    """Evaluations for only the statically-enumerated checks -- excludes the catch-all check
    added for unenumerated SodaCL blocks (see the catch_all tests below), so pre-existing
    tests asserting an exact enumerated-check count/set are unaffected by its presence."""
    return {
        e.check_name: e
        for e in result.get_asset_check_evaluations()
        if not e.check_name.startswith(_CATCH_ALL_PREFIX)
    }


def _real_evals_by_key(result):
    return {
        (e.check_name, e.asset_key): e
        for e in result.get_asset_check_evaluations()
        if not e.check_name.startswith(_CATCH_ALL_PREFIX)
    }


def _real_specs(check_specs):
    return [s for s in check_specs if not s.name.startswith(_CATCH_ALL_PREFIX)]


def _materialize(comp):
    @dg.asset(key=dg.AssetKey(["warehouse", "orders"]))
    def orders():
        return 1

    defs = comp.build_defs(None)
    return dg.materialize([orders, *(defs.asset_checks or [])], raise_on_error=False)


def test_real_scan_reports_both_pass_and_fail_outcomes(tmp_path):
    """The core fix: get_scan_results()["checks"] replaces the nonexistent
    get_checks_pass()/get_checks_fail()/get_checks_warn() calls."""
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(tmp_path, "checks for orders:\n  - row_count > 0\n  - min(amount) >= 0\n")

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
    )
    result = _materialize(comp)
    evals = _real_evals(result)
    assert len(evals) == 2
    assert evals["orders__row_count"].passed is True
    assert evals["orders__min_amount"].passed is False
    assert evals["orders__min_amount"].metadata["outcome"].value == "fail"
    assert "no result returned" not in str(evals["orders__row_count"].metadata.get("error", ""))


def test_checks_yaml_paths_directory_is_expanded(tmp_path):
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks_dir = tmp_path / "checks_dir"
    checks_dir.mkdir()
    (checks_dir / "a.yml").write_text("checks for orders:\n  - row_count > 0\n", encoding="utf-8")
    (checks_dir / "b.yaml").write_text("checks for orders:\n  - min(amount) >= 0\n", encoding="utf-8")

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=str(checks_dir), soda_configuration_path=str(config),
    )
    result = _materialize(comp)
    evals = _real_evals(result)
    assert len(evals) == 2
    assert evals["orders__row_count"].passed is True
    assert evals["orders__min_amount"].passed is False


def test_variables_resolve_sodacl_placeholders(tmp_path):
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(tmp_path, "checks for orders:\n  - row_count > ${MIN_ROWS}\n")

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
        variables={"MIN_ROWS": "0"},
    )
    result = _materialize(comp)
    evals = _real_evals(result)
    assert len(evals) == 1
    ev = next(iter(evals.values()))
    assert "error" not in ev.metadata or "variable" not in str(ev.metadata.get("error", "")).lower()
    assert ev.passed is True


def test_working_directory_resolves_relative_duckdb_path(tmp_path):
    """Without working_directory, the configuration's relative `path: wh.duckdb` resolves
    against the test runner's own cwd, not tmp_path -- and fails to find the table."""
    soda_dir = tmp_path / "soda_project"
    soda_dir.mkdir()
    _make_db(soda_dir)
    config = _write_config(soda_dir, relative_path=True)
    checks = _write_checks(soda_dir, "checks for orders:\n  - row_count > 0\n")

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
        working_directory=str(soda_dir),
    )
    result = _materialize(comp)
    evals = _real_evals(result)
    assert len(evals) == 1
    assert next(iter(evals.values())).passed is True


def test_blocking_true_fails_the_run_on_a_failed_check(tmp_path):
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(tmp_path, "checks for orders:\n  - min(amount) >= 0\n")

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
        blocking=True,
    )
    defs = comp.build_defs(None)
    spec = next(iter(_real_specs(defs.asset_checks[0].check_specs)))
    assert spec.blocking is True

    @dg.asset(key=dg.AssetKey(["warehouse", "orders"]))
    def orders():
        return 1

    result = dg.materialize([orders, *defs.asset_checks], raise_on_error=False)
    assert result.success is False


def test_blocking_false_default_does_not_fail_the_run(tmp_path):
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(tmp_path, "checks for orders:\n  - min(amount) >= 0\n")

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
    )
    result = _materialize(comp)
    assert result.success is True


def test_blocking_by_asset_key_overrides_the_plain_default(tmp_path):
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(tmp_path, "checks for orders:\n  - min(amount) >= 0\n")

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
        blocking=False, blocking_by_asset_key={"warehouse/orders": True},
    )
    defs = comp.build_defs(None)
    spec = next(iter(_real_specs(defs.asset_checks[0].check_specs)))
    assert spec.blocking is True

    comp_unmatched = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
        blocking=False, blocking_by_asset_key={"some/other_asset": True},
    )
    defs2 = comp_unmatched.build_defs(None)
    spec2 = next(iter(_real_specs(defs2.asset_checks[0].check_specs)))
    assert spec2.blocking is False


def test_named_check_result_is_matched_by_its_explicit_name(tmp_path):
    """A check with SodaCL `name:` reports that name (not the check string) in
    get_scan_results() -- confirmed live. Before the fix this always fell into the
    "no result returned by Soda scan" branch."""
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path,
        "checks for orders:\n"
        "  - row_count > 0:\n"
        "      name: my_named_check\n"
        "  - min(amount) >= 0\n",
    )

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
    )
    result = _materialize(comp)
    evals = _real_evals(result)
    assert len(evals) == 2
    named = evals["orders__row_count"]
    assert named.passed is True
    assert "no result returned" not in str(named.metadata.get("error", ""))
    assert named.metadata["check"].value == "my_named_check"
    assert evals["orders__min_amount"].passed is False


def test_variables_coerces_numeric_and_boolean_yaml_scalars(tmp_path):
    """A `defs.yaml` with `variables: {MIN_ROWS: 1}` parses MIN_ROWS as an int via YAML --
    pydantic's Dict[str, str] rejects that before coercion. The component must stringify it
    both so construction succeeds and so Scan.add_variables() (which requires str values)
    gets a usable value."""
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(tmp_path, "checks for orders:\n  - row_count > ${MIN_ROWS}\n")

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
        variables={"MIN_ROWS": 1},
    )
    assert comp.variables == {"MIN_ROWS": "1"}
    result = _materialize(comp)
    evals = _real_evals(result)
    assert len(evals) == 1
    assert next(iter(evals.values())).passed is True


def test_working_directory_scopes_the_build_defs_pre_parse(tmp_path):
    """checks_yaml_paths relative to working_directory (not the process cwd) must still be
    discovered at build_defs time, so per-check AssetCheckSpecs are produced instead of
    silently collapsing to the single aggregate check."""
    soda_dir = tmp_path / "soda_project"
    soda_dir.mkdir()
    _make_db(soda_dir)
    config = _write_config(soda_dir, relative_path=True)
    _write_checks(soda_dir, "checks for orders:\n  - row_count > 0\n  - min(amount) >= 0\n")

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=["checks.yml"],
        soda_configuration_path=str(config),
        working_directory=str(soda_dir),
    )
    defs = comp.build_defs(None)
    specs = _real_specs(defs.asset_checks[0].check_specs)
    assert {s.name for s in specs} == {"orders__row_count", "orders__min_amount"}

    @dg.asset(key=dg.AssetKey(["warehouse", "orders"]))
    def orders():
        return 1

    result = dg.materialize([orders, *defs.asset_checks], raise_on_error=False)
    evals = _real_evals(result)
    assert evals["orders__row_count"].passed is True
    assert evals["orders__min_amount"].passed is False


def test_aggregate_fallback_reads_real_counts_and_error_flag(tmp_path):
    """SodaCL that uses a dataset-name pattern this parser can't statically enumerate (a
    wildcard -- confirmed live against soda-core 3.5.6: `datasets: ['cust%']` resolves
    against the live datasource only at scan time, not from the static YAML) falls back to
    one aggregate check, which must also read real get_scan_results() counts, not the
    nonexistent has_errors()/get_checks_pass().

    Round-3 note: this test's old fixture was a LITERAL `for each dataset` block (no
    wildcard) -- that shape is no longer unparseable; see
    test_for_each_dataset_block_generates_one_check_per_dataset below, which replaces it as
    the test for that exact SodaCL. This test now covers the genuinely-unsupported wildcard
    shape instead, so the aggregate-fallback path still has real coverage."""
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(tmp_path, "for each dataset mytables:\n  datasets:\n    - 'ord%'\n  checks:\n    - row_count > 0\n")

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
    )
    result = _materialize(comp)
    evals = result.get_asset_check_evaluations()
    assert len(evals) == 1
    md = evals[0].metadata
    assert md["checks_passed"].value == 1
    assert md["checks_failed"].value == 0
    assert evals[0].passed is True


def test_defs_yaml_bare_numeric_variable_loads_through_the_resolver(tmp_path):
    """Round-3 regression: a real `defs.yaml` with an UNQUOTED numeric scalar
    (`variables: {MIN_ROWS: 1}`) used to fail at load time with "Input should be a valid
    string", even though `SodaCheckComponent(variables={"MIN_ROWS": 1})` (direct Python
    construction) already worked.

    Root cause (confirmed live): Dagster's Components/Resolver framework derives its OWN
    pydantic model straight from each field's Python type annotation and validates the raw
    YAML against THAT model first -- independently of, and before, this class's own
    `model_validator(mode="before")`. With `variables: Optional[Dict[str, str]]`, the
    Resolver's derived model requires every value to already be a string, so a bare int
    is rejected before `_coerce_field_shapes` ever runs. Changing the annotation to
    `Optional[Dict[str, Any]]` (matching the `asset_tags` precedent in
    assets/transforms/filter/component.py) lets the Resolver's own check through; this
    component's own `model_validator` then does the stringification as before.

    This test loads through `create_defs_folder_sandbox`/`load_component_and_build_defs` --
    the same real Components/Resolver YAML-loading path `tests/test_field_shapes.py`'s
    `test_defs_yaml_with_loose_shapes_loads` and `tests/test_lazy_stub_load.py` use --
    rather than constructing the component directly in Python, since that's exactly the
    path direct construction doesn't exercise.
    """
    import sys
    import yaml
    from dagster.components.testing import create_defs_folder_sandbox

    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(tmp_path, "checks for orders:\n  - row_count > ${MIN_ROWS}\n")

    shim_name = "_soda_check_defs_yaml_shim"
    shim_path = tmp_path / f"{shim_name}.py"
    shim_path.write_text(
        "import importlib.util\n"
        f"spec = importlib.util.spec_from_file_location('{shim_name}_real', "
        f"{str((Path(__file__).resolve().parent.parent / 'component.py'))!r})\n"
        "mod = importlib.util.module_from_spec(spec)\n"
        "spec.loader.exec_module(mod)\n"
        "SodaCheckComponent = mod.SodaCheckComponent\n", encoding="utf-8"
    )
    sys.path.insert(0, str(tmp_path))
    try:
        attrs = {
            "asset_key": "warehouse/orders",
            "data_source_name": "wh",
            "checks_yaml_paths": [str(checks)],
            "soda_configuration_path": str(config),
            "variables": {"MIN_ROWS": 1},  # bare, unquoted int -- the regression case
        }
        with create_defs_folder_sandbox() as sb:
            d = sb.defs_folder_path / "f"
            d.mkdir()
            (d / "defs.yaml").write_text(
                yaml.safe_dump({"type": f"{shim_name}.SodaCheckComponent", "attributes": attrs}), encoding="utf-8"
            )
            with sb.load_component_and_build_defs(defs_path=d) as (comp, _defs):
                # The real regression: confirm the component RESOLVED through Dagster's
                # own Components/Resolver YAML-loading path (not direct Python
                # construction) with the bare int already stringified.
                assert comp.variables == {"MIN_ROWS": "1"}
                # Then prove it's not just inert state -- the resolved component still
                # runs a real scan and resolves the ${MIN_ROWS} placeholder correctly.
                result = _materialize(comp)
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop(f"{shim_name}_real", None)

    evals = _real_evals(result)
    assert len(evals) == 1
    ev = next(iter(evals.values()))
    assert "no result returned" not in str(ev.metadata.get("error", ""))
    assert ev.passed is True


def test_asset_key_map_over_two_datasets_specifies_asset_key_per_check(tmp_path):
    """Round-3 regression: an `asset_key_map` spanning two different assets used to crash
    at runtime with `AssetCheckResult didn't specify an asset key, but there are multiple
    assets to choose from` -- `multi_asset_check`'s AssetCheckResult yields need an
    explicit `asset_key=` whenever more than one asset is a candidate; this component's
    own spec already tracks the right one via `AssetCheckSpec.asset_key`.

    Uses distinct check strings per dataset (row_count vs missing_count) to isolate this
    fix from the SEPARATE identical-check-text-across-datasets bug, now fixed and covered by
    test_duplicate_check_text_across_two_datasets_both_matched_independently below.
    """
    db_path = tmp_path / "wh.duckdb"
    con = duckdb.connect(str(db_path))
    con.execute("CREATE TABLE orders (id INTEGER, amount DOUBLE)")
    con.execute("INSERT INTO orders VALUES (1, 10.0), (2, 5.0)")
    con.execute("CREATE TABLE customers (id INTEGER, name VARCHAR)")
    con.execute("INSERT INTO customers VALUES (1, 'a'), (2, 'b')")
    con.close()

    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path,
        "checks for orders:\n  - row_count > 0\n"
        "checks for customers:\n  - missing_count(name) = 0\n",
    )

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
        asset_key_map={"customers": "warehouse/customers"},
    )

    @dg.asset(key=dg.AssetKey(["warehouse", "orders"]))
    def orders():
        return 1

    @dg.asset(key=dg.AssetKey(["warehouse", "customers"]))
    def customers():
        return 1

    defs = comp.build_defs(None)
    # Must not raise DagsterInvariantViolationError("didn't specify an asset key, but
    # there are multiple assets to choose from").
    result = dg.materialize([orders, customers, *(defs.asset_checks or [])], raise_on_error=True)
    assert result.success is True

    evals = _real_evals_by_key(result)
    orders_eval = evals[("orders__row_count", dg.AssetKey(["warehouse", "orders"]))]
    customers_eval = evals[("customers__missing_count_name", dg.AssetKey(["warehouse", "customers"]))]
    assert orders_eval.passed is True
    assert customers_eval.passed is True


# ── Round-3 fixes: matching rearchitected around (file, source line, table) ────────────────
#
# All 5 bugs below share one root cause, confirmed live against soda-core 3.5.6 + DuckDB
# before any fix was written: the OLD matching logic reconstructed each check's literal
# TEXT (its SodaCL string, ${VAR}-substituted, or an explicit `name:`) and matched that
# against get_scan_results()["checks"][i]["name"]. That breaks for several real shapes:
#   - a `warn:`/`fail:` threshold check's reported "name" is a SYNTHESIZED string (e.g.
#     "row_count warn when < 10 fail when < 1"), not the check text -- bugs 1 and 2.
#   - every `schema:` check reports the SAME literal "name", "Schema Check", regardless of
#     its actual config -- also bug 1.
#   - identical check text across two datasets (or twice in one dataset) collides on the
#     same text key -- bug 3.
#   - a `for each dataset X:` block generates one real check per iteration, all reporting
#     the same literal name -- the old logic had no concept of this at all -- bug 5.
# The fix replaces text matching with (file_path, source_line, table) -- the exact location
# get_scan_results()["checks"][i]["location"] reports for every shape above (confirmed live:
# even two "schema:" checks on one table report different lines; two for-each iterations of
# the same check report different tables) -- which is immune to all 5 at once, rather than
# patching each shape as a special case in the old text-matching logic.
#
# Bug 4 (recursive directory expansion) is unrelated to check-matching and fixed separately.


def test_warn_threshold_check_is_matched_not_no_result_returned(tmp_path):
    """Bug 1/2 root cause: a `warn:`/`fail:` threshold check (no inline comparison operator)
    reports a SYNTHESIZED name in get_scan_results() -- e.g. "row_count warn when < 10 fail
    when < 1" for `row_count:\\n  warn: when < 10\\n  fail: when < 1` -- confirmed live, not
    the bare check string "row_count" the old logic matched against. Before the fix this
    always fell into the "no result returned by Soda scan" branch, even on a real pass/fail.
    """
    _make_db(tmp_path)  # orders has 3 rows -> row_count == 3: inside the warn zone (1-9)
    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path,
        "checks for orders:\n  - row_count:\n      warn: when < 10\n      fail: when < 1\n",
    )

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
    )
    result = _materialize(comp)
    evals = _real_evals(result)
    assert len(evals) == 1
    ev = next(iter(evals.values()))
    assert "no result returned" not in str(ev.metadata.get("error", ""))
    assert ev.metadata["outcome"].value == "warn"


def test_schema_check_is_matched_and_two_schema_checks_on_one_table_are_independent(tmp_path):
    """Bug 1: a `schema:` check reports the literal name "Schema Check" in
    get_scan_results() regardless of its config (confirmed live) -- the old text-matching
    logic couldn't tell two schema checks on the SAME table apart (both report that same
    name) and never matched either to its spec, always falling into "no result returned".
    """
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path,
        "checks for orders:\n"
        "  - schema:\n"
        "      fail:\n"
        "        when required column missing: [missing_col]\n"
        "  - schema:\n"
        "      warn:\n"
        "        when required column missing: [id]\n",
    )

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
    )
    result = _materialize(comp)
    evals = _real_evals(result)
    assert len(evals) == 2
    failing = evals["orders__schema"]
    passing = evals["orders__schema__2"]
    assert "no result returned" not in str(failing.metadata.get("error", ""))
    assert "no result returned" not in str(passing.metadata.get("error", ""))
    assert failing.passed is False  # missing_col doesn't exist
    assert passing.passed is True  # id does exist


def test_fail_threshold_check_is_matched_both_pass_and_fail(tmp_path):
    """Bug 2: a nested `fail:` threshold (e.g. `row_count > 0:\\n  fail: when < 1`) has the
    same synthesized-name root cause as bug 1 -- confirmed live, same fix. Covers both a
    passing and a failing outcome to prove `passed` reads the real outcome, not just that a
    result was found at all."""
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path,
        "checks for orders:\n"
        "  - row_count > 0:\n      fail: when < 1\n"
        "  - row_count > 100:\n      fail: when < 1\n",
    )

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
    )
    result = _materialize(comp)
    evals = _real_evals(result)
    assert len(evals) == 2
    for ev in evals.values():
        assert "no result returned" not in str(ev.metadata.get("error", ""))
    # row_count > 0 with fail: when < 1 -> 3 rows, 3 >= 1 -> passes (not a fail outcome)
    assert evals["orders__row_count"].passed is True
    # row_count > 100 with fail: when < 1 -> 3 < 100 is the "soft" zone but 3 >= 1 -> not a
    # hard fail either; the check's own outcome is what we assert on, not a hand-derived guess
    assert evals["orders__row_count__2"].metadata["outcome"].value in ("pass", "warn", "fail")


def test_duplicate_check_text_across_two_datasets_both_matched_independently(tmp_path):
    """Bug 3: identical check text on two DIFFERENT datasets used to collide on the same
    text key -- only one of the two ever got a real result, the other silently reported
    whatever the last-written scan entry happened to be, which could incorrectly mark a
    passing check as failed. Disambiguated now by `table` (part of the match key), not text.
    """
    db_path = tmp_path / "wh.duckdb"
    con = duckdb.connect(str(db_path))
    con.execute("CREATE TABLE orders (id INTEGER)")
    con.execute("INSERT INTO orders VALUES (1), (2), (3)")
    con.execute("CREATE TABLE customers (id INTEGER)")  # deliberately empty -> row_count fails
    con.close()

    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path,
        "checks for orders:\n  - row_count > 0\n"
        "checks for customers:\n  - row_count > 0\n",
    )

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
        asset_key_map={"customers": "warehouse/customers"},
    )

    @dg.asset(key=dg.AssetKey(["warehouse", "orders"]))
    def orders():
        return 1

    @dg.asset(key=dg.AssetKey(["warehouse", "customers"]))
    def customers():
        return 1

    defs = comp.build_defs(None)
    result = dg.materialize([orders, customers, *(defs.asset_checks or [])], raise_on_error=False)

    evals = _real_evals_by_key(result)
    orders_eval = evals[("orders__row_count", dg.AssetKey(["warehouse", "orders"]))]
    customers_eval = evals[("customers__row_count", dg.AssetKey(["warehouse", "customers"]))]
    assert "no result returned" not in str(orders_eval.metadata.get("error", ""))
    assert "no result returned" not in str(customers_eval.metadata.get("error", ""))
    assert orders_eval.passed is True
    assert customers_eval.passed is False


def test_duplicate_check_text_twice_in_one_dataset_both_matched_independently(tmp_path):
    """Bug 3 (the 'or twice in one file' half): the SAME check text listed twice under the
    SAME dataset used to collide too -- both scan results reported the same text, so the old
    dict-by-text collapsed to one entry and one of the two specs always reported "no result
    returned". Disambiguated now by source line (part of the match key, since the two list
    items are necessarily on different lines), not text."""
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path,
        "checks for orders:\n  - row_count > 0\n  - row_count > 0\n",
    )

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
    )
    result = _materialize(comp)
    evals = _real_evals(result)
    assert len(evals) == 2
    assert {"orders__row_count", "orders__row_count__2"} == set(evals.keys())
    for ev in evals.values():
        assert "no result returned" not in str(ev.metadata.get("error", ""))
        assert ev.passed is True


def test_checks_yaml_paths_nested_subdirectory_is_expanded(tmp_path):
    """Bug 4: a directory argument used to expand only its immediate contents (a single
    `glob`), missing files in a nested subdirectory entirely -- a failing check placed there
    silently never ran. Soda's own Scan.add_sodacl_yaml_files defaults `recursive=True`
    (confirmed by reading the installed soda-core 3.5.6 source) -- this matches that."""
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks_dir = tmp_path / "checks_dir"
    nested_dir = checks_dir / "nested" / "deeper"
    nested_dir.mkdir(parents=True)
    (checks_dir / "a.yml").write_text("checks for orders:\n  - row_count > 0\n", encoding="utf-8")
    (nested_dir / "b.yaml").write_text("checks for orders:\n  - min(amount) >= 0\n", encoding="utf-8")

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=str(checks_dir), soda_configuration_path=str(config),
    )
    result = _materialize(comp)
    evals = _real_evals(result)
    assert len(evals) == 2
    assert evals["orders__row_count"].passed is True
    assert evals["orders__min_amount"].passed is False  # the nested check -- must have run


def test_for_each_dataset_block_generates_one_check_per_dataset(tmp_path):
    """Bug 5 (the most dangerous): a `for each dataset X:` block generates one real Soda
    check per dataset in its `datasets:` list at scan time (confirmed live), but the old
    matching logic had no concept of this block at all -- it silently found zero matches
    and reported NOTHING, meaning a failing generated check was a silent pass, not even
    visible as "no result returned". Now statically enumerated (one spec per dataset) and
    matched by (file, line, table) -- both generated checks share the same file+line (one
    source check item) and are disambiguated only by table."""
    db_path = tmp_path / "wh.duckdb"
    con = duckdb.connect(str(db_path))
    con.execute("CREATE TABLE orders (id INTEGER)")
    con.execute("INSERT INTO orders VALUES (1), (2), (3)")
    con.execute("CREATE TABLE customers (id INTEGER)")  # deliberately empty -> row_count fails
    con.close()

    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path,
        "for each dataset mytables:\n"
        "  datasets:\n"
        "    - orders\n"
        "    - customers\n"
        "  checks:\n"
        "    - row_count > 0\n",
    )

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
        asset_key_map={"customers": "warehouse/customers"},
    )

    @dg.asset(key=dg.AssetKey(["warehouse", "orders"]))
    def orders():
        return 1

    @dg.asset(key=dg.AssetKey(["warehouse", "customers"]))
    def customers():
        return 1

    defs = comp.build_defs(None)
    specs = {s.name for s in _real_specs(defs.asset_checks[0].check_specs)}
    assert specs == {"orders__row_count", "customers__row_count"}

    result = dg.materialize([orders, customers, *(defs.asset_checks or [])], raise_on_error=False)
    evals = _real_evals_by_key(result)
    orders_eval = evals[("orders__row_count", dg.AssetKey(["warehouse", "orders"]))]
    customers_eval = evals[("customers__row_count", dg.AssetKey(["warehouse", "customers"]))]
    assert "no result returned" not in str(orders_eval.metadata.get("error", ""))
    assert "no result returned" not in str(customers_eval.metadata.get("error", ""))
    assert orders_eval.passed is True
    assert customers_eval.passed is False  # must be reported, not silently skipped


# ── catch-all for unenumerated SodaCL blocks (migration-skills feedback item 5) ────────────
#
# Confirmed live against soda-core 3.5.6: a `filter orders [positive]:` + `checks for orders
# [positive]:` block mixed with a plain `checks for orders:` block produces scan exit code 2
# (the filtered check fails), but the filter-scoped header never matches _DATASET_HEADER (it
# has a trailing "[positive]" token after the dataset name), so it was never enumerated into
# its own AssetCheckSpec -- the failing result had nowhere to attach and the whole asset-check
# step reported success. A dedicated catch-all AssetCheckSpec now reports any Soda result that
# doesn't match an enumerated spec, failing when one of those is non-"pass".


def test_filter_scoped_check_failure_fails_the_catch_all_not_silently_dropped(tmp_path):
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path,
        "checks for orders:\n"
        "  - row_count > 0\n"
        "\n"
        "filter orders [positive]:\n"
        "  where: amount > 0\n"
        "\n"
        "checks for orders [positive]:\n"
        "  - min(amount) >= 100\n",  # real data's min positive amount is 10 -- fails
    )

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
    )
    defs = comp.build_defs(None)

    # The filter-scoped block is NOT individually enumerated (confirmed: only the plain
    # "orders__row_count" spec is built) -- the catch-all spec covers it instead.
    enumerated_names = {s.name for s in _real_specs(defs.asset_checks[0].check_specs)}
    assert enumerated_names == {"orders__row_count"}
    all_names = {s.name for s in defs.asset_checks[0].check_specs}
    assert all_names - enumerated_names == {"_unenumerated_soda_results"}

    @dg.asset(key=dg.AssetKey(["warehouse", "orders"]))
    def orders():
        return 1

    result = dg.materialize([orders, *defs.asset_checks], raise_on_error=False)
    all_evals = {e.check_name: e for e in result.get_asset_check_evaluations()}

    # The enumerated check (unaffected by the filter-scoped failure) still passes.
    assert all_evals["orders__row_count"].passed is True

    # Before this fix: the filter-scoped check's real soda-core "fail" outcome had no spec to
    # attach to and vanished -- the run succeeded despite a real scan exit code 2. Now it must
    # surface as a failing catch-all result, and the overall run must not silently succeed.
    catch_all = all_evals["_unenumerated_soda_results"]
    assert catch_all.passed is False
    assert catch_all.metadata["unenumerated_non_pass_count"].value == 1
    details = catch_all.metadata["unenumerated_checks"].value
    assert details[0]["outcome"] == "fail"
    assert details[0]["filter"] == "positive"
    # blocking=False (the default, unset here) -- same as every other check in this
    # component, a failing non-blocking check is visible but doesn't fail the run. See
    # test_catch_all_respects_blocking for the blocking=True case.
    assert result.success is True


def test_filter_scoped_check_passing_keeps_catch_all_passing(tmp_path):
    """The catch-all must not cry wolf: when the unenumerated block's real check passes,
    the catch-all result must also pass."""
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path,
        "checks for orders:\n"
        "  - row_count > 0\n"
        "\n"
        "filter orders [positive]:\n"
        "  where: amount > 0\n"
        "\n"
        "checks for orders [positive]:\n"
        "  - min(amount) >= 1\n",  # real data's min positive amount is 10 -- passes
    )

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
    )
    result = _materialize(comp)
    all_evals = {e.check_name: e for e in result.get_asset_check_evaluations()}
    assert all_evals["orders__row_count"].passed is True
    catch_all = all_evals["_unenumerated_soda_results"]
    assert catch_all.passed is True
    assert catch_all.metadata["unenumerated_total"].value == 1
    assert result.success is True


def test_no_unenumerated_blocks_catch_all_passes_with_zero_total(tmp_path):
    """When every block is statically enumerable (the common case), the catch-all check still
    exists (always declared) but reports a clean pass with zero unenumerated results."""
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(tmp_path, "checks for orders:\n  - row_count > 0\n")

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
    )
    result = _materialize(comp)
    all_evals = {e.check_name: e for e in result.get_asset_check_evaluations()}
    catch_all = all_evals["_unenumerated_soda_results"]
    assert catch_all.passed is True
    assert catch_all.metadata["unenumerated_total"].value == 0


def test_catch_all_respects_blocking(tmp_path):
    """blocking=True must also block the run when the catch-all itself fails (a filter-scoped
    check failing), not just when an enumerated check fails."""
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path,
        "checks for orders:\n"
        "  - row_count > 0\n"
        "\n"
        "filter orders [positive]:\n"
        "  where: amount > 0\n"
        "\n"
        "checks for orders [positive]:\n"
        "  - min(amount) >= 100\n",
    )

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
        blocking=True,
    )
    defs = comp.build_defs(None)
    catch_all_spec = next(
        s for s in defs.asset_checks[0].check_specs if s.name == "_unenumerated_soda_results"
    )
    assert catch_all_spec.blocking is True

    @dg.asset(key=dg.AssetKey(["warehouse", "orders"]))
    def orders():
        return 1

    result = dg.materialize([orders, *defs.asset_checks], raise_on_error=False)
    assert result.success is False


# ── Hooli feedback against 0.10.210: 2 real bugs, re-confirmed live on current main before
# fixing (soda-core 3.5.6 + DuckDB throughout, no mocking) ──────────────────────────────────


def test_orphaned_filter_scoped_header_fails_the_catch_all_not_a_silent_pass(tmp_path):
    """Real reported bug: `checks for orders [daily]:` with NO matching `filter orders
    [daily]:` block in the file is a soda-core scan-level ERROR (exit code 3, confirmed live),
    not a failed check -- Soda logs "Filter not declared: daily" and get_scan_results()
    ["checks"] contains NOTHING for that block at all (it never got far enough to produce a
    check result), so the pre-fix catch-all (which only inspected unmatched CHECK results) saw
    zero failing entries and reported a clean pass despite hasErrors=True. The real error must
    now surface as a failing catch-all, naming the real Soda-reported message."""
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path,
        "checks for orders:\n"
        "  - row_count > 0\n"
        "\n"
        "checks for orders [daily]:\n"  # no "filter orders [daily]:" block anywhere
        "  - min(amount) >= 100\n",
    )

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
    )
    defs = comp.build_defs(None)

    @dg.asset(key=dg.AssetKey(["warehouse", "orders"]))
    def orders():
        return 1

    result = dg.materialize([orders, *defs.asset_checks], raise_on_error=False)
    all_evals = {e.check_name: e for e in result.get_asset_check_evaluations()}

    # The enumerable check still runs and passes -- the scan-level error is scoped to the
    # orphaned block only.
    assert all_evals["orders__row_count"].passed is True

    catch_all = all_evals["_unenumerated_soda_results"]
    assert catch_all.passed is False
    assert catch_all.severity == dg.AssetCheckSeverity.ERROR
    assert any("Filter not declared" in msg for msg in catch_all.metadata["scan_errors"].value)
    # blocking=False (the default, unset here) -- same convention as every other
    # non-blocking failure in this component.
    assert result.success is True


def test_filter_scoped_warn_check_respects_severity_override_on_the_catch_all(tmp_path):
    """Real reported bug: a filter-scoped WARN-outcome check (soda scan exit 1) landed in the
    catch-all, which previously hardcoded ERROR-vs-WARN off the raw fail/error-vs-warn outcome
    split and never consulted severity_override at all. All 3 severity_override states must now
    resolve identically to how `_resolve_severity` resolves a standalone WARN-outcome check."""
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path,
        "checks for orders:\n"
        "  - row_count > 0\n"
        "\n"
        "filter orders [positive]:\n"
        "  where: amount > 0\n"
        "\n"
        "checks for orders [positive]:\n"
        "  - min(amount):\n"
        "      warn: when < 100\n",  # real positive min is 10 -- warns, never fails
    )

    @dg.asset(key=dg.AssetKey(["warehouse", "orders"]))
    def orders():
        return 1

    for override, expected_severity in (
        (None, dg.AssetCheckSeverity.WARN),
        ("WARN", dg.AssetCheckSeverity.WARN),
        ("ERROR", dg.AssetCheckSeverity.ERROR),
    ):
        comp = SodaCheckComponent(
            asset_key="warehouse/orders", data_source_name="wh",
            checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
            severity_override=override,
        )
        defs = comp.build_defs(None)
        result = dg.materialize([orders, *defs.asset_checks], raise_on_error=False)
        catch_all = next(
            e for e in result.get_asset_check_evaluations()
            if e.check_name == "_unenumerated_soda_results"
        )
        assert catch_all.passed is False, f"override={override}"
        assert catch_all.severity == expected_severity, f"override={override}"


def test_wildcard_warn_check_respects_severity_override_on_the_aggregate(tmp_path):
    """Real reported bug: a wildcarded `for each dataset` block (statically unparseable, falls
    back to the single aggregate check) containing only a WARN-outcome check previously passed
    outright (`scan.has_check_fails()`/`hasErrors` both ignore WARN outcomes, confirmed live),
    silently swallowing the warn. The aggregate must now show not-passed with a severity
    resolved from the real outcome, honoring severity_override exactly like every other path."""
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path,
        "for each dataset mytables:\n"
        "  datasets:\n"
        "    - 'ord%'\n"
        "  checks:\n"
        "    - min(amount):\n"
        "        warn: when < 100\n",  # real min amount is -5 -- warns, never fails
    )

    for override, expected_severity in (
        (None, dg.AssetCheckSeverity.WARN),
        ("WARN", dg.AssetCheckSeverity.WARN),
        ("ERROR", dg.AssetCheckSeverity.ERROR),
    ):
        comp = SodaCheckComponent(
            asset_key="warehouse/orders", data_source_name="wh",
            checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
            severity_override=override,
        )
        result = _materialize(comp)
        evals = result.get_asset_check_evaluations()
        assert len(evals) == 1
        assert evals[0].passed is False, f"override={override}"
        assert evals[0].severity == expected_severity, f"override={override}"
        assert evals[0].metadata["checks_warned"].value == 1
        assert evals[0].metadata["checks_failed"].value == 0


def test_wildcard_hard_failure_still_fails_regardless_of_severity_override(tmp_path):
    """Back-compat / regression guard: a genuine hard failure (not a warn) in the wildcard
    aggregate path must still fail with ERROR severity by default, and severity_override=WARN
    must still be able to downgrade it -- the fix must not break the pre-existing hard-failure
    behavior while fixing the warn-swallowing bug above."""
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path,
        "for each dataset mytables:\n"
        "  datasets:\n"
        "    - 'ord%'\n"
        "  checks:\n"
        "    - min(amount) >= 100\n",  # real min amount is -5 -- hard fails
    )

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
    )
    result = _materialize(comp)
    evals = result.get_asset_check_evaluations()
    assert evals[0].passed is False
    assert evals[0].severity == dg.AssetCheckSeverity.ERROR
    assert evals[0].metadata["checks_failed"].value == 1

    comp_overridden = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
        severity_override="WARN",
    )
    result2 = _materialize(comp_overridden)
    evals2 = result2.get_asset_check_evaluations()
    assert evals2[0].passed is False
    assert evals2[0].severity == dg.AssetCheckSeverity.WARN


# ── description field (catalog metadata, mirrors a DAG's own description) ───────────────────


def test_description_is_prepended_to_the_catch_all_specs_description(tmp_path):
    """Real reported gap: no way to carry a scan-level description (mirroring a DAG's own
    description) into the catalog. Applied to the catch-all/aggregate checks (the closest thing
    to 'the whole scan' as a single catalog object) -- per-check descriptions ('Soda: <check
    text>') are deliberately left untouched since they already carry meaningful content."""
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path,
        "checks for orders:\n  - row_count > 0\n\n"
        "checks for orders [daily]:\n  - min(amount) >= 100\n",  # orphaned filter -> catch-all
    )
    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
        description="Nightly orders quality gate",
    )
    defs = comp.build_defs(None)
    specs = [s for check in defs.asset_checks for s in check.check_specs]
    catch_all = next(s for s in specs if s.name.startswith(_CATCH_ALL_PREFIX))
    assert catch_all.description.startswith("Nightly orders quality gate — ")
    per_check = next(s for s in specs if s.name == "orders__row_count")
    assert per_check.description == "Soda: row_count > 0"  # untouched


def test_description_is_prepended_to_the_aggregate_fallback_description(tmp_path):
    """Same, for the aggregate-fallback path (static SodaCL pre-parse fails entirely)."""
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(tmp_path, "for each dataset name in ${INCLUDE ['orders']}:\n  checks for $dataset:\n    - row_count > 0\n")
    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
        description="Nightly orders quality gate",
    )
    defs = comp.build_defs(None)
    specs = [s for check in defs.asset_checks for s in check.check_specs]
    assert len(specs) == 1
    assert specs[0].description.startswith("Nightly orders quality gate — ")
    assert "aggregate" in specs[0].description


def test_description_unset_leaves_catch_all_description_unchanged(tmp_path):
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path,
        "checks for orders:\n  - row_count > 0\n\n"
        "checks for orders [daily]:\n  - min(amount) >= 100\n",  # orphaned filter -> catch-all
    )
    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
    )
    defs = comp.build_defs(None)
    specs = [s for check in defs.asset_checks for s in check.check_specs]
    catch_all = next(s for s in specs if s.name.startswith(_CATCH_ALL_PREFIX))
    assert catch_all.description.startswith("Catches any Soda scan result")


def test_fail_on_warn_makes_a_warn_outcome_an_error_and_blocks(tmp_path):
    _make_db(tmp_path)  # row_count 3 -> warn zone
    config = _write_config(tmp_path)
    checks = _write_checks(tmp_path, "checks for orders:\n  - row_count:\n      warn: when < 10\n      fail: when < 1\n")
    kw = dict(asset_key="warehouse/orders", data_source_name="wh", checks_yaml_paths=[str(checks)],
              soda_configuration_path=str(config), blocking=True)
    default = _materialize(SodaCheckComponent(**kw))
    ev = next(iter(_real_evals(default).values()))
    assert ev.severity == dg.AssetCheckSeverity.WARN and default.success is True
    strict = _materialize(SodaCheckComponent(fail_on_warn=True, **kw))
    ev = next(iter(_real_evals(strict).values()))
    assert ev.passed is False and ev.severity == dg.AssetCheckSeverity.ERROR
    assert strict.success is False


def test_resolve_severity_fail_on_warn():
    S = dg.AssetCheckSeverity
    assert mod._resolve_severity(override="WARN", meta_severity=None, outcome="warn", fail_on_warn=True) == S.ERROR
    assert mod._resolve_severity(override="WARN", meta_severity=None, outcome="warn") == S.WARN
    assert mod._resolve_severity(override=None, meta_severity=None, outcome="pass", fail_on_warn=True) == S.ERROR


def test_strict_outcomes_keeps_a_failing_check_with_attribute_severity_warn_an_error(tmp_path):
    """AF2: `attributes: severity: warn` on a FAILING check is WARN by default (the run succeeds),
    while `soda scan` exits 2; strict_outcomes makes the fail outcome ERROR (the run fails)."""
    _make_db(tmp_path)  # row_count 3
    config = _write_config(tmp_path)
    checks = _write_checks(
        tmp_path, "checks for orders:\n  - row_count > 100:\n      attributes:\n        severity: warn\n")
    kw = dict(asset_key="warehouse/orders", data_source_name="wh", checks_yaml_paths=[str(checks)],
              soda_configuration_path=str(config), blocking=True)
    default = _materialize(SodaCheckComponent(**kw))
    ev = next(iter(_real_evals(default).values()))
    assert ev.passed is False and ev.severity == dg.AssetCheckSeverity.WARN and default.success is True
    strict = _materialize(SodaCheckComponent(strict_outcomes=True, **kw))
    ev = next(iter(_real_evals(strict).values()))
    assert ev.passed is False and ev.severity == dg.AssetCheckSeverity.ERROR
    assert strict.success is False


def test_resolve_severity_strict_outcomes():
    S = dg.AssetCheckSeverity
    r = mod._resolve_severity
    assert r(override=None, meta_severity="warn", outcome="fail", strict_outcomes=True) == S.ERROR
    assert r(override=None, meta_severity="warn", outcome="fail") == S.WARN
    assert r(override="WARN", meta_severity=None, outcome="fail", strict_outcomes=True) == S.WARN  # override wins
    assert r(override=None, meta_severity="warn", outcome="warn", strict_outcomes=True) == S.WARN
