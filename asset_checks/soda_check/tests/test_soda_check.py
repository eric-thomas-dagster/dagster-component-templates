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
"""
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
    path.write_text(f"data_source wh:\n  type: duckdb\n  path: {db_ref}\n")
    return path


def _write_checks(tmp_path, content, filename="checks.yml"):
    path = tmp_path / filename
    path.write_text(content)
    return path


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
    evals = {e.check_name: e for e in result.get_asset_check_evaluations()}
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
    (checks_dir / "a.yml").write_text("checks for orders:\n  - row_count > 0\n")
    (checks_dir / "b.yaml").write_text("checks for orders:\n  - min(amount) >= 0\n")

    comp = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=str(checks_dir), soda_configuration_path=str(config),
    )
    result = _materialize(comp)
    evals = {e.check_name: e for e in result.get_asset_check_evaluations()}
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
    evals = {e.check_name: e for e in result.get_asset_check_evaluations()}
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
    evals = {e.check_name: e for e in result.get_asset_check_evaluations()}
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
    spec = next(iter(defs.asset_checks[0].check_specs))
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
    spec = next(iter(defs.asset_checks[0].check_specs))
    assert spec.blocking is True

    comp_unmatched = SodaCheckComponent(
        asset_key="warehouse/orders", data_source_name="wh",
        checks_yaml_paths=[str(checks)], soda_configuration_path=str(config),
        blocking=False, blocking_by_asset_key={"some/other_asset": True},
    )
    defs2 = comp_unmatched.build_defs(None)
    spec2 = next(iter(defs2.asset_checks[0].check_specs))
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
    evals = {e.check_name: e for e in result.get_asset_check_evaluations()}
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
    evals = {e.check_name: e for e in result.get_asset_check_evaluations()}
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
    specs = list(defs.asset_checks[0].check_specs)
    assert {s.name for s in specs} == {"orders__row_count", "orders__min_amount"}

    @dg.asset(key=dg.AssetKey(["warehouse", "orders"]))
    def orders():
        return 1

    result = dg.materialize([orders, *defs.asset_checks], raise_on_error=False)
    evals = {e.check_name: e for e in result.get_asset_check_evaluations()}
    assert evals["orders__row_count"].passed is True
    assert evals["orders__min_amount"].passed is False


def test_aggregate_fallback_reads_real_counts_and_error_flag(tmp_path):
    """SodaCL that doesn't match the 'checks for <dataset>:' header shape can't be
    pre-parsed -- falls back to one aggregate check, which must also read real
    get_scan_results() counts, not the nonexistent has_errors()/get_checks_pass()."""
    _make_db(tmp_path)
    config = _write_config(tmp_path)
    # Valid SodaCL (a real "for each dataset" block, confirmed against soda-core 3.5.6) but
    # not a "checks for X:" header -- _parse_sodacl_files's regex returns [] for this shape.
    checks = _write_checks(tmp_path, "for each dataset mytables:\n  datasets:\n    - orders\n  checks:\n    - row_count > 0\n")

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
