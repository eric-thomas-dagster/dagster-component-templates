"""Real, committed tests for DbtCommandResource -- real `dbt` CLI invocations against a tiny
fixture project (dbt-core + dbt-duckdb, both free/local, matching this repo's "mock only the
paid/external call" rule). No mocking of dbt or subprocess.
"""
import dagster as dg
import pytest


def test_dbt_run_succeeds_and_parses_run_results(mod, dbt_project):
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    result = resource.run(command="run", select="good_model")
    assert result["exit_code"] == 0
    assert result["dry_run"] is False
    assert result["dbt_node_count"] == 1
    assert result["dbt_status_counts"] == {"success": 1}
    assert result["dbt_elapsed_seconds"] > 0
    assert "good_model" in result["command"]


def test_dbt_build_runs_model_and_schema_tests(mod, dbt_project):
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    result = resource.run(command="build", select="good_model")
    assert result["dbt_status_counts"] == {"success": 1, "pass": 2}
    assert result["dbt_node_count"] == 3


def test_failing_model_raises_dagster_failure(mod, dbt_project):
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    with pytest.raises(dg.Failure):
        resource.run(command="run", select="failing_model")


def test_full_refresh_flag_is_passed(mod, dbt_project):
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    result = resource.run(command="run", select="good_model", full_refresh=True)
    assert "--full-refresh" in result["command"]


def test_dry_run_does_not_invoke_dbt(mod, dbt_project):
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    result = resource.run(command="run", select="good_model", dry_run=True)
    assert result["dry_run"] is True
    assert result["exit_code"] is None
    assert "good_model" in result["command"]


def test_parse_run_results_can_be_disabled(mod, dbt_project):
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    result = resource.run(command="run", select="good_model", parse_run_results=False)
    assert "dbt_node_count" not in result
    assert "dbt_status_counts" not in result


def test_extra_args_appended(mod, dbt_project):
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    result = resource.run(command="run", select="good_model", extra_args=["--quiet"])
    assert result["command"].strip().endswith("--quiet")


def test_vars_passed_as_json(mod, dbt_project):
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    result = resource.run(command="run", select="good_model", vars={"foo": "bar"})
    assert '{"foo": "bar"}' in result["command"]


def test_missing_run_results_is_handled_gracefully(mod, tmp_path):
    """project_dir with no target/run_results.json at all (e.g. a dry_run-only project, or one
    that was never actually run) -- parse_run_results must not raise."""
    empty_project = tmp_path / "empty"
    empty_project.mkdir()
    summary = mod._parse_run_results(str(empty_project), None)
    assert summary is None


def test_log_receives_streamed_output_lines(mod, dbt_project):
    """log=<logger> routes each line of dbt's own output through it live, as the command runs
    -- not just a final dump of the captured text after the subprocess exits."""
    class FakeLog:
        def __init__(self):
            self.lines = []
        def info(self, line):
            self.lines.append(line)

    fake_log = FakeLog()
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    result = resource.run(command="run", select="good_model", log=fake_log)
    assert result["exit_code"] == 0
    assert len(fake_log.lines) > 0
    # The full captured stdout is still returned, unchanged, as a single string -- one
    # streamed line per newline-terminated chunk of it.
    assert result["stdout"].count("\n") == len(fake_log.lines)


def test_streaming_without_log_still_captures_full_stdout(mod, dbt_project):
    """log omitted (None): lines go to sys.stdout directly, but the full text is still captured
    and returned in result['stdout'] exactly as before -- streaming is additive."""
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    result = resource.run(command="run", select="good_model")
    assert result["exit_code"] == 0
    assert "good_model" in result["stdout"] or result["stdout"] != ""


def test_timeout_seconds_kills_the_process_and_raises_failure(mod, dbt_project):
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    with pytest.raises(dg.Failure, match="timed out"):
        resource.run(command="run", select="good_model", timeout_seconds=0.001)


def test_profile_mapping_snowflake(mod, monkeypatch):
    monkeypatch.setenv("SF_ACCOUNT", "myaccount")
    monkeypatch.setenv("SF_USER", "myuser")
    monkeypatch.setenv("SF_DATABASE", "mydb")
    monkeypatch.setenv("SF_WAREHOUSE", "mywh")
    monkeypatch.setenv("SF_SCHEMA", "myschema")
    monkeypatch.setenv("SF_PASSWORD", "mypassword")
    monkeypatch.setenv("SF_ROLE", "myrole")
    target = mod.profile_mapping_for_connection("snowflake", "SF")
    assert target == {
        "type": "snowflake", "account": "myaccount", "user": "myuser",
        "database": "mydb", "warehouse": "mywh", "schema": "myschema",
        "password": "mypassword", "role": "myrole",
    }


def test_profile_mapping_snowflake_optional_fields_omitted_when_unset(mod, monkeypatch):
    monkeypatch.setenv("SF_ACCOUNT", "myaccount")
    monkeypatch.setenv("SF_USER", "myuser")
    monkeypatch.setenv("SF_DATABASE", "mydb")
    monkeypatch.setenv("SF_WAREHOUSE", "mywh")
    monkeypatch.setenv("SF_SCHEMA", "myschema")
    monkeypatch.delenv("SF_PASSWORD", raising=False)
    monkeypatch.delenv("SF_ROLE", raising=False)
    target = mod.profile_mapping_for_connection("snowflake", "SF")
    assert "password" not in target
    assert "role" not in target


def test_profile_mapping_snowflake_missing_required_var_raises(mod, monkeypatch):
    monkeypatch.delenv("SF_ACCOUNT", raising=False)
    with pytest.raises(ValueError, match="SF_ACCOUNT"):
        mod.profile_mapping_for_connection("snowflake", "SF")


def test_profile_mapping_bigquery_maps_project_dataset_onto_database_schema(mod, monkeypatch):
    # dbt's own profile fields for "GCP project"/"dataset" are literally database/schema.
    monkeypatch.setenv("BQ_PROJECT", "my-gcp-project")
    monkeypatch.setenv("BQ_DATASET", "my_dataset")
    monkeypatch.setenv("BQ_KEYFILE", "/path/to/key.json")
    target = mod.profile_mapping_for_connection("bigquery", "BQ")
    assert target["type"] == "bigquery"
    assert target["database"] == "my-gcp-project"
    assert target["schema"] == "my_dataset"
    assert target["keyfile"] == "/path/to/key.json"
    assert target["method"] == "service-account"


def test_profile_mapping_bigquery_defaults_to_oauth_without_keyfile(mod, monkeypatch):
    monkeypatch.setenv("BQ_PROJECT", "my-gcp-project")
    monkeypatch.setenv("BQ_DATASET", "my_dataset")
    monkeypatch.delenv("BQ_KEYFILE", raising=False)
    target = mod.profile_mapping_for_connection("bigquery", "BQ")
    assert target["method"] == "oauth"
    assert "keyfile" not in target


def test_profile_mapping_postgres(mod, monkeypatch):
    monkeypatch.setenv("PG_HOST", "db.example.com")
    monkeypatch.setenv("PG_USER", "analytics")
    monkeypatch.setenv("PG_DBNAME", "warehouse")
    monkeypatch.setenv("PG_SCHEMA", "public")
    monkeypatch.setenv("PG_PASSWORD", "secret")
    monkeypatch.setenv("PG_PORT", "5433")
    target = mod.profile_mapping_for_connection("postgres", "PG")
    assert target == {
        "type": "postgres", "host": "db.example.com", "user": "analytics",
        "dbname": "warehouse", "schema": "public", "password": "secret", "port": 5433,
    }


def test_profile_mapping_databricks_maps_catalog_onto_database(mod, monkeypatch):
    monkeypatch.setenv("DBX_HOST", "my-workspace.cloud.databricks.com")
    monkeypatch.setenv("DBX_HTTP_PATH", "/sql/1.0/warehouses/abc123")
    monkeypatch.setenv("DBX_SCHEMA", "default")
    monkeypatch.setenv("DBX_TOKEN", "dapi-token")
    monkeypatch.setenv("DBX_CATALOG", "main")
    target = mod.profile_mapping_for_connection("databricks", "DBX")
    assert target["type"] == "databricks"
    assert target["host"] == "my-workspace.cloud.databricks.com"
    assert target["http_path"] == "/sql/1.0/warehouses/abc123"
    assert target["token"] == "dapi-token"
    assert target["database"] == "main"  # mapped from CATALOG, not a literal 'catalog' key
    assert "catalog" not in target


def test_profile_mapping_unsupported_conn_type_raises(mod):
    with pytest.raises(ValueError, match="redshift"):
        mod.profile_mapping_for_connection("redshift", "RS")


def test_component_registers_resource_under_key(mod, dbt_project):
    comp = mod.DbtCommandResourceComponent(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    defs = comp.build_defs(None)
    assert "dbt_command_resource" in defs.resources
    assert isinstance(defs.resources["dbt_command_resource"], mod.DbtCommandResource)


# --- wishlist fixes: relative project_dir, docs generate, run_results location, overrides ----

def test_relative_project_dir_is_resolved_to_absolute(mod, dbt_project, monkeypatch):
    """A bare relative project_dir used to fail: cwd defaulted to project_dir itself, so dbt
    looked for the relative path INSIDE itself (confirmed live before this fix: 'Path
    "dbt_shell_proj" does not exist')."""
    import os
    project_path = dbt_project["project_dir"]
    parent = os.path.dirname(project_path)
    rel_name = os.path.basename(project_path)
    monkeypatch.chdir(parent)
    resource = mod.DbtCommandResource(project_dir=rel_name, profiles_dir=dbt_project["profiles_dir"])
    result = resource.run(command="run", select="good_model")
    assert result["exit_code"] == 0
    assert os.path.isabs(result["command"].split("--project-dir")[1].strip().split()[0])


def test_docs_generate_is_a_two_word_subcommand_that_actually_works(mod, dbt_project):
    """Confirmed live before this fix: `dbt docs --project-dir P generate` (flags between the
    'docs' GROUP and its 'generate' leaf) fails with "No such option '--project-dir'" --
    click resolves it against the group, which has no such option. `command.split()` now
    places every flag after the full subcommand path."""
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    resource.run(command="run", select="good_model")  # docs generate needs at least one model built
    result = resource.run(command="docs generate", parse_run_results=False)
    assert result["exit_code"] == 0
    assert "docs generate --project-dir" in result["command"]
    import os
    assert os.path.isfile(os.path.join(dbt_project["project_dir"], "target", "catalog.json"))


def test_run_operation_with_macro_and_args_in_extra_args(mod, dbt_project):
    """run-operation already worked before this fix (single-word subcommand); this just
    confirms it's still real, with the macro name + --args in extra_args."""
    import json as _json
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    result = resource.run(
        command="run-operation",
        extra_args=["generate_schema_name", "--args", _json.dumps({"custom_schema_name": "x", "node": None})],
        parse_run_results=False,
    )
    assert result["exit_code"] == 0


def test_source_shorthand_expands_to_source_freshness(mod, dbt_project):
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    result = resource.run(command="source", parse_run_results=False)
    assert "source freshness --project-dir" in result["command"]


def test_run_results_read_from_project_dir_not_an_unrelated_cwd(mod, dbt_project, tmp_path):
    """Confirmed live before this fix: with cwd set to a directory that ISN'T the project dir,
    run_results.json is still written under <project_dir>/target/, never under cwd -- reading
    from resolved_cwd silently returned no counts."""
    other_cwd = tmp_path / "unrelated_cwd"
    other_cwd.mkdir()
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    result = resource.run(command="run", select="good_model", cwd=str(other_cwd))
    assert result["exit_code"] == 0
    assert result["dbt_node_count"] == 1
    assert result["dbt_status_counts"] == {"success": 1}


# --- stale run_results.json fix: deps/ls/parse/source never produce one; compile/docs
# generate/run-operation DO write one but with misleading non-execution semantics -------------

def test_deps_never_reports_run_results_metadata(mod, dbt_project):
    """Confirmed live against real dbt-core 1.12.5: `dbt deps` never touches
    target/run_results.json, even after a prior `dbt run` left a real one sitting there."""
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    first = resource.run(command="run", select="good_model")
    assert first["dbt_node_count"] == 1  # a real run_results.json now exists in target/

    result = resource.run(command="deps")
    assert result["exit_code"] == 0
    assert "dbt_node_count" not in result
    assert "dbt_status_counts" not in result
    assert "dbt_elapsed_seconds" not in result


def test_ls_never_reports_run_results_metadata(mod, dbt_project):
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    resource.run(command="run", select="good_model")
    result = resource.run(command="ls")
    assert result["exit_code"] == 0
    assert "dbt_node_count" not in result


def test_parse_command_never_reports_run_results_metadata(mod, dbt_project):
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    resource.run(command="run", select="good_model")
    result = resource.run(command="parse")
    assert result["exit_code"] == 0
    assert "dbt_node_count" not in result


def test_source_freshness_never_reports_run_results_metadata(mod, dbt_project):
    """Confirmed live: `dbt source freshness` writes a SEPARATE artifact (sources.json), never
    run_results.json -- this used to silently report the stale run_results.json from an
    earlier `dbt run` as if it described the freshness check."""
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    stale = resource.run(command="run", select="good_model")
    assert stale["dbt_status_counts"] == {"success": 1}

    result = resource.run(command="source")
    assert "dbt_node_count" not in result
    assert "dbt_status_counts" not in result


def test_compile_does_not_report_stale_or_misleading_run_results(mod, dbt_project):
    """Confirmed live: `dbt compile` DOES write/overwrite run_results.json (so an mtime-only
    staleness check would wrongly call it fresh), but every node's status there is "success"
    merely because it parsed/compiled -- including a model that fails at actual execution
    time. Must not be reported as dbt_status_counts."""
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    resource.run(command="run", select="good_model")

    result = resource.run(command="compile")
    assert result["exit_code"] == 0
    assert "dbt_node_count" not in result
    assert "dbt_status_counts" not in result


def test_docs_generate_does_not_report_stale_or_misleading_run_results(mod, dbt_project):
    """Same misleading-freshness case as compile: docs generate's run_results.json reports
    "success" for the fixture's own failing_model too, since it only compiled it."""
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    resource.run(command="run", select="good_model")

    result = resource.run(command="docs generate")
    assert result["exit_code"] == 0
    assert "dbt_node_count" not in result
    assert "dbt_status_counts" not in result


def test_run_operation_does_not_report_run_results(mod, dbt_project):
    """Confirmed live: run-operation overwrites run_results.json too, but its "node" is the
    macro itself, not a dbt model/test -- never worth reporting as dbt_status_counts."""
    import json as _json
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    resource.run(command="run", select="good_model")

    result = resource.run(
        command="run-operation",
        extra_args=["generate_schema_name", "--args", _json.dumps({"custom_schema_name": "x", "node": None})],
    )
    assert result["exit_code"] == 0
    assert "dbt_node_count" not in result


def test_run_after_compile_still_reports_fresh_real_run_results(mod, dbt_project):
    """The fix must not regress the still-working case: a genuinely fresh run_results.json from
    a real `run`/`build`/`test`/`snapshot`/`seed` invocation -- even one that happens to follow
    a `compile` call that left its own (excluded) run_results.json behind -- is still parsed
    and reported correctly."""
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    resource.run(command="compile")  # leaves a compile-flavored run_results.json behind
    result = resource.run(command="run", select="good_model")
    assert result["dbt_node_count"] == 1
    assert result["dbt_status_counts"] == {"success": 1}


def test_parse_run_results_treats_stale_file_older_than_min_mtime_as_none(mod, dbt_project):
    """Unit-level check of the min_mtime staleness guard itself: a run_results.json that exists
    but predates min_mtime (e.g. the command crashed before writing a fresh one) is treated as
    stale, same as if the file didn't exist."""
    import os
    import time as _time

    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=dbt_project["profiles_dir"])
    resource.run(command="run", select="good_model")

    future = _time.time() + 3600
    summary = mod._parse_run_results(dbt_project["project_dir"], None, min_mtime=future)
    assert summary is None

    # sanity: without min_mtime (or with one in the past), the same real file still parses.
    summary_ok = mod._parse_run_results(dbt_project["project_dir"], None, min_mtime=_time.time() - 3600)
    assert summary_ok is not None
    assert summary_ok["node_count"] == 1


def test_relative_profiles_dir_resource_field_is_resolved_to_absolute(mod, dbt_project, monkeypatch):
    """A bare relative profiles_dir (set as the resource's own config field) used to fail: dbt's
    own `--profiles-dir` is a plain click Path option with no special case for "relative to
    --project-dir" -- it resolves a relative value against whatever OS cwd the dbt subprocess
    actually has, which defaults to effective_project_dir, not this component's caller's cwd.
    Confirmed live before this fix: cwd=<some other dir> + profiles_dir="./profiles" (intended
    relative to the caller's own cwd) -> "Path './profiles' does not exist" because the
    subprocess cwd was the (absolute) project dir, not the caller's cwd."""
    import os
    profiles_path = dbt_project["profiles_dir"]
    parent = os.path.dirname(profiles_path)
    rel_name = os.path.basename(profiles_path)
    monkeypatch.chdir(parent)
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir=rel_name)
    result = resource.run(command="run", select="good_model")
    assert result["exit_code"] == 0
    assert "--profiles-dir" in result["command"]
    profiles_dir_arg = result["command"].split("--profiles-dir")[1].strip().split()[0]
    assert os.path.isabs(profiles_dir_arg)


def test_relative_profiles_dir_per_call_override_is_resolved_to_absolute(mod, dbt_project, monkeypatch):
    """Same fix, exercised via the per-call `profiles_dir=` override on `.run(...)` instead of
    the resource's own config field."""
    import os
    profiles_path = dbt_project["profiles_dir"]
    parent = os.path.dirname(profiles_path)
    rel_name = os.path.basename(profiles_path)
    monkeypatch.chdir(parent)
    # The resource's OWN profiles_dir config points somewhere nonexistent -- proves the
    # per-call override, not the resource's own config, is what actually resolved and ran.
    resource = mod.DbtCommandResource(project_dir=dbt_project["project_dir"], profiles_dir="/nonexistent/profiles")
    result = resource.run(command="run", select="good_model", profiles_dir=rel_name)
    assert result["exit_code"] == 0
    profiles_dir_arg = result["command"].split("--profiles-dir")[1].strip().split()[0]
    assert os.path.isabs(profiles_dir_arg)


def test_run_accepts_project_dir_and_profiles_dir_overrides(mod, dbt_project, tmp_path, monkeypatch):
    """One resource instance can now serve a DIFFERENT project/profile pair per call, instead
    of needing one resource key per (project_dir, profiles_dir) combination."""
    import shutil
    other_project = tmp_path / "other_project"
    shutil.copytree(dbt_project["project_dir"], other_project)

    # The resource's OWN config points somewhere that doesn't exist -- proves the override,
    # not the resource's own config, is what actually ran.
    resource = mod.DbtCommandResource(project_dir="/nonexistent/project", profiles_dir=dbt_project["profiles_dir"])
    result = resource.run(
        command="run", select="good_model",
        project_dir=str(other_project), profiles_dir=dbt_project["profiles_dir"],
    )
    assert result["exit_code"] == 0
    assert str(other_project) in result["command"]


def test_run_results_producing_commands_set_matches_live_dbt_behavior(mod):
    """Pins the exact set confirmed live against real dbt-core 1.12.5 + dbt-duckdb 1.11.0:
    run/build/test/snapshot/seed write a run_results.json with real per-node execution status;
    everything else either never touches the file (deps/ls/parse/source) or writes one with
    misleading compile-only semantics (compile/docs generate/run-operation)."""
    assert mod._RUN_RESULTS_PRODUCING_COMMANDS == {"run", "build", "test", "snapshot", "seed"}
    for excluded in ("deps", "ls", "parse", "source", "compile", "docs generate", "run-operation"):
        assert excluded not in mod._RUN_RESULTS_PRODUCING_COMMANDS


def test_supported_commands_literal_includes_the_new_values(mod):
    import typing
    hints = typing.get_type_hints(mod.DbtCommandResource.run)
    literal_args = hints["command"].__args__
    for expected in ("deps", "compile", "ls", "parse", "run-operation", "docs generate"):
        assert expected in literal_args
