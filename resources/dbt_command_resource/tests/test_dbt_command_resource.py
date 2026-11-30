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
