"""spark-submit is faked: subprocess.Popen is replaced by a fake process that records the command."""
import dagster as dg
import pytest

from .conftest import materialize, metadata_of


class FakePopen:
    calls = []
    exit_code = 0

    def __init__(self, cmd, cwd=None, env=None, **kwargs):
        FakePopen.calls.append({"cmd": cmd, "cwd": cwd, "env": env})
        self.stdout = iter(["24/12/12 INFO SparkContext: Running Spark version 3.5.1\n", "done\n"])
        self.returncode = None

    def wait(self):
        self.returncode = FakePopen.exit_code
        return self.returncode

    def kill(self):
        pass


@pytest.fixture(autouse=True)
def fake_spark(monkeypatch):
    import subprocess

    FakePopen.calls = []
    FakePopen.exit_code = 0
    monkeypatch.setattr(subprocess, "Popen", FakePopen)


def test_full_command_line(mod):
    comp = mod.SparkSubmitAssetComponent(
        asset_name="s", application="/opt/jobs/app.jar", class_name="com.acme.Main", master="yarn", deploy_mode="cluster",
        name="nightly", conf={"spark.executor.memory": "4g", "spark.sql.shuffle.partitions": 200},
        packages="org.a:b:1.0, org.c:d:2.0", jars=["/j/x.jar"], py_files=["/p/lib.zip"], files=["/f/app.conf"],
        driver_memory="2g", executor_cores=2, num_executors=5, queue="etl",
        application_args=["--date", "2026-12-12", "--days", 7], extra_args=["--supervise"], env={"HADOOP_CONF_DIR": "/etc/hadoop"},
    )
    md = metadata_of(materialize(comp))
    cmd = FakePopen.calls[0]["cmd"]
    assert cmd[0] == "spark-submit"
    assert cmd[cmd.index("--master") + 1] == "yarn" and cmd[cmd.index("--deploy-mode") + 1] == "cluster"
    assert cmd[cmd.index("--class") + 1] == "com.acme.Main" and cmd[cmd.index("--name") + 1] == "nightly"
    assert cmd[cmd.index("--packages") + 1] == "org.a:b:1.0,org.c:d:2.0"
    assert "spark.executor.memory=4g" in cmd and "spark.sql.shuffle.partitions=200" in cmd
    assert cmd[cmd.index("--num-executors") + 1] == "5" and cmd[cmd.index("--queue") + 1] == "etl"
    app = cmd.index("/opt/jobs/app.jar")
    assert cmd[app - 1] == "--supervise"
    assert cmd[app + 1:] == ["--date", "2026-12-12", "--days", "7"]
    assert FakePopen.calls[0]["env"]["HADOOP_CONF_DIR"] == "/etc/hadoop"
    assert md["exit_code"].value == 0 and "done" in md["spark_log_tail"].value


def test_nonzero_exit_fails(mod):
    FakePopen.exit_code = 1
    result = materialize(mod.SparkSubmitAssetComponent(asset_name="s", application="app.py"), raise_on_error=False)
    assert not result.success


def test_success_exit_codes(mod):
    FakePopen.exit_code = 3
    assert materialize(mod.SparkSubmitAssetComponent(asset_name="s", application="app.py", success_exit_codes=[3])).success


def test_master_env_var_and_spark_home(mod, monkeypatch):
    monkeypatch.setenv("SPARK_MASTER_URL", "spark://m:7077")
    materialize(mod.SparkSubmitAssetComponent(asset_name="s", application="app.py", master_env_var="SPARK_MASTER_URL", spark_home="/opt/spark"))
    call = FakePopen.calls[0]
    assert call["cmd"][0].replace("\\", "/") == "/opt/spark/bin/spark-submit"
    assert call["cmd"][call["cmd"].index("--master") + 1] == "spark://m:7077"
    assert call["env"]["SPARK_HOME"]


def test_secret_conf_is_redacted_in_metadata(mod):
    md = metadata_of(materialize(mod.SparkSubmitAssetComponent(asset_name="s", application="app.py", conf={"spark.hadoop.fs.s3a.secret.key": "abc"}, dry_run=True)))
    assert FakePopen.calls == []
    assert "abc" not in md["spark_submit_command"].value and "secret.key=***" in md["spark_submit_command"].value


def test_validation(mod):
    with pytest.raises(Exception, match="deploy_mode"):
        mod.SparkSubmitAssetComponent(asset_name="s", application="a.py", deploy_mode="remote")
    with pytest.raises(Exception, match="proxy_user"):
        mod.SparkSubmitAssetComponent(asset_name="s", application="a.py", proxy_user="u", principal="p", keytab="k")


def test_catalog_fields(mod):
    a = mod.SparkSubmitAssetComponent(asset_name="s", application="a.py", deps=["up"], kinds=["spark", "yarn"], retry_policy_max_retries=1).build_defs(None).assets[0]
    spec = next(iter(a.specs))
    assert {d.asset_key for d in spec.deps} == {dg.AssetKey("up")} and set(spec.kinds) == {"spark", "yarn"}
