"""`bucket_resource_key`: whatever keeps approvals in a bucket opens it with the project's connection. The block that does it is copied into
each component. The bucket here is a stand-in that refuses whoever doesn't bring the right key."""
import importlib.util
import json
import re
import sys
from pathlib import Path

import dagster as dg
import fsspec
import pytest
from fsspec.implementations.memory import MemoryFileSystem

ROOT = Path(__file__).parents[1]
BLOCK = re.compile(r"# BEGIN bucket login.*?# END bucket login", re.S)
DIR = "s3://calls/approvals"
# These read or write files, and are run for real in test_file_steps_bucket_connection.py.
FILE_STEPS = {"filesystem_monitor", "dataframe_from_csv", "file_ingestion", "file_lister", "dataframe_to_excel", "dataframe_to_csv", "data_enricher", "object_store_copy_asset"}
UP = {"upstream_asset_key": "draft"}
SLACK = {"slack_channel": "C1", "approver_allowlist": ["U1"]}
TEAMS = {"teams_team_id": "t", "teams_channel_id": "c", "approver_allowlist": ["U1"]}
EMAIL = {"smtp_server": "s", "imap_server": "i", "from_email": "a@x.test", "to_emails": ["b@x.test"], "approver_allowlist": ["b@x.test"],
         "smtp_username_env_var": "BUCKET_KEY", "imap_username_env_var": "BUCKET_KEY",
         "smtp_password_env_var": "BUCKET_KEY", "imap_password_env_var": "BUCKET_KEY"}
CASES = {
    "agent_review_queue": {"asset_name": "queue"},
    "human_approval_gate": {"asset_name": "a", **UP},
    "multi_approver_gate": {"asset_name": "a", **UP, "required_approvers": 1, "approver_allowlist": ["eric"]},
    "approval_audit_asset": {"asset_name": "a"},
    "rejection_feedback_loop": {"sensor_name": "a", "target_job_name": "j"},
    "slack_approval_gate": {"asset_name": "a", "correlation_mode": "sidecar_file", **UP, **SLACK},
    "slack_approval_gate:pipeline": {"asset_name": "a", "target": "agentic_pipeline", **SLACK},
    "teams_approval_gate": {"asset_name": "a", "correlation_mode": "sidecar_file", **UP, **TEAMS},
    "teams_approval_gate:pipeline": {"asset_name": "a", "target": "agentic_pipeline", **TEAMS},
    "email_approval_gate": {"asset_name": "a", **UP, **EMAIL},
    "hitl_site_gate": {"asset_name": "a", "target": "human_approval_gate", **UP},
}


def load(path):
    spec = importlib.util.spec_from_file_location("m_" + path.parent.name, path)
    m = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = m
    spec.loader.exec_module(m)
    return m


def users():
    return sorted(p for p in [*(ROOT / "assets").glob("*/*/component.py"), *(ROOT / "sensors").glob("*/component.py")] if "# BEGIN bucket login" in p.read_text(encoding="utf-8"))


def test_the_copies_are_the_same():
    found = users()
    assert {p.parent.name for p in found} == {c.split(":")[0] for c in CASES} | {"agentic_pipeline"} | FILE_STEPS
    assert len({BLOCK.search(p.read_text(encoding="utf-8")).group(0) for p in found}) == 1


@pytest.mark.parametrize("path", users(), ids=lambda p: p.parent.name)
def test_nothing_opens_a_bucket_without_it_and_the_form_offers_it(path):
    assert path.parent.name in FILE_STEPS or "url_to_fs" not in BLOCK.sub("", path.read_text(encoding="utf-8"))
    schema = json.loads((path.parent / "schema.json").read_text(encoding="utf-8"))
    field = schema["attributes"]["bucket_resource_key"]
    assert field["ui:widget"] == "resource-picker" and "S3Resource" in field["x-dagster-resource-type"]


class LockedBucket(MemoryFileSystem):
    protocol = "s3"
    store, pseudo_dirs = {}, [""]
    cachable = False
    opened = []

    def __init__(self, key=None, secret=None, **kw):
        if (key, secret) != ("the-key", "the-secret"):
            raise PermissionError("Access Denied")
        self.opened.append(1)
        super().__init__(**kw)

    @classmethod
    def _strip_protocol(cls, path):
        return super()._strip_protocol(path.removeprefix("s3://"))


@pytest.fixture
def bucket(monkeypatch):
    monkeypatch.setitem(sys.modules["fsspec.registry"]._registry, "s3", LockedBucket)
    LockedBucket.store.clear()
    for k, v in {"BUCKET_KEY": "the-key", "BUCKET_SECRET": "the-secret", "HITL_DATABASE_URL": "sqlite://"}.items():
        monkeypatch.setenv(k, v)

    def put(name, what):
        with fsspec.open(f"{DIR}/{name}", "w", encoding="utf-8", key="the-key", secret="the-secret") as f:
            json.dump(what, f)

    LockedBucket.put = staticmethod(put)
    LockedBucket.opened.clear()
    return LockedBucket


def build(case, **more):
    name = case.split(":")[0]
    m = load(ROOT / "assets" / "ai" / name / "component.py")
    cls = next(c for n, c in vars(m).items() if n.endswith("Component") and isinstance(c, type) and c.__module__ == m.__name__)
    where = {"approval_dirs": [DIR]} if name == "agent_review_queue" else {"approval_dir": DIR}
    return m, cls(**CASES[case], **where, **more).build_defs(None)


def connection():
    m = load(ROOT / "resources" / "s3_bucket_resource" / "component.py")
    return m.S3BucketResourceComponent(resource_key="store", aws_access_key_id_env_var="BUCKET_KEY",
                                       aws_secret_access_key_env_var="BUCKET_SECRET").build_defs(None)


@pytest.mark.parametrize("case", CASES)
def test_everything_it_defines_asks_for_the_connection(case, bucket):
    _, defs = build(case, bucket_resource_key="store")
    assert (defs.assets or defs.sensors)
    assert all("store" in a.required_resource_keys for a in defs.assets or [])
    assert all("store" in s.required_resource_keys for s in defs.sensors or [])
    _, defs = build(case)
    assert not any("store" in x.required_resource_keys for x in [*(defs.assets or []), *(defs.sensors or [])])


def _runs(case, bucket, **more):
    """Every asset and sensor of the component, run as Dagster runs them."""
    m, defs = build(case, **more)

    def offline(*a, **k):
        raise ConnectionError("no messages are sent in this test")

    for name in ("_slack", "_get_slack_client", "_teams", "_get_teams_bearer", "_send_email", "_connect_imap"):
        if hasattr(m, name):
            setattr(m, name, offline)

    @dg.asset(name="draft")
    def draft():
        return "a draft"

    @dg.job(name="j")
    def j():
        pass

    all_defs = dg.Definitions.merge(defs, connection(), dg.Definitions(assets=[draft], jobs=[j]))
    inst, out = dg.DagsterInstance.ephemeral(), {}
    for a in defs.assets or []:
        name = a.key.to_user_string()
        try:
            out[name] = dg.materialize([draft, a], instance=inst, resources=all_defs.resources)
        except Exception as e:
            out[name] = e
    for s in defs.sensors or []:
        m._BUCKET_LOGIN.set(None)
        with dg.build_sensor_context(instance=inst, definitions=all_defs, sensor_name=s.name, resources=all_defs.resources) as ctx:
            try:
                out[s.name] = all_defs.get_sensor_def(s.name).evaluate_tick(ctx)
            except Exception as e:
                out[s.name] = e
    return out


def _refused(e):
    seen = []
    while isinstance(e, BaseException) and e not in seen:
        seen.append(e)
        e = e.__cause__ or e.__context__
    return any(isinstance(x, PermissionError) for x in seen)


@pytest.mark.parametrize("case", CASES)
def test_the_bucket_opens_with_it_and_not_without(case, bucket):
    bucket.put("default.json", {"approved": True, "approver": "eric", "approvals": [{"approver": "eric", "approved": True}]})
    bucket.opened.clear()
    without = _runs(case, bucket)
    assert not bucket.opened and any(_refused(e) for e in without.values()), without
    found = _runs(case, bucket, bucket_resource_key="store")
    assert bucket.opened and not {k: repr(e) for k, e in found.items() if _refused(e) or isinstance(e, Exception) and "no messages" not in repr(e)}


def test_a_gate_reads_the_answer_and_the_list_shows_what_waits(bucket):
    bucket.put("default.json", {"approved": True, "approver": "eric"})
    r = _runs("human_approval_gate", bucket, bucket_resource_key="store")["a"]
    assert r.success and r.asset_value("a") == "a draft"
    bucket.put("pending/k1.json", {"key": "k1", "step": "gate", "requested_at": "2026-01-01T00:00:00+00:00"})
    rows = _runs("agent_review_queue", bucket, bucket_resource_key="store")["queue"].asset_value("queue")
    assert list(rows["key"]) == ["k1"]


@pytest.mark.parametrize("case", ["human_approval_gate", "rejection_feedback_loop"])
def test_a_connection_that_dagster_swaps_for_its_client(case, bucket, monkeypatch):
    """What S3Resource of dagster-aws and GCSResource of dagster-gcp do: a step gets the client, not the connection."""
    class Swapped(dg.ConfigurableResource, dg.IAttachDifferentObjectToOpContext):
        aws_access_key_id: str
        aws_secret_access_key: str

        def get_object_to_set_on_execution_context(self):
            return object()

    monkeypatch.setattr(sys.modules[__name__], "connection", lambda: dg.Definitions(resources={"store": Swapped(
        aws_access_key_id=dg.EnvVar("BUCKET_KEY"), aws_secret_access_key=dg.EnvVar("BUCKET_SECRET"))}))
    bucket.put("default.json", {"approved": True, "approver": "eric"})
    bucket.opened.clear()
    found = _runs(case, bucket, bucket_resource_key="store")
    assert bucket.opened and not {k: repr(e) for k, e in found.items() if isinstance(e, Exception)}
