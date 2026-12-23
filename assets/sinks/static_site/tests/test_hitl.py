"""site_type hitl: a review queue over the store hitl_site_gate files requests into.

The build writes the page plus api/hitl.js, api/_hitl.js and api/_who.js. The functions run under node with `pg`
faked by a small in-memory store: list -> vote (signed-in only, reviewer lists, one vote each, choices / answers /
edits checked) -> the decision once enough votes are in, with every vote kept as an event."""
import datetime as dt
import json
import shutil
import subprocess

import pytest

NOW = dt.datetime(2026, 12, 14, 9, 0)
node = shutil.which("node")
needs_node = pytest.mark.skipif(not node, reason="node not installed")


def _write(mod, tmp_path, **hitl):
    c = mod.StaticSiteComponent(asset_name="site", output_dir=str(tmp_path / "site"), site_type="hitl", site_title="Reviews",
                                **({"hitl": hitl} if hitl else {}))
    return c.write(now=NOW), tmp_path / "site"


def test_hitl_site_files_and_page(mod, tmp_path):
    out, site = _write(mod, tmp_path, reviewers=["@Example.com"], sources=["report_review"])
    assert {"index.html", "api/hitl.js", "api/_hitl.js", "api/_who.js", "package.json", "vercel.json"} <= set(out["files"])
    assert "data.json" not in out["files"]
    assert json.loads((site / "package.json").read_text(encoding="utf-8"))["dependencies"] == {"pg": "^8.13.0"}
    html = (site / "index.html").read_text(encoding="utf-8")
    assert 'id="hitllist"' in html and 'id="tab-pending"' in html and '"api/hitl"' in html
    assert "HITL_DATABASE_URL" not in html and "hitl_requests" not in html      # store details stay in the functions
    cfg = (site / "api/_hitl.js").read_text(encoding="utf-8")
    assert '"@example.com"' in cfg and '"report_review"' in cfg and '"HITL_DATABASE_URL"' in cfg


def test_hitl_defaults_and_validation(mod, tmp_path):
    out, _ = _write(mod, tmp_path)                                   # no hitl block: defaults
    assert "api/hitl.js" in out["files"]
    with pytest.raises(ValueError, match="NAME"):
        _write(mod, tmp_path, db_url_env_var="postgres://u:p@h/db")
    with pytest.raises(ValueError, match="table"):
        _write(mod, tmp_path, requests_table="x;y")


@needs_node
def test_hitl_functions_parse(mod, tmp_path):
    _, site = _write(mod, tmp_path)
    for f in ("api/hitl.js", "api/_hitl.js", "api/_who.js"):
        r = subprocess.run([node, "--check", str(site / f)], capture_output=True, text=True, encoding="utf-8", errors="replace")
        assert r.returncode == 0, r.stderr


HARNESS = r"""
const Module = require("module"), crypto = require("crypto"), path = require("path");
const site = process.argv[1];
const S = { req: {}, ev: [] };
function q(sql, p) {
  sql = sql.replace(/\s+/g, " ").trim();
  if (/^(CREATE|BEGIN|COMMIT|ROLLBACK)/.test(sql)) return { rows: [] };
  if (/^SELECT \* FROM "hitl_requests" WHERE id = \$1 FOR UPDATE/.test(sql)) return { rows: S.req[p[0]] ? [{ ...S.req[p[0]] }] : [] };
  if (/^SELECT \* FROM "hitl_requests" WHERE/.test(sql)) return { rows: Object.values(S.req).filter((r) => r.status === "pending" || r.updated_at >= p[0]) };
  if (/^SELECT request_id/.test(sql)) return { rows: S.ev.filter((e) => p[0].includes(e.request_id)) };
  if (/^SELECT actor, action/.test(sql)) return { rows: S.ev.filter((e) => e.request_id === p[0] && ["approve", "reject"].includes(e.action)) };
  if (/^INSERT INTO "hitl_events"/.test(sql)) {
    const [id, request_id, at, actor, action, reason, answer, edited_output] = p;
    S.ev.push({ id, request_id, at, actor, action, reason, answer, edited_output, channel: "site" }); return { rows: [] };
  }
  if (/^UPDATE "hitl_requests" SET status/.test(sql)) {
    const [id, status, decided_by, decided_at, reason, answer, edited_output] = p;
    Object.assign(S.req[id], { status, decided_by, decided_at, reason, answer, edited_output, updated_at: decided_at }); return { rows: [] };
  }
  if (/^UPDATE "hitl_requests" SET updated_at/.test(sql)) { S.req[p[0]].updated_at = p[1]; return { rows: [] }; }
  throw new Error("unexpected SQL: " + sql);
}
class Pool { async query(s, p) { return q(s, p); } async connect() { return { query: async (s, p) => q(s, p), release() {} }; } }
const orig = Module._load;
Module._load = function (req, ...rest) { return req === "pg" ? { Pool } : orig.call(this, req, ...rest); };
process.env.HITL_DATABASE_URL = "postgres://fake";
process.env.SIGNIN_SESSION_SECRET = "s".repeat(40);
const cookie = (email) => {
  const payload = Buffer.from(JSON.stringify({ e: email, x: Date.now() / 1000 + 3600 })).toString("base64url");
  return "__Host-signin=" + payload + "." + crypto.createHmac("sha256", process.env.SIGNIN_SESSION_SECRET).update(payload).digest("base64url");
};
const handler = require(path.join(site, "api", "hitl.js"));
const H = require(path.join(site, "api", "_hitl.js"));
async function call(method, email, body, ctype) {
  let status = 0, out = null;
  const res = { setHeader() {}, status(s) { status = s; return this; }, json(b) { out = b; return this; } };
  await handler({ method, body, headers: { cookie: email ? cookie(email) : "", "content-type": ctype || "application/json" } }, res);
  return { status, body: out };
}
const base = { kind: "gate", source: "report_review", context: "draft v1", context_format: "text", answer_mode: "none", allow_edit: 0,
  required_approvers: 1, approvers: "[]", choices: "[]", deadline: null, on_timeout: "reject", status: "pending",
  created_at: "2026-12-14T08:00:00Z", updated_at: "2026-12-14T08:00:00Z" };
const add = (id, extra) => { S.req[id] = { ...base, id, approval_key: id, title: id, ...extra }; };
(async () => {
  const R = {};
  add("r:two", { required_approvers: 2, approvers: JSON.stringify(["a@example.com", "b@example.com", "c@example.com"]) });
  add("r:choice", { choices: JSON.stringify([{ value: "ship", label: "Ship" }, { value: "hold", label: "Hold" }]) });
  add("r:edit", { allow_edit: 1, answer_mode: "required" });
  add("r:late", { deadline: "2020-01-01T00:00:00Z" });
  R.list_anon = await call("GET", null);
  R.vote_anon = await call("POST", null, { id: "r:two", action: "approve" });
  R.form_post = await call("POST", "a@example.com", "id=r:two&action=approve", "application/x-www-form-urlencoded");
  R.outsider = await call("POST", "z@other.com", { id: "r:two", action: "approve" });
  R.first = await call("POST", "a@example.com", { id: "r:two", action: "approve", reason: "looks right" });
  R.again = await call("POST", "a@example.com", { id: "r:two", action: "approve" });
  R.list_b = await call("GET", "b@example.com");
  R.second = await call("POST", "b@example.com", { id: "r:two", action: "approve", reason: "ok" });
  R.after = await call("POST", "c@example.com", { id: "r:two", action: "reject" });
  R.no_choice = await call("POST", "a@example.com", { id: "r:choice", action: "approve" });
  R.choice = await call("POST", "a@example.com", { id: "r:choice", action: "approve", answer: "hold" });
  R.no_answer = await call("POST", "a@example.com", { id: "r:edit", action: "approve", edited_output: "draft v2" });
  R.edit = await call("POST", "a@example.com", { id: "r:edit", action: "approve", answer: "Monday", edited_output: "draft v2" });
  R.late = await call("POST", "a@example.com", { id: "r:late", action: "reject" });
  R.missing = await call("POST", "a@example.com", { id: "nope", action: "approve" });
  R.tally_reject = H.tally({ required_approvers: 1 }, [{ actor: "x", action: "reject", reason: "no" }]);
  R.matches = [H.matches("A@Example.com", ["@example.com"]), H.matches("a@example.org", ["@example.com"]), H.matches(null, [])];
  R.S = S;
  console.log(JSON.stringify(R));
})().catch((e) => { console.error(e); process.exit(1); });
"""


@needs_node
def test_hitl_votes_decisions_and_audit_trail(mod, tmp_path):
    _, site = _write(mod, tmp_path)
    r = subprocess.run([node, "-e", HARNESS, str(site)], capture_output=True, text=True, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    R = json.loads(r.stdout)
    assert R["list_anon"]["status"] == 200 and R["list_anon"]["body"]["me"] is None
    assert all(not x["can_vote"] for x in R["list_anon"]["body"]["requests"])
    assert R["vote_anon"]["status"] == 401
    assert R["form_post"]["status"] == 415                         # JSON only
    assert R["outsider"]["status"] == 403
    assert R["first"]["body"] == {"ok": True, "status": "pending", "votes": 1, "required": 2}
    assert R["again"]["status"] == 409 and "already voted" in R["again"]["body"]["error"]
    two = next(x for x in R["list_b"]["body"]["requests"] if x["id"] == "r:two")
    assert two["can_vote"] and two["my_vote"] is None and two["approvers"] == ["a@example.com", "b@example.com", "c@example.com"]
    assert R["second"]["body"]["status"] == "approved"
    assert R["after"]["status"] == 409 and "already approved" in R["after"]["body"]["error"]
    req = R["S"]["req"]
    assert req["r:two"]["decided_by"] == "a@example.com,b@example.com" and req["r:two"]["reason"] == "looks right | ok"
    assert R["no_choice"]["status"] == 409 and R["choice"]["body"]["status"] == "approved" and req["r:choice"]["answer"] == "hold"
    assert R["no_answer"]["status"] == 409 and "answer is needed" in R["no_answer"]["body"]["error"]
    assert req["r:edit"]["edited_output"] == "draft v2" and req["r:edit"]["answer"] == "Monday"
    assert R["late"]["status"] == 409 and "deadline" in R["late"]["body"]["error"]
    assert R["missing"]["status"] == 404
    assert R["tally_reject"]["status"] == "rejected"
    assert R["matches"] == [True, False, True]
    trail = [(e["request_id"], e["actor"], e["action"]) for e in R["S"]["ev"]]
    assert trail == [("r:two", "a@example.com", "approve"), ("r:two", "b@example.com", "approve"),
                     ("r:choice", "a@example.com", "approve"), ("r:edit", "a@example.com", "approve")]
