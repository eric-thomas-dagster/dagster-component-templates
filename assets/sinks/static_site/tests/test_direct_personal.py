"""backend direct: personal context. Searches are limited to the signed-in person's chunks plus shared ones, and a
signed-in person gets remember/forget tools that save notes under their verified email. Run in node with Postgres faked
(the SQL each call sends is recorded)."""
import datetime as dt
import json
import shutil
import subprocess

import pytest

node = shutil.which("node")
needs_node = pytest.mark.skipif(not node, reason="node not installed")
BASE = {"table": "public.kb", "knowledge_bases": [{"name": "notes", "table": "ctx.notes_kb", "description": "Your notes."}]}


def _files(mod, tmp_path, **direct):
    c = mod.StaticSiteComponent(asset_name="s", site_type="chat", output_dir=str(tmp_path / "out"), site_title="Ask",
                                chat={"backend": "direct", "direct": {**BASE, **direct}})
    return c.direct_chat_files()


def _cfg(files):
    return json.loads(files["api/_kb.js"].split("const CFG = ", 1)[1].split(";\n", 1)[0])


def test_config_and_files(mod, tmp_path):
    off = _files(mod, tmp_path / "a")
    assert _cfg(off)["scope"] is None and _cfg(off)["remember_table"] is None and "api/_who.js" not in off
    on = _files(mod, tmp_path / "b", scope_metadata_key="owner", scope_shared_values=["Everyone "], remember_table="ctx.personal_notes")
    cfg = _cfg(on)
    assert cfg["scope"] == {"key": "owner", "shared": ["everyone"], "include_unscoped": True}
    assert cfg["remember_table"] == ["ctx", "personal_notes"] and cfg["agent"] is True
    assert "api/_who.js" in on and "api/_agent.js" in on
    only_remember_agent = _files(mod, tmp_path / "c", knowledge_bases=None, scope_metadata_key="owner", remember_table="t")
    assert _cfg(only_remember_agent)["agent"] is True


@pytest.mark.parametrize("direct,msg", [
    ({"remember_table": "ctx.notes"}, "needs scope_metadata_key"),
    ({"scope_metadata_key": "owner; drop"}, "plain field name"),
    ({"scope_metadata_key": "owner", "remember_table": "a.b.c"}, "table name"),
])
def test_validation(mod, tmp_path, direct, msg):
    with pytest.raises(Exception, match=msg):
        _files(mod, tmp_path, **direct)


HARNESS = r"""
const crypto = require("crypto");
const calls = [];
const kb = require("./api/_kb.js");
const fake = { query: async (sql, params) => {
  calls.push([sql.replace(/\s+/g, " ").trim(), params || []]);
  if (/^DELETE/.test(sql.trim())) return { rowCount: params[1] === "ann@acme.com" ? 1 : 0, rows: [] };
  if (/to_regclass/.test(sql)) return { rows: params[0].map((t) => ({ t })) };
  return { rows: [] };
} };
kb.db = () => fake;
process.env.SIGNIN_SESSION_SECRET = "s".repeat(40);
const cookieFor = (e, secret) => { const p = Buffer.from(JSON.stringify({ e, x: Math.floor(Date.now() / 1000) + 600 })).toString("base64url");
  return "__Host-signin=" + p + "." + crypto.createHmac("sha256", secret || process.env.SIGNIN_SESSION_SECRET).update(p).digest("base64url"); };
const ask = require("./api/ask.js"), agent = require("./api/_agent.js");
(async () => {
  const out = {};
  const ann = kb.scopeFor({ headers: { cookie: cookieFor("Ann@Acme.com") } });
  const anon = kb.scopeFor({ headers: {} });
  const forged = kb.scopeFor({ headers: { cookie: cookieFor("ann@acme.com", "x".repeat(40)) } });
  out.ann = ann; out.anon = anon; out.forged = forged;
  await ask.retrieve([0.1, 0.2], undefined, ann.filter);
  out.annSql = calls.pop();
  await ask.retrieve([0.1, 0.2], ['"ctx"."a"', '"ctx"."b"'], anon.filter);
  out.multiSql = calls.filter((c) => /embedding/.test(c[0])).pop();
  calls.length = 0;
  await ask.retrieve([0.1, 0.2]);
  out.plainSql = calls.pop();
  out.toolsAnn = agent.toolDefs(new Map(), "ann@acme.com").map((t) => t.name);
  out.toolsAnon = agent.toolDefs(new Map(), null).map((t) => t.name);
  calls.length = 0;
  out.saved = JSON.parse((await agent.remember("ann@acme.com", "  I prefer weekly summaries ")).text);
  out.saveSql = calls.slice();
  out.empty = await agent.remember("ann@acme.com", "  ");
  out.long = await agent.remember("ann@acme.com", "x".repeat(2001));
  out.forgetOther = JSON.parse((await agent.forget("bob@acme.com", out.saved.note_id)).text);
  out.forgetOwn = JSON.parse((await agent.forget("ann@acme.com", out.saved.note_id)).text);
  console.log(JSON.stringify(out));
})().catch((e) => { console.error(e); process.exit(1); });
"""


@needs_node
def test_scoped_search_and_notes_in_node(mod, tmp_path):
    files = _files(mod, tmp_path, scope_metadata_key="owner", scope_shared_values=["everyone"], remember_table="ctx.personal_notes")
    fn = tmp_path / "fn"
    for k, v in files.items():
        (fn / k).parent.mkdir(parents=True, exist_ok=True)
        (fn / k).write_text(v, encoding="utf-8")
    (fn / "h.js").write_text(HARNESS, encoding="utf-8")
    r = subprocess.run([node, "h.js"], cwd=fn, capture_output=True, text=True, timeout=60, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    out = json.loads(r.stdout.strip().splitlines()[-1])
    assert out["ann"]["person"] == "ann@acme.com" and sorted(out["ann"]["filter"]["values"]) == ["ann@acme.com", "everyone"]
    assert out["anon"]["person"] is None and out["anon"]["filter"]["values"] == ["everyone"]
    assert out["forged"]["person"] is None
    sql, params = out["annSql"]
    assert "lower(metadata->>$3) = ANY($4::text[]) OR COALESCE(metadata->>$3, '') = ''" in sql
    assert params[2] == "owner" and sorted(params[3]) == ["ann@acme.com", "everyone"]
    msql, mparams = out["multiSql"]
    assert msql.count("lower(metadata->>$3)") == 2 and mparams[3] == ["everyone"]
    psql, pparams = out["plainSql"]
    assert "metadata->>$3" not in psql and len(pparams) == 2
    assert out["toolsAnn"][:2] == ["remember", "forget"] and "remember" not in out["toolsAnon"]
    assert out["saved"]["saved"] and out["saved"]["owner"] == "ann@acme.com"
    create, insert = out["saveSql"]
    assert create[0].startswith('CREATE TABLE IF NOT EXISTS "ctx"."personal_notes"')
    assert insert[0].startswith('INSERT INTO "ctx"."personal_notes"') and insert[1][1:3] == ["ann@acme.com", "I prefer weekly summaries"]
    assert out["empty"]["error"] and out["long"]["error"]
    assert out["forgetOther"]["deleted"] is False and out["forgetOwn"]["deleted"] is True


def test_not_signed_in_prompt_and_tool_guard(mod, tmp_path):
    js = _files(mod, tmp_path, scope_metadata_key="owner", remember_table="ctx.n")["api/_agent.js"]
    assert '(name === "remember" || name === "forget") && CFG.remember_table && user' in js
    assert "isn't signed in, so you can't save notes" in js
