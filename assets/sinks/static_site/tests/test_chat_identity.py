"""site_type chat, backend dagster: the signed-in person's verified email rides along as the chat/user run tag, and only
that person can read the answer back."""
import datetime as dt
import json
import shutil
import subprocess

import pytest

node = shutil.which("node")
needs_node = pytest.mark.skipif(not node, reason="node not installed")
DAGSTER = {"backend": "dagster", "graphql_url": "https://o.dagster.cloud/prod/graphql", "location_name": "l",
           "asset_key": "a", "run_tags": {"team": "x", "chat/user": "spoofed@evil.com"}}
RUN_ID = "0123abcd-0000-0000-0000-000000000000"

HARNESS = r"""
const crypto = require("crypto");
process.env.SIGNIN_SESSION_SECRET = "s".repeat(40);
const cookieFor = (email) => {
  const p = Buffer.from(JSON.stringify({ e: email, x: Date.now() / 1000 + 3600 })).toString("base64url");
  return "__Host-signin=" + p + "." + crypto.createHmac("sha256", process.env.SIGNIN_SESSION_SECRET).update(p).digest("base64url");
};
const sent = [];
let runTags = [];
global.fetch = async (url, opts) => {
  const body = JSON.parse(opts.body);
  sent.push(body);
  const data = body.query.includes("launchRun")
    ? { launchRun: { __typename: "LaunchRunSuccess", run: { runId: "__RUN__" } } }
    : { runOrError: { __typename: "Run", status: "SUCCESS", tags: runTags, assetMaterializations: [
        { assetKey: { path: ["a"] }, metadataEntries: [{ label: "answer", __typename: "MarkdownMetadataEntry", mdStr: "hi" }] }] } };
  return { status: 200, text: async () => JSON.stringify({ data }) };
};
const ask = require(process.argv[2]);
const tagsOf = (b) => Object.fromEntries(b.variables.p.executionMetadata.tags.map((t) => [t.key, t.value]));
(async () => {
  const out = {};
  await ask.launch({ question: "q", user: "body@evil.com" }, { headers: { cookie: cookieFor("Ann@Acme.com") } });
  out.signedIn = tagsOf(sent.pop());
  await ask.launch({ question: "q" }, { headers: {} });
  out.anonymous = tagsOf(sent.pop());
  await ask.launch({ question: "q" }, { headers: { cookie: cookieFor("ann@acme.com").slice(0, -3) + "AAA" } });
  out.forged = tagsOf(sent.pop());
  runTags = [{ key: "chat/source", value: "web" }, { key: "chat/user", value: "ann@acme.com" }];
  out.owner = (await ask.result("__RUN__", { headers: { cookie: cookieFor("ann@acme.com") } }))[0];
  out.other = (await ask.result("__RUN__", { headers: { cookie: cookieFor("bob@acme.com") } }))[0];
  out.nobody = (await ask.result("__RUN__", { headers: {} }))[0];
  runTags = [{ key: "chat/source", value: "web" }];
  out.publicRun = (await ask.result("__RUN__", { headers: {} }))[0];
  console.log(JSON.stringify(out));
})();
""".replace("__RUN__", RUN_ID)


def _site(mod, tmp_path):
    c = mod.StaticSiteComponent(asset_name="site", output_dir=str(tmp_path / "site"), site_type="chat",
                                site_title="Ask", chat=DAGSTER)
    out = c.write(now=dt.datetime(2026, 12, 18, 9, 0))
    return out, tmp_path / "site"


def test_dagster_chat_ships_who(mod, tmp_path):
    out, site = _site(mod, tmp_path)
    assert (site / "api" / "_who.js").exists()
    assert 'require("./_who.js")' in (site / "api" / "ask.js").read_text(encoding="utf-8")


@needs_node
def test_signed_in_email_tags_the_run_and_owns_the_answer(mod, tmp_path):
    _, site = _site(mod, tmp_path)
    h = tmp_path / "h.js"
    h.write_text(HARNESS, encoding="utf-8")
    r = subprocess.run([node, str(h), str(site / "api" / "ask.js")], capture_output=True, text=True, timeout=60, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    out = json.loads(r.stdout.strip().splitlines()[-1])
    assert out["signedIn"]["chat/user"] == "ann@acme.com" and out["signedIn"]["team"] == "x"
    assert "chat/user" not in out["anonymous"]  # a configured run_tags chat/user is never sent
    assert "chat/user" not in out["forged"]
    assert out["owner"] == 200 and out["other"] == 404 and out["nobody"] == 404
    assert out["publicRun"] == 200
