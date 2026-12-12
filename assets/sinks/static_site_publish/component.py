"""StaticSitePublishComponent -- publish a folder of static files (a dashboard, a report site) to where people can
open it: an S3 static website (optionally invalidating CloudFront), a GCS bucket, Azure Storage's $web container,
GitHub Pages, Netlify, Vercel, a Notion page, or a local/mounted folder.

Upstream is usually html_dashboard (its value is {output_dir, files}); any asset whose value is a folder path, or
`source_dir`, works too. `only_changed` uploads just the files the upstream wrote this run (e.g. index.html, today's
archive page, data.json) instead of the whole folder; Netlify always deploys the whole folder (a deploy replaces the
site; the same for Vercel). Credentials come from env vars or each cloud SDK's default chain, never from YAML.

Notion has no web server, so `target: notion` converts the HTML instead: index.html replaces the content of
`notion_page_id`, and every other page becomes a child page under it, updated in place on the next publish. Headings,
paragraphs, lists, tables, code, quotes, links and images (absolute, or relative with public_url) carry over; scripts,
maps and charts can't, so pages that had them get a note linking to public_url.
"""
import base64
import io
import json
import mimetypes
import os
import re
import shutil
import zipfile
from html.parser import HTMLParser
from typing import Any, Dict, List, Literal, Optional, Tuple

import dagster as dg
from pydantic import Field, model_validator


def _http(method: str, url: str, **kwargs):
    """The one HTTP call -- tests monkeypatch this."""
    import requests
    return requests.request(method, url, timeout=kwargs.pop("timeout", 60), **kwargs)


def content_type(path: str) -> str:
    if path.endswith(".html"):
        return "text/html; charset=utf-8"
    if path.endswith(".json"):
        return "application/json"
    return mimetypes.guess_type(path)[0] or "application/octet-stream"


def resolve_source(upstream: Any, source_dir: Optional[str], only_changed: bool) -> Tuple[str, List[str]]:
    """(folder, relative file paths to publish)."""
    folder, listed = source_dir, None
    if isinstance(upstream, dict):
        folder = folder or upstream.get("output_dir") or upstream.get("path")
        listed = upstream.get("files")
    elif isinstance(upstream, str):
        folder = folder or upstream
    elif upstream is not None and folder is None:
        raise ValueError(f"upstream must be a dict with output_dir (html_dashboard) or a folder path, got {type(upstream).__name__}")
    if (not folder or not os.path.isdir(folder)) and not source_dir and isinstance(upstream, dict) and upstream.get("snapshot"):
        # The upstream ran in another run (on Dagster+ Serverless, another container): rebuild its folder from the
        # copy of the files its asset value carries.
        import tempfile
        folder = tempfile.mkdtemp(prefix="site_")
        for rel, data in upstream["snapshot"].items():
            dest = os.path.normpath(os.path.join(folder, rel))
            if not dest.startswith(os.path.normpath(folder) + os.sep):
                raise ValueError(f"unsafe path in upstream snapshot: {rel!r}")
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            with open(dest, "wb") as f:
                f.write(base64.b64decode(data))
    if not folder or not os.path.isdir(folder):
        raise ValueError(f"source folder not found: {folder!r}. The upstream wrote it in another run (a fresh container "
                         "on Dagster+ Serverless) and its value has no snapshot: materialize the upstream and this asset "
                         "in the same run, or rematerialize the upstream with a component version that sends a snapshot.")
    if only_changed and listed:
        files = [f.replace("\\", "/") for f in listed]
    else:
        files = sorted(os.path.relpath(os.path.join(root, n), folder).replace("\\", "/")
                       for root, _, names in os.walk(folder) for n in names)
    missing = [f for f in files if not os.path.isfile(os.path.join(folder, f))]
    if missing:
        raise ValueError(f"files listed by upstream are missing from {folder}: {missing}")
    return folder, files


# ---- Notion ---------------------------------------------------------------------------------------------------
NOTION_BASE_URL = "https://api.notion.com/v1"
NOTION_VERSION = "2026-03-11"


def _notion_headers(api_key: str) -> Dict[str, str]:
    return {
        "Authorization": f"Bearer {api_key}",
        "Notion-Version": NOTION_VERSION,
        "Content-Type": "application/json",
    }


_VOID = {"br", "hr", "img", "meta", "link", "input", "source", "area", "base", "col", "embed", "wbr", "track", "param"}
_SKIP = {"script", "style", "noscript", "svg", "canvas", "form", "button", "input", "select", "textarea", "template",
         "head", "title", "nav", "iframe", "dialog"}
_INLINE = {"a", "b", "strong", "i", "em", "code", "s", "del", "strike", "u", "span", "small", "mark", "sub", "sup",
           "abbr", "time", "label", "kbd", "cite", "q", "br"}
_INTERACTIVE = re.compile(r"<(script|canvas|iframe)\b|id=[\"'](map|chart)", re.I)


# BEGIN upstream-asset-key normalization (inlined per component; keep copies identical — see tests/test_upstream_keys.py)
from typing import List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def normalize_upstream_keys(single, plural=None) -> List[str]:
    """Merge ``upstream_asset_key`` / ``upstream_asset_keys`` into one clean list.

    Each argument may be a str, a list/tuple of str, or None. Entries are
    stripped, empties dropped, and duplicates removed (order preserved).
    """
    out: List[str] = []
    for value in (single, plural):
        if value is None:
            continue
        items = [value] if isinstance(value, str) else value
        if not isinstance(items, (list, tuple)):
            raise ValueError(
                f"upstream asset key(s) must be a string or a list of strings, got {value!r}"
            )
        for item in items:
            if not isinstance(item, str):
                raise ValueError(f"upstream asset keys must be strings, got {item!r}")
            item = item.strip()
            if item and item not in out:
                out.append(item)
    return out


def coerce_upstream_input(data, *, component: str, mode: str, optional: bool = True):
    """Rewrite raw component input so both spellings/shapes land on the declared field(s).

    mode "single": declared field is ``upstream_asset_key`` (str); >1 key is an error.
    mode "multi":  declared field is ``upstream_asset_keys`` (list).
    mode "both":   both fields are declared; everything is merged into the plural one.
    """
    if not isinstance(data, dict):
        return data
    if "upstream_asset_key" not in data and "upstream_asset_keys" not in data:
        return data
    keys = normalize_upstream_keys(data.get("upstream_asset_key"), data.get("upstream_asset_keys"))
    out = {k: v for k, v in data.items() if k not in ("upstream_asset_key", "upstream_asset_keys")}
    if mode == "single":
        if len(keys) > 1:
            raise ValueError(f"{component} takes exactly one upstream asset, got {keys}")
        out["upstream_asset_key"] = keys[0] if keys else (None if optional else "")
    else:
        out["upstream_asset_keys"] = keys or (None if optional else [])
    return out
# END upstream-asset-key normalization


class _Node:
    __slots__ = ("tag", "attrs", "children")

    def __init__(self, tag: str, attrs: Dict[str, str]):
        self.tag, self.attrs, self.children = tag, attrs, []


class _Tree(HTMLParser):
    """A forgiving HTML -> _Node tree (unclosed <p>/<li> are closed by their parent's end tag)."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.root = _Node("root", {})
        self.stack = [self.root]
        self.title = ""
        self._in_title = False

    def handle_starttag(self, tag, attrs):
        if tag == "title":
            self._in_title = True
        node = _Node(tag, {k: (v or "") for k, v in attrs})
        self.stack[-1].children.append(node)
        if tag not in _VOID:
            self.stack.append(node)

    def handle_startendtag(self, tag, attrs):
        self.stack[-1].children.append(_Node(tag, {k: (v or "") for k, v in attrs}))

    def handle_endtag(self, tag):
        if tag == "title":
            self._in_title = False
        for i in range(len(self.stack) - 1, 0, -1):
            if self.stack[i].tag == tag:
                del self.stack[i:]
                return

    def handle_data(self, data):
        if self._in_title:
            self.title += data
        self.stack[-1].children.append(data)


def _rich(text: str, ann: Dict[str, bool], link: Optional[str]) -> List[Dict[str, Any]]:
    out = []
    for i in range(0, len(text), 2000):  # Notion's limit per text object
        t: Dict[str, Any] = {"type": "text", "text": {"content": text[i:i + 2000]}}
        if link:
            t["text"]["link"] = {"url": link}
        if ann:
            t["annotations"] = dict(ann)
        out.append(t)
    return out


class _NotionConverter:
    """HTML (as static_site / html_dashboard write it) -> Notion blocks. `resolve(href)` maps a link to a URL or None."""

    def __init__(self, resolve):
        self.resolve = resolve

    def inline(self, node, ann=None, link=None, pre=False) -> List[Dict[str, Any]]:
        ann = ann or {}
        out: List[Dict[str, Any]] = []
        for c in node.children:
            if isinstance(c, str):
                text = c if pre else re.sub(r"\s+", " ", c)
                if text:
                    out += _rich(text, ann, link)
                continue
            if c.tag in _SKIP:
                continue
            if c.tag == "br":
                out += _rich("\n", ann, link)
                continue
            a = dict(ann)
            if c.tag in ("b", "strong"):
                a["bold"] = True
            elif c.tag in ("i", "em", "cite"):
                a["italic"] = True
            elif c.tag in ("code", "kbd"):
                a["code"] = True
            elif c.tag in ("s", "del", "strike"):
                a["strikethrough"] = True
            elif c.tag == "u":
                a["underline"] = True
            href = self.resolve(c.attrs.get("href", "")) if c.tag == "a" else None
            out += self.inline(c, a, href or link, pre)
        return out

    @staticmethod
    def _trim(rich: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        while rich and not rich[0]["text"]["content"].strip():
            rich = rich[1:]
        while rich and not rich[-1]["text"]["content"].strip():
            rich = rich[:-1]
        if rich:
            rich[0]["text"]["content"] = rich[0]["text"]["content"].lstrip()
            rich[-1]["text"]["content"] = rich[-1]["text"]["content"].rstrip()
        return rich[:100]  # Notion's limit per block

    def _block(self, kind: str, rich, **extra) -> Optional[Dict[str, Any]]:
        rich = self._trim(rich)
        if not rich and kind not in ("divider",):
            return None
        body = {"rich_text": rich, **extra}
        return {"object": "block", "type": kind, kind: body}

    def _list(self, node, kind: str, depth: int) -> List[Dict[str, Any]]:
        out = []
        for li in node.children:
            if isinstance(li, str) or li.tag != "li":
                continue
            inline_part = _Node("li", {})
            nested: List[Dict[str, Any]] = []
            for c in li.children:
                if not isinstance(c, str) and c.tag in ("ul", "ol"):
                    nested += self._list(c, "bulleted_list_item" if c.tag == "ul" else "numbered_list_item", depth + 1)
                elif not isinstance(c, str) and c.tag not in _INLINE and c.tag not in _SKIP and c.tag != "p":
                    nested += self.blocks(c, depth + 1)
                else:
                    inline_part.children.extend(c.children if not isinstance(c, str) and c.tag == "p" else [c])
            b = self._block(kind, self.inline(inline_part)) or (self._block(kind, _rich(" ", {}, None)) if nested else None)
            if not b:
                continue
            if nested and depth < 1:  # one level of nesting per request; deeper items follow flat
                b[kind]["children"] = nested[:100]
                out.append(b)
            else:
                out.append(b)
                out += nested
        return out

    def _table(self, node) -> List[Dict[str, Any]]:
        rows = []

        def walk(n):
            for c in n.children:
                if isinstance(c, str):
                    continue
                if c.tag == "tr":
                    rows.append([self._trim(self.inline(cell)) for cell in c.children
                                 if not isinstance(cell, str) and cell.tag in ("td", "th")])
                elif c.tag in ("thead", "tbody", "tfoot"):
                    walk(c)
        walk(node)
        rows = [r for r in rows if r][:100]
        if not rows:
            return []
        width = max(len(r) for r in rows)
        has_header = any(not isinstance(c, str) and c.tag == "thead" for c in node.children) or \
            any(not isinstance(c, str) and c.tag == "th" for tr in node.children if not isinstance(tr, str) for c in tr.children)
        return [{"object": "block", "type": "table", "table": {
            "table_width": width, "has_column_header": bool(has_header), "has_row_header": False,
            "children": [{"object": "block", "type": "table_row", "table_row": {"cells": r + [[]] * (width - len(r))}} for r in rows]}}]

    def blocks(self, node, depth: int = 0) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        run = _Node("p", {})  # loose inline content collects into one paragraph

        def flush():
            if run.children:
                b = self._block("paragraph", self.inline(run))
                if b:
                    out.append(b)
                run.children = []
        for c in node.children:
            if isinstance(c, str) or c.tag in _INLINE:
                run.children.append(c)
                continue
            flush()
            t = c.tag
            if t in _SKIP:
                continue
            if t in ("h1", "h2", "h3", "h4", "h5", "h6"):
                b = self._block({"h1": "heading_1", "h2": "heading_2"}.get(t, "heading_3"), self.inline(c))
                out += [b] if b else []
            elif t == "p":
                b = self._block("paragraph", self.inline(c))
                out += [b] if b else []
            elif t in ("ul", "ol"):
                out += self._list(c, "bulleted_list_item" if t == "ul" else "numbered_list_item", depth)
            elif t == "pre":
                code = next((x for x in c.children if not isinstance(x, str) and x.tag == "code"), c)
                m = re.search(r"language-([\w+#-]+)", code.attrs.get("class", "") + " " + c.attrs.get("class", ""))
                lang = (m.group(1).lower() if m else "plain text")
                lang = {"py": "python", "js": "javascript", "ts": "typescript", "sh": "shell", "yml": "yaml", "text": "plain text"}.get(lang, lang)
                b = self._block("code", self.inline(code, pre=True), language=lang if lang in _NOTION_CODE_LANGS else "plain text")
                out += [b] if b else []
            elif t == "blockquote":
                b = self._block("quote", self.inline(c))
                out += [b] if b else []
            elif t == "hr":
                out.append({"object": "block", "type": "divider", "divider": {}})
            elif t == "img":
                url = self.resolve(c.attrs.get("src", ""), asset=True)
                if url:
                    img: Dict[str, Any] = {"type": "external", "external": {"url": url}}
                    if c.attrs.get("alt"):
                        img["caption"] = _rich(c.attrs["alt"][:2000], {}, None)
                    out.append({"object": "block", "type": "image", "image": img})
            elif t == "table":
                out += self._table(c)
            elif t == "details":
                summary = next((x for x in c.children if not isinstance(x, str) and x.tag == "summary"), None)
                rest = _Node("div", {})
                rest.children = [x for x in c.children if x is not summary]
                b = self._block("toggle", self.inline(summary) if summary else _rich("Details", {}, None))
                if b:
                    inner = self.blocks(rest, depth + 1)
                    if inner and depth < 1:
                        b["toggle"]["children"] = inner[:100]
                        out.append(b)
                    else:
                        out += [b] + inner
            else:  # div, section, article, main, header, footer, figure, ...
                out += self.blocks(c, depth)
        flush()
        return out


_NOTION_CODE_LANGS = {
    "bash", "c", "c#", "c++", "css", "docker", "go", "graphql", "html", "java", "javascript", "json", "kotlin", "markdown",
    "plain text", "powershell", "python", "ruby", "rust", "scala", "shell", "sql", "swift", "typescript", "xml", "yaml",
}


def html_to_notion(html: str, resolve) -> Tuple[str, List[Dict[str, Any]]]:
    """(page title, blocks) for one HTML page."""
    tree = _Tree()
    tree.feed(html)
    body = next((c for c in tree.root.children if not isinstance(c, str) and c.tag == "html"), tree.root)
    body = next((c for c in body.children if not isinstance(c, str) and c.tag == "body"), body)
    title = re.sub(r"\s+", " ", tree.title).strip()

    def find_main(n):
        for c in n.children:
            if not isinstance(c, str):
                if c.tag == "main":
                    return c
                got = find_main(c)
                if got:
                    return got
        return None
    # The site's header and footer (brand, nav, copyright) are chrome a Notion page doesn't need.
    return title, _NotionConverter(resolve).blocks(find_main(body) or body)


def _notion_id(value: str) -> str:
    """A page ID or a Notion page URL -> the 32-hex ID."""
    m = re.findall(r"[0-9a-f]{32}", value.replace("-", "").lower())
    if not m:
        raise ValueError(f"notion_page_id {value!r} is not a Notion page ID or URL")
    return m[-1]


class VercelSignIn(dg.Model):
    """vercel: sign-in on the site itself (OpenID Connect, e.g. Google Workspace), limited to company email domains."""

    allowed_email_domains: List[str] = Field(default_factory=list, description="Email domains that may sign in, e.g. [example.com]. "
                                             "The address must be verified by the identity provider.")
    allowed_emails: Optional[List[str]] = Field(default=None, description="Single addresses that may also sign in (e.g. a contractor).")
    issuer: str = Field(default="https://accounts.google.com", description="OpenID Connect issuer: Google (default), or Okta, "
                        "Microsoft Entra, Auth0, Clerk and the like. Its /.well-known/openid-configuration is read at sign-in.")
    client_id_env_var: str = Field(default="SIGNIN_CLIENT_ID", description="Env var with the OAuth client ID.",
                                   json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: str = Field(default="SIGNIN_CLIENT_SECRET", description="Env var with the OAuth client secret.",
                                       json_schema_extra={"ui:widget": "env_var"})
    session_secret_env_var: str = Field(default="SIGNIN_SESSION_SECRET", description="Env var with a long random string that signs "
                                        "the session cookie (e.g. openssl rand -hex 32). Changing it signs everyone out.",
                                        json_schema_extra={"ui:widget": "env_var"})
    session_hours: int = Field(default=12, ge=1, le=720, description="How long a sign-in lasts.")
    public_paths: Optional[List[str]] = Field(default=None, description="Paths anyone may open without signing in, e.g. "
                                              "[/robots.txt]; a trailing * matches a prefix.")

    @model_validator(mode="after")
    def _check(self):
        if not self.allowed_email_domains and not self.allowed_emails:
            raise ValueError("vercel_signin needs allowed_email_domains or allowed_emails")
        self.allowed_email_domains = [d.strip().lower().lstrip("@") for d in self.allowed_email_domains]
        if any(not d or "@" in d or "." not in d for d in self.allowed_email_domains):
            raise ValueError("allowed_email_domains are bare domains, e.g. example.com")
        if not self.issuer.startswith("https://"):
            raise ValueError("issuer must be an https:// URL")
        return self

    def site_config(self) -> Dict[str, Any]:
        """What the generated files read. Env var NAMES on Vercel are fixed (SIGNIN_*); no values here."""
        return {"issuer": self.issuer.rstrip("/"), "domains": self.allowed_email_domains,
                "emails": [e.strip().lower() for e in (self.allowed_emails or [])],
                "hours": self.session_hours, "public": self.public_paths or []}


SIGNIN_COOKIE = "__Host-signin"
SIGNIN_FILES = ("middleware.js", "api/auth/_lib.js", "api/auth/login.js", "api/auth/callback.js", "api/auth/logout.js",
                "api/auth/privacy.js")


def signin_files(cfg: Dict[str, Any]) -> Dict[str, str]:
    """The files vercel_signin adds to a deployment: a routing middleware that gates every path, and three functions."""
    blob = json.dumps(cfg)
    return {"middleware.js": SIGNIN_MIDDLEWARE_JS.replace("__CFG__", blob), "api/auth/_lib.js": SIGNIN_LIB_JS.replace("__CFG__", blob),
            "api/auth/login.js": SIGNIN_LOGIN_JS, "api/auth/callback.js": SIGNIN_CALLBACK_JS, "api/auth/logout.js": SIGNIN_LOGOUT_JS,
            "api/auth/privacy.js": SIGNIN_PRIVACY_JS}


SIGNIN_MIDDLEWARE_JS = r"""// middleware.js -- added by static_site_publish (vercel_signin). Runs before every request: no valid
// session cookie -> pages redirect to sign-in, everything else (api/*, data files) gets 401.
import { next } from "@vercel/functions";

const CFG = __CFG__;
const COOKIE = "__Host-signin";

function b64urlToBytes(s) {
  s = s.replace(/-/g, "+").replace(/_/g, "/");
  const bin = atob(s + "===".slice((s.length + 3) % 4));
  return Uint8Array.from(bin, (c) => c.charCodeAt(0));
}

async function verify(token, secret) {
  const dot = (token || "").indexOf(".");
  if (!secret || dot < 1) return null;
  const body = token.slice(0, dot), sig = token.slice(dot + 1);
  const key = await crypto.subtle.importKey("raw", new TextEncoder().encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["verify"]);
  let ok = false;
  try { ok = await crypto.subtle.verify("HMAC", key, b64urlToBytes(sig), new TextEncoder().encode(body)); } catch (e) { ok = false; }
  if (!ok) return null;
  let s;
  try { s = JSON.parse(new TextDecoder().decode(b64urlToBytes(body))); } catch (e) { return null; }
  if (!s || typeof s.e !== "string" || !(s.x > Date.now() / 1000)) return null;
  return allowed(s.e) ? s : null;
}

export function allowed(email) {
  email = String(email || "").toLowerCase();
  const at = email.lastIndexOf("@");
  return at > 0 && (CFG.emails.includes(email) || CFG.domains.includes(email.slice(at + 1)));
}

function isPublic(path) {
  if (path.startsWith("/api/auth/")) return true;
  return CFG.public.some((p) => (p.endsWith("*") ? path.startsWith(p.slice(0, -1)) : path === p));
}

function cookie(req, name) {
  const all = req.headers.get("cookie") || "";
  for (const part of all.split(";")) {
    const i = part.indexOf("=");
    if (i > 0 && part.slice(0, i).trim() === name) return decodeURIComponent(part.slice(i + 1).trim());
  }
  return null;
}

export default async function middleware(req) {
  const url = new URL(req.url);
  if (isPublic(url.pathname)) return next();
  const s = await verify(cookie(req, COOKIE), process.env.SIGNIN_SESSION_SECRET);
  if (s) return next();
  const page = req.method === "GET" && !url.pathname.startsWith("/api/") && (req.headers.get("accept") || "").includes("text/html");
  if (page) return Response.redirect(new URL("/api/auth/login?next=" + encodeURIComponent(url.pathname + url.search), url), 302);
  return new Response(JSON.stringify({ error: "Sign in to use this site.", signin: "/api/auth/login" }),
                      { status: 401, headers: { "content-type": "application/json", "cache-control": "no-store" } });
}
"""

SIGNIN_LIB_JS = r"""// api/auth/_lib.js -- added by static_site_publish (vercel_signin). Shared by login.js, callback.js, logout.js.
const crypto = require("crypto");

const CFG = __CFG__;
const COOKIE = "__Host-signin";
const STATE = "__Host-signin-state";
let discovery = null;

function env(name) {
  const v = process.env[name];
  if (!v) throw new Error(`${name} is not set on this Vercel project`);
  return v;
}

async function provider() {
  if (!discovery) {
    const r = await fetch(`${CFG.issuer}/.well-known/openid-configuration`);
    if (!r.ok) throw new Error(`OpenID discovery failed: HTTP ${r.status}`);
    discovery = await r.json();
  }
  return discovery;
}

function origin(req) {
  const host = req.headers["x-forwarded-host"] || req.headers.host;
  return `https://${host}`;
}

const b64url = (buf) => Buffer.from(buf).toString("base64url");
const sign = (body) => crypto.createHmac("sha256", env("SIGNIN_SESSION_SECRET")).update(body).digest("base64url");

function session(email) {
  const body = b64url(JSON.stringify({ e: email, x: Math.floor(Date.now() / 1000) + CFG.hours * 3600 }));
  return `${body}.${sign(body)}`;
}

function allowed(email) {
  email = String(email || "").toLowerCase();
  const at = email.lastIndexOf("@");
  return at > 0 && (CFG.emails.includes(email) || CFG.domains.includes(email.slice(at + 1)));
}

function cookies(req) {
  const out = {};
  for (const part of (req.headers.cookie || "").split(";")) {
    const i = part.indexOf("=");
    if (i > 0) out[part.slice(0, i).trim()] = decodeURIComponent(part.slice(i + 1).trim());
  }
  return out;
}

function setCookie(name, value, seconds) {
  return `${name}=${encodeURIComponent(value)}; Path=/; Secure; HttpOnly; SameSite=Lax; Max-Age=${seconds}`;
}

function safeNext(n) {
  return typeof n === "string" && n.startsWith("/") && !n.startsWith("//") && !n.startsWith("/\\") ? n : "/";
}

function esc(s) {
  return String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
}

function page(res, status, title, text, link) {
  res.statusCode = status;
  res.setHeader("content-type", "text/html; charset=utf-8");
  res.setHeader("cache-control", "no-store");
  res.end(`<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>${esc(title)}</title><style>body{font:16px/1.5 system-ui,sans-serif;margin:0;display:grid;place-items:center;min-height:100vh;background:#f6f7fb;color:#15172e}
main{max-width:440px;padding:32px;background:#fff;border:1px solid #dcddeb;border-radius:14px}h1{font-size:22px;margin:0 0 8px}
a{display:inline-block;margin-top:16px;padding:10px 16px;background:#4f46e5;color:#fff;border-radius:8px;text-decoration:none}</style></head>
<body><main><h1>${esc(title)}</h1><p>${esc(text)}</p>${link ? `<a href="${esc(link[1])}">${esc(link[0])}</a>` : ""}</main></body></html>`);
}

function who() {
  const parts = CFG.domains.map((d) => "@" + d);
  if (CFG.emails.length) parts.push("a few named addresses");
  return parts.join(", ");
}

module.exports = { CFG, COOKIE, STATE, env, provider, origin, b64url, session, allowed, cookies, setCookie, safeNext, page, who, crypto };
"""

SIGNIN_LOGIN_JS = r"""// api/auth/login.js -- added by static_site_publish (vercel_signin). Sends the browser to the identity provider.
const A = require("./_lib.js");

module.exports = async (req, res) => {
  try {
    const p = await A.provider();
    const state = A.b64url(A.crypto.randomBytes(24)), nonce = A.b64url(A.crypto.randomBytes(24));
    const next = A.safeNext(new URL(req.url, "https://x").searchParams.get("next"));
    const q = new URLSearchParams({ response_type: "code", client_id: A.env("SIGNIN_CLIENT_ID"), scope: "openid email profile",
                                    redirect_uri: `${A.origin(req)}/api/auth/callback`, state, nonce, prompt: "select_account" });
    if (A.CFG.domains.length === 1 && /accounts\.google\.com/.test(A.CFG.issuer)) q.set("hd", A.CFG.domains[0]);
    res.setHeader("set-cookie", A.setCookie(A.STATE, JSON.stringify({ state, nonce, next }), 600));
    res.setHeader("cache-control", "no-store");
    res.statusCode = 302;
    res.setHeader("location", `${p.authorization_endpoint}?${q}`);
    res.end();
  } catch (e) {
    A.page(res, 500, "Sign-in is not set up", e.message);
  }
};
"""

SIGNIN_CALLBACK_JS = r"""// api/auth/callback.js -- added by static_site_publish (vercel_signin). Exchanges the code for an ID token
// (straight from the provider's token endpoint over TLS), checks it and the email, then sets the session cookie.
const A = require("./_lib.js");

module.exports = async (req, res) => {
  const clear = A.setCookie(A.STATE, "", 0);
  try {
    const q = new URL(req.url, "https://x").searchParams;
    let saved = {};
    try { saved = JSON.parse(A.cookies(req)[A.STATE] || "{}"); } catch (e) { saved = {}; }
    if (q.get("error")) { res.setHeader("set-cookie", clear); return A.page(res, 403, "Sign-in was cancelled", q.get("error"), ["Try again", "/api/auth/login"]); }
    if (!saved.state || q.get("state") !== saved.state) {
      res.setHeader("set-cookie", clear);
      return A.page(res, 400, "Sign-in expired", "Start again from the site.", ["Sign in", "/api/auth/login"]);
    }
    const p = await A.provider();
    const r = await fetch(p.token_endpoint, { method: "POST", headers: { "content-type": "application/x-www-form-urlencoded" },
      body: new URLSearchParams({ grant_type: "authorization_code", code: q.get("code") || "", redirect_uri: `${A.origin(req)}/api/auth/callback`,
                                  client_id: A.env("SIGNIN_CLIENT_ID"), client_secret: A.env("SIGNIN_CLIENT_SECRET") }) });
    const tok = await r.json().catch(() => ({}));
    if (!r.ok || !tok.id_token) throw new Error(`token exchange failed (HTTP ${r.status}${tok.error ? ": " + tok.error : ""})`);
    const claims = JSON.parse(Buffer.from(tok.id_token.split(".")[1] || "", "base64url").toString("utf8"));
    const iss = String(claims.iss || "").replace(/\/$/, ""), want = A.CFG.issuer.replace(/\/$/, "");
    const aud = [].concat(claims.aud || []);
    if (!(iss === want || "https://" + iss === want)) throw new Error("the ID token came from another issuer");
    if (!aud.includes(A.env("SIGNIN_CLIENT_ID"))) throw new Error("the ID token is for another client");
    if (!(claims.exp > Date.now() / 1000) || claims.nonce !== saved.nonce) throw new Error("the ID token is expired or replayed");
    const email = String(claims.email || "").toLowerCase();
    if (!email || claims.email_verified === false || claims.email_verified === "false") {
      res.setHeader("set-cookie", clear);
      return A.page(res, 403, "Email not verified", "Your account has no verified email address.", ["Use another account", "/api/auth/login"]);
    }
    if (!A.allowed(email)) {
      res.setHeader("set-cookie", clear);
      return A.page(res, 403, "Not allowed", `You signed in as ${email}. This site is open to ${A.who()} only.`, ["Use another account", "/api/auth/login"]);
    }
    res.setHeader("set-cookie", [clear, A.setCookie(A.COOKIE, A.session(email), A.CFG.hours * 3600)]);
    res.setHeader("cache-control", "no-store");
    res.statusCode = 302;
    res.setHeader("location", A.safeNext(saved.next));
    res.end();
  } catch (e) {
    res.setHeader("set-cookie", clear);
    A.page(res, 502, "Sign-in failed", e.message, ["Try again", "/api/auth/login"]);
  }
};
"""

SIGNIN_LOGOUT_JS = r"""// api/auth/logout.js -- added by static_site_publish (vercel_signin). Clears the session cookie.
const A = require("./_lib.js");

module.exports = async (req, res) => {
  res.setHeader("set-cookie", A.setCookie(A.COOKIE, "", 0));
  A.page(res, 200, "Signed out", "You are signed out of this site.", ["Sign in again", "/api/auth/login"]);
};
"""

SIGNIN_PRIVACY_JS = r"""// api/auth/privacy.js -- added by static_site_publish (vercel_signin). A public page saying what the sign-in keeps,
// for the identity provider's consent screen (Google asks for a privacy policy URL before an app can go to production).
const A = require("./_lib.js");

module.exports = async (req, res) => {
  A.page(res, 200, "Privacy",
    `This is an internal site for ${A.who()}. Signing in with your identity provider is used only to check that your ` +
    `verified email is allowed. The site keeps your email address in a signed, HttpOnly session cookie in your browser ` +
    `for up to ${A.CFG.hours} hours, and nothing else from your account: no profile, contacts or files, and nothing is ` +
    `shared or sold. If the site limits questions per day, it counts them against your email. Sign out at any time ` +
    `at /api/auth/logout. Questions: contact the team that runs this site.`, ["Open the site", "/"]);
};
"""


class StaticSitePublishComponent(dg.Component, dg.Model, dg.Resolvable):
    """Publish a folder of static files (e.g. html_dashboard's output) to S3, GCS, Azure $web, GitHub Pages, Netlify or a folder."""

    asset_name: str = Field(description="Name of the asset this component creates (one row per published file).")
    target: Literal["s3", "gcs", "azure_blob", "github_pages", "netlify", "vercel", "notion", "local"] = Field(
        description="Where to publish: s3, gcs, azure_blob, github_pages, netlify, vercel, notion (HTML converted to Notion "
                    "pages), or local (copy to dest_dir).")
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(default=None, description="Asset whose value is html_dashboard's {output_dir, files} or a folder path.")
    source_dir: Optional[str] = Field(default=None, description="Folder to publish when there is no upstream asset (or to override it).")
    only_changed: bool = Field(default=True, description="Publish only the files the upstream wrote this run (ignored by netlify and vercel, which deploy the whole folder).")
    prefix: str = Field(default="", description="Path inside the bucket / container / repo / folder, e.g. dashboards/stocks.")
    public_url: Optional[str] = Field(default=None, description="Where people open the page, shown in metadata (e.g. https://stocks.example.com/).")
    cache_control: Optional[str] = Field(default="max-age=300", description="Cache-Control for uploaded objects (s3, gcs, azure_blob).")
    dry_run: bool = Field(default=False, description="List what would be published without uploading anything.")
    # s3
    bucket: Optional[str] = Field(default=None, description="s3 / gcs: bucket name.")
    region: Optional[str] = Field(default=None, description="s3: AWS region (default: the SDK's).")
    cloudfront_distribution_id: Optional[str] = Field(default=None, description="s3: CloudFront distribution to invalidate after upload.")
    # azure
    container: str = Field(default="$web", description="azure_blob: container ($web serves the static website).")
    connection_string_env_var: str = Field(default="AZURE_STORAGE_CONNECTION_STRING", description="azure_blob: env var with the storage connection string.", json_schema_extra={"ui:widget": "env_var"})
    # github pages
    repo: Optional[str] = Field(default=None, description="github_pages: owner/name of the repository.")
    branch: str = Field(default="gh-pages", description="github_pages: branch Pages serves from.")
    github_token_env_var: str = Field(default="GITHUB_TOKEN", description="github_pages: env var with a token that can write contents.", json_schema_extra={"ui:widget": "env_var"})
    commit_message: str = Field(default="Update dashboard", description="github_pages: commit message.")
    create_repo: bool = Field(default=True, description="github_pages: create the repository (public, empty) when it doesn't exist yet; the token then needs permission to create repositories.")
    # netlify
    site_id: Optional[str] = Field(default=None, description="netlify: site ID (or name.netlify.app).")
    netlify_token_env_var: str = Field(default="NETLIFY_AUTH_TOKEN", description="netlify: env var with a personal access token.", json_schema_extra={"ui:widget": "env_var"})
    # vercel
    vercel_project: Optional[str] = Field(default=None, description="vercel: project name (created on first deploy if it doesn't exist).")
    vercel_team_id: Optional[str] = Field(default=None, description="vercel: team ID, when the project belongs to a team.")
    vercel_token_env_var: str = Field(default="VERCEL_TOKEN", description="vercel: env var with an access token.", json_schema_extra={"ui:widget": "env_var"})
    vercel_production: bool = Field(default=True, description="vercel: deploy to production (the project's domain); false makes a preview deployment.")
    vercel_env: Optional[Dict[str, str]] = Field(
        default=None,
        description="vercel: env vars to set on the project before deploying, as {NAME_ON_VERCEL: ENV_VAR_HERE}; each value is read "
                    "from this run's environment and stored encrypted for production and preview. Use it for a function's secrets, "
                    "e.g. a chat site's {DAGSTER_API_TOKEN: DAGSTER_CHAT_API_TOKEN}. Values never appear in YAML or the site files.")
    vercel_protection: Optional[Literal["all", "previews", "off"]] = Field(
        default=None,
        description="vercel: require Vercel login (your team) to open the site: 'all' deployments including production "
                    "(needs a plan that allows it), 'previews' only, or 'off'. Unset leaves the project's setting alone.")
    vercel_signin: Optional[VercelSignIn] = Field(
        default=None,
        description="vercel: sign-in on the site itself, open to people with an email at your company's domains (Google "
                    "Workspace or any OpenID Connect provider), on any Vercel plan. Adds middleware.js and api/auth/* to the "
                    "deployment and sets SIGNIN_CLIENT_ID, SIGNIN_CLIENT_SECRET and SIGNIN_SESSION_SECRET on the project from "
                    "the env vars it names. Register https://<project>.vercel.app/api/auth/callback as the OAuth redirect URI.")
    # notion
    notion_page_id: Optional[str] = Field(
        default=None,
        description="notion: the page that becomes the site's home page (its ID or URL). index.html replaces its content and "
                    "every other page becomes a child page under it. Share the page with your Notion integration first.")
    notion_token_env_var: str = Field(default="NOTION_API_KEY", description="notion: env var with the integration's secret.",
                                      json_schema_extra={"ui:widget": "env_var"})
    notion_page_map: Optional[Dict[str, str]] = Field(
        default=None,
        description="notion: {file path: page ID} from an earlier publish, so pages update in place. The asset fills this in "
                    "from its last materialization automatically; set it only to adopt pages made another way.")
    # local
    dest_dir: Optional[str] = Field(default=None, description="local: folder to copy into (e.g. a web server's docroot or a mounted share).")
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @model_validator(mode="before")
    @classmethod
    def _protection_off(cls, data):
        # YAML reads a bare `off` as false: treat it as "off" rather than failing.
        if isinstance(data, dict) and data.get("vercel_protection") is False:
            data = {**data, "vercel_protection": "off"}
        return data

    @model_validator(mode="after")
    def _check(self):
        if not (self.upstream_asset_key or self.source_dir):
            raise ValueError("set upstream_asset_key or source_dir")
        need = {"s3": "bucket", "gcs": "bucket", "github_pages": "repo", "netlify": "site_id", "vercel": "vercel_project", "notion": "notion_page_id", "local": "dest_dir"}.get(self.target)
        if need and not getattr(self, need):
            raise ValueError(f"target {self.target} needs {need}")
        if self.vercel_signin and self.target != "vercel":
            raise ValueError("vercel_signin works with target: vercel only")
        if self.vercel_signin and self.vercel_protection in ("all",):
            raise ValueError("vercel_signin and vercel_protection: all would ask for two logins; use vercel_protection: off or previews")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Static Site Publish", editable=True)

    def _key(self, rel: str) -> str:
        return "/".join(p for p in (self.prefix.strip("/"), rel) if p)

    def _env(self, name: str) -> str:
        value = os.environ.get(name)
        if not value:
            raise RuntimeError(f"target {self.target} needs env var {name}")
        return value

    # -- targets ---------------------------------------------------------------------------------------------
    def _s3(self, folder: str, files: List[str]) -> Dict[str, Any]:
        import boto3
        s3 = boto3.client("s3", region_name=self.region) if self.region else boto3.client("s3")
        for rel in files:
            extra = {"ContentType": content_type(rel)}
            if self.cache_control:
                extra["CacheControl"] = self.cache_control
            with open(os.path.join(folder, rel), "rb") as f:
                s3.put_object(Bucket=self.bucket, Key=self._key(rel), Body=f.read(), **extra)
        info: Dict[str, Any] = {}
        if self.cloudfront_distribution_id:
            import time
            cf = boto3.client("cloudfront")
            paths = ["/" + self._key(rel) for rel in files]
            r = cf.create_invalidation(DistributionId=self.cloudfront_distribution_id, InvalidationBatch={
                "Paths": {"Quantity": len(paths), "Items": paths}, "CallerReference": str(time.time())})
            info["invalidation_id"] = r.get("Invalidation", {}).get("Id")
        return info

    def _gcs(self, folder: str, files: List[str]) -> Dict[str, Any]:
        from google.cloud import storage
        bucket = storage.Client().bucket(self.bucket)
        for rel in files:
            blob = bucket.blob(self._key(rel))
            if self.cache_control:
                blob.cache_control = self.cache_control
            blob.upload_from_filename(os.path.join(folder, rel), content_type=content_type(rel))
        return {}

    def _azure(self, folder: str, files: List[str]) -> Dict[str, Any]:
        from azure.storage.blob import BlobServiceClient, ContentSettings
        client = BlobServiceClient.from_connection_string(self._env(self.connection_string_env_var)).get_container_client(self.container)
        for rel in files:
            with open(os.path.join(folder, rel), "rb") as f:
                client.upload_blob(self._key(rel), f.read(), overwrite=True, content_settings=ContentSettings(
                    content_type=content_type(rel), cache_control=self.cache_control))
        return {}

    def _github(self, folder: str, files: List[str]) -> Dict[str, Any]:
        """All files in ONE commit via the Git Data API (one tree, one commit, one Pages build), so a site with
        thousands of pages publishes in seconds instead of one commit per file."""
        headers = {"Authorization": f"Bearer {self._env(self.github_token_env_var)}", "Accept": "application/vnd.github+json",
                   "X-GitHub-Api-Version": "2022-11-28"}
        api = f"https://api.github.com/repos/{self.repo}"
        self._github_repo_ready(headers)

        def ok(r, what):
            if r.status_code not in (200, 201):
                raise RuntimeError(f"GitHub {what} failed: HTTP {r.status_code} {r.text[:300]}")
            return r.json()

        ref = _http("GET", f"{api}/git/ref/heads/{self.branch}", headers=headers)
        if ref.status_code != 200:
            # The Git Data API refuses an empty repository: start the branch with .nojekyll (serve files as-is).
            r = _http("PUT", f"{api}/contents/.nojekyll", headers=headers,
                      json={"message": "Start Pages branch", "branch": self.branch, "content": ""})
            ok(r, "creating the branch")
            ref = _http("GET", f"{api}/git/ref/heads/{self.branch}", headers=headers)
        parent = ok(ref, "reading the branch")["object"]["sha"]
        tree = ok(_http("GET", f"{api}/git/commits/{parent}", headers=headers), "reading the last commit")["tree"]["sha"]

        entries = []
        for rel in files:
            with open(os.path.join(folder, rel), "rb") as f:
                data = f.read()
            entry = {"path": self._key(rel), "mode": "100644", "type": "blob"}
            try:
                entry["content"] = data.decode("utf-8")
            except UnicodeDecodeError:
                blob = ok(_http("POST", f"{api}/git/blobs", headers=headers,
                                json={"content": base64.b64encode(data).decode("ascii"), "encoding": "base64"}), f"uploading {rel}")
                entry["sha"] = blob["sha"]
            entries.append(entry)
        for i in range(0, len(entries), 400):  # keep each request a few MB
            tree = ok(_http("POST", f"{api}/git/trees", headers=headers,
                            json={"base_tree": tree, "tree": entries[i:i + 400]}), "building the tree")["sha"]
        commit = ok(_http("POST", f"{api}/git/commits", headers=headers,
                          json={"message": self.commit_message, "tree": tree, "parents": [parent]}), "committing")["sha"]
        ok(_http("PATCH", f"{api}/git/refs/heads/{self.branch}", headers=headers, json={"sha": commit}), "moving the branch")
        return {"commits": [commit], "pages": self._github_pages_ready(headers)}

    def _github_repo_ready(self, headers: Dict[str, str]) -> None:
        """Create the repository when it's missing (create_repo). Empty, so the first upload starts `branch`."""
        if _http("GET", f"https://api.github.com/repos/{self.repo}", headers=headers).status_code != 404:
            return
        if not self.create_repo:
            raise RuntimeError(f"GitHub repository {self.repo} doesn't exist (create it, or set create_repo: true)")
        owner, name = self.repo.split("/", 1)
        me = _http("GET", "https://api.github.com/user", headers=headers)
        login = me.json().get("login", "") if me.status_code == 200 else ""
        url = "https://api.github.com/user/repos" if owner.lower() == login.lower() else f"https://api.github.com/orgs/{owner}/repos"
        r = _http("POST", url, headers=headers, json={"name": name, "private": False, "auto_init": False,
                                                      "description": f"Published by Dagster ({self.asset_name})"})
        if r.status_code not in (201, 422):  # 422: created meanwhile
            raise RuntimeError(f"Creating GitHub repository {self.repo} failed: HTTP {r.status_code} {r.text[:300]}")

    def _github_pages_ready(self, headers: Dict[str, str]) -> str:
        """Make sure Pages serves the branch, then ask for one build of the final state (a new repo's first
        automatic build can end 'errored'). Best effort: a token without Pages permission still publishes the files."""
        api = f"https://api.github.com/repos/{self.repo}/pages"
        status = "enabled"
        if _http("GET", api, headers=headers).status_code == 404:
            r = _http("POST", api, headers=headers, json={"source": {"branch": self.branch, "path": "/"}})
            if r.status_code not in (201, 409):
                return f"files published; enabling Pages failed (HTTP {r.status_code}) - turn it on in the repo's Settings > Pages"
            status = "enabled now"
        r = _http("POST", api + "/builds", headers=headers)
        return f"{status}; build requested" if r.status_code in (200, 201) else f"{status}; build request HTTP {r.status_code}"

    def _netlify(self, folder: str, files: List[str]) -> Dict[str, Any]:
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
            for rel in files:
                z.write(os.path.join(folder, rel), rel)
        r = _http("POST", f"https://api.netlify.com/api/v1/sites/{self.site_id}/deploys", data=buf.getvalue(),
                  headers={"Authorization": f"Bearer {self._env(self.netlify_token_env_var)}", "Content-Type": "application/zip"})
        if r.status_code not in (200, 201):
            raise RuntimeError(f"Netlify deploy failed: HTTP {r.status_code} {r.text[:300]}")
        d = r.json()
        return {"deploy_id": d.get("id"), "url": d.get("ssl_url") or d.get("url"), "deploy_url": d.get("deploy_ssl_url")}

    def _vercel_project_setup(self, headers: Dict[str, str], params: Optional[Dict[str, str]]) -> Dict[str, Any]:
        """Create the project if needed, then set env vars and protection, so the deployment that follows uses them."""
        api = "https://api.vercel.com"
        name = self.vercel_project
        if _http("GET", f"{api}/v9/projects/{name}", params=params, headers=headers).status_code == 404:
            r = _http("POST", f"{api}/v11/projects", params=params, headers=headers, json={"name": name, "framework": None})
            if r.status_code not in (200, 201, 409):
                raise RuntimeError(f"Vercel project create failed: HTTP {r.status_code} {r.text[:300]}")
        out: Dict[str, Any] = {}
        if self.vercel_env:
            q = dict(params or {}, upsert="true")
            for key, src in self.vercel_env.items():
                r = _http("POST", f"{api}/v10/projects/{name}/env", params=q, headers=headers,
                          json={"key": key, "value": self._env(src), "type": "encrypted", "target": ["production", "preview"]})
                if r.status_code not in (200, 201):
                    raise RuntimeError(f"Vercel env {key} failed: HTTP {r.status_code} {r.text[:300]}")
            out["env_set"] = sorted(self.vercel_env)
        if self.vercel_signin:
            q = dict(params or {}, upsert="true")
            sv = self.vercel_signin
            for key, src in (("SIGNIN_CLIENT_ID", sv.client_id_env_var), ("SIGNIN_CLIENT_SECRET", sv.client_secret_env_var),
                             ("SIGNIN_SESSION_SECRET", sv.session_secret_env_var)):
                value = self._env(src)
                if key == "SIGNIN_SESSION_SECRET" and len(value) < 32:
                    raise ValueError(f"{src} must be at least 32 characters (e.g. openssl rand -hex 32)")
                r = _http("POST", f"{api}/v10/projects/{name}/env", params=q, headers=headers,
                          json={"key": key, "value": value, "type": "encrypted", "target": ["production", "preview"]})
                if r.status_code not in (200, 201):
                    raise RuntimeError(f"Vercel env {key} failed: HTTP {r.status_code} {r.text[:300]}")
            out["signin"] = {"domains": sv.allowed_email_domains, "emails": len(sv.allowed_emails or []), "issuer": sv.issuer}
        if self.vercel_protection:
            if self.vercel_protection == "off":
                body = {"ssoProtection": None}
                kind = "off"
            else:
                kind = "all" if self.vercel_protection == "all" else "preview"
                body = {"ssoProtection": {"deploymentType": kind}}
            r = _http("PATCH", f"{api}/v9/projects/{name}", params=params, headers=headers, json=body)
            out["protection"] = kind if r.status_code == 200 else f"not set (HTTP {r.status_code}: {r.text[:160]})"
        return out

    def _signin_payload(self, folder: str, files: List[str]) -> Dict[str, bytes]:
        """vercel_signin: the files to add or replace in the deployment (middleware, auth functions, package.json, vercel.json)."""
        clash = [f for f in files if f in SIGNIN_FILES or f.startswith("api/auth/")]
        if clash:
            raise ValueError(f"vercel_signin adds {', '.join(SIGNIN_FILES)}; the site already has {', '.join(clash)}")
        extra = {k: v.encode("utf-8") for k, v in signin_files(self.vercel_signin.site_config()).items()}

        def read_json(rel):
            if rel not in files:
                return {}
            with open(os.path.join(folder, rel), "rb") as f:
                return json.loads(f.read().decode("utf-8") or "{}")
        pkg = read_json("package.json")
        pkg.setdefault("private", True)
        pkg.setdefault("dependencies", {})["@vercel/functions"] = pkg.get("dependencies", {}).get("@vercel/functions", "^2.2.0")
        extra["package.json"] = (json.dumps(pkg, indent=2) + "\n").encode("utf-8")
        vj = read_json("vercel.json")
        if vj.get("functions"):
            for fn in ("api/auth/login.js", "api/auth/callback.js", "api/auth/logout.js", "api/auth/privacy.js"):
                vj["functions"].setdefault(fn, {"maxDuration": 15})
            extra["vercel.json"] = (json.dumps(vj, indent=2) + "\n").encode("utf-8")
        return extra

    def _vercel(self, folder: str, files: List[str]) -> Dict[str, Any]:
        extra = self._signin_payload(folder, files) if self.vercel_signin else {}
        payload_files = []
        for rel in files:
            if rel in extra:
                continue
            with open(os.path.join(folder, rel), "rb") as f:
                payload_files.append({"file": rel, "data": base64.b64encode(f.read()).decode("ascii"), "encoding": "base64"})
        for rel, data in extra.items():
            payload_files.append({"file": rel, "data": base64.b64encode(data).decode("ascii"), "encoding": "base64"})
        body = {"name": self.vercel_project, "project": self.vercel_project, "files": payload_files,
                "projectSettings": {"framework": None}}
        if self.vercel_production:
            body["target"] = "production"
        params = {"teamId": self.vercel_team_id} if self.vercel_team_id else None
        headers = {"Authorization": f"Bearer {self._env(self.vercel_token_env_var)}"}
        setup = self._vercel_project_setup(headers, params) if (self.vercel_env or self.vercel_protection or self.vercel_signin) else {}
        r = _http("POST", "https://api.vercel.com/v13/deployments", params=params, json=body, headers=headers)
        if r.status_code not in (200, 201):
            raise RuntimeError(f"Vercel deploy failed: HTTP {r.status_code} {r.text[:300]}")
        d = r.json()
        url = d.get("url")
        return {"deploy_id": d.get("id"), "url": (f"https://{url}" if url and not url.startswith("http") else url),
                "production_url": f"https://{self.vercel_project}.vercel.app" if self.vercel_production else None, **setup}

    def _local(self, folder: str, files: List[str]) -> Dict[str, Any]:
        for rel in files:
            dest = os.path.join(self.dest_dir, *self._key(rel).split("/"))
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            shutil.copy2(os.path.join(folder, rel), dest)
        return {}

    def _notion(self, folder: str, files: List[str], page_map: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
        """index.html -> notion_page_id's content; other .html files -> child pages, found again by page_map (the
        last publish's) or by title, so links and comments on them survive a republish."""
        headers = _notion_headers(self._env(self.notion_token_env_var))
        root = _notion_id(self.notion_page_id)
        pages = [f for f in files if f.endswith(".html")]
        if not pages:
            raise ValueError("target notion converts HTML pages, and there are none to publish")
        if "index.html" not in pages:
            pages.insert(0, "index.html") if os.path.isfile(os.path.join(folder, "index.html")) else None

        def call(method, path, **kw):
            r = _http(method, f"{NOTION_BASE_URL}/{path}", headers=headers, **kw)
            if r.status_code == 429:
                import time
                time.sleep(float(r.headers.get("Retry-After", "1") if hasattr(r, "headers") else 1))
                r = _http(method, f"{NOTION_BASE_URL}/{path}", headers=headers, **kw)
            if r.status_code not in (200, 201):
                hint = " (share the page with your integration: ... menu > Connections)" if r.status_code == 404 else ""
                raise RuntimeError(f"Notion {method} {path} failed: HTTP {r.status_code} {r.text[:300]}{hint}")
            return r.json()

        def children(block_id):
            got, cursor = [], None
            while True:
                q = {"page_size": 100, **({"start_cursor": cursor} if cursor else {})}
                d = call("GET", f"blocks/{block_id}/children", params=q)
                got += d.get("results", [])
                if not d.get("has_more"):
                    return got
                cursor = d.get("next_cursor")

        parsed = {}
        for rel in pages:
            with open(os.path.join(folder, rel), encoding="utf-8", errors="replace") as f:
                html = f.read()
            parsed[rel] = html
        # 1. a page for every file, reusing the last publish's (or a same-titled child page) so URLs stay put
        existing = {b["id"].replace("-", ""): (b.get("child_page") or {}).get("title", "")
                    for b in children(root) if b.get("type") == "child_page"}
        by_title = {t: i for i, t in existing.items()}
        ids: Dict[str, str] = {"index.html": root}
        previous = dict(self.notion_page_map or {}, **(page_map or {}))
        titles = {rel: (html_to_notion(parsed[rel], lambda *a, **k: None)[0] or rel.rsplit("/", 1)[-1][:-5].replace("-", " ").title())
                  for rel in pages}
        created = []
        for rel in pages:
            if rel == "index.html":
                continue
            pid = (previous.get(rel) or "").replace("-", "")
            if pid not in existing:
                pid = by_title.get(titles[rel], "")
            if not pid:
                d = call("POST", "pages", json={"parent": {"page_id": root},
                                                "properties": {"title": {"title": _rich(titles[rel][:2000], {}, None)}}})
                pid = d["id"].replace("-", "")
                created.append(rel)
            ids[rel] = pid
        base = (self.public_url or "").rstrip("/") + "/" if self.public_url else ""

        def resolver(rel):
            here = os.path.dirname(rel)

            def resolve(href: str, asset: bool = False) -> Optional[str]:
                href = (href or "").strip()
                if not href or href.startswith(("#", "javascript:", "data:", "mailto:")):
                    return href if href.startswith("mailto:") else None
                if re.match(r"^https?://", href):
                    return href
                path = os.path.normpath(os.path.join(here, href.split("#")[0].split("?")[0])).replace("\\", "/").lstrip("./")
                if not asset:
                    for cand in (path, path.rstrip("/") + "/index.html", path + ".html", path + "index.html"):
                        if cand in ids:
                            return f"https://www.notion.so/{ids[cand]}"
                return base + path if base else None
            return resolve

        # 2. replace each page's content (child pages stay; everything else is rewritten)
        for rel in pages:
            title, blocks = html_to_notion(parsed[rel], resolver(rel))
            if _INTERACTIVE.search(parsed[rel]):
                note = "Charts, maps and other interactive parts are on the web version" + ("" if base else ".")
                rich = _rich(note, {}, None) + (_rich(": " + base + (rel if rel != "index.html" else ""), {}, base + (rel if rel != "index.html" else "")) if base else [])
                blocks.insert(0, {"object": "block", "type": "callout", "callout": {"rich_text": rich, "icon": {"type": "emoji", "emoji": "ℹ️"}}})
            pid = ids[rel]
            if rel != "index.html" or title:
                call("PATCH", f"pages/{pid}", json={"properties": {"title": {"title": _rich((title or titles[rel])[:2000], {}, None)}}})
            for b in children(pid):
                if b.get("type") not in ("child_page", "child_database"):
                    call("DELETE", f"blocks/{b['id']}")
            for i in range(0, len(blocks), 100):
                call("PATCH", f"blocks/{pid}/children", json={"children": blocks[i:i + 100]})
        return {"url": f"https://www.notion.so/{root}", "notion_pages": ids, "notion_created": created}

    def publish(self, upstream: Any = None, notion_page_map: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
        """Publish and return {target, files, url, ...}. Usable without Dagster."""
        folder, files = resolve_source(upstream, self.source_dir, self.only_changed and self.target not in ("netlify", "vercel"))
        if not files:
            raise ValueError(f"nothing to publish in {folder}")
        functions = [f for f in files if f.replace("\\", "/").startswith("api/") and f.endswith(".js")]
        if functions and self.target == "notion":
            raise ValueError(f"{functions} are serverless functions (e.g. a static_site chat page): an interactive page like that "
                             "can't run in Notion; publish it with target: vercel")
        if functions and self.target != "vercel":
            raise ValueError(f"{functions} are serverless functions (e.g. a static_site chat page's api/ask.js) that {self.target} "
                             "can't run; publish this site with target: vercel")
        info: Dict[str, Any] = {}
        if not self.dry_run and self.target == "notion":
            info = self._notion(folder, files, notion_page_map)
        elif not self.dry_run:
            info = {"s3": self._s3, "gcs": self._gcs, "azure_blob": self._azure, "github_pages": self._github,
                    "netlify": self._netlify, "vercel": self._vercel, "local": self._local}[self.target](folder, files)
        return {"target": self.target, "source_dir": folder, "files": [self._key(f) for f in files], "dry_run": self.dry_run,
                # Notion's page is the published site; public_url there is only the web version interactive parts link to
                "url": (info.get("url") or self.public_url) if self.target == "notion" else (self.public_url or info.get("url")),
                **{k: v for k, v in info.items() if k != "url"}}

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        ins = {"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))} if self.upstream_asset_key else {}

        @dg.asset(name=self.asset_name, ins=ins, group_name=self.group_name, kinds={self.target.replace("_", "")},
                  description=self.description or f"Static files published to {self.target}.")
        def _publish(context: dg.AssetExecutionContext, **kwargs):
            import pandas as pd
            previous = None
            if component.target == "notion":  # update the pages the last publish made instead of adding new ones
                ev = context.instance.get_latest_materialization_event(context.asset_key)
                meta_prev = ev.asset_materialization.metadata.get("notion_pages") if ev and ev.asset_materialization else None
                previous = meta_prev.value if meta_prev is not None else None
            result = component.publish(kwargs.get("upstream"), previous)
            meta = {"target": result["target"], "files": dg.MetadataValue.json(result["files"]), "dry_run": result["dry_run"]}
            if result.get("url"):
                meta["url"] = dg.MetadataValue.url(result["url"])
            if result.get("notion_pages"):
                meta["notion_pages"] = dg.MetadataValue.json(result["notion_pages"])
            for k in ("deploy_id", "invalidation_id"):
                if result.get(k):
                    meta[k] = result[k]
            context.add_output_metadata(meta)
            if result["dry_run"]:
                context.log.info(f"dry_run: would publish {result['files']} to {result['target']}")
            return pd.DataFrame([{"file": f, "target": result["target"], "published": not result["dry_run"],
                                  "url": result.get("url")} for f in result["files"]])

        return dg.Definitions(assets=[_publish])

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""
