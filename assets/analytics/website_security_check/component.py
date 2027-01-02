"""Website Security Check: look at your own websites from the outside, and list what an attacker would notice first.

It only looks: about a dozen ordinary page requests for each site. It never logs in, fills in a form, guesses a password
or tries to get in. Each finding keeps the day it was first seen, so a daily run can say what is new and what is fixed.
"""

import json
import re
import socket
import ssl
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urljoin, urlsplit

import dagster as dg
from pydantic import Field

# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization

COLUMNS = ["what_to_do", "site", "status", "severity", "finding", "what_it_means", "how_to_fix", "seen_at", "first_seen", "finding_id"]
_AGENT = {"User-Agent": "website-security-check (run by the owner of this site)"}
_ORDER = {"high": 0, "medium": 1, "low": 2}

# Path, how a real one starts or what it holds (many sites answer every address with their home page), and what it is.
_LEFT_OPEN: List[Tuple[str, str, str]] = [
    ("/.env", r"(?m)^\s*(export )?[A-Z][A-Z0-9_]*\s*=", "a settings file, which often holds passwords and keys"),
    ("/.git/HEAD", r"^(ref: refs/|[0-9a-f]{40}\s*$)", "the site's code history (Git)"),
    ("/.svn/entries", r"^\d+\s", "the site's code history (Subversion)"),
    ("/backup.sql", r"(?i)(create table|insert into|-- MySQL dump|PostgreSQL database dump)", "a copy of a database"),
    ("/phpinfo.php", r"(?i)<title>phpinfo\(\)", "a page with the server's full settings"),
    ("/server-status", r"(?i)Apache Server Status", "the web server's live list of visitors and pages"),
]


def _address(site: str) -> str:
    site = site.strip().rstrip("/")
    return site if re.match(r"https?://", site, re.I) else f"https://{site}"


def _finding(site: str, name: str, severity: str, finding: str, means: str, fix: str, where: str = "") -> Dict[str, Any]:
    return {"site": site, "severity": severity, "finding": finding, "what_it_means": means, "how_to_fix": fix, "seen_at": where or site, "finding_id": f"{site}|{name}"}


def _days_left(host: str, port: int, timeout: int) -> int:
    with socket.create_connection((host, port), timeout=timeout) as raw, ssl.create_default_context().wrap_socket(raw, server_hostname=host) as s:
        return int((ssl.cert_time_to_seconds(s.getpeercert()["notAfter"]) - datetime.now(timezone.utc).timestamp()) // 86400)


def about_headers(site: str, headers: Dict[str, str], *, secure: bool) -> List[Dict[str, Any]]:
    h = {k.lower(): v for k, v in headers.items()}
    policy = h.get("content-security-policy", "")
    out = []
    if secure and "strict-transport-security" not in h:
        out.append(_finding(site, "hsts", "medium", "Browsers aren't told to always use the secure address", "On a public network, someone could send a visitor to an unprotected copy of the site.", "Send the header Strict-Transport-Security: max-age=31536000."))
    if not policy:
        out.append(_finding(site, "csp", "medium", "There is no rule for which scripts may run", "If someone gets a script into a page, nothing stops it.", "Send a Content-Security-Policy header. Begin with Content-Security-Policy-Report-Only to see what it would block."))
    if "x-frame-options" not in h and "frame-ancestors" not in policy:
        out.append(_finding(site, "frames", "medium", "Other sites can show this one inside theirs", "A visitor can be tricked into clicking something here without seeing it.", "Send the header X-Frame-Options: SAMEORIGIN, or frame-ancestors in the Content-Security-Policy."))
    if h.get("x-content-type-options", "").lower() != "nosniff":
        out.append(_finding(site, "nosniff", "low", "Browsers may guess what kind of file they get", "An uploaded file could be run as a script.", "Send the header X-Content-Type-Options: nosniff."))
    if "referrer-policy" not in h:
        out.append(_finding(site, "referrer", "low", "There is no rule for what other sites learn about where a visitor came from", "Most browsers now send little by themselves. Older ones pass on full addresses.", "Send the header Referrer-Policy: strict-origin-when-cross-origin."))
    told = [f"{n}: {h[n]}" for n in ("server", "x-powered-by") if re.search(r"\d+\.\d", h.get(n, ""))]
    if told:
        out.append(_finding(site, "version", "low", f"The site says which software version it runs ({', '.join(told)})", "It tells an attacker which known weaknesses to try.", "Turn the version off in the web server's settings, and keep it up to date."))
    return out


def about_cookies(site: str, cookies: List[str], *, secure: bool) -> List[Dict[str, Any]]:
    out = []
    for name, sure, flag, severity, finding, means in (
        ("cookie-secure", secure, "secure", "medium", "can be sent over an unprotected connection", "Someone on the same network could read them, and take over a login."),
        ("cookie-httponly", True, "httponly", "low", "can be read by scripts", "A script that gets into the page can steal them. That is fine for ones the page's own scripts need."),
    ):
        those = sorted({c.split("=", 1)[0].strip() for c in cookies if flag not in [p.strip().lower() for p in c.split(";")[1:]]}) if sure else []
        if those:
            out.append(_finding(site, name, severity, f"Cookies {finding}: {', '.join(those[:5])}", means, f"Set these cookies with {'Secure' if flag == 'secure' else 'HttpOnly'}."))
    return out


def look_at(site: str, *, timeout: int = 15, warn_days: int = 21) -> List[Dict[str, Any]]:
    """What stands out on one site. Raises when the site can't be reached."""
    import requests

    address = _address(site)
    parts = urlsplit(address)
    host = parts.hostname or ""
    session = requests.Session()
    session.headers.update(_AGENT)
    found: List[Dict[str, Any]] = []
    try:
        page = session.get(address, timeout=timeout)
    except requests.exceptions.SSLError as e:
        why = "it has expired" if "expired" in str(e) else "it is for another name" if "match" in str(e).lower() else "browsers don't trust it"
        return [_finding(site, "certificate", "high", f"The site's certificate isn't right: {why}", "Visitors get a warning, and can't tell this site from a fake one.", "Renew the certificate, or have your host do it by itself. The other checks run once it is right.")]
    if page.status_code >= 500:
        raise RuntimeError(f"it answers with an error ({page.status_code})")
    secure = page.url.lower().startswith("https://")
    if secure and parts.scheme.lower() == "https":
        left = _days_left(host, parts.port or 443, timeout)
        if left <= warn_days:
            found.append(_finding(site, "certificate-ends", "high" if left <= 7 else "medium", f"The site's certificate runs out in {warn_days if left > 7 else 7} days or less", "After that, visitors get a warning.", "Renew it, or have your host do it by itself."))
        if parts.port in (None, 443):
            try:
                plain = session.get(f"http://{host}/", timeout=timeout)
                if not plain.url.lower().startswith("https://"):
                    found.append(_finding(site, "http", "high", "The site also works without protection", "What visitors read and type can be seen and changed on the way.", "Send every http:// address on to https://.", f"http://{host}/"))
            except requests.exceptions.RequestException:
                pass  # nothing listens there, which is fine
    elif not secure:
        found.append(_finding(site, "http", "high", "The site works without protection", "What visitors read and type can be seen and changed on the way.", "Get a certificate (most hosts give one for free), and send every http:// address on to https://."))
    found += about_headers(site, dict(page.headers), secure=secure)
    raw = getattr(getattr(page, "raw", None), "headers", None)
    cookies = raw.getlist("Set-Cookie") if hasattr(raw, "getlist") else [page.headers["Set-Cookie"]] if "Set-Cookie" in page.headers else []
    found += about_cookies(site, cookies, secure=secure)
    if secure:
        unprotected = re.findall(r"""<(?:script|iframe)[^>]+src=["\'](http://[^"\']+)""", page.text[:1_000_000], re.I)
        if unprotected:
            found.append(_finding(site, "mixed", "medium", "The page loads scripts over an unprotected connection", "Someone in between could change what they do.", "Use https:// in the addresses of scripts and frames.", unprotected[0][:200]))
    asked = session.get(address, timeout=timeout, headers={"Origin": "https://not-this-site.example"})
    if asked.headers.get("Access-Control-Allow-Origin") == "https://not-this-site.example" and asked.headers.get("Access-Control-Allow-Credentials", "").lower() == "true":
        found.append(_finding(site, "cors", "high", "Any other site can read this one as a signed-in visitor", "A page your visitor opens elsewhere could read their data here.", "Only name sites you trust in Access-Control-Allow-Origin."))
    for path, looks_like, what in _LEFT_OPEN:
        where = urljoin(f"{parts.scheme}://{parts.netloc}", path)
        try:
            answer = session.get(where, timeout=timeout, allow_redirects=False, stream=True)
            start = next(answer.iter_content(4096), b"") if answer.status_code == 200 else b""
            answer.close()
        except requests.exceptions.RequestException:
            continue
        if start and re.search(looks_like, start.decode("utf-8", "replace")):
            # Only that it is there. What is in it is never kept.
            found.append(_finding(site, f"open{path}", "high", f"Anyone can open {what}", "This is one of the first things attackers look for.", "Take the file off the site or block its address. If it held passwords or keys, replace those: someone may have them already.", where))
    return found


def what_to_do(row: Dict[str, Any]) -> str:
    if row["status"] == "still there":
        return "Fix this first" if row["severity"] == "high" else "Can wait"
    return {"new": "New since last time", "fixed": "Fixed"}.get(row["status"], "Couldn't look")


def compare(now: List[Dict[str, Any]], before: Dict[str, Dict[str, Any]], unreached: List[str], today: str) -> Tuple[List[Dict[str, Any]], Dict[str, Dict[str, Any]]]:
    """(rows, what to remember). A site that couldn't be reached keeps its findings: not seeing one isn't the same as fixed."""
    rows, keep = [], {}
    for f in now:
        old = before.get(f["finding_id"])
        row = {**f, "status": "still there" if old else "new", "first_seen": old["first_seen"] if old else today}
        rows.append(row)
        keep[f["finding_id"]] = row
    for key, old in before.items():
        if key in keep:
            continue
        if old["site"] in unreached:
            keep[key] = old
            rows.append({**old, "status": "couldn't look"})
        else:
            rows.append({**old, "status": "fixed"})
    order = {"new": 0, "still there": 1, "couldn't look": 2, "fixed": 3}
    return sorted(rows, key=lambda r: (order[r["status"]], _ORDER[r["severity"]], r["finding_id"])), keep


class WebsiteSecurityCheckComponent(dg.Component, dg.Model, dg.Resolvable):
    """Look at your own websites from the outside, and list what an attacker would notice first. Only looks, never tries to get in."""

    asset_name: str = Field(description="Asset key, with / between its parts.")
    sites: List[str] = Field(description="Your websites, such as www.example.com. Only ones you own, or are allowed to check.")
    i_may_check_these: bool = Field(default=False, description="Confirm that the sites are yours, or that their owner lets you check them. It doesn't run without this.")
    certificate_warning_days: int = Field(default=21, description="Say so when a site's certificate runs out within this many days.")
    timeout_seconds: int = Field(default=15, description="How long to wait for a page.")
    group_name: Optional[str] = Field(default=None, description="Asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (no data passed at runtime).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners: team names (team:analytics) or email addresses.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Key-value tags applied to the asset in the Dagster catalog.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("sites", "deps", "owners"), tags=("asset_tags",), strs=())

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Check Your Website's Security", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        key = dg.AssetKey.from_user_string(self.asset_name)

        @dg.asset(
            key=key, group_name=self.group_name, description=self.description or f"What stands out on {', '.join(self.sites)} from the outside.",
            deps=[dg.AssetKey.from_user_string(d) for d in self.deps or []], owners=self.owners, tags=self.asset_tags, kinds={"security", "python"},
        )
        def _check(context: dg.AssetExecutionContext):
            import pandas as pd

            if not self.i_may_check_these:
                raise dg.Failure("Confirm that these websites are yours first (i_may_check_these).", allow_retries=False)
            last = context.instance.get_latest_materialization_event(key)
            kept = last.asset_materialization.metadata.get("open_findings") if last and last.asset_materialization else None
            before = getattr(kept, "data", None) or {}
            found, problems = [], {}
            for site in dict.fromkeys(self.sites):
                try:
                    found += look_at(site, timeout=self.timeout_seconds, warn_days=self.certificate_warning_days)
                except Exception as e:  # noqa: BLE001 -- one site that is down doesn't stop the others
                    problems[site] = str(e)[:300]
                    context.log.warning("%s couldn't be checked: %s", site, problems[site])
            if len(problems) == len(set(self.sites)):
                raise dg.Failure("None of the websites could be reached. " + " ".join(f"{s}: {why}." for s, why in problems.items()))
            before = {k: v for k, v in before.items() if v["site"] in self.sites}
            rows, keep = compare(found, before, list(problems), datetime.now(timezone.utc).date().isoformat())
            frame = pd.DataFrame([{**r, "what_to_do": what_to_do(r)} for r in rows], columns=COLUMNS)
            context.add_output_metadata({
                "dagster/row_count": len(frame), "open_findings": dg.MetadataValue.json(keep),
                **{f"{k}_findings": sum(r["status"] == k for r in rows) for k in ("new", "fixed")},
                "serious_findings": sum(r["severity"] == "high" and r["status"] != "fixed" for r in rows),
                **({"not_reached": dg.MetadataValue.json(problems)} if problems else {}),
                "preview": dg.MetadataValue.md(frame[["site", "status", "severity", "finding"]].head(25).to_markdown(index=False) if len(frame) else "Nothing stood out."),
            })
            return frame

        return dg.Definitions(assets=[_check])

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""
