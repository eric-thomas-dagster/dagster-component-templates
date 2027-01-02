"""asset_check_monitor_site: a monitoring site for the asset checks of a Dagster+ deployment, built around what
enhanced_data_quality_checks records (thresholds, observed values, history, blocking vs warning outcomes).

The asset writes a folder (index.html + server-side functions) that static_site_publish deploys to any host that runs
functions (vercel, netlify, cloudflare_pages, aws_lambda, azure_static_web_apps, cloud_run):

  /                       Overview: checks, passing vs failing vs warning, blocking failures, pass rate, evaluations per day.
  /#/checks               Every check with its asset, type, severity, blocking flag, last outcome, history and observed value.
  /#/check/<asset>::<n>   One check: the latest evaluation's thresholds and observed value, its trend against those thresholds,
                          every evaluation in the window (outcome, severity, value, run), all recorded metadata, and Run now.

The page reads live data on open through its own functions (api/state.js, api/check.js), which query the Dagster+ GraphQL API
with a token from the host's env var (token_env_var). Run now (api/run.js) executes just that check through the same API.
No token is written into the files, and none reaches the browser. Deploy it behind Vercel protection (vercel_protection: all) or a company sign-in (static_site_publish vercel_signin), or on
another host with static_site_publish's protection (company sign-in, password, Cloudflare Access, Entra sign-in, IAP).
"""
import json
import os
import re
# A setup placeholder such as __ASK_DAGSTER_GRAPHQL_URL__ (left by the DCC agent, listed in SETUP_TODO.md)
# passes load-time format checks so the project loads; the real value is needed before the asset runs. Validators
# search for it (not fullmatch): it may sit inside a larger value, e.g. __ASK_DAGSTER_UI_URL__/graphql.
_ASK_TOKEN = re.compile(r"__ASK_[A-Za-z0-9_]+__")
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
from pydantic import Field, model_validator


SNAPSHOT_MAX_BYTES = 20 * 1024 * 1024
ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def folder_snapshot(folder: str) -> Optional[Dict[str, str]]:
    """Every file under folder as {relative path: base64}, so the asset value carries the site itself (Dagster+ Serverless
    runs start in a fresh container, so a later static_site_publish run can't rely on the folder). None past 20 MB."""
    import base64 as _b64
    out, total = {}, 0
    for root, _, names in os.walk(folder):
        for n in names:
            p = os.path.join(root, n)
            total += os.path.getsize(p)
            if total > SNAPSHOT_MAX_BYTES:
                return None
            with open(p, "rb") as f:
                out[os.path.relpath(p, folder).replace("\\", "/")] = _b64.b64encode(f.read()).decode("ascii")
    return out


class CheckSelection(dg.Model):
    """Which checks the site shows. A check matches when its asset passes every asset filter you set and its name matches
    name_patterns (if set). With nothing set, every asset check in the deployment is shown."""
    groups: Optional[List[str]] = Field(default=None, description="Groups of the checked assets, e.g. [ingestion, marts].")
    kinds: Optional[List[str]] = Field(default=None, description="Kinds of the checked assets (any of).")
    key_prefixes: Optional[List[str]] = Field(default=None, description="Asset key prefixes (any of), e.g. [marts].")
    keys: Optional[List[str]] = Field(default=None, description="Exact asset keys whose checks to show.")
    tags: Optional[Dict[str, str]] = Field(default=None, description="Asset tags that must all match (empty value: any value).")
    name_patterns: Optional[List[str]] = Field(default=None, description="Regexes; a check is shown if its name matches any, "
                                               "e.g. ['_row_count$', '_null_check$'].")
    exclude_checks: Optional[List[str]] = Field(default=None, description="Checks never to show, as <asset key>:<check name>.")


class VendorConfig(dg.Model):
    """Copy enhanced_data_quality_checks (and cron_schedule, for a scheduled check) into the repo's components package on the
    same branch when they aren't there yet, and add their re-exports, so the defs.yaml loads."""
    components_path: str = Field(description="Repo path of the components package, e.g. projects/acme/src/acme/components.")
    module: str = Field(description="Its Python module, e.g. acme.components. defs.yaml then uses type: <module>.<Class>.")


class NewCheckConfig(dg.Model):
    """The New check tab: a wizard (kind, target, configure, schedule, review) that writes a defs.yaml for one
    enhanced_data_quality_checks check and opens a pull request. Off unless set."""
    repo: str = Field(description="GitHub repository to open pull requests on, as owner/name.")
    base_branch: str = Field(default="main", description="Branch the pull request targets.")
    defs_path: str = Field(description="Repo path of the defs folder; each check goes in <defs_path>/<check name>/defs.yaml.")
    github_token_env_var: str = Field(default="GITHUB_TOKEN", description="Env var on the host with a GitHub token (contents + pull "
                                      "requests write on repo). Read by the function only.")
    branch_prefix: str = Field(default="new-check/", description="Prefix of the branches it creates.")
    registry_url: str = Field(default="https://raw.githubusercontent.com/eric-thomas-dagster/dagster-component-templates/main",
                              description="Community component registry (manifest.json + component folders).")
    vendor: Optional[VendorConfig] = Field(default=None, description="Vendor the check component into the repo. Without it, defs.yaml "
                                           "uses dagster_community_components.EnhancedDataQualityChecks (the pip package).")
    database_resource_key: Optional[str] = Field(default=None, description="Offered as the default resource for checks that query a "
                                                 "table instead of loading the asset (e.g. duckdb, snowflake).")
    checks: Optional[List[str]] = Field(default=None, description="Check types the wizard offers (default: all). Each is a wizard id "
                                        "(row_count, not_null, unique, range, accepted_values, pattern, custom_sql, ...) or an "
                                        "enhanced_data_quality_checks list name (null_check, range_check, ...), which offers every "
                                        "wizard type built on it. See the README for the list.")
    connections: Optional[List[str]] = Field(default=None, description="New-connection types the wizard can add for checks that "
                                             "query a table: postgres, duckdb, snowflake (default: all). [] adds none, so checks use only the "
                                             "code location's own resources.")


class ExpectedBand(dg.Model):
    """How the expected band is drawn: the mean of the previous `window` values plus or minus `sigmas` standard deviations."""
    window: int = Field(default=10, description="Values before each one that its band is computed from.")
    sigmas: float = Field(default=3.0, description="Width of the band, in standard deviations (at least 1% of the mean).")
    min_points: int = Field(default=4, description="Values needed before a band is drawn.")


class FlakyConfig(dg.Model):
    """The Flaky tab: checks ranked by how often they flip between pass and fail over their history."""
    min_flips: int = Field(default=2, description="Flips (pass to fail or back) a check needs to be listed.")
    warnings_pass: bool = Field(default=False, description="Count a WARN outcome as a pass (default: as a fail).")


class IncidentsConfig(dg.Model):
    """The Incidents tab: failed evaluations grouped into incidents, with how long each lasted and what re-ran it."""
    gap_minutes: int = Field(default=30, description="Failures of different checks within this many minutes of each other are "
                             "one incident. Consecutive failures of one check are always one incident, until it passes.")
    include_warnings: bool = Field(default=False, description="Treat WARN outcomes as failures too.")


class NotifyChannel(dg.Model):
    """A place Notify me can send alerts: one or more of slack / teams / email, in failure_alert_sensor's shape (env var names only)."""
    label: str = Field(description="What people pick, e.g. '#data-alerts' or 'Email me'.")
    slack: Optional[Dict[str, Any]] = Field(default=None, description="failure_alert_sensor slack block, e.g. {webhook_url_env_var: SLACK_ALERTS_WEBHOOK_URL}.")
    teams: Optional[Dict[str, Any]] = Field(default=None, description="failure_alert_sensor teams block, e.g. {webhook_url_env_var: TEAMS_WEBHOOK_URL}.")
    email: Optional[Dict[str, Any]] = Field(default=None, description="failure_alert_sensor email block (from_addr, provider, ...). With ask_email, to is the address the person types.")
    ask_email: bool = Field(default=False, description="Ask the person for their email address and send there (needs an email block).")


class SubscriptionsConfig(dg.Model):
    """Notify me: a button on each check page that opens a pull request adding a failure_alert_sensor for it. Off unless set."""
    repo: str = Field(description="GitHub repository to open pull requests on, as owner/name.")
    base_branch: str = Field(default="main", description="Branch the pull request targets.")
    defs_path: str = Field(description="Repo path of the defs folder; each subscription goes in <defs_path>/<folder>/defs.yaml.")
    github_token_env_var: str = Field(default="GITHUB_TOKEN", description="Env var on the host with a GitHub token (contents + pull requests write on repo). Read by the function only.")
    branch_prefix: str = Field(default="notify/", description="Prefix of the branches it creates.")
    folder_prefix: str = Field(default="notify_", description="Prefix of each subscription's folder (and sensor name).")
    component_type: str = Field(default="dagster_community_components.FailureAlertSensorComponent", description="type: written in defs.yaml (e.g. your vendored copy, my_project.components.FailureAlertSensorComponent).")
    channels: Dict[str, NotifyChannel] = Field(description="Where alerts can go, by id, e.g. {data_alerts: {label: '#data-alerts', slack: {webhook_url_env_var: SLACK_ALERTS_WEBHOOK_URL}}}.")
    notify_on_recovery: bool = Field(default=True, description="Whether 'Also tell me when it recovers' starts checked.")
    allowed_email_domains: Optional[List[str]] = Field(default=None, description="With ask_email: only addresses at these domains, e.g. [acme.com].")


SECRET_KEYS = re.compile(r"(^|_)(url|token|password|secret|key|webhook)$", re.I)


def check_subscriptions(sc: "SubscriptionsConfig") -> None:
    if not re.match(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$", sc.repo) and not _ASK_TOKEN.search(sc.repo):
        raise ValueError(f"subscriptions.repo must be owner/name, got {sc.repo!r}")
    if not ENV_NAME.match(sc.github_token_env_var):
        raise ValueError("subscriptions.github_token_env_var must name an environment variable, not hold a token")
    if not sc.channels:
        raise ValueError("subscriptions.channels: add at least one channel")
    for cid, ch in sc.channels.items():
        if not re.match(r"^[A-Za-z0-9_-]+$", cid):
            raise ValueError(f"subscriptions.channels: id {cid!r} may use letters, digits, _ and - only")
        if not (ch.slack or ch.teams or ch.email):
            raise ValueError(f"subscriptions.channels.{cid}: set slack, teams and / or email")
        if ch.ask_email and not ch.email:
            raise ValueError(f"subscriptions.channels.{cid}: ask_email needs an email block (from_addr, provider)")
        if ch.email and not ch.ask_email and not ch.email.get("to"):
            raise ValueError(f"subscriptions.channels.{cid}: email needs to (or ask_email: true)")
        for kind in ("slack", "teams", "email"):
            for k, v in (getattr(ch, kind) or {}).items():
                if k.endswith("_env_var"):
                    if not (isinstance(v, str) and ENV_NAME.match(v)):
                        raise ValueError(f"subscriptions.channels.{cid}.{kind}.{k} must name an environment variable")
                elif SECRET_KEYS.search(k):
                    raise ValueError(f"subscriptions.channels.{cid}.{kind}.{k}: secrets go in env vars; use {k}_env_var")


class NavLink(dg.Model):
    label: str = Field(description="Link text.")
    href: str = Field(description="URL, e.g. the ingestion monitor site.")


# BEGIN connection helper (inlined per component; keep copies identical, see tests/test_connection_helper.py)
def _use_connection(component, context, settings, required=(), service=None, key="resource_key"):
    """Fill the settings a step leaves empty from the connection its `resource_key` (or the setting in `key`) names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value. `service` is what a service login
    has to be for. A step that practises until told otherwise (demo_mode) stops doing so."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    chosen = getattr(component, key)

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {chosen!r} reads {match.group(1)}, which isn't set.")
        return value

    if chosen:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        # Read once per load of the project, and kept on that load: with hundreds of steps this is most of the loading time.
        tree = getattr(context, "component_tree", None)
        kept = getattr(tree, "_library_connections", None)
        if kept is None or kept[0] != root:
            kept = (root, [])
            for path in sorted(root.rglob("*.yaml")):
                if path.name not in ("defs.yaml", "component.yaml"):
                    continue
                text = path.read_text(encoding="utf-8")
                if "ResourceComponent" not in text:
                    continue
                for doc in yaml.safe_load_all(text):
                    if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                        continue
                    attributes = doc.get("attributes") or {}
                    name = attributes.get("resource_key")
                    if not name:  # left out: the connection goes by its component's default name
                        module, _, cls = doc["type"].rpartition(".")
                        try:
                            name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                        except (ImportError, AttributeError, KeyError, ValueError):
                            continue
                    kept[1].append((name, attributes))
            try:
                object.__setattr__(tree, "_library_connections", kept)
            except (AttributeError, TypeError):
                pass  # no such object here (a test, another Dagster version): the next step reads them again
        found = next((a for n, a in reversed(kept[1]) if n == chosen), None)
        others = [str(n) for n, _ in kept[1]]
        if found is None:
            raise ValueError(
                f"{key}={chosen!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        if service and found.get("service") != service:
            raise ValueError(f"The connection {chosen!r} is for {found.get('service') or 'something else'}. This step needs one for {service}.")
        updates = {}
        if "demo_mode" in type(component).model_fields and "demo_mode" not in component.model_fields_set:
            updates["demo_mode"] = False
        for mine, theirs in settings.items():
            now, field = getattr(component, mine), type(component).model_fields[mine]
            value = found.get(theirs.lstrip("$"))
            if value in (None, "") or not (now in (None, "") or now == field.default):
                continue
            if theirs.startswith("$"):
                value = os.environ.get(value)
                if value and "Dict" in str(field.annotation):
                    value = json.loads(value)
            elif isinstance(value, str):
                value = re.sub(r"\{\{\s*env(?:\.|\(['\"])(\w+)(?:['\"]\))?\s*\}\}", _env, value)
            if value is not None:
                updates[mine] = value
        component = component.model_copy(update=updates)
    missing = [name for name in required if getattr(component, name) in (None, "")]
    if missing:
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or {key} to a connection that has it.")
    return component
# END connection helper


# BEGIN brand files (inlined per component; keep copies identical, see tests/test_branding.py)
def _brand_context(component, context):
    """Where this step's branding is read: a branding that follows a Git repository keeps the newest copy it fetched, settings and
    files, in the project's `.local_defs_state` folder. Without one it is the copy in the project, as for every other branding."""
    import re
    from pathlib import Path
    from types import SimpleNamespace

    if not component.branding_key:
        return context
    here = Path(context.path)
    kept = Path(".local_defs_state") / re.sub(r"[^A-Za-z0-9._-]", "__", f"Branding_{component.branding_key}")
    for root in (here, *here.parents):
        try:
            name = (root / kept / "state").read_text(encoding="utf-8").strip()
        except OSError:
            continue
        at = root / kept / "copies" / name / "defs" / "branding"
        if name and (at / "defs.yaml").is_file():
            return SimpleNamespace(path=at, also=context.path)
        break
    return context


def _project_file(path, context):
    """A file named in the settings: as it is, or looked up from this component's folder upwards (so `branding/logo.png` is the
    one in the project's defs folder, wherever the project runs)."""
    import os
    from pathlib import Path

    if not path or "://" in str(path):
        return path
    full = Path(os.path.expanduser(str(path)))
    if full.is_absolute() or full.exists():
        return str(full.absolute())
    places = [p for at in (context.path, getattr(context, "also", None)) if at for p in (Path(at), *Path(at).parents)]
    return next((str(p / full) for p in places if (p / full).is_file()), str(path))
# END brand files


# BEGIN brand settings (inlined per component; keep copies identical, see tests/test_branding.py)
def _settle_brand(own, branded, context):
    """The component with its look settled. Its own logo, whichever way it is given, goes before the one from the branding. Files are
    found wherever the project runs; a logo from the branding that isn't there is left out, so it costs nobody their page or email."""
    import logging
    import os

    update = {"logo_path": _project_file(branded.logo_path, context)}
    if own.logo_path and not own.logo_url:
        update["logo_url"] = None
    elif branded.logo_url:
        update["logo_path"] = None
    elif not own.logo_path and update["logo_path"] and not os.path.isfile(update["logo_path"]):
        logging.getLogger(__name__).warning("The logo %s of the branding %r isn't there; going on without it.", update["logo_path"], own.branding_key)
        update["logo_path"] = None
    fields = type(own).model_fields
    if getattr(branded, "font_files", None):
        update["font_files"] = [_project_file(path, context) for path in branded.font_files]
    if own.branding_key and "chart_colors" in fields and not branded.chart_colors and branded.accent != fields["accent"].default:
        update["chart_colors"] = [branded.accent]  # the other colors are made from it
    return branded.model_copy(update=update)


def _logo_data_url(path):
    """A picture file as an address that travels inside the page, so nothing has to be online."""
    import base64
    import mimetypes
    import os

    if not path:
        return None
    if not os.path.isfile(path):
        raise ValueError(f"The logo {path!r} isn't there.")
    kind = mimetypes.guess_type(path)[0] or ""
    if not kind.startswith("image/"):
        raise ValueError(f"The logo {path!r} isn't a picture.")
    with open(path, "rb") as f:
        return f"data:{kind};base64,{base64.b64encode(f.read()).decode()}"
# END brand settings


# BEGIN brand colors (inlined per component; keep copies identical, see tests/test_branding.py)
def _hex6(value):
    """'#d43' / 'd44333' -> '#dd4433'-style six digits; None for anything else."""
    text = str(value or "").strip().lstrip("#").lower()
    if len(text) == 3:
        text = "".join(c * 2 for c in text)
    return "#" + text if len(text) == 6 and not text.strip("0123456789abcdef") else None


def _linear(color):
    parts = [int(color[i:i + 2], 16) / 255 for i in (1, 3, 5)]
    return [p / 12.92 if p <= 0.04045 else ((p + 0.055) / 1.055) ** 2.4 for p in parts]


def _contrast(a, b):
    lums = sorted(0.2126 * r + 0.7152 * g + 0.0722 * b_ for r, g, b_ in (_linear(a), _linear(b)))
    return (lums[1] + 0.05) / (lums[0] + 0.05)


def _mix(a, b, share):
    """`share` of color a over color b."""
    return "#" + "".join(f"{round(int(a[i:i + 2], 16) * share + int(b[i:i + 2], 16) * (1 - share)):02x}" for i in (1, 3, 5))


def _text_on(fill):
    return "#ffffff" if _contrast("#ffffff", fill) >= 3 else "#0b0b0b"


def _readable(color, ground="#ffffff"):
    """The color as text on that ground: darkened (or lightened, on a dark one) until it is easy to read."""
    share, toward = 1.0, "#000000" if _contrast(ground, "#000000") > _contrast(ground, "#ffffff") else "#ffffff"
    while _contrast(_mix(color, toward, share), ground) < 4.5 and share > 0:
        share -= 0.05
    return _mix(color, toward, max(share, 0))


def _accent_words(accent, ground="#ffffff"):
    """The accent color for links and other words on that ground: as it is where it can be read, else a darker or lighter one."""
    color = _hex6(accent)
    return accent if not color or _contrast(color, ground) >= 2.7 else _readable(color, ground)


def _on_accent(accent):
    """The color of words on a button or band in the accent color."""
    color = _hex6(accent)
    return _text_on(color) if color else "#ffffff"
# END brand colors


# BEGIN brand fonts (inlined per component; keep copies identical, see tests/test_branding.py)
def _font_facts(path):
    """(names, weight, italic, any weight) a font file says about itself. One that can't be read goes by its file name."""
    import os
    import struct

    file = os.path.basename(path).lower()
    try:
        with open(path, "rb") as f:
            data = f.read()
        tables = {data[i:i + 4]: struct.unpack(">I", data[i + 8:i + 12])[0] for i in range(12, 12 + 16 * struct.unpack(">H", data[4:6])[0], 16)}
        at, os2 = tables[b"name"], tables[b"OS/2"]
        count, strings = struct.unpack(">HH", data[at + 2:at + 6])
        names = []
        for i in range(count):
            system, _, _, kind, size, start = struct.unpack(">6H", data[at + 6 + 12 * i:at + 18 + 12 * i])
            if kind in (1, 16):
                names.append(data[at + strings + start:at + strings + start + size].decode("latin-1" if system == 1 else "utf-16-be", "ignore"))
        return names, struct.unpack(">H", data[os2 + 4:os2 + 6])[0], bool(struct.unpack(">H", data[os2 + 62:os2 + 64])[0] & 1), b"fvar" in tables
    except (OSError, KeyError, struct.error):
        return [], 700 if "bold" in file else 400, "italic" in file or "oblique" in file, False


def _brand_fonts(family, files):
    """The files that are this font's own, as (path, weight, italic, any weight)."""
    import logging
    import os

    def plain(name):
        return "".join(c for c in str(name or "").lower() if c.isalnum())

    wanted, found = plain(str(family or "").split(",")[0]), []
    for path in files or []:
        if not os.path.isfile(path):
            logging.getLogger(__name__).warning("The font file %s isn't there; going on without it.", path)
            continue
        names, *facts = _font_facts(path)
        if any(plain(n).startswith(wanted) for n in (os.path.basename(path), *names)):
            found.append((path, *facts))
        else:
            logging.getLogger(__name__).warning("The font file %s is for %s, not for %s, so it isn't used.", path, names[0] if names else "another font", family)
    return found


def _font_stack(family):
    """'DejaVu Serif' -> "DejaVu Serif, serif": a reader who doesn't have the font gets one of the same kind."""
    import re

    names = [n.strip() for n in str(family or "").split(",") if n.strip()]
    if not names:
        return None
    generic = ("serif", "sans-serif", "monospace", "cursive", "fantasy", "system-ui", "inherit")
    if names[-1].lower() not in generic and "(" not in names[-1]:
        first = names[0].lower()
        names.append("monospace" if re.search("mono|courier|code|consol", first) else "serif" if "sans" not in first and re.search(
            "serif|times|georgia|garamond|palatino|baskerville|playfair|merriweather|lora|cambria|didot|bodoni|caslon|slab", first) else "sans-serif")
    return ", ".join(n if re.fullmatch(r"[A-Za-z-]+( [A-Za-z-]+)*", n) or n[0] in "'\"" or "(" in n else "'" + n + "'" for n in names)


def _font_face(family, files):
    """Styles that carry the font's own files, so visitors see it without having it."""
    import base64
    import os

    name = str(family or "").split(",")[0].strip().strip("'\"")
    kinds = {".woff2": "woff2", ".woff": "woff", ".otf": "otf"}
    out = []
    for path, weight, italic, any_weight in _brand_fonts(family, files) if name else []:
        kind = kinds.get(os.path.splitext(path)[1].lower(), "ttf")
        with open(path, "rb") as f:
            data = base64.b64encode(f.read()).decode()
        out.append(f"@font-face{{font-family:'{name}';font-weight:{'100 900' if any_weight else weight};font-style:{'italic' if italic else 'normal'};"
                   f"font-display:swap;src:url(data:font/{kind};base64,{data})}}")
    return "\n".join(out)
# END brand fonts


class AssetCheckMonitorSiteComponent(dg.Component, dg.Model, dg.Resolvable):
    """Asset check monitoring site for a Dagster+ deployment: overview, every check with its status, severity and blocking flag,
    a page per check with its thresholds, observed values and history, and a Run now button. Built around
    enhanced_data_quality_checks' metadata. Live data through its own server-side functions; the token stays in the host's env."""

    asset_name: str = Field(description="Name of the asset that writes the site folder.")
    output_dir: str = Field(description="Folder to write the site into (index.html, api/*.js, package.json, vercel.json).")
    graphql_url: str = Field(description="Dagster+ GraphQL endpoint of the deployment, e.g. https://my-org.dagster.cloud/prod/graphql.")
    token_env_var: str = Field(default="DAGSTER_CLOUD_API_TOKEN", description="Env var on the host (Vercel, Netlify, ...) holding a Dagster+ user "
                               "token. Read by the functions only; it never reaches the page.")
    ui_url: Optional[str] = Field(default=None, description="Dagster+ UI base for links (default: graphql_url without /graphql).")
    selection: CheckSelection = Field(default_factory=CheckSelection, description="Which checks to show.")
    run_now: bool = Field(default=True, description="Show a Run now button on each check (runs only checks in selection).")
    history: int = Field(default=20, ge=2, le=100, description="Evaluations read per check (history table, trend and pass rate).")
    lookback_days: int = Field(default=7, ge=1, le=90, description="Window for the evaluations-per-day chart and the pass rate.")
    show_preview_metadata: bool = Field(default=False, description="Show data-preview metadata entries (any label containing 'preview', such as dagster/preview tables) as tables on the page. Off by default: previews are long and meant for other tools.")
    expected_band: Optional[ExpectedBand] = Field(default_factory=ExpectedBand, description="The expected band on each check's "
                                                  "values across its past evaluations, and the flag on a value outside it. null: no band.")
    refresh_seconds: int = Field(default=60, ge=0, description="Reload the data this often while the page is open (0: never).")
    site_title: str = Field(default="Data quality", description="Page title.")
    tagline: Optional[str] = Field(default=None, description="Line under the title, e.g. the deployment name.")
    accent: str = Field(default="#0e9384", description="Accent color.")
    logo_url: Optional[str] = Field(default=None, description="Web address of a logo, shown before the title.")
    logo_path: Optional[str] = Field(default=None, description="Picture file for the logo, such as branding/logo.png in the project's defs folder. It is built into the page. logo_url goes first.")
    font_family: Optional[str] = Field(default=None, description="Font for the page, such as 'Georgia, serif'.")
    font_files: Optional[List[str]] = Field(default=None, description="The font's own files (.ttf), such as [branding/Archivo-Regular.ttf, branding/Archivo-Bold.ttf], so visitors see it without having it.")
    branding_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of the Branding in this project (a branding_resource component). It fills in whichever of these are left empty: accent, logo_url, logo_path, font_family, font_files.",
    )
    theme: Literal["auto", "light", "dark"] = Field(default="auto", description="Color theme (auto follows the system; the page has a toggle).")
    links: Optional[List[NavLink]] = Field(default=None, description="Extra header links, e.g. to the ingestion monitor site.")
    new_check: Optional[NewCheckConfig] = Field(default=None, description="Turn on the New check wizard (opens pull requests).")
    flaky: Optional[FlakyConfig] = Field(default_factory=FlakyConfig, description="The Flaky tab. null: off.")
    incidents: Optional[IncidentsConfig] = Field(default_factory=IncidentsConfig, description="The Incidents tab. null: off.")
    subscriptions: Optional[SubscriptionsConfig] = Field(default=None, description="Notify me: a button on each check page that opens a "
                                                         "pull request subscribing a channel to its failures (failure_alert_sensor). Off unless set.")
    max_duration_seconds: int = Field(default=60, description="Function time limit, written to vercel.json; static_site_publish also uses it on aws_lambda and cloud_run (Netlify, Cloudflare and Azure use their own plan limits).")
    group_name: Optional[str] = Field(default=None, description="Asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    @model_validator(mode="after")
    def _check(self):
        b = self.expected_band
        if b and not (2 <= b.window <= 100 and 0 < b.sigmas <= 10 and 2 <= b.min_points <= 100):
            raise ValueError("expected_band: window and min_points are 2 to 100, sigmas is above 0 and at most 10")
        if not re.match(r"^https?://", self.graphql_url) and not _ASK_TOKEN.search(self.graphql_url):
            raise ValueError("graphql_url must be an http(s) URL, e.g. https://my-org.dagster.cloud/prod/graphql")
        if not ENV_NAME.match(self.token_env_var):
            raise ValueError(f"token_env_var must name an environment variable (letters, digits, _), not hold a secret: got {self.token_env_var[:4]}...")
        for p in self.selection.name_patterns or []:
            re.compile(p)
        if self.flaky and not 1 <= self.flaky.min_flips <= 100:
            raise ValueError("flaky.min_flips is 1 to 100")
        if self.incidents and not 1 <= self.incidents.gap_minutes <= 1440:
            raise ValueError("incidents.gap_minutes is 1 to 1440")
        nc = self.new_check
        if nc:
            if not re.match(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$", nc.repo) and not _ASK_TOKEN.search(nc.repo):
                raise ValueError(f"new_check.repo must be owner/name, got {nc.repo!r}")
            if not ENV_NAME.match(nc.github_token_env_var):
                raise ValueError("new_check.github_token_env_var must name an environment variable, not hold a token")
            if nc.checks is not None:
                known = {i for pair in CHECK_KINDS for i in pair}
                bad = [c for c in nc.checks if c not in known]
                if bad:
                    raise ValueError(f"new_check.checks: unknown check type(s) {bad}; use one of {[i for i, _ in CHECK_KINDS]} "
                                     f"or an enhanced_data_quality_checks list name")
                if not nc.checks:
                    raise ValueError("new_check.checks must list at least one check type (or leave it out to offer all)")
            for c in nc.connections or []:
                if c not in CONNECTION_TYPES:
                    raise ValueError(f"new_check.connections: {c!r} is not one of {list(CONNECTION_TYPES)}")
        return self

    @model_validator(mode="after")
    def _check_subscriptions(self):
        if self.subscriptions:
            check_subscriptions(self.subscriptions)
        return self

    def config(self) -> Dict[str, Any]:
        """What the functions read (api/_config.json). Env var names only, never their values."""
        ui = (self.ui_url or re.sub(r"/graphql/?$", "", self.graphql_url)).rstrip("/")
        return {"graphql_url": self.graphql_url, "token_env_var": self.token_env_var, "ui_url": ui,
                "selection": self.selection.model_dump(), "run_now": self.run_now, "history": self.history,
                "lookback_days": self.lookback_days, "band": self.expected_band.model_dump() if self.expected_band else None,
                "new_check": self.new_check.model_dump() if self.new_check else None,
                "flaky": self.flaky.model_dump() if self.flaky else None,
                "incidents": self.incidents.model_dump() if self.incidents else None,
                "subscriptions": ({**self.subscriptions.model_dump(), "defs_path": self.subscriptions.defs_path.strip("/"),
                               "channels": {k: v.model_dump() for k, v in self.subscriptions.channels.items()}} if self.subscriptions else None)}

    def page_config(self) -> Dict[str, Any]:
        return {"title": self.site_title, "tagline": self.tagline, "accent": self.accent, "on_accent": _on_accent(self.accent), "accent_text": {"light": _accent_words(self.accent), "dark": _accent_words(self.accent, "#161b26")},
                "logo_plate": bool(self.branding_key),  # a brand's logo is made for white, so in the dark theme it gets a white plate
                "logo": self.logo_url or _logo_data_url(self.logo_path), "font": _font_stack(self.font_family), "theme": self.theme,
                "run_now": self.run_now, "refresh_seconds": self.refresh_seconds, "lookback_days": self.lookback_days,
                "links": [link.model_dump() for link in (self.links or [])],
                "show_previews": self.show_preview_metadata,
                "band": self.expected_band.model_dump() if self.expected_band else None,
                "flaky": self.flaky.model_dump() if self.flaky else None,
                "incidents": self.incidents.model_dump() if self.incidents else None,
                "subscriptions": ({"repo": self.subscriptions.repo, "base_branch": self.subscriptions.base_branch,
                               "notify_on_recovery": self.subscriptions.notify_on_recovery,
                               "channels": [{"id": k, "label": v.label, "ask_email": v.ask_email, "kinds": [x for x in ("slack", "teams", "email") if getattr(v, x)]}
                                            for k, v in self.subscriptions.channels.items()]} if self.subscriptions else None),
                "new_check": ({"repo": self.new_check.repo, "base_branch": self.new_check.base_branch, "defs_path": self.new_check.defs_path,
                               "database_resource_key": self.new_check.database_resource_key} if self.new_check else None)}

    def site_files(self) -> Dict[str, str]:
        fns = {"api/state.js": self.max_duration_seconds, "api/check.js": self.max_duration_seconds, "api/run.js": 30}
        extra = {}
        if self.new_check:
            fns["api/new_check.js"] = self.max_duration_seconds
            extra = {"api/new_check.js": NEW_CHECK_JS}
        if self.subscriptions:
            fns["api/subscribe.js"] = 30
            extra["api/subscribe.js"] = SUBSCRIBE_JS
        return {
            "index.html": PAGE_HTML.replace("__TITLE__", _esc(self.site_title))
                                   .replace("/*__FONTS__*/", _font_face(self.font_family, self.font_files))
                                   .replace("__PAGECFG__", json.dumps(self.page_config()).replace("</", "<\\/")),
            "api/_config.json": json.dumps(self.config(), indent=2) + "\n",
            "api/_dagster.js": DAGSTER_JS + FEATURES_JS + BAND_JS + "module.exports.expectedBand = expectedBand;\nmodule.exports.bandVerdict = bandVerdict;\n",
            "api/state.js": STATE_JS,
            "api/check.js": CHECK_JS,
            "api/run.js": RUN_JS,
            **extra,
            "package.json": json.dumps({"private": True, "dependencies": {}}, indent=2) + "\n",
            "vercel.json": json.dumps({"functions": {k: {"maxDuration": v} for k, v in fns.items()}}, indent=2) + "\n",
        }

    def write(self) -> Dict[str, Any]:
        """Write every file; returns {output_dir, index_path, files, snapshot} (the shape static_site_publish takes)."""
        os.makedirs(self.output_dir, exist_ok=True)
        written = []
        for rel, text in self.site_files().items():
            path = os.path.join(self.output_dir, *rel.split("/"))
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w", encoding="utf-8", newline="\n") as f:
                f.write(text)
            written.append(rel)
        return {"output_dir": os.path.abspath(self.output_dir), "index_path": os.path.abspath(os.path.join(self.output_dir, "index.html")),
                "files": written, "pages": 1, "snapshot": folder_snapshot(self.output_dir)}

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = _use_connection(self, _brand_context(self, context), {"accent": "accent_color", "logo_url": "logo_url", "logo_path": "logo_path", "font_family": "font_family", "font_files": "font_files"}, key="branding_key")
        look = _brand_context(self, context)
        component = _settle_brand(self, component, look)

        @dg.asset(name=self.asset_name, group_name=self.group_name, kinds={"html", "vercel"},
                  description=self.description or f"Asset check monitor site for {self.graphql_url}, written to {self.output_dir}.")
        def _site(context: dg.AssetExecutionContext):
            result = component.write()
            context.add_output_metadata({"index_path": dg.MetadataValue.path(result["index_path"]),
                                         "files": dg.MetadataValue.json(result["files"])})
            return result

        return dg.Definitions(assets=[_site])

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""


def _esc(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;")


# =====================================================================================================================
# Functions in Vercel's Node format (Node 18+); static_site_publish runs the same files on its other function hosts. Files starting with _ are not routes.
# =====================================================================================================================

BAND_JS = r"""
// ---- expected band (the same rule on the server and in the page) ------------------------------------------------------
// For value i (values oldest first; null = none): the mean of the up-to-`window` values before it, plus or minus `sigmas`
// standard deviations (at least 1% of the mean), once there are `min_points` of them. Never below 0 for values that never were.
function expectedBand(vals, i, o) {
  if (!o) return null;
  var prev = [];
  for (var j = i - 1; j >= 0 && prev.length < o.window; j--) if (typeof vals[j] === "number" && isFinite(vals[j])) prev.push(vals[j]);
  if (prev.length < Math.max(2, o.min_points)) return null;
  var mean = prev.reduce(function (s, v) { return s + v; }, 0) / prev.length;
  var sd = Math.sqrt(prev.reduce(function (s, v) { return s + (v - mean) * (v - mean); }, 0) / (prev.length - 1));
  var half = Math.max(o.sigmas * sd, Math.abs(mean) * 0.01);
  var lo = mean - half;
  if (lo < 0 && prev.every(function (v) { return v >= 0; })) lo = 0;
  return { lo: lo, hi: mean + half, mean: mean, n: prev.length };
}
// "low" | "high" | "ok", or null when there's no band (too little history) or no value.
function bandVerdict(v, b) { return !b || typeof v !== "number" ? null : v < b.lo ? "low" : v > b.hi ? "high" : "ok"; }
"""

FEATURES_JS = r"""
// ---- incidents and flaky checks ---------------------------------------------------------------------------------------
// Pure functions over check histories, so they can be tested without Dagster+.

// Who or what started a run, from its tags: a retry, a schedule, a sensor, a backfill or a person (manual).
function triggerOf(tags) {
  const t = Object.fromEntries((tags || []).map((x) => [x.key, x.value]));
  if (t["dagster/parent_run_id"] || t["dagster/is_resume_retry"] || t["dagster/retry_number"])
    return { kind: "retry", label: t["dagster/retry_number"] ? `retry #${t["dagster/retry_number"]}` : "re-execution", by: t.user || null };
  if (t["dagster/schedule_name"]) return { kind: "schedule", label: `schedule ${t["dagster/schedule_name"]}`, by: null };
  if (t["dagster/sensor_name"]) return { kind: "sensor", label: `sensor ${t["dagster/sensor_name"]}`, by: null };
  if (t["dagster/backfill"]) return { kind: "backfill", label: `backfill ${t["dagster/backfill"]}`, by: t.user || null };
  if (t.user || t["dagster/from_ui"] || t["monitor/launched_by"])
    return { kind: "manual", label: t["monitor/launched_by"] ? `Run now (${t["monitor/launched_by"]})` : "manual run", by: t.user || null };
  return { kind: "other", label: "run", by: null };
}

// Failures grouped into incidents. events: [{target, t, ok, run_id, trigger}] (any order). A run of consecutive failures of
// one target is a streak, closed by its next success. Streaks (of any targets) that overlap, or start within gapSeconds of
// the previous one's last failure, are one incident. Returns newest first; an open incident has no end and no duration.
function incidentsOf(events, gapSeconds, now) {
  const by = {};
  for (const e of events) if (e.t != null) (by[e.target] = by[e.target] || []).push(e);
  const streaks = [];
  for (const [target, evs] of Object.entries(by)) {
    evs.sort((a, b) => a.t - b.t);
    let cur = null;
    for (const e of evs) {
      if (!e.ok) {
        if (!cur) cur = { targets: [target], start: e.t, last_failure: e.t, failures: [], end: null, resolved_by: null };
        cur.last_failure = e.t;
        cur.failures.push({ target, t: e.t, run_id: e.run_id, trigger: e.trigger || null });
      } else if (cur) {
        cur.end = e.t; cur.resolved_by = { target, run_id: e.run_id, t: e.t, trigger: e.trigger || null };
        streaks.push(cur); cur = null;
      }
    }
    if (cur) streaks.push(cur);
  }
  streaks.sort((a, b) => a.start - b.start);
  const out = [];
  for (const s of streaks) {
    const p = out[out.length - 1];
    if (p && (s.start <= p.last_failure + gapSeconds || (p.end && s.start <= p.end))) {
      for (const t of s.targets) if (!p.targets.includes(t)) p.targets.push(t);
      p.failures = p.failures.concat(s.failures);
      p.last_failure = Math.max(p.last_failure, s.last_failure);
      if (!s.end) { p.open = true; p.end = null; }
      if (!p.open && s.end >= (p.end || 0)) { p.end = s.end; p.resolved_by = s.resolved_by; }
      p.resolutions.push(s.resolved_by);
    } else {
      out.push(Object.assign({}, s, { open: !s.end, resolutions: [s.resolved_by] }));
    }
  }
  return out.map((i) => {
    i.failures.sort((a, b) => a.t - b.t);
    const runs = [...new Set(i.failures.map((f) => f.run_id).filter(Boolean))];
    const retries = i.failures.filter((f) => f.trigger && f.trigger.kind === "retry").length;
    const resolutions = i.resolutions.filter(Boolean);
    return { id: `${i.start}-${i.targets[0]}`, targets: i.targets, start: i.start, end: i.open ? null : i.end, open: !!i.open,
             duration: i.open ? null : i.end - i.start, failures: i.failures.length, failed_runs: runs, retries,
             resolved_by: i.open ? null : i.resolved_by, resolutions };
  }).sort((a, b) => b.start - a.start);
}

// How often a check flips between pass and fail over its history (newest first, as read). Evaluations that errored count
// as fails, warnings too unless warnings_pass; skipped or running ones are left out.
function flakinessOf(history, warningsPass) {
  const seq = (history || []).slice().reverse().filter((h) => ["passing", "failing", "warning", "errored"].includes(h.outcome))
    .map((h) => (h.outcome === "passing" || (warningsPass && h.outcome === "warning") ? 1 : 0));
  let flips = 0;
  for (let i = 1; i < seq.length; i++) if (seq[i] !== seq[i - 1]) flips += 1;
  const fails = seq.filter((x) => !x).length;
  return { flips, flip_rate: seq.length > 1 ? flips / (seq.length - 1) : null, evaluated: seq.length, fails,
           fail_share: seq.length ? fails / seq.length : null };
}

module.exports.triggerOf = triggerOf;
module.exports.incidentsOf = incidentsOf;
module.exports.flakinessOf = flakinessOf;
"""

DAGSTER_JS = r"""// api/_dagster.js -- written by the asset_check_monitor_site component. Shared by api/state.js, api/check.js and api/run.js.
// The Dagster+ token comes from the host's env var (CFG.token_env_var) and is only ever sent to CFG.graphql_url.
const CFG = require("./_config.json");

async function gql(query, variables) {
  const headers = { "Content-Type": "application/json" };
  const token = process.env[CFG.token_env_var];
  if (token) headers["Dagster-Cloud-Api-Token"] = token;
  const r = await fetch(CFG.graphql_url, { method: "POST", headers, body: JSON.stringify({ query, variables: variables || {} }) });
  const text = await r.text();
  let body;
  try { body = JSON.parse(text); } catch (e) { throw new Error(`Dagster API HTTP ${r.status}: ${text.slice(0, 200)}`); }
  if (body.errors && body.errors.length) throw new Error(body.errors[0].message);
  if (!r.ok) throw new Error(`Dagster API HTTP ${r.status}`);
  return body.data;
}

const keyStr = (path) => path.join("/");
const keyPath = (s) => String(s || "").split("/").map((p) => p.trim()).filter(Boolean);
const checkId = (key, name) => `${key}:${name}`;

const META = `metadataEntries { label description __typename
  ... on TextMetadataEntry { text } ... on IntMetadataEntry { intValue intRepr } ... on FloatMetadataEntry { floatValue }
  ... on BoolMetadataEntry { boolValue } ... on JsonMetadataEntry { jsonString } ... on MarkdownMetadataEntry { mdStr }
  ... on UrlMetadataEntry { url } ... on PathMetadataEntry { path } ... on TimestampMetadataEntry { timestamp } }`;

const NODES = `query CheckNodes { assetNodes {
  assetKey { path } groupName kinds tags { key value } jobNames isMaterializable
  repository { name location { name } }
  assetChecksOrError { __typename ... on AssetChecks { checks { name description blocking jobNames canExecuteIndividually } } }
} }`;

const EXEC = `id runId status timestamp stepKey
  evaluation { severity success timestamp description targetMaterialization { runId timestamp } ${META} }`;

function matchesAsset(node, sel) {
  sel = sel || {};
  const key = keyStr(node.assetKey.path);
  if ((sel.keys || []).length && !sel.keys.includes(key)) return false;
  const any = (want, have) => !want || !want.length || want.some((w) => have.includes(w));
  if (sel.groups && sel.groups.length && !sel.groups.includes(node.groupName)) return false;
  if (!any(sel.kinds, node.kinds || [])) return false;
  if (sel.key_prefixes && sel.key_prefixes.length && !sel.key_prefixes.some((p) => key === p || key.startsWith(p.replace(/\/$/, "") + "/"))) return false;
  const tags = Object.fromEntries((node.tags || []).map((t) => [t.key, t.value]));
  for (const [k, v] of Object.entries(sel.tags || {})) {
    if (!(k in tags) || (v && tags[k] !== v)) return false;
  }
  return true;
}

function matchesCheck(node, check, sel) {
  sel = sel || {};
  if (!matchesAsset(node, sel)) return false;
  if ((sel.exclude_checks || []).includes(checkId(keyStr(node.assetKey.path), check.name))) return false;
  const pats = sel.name_patterns || [];
  return !pats.length || pats.some((p) => new RegExp(p).test(check.name));
}

// Every check in the selection, with its asset node.
async function selectedChecks() {
  const nodes = (await gql(NODES)).assetNodes || [];
  const out = [];
  for (const n of nodes) {
    const checks = (n.assetChecksOrError && n.assetChecksOrError.checks) || [];
    for (const c of checks) if (matchesCheck(n, c, CFG.selection)) out.push({ node: n, check: c });
  }
  return out;
}

// History for many checks at once: one aliased assetCheckExecutions field per check, 10 checks per request (Dagster+
// refuses a field that appears more than 10 times in one query), the requests in parallel.
const PER_QUERY = 10;
async function histories(items, limit) {
  const out = {};
  const chunks = [];
  for (let i = 0; i < items.length; i += PER_QUERY) chunks.push(items.slice(i, i + PER_QUERY));
  await Promise.all(chunks.map(async (chunk) => {
    const fields = chunk.map((it, j) => `c${j}: assetCheckExecutions(assetKey: { path: ${JSON.stringify(it.node.assetKey.path)} }, checkName: ${JSON.stringify(it.check.name)}, limit: ${limit}) { ${EXEC} }`);
    const data = await gql(`query CheckHistory { ${fields.join("\n")} }`);
    chunk.forEach((it, j) => { out[checkId(keyStr(it.node.assetKey.path), it.check.name)] = data[`c${j}`] || []; });
  }));
  return out;
}

// Check types enhanced_data_quality_checks creates; its default check names end in the type (<asset>_<type>).
const TYPES = ["anomaly_detection", "benford_law", "correlation", "cross_table", "distinct", "distribution_change", "duration_anomaly",
  "entropy", "null_check", "pattern", "percent_delta", "predicted_range", "range_check", "row_count", "static_threshold",
  "uniqueness", "value_set", "data_type", "custom_sql", "dataframe_query", "custom_dataframe", "freshness", "schema"];
function checkType(name, description) {
  const s = `${name} ${description || ""}`.toLowerCase();
  const t = TYPES.find((x) => s.includes(x));
  return t || "custom";
}

// Metadata keys enhanced_data_quality_checks records: the observed value and the thresholds it was compared with.
const VALUE_KEYS = ["current_value", "metric_value", "row_count", "observed_value", "value", "valid_percentage", "anomaly_score",
  "max_anomaly_score", "max_deviation", "max_delta", "entropy_value", "correlation", "total_nulls", "null_percentage", "p_value",
  "duplicate_count", "distinct_count", "query_result"];
const THRESHOLD_KEYS = ["threshold", "expected_min", "expected_max", "min_value", "max_value", "min_rows", "max_rows", "lower_bound",
  "upper_bound", "expected", "required_percentage", "tolerance_pct", "allowed_failures", "significance_level", "max_null_percentage"];

function metaValue(e) {
  if (!e) return null;
  if (e.intValue != null) return Number(e.intValue);
  if (e.intRepr != null && !isNaN(Number(e.intRepr))) return Number(e.intRepr);
  if (e.floatValue != null) return Number(e.floatValue);
  if (e.boolValue != null) return e.boolValue;
  if (e.text != null) return isNaN(Number(e.text)) || e.text === "" ? e.text : Number(e.text);
  if (e.jsonString != null) { try { return JSON.parse(e.jsonString); } catch (x) { return e.jsonString; } }
  return e.url || e.path || e.mdStr || (e.timestamp != null ? e.timestamp : null);
}

function metaMap(evaluation) {
  const m = {};
  for (const e of (evaluation && evaluation.metadataEntries) || []) m[e.label] = metaValue(e);
  return m;
}

function observed(m) {
  for (const k of VALUE_KEYS) if (typeof m[k] === "number") return { key: k, value: m[k] };
  return null;
}

function thresholds(m) {
  const out = {};
  for (const k of THRESHOLD_KEYS) if (m[k] != null && typeof m[k] !== "object") out[k] = m[k];
  return out;
}

// passing | failing (ERROR) | warning (WARN) | errored (the check itself crashed) | running | skipped | never
function outcome(x) {
  if (!x) return "never";
  if (x.status === "IN_PROGRESS") return "running";
  if (x.status === "EXECUTION_FAILED") return "errored";
  if (x.status === "SKIPPED") return "skipped";
  const ev = x.evaluation;
  if (!ev) return x.status === "SUCCEEDED" ? "passing" : x.status === "FAILED" ? "failing" : "never";
  if (ev.success) return "passing";
  return ev.severity === "WARN" ? "warning" : "failing";
}

function execRow(x) {
  const m = metaMap(x.evaluation);
  const ob = observed(m);
  return { id: x.id, run_id: x.runId, status: x.status, outcome: outcome(x), timestamp: (x.evaluation && x.evaluation.timestamp) || x.timestamp,
           severity: x.evaluation ? x.evaluation.severity : null, description: x.evaluation ? x.evaluation.description : null,
           value: ob ? ob.value : null, value_key: ob ? ob.key : null, thresholds: thresholds(m),
           target_materialization: x.evaluation && x.evaluation.targetMaterialization ? x.evaluation.targetMaterialization.timestamp : null };
}

function summarizeCheck(item, execs, now) {
  const key = keyStr(item.node.assetKey.path);
  const rows = (execs || []).map(execRow);
  const last = rows[0] || null;
  const since = now - CFG.lookback_days * 86400;
  const evald = rows.filter((r) => ["passing", "failing", "warning"].includes(r.outcome));
  const recent = evald.filter((r) => (r.timestamp || 0) >= since);
  const lastMeta = execs && execs[0] ? metaMap(execs[0].evaluation) : {};
  // The observed value across past evaluations, oldest first, and the band the latest one is judged against.
  const vals = rows.slice().reverse().map((r) => (typeof r.value === "number" ? r.value : null));
  const band = last && typeof last.value === "number" ? expectedBand(vals, vals.length - 1, CFG.band) : null;
  return {
    id: checkId(key, item.check.name), asset: key, asset_path: item.node.assetKey.path, name: item.check.name,
    description: item.check.description, type: checkType(item.check.name, item.check.description), blocking: !!item.check.blocking,
    group: item.node.groupName, kinds: item.node.kinds || [], status: last ? last.outcome : "never", last,
    severity: last && last.severity ? last.severity : null,
    value: last ? last.value : null, value_key: last ? last.value_key : null, thresholds: last ? last.thresholds : {},
    value_band: band, value_flag: bandVerdict(last && last.value, band),
    failed_groups: Array.isArray(lastMeta.failed_groups) ? lastMeta.failed_groups.length : null,
    pass_rate: evald.length ? evald.filter((r) => r.outcome === "passing").length / evald.length : null,
    evaluations: rows.length, recent_evaluations: recent.length,
    history: rows.map((r) => ({ id: r.id, run_id: r.run_id, outcome: r.outcome, timestamp: r.timestamp, value: r.value })),
    flaky: CFG.flaky ? flakinessOf(rows, CFG.flaky.warnings_pass) : null,
    can_run: CFG.run_now && (item.check.jobNames || []).length > 0,
    individually: item.check.canExecuteIndividually !== "REQUIRES_MATERIALIZATION",
  };
}

async function loadState(now) {
  now = now || Date.now() / 1000;
  const items = await selectedChecks();
  const hist = await histories(items, CFG.history);
  const checks = items.map((it) => summarizeCheck(it, hist[checkId(keyStr(it.node.assetKey.path), it.check.name)], now))
    .sort((a, b) => a.asset.localeCompare(b.asset) || a.name.localeCompare(b.name));
  const count = (s) => checks.filter((c) => c.status === s).length;
  const since = now - CFG.lookback_days * 86400;
  const days = {};
  for (let i = CFG.lookback_days - 1; i >= 0; i--) {
    const d = new Date((now - i * 86400) * 1000).toISOString().slice(0, 10);
    days[d] = { day: d, passing: 0, failing: 0, warning: 0 };
  }
  let evals = 0, passed = 0;
  const recentFailures = [];
  for (const c of checks) {
    for (const h of c.history) {
      if (!["passing", "failing", "warning"].includes(h.outcome) || (h.timestamp || 0) < since) continue;
      evals += 1; if (h.outcome === "passing") passed += 1;
      const d = new Date(h.timestamp * 1000).toISOString().slice(0, 10);
      if (days[d]) days[d][h.outcome] += 1;
      if (h.outcome !== "passing") recentFailures.push({ check: c.id, asset: c.asset, name: c.name, outcome: h.outcome, timestamp: h.timestamp,
                                                        run_id: h.run_id, blocking: c.blocking, value: h.value });
    }
  }
  recentFailures.sort((a, b) => b.timestamp - a.timestamp);
  let incidents = null;
  const notes = [];
  if (CFG.incidents) {
    const bad = (o) => o === "failing" || o === "errored" || (CFG.incidents.include_warnings && o === "warning");
    const evs = [];
    for (const c of checks) for (const h of c.history) {
      if ((h.timestamp || 0) < since || !(bad(h.outcome) || h.outcome === "passing")) continue;
      evs.push({ target: c.id, t: h.timestamp, ok: h.outcome === "passing", run_id: h.run_id });
    }
    // What started each run: read the tags of the failing runs and of the runs that passed right after a failure.
    const ids = new Set(), last = {};
    for (const e of evs.slice().sort((a, b) => a.t - b.t)) {
      if (!e.ok || last[e.target] === false) if (e.run_id) ids.add(e.run_id);
      last[e.target] = e.ok;
    }
    let trig = {};
    if (ids.size) {
      try { trig = await runTriggers([...ids].slice(0, 300)); } catch (e) { notes.push(`run tags: ${errMsg(e)}`); }
    }
    for (const e of evs) e.trigger = trig[e.run_id] || null;
    incidents = incidentsOf(evs, (CFG.incidents.gap_minutes || 30) * 60, now);
  }
  const types = {};
  for (const c of checks) {
    const t = (types[c.type] = types[c.type] || { type: c.type, checks: 0, passing: 0, failing: 0, warning: 0 });
    t.checks += 1; if (t[c.status] != null) t[c.status] += 1;
  }
  return {
    generated_at: now, ui_url: CFG.ui_url, lookback_days: CFG.lookback_days, run_now: CFG.run_now,
    summary: {
      checks: checks.length, assets: new Set(checks.map((c) => c.asset)).size,
      passing: count("passing"), failing: count("failing"), warning: count("warning"), errored: count("errored"),
      running: count("running"), never: count("never"), skipped: count("skipped"),
      blocking: checks.filter((c) => c.blocking).length,
      blocking_failures: checks.filter((c) => c.blocking && c.status === "failing").length,
      values_off: checks.filter((c) => c.value_flag === "low" || c.value_flag === "high").length,
      evaluations: evals, pass_rate: evals ? passed / evals : null,
      last_evaluation: checks.reduce((m, c) => Math.max(m, (c.last && c.last.timestamp) || 0), 0) || null,
    },
    per_day: Object.values(days), by_type: Object.values(types).sort((a, b) => b.checks - a.checks),
    recent_failures: recentFailures.slice(0, 15), checks, incidents,
    flaky_checks: CFG.flaky ? checks.filter((c) => c.flaky && c.flaky.flips >= CFG.flaky.min_flips).length : null,
    notes: notes.length ? notes : undefined,
  };
}

// The trigger (schedule, sensor, retry, manual...) of each run, from its tags.
async function runTriggers(ids) {
  const data = await gql(`query CheckRunTags { runsOrError(filter: { runIds: ${JSON.stringify(ids)} }, limit: ${ids.length}) {
    __typename ... on Runs { results { runId tags { key value } } } ... on PythonError { message } } }`);
  const out = {};
  for (const r of (data.runsOrError && data.runsOrError.results) || []) out[r.runId] = triggerOf(r.tags);
  return out;
}

function readBody(req) {
  if (req.body && typeof req.body === "object") return req.body;
  try { return JSON.parse(req.body || "{}"); } catch (e) { return {}; }
}

// POSTs must come from the page itself (same origin): a form or script on another site can't launch runs.
function sameOrigin(req) {
  const origin = req.headers && (req.headers.origin || req.headers.referer);
  const host = req.headers && (req.headers["x-forwarded-host"] || req.headers.host);
  if (!origin || !host) return false;
  try { return new URL(origin).host === host; } catch (e) { return false; }
}

function send(res, status, body) {
  res.setHeader("Cache-Control", "no-store");
  res.status(status).json(body);
}

const errMsg = (e) => String((e && e.message) || e).slice(0, 300);

module.exports = { CFG, gql, keyStr, keyPath, checkId, META, NODES, EXEC, matchesAsset, matchesCheck, selectedChecks, histories,
                   checkType, metaValue, metaMap, observed, thresholds, outcome, execRow, summarizeCheck, loadState, runTriggers,
                   readBody, sameOrigin, send, errMsg };
"""

STATE_JS = r"""// api/state.js -- written by the asset_check_monitor_site component. GET -> overview + every check (live).
const D = require("./_dagster.js");

module.exports = async function handler(req, res) {
  if (req.method !== "GET") { res.setHeader("Allow", "GET"); return D.send(res, 405, { error: "method not allowed" }); }
  try {
    D.send(res, 200, await D.loadState());
  } catch (e) {
    D.send(res, 502, { error: D.errMsg(e) });
  }
};
"""

CHECK_JS = r"""// api/check.js -- written by the asset_check_monitor_site component.
// GET ?asset=a/b&name=c -> one check in detail: every evaluation in its history with all recorded metadata.
const D = require("./_dagster.js");

module.exports = async function handler(req, res) {
  if (req.method !== "GET") { res.setHeader("Allow", "GET"); return D.send(res, 405, { error: "method not allowed" }); }
  const q = req.query || {};
  const asset = D.keyStr(D.keyPath(q.asset));
  const name = String(q.name || "");
  if (!asset || !name) return D.send(res, 400, { error: "asset and name are required" });
  try {
    const items = await D.selectedChecks();
    const item = items.find((it) => D.keyStr(it.node.assetKey.path) === asset && it.check.name === name);
    if (!item) return D.send(res, 404, { error: `${asset}:${name} is not one of the monitored checks` });
    const hist = (await D.histories([item], D.CFG.history))[D.checkId(asset, name)] || [];
    const now = Date.now() / 1000;
    D.send(res, 200, {
      generated_at: now, ui_url: D.CFG.ui_url, lookback_days: D.CFG.lookback_days,
      check: D.summarizeCheck(item, hist, now),
      evaluations: hist.map((x) => Object.assign(D.execRow(x), { metadata: (x.evaluation && x.evaluation.metadataEntries) || [] })),
    });
  } catch (e) {
    D.send(res, 502, { error: D.errMsg(e) });
  }
};
"""

NEW_CHECK_JS = r"""// api/new_check.js -- written by the asset_check_monitor_site component. The New check wizard's server side.
// GET              -> the check kinds the wizard offers and the deployment's assets (to attach a check to).
// GET ?asset=a/b   -> that asset's columns (from its column schema metadata), for the column pickers.
// POST {asset_key, kind, name, severity, blocking, params, source?, schedule?, preview?} -> validates it, writes
//   <defs_path>/<name>/defs.yaml (one enhanced_data_quality_checks check, plus a cron_schedule if asked) on a new branch and
//   opens a pull request. preview: true returns the YAML without touching GitHub. The GitHub token is read from the host's env.
const D = require("./_dagster.js");

const NC = D.CFG.new_check || {};
const GH = "https://api.github.com";

// Each kind is one list in enhanced_data_quality_checks (`key`), with the fields the wizard asks for. `build` turns the
// answers into that list's entry; the common fields (name, severity, blocking) are added after.
const KINDS = [
  { id: "row_count", key: "row_count_check", group: "Volume", label: "Row count", hint: "Fail when the asset has too few (or too many) rows.",
    fields: [{ name: "min_rows", label: "At least", type: "integer", required: true, default: 1, suffix: "rows" },
             { name: "max_rows", label: "At most", type: "integer", suffix: "rows" }],
    build: (p) => ({ min_rows: p.min_rows, max_rows: p.max_rows }) },
  { id: "anomaly", key: "anomaly_detection", group: "Volume", label: "Volume anomaly", hint: "Flag a row count (or any metric) far from its recent history.",
    fields: [{ name: "metric", label: "Metric", type: "metric", required: true, default: "num_rows" },
             { name: "method", label: "Method", type: "select", options: ["z_score", "iqr", "isolation_forest"], default: "z_score" },
             { name: "threshold", label: "Sensitivity", type: "number", default: 3, help: "Standard deviations (z-score) or IQR multiples; lower flags more." },
             { name: "history", label: "History", type: "integer", default: 10, suffix: "past evaluations" }],
    build: (p) => ({ metric: p.metric, method: p.method, threshold: p.threshold, history: p.history }) },
  { id: "percent_delta", key: "percent_delta", group: "Volume", label: "Change vs. last time", hint: "Fail when a metric moves more than N% from its recent average.",
    fields: [{ name: "metric", label: "Metric", type: "metric", required: true, default: "num_rows" },
             { name: "max_delta", label: "Max change", type: "number", required: true, default: 50, suffix: "%" },
             { name: "history", label: "History", type: "integer", default: 10, suffix: "past evaluations" }],
    build: (p) => ({ metric: p.metric, max_delta: p.max_delta, history: p.history }) },
  { id: "predicted_range", key: "predicted_range", group: "Volume", label: "Forecast range", hint: "Predict a metric from its history; fail when it lands outside the forecast.",
    fields: [{ name: "metric", label: "Metric", type: "metric", required: true, default: "num_rows" },
             { name: "method", label: "Forecast", type: "select", options: ["moving_average", "linear_regression", "exponential_smoothing", "arima"], default: "moving_average" },
             { name: "confidence", label: "Confidence", type: "number", default: 0.95, help: "0 to 1; higher widens the range." },
             { name: "history", label: "History", type: "integer", default: 10, suffix: "past evaluations" }],
    build: (p) => ({ metric: p.metric, method: p.method, confidence: p.confidence, history: p.history }) },
  { id: "distribution_change", key: "distribution_change", group: "Volume", label: "Distribution shift", hint: "A statistical test that a metric's distribution hasn't changed from its history.",
    fields: [{ name: "metric", label: "Metric", type: "metric", required: true, default: "mean:<column>" },
             { name: "method", label: "Test", type: "select", options: ["ks_test", "chi_square"], default: "ks_test" },
             { name: "significance_level", label: "Significance", type: "number", default: 0.05 }],
    build: (p) => ({ metric: p.metric, method: p.method, significance_level: p.significance_level }) },
  { id: "not_null", key: "null_check", group: "Values", label: "No nulls", hint: "Fail when any of these columns has a null.",
    fields: [{ name: "columns", label: "Columns", type: "columns", required: true }],
    build: (p) => ({ columns: p.columns }) },
  { id: "unique", key: "uniqueness_check", group: "Values", label: "Unique", hint: "Every value in the column must be unique (a key).",
    fields: [{ name: "column", label: "Column", type: "column", required: true },
             { name: "max_duplicates", label: "Duplicates allowed", type: "integer", default: 0 }],
    build: (p) => ({ columns: [{ column: p.column, max_duplicates: p.max_duplicates }] }) },
  { id: "range", key: "range_check", group: "Values", label: "Value range", hint: "A numeric column must stay between a minimum and a maximum.",
    fields: [{ name: "column", label: "Column", type: "column", required: true },
             { name: "min_value", label: "Minimum", type: "number" }, { name: "max_value", label: "Maximum", type: "number" }],
    check: (p) => (p.min_value == null && p.max_value == null ? "set a minimum, a maximum or both" : null),
    build: (p) => ({ columns: [{ column: p.column, min_value: p.min_value, max_value: p.max_value }] }) },
  { id: "accepted_values", key: "value_set_validation", group: "Values", label: "Accepted values", hint: "Column values must come from a fixed set.",
    fields: [{ name: "column", label: "Column", type: "column", required: true },
             { name: "allowed_values", label: "Allowed values", type: "list", required: true },
             { name: "min_pct", label: "Must match", type: "number", default: 100, suffix: "% of rows" }],
    build: (p) => ({ column: p.column, allowed_values: p.allowed_values.map(String), min_pct: p.min_pct }) },
  { id: "pattern", key: "pattern_matching", group: "Values", label: "Format", hint: "Values must look like an email, URL, UUID, phone… or match a regex.",
    fields: [{ name: "column", label: "Column", type: "column", required: true },
             { name: "preset", label: "Format", type: "select", options: ["email", "url", "uuid", "phone", "date", "time", "datetime", "ipv4", "ipv6", "zipcode", "currency", "percentage", "credit_card", "ssn"] },
             { name: "regex_pattern", label: "…or a regex", type: "text" },
             { name: "match_percentage", label: "Must match", type: "number", default: 100, suffix: "% of rows" }],
    check: (p) => (!p.preset && !p.regex_pattern ? "pick a format or write a regex" : null),
    build: (p) => ({ column: p.column, preset: p.preset, regex_pattern: p.regex_pattern, match_percentage: p.match_percentage }) },
  { id: "distinct", key: "distinct_check", group: "Values", label: "Distinct values", hint: "How many different values a column may have.",
    fields: [{ name: "column", label: "Column", type: "column", required: true },
             { name: "min_distinct_count", label: "At least", type: "integer" }, { name: "max_distinct_count", label: "At most", type: "integer" },
             { name: "min_distinct_pct", label: "…or at least", type: "number", suffix: "% of rows distinct" },
             { name: "max_distinct_pct", label: "…at most", type: "number", suffix: "% of rows distinct" }],
    check: (p) => (["min_distinct_count", "max_distinct_count", "min_distinct_pct", "max_distinct_pct"].every((n) => p[n] == null) ? "set at least one bound" : null),
    build: (p) => ({ column: p.column, min_distinct_count: p.min_distinct_count, max_distinct_count: p.max_distinct_count,
                     min_distinct_pct: p.min_distinct_pct, max_distinct_pct: p.max_distinct_pct }) },
  { id: "unique_together", key: "uniqueness_check", group: "Values", label: "Unique together", hint: "A combination of columns must be unique (a composite key).",
    fields: [{ name: "columns", label: "Columns", type: "columns", required: true },
             { name: "max_duplicates", label: "Duplicates allowed", type: "integer", default: 0 }],
    check: (p) => (p.columns.length < 2 ? "pick two or more columns (for one column use Unique)" : null),
    build: (p) => ({ columns: [{ columns: p.columns, max_duplicates: p.max_duplicates }] }) },
  { id: "near_target", key: "range_check", group: "Values", label: "Near a target", hint: "A numeric column within N% of a target value (or at least / at most it).",
    fields: [{ name: "column", label: "Column", type: "column", required: true },
             { name: "target_value", label: "Target", type: "number", required: true },
             { name: "tolerance_pct", label: "Tolerance", type: "number", required: true, default: 10, suffix: "%" },
             { name: "tolerance_check_type", label: "Bound", type: "select", options: ["equal_to", "geq_to", "leq_to"], default: "equal_to", help: "equal_to: both sides; geq_to: at least; leq_to: at most." }],
    build: (p) => ({ columns: [{ column: p.column, target_value: p.target_value, tolerance_pct: p.tolerance_pct, tolerance_check_type: p.tolerance_check_type }] }) },
  { id: "data_type", key: "data_type_check", group: "Values", label: "Data type", hint: "Values in a column must parse as integer, float, string, boolean or datetime.",
    fields: [{ name: "column", label: "Column", type: "column", required: true },
             { name: "expected_type", label: "Type", type: "select", options: ["integer", "float", "string", "boolean", "datetime"], default: "integer" }],
    build: (p) => ({ columns: [{ column: p.column, expected_type: p.expected_type }] }) },
  { id: "metric_threshold", key: "static_threshold", group: "Values", label: "Metric threshold", hint: "Any metric (mean, sum, null %, distinct count…) inside fixed bounds.",
    fields: [{ name: "metric", label: "Metric", type: "metric", required: true, default: "null_pct:<column>" },
             { name: "min_value", label: "Minimum", type: "number" }, { name: "max_value", label: "Maximum", type: "number" }],
    check: (p) => (p.min_value == null && p.max_value == null ? "set a minimum, a maximum or both" : null),
    build: (p) => ({ metric: p.metric, min_value: p.min_value, max_value: p.max_value }) },
  { id: "custom_sql", key: "custom_sql_check", group: "Custom", label: "Custom SQL", hint: "Your own query against the table; compare its result with what you expect.", database: true,
    fields: [{ name: "sql_query", label: "Query", type: "sql", required: true, default: "SELECT COUNT(*) FROM {table} WHERE amount < 0" },
             { name: "comparison", label: "Result must be", type: "select", options: ["equals", "not_equals", "greater_than", "less_than", "greater_than_or_equal", "less_than_or_equal"], default: "equals" },
             { name: "expected_result", label: "Expected", type: "text", default: "0" }],
    build: (p) => ({ sql_query: p.sql_query, comparison: p.comparison, expected_result: isNaN(Number(p.expected_result)) ? p.expected_result : Number(p.expected_result) }) },
  { id: "correlation", key: "correlation_check", group: "Statistics", label: "Correlation", hint: "Two numeric columns must stay correlated (or uncorrelated) within bounds.",
    fields: [{ name: "column_x", label: "Column", type: "column", required: true },
             { name: "column_y", label: "…and column", type: "column", required: true },
             { name: "method", label: "Method", type: "select", options: ["pearson", "spearman", "kendall"], default: "pearson" },
             { name: "min_correlation", label: "At least", type: "number", help: "-1 to 1" }, { name: "max_correlation", label: "At most", type: "number" }],
    check: (p) => (p.min_correlation == null && p.max_correlation == null ? "set at least, at most or both" : null),
    build: (p) => ({ column_x: p.column_x, column_y: p.column_y, method: p.method, min_correlation: p.min_correlation, max_correlation: p.max_correlation }) },
  { id: "entropy", key: "entropy_analysis", group: "Statistics", label: "Entropy", hint: "How varied a column's values are (Shannon entropy): catch a column that collapses to one value.",
    fields: [{ name: "column", label: "Column", type: "column", required: true },
             { name: "min_entropy", label: "At least", type: "number", suffix: "bits" }, { name: "max_entropy", label: "At most", type: "number", suffix: "bits" }],
    check: (p) => (p.min_entropy == null && p.max_entropy == null ? "set at least, at most or both" : null),
    build: (p) => ({ column: p.column, min_entropy: p.min_entropy, max_entropy: p.max_entropy }) },
  { id: "benford", key: "benford_law", group: "Statistics", label: "Benford's law", hint: "Leading digits of amounts should follow Benford's law; a common fraud and fabrication test.",
    fields: [{ name: "column", label: "Column", type: "column", required: true },
             { name: "digit_position", label: "Digits", type: "select", options: ["1", "2", "12"], default: "1", help: "1: first digit; 2: second; 12: first two." },
             { name: "threshold", label: "Significance", type: "number", default: 0.05 },
             { name: "min_samples", label: "Needs at least", type: "integer", default: 100, suffix: "rows" }],
    build: (p) => ({ column: p.column, digit_position: Number(p.digit_position), threshold: p.threshold, min_samples: p.min_samples }) },
  { id: "duration_anomaly", key: "duration_anomaly_check", group: "Runtime", label: "Slow run", hint: "Flag a materialization that took much longer (or shorter) than usual.", no_source: true,
    fields: [{ name: "direction", label: "Flag", type: "select", options: ["slow_only", "fast_only", "both"], default: "slow_only" },
             { name: "method", label: "Method", type: "select", options: ["z_score", "iqr"], default: "z_score" },
             { name: "threshold", label: "Sensitivity", type: "number", default: 2, help: "Standard deviations (z-score) or IQR multiples." },
             { name: "history", label: "Baseline", type: "integer", default: 20, suffix: "past runs" },
             { name: "min_history", label: "Skip until", type: "integer", default: 3, suffix: "runs recorded" }],
    build: (p) => ({ direction: p.direction, method: p.method, threshold: p.threshold, history: p.history, min_history: p.min_history }) },
  { id: "cross_table", key: "cross_table_validation", group: "Custom", label: "Compare with a source table", hint: "Row counts, values or totals must match another table (e.g. the source it was loaded from).", database: true,
    fields: [{ name: "source_table", label: "Other table", type: "text", required: true, placeholder: "raw.orders" },
             { name: "source_database", label: "Its resource", type: "text", help: "Resource key of the other table's database; empty: the same one." },
             { name: "join_columns", label: "Join on", type: "list", required: true },
             { name: "validation_type", label: "Compare", type: "select", options: ["row_count", "column_values", "aggregate"], default: "row_count" },
             { name: "aggregate_column", label: "Aggregate column", type: "text", help: "For aggregate: the column to total." },
             { name: "aggregate_function", label: "Aggregate", type: "select", options: ["sum", "avg", "min", "max", "count"], default: "sum" }],
    check: (p) => (p.validation_type === "aggregate" && !p.aggregate_column ? "set the aggregate column" : null),
    build: (p) => ({ source_table: p.source_table, source_database: p.source_database, join_columns: p.join_columns, validation_type: p.validation_type,
                     aggregate_column: p.validation_type === "aggregate" ? p.aggregate_column : undefined,
                     aggregate_function: p.validation_type === "aggregate" ? p.aggregate_function : undefined }) },
  { id: "dataframe_query", key: "dataframe_query_check", group: "Custom", label: "DataFrame expression", hint: "A pandas expression on the asset's DataFrame (df); compare its result with what you expect.", dataframe: true,
    fields: [{ name: "query", label: "Expression", type: "code", required: true, default: "len(df[df['amount'] < 0])" },
             { name: "comparison", label: "Result must be", type: "select", options: ["equals", "not_equals", "greater_than", "less_than", "greater_than_or_equal", "less_than_or_equal"], default: "equals" },
             { name: "expected_result", label: "Expected", type: "text", default: "0" }],
    build: (p) => ({ query: p.query, comparison: p.comparison, expected_result: isNaN(Number(p.expected_result)) ? p.expected_result : Number(p.expected_result) }) },
  { id: "custom_python", key: "custom_dataframe_check", group: "Custom", label: "Custom Python", hint: "Your own Python on the asset's DataFrame (df). Runs in the code location: review it in the PR.", dataframe: true,
    fields: [{ name: "python_code", label: "Code", type: "code", required: true, default: "result = int(df.duplicated().sum())" },
             { name: "comparison", label: "Result must be", type: "select", options: ["equals", "not_equals", "greater_than", "less_than", "greater_than_or_equal", "less_than_or_equal"], default: "equals" },
             { name: "expected_result", label: "Expected", type: "text", default: "0" }],
    build: (p) => ({ python_code: p.python_code, comparison: p.comparison, expected_result: isNaN(Number(p.expected_result)) ? p.expected_result : Number(p.expected_result) }) },
];
// new_check.checks narrows the kinds offered (by id, or by the enhanced_data_quality_checks list name, e.g. null_check).
const OFFERED = Array.isArray(NC.checks) && NC.checks.length ? KINDS.filter((k) => NC.checks.includes(k.id) || NC.checks.includes(k.key)) : KINDS;
const kindsForPage = () => OFFERED.map(({ build, check, ...k }) => k);

// New connections: a resource component from the registry, added to the same defs.yaml, for checks that query a table
// when the code location has no database resource yet. Only databases whose resource has run every check kind here
// (Postgres through psycopg2, DuckDB, Snowflake through its connector's cursor). Secrets are env var names, never values.
const ENV_NAME = /^[A-Za-z_][A-Za-z0-9_]*$/;
const CONNECTIONS = [
  { id: "postgres", registry: "postgres_resource", label: "Postgres", hint: "Also Postgres-compatible: Neon, Supabase, RDS, Cloud SQL…",
    fields: [{ name: "host", label: "Host", type: "text", required: true, placeholder: "db.example.com" },
             { name: "port", label: "Port", type: "integer", default: 5432 },
             { name: "database", label: "Database", type: "text", required: true },
             { name: "username", label: "User", type: "text", required: true },
             { name: "password_env_var", label: "Password env var", type: "env", required: true, placeholder: "WAREHOUSE_PASSWORD", help: "Name of the env var in Dagster+ that holds the password." },
             { name: "sslmode", label: "SSL", type: "select", options: ["prefer", "require", "verify-full", "disable"], default: "prefer" }] },
  { id: "duckdb", registry: "duckdb_resource", label: "DuckDB", hint: "A DuckDB file the code location can read.",
    fields: [{ name: "database", label: "Database file", type: "text", required: true, placeholder: "/data/warehouse.duckdb" }] },
  { id: "snowflake", registry: "snowflake_resource", label: "Snowflake", hint: "dagster-snowflake's resource; user and password (or a programmatic access token) from env vars.",
    fields: [{ name: "account", label: "Account", type: "text", required: true, placeholder: "xy12345.us-east-1" },
             { name: "user_env_var", label: "User env var", type: "env", required: true, placeholder: "SNOWFLAKE_USER", help: "Name of the env var in Dagster+ that holds the user name." },
             { name: "password_env_var", label: "Password env var", type: "env", required: true, placeholder: "SNOWFLAKE_PASSWORD", help: "Name of the env var in Dagster+ that holds the password or a programmatic access token." },
             { name: "warehouse", label: "Warehouse", type: "text", required: true, placeholder: "COMPUTE_WH" },
             { name: "database", label: "Database", type: "text", required: true },
             { name: "schema_name", label: "Schema", type: "text", placeholder: "PUBLIC" },
             { name: "role", label: "Role", type: "text" }] },
];
// new_check.connections narrows the new-connection types offered ([] offers none: only the code location's own resources).
const CONNS = Array.isArray(NC.connections) ? CONNECTIONS.filter((c) => NC.connections.includes(c.id)) : CONNECTIONS;
const connectionsForPage = () => CONNS.map(({ registry, ...c }) => c);
function readConnection(raw, existing) {
  const errors = [];
  const conn = CONNS.find((c) => c.id === (raw && raw.type));
  if (!conn) return { errors: [CONNS.length ? `New connection: pick ${CONNS.map((c) => c.label).join(" or ")}` : "New connection: this site doesn't add connections; pick one of the code location's resources"] };
  const key = String(raw.resource_key || "").trim();
  if (!/^[a-z_][a-z0-9_]*$/.test(key)) errors.push("New connection: the resource name is lowercase letters, digits and _");
  if (existing.includes(key)) errors.push(`New connection: the code location already has a resource named ${key}; pick it instead, or another name`);
  const attrs = { resource_key: key }, env = [];
  const vals = raw.fields || {};
  for (const f of conn.fields) {
    let v = vals[f.name];
    if (v === undefined || v === null || String(v).trim() === "") { if (f.required) errors.push(`New connection: ${f.label} is required`); continue; }
    v = String(v).trim();
    if (f.type === "integer") { v = Number(v); if (!Number.isInteger(v)) { errors.push(`New connection: ${f.label} is a whole number`); continue; } }
    else if (f.type === "env") { if (!ENV_NAME.test(v)) { errors.push(`New connection: ${f.label} is the env var's name (letters, digits, _), not the password`); continue; } env.push(v); }
    else if (f.type === "select" && !f.options.includes(v)) { errors.push(`New connection: ${f.label} is one of ${f.options.join(", ")}`); continue; }
    attrs[f.name] = v;
  }
  return { errors, conn, attrs, env };
}

// ---- YAML (block style; quotes anything YAML would read back as another type) --------------------------------------
function scalar(v) {
  if (v === null || v === undefined) return "null";
  if (typeof v === "boolean" || typeof v === "number") return String(v);
  const s = String(v);
  if (s === "" || /^[\s]|[\s]$/.test(s) || /[:#\n\r\t"'{}\[\],&*!|>%@`]/.test(s) || /^[-?]/.test(s) ||
      /^(true|false|yes|no|on|off|null|~|y|n)$/i.test(s) || !isNaN(Number(s)) || /^\d{4}-\d{1,2}-\d{1,2}/.test(s) || /^0[0-7]+$|^0x/i.test(s)) return JSON.stringify(s);
  return s;
}
function yaml(v, indent) {
  indent = indent || 0;
  const pad = " ".repeat(indent);
  if (Array.isArray(v)) {
    if (!v.length) return " []";
    return v.map((x) => {
      if (x && typeof x === "object" && !Array.isArray(x) && Object.keys(x).length) return `\n${pad}- ${yaml(x, indent + 2).replace(/^\n/, "").replace(/^\s+/, "")}`;
      return `\n${pad}-${x && typeof x === "object" ? yaml(x, indent + 2) : " " + scalar(x)}`;
    }).join("");
  }
  if (v && typeof v === "object") {
    const keys = Object.keys(v);
    if (!keys.length) return " {}";
    return keys.map((k) => `\n${pad}${scalar(k)}:${v[k] && typeof v[k] === "object" ? yaml(v[k], indent + 2) : " " + scalar(v[k])}`).join("");
  }
  return " " + scalar(v);
}
const compact = (o) => Object.fromEntries(Object.entries(o).filter(([, v]) => v !== undefined && v !== null && v !== ""));
const slug = (s) => String(s || "").toLowerCase().replace(/[^a-z0-9_]+/g, "_").replace(/^_+|_+$/g, "").slice(0, 60);

// ---- the registry (for vendoring and type names) --------------------------------------------------------------------
let manifestCache = null;
async function registryEntry(id) {
  if (!manifestCache || Date.now() - manifestCache.at > 10 * 60 * 1000) {
    const r = await fetch(`${NC.registry_url}/manifest.json`);
    if (!r.ok) throw new Error(`registry manifest: HTTP ${r.status}`);
    manifestCache = { at: Date.now(), data: await r.json() };
  }
  const c = (manifestCache.data.components || []).find((x) => x.id === id);
  if (!c) throw new Error(`${id} is not in the registry`);
  return { id: c.id, name: c.name, component_type: c.component_type, path: c.path, pip: (c.dependencies && c.dependencies.pip) || [] };
}
const className = (t) => String(t).split(".").pop();
const typeOf = (entry) => (NC.vendor ? `${NC.vendor.module}.${className(entry.component_type)}` : entry.component_type);

// ---- assets and columns from the deployment ---------------------------------------------------------------------------
const ASSETS = `query NewCheckAssets { assetNodes { assetKey { path } groupName kinds isMaterializable isPartitioned
  repository { name location { name } } assetChecksOrError { ... on AssetChecks { checks { name } } } } }`;
const RESOURCES = `query NewCheckResources { repositoriesOrError { ... on RepositoryConnection { nodes { name location { name }
  allTopLevelResourceDetails { name resourceType } } } } }`;
// Kinds that mean the asset lives in a table, so the check should query it rather than load a DataFrame.
const TABLE_KINDS = ["snowflake", "postgres", "postgresql", "duckdb", "motherduck", "bigquery", "redshift", "databricks", "athena", "clickhouse",
  "mssql", "sqlserver", "mysql", "trino", "sql", "table", "dbt", "sling", "dlt"];
const COLS = `query NewCheckColumns($k: [AssetKeyInput!]) { assetNodes(assetKeys: $k) { assetKey { path }
  metadataEntries { label ... on TableSchemaMetadataEntry { schema { columns { name type } } } }
  assetMaterializations(limit: 1) { metadataEntries { label ... on TableSchemaMetadataEntry { schema { columns { name type } } } } } } }`;

async function assets() {
  const nodes = (await D.gql(ASSETS)).assetNodes || [];
  return nodes.filter((n) => n.isMaterializable).map((n) => ({ key: D.keyStr(n.assetKey.path), group: n.groupName, kinds: n.kinds || [],
    location: n.repository ? `${n.repository.location.name}/${n.repository.name}` : null,
    table_like: (n.kinds || []).some((k) => TABLE_KINDS.includes(String(k).toLowerCase())),
    partitioned: !!n.isPartitioned, checks: ((n.assetChecksOrError && n.assetChecksOrError.checks) || []).map((c) => c.name) }))
    .sort((a, b) => a.key.localeCompare(b.key));
}

// Database-ish resources per code location (io managers excluded), for the "query a table" option.
async function resources() {
  const nodes = (((await D.gql(RESOURCES)).repositoriesOrError || {}).nodes) || [];
  const out = {};
  for (const r of nodes) out[`${r.location.name}/${r.name}`] = (r.allTopLevelResourceDetails || [])
    .filter((x) => !/io_?manager/i.test(x.name + " " + (x.resourceType || ""))).map((x) => ({ name: x.name, type: String(x.resourceType || "").split(".").pop() }));
  return out;
}

async function columns(key) {
  const n = ((await D.gql(COLS, { k: [{ path: D.keyPath(key) }] })).assetNodes || [])[0];
  if (!n) return null;
  const schemaOf = (entries) => { const e = (entries || []).find((x) => x.schema && x.schema.columns); return e ? e.schema.columns : null; };
  const mat = (n.assetMaterializations || [])[0];
  return (mat && schemaOf(mat.metadataEntries)) || schemaOf(n.metadataEntries) || [];
}

// ---- validation and YAML --------------------------------------------------------------------------------------------
function readParams(kind, raw) {
  const p = {}, errors = [];
  for (const f of kind.fields) {
    let v = raw[f.name];
    if (v === "" || v === undefined || v === null || (Array.isArray(v) && !v.length)) v = undefined;
    if (v !== undefined) {
      if (f.type === "integer") { v = Number(v); if (!Number.isInteger(v)) { errors.push(`${f.label}: a whole number`); continue; } }
      else if (f.type === "number") { v = Number(v); if (!isFinite(v)) { errors.push(`${f.label}: a number`); continue; } }
      else if (f.type === "columns" || f.type === "list") { v = (Array.isArray(v) ? v : String(v).split(/[\n,]/)).map((x) => String(x).trim()).filter(Boolean); if (!v.length) v = undefined; }
      else if (f.type === "select") { if (!f.options.includes(String(v))) { errors.push(`${f.label}: one of ${f.options.join(", ")}`); continue; } v = String(v); }
      else v = String(v).trim();
      if (f.type === "metric" && v && !/^(num_rows|[a-z_]+:[A-Za-z0-9_ .-]+)$/.test(v)) errors.push(`${f.label}: num_rows, or <stat>:<column> such as mean:amount or null_pct:email`);
      if (f.type === "metric" && v && v.includes("<")) errors.push(`${f.label}: replace <column> with a real column`);
    }
    if (v === undefined && f.required) { errors.push(`${f.label} is required`); continue; }
    if (v !== undefined) p[f.name] = v;
  }
  if (!errors.length && kind.check) { const m = kind.check(p); if (m) errors.push(m); }
  return { params: p, errors };
}

async function build(body) {
  const errors = [];
  const kind = OFFERED.find((k) => k.id === body.kind);
  if (!kind) return { errors: [KINDS.some((k) => k.id === body.kind) ? `${body.kind} checks aren't offered on this site` : `unknown check kind ${body.kind}`] };
  const key = D.keyStr(D.keyPath(body.asset_key));
  const all = await assets();
  const asset = all.find((a) => a.key === key);
  if (!asset) return { errors: [`${key || "(no asset)"} is not a materializable asset in this deployment`] };
  let name = slug(body.name);
  if (name && asset.checks.includes(name)) errors.push(`${key} already has a check named ${name}`);
  if (!name) {  // generated: take the first free one
    const stem = slug(`${key.split("/").pop()}_${kind.id}`);
    name = stem;
    for (let i = 2; asset.checks.includes(name); i++) name = `${stem}_${i}`;
  }
  const severity = body.severity === "WARN" ? "WARN" : "ERROR";
  const blocking = !!body.blocking && severity === "ERROR";
  const { params, errors: perr } = readParams(kind, body.params || {});
  errors.push(...perr);
  const src = body.source || {};
  const database = kind.database || (!kind.dataframe && !kind.no_source && src.type === "database");
  const source = {};
  let connection = null;
  if (database && src.new_connection) {
    const existing = ((await resources().catch(() => ({})))[asset.location] || []).map((r) => r.name);
    connection = readConnection(src.new_connection, existing);
    errors.push(...connection.errors);
    src.database_resource_key = connection.attrs ? connection.attrs.resource_key : "";
  }
  if (database) {
    const table = String(src.table_name || "").trim(), res = String(src.database_resource_key || NC.database_resource_key || "").trim();
    if (!/^[A-Za-z0-9_."]+$/.test(table)) errors.push("Table: the table the check queries, e.g. analytics.orders");
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(res)) errors.push("Resource: the key of the database resource that runs the query, e.g. duckdb");
    Object.assign(source, { data_source_type: "database", table_name: table, database_resource_key: res });
  } else source.data_source_type = "dataframe";
  if (kind.id === "custom_sql" && params.sql_query && source.table_name) params.sql_query = params.sql_query.replace(/\{table\}/g, source.table_name);
  const entry = Object.assign({ name }, compact(kind.build(params)), { severity, blocking });
  if (entry.columns && Array.isArray(entry.columns)) entry.columns = entry.columns.map((c) => (typeof c === "object" ? compact(c) : c));
  // schedule: a cron_schedule that runs just this check
  let schedule = null;
  const s = body.schedule;
  if (s && s.cron) {
    const cron = String(s.cron).trim().replace(/\s+/g, " ");
    if (!/^[0-9*\/,\-]+( [0-9*\/,\-]+){4}$/.test(cron)) errors.push(`Schedule: "${cron}" is not a 5-field cron expression`);
    const tz = String(s.timezone || "").trim();
    if (tz && !/^[A-Za-z_]+(\/[A-Za-z0-9_+\-]+)*$/.test(tz)) errors.push(`Schedule: "${tz}" is not an IANA timezone`);
    if (asset.partitioned) errors.push("Schedule: the asset is partitioned; run the check with the asset (it runs when the asset materializes) instead");
    schedule = compact({ schedule_name: `${name}_schedule`, asset_check_keys: [`${key}:${name}`], cron_expression: cron, execution_timezone: tz || undefined,
                         default_status: s.status === "STOPPED" ? "STOPPED" : "RUNNING" });
  }
  if (errors.length) return { errors };
  const checks = await registryEntry("enhanced_data_quality_checks");
  const cron = schedule ? await registryEntry("cron_schedule") : null;
  const resEntry = connection ? await registryEntry(connection.conn.registry) : null;
  let text = `# ${kind.label} check on ${key}. Built in the data quality monitor's New check tab.\n` +
    `type: ${typeOf(checks)}\nattributes:${yaml({ assets: { [key]: Object.assign(source, { [kind.key]: [entry] }) } }, 2)}\n`;
  if (schedule) text += `---\n# Runs the check on a schedule (cron_schedule from the same registry).\ntype: ${typeOf(cron)}\nattributes:${yaml(schedule, 2)}\n`;
  if (connection) text += `---\n# The ${connection.conn.label} connection the check queries through (${resEntry.id} from the same registry). Other checks\n` +
    `# in this code location can use it too: database_resource_key: ${connection.attrs.resource_key}.\ntype: ${typeOf(resEntry)}\nattributes:${yaml(connection.attrs, 2)}\n`;
  return { errors: [], yaml: text, name, key, kind, entries: [checks, cron, resEntry].filter(Boolean), env: connection ? connection.env : [] };
}

// ---- GitHub ----------------------------------------------------------------------------------------------------------
async function gh(method, path, body) {
  const token = process.env[NC.github_token_env_var];
  if (!token) throw Object.assign(new Error(`${NC.github_token_env_var} is not set on the host`), { status: 500 });
  const r = await fetch(`${GH}${path}`, { method, headers: { Authorization: `Bearer ${token}`, Accept: "application/vnd.github+json",
    "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "asset-check-monitor-site", "Content-Type": "application/json" },
    body: body ? JSON.stringify(body) : undefined });
  const text = await r.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch (e) { data = { message: text.slice(0, 200) }; }
  return { status: r.status, data };
}
const enc = (p) => p.split("/").map(encodeURIComponent).join("/");
const b64 = (s) => Buffer.from(s, "utf8").toString("base64");
async function getFile(branch, path) {
  const r = await gh("GET", `/repos/${NC.repo}/contents/${enc(path)}?ref=${encodeURIComponent(branch)}`);
  if (r.status === 404) return null;
  if (r.status >= 300) throw new Error(`GitHub: reading ${path}: ${(r.data && r.data.message) || r.status}`);
  return r.data;
}
async function putFile(branch, path, content, message, sha) {
  const r = await gh("PUT", `/repos/${NC.repo}/contents/${enc(path)}`, { message, content: b64(content), branch, sha });
  if (r.status >= 300) throw new Error(`GitHub: writing ${path}: ${(r.data && r.data.message) || r.status}`);
}
function addReexport(init, id, cls) {
  const line = `from .${id} import ${cls}`;
  if (init.includes(line)) return init;
  let out = init.includes("# END dagster-component managed re-exports")
    ? init.replace("# END dagster-component managed re-exports", `${line}\n# END dagster-component managed re-exports`)
    : init.replace(/\s*$/, "\n") + line + "\n";
  return out.replace(/__all__\s*=\s*\[([^\]]*)\]/, (m, inner) => inner.includes(`"${cls}"`) ? m : `__all__ = [${inner.trim() ? inner.replace(/\s*$/, "") + ", " : ""}"${cls}"]`);
}
async function vendorInto(branch, entry, changed) {
  const root = NC.vendor.components_path.replace(/\/$/, "");
  const dir = `${root}/${entry.id}`;
  if (await getFile(branch, `${dir}/component.py`)) return;
  for (const name of ["__init__.py", "component.py", "schema.json", "README.md", "example.yaml", "requirements.txt"]) {
    const r = await fetch(`${NC.registry_url}/${entry.path}/${name}`);
    if (!r.ok) { if (name === "component.py") throw new Error(`could not read ${entry.id}/component.py from the registry`); continue; }
    await putFile(branch, `${dir}/${name}`, await r.text(), `Vendor ${entry.id} from the community registry`);
    changed.push(`${dir}/${name}`);
  }
  const initPath = `${root}/__init__.py`;
  const init = await getFile(branch, initPath);
  const before = init ? Buffer.from(init.content, "base64").toString("utf8") : "";
  const after = addReexport(before, entry.id, className(entry.component_type));
  if (after !== before) { await putFile(branch, initPath, after, `Export ${className(entry.component_type)}`, init && init.sha); changed.push(initPath); }
}
// Who asked for it. The PR is opened with the host's token (a bot or service account), and the host's sign-in doesn't pass
// the visitor's identity to functions, so the form asks. Shown in the PR as typed into the form, not as verified.
function requester(body) {
  const r = body.requested_by || {};
  const handle = String(r.github || "").trim().replace(/^@/, ""), note = String(r.note || "").trim().slice(0, 500);
  const errors = [];
  if (handle && !/^[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?$/.test(handle)) errors.push(`Requested by: "${handle.slice(0, 40)}" is not a GitHub username`);
  return { handle, note, errors };
}
const requesterLines = (who) => (who.handle || who.note ? ["**Requested by**: " + (who.handle ? `@${who.handle}` : "(no username given)") +
  " (typed into the form; not verified)" + (who.note ? `\n> ${who.note.replace(/\n/g, "\n> ")}` : ""), ""] : []);

async function openPr(b) {
  const base = await gh("GET", `/repos/${NC.repo}/git/ref/heads/${enc(NC.base_branch)}`);
  if (base.status >= 300) throw new Error(`GitHub: base branch ${NC.base_branch}: ${(base.data && base.data.message) || base.status}`);
  const defsFile = `${NC.defs_path.replace(/\/$/, "")}/${b.name}/defs.yaml`;
  if (await getFile(NC.base_branch, defsFile)) throw Object.assign(new Error(`${defsFile} already exists on ${NC.base_branch}: pick another check name`), { status: 409 });
  const branch = `${NC.branch_prefix}${b.name}-${Date.now().toString(36)}`;
  const made = await gh("POST", `/repos/${NC.repo}/git/refs`, { ref: `refs/heads/${branch}`, sha: base.data.object.sha });
  if (made.status >= 300) throw new Error(`GitHub: creating ${branch}: ${(made.data && made.data.message) || made.status}`);
  const changed = [defsFile];
  await putFile(branch, defsFile, b.yaml, `Add check ${b.name} on ${b.key}`);
  if (NC.vendor) for (const e of b.entries) await vendorInto(branch, e, changed);
  const body = [`Adds a **${b.kind.label}** check, \`${b.name}\`, on \`${b.key}\` (\`enhanced_data_quality_checks\` from the community component registry).`, "",
    ...requesterLines(b.who), "**Files**", ...changed.map((f) => `- \`${f}\``), "", "**defs.yaml**", "```yaml", b.yaml.trim(), "```", "",
    ...(b.env && b.env.length ? ["**Env vars to set in Dagster+ before it runs**", ...b.env.map((e) => `- \`${e}\``), ""] : []),
    ...(() => { const pip = [...new Set(b.entries.flatMap((e) => e.pip || []))]; return pip.length ? [`**Python packages it needs**: ${pip.map((x) => "`" + x + "`").join(", ")}`, ""] : []; })(),
    "It shows up on the data quality monitor once this is merged and deployed.", "", "_Opened from the data quality monitor's New check tab._"].join("\n");
  const pr = await gh("POST", `/repos/${NC.repo}/pulls`, { title: `Add check ${b.name} on ${b.key}`, head: branch, base: NC.base_branch, body });
  if (pr.status >= 300) {
    // The branch and its commits are in place; only opening the pull request failed (typically a token without
    // "Pull requests: write"). Hand back a link that opens GitHub's own "Open a pull request" page for that branch.
    const q = new URLSearchParams({ expand: "1", title: `Add check ${b.name} on ${b.key}` });
    if (body.length < 6000) q.set("body", body);
    return { pr_url: null, branch, files: changed, pr_error: String((pr.data && pr.data.message) || pr.status),
             compare_url: `https://github.com/${NC.repo}/compare/${enc(NC.base_branch)}...${enc(branch)}?${q}` };
  }
  return { pr_url: pr.data.html_url, pr_number: pr.data.number, branch, files: changed };
}

async function handle(body) {
  const b = await build(body);
  const who = requester(body);
  b.errors.push(...who.errors);
  b.who = who;
  if (b.errors.length) return [400, { error: b.errors.join("; "), errors: b.errors }];
  const path = `${NC.defs_path.replace(/\/$/, "")}/${b.name}/defs.yaml`;
  if (body.preview) return [200, { yaml: b.yaml, path, name: b.name }];
  return [200, Object.assign({ yaml: b.yaml, path, name: b.name }, await openPr(b))];
}

module.exports = async function handler(req, res) {
  try {
    if (!D.CFG.new_check) return D.send(res, 404, { error: "The New check tab is not enabled." });
    if (req.method === "GET") {
      const q = req.query || {};
      if (q.asset) {
        const cols = await columns(String(q.asset));
        return cols ? D.send(res, 200, { columns: cols }) : D.send(res, 404, { error: "no such asset" });
      }
      const [list, res_] = await Promise.all([assets(), resources().catch(() => ({}))]);
      return D.send(res, 200, { kinds: kindsForPage(), assets: list, resources: res_, connections: connectionsForPage(), database_resource_key: NC.database_resource_key || null });
    }
    if (req.method !== "POST") { res.setHeader("Allow", "GET, POST"); return D.send(res, 405, { error: "method not allowed" }); }
    if (!D.sameOrigin(req)) return D.send(res, 403, { error: "cross-origin request refused" });
    const out = await handle(D.readBody(req));
    D.send(res, out[0], out[1]);
  } catch (e) {
    D.send(res, e.status || 502, { error: D.errMsg(e) });
  }
};
module.exports.handle = handle;
module.exports.KINDS = KINDS;
module.exports.OFFERED = OFFERED;
module.exports.yaml = yaml;
"""

RUN_JS = r"""// api/run.js -- written by the asset_check_monitor_site component.
// POST {asset_key, check_name} -> executes that one check (only checks the page monitors), returns {run_id, run_url}.
// GET  ?run_id=...             -> {status, log} of a run: the page follows the run it launched and streams its log (after=cursor).
const D = require("./_dagster.js");

const LAUNCH = `mutation CheckLaunch($p: ExecutionParams!) { launchRun(executionParams: $p) { __typename
  ... on LaunchRunSuccess { run { runId status } }
  ... on RunConfigValidationInvalid { errors { message } }
  ... on Error { message } } }`;
const STATUS = `query CheckRunStatus($id: ID!) { runOrError(runId: $id) { __typename ... on Run { status startTime endTime } ... on Error { message } } }`;

function selector(node, check) {
  const jobs = check.jobNames || [];
  const job = jobs.find((j) => j.startsWith("__ASSET_JOB")) || jobs[0];
  if (!job) throw new Error(`no job can execute ${check.name}`);
  // A check that can't run on its own (it is computed in the same step as its asset) runs with its asset.
  const alone = check.canExecuteIndividually !== "REQUIRES_MATERIALIZATION";
  return { repositoryLocationName: node.repository.location.name, repositoryName: node.repository.name, jobName: job,
           assetSelection: alone ? [] : [{ path: node.assetKey.path }],
           assetCheckSelection: [{ assetKey: { path: node.assetKey.path }, name: check.name }] };
}

async function launch(body) {
  if (!D.CFG.run_now) return [403, { error: "Run now is turned off for this page." }];
  const asset = D.keyStr(D.keyPath(body.asset_key));
  const name = String(body.check_name || "");
  if (!asset || !name) return [400, { error: "asset_key and check_name are required" }];
  const items = await D.selectedChecks();
  const item = items.find((it) => D.keyStr(it.node.assetKey.path) === asset && it.check.name === name);
  if (!item) return [403, { error: `${asset}:${name} is not one of the monitored checks` }];
  const p = { selector: selector(item.node, item.check), mode: "default",
              executionMetadata: { tags: [{ key: "dagster/from_ui", value: "true" }, { key: "monitor/launched_by", value: "asset_check_monitor_site" }] } };
  const data = await D.gql(LAUNCH, { p });
  const out = data.launchRun || {};
  if (out.__typename !== "LaunchRunSuccess") {
    const msg = out.message || (out.errors || []).map((e) => e.message).join("; ") || out.__typename;
    return [502, { error: `Dagster+ did not launch the run: ${msg}` }];
  }
  return [200, { run_id: out.run.runId, status: out.run.status, run_url: `${D.CFG.ui_url}/runs/${out.run.runId}`,
                 with_asset: p.selector.assetSelection.length > 0 }];
}

const LOGS = `query MonitorRunLogs($id: ID!, $after: String) { logsForRun(runId: $id, afterCursor: $after, limit: 500) { __typename
  ... on EventConnection { cursor hasMore events { __typename ... on MessageEvent { message timestamp level stepKey eventType } } }
  ... on PythonError { message } ... on RunNotFoundError { message } } }`;

// The run's structured event log after `after` (the cursor the page got last time), for the live log under Run now.
async function logs(id, after) {
  const data = await D.gql(LOGS, { id, after: after || null });
  const c = data.logsForRun || {};
  if (c.__typename !== "EventConnection") return { events: [], cursor: after || null };
  // Dagster records its structured events (step start, materialization, success...) at DEBUG; drop DEBUG only for
  // plain log lines (no eventType). An event without a message is labelled by its type (RUN_ENQUEUED -> "Run enqueued").
  const label = (t) => String(t || "").replace(/Event$/, "").replace(/_/g, " ").toLowerCase().replace(/^\w/, (x) => x.toUpperCase());
  const events = (c.events || []).filter((e) => e.eventType || e.level !== "DEBUG").map((e) => ({
    t: e.timestamp, level: e.level, step: e.stepKey || null, type: e.eventType || e.__typename,
    msg: String(e.message || label(e.eventType || e.__typename)).slice(0, 4000) }));
  return { events, cursor: c.cursor || after || null, more: !!c.hasMore };
}

async function status(id, after) {
  if (!/^[0-9a-f-]{8,64}$/i.test(id)) return [400, { error: "run_id is required" }];
  if (after && !/^[A-Za-z0-9_=+\/:.-]{1,200}$/.test(after)) return [400, { error: "bad cursor" }];
  const [data, log] = await Promise.all([D.gql(STATUS, { id }), logs(id, after).catch(() => null)]);
  const r = data.runOrError || {};
  if (r.__typename !== "Run") return [404, { error: r.message || "run not found" }];
  return [200, { status: r.status, start: r.startTime, end: r.endTime, run_url: `${D.CFG.ui_url}/runs/${id}`, log }];
}

module.exports = async function handler(req, res) {
  try {
    let out;
    if (req.method === "POST") out = D.sameOrigin(req) ? await launch(D.readBody(req)) : [403, { error: "cross-origin request refused" }];
    else if (req.method === "GET") out = await status(String((req.query || {}).run_id || ""), String((req.query || {}).after || ""));
    else { res.setHeader("Allow", "GET, POST"); out = [405, { error: "method not allowed" }]; }
    D.send(res, out[0], out[1]);
  } catch (e) {
    D.send(res, 502, { error: D.errMsg(e) });
  }
};
module.exports.launch = launch;
module.exports.selector = selector;
"""


# =====================================================================================================================
# The page: one index.html, hash routes, live data from the functions above.
# =====================================================================================================================

SUBSCRIBE_JS = r"""// api/subscribe.js -- written by the asset_check_monitor_site component. The Notify me button's server side: it writes a
// failure_alert_sensor defs.yaml for one asset or check and one of the configured channels, and opens a pull request.
// GET -> the channels people can pick. POST {kind, asset, check?, channel, email?, notify_on_recovery, requested_by, preview}.
const D = require("./_dagster.js");
const SC = D.CFG.subscriptions || {};
const GH = "https://api.github.com";

const slug = (s) => String(s).toLowerCase().replace(/[^a-z0-9]+/g, "_").replace(/^_+|_+$/g, "").slice(0, 60);
const KEY = /^[A-Za-z0-9_.-]+(\/[A-Za-z0-9_.-]+)*$/;
const NAME = /^[A-Za-z0-9_.-]+$/;
const EMAIL = /^[^\s@<>"',;]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$/;

function channelsForPage() {
  return Object.entries(SC.channels || {}).map(([id, c]) => ({ id, label: c.label, ask_email: !!c.ask_email,
    kinds: ["slack", "teams", "email"].filter((k) => c[k]) }));
}

// Who asked for it, as typed into the form (the PR is opened with the host's token, not the visitor's).
function requester(body) {
  const r = body.requested_by || {};
  const handle = String(r.github || "").trim().replace(/^@/, ""), note = String(r.note || "").trim().slice(0, 500);
  const errors = [];
  if (handle && !/^[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?$/.test(handle)) errors.push(`Requested by: "${handle.slice(0, 40)}" is not a GitHub username`);
  return { handle, note, errors };
}

// YAML with JSON-quoted scalars and flow-style blocks: valid YAML, and nothing typed into the form can break out of a value.
const q = (v) => JSON.stringify(v);
function build(body) {
  const errors = [];
  const kind = body.kind === "check" ? "check" : body.kind === "asset" ? "asset" : null;
  const asset = String(body.asset || "").trim(), check = String(body.check || "").trim();
  if (!kind) errors.push("kind must be asset or check");
  if (!KEY.test(asset)) errors.push("asset: not an asset key");
  if (kind === "check" && !NAME.test(check)) errors.push("check: not a check name");
  const chId = String(body.channel || ""), ch = (SC.channels || {})[chId];
  if (!ch) errors.push("pick a channel");
  let email = null;
  if (ch && ch.ask_email) {
    email = String(body.email || "").trim();
    if (!EMAIL.test(email)) errors.push("email: enter your email address");
    else if (SC.allowed_email_domains && SC.allowed_email_domains.length &&
             !SC.allowed_email_domains.some((d) => email.toLowerCase().endsWith("@" + d.toLowerCase()))) errors.push(`email: use an address at ${SC.allowed_email_domains.join(" or ")}`);
  }
  const who = requester(body);
  errors.push(...who.errors);
  if (errors.length) return { errors };
  const target = kind === "check" ? `${asset}:${check}` : asset;
  const folder = (SC.folder_prefix || "") + slug(kind === "check" ? `${asset}_${check}` : asset) + "_" + slug(chId) + (who.handle ? "_" + slug(who.handle) : "");
  const recover = body.notify_on_recovery == null ? !!SC.notify_on_recovery : !!body.notify_on_recovery;
  const lines = [`# Failure alerts for ${kind} ${target} to ${ch.label}. Asked for with the monitor site's Notify me button` +
                 (who.handle ? ` by @${who.handle}` : "") + ".", `type: ${SC.component_type}`, "attributes:",
                 `  sensor_name: ${folder}`, kind === "check" ? `  checks: [${q(target)}]` : `  assets: [${q(target)}]`,
                 `  notify_on_recovery: ${recover}`];
  if (D.CFG.ui_url) lines.push(`  ui_url: ${q(D.CFG.ui_url)}`);
  if (who.handle) lines.push(`  requested_by: ${q("@" + who.handle)}`);
  for (const k of ["slack", "teams", "email"]) {
    if (!ch[k]) continue;
    const block = Object.assign({}, ch[k]);
    if (k === "email" && email) block.to = [email];
    lines.push(`  ${k}: ${q(block)}`);
  }
  return { errors: [], yaml: lines.join("\n") + "\n", folder, target, kind, channel: ch, who, path: `${SC.defs_path.replace(/\/$/, "")}/${folder}/defs.yaml` };
}

async function gh(method, path, body) {
  const token = process.env[SC.github_token_env_var];
  if (!token) throw Object.assign(new Error(`${SC.github_token_env_var} is not set on the host`), { status: 500 });
  const r = await fetch(`${GH}${path}`, { method, headers: { Authorization: `Bearer ${token}`, Accept: "application/vnd.github+json",
    "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "dagster-monitor-site", "Content-Type": "application/json" },
    body: body ? JSON.stringify(body) : undefined });
  const text = await r.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch (e) { data = { message: text.slice(0, 200) }; }
  return { status: r.status, data };
}
const enc = (p) => p.split("/").map(encodeURIComponent).join("/");

async function openPr(b) {
  const base = await gh("GET", `/repos/${SC.repo}/git/ref/heads/${enc(SC.base_branch)}`);
  if (base.status >= 300) throw new Error(`GitHub: base branch ${SC.base_branch}: ${(base.data && base.data.message) || base.status}`);
  const existing = await gh("GET", `/repos/${SC.repo}/contents/${enc(b.path)}?ref=${encodeURIComponent(SC.base_branch)}`);
  if (existing.status === 200) throw Object.assign(new Error(`Already subscribed: ${b.path} exists on ${SC.base_branch}`), { status: 409 });
  const branch = `${SC.branch_prefix}${b.folder}-${Date.now().toString(36)}`;
  const made = await gh("POST", `/repos/${SC.repo}/git/refs`, { ref: `refs/heads/${branch}`, sha: base.data.object.sha });
  if (made.status >= 300) throw new Error(`GitHub: creating ${branch}: ${(made.data && made.data.message) || made.status}`);
  const title = `Notify ${b.channel.label} when ${b.target} fails`;
  const put = await gh("PUT", `/repos/${SC.repo}/contents/${enc(b.path)}`, { message: title, content: Buffer.from(b.yaml, "utf8").toString("base64"), branch });
  if (put.status >= 300) throw new Error(`GitHub: writing ${b.path}: ${(put.data && put.data.message) || put.status}`);
  const body = [`Adds a failure alert: **${b.channel.label}** is told when ${b.kind} \`${b.target}\` fails` +
    (b.yaml.includes("notify_on_recovery: true") ? " and when it recovers" : "") + " (`failure_alert_sensor` from the community component registry).", "",
    ...(b.who.handle || b.who.note ? ["**Requested by**: " + (b.who.handle ? `@${b.who.handle}` : "(no username given)") + " (typed into the form; not verified)" +
      (b.who.note ? `\n> ${b.who.note.replace(/\n/g, "\n> ")}` : ""), ""] : []),
    "**File**", `- \`${b.path}\``, "", "**defs.yaml**", "```yaml", b.yaml.trim(), "```", "",
    "The sensor starts running when this is merged and deployed. To unsubscribe, delete the file.", "", "_Opened from the monitor site's Notify me button._"].join("\n");
  const pr = await gh("POST", `/repos/${SC.repo}/pulls`, { title, head: branch, base: SC.base_branch, body });
  if (pr.status >= 300) {
    const qs = new URLSearchParams({ expand: "1", title });
    if (body.length < 6000) qs.set("body", body);
    return { pr_url: null, branch, pr_error: String((pr.data && pr.data.message) || pr.status),
             compare_url: `https://github.com/${SC.repo}/compare/${enc(SC.base_branch)}...${enc(branch)}?${qs}` };
  }
  return { pr_url: pr.data.html_url, pr_number: pr.data.number, branch };
}

async function handle(body) {
  const b = build(body);
  if (b.errors.length) return [400, { error: b.errors.join("; "), errors: b.errors }];
  if (body.preview) return [200, { yaml: b.yaml, path: b.path }];
  return [200, Object.assign({ yaml: b.yaml, path: b.path }, await openPr(b))];
}

module.exports = async function handler(req, res) {
  try {
    if (!D.CFG.subscriptions) return D.send(res, 404, { error: "Notify me is not enabled." });
    if (req.method === "GET") return D.send(res, 200, { channels: channelsForPage(), repo: SC.repo, base_branch: SC.base_branch });
    if (req.method !== "POST") { res.setHeader("Allow", "GET, POST"); return D.send(res, 405, { error: "method not allowed" }); }
    if (!D.sameOrigin(req)) return D.send(res, 403, { error: "cross-origin request refused" });
    const out = await handle(D.readBody(req));
    D.send(res, out[0], out[1]);
  } catch (e) {
    D.send(res, e.status || 502, { error: D.errMsg(e) });
  }
};
module.exports.build = build;
module.exports.handle = handle;
"""

PAGE_HTML = r"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>__TITLE__</title>
<script type="application/json" id="cfg">__PAGECFG__</script>
<style>
/*__FONTS__*/
:root{--accent:#4f46e5;--on-accent:#fff;--accent-text:var(--accent);--font:Inter,-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;--bg:#f7f8fa;--card:#fff;--border:#e4e7ec;--text:#101828;--muted:#667085;--soft:#f2f4f7;
--ok:#12b76a;--okbg:#ecfdf3;--bad:#f04438;--badbg:#fef3f2;--warn:#f79009;--warnbg:#fffaeb;--run:#2e90fa;--runbg:#eff8ff;--none:#98a2b3}
html[data-theme=dark]{--bg:#0c111d;--card:#161b26;--border:#2a3242;--text:#f5f5f6;--muted:#94969c;--soft:#1f242f;
--okbg:#053321;--badbg:#55160c;--warnbg:#4e1d09;--runbg:#102a56}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:14px/1.5 var(--font)}
a{color:var(--accent-text);text-decoration:none}a:hover{text-decoration:underline}
header{background:var(--card);border-bottom:1px solid var(--border);position:sticky;top:0;z-index:5}
.bar{max-width:1280px;margin:0 auto;padding:0 24px;display:flex;align-items:center;gap:22px;height:58px}
.brand{font-weight:700;font-size:16px;display:flex;align-items:center;gap:10px}.brand i{width:10px;height:10px;border-radius:3px;background:var(--accent);display:inline-block}.brand img{max-height:26px;max-width:min(240px,45vw)}
html[data-theme=dark] .brand img.plate{background:#fff;box-shadow:0 0 0 4px #fff;border-radius:2px}
.brand small{color:var(--muted);font-weight:500;font-size:13px}
nav{display:flex;gap:4px;height:100%}nav a{display:flex;align-items:center;padding:0 12px;color:var(--muted);font-weight:600;border-bottom:2px solid transparent}
nav a:hover{color:var(--text);text-decoration:none}nav a.on{color:var(--text);border-bottom-color:var(--accent)}
.navx{display:flex;align-items:center;gap:8px}.sites{position:relative}.sites summary{list-style:none;cursor:pointer}.sites summary::-webkit-details-marker{display:none}.sites[open] summary{border-color:var(--accent)}.sites .menu{position:absolute;right:0;top:calc(100% + 6px);min-width:190px;background:var(--card);border:1px solid var(--border);border-radius:10px;box-shadow:0 8px 24px rgba(0,0,0,.12);padding:6px;z-index:10}.sites .menu a{display:flex;justify-content:space-between;gap:12px;padding:8px 10px;border-radius:7px;color:var(--text);font-weight:600}.sites .menu a:hover{background:var(--bg);text-decoration:none}.sites .menu a span{color:var(--muted)}.btn.primary.on{box-shadow:0 0 0 3px color-mix(in srgb,var(--accent) 25%,transparent)}
.right{margin-left:auto;display:flex;gap:10px;align-items:center;color:var(--muted);font-size:13px}
main{max-width:1280px;margin:0 auto;padding:24px}
h1{font-size:22px;margin:0 0 4px}h2{font-size:16px;margin:0 0 12px}.sub{color:var(--muted);margin:0 0 20px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;margin-bottom:18px}
.kpi{background:var(--card);border:1px solid var(--border);border-radius:12px;padding:14px 16px}.kpi .l{color:var(--muted);font-size:12.5px;font-weight:600}
.kpi .v{font-size:26px;font-weight:750;letter-spacing:-.02em;margin-top:2px}.kpi .s{color:var(--muted);font-size:12.5px}
.kpi.bad .v{color:var(--bad)}.kpi.ok .v{color:var(--ok)}
.grid2{display:grid;grid-template-columns:2fr 1fr;gap:14px;margin-bottom:14px}@media(max-width:900px){.grid2{grid-template-columns:1fr!important}}
.card{background:var(--card);border:1px solid var(--border);border-radius:12px;padding:16px 18px;margin-bottom:14px;min-width:0}
.grid2>.card{margin-bottom:0}
table{width:100%;border-collapse:collapse}th{text-align:left;color:var(--muted);font-size:12px;font-weight:600;text-transform:uppercase;letter-spacing:.04em;padding:8px 10px;border-bottom:1px solid var(--border);white-space:nowrap}
td{padding:10px;border-bottom:1px solid var(--border);vertical-align:middle}tr:last-child td{border-bottom:0}tr.click{cursor:pointer}tr.click:hover td{background:var(--soft)}
.pill{display:inline-flex;align-items:center;gap:6px;padding:2px 9px;border-radius:999px;font-size:12px;font-weight:650;white-space:nowrap}
.pill::before{content:"";width:7px;height:7px;border-radius:50%;background:currentColor}
.healthy,.SUCCESS,.passing{background:var(--okbg);color:var(--ok)}.failing,.FAILURE,.CANCELED,.error{background:var(--badbg);color:var(--bad)}
.syncing,.running,.STARTED,.STARTING,.QUEUED,.NOT_STARTED,.CANCELING{background:var(--runbg);color:var(--run)}.never{background:var(--soft);color:var(--none)}
.paused,.warning{background:var(--warnbg);color:var(--warn)}
.tag{display:inline-block;font-size:11.5px;padding:1px 7px;border-radius:6px;background:var(--soft);color:var(--muted);margin:1px 3px 1px 0}
.muted{color:var(--muted)}.small{font-size:12.5px}.mono{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12.5px}.nowrap{white-space:nowrap}
.btn{display:inline-flex;align-items:center;gap:6px;border:1px solid var(--border);background:var(--card);color:var(--text);border-radius:8px;padding:6px 12px;font:inherit;font-weight:600;cursor:pointer;white-space:nowrap}
.btn:hover{border-color:var(--accent);text-decoration:none}.btn.primary{background:var(--accent);border-color:var(--accent);color:var(--on-accent)}.btn:disabled{opacity:.6;cursor:default}
.hist{display:inline-flex;gap:2px;align-items:flex-end;height:22px}.hist i{display:block;width:6px;border-radius:2px;background:var(--none);height:40%}
.hist i.SUCCESS{background:var(--ok);height:100%}.hist i.FAILURE,.hist i.CANCELED{background:var(--bad);height:100%}.hist i.o{background:var(--run);height:70%}
.filters{display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin-bottom:12px}
input[type=search],input[type=text],input[type=number],select,textarea{border:1px solid var(--border);background:var(--card);color:var(--text);border-radius:8px;padding:7px 10px;font:inherit}
input[type=search]{min-width:260px}textarea{width:100%;min-height:70px;font-family:ui-monospace,Menlo,monospace;font-size:12.5px}
.chip{border:1px solid var(--border);background:var(--card);color:var(--muted);border-radius:999px;padding:4px 12px;cursor:pointer;font:inherit;font-size:13px}.chip.on{background:var(--accent);border-color:var(--accent);color:var(--on-accent)}
.runlog{background:#0d1117;color:#c9d1d9;border-radius:10px;padding:10px 12px;max-height:340px;overflow:auto;font:12px/1.5 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
.runlog .l{white-space:pre-wrap;word-break:break-word}.runlog .ts{color:#6e7681}.runlog .st{color:#79c0ff}.runlog .ERROR,.runlog .CRITICAL{color:#ff7b72}.runlog .WARNING{color:#d29922}.runlog .ok{color:#3fb950}
.err{background:var(--badbg);color:var(--bad);border-radius:10px;padding:10px 14px;margin:10px 0;white-space:pre-wrap;word-break:break-word}
.note{background:var(--runbg);color:var(--text);border-radius:10px;padding:10px 14px;margin:10px 0;white-space:pre-wrap}
pre.code{background:var(--soft);border-radius:8px;padding:12px;overflow:auto;font-size:12.5px;margin:0;white-space:pre-wrap;word-break:break-word}
.meta{display:grid;grid-template-columns:minmax(140px,220px) 1fr;gap:6px 14px}.meta .k{color:var(--muted)}
.tree div{padding:3px 0}.crumbs{color:var(--muted);margin-bottom:8px}.empty{color:var(--muted);padding:24px 0;text-align:center}
.picker{max-height:520px;overflow:auto;border:1px solid var(--border);border-radius:10px}.picker div{padding:9px 12px;border-bottom:1px solid var(--border);cursor:pointer}
.picker div:hover,.picker div.on{background:var(--soft)}.picker b{display:block}.field{margin-bottom:12px}.field label{display:block;font-weight:600;margin-bottom:3px}
.field .d{color:var(--muted);font-size:12.5px;margin-bottom:4px}.field input[type=text],.field input[type=number],.field select{width:100%}
details summary{cursor:pointer;font-weight:600;margin:8px 0}.req{color:var(--bad)}
.steps{display:flex;gap:6px;flex-wrap:wrap;margin:0 0 14px}.steps a{display:flex;align-items:center;gap:8px;padding:7px 14px 7px 8px;border-radius:999px;border:1px solid var(--border);background:var(--card);color:var(--muted);font-weight:600;cursor:pointer}
.steps a b{display:inline-flex;align-items:center;justify-content:center;width:22px;height:22px;border-radius:50%;background:var(--soft);font-size:12px}
.steps a.on{border-color:var(--accent);color:var(--text)}.steps a.on b{background:var(--accent);color:var(--on-accent)}.steps a.done b{background:var(--okbg);color:var(--ok)}.steps a.off{opacity:.5;cursor:default}.steps a:hover{text-decoration:none}
.wiz{}.wiz h3{font-size:13px;text-transform:uppercase;letter-spacing:.05em;color:var(--muted);margin:18px 0 8px}.wizhead{margin-bottom:12px;padding-bottom:10px;border-bottom:1px solid var(--border)}
.wizfoot{display:flex;justify-content:space-between;margin-top:18px;padding-top:14px;border-top:1px solid var(--border)}
.choices{display:flex;gap:8px;flex-wrap:wrap;margin:6px 0 16px}.choice{display:flex;flex-direction:column;align-items:flex-start;gap:2px;min-width:120px;text-align:left;border:1px solid var(--border);background:var(--card);color:var(--text);border-radius:10px;padding:9px 13px;font:inherit;cursor:pointer}
.choice:hover{border-color:var(--accent)}.choice.on{border-color:var(--accent);box-shadow:0 0 0 1px var(--accent) inset;background:var(--soft)}
.srcgrid{display:grid;grid-template-columns:repeat(auto-fill,minmax(230px,1fr));gap:8px;max-height:560px;overflow:auto}.srcgrid div[data-id]{border:1px solid var(--border);border-radius:10px;padding:10px 12px;cursor:pointer}.srcgrid div[data-id]:hover{border-color:var(--accent)}.srcgrid b{display:block}
.envin{display:flex;align-items:stretch}.envin span{display:flex;align-items:center;padding:0 9px;border:1px solid var(--border);border-right:0;border-radius:8px 0 0 8px;background:var(--soft);color:var(--muted);font-size:12px;font-family:ui-monospace,Menlo,monospace}.envin input{flex:1;border-radius:0 8px 8px 0!important;font-family:ui-monospace,Menlo,monospace}
.row{display:flex;gap:12px;flex-wrap:wrap}.row .field{flex:1;min-width:140px}.check{display:flex;gap:8px;align-items:center;margin-top:4px}.fname{font-weight:400;font-size:11.5px}
input[type=date],input[type=time]{border:1px solid var(--border);background:var(--card);color:var(--text);border-radius:8px;padding:6px 10px;font:inherit}
table.sum th{width:150px;text-transform:none;font-size:13px;letter-spacing:0;color:var(--muted)}
.choices.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(240px,1fr));gap:10px}.choices.grid .choice{min-width:0;height:100%;justify-content:flex-start}.choices.grid .choice b{margin-bottom:2px}.colpick{display:flex;flex-wrap:wrap;gap:6px}.colpick input{display:none}.colpick .chip{display:inline-flex;align-items:center}
.suffix{display:flex;align-items:center;gap:8px}.suffix input{max-width:180px}.suffix span{color:var(--muted)}
.spin{display:inline-block;width:12px;height:12px;border:2px solid currentColor;border-right-color:transparent;border-radius:50%;animation:s 1s linear infinite}@keyframes s{to{transform:rotate(360deg)}}
svg text{fill:var(--muted);font-size:11px}
.pv{max-height:420px;overflow:auto}
.minis{display:grid;grid-template-columns:repeat(auto-fill,minmax(300px,1fr));gap:10px}.mini{border:1px solid var(--border);border-radius:10px;padding:8px 10px}
.sev{font-size:11px;font-weight:700;letter-spacing:.04em;padding:1px 6px;border-radius:5px;border:1px solid var(--border)}.sev.ERROR{color:var(--bad)}.sev.WARN{color:var(--warn)}
.blk{font-size:11px;font-weight:700;padding:1px 6px;border-radius:5px;background:var(--text);color:var(--bg)}
.hist i.passing{background:var(--ok);height:100%}.hist i.failing{background:var(--bad);height:100%}.hist i.warning{background:var(--warn);height:100%}.hist i.errored{background:var(--bad);height:55%}
.errored{background:var(--badbg);color:var(--bad)}.skipped{background:var(--soft);color:var(--none)}
.open{background:var(--badbg);color:var(--bad)}.resolved{background:var(--okbg);color:var(--ok)}
.oc{display:inline-flex;gap:2px;vertical-align:middle}.oc i{display:block;width:8px;height:18px;border-radius:2px;background:var(--none)}.oc i.passing{background:var(--ok)}.oc i.failing,.oc i.errored{background:var(--bad)}.oc i.warning{background:var(--warn)}
.flip{display:inline-block;height:8px;border-radius:4px;background:var(--warn);vertical-align:middle}
.thr{display:flex;flex-wrap:wrap;gap:6px}.thr span{background:var(--soft);border-radius:6px;padding:2px 8px;font-size:12.5px}.thr b{font-weight:650}
</style></head>
<body>
<header><div class="bar"><div class="brand"><i id="dot"></i><span id="title"></span><small id="tagline"></small></div>
<nav id="nav"></nav><div class="right"><span id="updated"></span><span class="navx" id="navx"></span><button class="btn" id="refresh" title="Reload">&#8635;</button><button class="btn" id="theme" title="Theme">&#9680;</button></div></div></header>
<main id="main"><div class="empty"><span class="spin"></span> Loading…</div></main>
<script>
(function () {
  var CFG = JSON.parse(document.getElementById("cfg").textContent);
  var BAND = CFG.band;

  // ---- expected band (the same rule on the server and in the page) ------------------------------------------------------
  // For value i (values oldest first; null = none): the mean of the up-to-`window` values before it, plus or minus `sigmas`
  // standard deviations (at least 1% of the mean), once there are `min_points` of them. Never below 0 for values that never were.
  function expectedBand(vals, i, o) {
    if (!o) return null;
    var prev = [];
    for (var j = i - 1; j >= 0 && prev.length < o.window; j--) if (typeof vals[j] === "number" && isFinite(vals[j])) prev.push(vals[j]);
    if (prev.length < Math.max(2, o.min_points)) return null;
    var mean = prev.reduce(function (s, v) { return s + v; }, 0) / prev.length;
    var sd = Math.sqrt(prev.reduce(function (s, v) { return s + (v - mean) * (v - mean); }, 0) / (prev.length - 1));
    var half = Math.max(o.sigmas * sd, Math.abs(mean) * 0.01);
    var lo = mean - half;
    if (lo < 0 && prev.every(function (v) { return v >= 0; })) lo = 0;
    return { lo: lo, hi: mean + half, mean: mean, n: prev.length };
  }
  // "low" | "high" | "ok", or null when there's no band (too little history) or no value.
  function bandVerdict(v, b) { return !b || typeof v !== "number" ? null : v < b.lo ? "low" : v > b.hi ? "high" : "ok"; }

  // ---- charts with an expected band -------------------------------------------------------------------------------------
  // pts: [{t, v, color?, note?}] oldest first. Draws the band each point was judged against (shaded), the values, and
  // opts.lines ([label, value], e.g. configured thresholds) dashed. Points outside their band are red unless given a color.
  function bnum(v) {  // band bounds and axis labels: whole numbers from 100 up, else 3 significant digits
    if (v == null || !isFinite(v)) return "—";
    var a = Math.abs(v);
    return num(a >= 100 ? Math.round(v) : a >= 1 ? Math.round(v * 100) / 100 : Number(v.toPrecision(3)));
  }
  function bandChart(pts, opts) {
    opts = opts || {};
    pts = pts.filter(function (p) { return typeof p.v === "number" && isFinite(p.v); });
    if (pts.length < 2) return "";
    var vals = pts.map(function (p) { return p.v; });
    var bands = pts.map(function (p, i) { return expectedBand(vals, i, BAND); });
    var next = expectedBand(vals, vals.length, BAND);
    var lines = [];  // one line per value: thresholds that share one (threshold and expected_min, say) share a label
    (opts.lines || []).forEach(function (l) {
      if (typeof l[1] !== "number" || !isFinite(l[1])) return;
      var same = lines.filter(function (x) { return x[1] === l[1]; })[0];
      if (same) same[0] += " / " + l[0]; else lines.push([l[0], l[1]]);
    });
    var all = vals.concat(lines.map(function (l) { return l[1]; }));
    bands.concat([next]).forEach(function (b) { if (b) all.push(b.lo, b.hi); });
    var lo = Math.min.apply(null, all), hi = Math.max.apply(null, all);
    if (hi === lo) { hi += Math.abs(hi) * 0.05 || 1; lo -= Math.abs(lo) * 0.05 || 1; }
    var w = opts.width || 640, h = opts.height || 190, L = 54, R = 14, T = 12, B = 24, n = pts.length;
    var X = function (i) { return L + (i / n) * (w - L - R); }, Y = function (v) { return T + (1 - (v - lo) / (hi - lo)) * (h - T - B); };
    var out = '<svg viewBox="0 0 ' + w + " " + h + '" width="100%" role="img" aria-label="' + esc(opts.label || "value") + ' over time">';
    [lo, (lo + hi) / 2, hi].forEach(function (v) { out += '<text x="' + (L - 6) + '" y="' + (Y(v) + 4) + '" text-anchor="end">' + bnum(v) + "</text>"; });
    // the band: one polygon per run of consecutive points that have one, extended to the next (expected) slot
    var bs = bands.concat([next]), seg = [];
    var flush = function () {
      if (seg.length) {
        var top = seg.map(function (i) { return X(i) + "," + Y(bs[i].hi); }), bot = seg.slice().reverse().map(function (i) { return X(i) + "," + Y(bs[i].lo); });
        if (seg.length === 1) { top.push((X(seg[0]) + 6) + "," + Y(bs[seg[0]].hi)); bot.unshift((X(seg[0]) + 6) + "," + Y(bs[seg[0]].lo)); }
        out += '<polygon points="' + top.concat(bot).join(" ") + '" fill="var(--accent)" opacity=".12"/>';
      }
      seg = [];
    };
    bs.forEach(function (b, i) { if (b) seg.push(i); else flush(); });
    flush();
    if (next) out += '<line x1="' + X(n) + '" x2="' + X(n) + '" y1="' + Y(next.hi) + '" y2="' + Y(next.lo) + '" stroke="var(--accent)" stroke-width="2" opacity=".5"><title>Expected next: ' + esc(bnum(next.lo) + " to " + bnum(next.hi)) + "</title></line>";
    lines.forEach(function (l) {
      out += '<line x1="' + L + '" x2="' + (w - R) + '" y1="' + Y(l[1]) + '" y2="' + Y(l[1]) + '" stroke="var(--warn)" stroke-dasharray="5 4"/><text x="' + (w - R) + '" y="' + (Y(l[1]) - 4) + '" text-anchor="end">' + esc(l[0] + " " + bnum(l[1])) + "</text>";
    });
    out += '<polyline fill="none" stroke="var(--accent)" stroke-width="2" points="' + pts.map(function (p, i) { return X(i) + "," + Y(p.v); }).join(" ") + '"/>';
    pts.forEach(function (p, i) {
      var vd = bandVerdict(p.v, bands[i]), col = p.color || (vd === "low" || vd === "high" ? "var(--bad)" : "var(--accent)");
      var tip = abs(p.t) + ": " + bnum(p.v) + (bands[i] ? " (expected " + bnum(bands[i].lo) + " to " + bnum(bands[i].hi) + ")" : "") + (p.note ? " · " + p.note : "");
      out += '<circle cx="' + X(i) + '" cy="' + Y(p.v) + '" r="' + (vd === "low" || vd === "high" ? 5 : 3.5) + '" fill="' + col + '"' + (vd === "low" || vd === "high" ? ' stroke="var(--bad)" stroke-width="2"' : "") + "><title>" + esc(tip) + "</title></circle>";
    });
    out += '<text x="' + L + '" y="' + (h - 6) + '">' + esc(abs(pts[0].t)) + '</text><text x="' + X(n - 1) + '" y="' + (h - 6) + '" text-anchor="end">' + esc(abs(pts[n - 1].t)) + "</text>";
    return out + "</svg>" + (opts.legend === false ? "" : '<div class="small muted">' + bandLegend(next) + "</div>");
  }
  function bandLegend(next) {
    if (!BAND) return "Expected band off for this site.";
    return "Shaded: the expected band, the mean of the previous " + BAND.window + " values ± " + BAND.sigmas + "σ (after " + BAND.min_points + " values). Red: outside it." +
      (next ? " Expected next: <b>" + bnum(next.lo) + " to " + bnum(next.hi) + "</b>." : "");
  }
  // A small line with its latest band shaded, for tables.
  function spark(pts, band) {
    pts = pts.filter(function (p) { return typeof p.v === "number"; });
    if (pts.length < 2) return '<span class="muted small">—</span>';
    var w = 120, h = 28, vals = pts.map(function (p) { return p.v; }).concat(band ? [band.lo, band.hi] : []);
    var lo = Math.min.apply(null, vals), hi = Math.max.apply(null, vals); if (hi === lo) { hi += 1; lo -= 1; }
    var X = function (i) { return 2 + (i / (pts.length - 1)) * (w - 6); }, Y = function (v) { return 3 + (1 - (v - lo) / (hi - lo)) * (h - 6); };
    var last = pts[pts.length - 1], vd = bandVerdict(last.v, band);
    return '<svg viewBox="0 0 ' + w + " " + h + '" width="' + w + '" height="' + h + '" style="vertical-align:middle">' +
      (band ? '<rect x="0" width="' + w + '" y="' + Y(band.hi) + '" height="' + Math.max(1, Y(band.lo) - Y(band.hi)) + '" fill="var(--accent)" opacity=".13"/>' : "") +
      '<polyline fill="none" stroke="var(--accent)" stroke-width="1.5" points="' + pts.map(function (p, i) { return X(i) + "," + Y(p.v); }).join(" ") + '"/>' +
      '<circle cx="' + X(pts.length - 1) + '" cy="' + Y(last.v) + '" r="3" fill="' + (vd === "low" || vd === "high" ? "var(--bad)" : "var(--accent)") + '"/></svg>';
  }
  function offBand(vd, band) {
    return vd === "low" || vd === "high" ? '<div class="small" style="color:var(--bad)">' + (vd === "low" ? "&#9660; below" : "&#9650; above") + " expected (" + bnum(band.lo) + " to " + bnum(band.hi) + ")</div>" : "";
  }

  var THRESH = ["threshold", "expected_min", "expected_max", "min_value", "max_value", "min_rows", "max_rows", "lower_bound", "upper_bound",
    "expected", "required_percentage", "tolerance_pct", "allowed_failures", "significance_level", "max_null_percentage"];
  var OUTCOME_COLOR = { passing: "var(--ok)", warning: "var(--warn)", failing: "var(--bad)", errored: "var(--bad)" };
  function numOf(e) {
    var v = e.intValue != null ? Number(e.intValue) : e.floatValue != null ? Number(e.floatValue) : e.text != null && e.text !== "" && !isNaN(Number(e.text)) ? Number(e.text) : null;
    return v != null && isFinite(v) ? v : null;
  }
  // Every numeric value the check records, across its evaluations (oldest first): {label: [{t, v, color, note}]}.
  // Thresholds are drawn on the main chart instead; values that never change are left out.
  function numericSeries(E, skip) {
    var by = {}, order = [];
    E.slice().reverse().forEach(function (e) {
      (e.metadata || []).forEach(function (m) {
        var v = numOf(m);
        if (v == null || THRESH.indexOf(m.label) >= 0 || m.label === skip) return;
        if (!by[m.label]) { by[m.label] = []; order.push(m.label); }
        by[m.label].push({ t: e.timestamp, v: v, color: OUTCOME_COLOR[e.outcome], note: e.outcome });
      });
    });
    return order.filter(function (k) { return by[k].length >= 2 && by[k].some(function (p) { return p.v !== by[k][0].v; }); }).map(function (k) { return [k, by[k]]; });
  }
  var S = { who: { github: (function () { try { return localStorage.getItem("who") || ""; } catch (e) { return ""; } })(), note: "" }, state: null, error: null, loading: false, detail: {}, filter: { q: "", status: "", type: "" }, runs: {} };
  var $ = function (id) { return document.getElementById(id); };
  document.documentElement.style.setProperty("--accent", CFG.accent);
  document.documentElement.style.setProperty("--on-accent", CFG.on_accent);
  if (CFG.font) document.documentElement.style.setProperty("--font", CFG.font);
  if (CFG.logo) { var logo = document.createElement("img"); logo.src = CFG.logo; logo.alt = ""; if (CFG.logo_plate) logo.className = "plate"; $("dot").replaceWith(logo); }
  var theme = localStorage.getItem("monitor-theme") || CFG.theme;
  function applyTheme() {
    var dark = theme === "dark" || (theme === "auto" && window.matchMedia("(prefers-color-scheme: dark)").matches);
    document.documentElement.setAttribute("data-theme", dark ? "dark" : "light");
    document.documentElement.style.setProperty("--accent-text", CFG.accent_text[dark ? "dark" : "light"]);
  }
  applyTheme();
  $("theme").onclick = function () { theme = document.documentElement.getAttribute("data-theme") === "dark" ? "light" : "dark"; localStorage.setItem("monitor-theme", theme); applyTheme(); };
  $("title").textContent = CFG.title; $("tagline").textContent = CFG.tagline || ""; document.title = CFG.title;

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function now() { return Date.now() / 1000; }
  function rel(ts) {
    if (!ts) return "—";
    var d = ts - now(), a = Math.abs(d), u = a < 60 ? [a, "s"] : a < 3600 ? [a / 60, "m"] : a < 86400 ? [a / 3600, "h"] : [a / 86400, "d"];
    var t = Math.round(u[0]) + u[1];
    return d > 0 ? "in " + t : t + " ago";
  }
  function abs(ts) { return ts ? new Date(ts * 1000).toLocaleString() : ""; }
  function num(n) {
    if (n == null || n === "") return "—";
    if (typeof n !== "number") return esc(typeof n === "object" ? JSON.stringify(n) : n);
    if (!isFinite(n)) return String(n);
    if (Math.abs(n) >= 1e4) return n >= 1e9 ? (n / 1e9).toFixed(1) + "B" : n >= 1e6 ? (n / 1e6).toFixed(1) + "M" : (n / 1e3).toFixed(1) + "K";
    return Number.isInteger(n) ? n.toLocaleString() : (Math.round(n * 1000) / 1000).toString();
  }
  function pct(x) { return x == null ? "—" : Math.round(x * 1000) / 10 + "%"; }
  function dur(s) {
    if (s == null) return "—";
    s = Math.round(s); if (s < 60) return s + "s";
    if (s < 3600) return Math.floor(s / 60) + "m " + (s % 60) + "s";
    if (s < 86400) return Math.floor(s / 3600) + "h " + Math.floor((s % 3600) / 60) + "m";
    return Math.floor(s / 86400) + "d " + Math.floor((s % 86400) / 3600) + "h";
  }
  var LABEL = { passing: "Passing", failing: "Failing", warning: "Warning", errored: "Errored", running: "Running", skipped: "Skipped", never: "Never run" };
  function pill(status, label) { return '<span class="pill ' + esc(status) + '">' + esc(label || LABEL[status] || String(status).replace(/_/g, " ").toLowerCase()) + "</span>"; }
  function checkHref(c) { return "#/check/" + encodeURIComponent(c.asset) + "::" + encodeURIComponent(c.name); }
  function go(c) { return " onclick=\"location.hash='" + esc(checkHref(c)) + "'\""; }
  function uiAsset(key) { return S.state ? S.state.ui_url + "/assets/" + key : "#"; }
  function uiChecks(key) { return S.state ? S.state.ui_url + "/assets/" + key + "?view=checks" : "#"; }
  function uiRun(id) { return S.state ? S.state.ui_url + "/runs/" + id : "#"; }
  function flags(c) { return (c.blocking ? '<span class="blk" title="A failure stops downstream assets in the same run">BLOCKING</span> ' : "") + (c.severity ? '<span class="sev ' + esc(c.severity) + '">' + esc(c.severity) + "</span>" : ""); }
  function hist(h) {
    var items = (h || []).slice(0, 20).reverse();
    if (!items.length) return '<span class="muted small">no evaluations</span>';
    return '<span class="hist" title="Last ' + items.length + ' evaluations, oldest first">' + items.map(function (r) {
      return '<i class="' + esc(r.outcome) + '" title="' + esc(r.outcome + " · " + abs(r.timestamp) + (r.value != null ? " · " + r.value : "")) + '"></i>';
    }).join("") + "</span>";
  }
  function thr(t) {
    var ks = Object.keys(t || {});
    return ks.length ? '<span class="thr">' + ks.map(function (k) { return "<span>" + esc(k.replace(/_/g, " ")) + " <b>" + num(t[k]) + "</b></span>"; }).join("") + "</span>" : '<span class="muted">—</span>';
  }

  // ---- data ------------------------------------------------------------------------------------------------------
  function api(path, opts) {
    return fetch(path, opts).then(function (r) {
      return r.json().catch(function () { return { error: "HTTP " + r.status }; }).then(function (b) {
        if (!r.ok) throw new Error(b.error || "HTTP " + r.status);
        return b;
      });
    });
  }
  function post(path, body) { return api(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) }); }
  function load(quiet) {
    if (S.loading) return;
    S.loading = true; if (!quiet) $("updated").innerHTML = '<span class="spin"></span>';
    api("api/state").then(function (st) {
      // Keep the check page that is on screen while its new detail loads, so a refresh never blanks it.
      var r = route(), id = r.view === "check" ? r.asset + ":" + r.name : null, keep = id ? S.detail[id] : null;
      S.state = st; S.error = null; S.detail = {};
      if (keep && !keep.loading && !keep.error) { S.detail[id] = keep; refreshDetail(r.asset, r.name); }
    })
      .catch(function (e) { S.error = e.message; })
      .then(function () { S.loading = false; $("updated").textContent = S.state ? "Updated " + new Date(S.state.generated_at * 1000).toLocaleTimeString() : ""; quietRender(); });
  }
  function quietRender() { var y = window.scrollY; render(); window.scrollTo(0, y); }
  function refreshDetail(asset, name) {
    api("api/check?asset=" + encodeURIComponent(asset) + "&name=" + encodeURIComponent(name)).then(function (x) {
      S.detail[asset + ":" + name] = x; var r = route(); if (r.asset === asset && r.name === name) quietRender();
    }).catch(function () {});
  }
  $("refresh").onclick = function () { load(); };
  if (CFG.refresh_seconds > 0) setInterval(function () { if (!document.hidden && route().view !== "new") load(true); }, CFG.refresh_seconds * 1000);

  // ---- run now ---------------------------------------------------------------------------------------------------
  var TERMINAL = ["SUCCESS", "FAILURE", "CANCELED"];
  function runNow(id, btn) {
    var c = S.state.checks.filter(function (x) { return x.id === id; })[0]; if (!c) return;
    if (btn) { btn.disabled = true; btn.innerHTML = '<span class="spin"></span> Launching'; }
    post("api/run", { asset_key: c.asset, check_name: c.name }).then(function (r) {
      S.runs[id] = { id: r.run_id, status: r.status, url: r.run_url, with_asset: r.with_asset, log: [] };
      var cur = location.hash; location.hash = checkHref(c); if (location.hash === cur) render();
      follow(id);
    }).catch(function (e) { S.runs[id] = { error: e.message }; render(); });
  }
  function follow(id) {
    var r = S.runs[id]; if (!r || !r.id) return;
    setTimeout(function () {
      api("api/run?run_id=" + encodeURIComponent(r.id) + (r.cursor ? "&after=" + encodeURIComponent(r.cursor) : "")).then(function (s) {
        var was = r.status; r.status = s.status;
        if (s.log) { r.log = (r.log || []).concat(s.log.events || []).slice(-2000); r.cursor = s.log.cursor || r.cursor; }
        var done = TERMINAL.indexOf(s.status) >= 0;
        if (was !== s.status) { render(); paintLog(id, true); } else paintLog(id);
        if (!done || (s.log && s.log.more)) follow(id); else load(true);
      }).catch(function () { follow(id); });
    }, r.log && r.log.length ? 1500 : 2000);
  }
  // The live log of the run Run now launched, shown on that asset's/check's page.
  function logLines(r) {
    if (!r.log || !r.log.length) return '<div class="l ts">' + (TERMINAL.indexOf(r.status) >= 0 ? "No log events." : "Waiting for the run to start…") + "</div>";
    return r.log.map(function (e) {
      var t = new Date(Number(e.t)).toLocaleTimeString();
      var ok = /SUCCESS$/.test(e.type || "") ? " ok" : "";
      return '<div class="l ' + esc(e.level || "") + ok + '"><span class="ts">' + esc(t) + "</span> " + (e.step ? '<span class="st">' + esc(e.step) + "</span> " : "") + esc(e.msg) + "</div>";
    }).join("");
  }
  function logPanel(id) {
    var r = S.runs[id]; if (!r || !r.id) return "";
    var done = TERMINAL.indexOf(r.status) >= 0;
    return '<div class="card"><h2 style="display:flex;gap:10px;align-items:center">' + (done ? "" : '<span class="spin"></span>') + "Live log " +
      '<span class="small muted" style="font-weight:400">run <a class="mono" target="_blank" href="' + esc(r.url) + '">' + esc(String(r.id).slice(0, 8)) + "</a> · " + esc(String(r.status).toLowerCase()) +
      '</span><a class="small" style="margin-left:auto;font-weight:400" target="_blank" href="' + esc(r.url) + '">Full logs in Dagster+ &#8599;</a></h2><div class="runlog" id="runlog" data-for="' + esc(id) + '">' + logLines(r) + "</div></div>";
  }
  function paintLog(id, force) {
    var el = document.getElementById("runlog"); if (!el || el.getAttribute("data-for") !== id) return;
    var stick = force || el.scrollHeight - el.scrollTop - el.clientHeight < 40;
    el.innerHTML = logLines(S.runs[id]); if (stick) el.scrollTop = el.scrollHeight;
  }
  function runBtn(c, big) {
    if (!CFG.run_now || !c.can_run) return "";
    var r = S.runs[c.id], cell = "";
    if (r && r.error) cell = '<div class="small" style="color:var(--bad);max-width:260px;white-space:normal">' + esc(r.error) + "</div>";
    if (r && r.id) {
      var done = TERMINAL.indexOf(r.status) >= 0;
      cell = '<div class="small"><a href="' + esc(r.url) + '" target="_blank" onclick="event.stopPropagation()">' + (done ? "" : '<span class="spin"></span> ') + "run " + esc(String(r.status).toLowerCase()) + "</a>" + (r.with_asset ? " (with its asset)" : "") + "</div>";
      if (!done) return cell;
    }
    return '<button class="btn' + (big ? " primary" : "") + '" data-run="' + esc(c.id) + '" title="' + (c.individually ? "Run just this check" : "This check runs with its asset") + '">&#9654; Run now</button>' + cell;
  }
  document.addEventListener("click", function (ev) {
    var b = ev.target.closest && ev.target.closest("button[data-run]");
    if (!b) return;
    ev.stopPropagation(); ev.preventDefault();
    runNow(b.getAttribute("data-run"), b);
  }, true);

  // ---- Notify me: subscribe to failures of one asset or check (opens a pull request with a failure_alert_sensor) ----
  function notifyBtn(t) {
    if (!CFG.subscriptions) return "";
    return '<button class="btn" data-notify="' + esc(JSON.stringify(t)) + '">&#128276; Notify me</button>';
  }
  function notifyId(t) { return t.kind + ":" + t.asset + (t.check ? ":" + t.check : ""); }
  function notifyPanel(t) {
    var N = S.notify, sc = CFG.subscriptions;
    if (!sc || !N || N.id !== notifyId(t)) return "";
    var chs = sc.channels, ch = chs.filter(function (c) { return c.id === N.channel; })[0] || chs[0];
    var h = '<div class="card" id="notify"><h2>Notify me when ' + esc(t.check || t.asset) + " fails</h2>" +
      '<p class="sub" style="margin-top:0">Opens a pull request on <span class="mono">' + esc(sc.repo) + "</span> (into " + esc(sc.base_branch) +
      ") that adds a failure alert sensor. You're subscribed once it is merged and deployed.</p>";
    h += '<div class="row"><div class="field"><label>Where</label><select id="n_channel">' + chs.map(function (c) {
      return '<option value="' + esc(c.id) + '"' + (c.id === ch.id ? " selected" : "") + ">" + esc(c.label) + " (" + esc(c.kinds.join(", ")) + ")</option>";
    }).join("") + "</select></div>";
    if (ch.ask_email) h += '<div class="field"><label>Your email</label><div class="d">Goes into the YAML in the pull request.</div><input type="text" id="n_email" placeholder="you@example.com" value="' + esc(N.email || "") + '"></div>';
    h += '<div class="field"><label>Requested by</label><div class="d">Your GitHub username, for the pull request.</div><input type="text" id="who" placeholder="octocat" value="' + esc(S.who.github) + '"></div></div>';
    h += '<label style="display:flex;gap:8px;align-items:center;margin-top:10px"><input type="checkbox" id="n_recover"' + (N.recover ? " checked" : "") + "> Also tell me when it recovers</label>";
    h += '<div style="display:flex;gap:8px;margin-top:12px"><button class="btn" data-notify-act="preview"' + (N.busy ? " disabled" : "") + ">Preview YAML</button>" +
      '<button class="btn primary" data-notify-act="open"' + (N.busy ? " disabled" : "") + ">" + (N.busy ? '<span class="spin"></span> ' : "") + "Open pull request</button>" +
      '<button class="btn" data-notify-act="close">Cancel</button></div>';
    if (N.error) h += '<div class="err" style="margin-top:12px">' + esc(N.error) + "</div>";
    if (N.yaml) h += '<div class="small muted" style="margin-top:12px">' + esc(N.path) + '</div><pre class="code">' + esc(N.yaml) + "</pre>";
    if (N.result && N.result.pr_url) h += '<div class="note" style="margin-top:12px">Pull request opened: <a target="_blank" href="' + esc(N.result.pr_url) + '">#' + esc(N.result.pr_number) + " &#8599;</a></div>";
    else if (N.result) h += '<div class="note" style="margin-top:12px">Branch <span class="mono">' + esc(N.result.branch) + "</span> is ready, but GitHub didn't let the site open the pull request (" + esc(N.result.pr_error) + '). <a class="btn primary" target="_blank" href="' + esc(N.result.compare_url) + '">Create the pull request on GitHub &#8599;</a></div>';
    return h + "</div>";
  }
  function notifyRead() {
    var N = S.notify;
    if ($("n_channel")) N.channel = $("n_channel").value;
    if ($("n_email")) N.email = $("n_email").value.trim();
    if ($("n_recover")) N.recover = $("n_recover").checked;
    if ($("who")) { S.who.github = $("who").value.trim(); try { localStorage.setItem("who", S.who.github); } catch (e) {} }
  }
  function notifyBody(preview) {
    var N = S.notify;
    return { kind: N.target.kind, asset: N.target.asset, check: N.target.check, channel: N.channel, email: N.email,
             notify_on_recovery: N.recover, requested_by: { github: S.who.github, note: "" }, preview: preview };
  }
  document.addEventListener("change", function (ev) {
    if (S.notify && ev.target && ev.target.id === "n_channel") { notifyRead(); S.notify.yaml = null; render(); }
  });
  document.addEventListener("click", function (ev) {
    var b = ev.target.closest && ev.target.closest("[data-notify],[data-notify-act]");
    if (!b) return;
    ev.preventDefault(); ev.stopPropagation();
    var sc = CFG.subscriptions;
    if (b.hasAttribute("data-notify")) {
      var t = JSON.parse(b.getAttribute("data-notify"));
      S.notify = (S.notify && S.notify.id === notifyId(t)) ? null : { id: notifyId(t), target: t, channel: sc.channels[0] && sc.channels[0].id, recover: !!sc.notify_on_recovery };
      render();
      var el = $("notify"); if (el && el.scrollIntoView) el.scrollIntoView({ block: "nearest" });
      return;
    }
    var act = b.getAttribute("data-notify-act"), N = S.notify;
    if (!N) return;
    if (act === "close") { S.notify = null; return render(); }
    notifyRead();
    if (act === "open" && !confirm("Open a pull request on " + sc.repo + " (into " + sc.base_branch + ") that subscribes this channel to failures of " + (N.target.check || N.target.asset) + "?")) return;
    N.busy = true; N.error = null; render();
    post("api/subscribe", notifyBody(act === "preview")).then(function (r) { N.yaml = r.yaml; N.path = r.path; if (act === "open") N.result = r; })
      .catch(function (e) { N.error = e.message; }).then(function () { N.busy = false; render(); });
  }, true);
  document.addEventListener("input", function (ev) {
    if (S.notify && ev.target && (ev.target.id === "n_email" || ev.target.id === "who")) notifyRead();
  });

  // ---- routes ----------------------------------------------------------------------------------------------------
  function route() {
    var h = location.hash.replace(/^#\/?/, "");
    if (h.indexOf("check/") === 0) { var p = h.slice(6).split("::"); return { view: "check", asset: decodeURIComponent(p[0] || ""), name: decodeURIComponent(p[1] || "") }; }
    if (h === "checks" || h === "flaky" || h === "incidents") return { view: h };
    if (h === "new" || h.indexOf("new/") === 0) return { view: "new", asset: decodeURIComponent(h.slice(4)) };
    return { view: "overview" };
  }
  window.addEventListener("hashchange", function () { render(); window.scrollTo(0, 0); });
  document.addEventListener("click", function (ev) { var d = document.querySelector(".sites[open]"); if (d && !d.contains(ev.target)) d.removeAttribute("open"); });
  function nav(view) {
    var tabs = [["overview", "#/", "Overview"], ["checks", "#/checks", "Checks"]].concat(CFG.flaky ? [["flaky", "#/flaky", "Flaky"]] : [])
      .concat(CFG.incidents ? [["incidents", "#/incidents", "Incidents"]] : []);
    $("nav").innerHTML = tabs.map(function (t) { return '<a href="' + t[1] + '" class="' + (view === t[0] || (view === "check" && t[0] === "checks") ? "on" : "") + '">' + t[2] + "</a>"; }).join("");
    // The page's own action is a button, and other sites sit in one menu, so the tab row stays short.
    var links = CFG.links || [];
    $("navx").innerHTML = (CFG.new_check ? '<a class="btn primary' + (view === "new" ? " on" : "") + '" href="#/new">+ New check</a>' : "") +
      (links.length ? '<details class="sites"><summary class="btn" title="Other monitoring sites">Sites &#9662;</summary><div class="menu">' +
        links.map(function (l) { return '<a href="' + esc(l.href) + '">' + esc(l.label) + " <span>&#8599;</span></a>"; }).join("") + "</div></details>" : "");
  }
  function render() {
    var r = route(); nav(r.view);
    if (S.error && !S.state) { $("main").innerHTML = '<div class="err">Could not load Dagster+ data: ' + esc(S.error) + "</div>"; return; }
    if (!S.state) return;
    if (r.view === "new") return newCheck(r.asset || "");
    if (r.view === "checks") return checks();
    if (r.view === "flaky") return flakyView();
    if (r.view === "incidents") return incidentsView();
    if (r.view === "check") return check(r.asset, r.name);
    overview();
  }

  // ---- overview --------------------------------------------------------------------------------------------------
  function bars(days) {
    var w = 640, h = 170, pad = 24, n = days.length, bw = Math.max(4, (w - pad * 2) / n - 6);
    var max = Math.max(1, Math.max.apply(null, days.map(function (d) { return d.passing + d.failing + d.warning; })));
    var out = '<svg viewBox="0 0 ' + w + " " + h + '" width="100%" role="img" aria-label="Evaluations per day">';
    days.forEach(function (d, i) {
      var x = pad + i * ((w - pad * 2) / n), y = h - 22;
      [["passing", "var(--ok)"], ["warning", "var(--warn)"], ["failing", "var(--bad)"]].forEach(function (p) {
        var v = d[p[0]]; if (!v) return;
        var bh = (v / max) * (h - 44); y -= bh;
        out += '<rect x="' + x + '" y="' + y + '" width="' + bw + '" height="' + bh + '" rx="2" fill="' + p[1] + '"><title>' + d.day + ": " + v + " " + p[0] + "</title></rect>";
      });
      if (n <= 14 || i % Math.ceil(n / 10) === 0) out += '<text x="' + (x + bw / 2) + '" y="' + (h - 6) + '" text-anchor="middle">' + d.day.slice(5) + "</text>";
    });
    return out + "</svg>";
  }
  function kpi(label, value, sub, tone) { return '<div class="kpi ' + (tone || "") + '"><div class="l">' + label + '</div><div class="v">' + value + '</div><div class="s">' + (sub || "&nbsp;") + "</div></div>"; }
  function overview() {
    var st = S.state, s = st.summary, C = st.checks;
    var bad = C.filter(function (c) { return ["failing", "warning", "errored"].indexOf(c.status) >= 0 || c.value_flag === "low" || c.value_flag === "high"; })
      .sort(function (a, b) { return (b.blocking - a.blocking) || (["failing", "errored", "warning"].indexOf(a.status) - ["failing", "errored", "warning"].indexOf(b.status)); });
    var h = "<h1>Data quality overview</h1><p class='sub'>Every asset check in this Dagster+ deployment, live. Pass rate and the chart cover the last " + st.lookback_days + " days.</p>";
    h += '<div class="kpis">' + kpi("Checks", s.checks, "on " + s.assets + " assets · " + s.blocking + " blocking") +
      kpi("Passing", s.passing, s.checks ? pct(s.passing / s.checks) + " of checks" : "", "ok") +
      kpi("Failing", s.failing, s.blocking_failures + " blocking", s.failing ? "bad" : "") +
      kpi("Warnings", s.warning, "severity WARN: reported, not blocking") +
      kpi("Errored", s.errored, "the check itself crashed", s.errored ? "bad" : "") +
      kpi("Pass rate", pct(s.pass_rate), s.evaluations + " evaluations", s.pass_rate != null && s.pass_rate < 0.9 ? "bad" : "") +
      (BAND ? kpi("Unusual values", s.values_off || 0, "latest value outside its expected band", s.values_off ? "bad" : "") : "") +
      kpi("Last evaluation", rel(s.last_evaluation), abs(s.last_evaluation) || (s.never + " never run")) +
      (st.flaky_checks != null ? kpi("Flaky", st.flaky_checks, "<a href='#/flaky'>flip between pass and fail</a>", st.flaky_checks ? "bad" : "") : "") +
      (st.incidents ? kpi("Incidents", st.incidents.length, "<a href='#/incidents'>" + st.incidents.filter(function (i) { return i.open; }).length + " open</a>", st.incidents.some(function (i) { return i.open; }) ? "bad" : "") : "") + "</div>";
    if (st.notes) h += '<div class="note small">Some views are partial: ' + esc(st.notes.join("; ")) + "</div>";
    h += '<div class="grid2"><div class="card"><h2>Evaluations per day</h2>' + bars(st.per_day) +
      '<div class="small muted"><span class="pill passing">passed</span> <span class="pill warning">warning</span> <span class="pill failing">failed</span></div></div>';
    h += '<div class="card"><h2>Needs attention</h2>' + (bad.length ? "<table>" + bad.slice(0, 10).map(function (c) {
      return '<tr class="click"' + go(c) + "><td>" + pill(c.status) + "</td><td><b>" + esc(c.name) + '</b><div class="small muted">' + esc(c.asset) + " · " + rel(c.last && c.last.timestamp) + "</div>" + offBand(c.value_flag, c.value_band) + "</td><td>" + flags(c) + "</td></tr>";
    }).join("") + "</table>" : '<div class="empty">Every check passes.</div>') + "</div></div>";
    h += '<div class="grid2" style="grid-template-columns:1fr 1fr"><div class="card"><h2>By check type</h2><table><tr><th>Type</th><th>Checks</th><th>Passing</th><th>Warning</th><th>Failing</th></tr>' + st.by_type.map(function (t) {
      return "<tr><td>" + esc(t.type.replace(/_/g, " ")) + "</td><td>" + t.checks + "</td><td>" + t.passing + "</td><td>" + t.warning + "</td><td>" + t.failing + "</td></tr>";
    }).join("") + "</table></div>";
    h += '<div class="card"><h2>Recent failures &amp; warnings</h2>' + (st.recent_failures.length ? "<table>" + st.recent_failures.slice(0, 10).map(function (f) {
      var c = { asset: f.asset, name: f.name };
      return '<tr class="click"' + go(c) + "><td>" + pill(f.outcome) + "</td><td>" + esc(f.name) + '<div class="small muted">' + esc(f.asset) + (f.value != null ? " · value " + num(f.value) : "") + '</div></td><td class="nowrap">' + rel(f.timestamp) + "</td></tr>";
    }).join("") + "</table>" : '<div class="empty">None in the window.</div>') + "</div></div>";
    $("main").innerHTML = h;
  }

  // ---- flaky checks ----------------------------------------------------------------------------------------------
  function outcomes(h) {  // every evaluation read, oldest first, one cell each
    var items = (h || []).slice().reverse();
    if (!items.length) return '<span class="muted small">no evaluations</span>';
    return '<span class="oc">' + items.map(function (r) { return '<i class="' + esc(r.outcome) + '" title="' + esc(r.outcome + " · " + abs(r.timestamp) + (r.value != null ? " · " + r.value : "")) + '"></i>'; }).join("") + "</span>";
  }
  function flakyView() {
    var C = S.state.checks.filter(function (c) { return c.flaky && c.flaky.evaluated > 1; }), min = CFG.flaky.min_flips;
    var flaky = C.filter(function (c) { return c.flaky.flips >= min; }).sort(function (a, b) { return b.flaky.flips - a.flaky.flips || b.flaky.flip_rate - a.flaky.flip_rate || a.id.localeCompare(b.id); });
    var maxF = Math.max(1, Math.max.apply(null, flaky.map(function (c) { return c.flaky.flips; }).concat([1])));
    var h = "<h1>Flaky checks</h1><p class='sub'>Checks that flip between pass and fail, ranked by flips over their last evaluations (up to " + esc(S.state.checks.reduce(function (m, c) { return Math.max(m, c.evaluations); }, 0)) + " each). " +
      "A check that fails steadily isn't flaky: it's broken (see Needs attention). Listed from " + min + " flips." + (CFG.flaky.warnings_pass ? " Warnings count as passes." : " Warnings and errors count as fails.") + "</p>";
    var steady = C.filter(function (c) { return c.flaky.flips === 0; }).length;
    h += '<div class="kpis">' + kpi("Flaky", flaky.length, "of " + C.length + " checks with history", flaky.length ? "bad" : "ok") + kpi("Stable", steady, "never flipped") +
      kpi("Most flips", flaky.length ? flaky[0].flaky.flips : 0, flaky.length ? esc(flaky[0].name) : "") + "</div>";
    h += '<div class="card" style="padding:4px 6px;overflow:auto"><table><tr><th>#</th><th>Check</th><th>Outcomes (oldest first)</th><th>Flips</th><th>Flip rate</th><th>Failed</th><th>Now</th><th></th></tr>' + (flaky.length ? flaky.map(function (c, i) {
      return '<tr class="click"' + go(c) + "><td class='muted'>" + (i + 1) + "</td><td><b>" + esc(c.name) + '</b><div class="small muted">' + esc(c.asset) + "</div></td><td>" + outcomes(c.history) +
        "</td><td class='nowrap'><span class='flip' style='width:" + Math.round(60 * c.flaky.flips / maxF) + "px'></span> " + c.flaky.flips + "</td><td>" + pct(c.flaky.flip_rate) + "</td><td>" + c.flaky.fails + " of " + c.flaky.evaluated +
        "</td><td>" + pill(c.status) + "</td><td>" + runBtn(c) + "</td></tr>";
    }).join("") : '<tr><td colspan="8" class="empty">No check flipped ' + min + " or more times. Nice.</td></tr>") + "</table></div>";
    $("main").innerHTML = h;
  }

  // ---- incidents -------------------------------------------------------------------------------------------------
  function splitId(id) { var i = id.indexOf(":"); return { asset: id.slice(0, i), name: id.slice(i + 1) }; }
  function trig(t) {
    if (!t) return '<span class="muted">—</span>';
    return '<span class="tag">' + esc(t.kind) + "</span>" + esc(t.label) + (t.by ? ' <span class="small muted">by ' + esc(t.by) + "</span>" : "");
  }
  function incDur(i) { return i.duration != null ? i.duration : S.state.generated_at - i.start; }
  function incidentTable(list, compact) {
    return "<table><tr><th>Status</th>" + (compact ? "" : "<th>Checks</th>") + "<th>Started</th><th>Ended</th><th>Duration</th><th>Failures</th><th>Resolved by</th><th>Runs</th></tr>" + list.map(function (i) {
      var runs = i.failed_runs.slice(0, 6).map(function (id) { return "<a class='mono' target='_blank' href='" + esc(uiRun(id)) + "' title='run with a failed evaluation'>" + esc(id.slice(0, 8)) + "</a>"; });
      if (i.resolved_by && i.resolved_by.run_id) runs.push("<a class='mono' style='color:var(--ok)' target='_blank' href='" + esc(uiRun(i.resolved_by.run_id)) + "' title='run where it passed again'>" + esc(i.resolved_by.run_id.slice(0, 8)) + " &#10003;</a>");
      return "<tr><td>" + pill(i.open ? "open" : "resolved", i.open ? "Open" : "Resolved") + "</td>" + (compact ? "" : "<td>" + i.targets.map(function (t) { var c = splitId(t); return "<a href='" + esc(checkHref(c)) + "'>" + esc(c.name) + "</a> <span class='small muted'>" + esc(c.asset) + "</span>"; }).join("<br>") + "</td>") +
        "<td class='nowrap'>" + esc(abs(i.start)) + "</td><td class='nowrap'>" + (i.end ? esc(abs(i.end)) : '<span class="muted">ongoing</span>') + "</td><td class='nowrap'>" + dur(incDur(i)) + (i.open ? " <span class='small muted'>so far</span>" : "") +
        "</td><td>" + i.failures + (i.retries ? ' <span class="small muted">(' + i.retries + " retries)</span>" : "") + "</td><td>" + (i.open ? '<span class="muted">not yet</span>' : trig(i.resolved_by && i.resolved_by.trigger)) + "</td><td class='small'>" + runs.join(" ") + "</td></tr>";
    }).join("") + "</table>";
  }
  function incidentsView() {
    var st = S.state, I = st.incidents || [];
    var h = "<h1>Incidents</h1><p class='sub'>Failed check evaluations over the last " + st.lookback_days + " days, grouped: consecutive failures of a check are one incident until it passes, and failures of different checks within " + CFG.incidents.gap_minutes + " minutes of each other join the same incident." + (CFG.incidents.include_warnings ? " Warnings count as failures." : "") + "</p>";
    var closed = I.filter(function (i) { return !i.open; }), mttr = closed.length ? closed.reduce(function (s, i) { return s + incDur(i); }, 0) / closed.length : null;
    var byKind = {}; closed.forEach(function (i) { var k = i.resolved_by && i.resolved_by.trigger ? i.resolved_by.trigger.kind : "other"; byKind[k] = (byKind[k] || 0) + 1; });
    h += '<div class="kpis">' + kpi("Incidents", I.length, "in " + st.lookback_days + " days") + kpi("Open", I.length - closed.length, "still failing", I.length - closed.length ? "bad" : "ok") +
      kpi("Mean time to recover", dur(mttr), closed.length + " resolved") + kpi("Fixed by", Object.keys(byKind).length ? Object.keys(byKind).map(function (k) { return byKind[k] + " " + k; }).join(" · ") : "—", "what ran the passing evaluation") + "</div>";
    h += '<div class="card" style="overflow:auto">' + (I.length ? incidentTable(I, false) : '<div class="empty">No failed evaluations in the last ' + st.lookback_days + " days.</div>") + "</div>";
    $("main").innerHTML = h;
  }

  // ---- check list ------------------------------------------------------------------------------------------------
  function checks() {
    var C = S.state.checks, f = S.filter;
    var shown = C.filter(function (c) {
      return (!f.status || c.status === f.status || (f.status === "blocking" && c.blocking)) && (!f.type || c.type === f.type) &&
        (!f.q || (c.name + " " + c.asset + " " + c.type + " " + (c.description || "")).toLowerCase().indexOf(f.q.toLowerCase()) >= 0);
    });
    var counts = {}; C.forEach(function (c) { counts[c.status] = (counts[c.status] || 0) + 1; });
    var types = S.state.by_type.map(function (t) { return t.type; });
    var h = "<h1>Checks</h1><p class='sub'>" + C.length + " checks. Click one for its thresholds, history and recorded metadata.</p>";
    h += '<div class="filters"><input type="search" id="q" placeholder="Filter by check, asset or type" value="' + esc(f.q) + '">' +
      [["", "All", C.length], ["failing", "Failing"], ["warning", "Warning"], ["errored", "Errored"], ["passing", "Passing"], ["never", "Never run"], ["blocking", "Blocking", C.filter(function (c) { return c.blocking; }).length]].map(function (c) {
        return '<button class="chip' + (f.status === c[0] ? " on" : "") + '" data-s="' + c[0] + '">' + c[1] + " " + (c[2] != null ? c[2] : counts[c[0]] || 0) + "</button>";
      }).join("") + '<select id="type"><option value="">All types</option>' + types.map(function (t) { return "<option" + (f.type === t ? " selected" : "") + ">" + esc(t) + "</option>"; }).join("") + "</select></div>";
    h += '<div class="card" style="padding:4px 6px;overflow:auto"><table><tr><th>Status</th><th>Check</th><th>Asset</th><th>Type</th><th>Severity</th><th>Observed</th><th>Trend</th><th>Thresholds</th><th>History</th><th>Pass rate</th><th>Last run</th><th></th></tr>' +
      (shown.length ? shown.map(function (c) {
        return '<tr class="click"' + go(c) + "><td>" + pill(c.status) + "</td><td><b>" + esc(c.name) + '</b><div class="small muted">' + esc(String(c.description || "").slice(0, 90)) + "</div></td><td>" + esc(c.asset) + "</td><td><span class='tag'>" + esc(c.type.replace(/_/g, " ")) + "</span></td><td class='nowrap'>" + flags(c) +
          "</td><td>" + (c.value != null ? num(c.value) + '<div class="small muted">' + esc(c.value_key) + "</div>" + offBand(c.value_flag, c.value_band) : '<span class="muted">—</span>') +
          "</td><td>" + spark((c.history || []).slice().reverse().map(function (x) { return { t: x.timestamp, v: x.value }; }), c.value_band) + "</td><td>" + thr(c.thresholds) + "</td><td>" + hist(c.history) + "</td><td>" + pct(c.pass_rate) +
          "</td><td class='nowrap' title='" + esc(abs(c.last && c.last.timestamp)) + "'>" + rel(c.last && c.last.timestamp) + "</td><td>" + runBtn(c) + "</td></tr>";
      }).join("") : '<tr><td colspan="12" class="empty">No checks match.</td></tr>') + "</table></div>";
    $("main").innerHTML = h;
    var q = $("q"); q.oninput = function () { f.q = q.value; var pos = q.selectionStart; checks(); var n = $("q"); n.focus(); n.setSelectionRange(pos, pos); };
    $("type").onchange = function () { f.type = $("type").value; checks(); };
    Array.prototype.forEach.call(document.querySelectorAll(".chip"), function (b) { b.onclick = function () { f.status = b.getAttribute("data-s"); checks(); }; });
  }

  // ---- check detail ----------------------------------------------------------------------------------------------
  // Data previews (dagster/preview, preview tables) are for other tools and long: never in the metadata list; show_preview_metadata draws them as tables.
  function shownMeta(list) { return (list || []).filter(function (e) { return !/preview/i.test(e.label || ""); }); }
  function previewCard(list) {  // show_preview_metadata: each preview entry as a real table, in its own scrollable card
    if (!CFG.show_previews) return "";
    var ps = (list || []).filter(function (e) { return /preview/i.test(e.label || ""); });
    return ps.map(function (e) { return '<div class="card"><h2>' + esc(e.label) + '</h2><div class="pv">' + previewTable(e) + "</div></div>"; }).join("");
  }
  function previewTable(e) {
    var rows = null, cols = [];
    if (e.__typename === "JsonMetadataEntry") {
      try { var j = JSON.parse(e.jsonString); if (j && !Array.isArray(j) && Array.isArray(j.data)) j = j.data; if (Array.isArray(j) && j.length && typeof j[0] === "object") rows = j; } catch (x) {}
      if (rows) rows.forEach(function (r) { Object.keys(r).forEach(function (k) { if (cols.indexOf(k) < 0) cols.push(k); }); });
      if (rows) rows = rows.map(function (r) { return cols.map(function (k) { var v = r[k]; return v == null ? "" : typeof v === "object" ? JSON.stringify(v) : String(v); }); });
    } else {
      var md = e.__typename === "MarkdownMetadataEntry" ? e.mdStr : e.__typename === "TextMetadataEntry" ? e.text : "";
      var lines = String(md || "").split("\n").map(function (l) { return l.trim(); }).filter(function (l) { return /^\|.*\|$/.test(l); });
      var cells = function (l) { return l.slice(1, -1).split("|").map(function (c) { return c.trim(); }); };
      if (lines.length >= 2 && /^[\s|:\-]+$/.test(lines[1])) { cols = cells(lines[0]); rows = lines.slice(2).map(cells); }
    }
    if (!rows) return metaValue(e);
    return "<table><tr>" + cols.map(function (c) { return "<th>" + esc(c) + "</th>"; }).join("") + "</tr>" + rows.map(function (r) {
      return "<tr>" + r.map(function (c) { return '<td class="small">' + esc(c) + "</td>"; }).join("") + "</tr>"; }).join("") + "</table>" +
      '<div class="small muted" style="margin-top:6px">' + rows.length + " rows</div>";
  }
  function metaValue(e) {
    switch (e.__typename) {
      case "TextMetadataEntry": return esc(e.text);
      case "IntMetadataEntry": return num(e.intValue != null ? Number(e.intValue) : Number(e.intRepr));
      case "FloatMetadataEntry": return num(e.floatValue);
      case "BoolMetadataEntry": return esc(e.boolValue);
      case "UrlMetadataEntry": return '<a target="_blank" href="' + esc(e.url) + '">' + esc(e.url) + "</a>";
      case "PathMetadataEntry": return '<span class="mono">' + esc(e.path) + "</span>";
      case "TimestampMetadataEntry": return esc(abs(e.timestamp));
      case "MarkdownMetadataEntry": return '<pre class="code">' + esc(e.mdStr) + "</pre>";
      case "JsonMetadataEntry": try { return '<pre class="code">' + esc(JSON.stringify(JSON.parse(e.jsonString), null, 2)) + "</pre>"; } catch (x) { return esc(e.jsonString); }
      default: return '<span class="muted">' + esc(String(e.__typename).replace("MetadataEntry", "")) + "</span>";
    }
  }
  // The observed value over time, with the thresholds it is compared with as dashed lines.
  function check(asset, name) {
    var id = asset + ":" + name, d = S.detail[id];
    var crumbs = '<div class="crumbs"><a href="#/checks">Checks</a> / ' + esc(asset) + " / " + esc(name) + "</div>";
    if (!d) {
      $("main").innerHTML = crumbs + '<div class="empty"><span class="spin"></span> Loading ' + esc(name) + "…</div>";
      S.detail[id] = { loading: true };
      api("api/check?asset=" + encodeURIComponent(asset) + "&name=" + encodeURIComponent(name)).then(function (x) { S.detail[id] = x; })
        .catch(function (e) { S.detail[id] = { error: e.message }; }).then(function () { var r = route(); if (r.asset === asset && r.name === name) render(); });
      return;
    }
    if (d.loading) return;
    if (d.error) { $("main").innerHTML = crumbs + '<div class="err">' + esc(d.error) + "</div>"; return; }
    var c = S.state.checks.filter(function (x) { return x.id === id; })[0] || d.check, E = d.evaluations, last = E[0];
    var h = crumbs + '<div style="display:flex;gap:12px;align-items:center;flex-wrap:wrap;margin-bottom:6px"><h1 style="margin:0">' + esc(name) + "</h1>" + pill(c.status) + " " + flags(c) +
      '<span style="margin-left:auto;display:flex;gap:8px;align-items:center">' + runBtn(c, true) + notifyBtn({ kind: "check", asset: asset, check: name }) + (CFG.new_check ? '<a class="btn" href="#/new/' + esc(encodeURIComponent(asset)) + '">+ Another check</a>' : "") + '<a class="btn" target="_blank" href="' + esc(uiChecks(asset)) + '">Open in Dagster+ &#8599;</a></span></div>';
    h += '<p class="sub">' + esc(c.description || "") + ' <span class="tag">' + esc(c.type.replace(/_/g, " ")) + '</span> on <a target="_blank" href="' + esc(uiAsset(asset)) + '">' + esc(asset) + "</a>" +
      (c.blocking ? " · <b>blocking</b>: when it fails with severity ERROR, assets downstream of " + esc(asset) + " in the same run don't materialize" : " · non-blocking: a failure is reported, the run continues") + "</p>" + logPanel(id) + notifyPanel({ kind: "check", asset: asset, check: name });
    h += '<div class="kpis">' + kpi("Observed", c.value != null ? num(c.value) : "—", (c.value_key || "") + (c.value_band ? " · expected " + bnum(c.value_band.lo) + " to " + bnum(c.value_band.hi) : ""), c.status === "failing" || c.value_flag === "low" || c.value_flag === "high" ? "bad" : c.status === "passing" ? "ok" : "") +
      kpi("Pass rate", pct(c.pass_rate), c.evaluations + " evaluations read") + kpi("Last evaluation", rel(last && last.timestamp), abs(last && last.timestamp)) +
      kpi("Severity", (last && last.severity) || "—", c.blocking ? "blocking" : "warning only") + (c.failed_groups != null ? kpi("Failed groups", c.failed_groups) : "") + "</div>";
    // Charts right under the stat tiles: they're what people open a check to look at.
    var t0 = (last && last.thresholds) || {};
    var tr = bandChart(E.slice().reverse().map(function (e) { return { t: e.timestamp, v: e.value, color: OUTCOME_COLOR[e.outcome], note: e.outcome }; }),
      { label: (last && last.value_key) || "value", lines: THRESH.filter(function (k) { return typeof t0[k] === "number"; }).map(function (k) { return [k, t0[k]]; }) });
    if (tr) h += '<div class="card"><h2>' + esc((last && last.value_key) || "Observed value") + ' across runs</h2>' + tr +
      '<div class="small muted">Dots are colored by outcome; dashed lines are the thresholds configured on the check (latest evaluation).</div></div>';
    var more = numericSeries(E, last && last.value_key);
    if (more.length) h += '<div class="card"><h2>Every value it records, across runs</h2><div class="small muted" style="margin-bottom:8px">' + more.length +
      " numeric values from this check's metadata, over its last " + E.length + " evaluations. " + bandLegend(null) + '</div><div class="minis">' + more.map(function (m) {
        var vals = m[1].map(function (p) { return p.v; }), b = expectedBand(vals, vals.length - 1, BAND), vd = bandVerdict(vals[vals.length - 1], b);
        return '<div class="mini"><div class="small"><b class="mono">' + esc(m[0]) + "</b> " + num(vals[vals.length - 1]) + "</div>" + offBand(vd, b) +
          bandChart(m[1], { width: 320, height: 120, legend: false, label: m[0] }) + "</div>";
      }).join("") + "</div></div>";
    h += '<div class="card"><h2>Thresholds</h2>' + thr(c.thresholds) + (last && last.description ? '<div class="small muted" style="margin-top:8px">' + esc(last.description) + "</div>" : "") + "</div>";
    if (c.flaky && c.flaky.evaluated > 1) h += '<div class="card"><h2>Stability</h2><div style="margin-bottom:8px">' + outcomes(c.history) + '</div><div class="small muted">' +
      c.flaky.flips + " flips between pass and fail over its last " + c.flaky.evaluated + " evaluations (" + pct(c.flaky.flip_rate) + " of consecutive pairs) · failed " + c.flaky.fails + " times." +
      (c.flaky.flips >= CFG.flaky.min_flips ? ' <b style="color:var(--warn)">Flaky.</b>' : "") + "</div></div>";
    var myInc = (S.state.incidents || []).filter(function (i) { return i.targets.indexOf(id) >= 0; });
    if (S.state.incidents) h += '<div class="card"><h2>Incidents <span class="small muted" style="font-weight:400">last ' + S.state.lookback_days + " days</span></h2>" + (myInc.length ? incidentTable(myInc, true) : '<div class="empty">No failures in the window.</div>') + "</div>";
    h += '<div class="card"><h2>History</h2>' + (E.length ? '<div style="margin-bottom:10px">' + hist(c.history) + "</div><table><tr><th>When</th><th>Outcome</th><th>Severity</th><th>Observed</th><th>Thresholds</th><th>Run</th></tr>" + E.map(function (e) {
      return "<tr><td class='nowrap' title='" + esc(abs(e.timestamp)) + "'>" + rel(e.timestamp) + "</td><td>" + pill(e.outcome) + "</td><td>" + (e.severity ? '<span class="sev ' + esc(e.severity) + '">' + esc(e.severity) + "</span>" : "") +
        "</td><td>" + num(e.value) + "</td><td>" + thr(e.thresholds) + "</td><td><a class='mono' target='_blank' href='" + esc(uiRun(e.run_id)) + "'>" + esc(String(e.run_id).slice(0, 8)) + "</a></td></tr>";
    }).join("") + "</table>" : '<div class="empty">This check has never run.</div>') + "</div>";
    h += '<div class="card"><h2>Recorded metadata (latest evaluation)</h2>' + (last && shownMeta(last.metadata).length ? '<div class="meta">' + shownMeta(last.metadata).map(function (e) {
      return '<div class="k">' + esc(e.label) + "</div><div>" + metaValue(e) + "</div>";
    }).join("") + "</div>" : '<div class="empty">No metadata recorded.</div>') + "</div>";
    h += previewCard(last && last.metadata);
    $("main").innerHTML = h;
  }

  // ---- new check: a step wizard (Kind, Target, Configure, Schedule, Review), as in Dagster Designer ------------------
  var WSTEPS = [["kind", "Kind"], ["target", "Target"], ["configure", "Configure"], ["schedule", "Schedule"], ["review", "Review"]];
  var DOW = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];
  function blankCheck(asset) {
    return { step: asset ? 0 : 0, kind: null, asset: asset || "", assetQ: "", name: "", nameTouched: false, severity: "ERROR", blocking: false, params: {},
             source: { type: "", table_name: "", res: "" }, columns: {},
             schedule: { mode: "none", minute: 0, time: "07:00", dow: 1, cron: "", timezone: (Intl.DateTimeFormat().resolvedOptions().timeZone || ""), status: "RUNNING" },
             busy: false, error: null, yaml: "", path: "", result: null };
  }
  function newCheck(prefill) {
    var nc = CFG.new_check;
    if (!nc) { $("main").innerHTML = '<div class="empty">The New check tab is not enabled.</div>'; return; }
    if (!S.wiz) {
      $("main").innerHTML = '<div class="empty"><span class="spin"></span> Loading assets…</div>';
      S.wiz = { loading: true };
      api("api/new_check").then(function (w) { S.wiz = w; }).catch(function (e) { S.wiz = { error: e.message, kinds: [], assets: [] }; }).then(function () { newCheck(prefill); });
      return;
    }
    if (S.wiz.loading) return;
    if (!S.cform || (prefill && S.cform.asset !== prefill && !S.cform.kind)) S.cform = blankCheck(prefill);
    var F = S.cform, W = S.wiz, key = WSTEPS[F.step][0];
    var kind = W.kinds.filter(function (k) { return k.id === F.kind; })[0];
    var h = "<h1>New check</h1><p class='sub'>Adds an <span class='mono'>enhanced_data_quality_checks</span> check with a pull request on <b>" + esc(nc.repo) +
      "</b> (into <b>" + esc(nc.base_branch) + "</b>). It appears here once merged and deployed.</p>";
    h += '<div class="steps">' + WSTEPS.map(function (s, i) {
      var can = i === 0 || F.kind;
      return '<a class="' + (i === F.step ? "on" : i < F.step ? "done" : "") + (can ? "" : " off") + '" data-step="' + i + '"><b>' + (i < F.step ? "&#10003;" : i + 1) + "</b>" + s[1] + "</a>";
    }).join("") + '</div><div class="card wiz">';
    if (W.error) h += '<div class="err">' + esc(W.error) + "</div>";
    h += ({ kind: ckKind, target: ckTarget, configure: ckConfigure, schedule: ckSchedule, review: ckReview })[key](kind);
    if (F.error) h += '<div class="err">' + esc(F.error) + "</div>";
    if (key !== "kind") h += '<div class="wizfoot"><button class="btn" id="back">&larr; Back</button>' +
      (key === "review" ? '<button class="btn primary" id="openpr"' + (F.busy || F.result ? " disabled" : "") + ">" + (F.busy === "pr" ? '<span class="spin"></span> Opening…' : "Open pull request") + "</button>"
                        : '<button class="btn primary" id="next">Next: ' + WSTEPS[F.step + 1][1] + " &rarr;</button>") + "</div>";
    $("main").innerHTML = h + "</div>";
    wireCheck(kind, key);
  }
  function assetOf(key) { return S.wiz.assets.filter(function (a) { return a.key === key; })[0]; }
  function ckKind() {
    var F = S.cform, groups = [];
    S.wiz.kinds.forEach(function (k) { if (groups.indexOf(k.group) < 0) groups.push(k.group); });
    var ORDER = ["Volume", "Values", "Statistics", "Runtime", "Custom"];
    groups.sort(function (a, b) { return (ORDER.indexOf(a) + 1 || 99) - (ORDER.indexOf(b) + 1 || 99); });
    return "<h2>What should it check?</h2>" + groups.map(function (g) {
      return "<h3>" + esc(g) + "</h3><div class='choices grid'>" + S.wiz.kinds.filter(function (k) { return k.group === g; }).map(function (k) {
        return '<button class="choice wide' + (F.kind === k.id ? " on" : "") + '" data-kind="' + k.id + '"><b>' + esc(k.label) + '</b><span class="small muted">' + esc(k.hint) + "</span></button>";
      }).join("") + "</div>";
    }).join("");
  }
  function ckTarget(kind) {
    var F = S.cform, q = F.assetQ.toLowerCase();
    var list = S.wiz.assets.filter(function (a) { return !q || (a.key + " " + (a.group || "") + " " + a.kinds.join(" ")).toLowerCase().indexOf(q) >= 0; });
    var h = "<h2>Which asset?</h2><input type='search' id='aq' placeholder='Search " + S.wiz.assets.length + " assets' value='" + esc(F.assetQ) + "' style='width:100%;min-width:0;margin-bottom:8px'>" +
      '<div class="picker" style="max-height:300px">' + list.slice(0, 200).map(function (a) {
        return '<div data-asset="' + esc(a.key) + '" class="' + (F.asset === a.key ? "on" : "") + '"><b>' + esc(a.key) + '</b><span class="small muted">' + esc([a.group].concat(a.kinds).filter(Boolean).join(" · ")) +
          (a.checks.length ? " · " + a.checks.length + " check" + (a.checks.length > 1 ? "s" : "") : "") + "</span></div>";
      }).join("") + "</div>";
    var A = assetOf(F.asset);
    if (A && kind && kind.no_source) h += '<div class="note small">This check reads the asset\'s run history, not its data.</div>';
    else if (A) {
      var mustDb = kind && kind.database, mustDf = kind && kind.dataframe;
      var type = mustDb ? "database" : mustDf ? "dataframe" : (F.source.type || (A.table_like ? "database" : "dataframe"));
      F.source.type = type;
      var res = (S.wiz.resources || {})[A.location] || [];
      h += "<h3>How the check reads " + esc(A.key) + "</h3><div class='choices grid'>" +
        (mustDb ? "" : '<button class="choice wide' + (type === "dataframe" ? " on" : "") + '" data-src="dataframe"><b>Load the asset\'s value</b><span class="small muted">its IO manager hands the check a DataFrame</span></button>') +
        (mustDf ? "" : '<button class="choice wide' + (type === "database" ? " on" : "") + '" data-src="database"><b>Query a table</b><span class="small muted">the asset lands in a warehouse table; the check runs SQL on it</span></button>') + "</div>";
      if (A.table_like && type === "dataframe") h += '<div class="note small">' + esc(A.key) + " is a " + esc(A.kinds.join("/")) + " asset; if it doesn't return a DataFrame, query its table instead.</div>";
      if (type === "database") {
        if (!F.source.table_name) F.source.table_name = A.key.split("/").join(".");
        var canNew = (S.wiz.connections || []).length > 0;
        if (!F.source.res) F.source.res = S.wiz.database_resource_key || (res[0] && res[0].name) || (canNew ? "__new__" : "");
        h += '<div class="field"><label>Table <span class="req">*</span></label><div class="d">schema.table the check queries.</div><input type="text" id="s_table" class="mono" value="' + esc(F.source.table_name) + '"></div>';
        h += "<h3>Through which connection</h3><div class='choices grid'>" + res.map(function (r) {
          return '<button class="choice' + (F.source.res === r.name ? " on" : "") + '" data-res="' + esc(r.name) + '"><b class="mono">' + esc(r.name) + '</b><span class="small muted">' + esc(r.type || "resource") + " in this code location</span></button>";
        }).join("") + (canNew ? '<button class="choice' + (F.source.res === "__new__" ? " on" : "") + '" data-res="__new__"><b>+ New connection</b><span class="small muted">' +
          (res.length ? "another database" : "this code location has no database resource yet") + "</span></button>" : "") + "</div>" +
          (!canNew && !res.length ? '<div class="note small">This code location has no database resource, and this site doesn\'t add connections. Add one to the code location first.</div>' : "");
        if (F.source.res === "__new__") h += ckConnection();
      }
    }
    return h;
  }
  function ckConnection() {
    var C = F_conn(), conns = S.wiz.connections || [];
    var conn = conns.filter(function (c) { return c.id === C.type; })[0];
    var h = "<div class='choices grid'>" + conns.map(function (c) {
      return '<button class="choice' + (C.type === c.id ? " on" : "") + '" data-conn="' + c.id + '"><b>' + esc(c.label) + '</b><span class="small muted">' + esc(c.hint) + "</span></button>";
    }).join("") + "</div>";
    if (!conn) return h;
    h += '<div class="field"><label>Resource name <span class="req">*</span></label><div class="d">How checks refer to this connection (database_resource_key).</div><input type="text" id="nc_key" class="mono" value="' + esc(C.resource_key) + '"></div><div class="row" style="flex-wrap:wrap">';
    h += conn.fields.map(function (f) {
      var v = C.fields[f.name] != null ? C.fields[f.name] : (f.default != null ? f.default : ""), id = "nc_" + f.name, input;
      if (f.type === "select") input = '<select id="' + id + '">' + f.options.map(function (o) { return "<option" + (String(v) === o ? " selected" : "") + ">" + esc(o) + "</option>"; }).join("") + "</select>";
      else if (f.type === "env") input = '<div class="envin"><span>env</span><input type="text" id="' + id + '" value="' + esc(v) + '" placeholder="' + esc(f.placeholder || "") + '"></div>';
      else input = '<input type="' + (f.type === "integer" ? "number" : "text") + '" id="' + id + '" value="' + esc(v) + '" placeholder="' + esc(f.placeholder || "") + '">';
      return '<div class="field" style="flex:1 1 200px"><label>' + esc(f.label) + (f.required ? ' <span class="req">*</span>' : "") + "</label>" + (f.help ? '<div class="d">' + esc(f.help) + "</div>" : "") + input + "</div>";
    }).join("") + "</div>";
    return h + '<div class="note small">The pull request adds this connection to the same defs.yaml. Secrets stay in Dagster+ env vars; set them before it runs.</div>';
  }
  function F_conn() { var F = S.cform; if (!F.source.conn) F.source.conn = { type: "", resource_key: "warehouse", fields: {} }; return F.source.conn; }
  function colsOf(key) {
    var C = S.cform.columns;
    if (C[key] === undefined) {
      C[key] = null;
      api("api/new_check?asset=" + encodeURIComponent(key)).then(function (r) { C[key] = r.columns || []; }).catch(function () { C[key] = []; }).then(function () { if (WSTEPS[S.cform.step][0] === "configure") newCheck(); });
    }
    return C[key];
  }
  function ckField(f, cols) {
    var F = S.cform, v = F.params[f.name] != null ? F.params[f.name] : (f.default != null ? f.default : ""), id = "p_" + f.name, input;
    var dl = cols && cols.length ? ' list="cols"' : "";
    if (f.type === "select") input = '<select id="' + id + '">' + (f.required || f.default ? "" : "<option value=''>—</option>") + f.options.map(function (o) { return "<option" + (String(v) === o ? " selected" : "") + ">" + esc(o) + "</option>"; }).join("") + "</select>";
    else if (f.type === "columns" && cols && cols.length) input = '<div class="colpick">' + cols.map(function (c) { var on = [].concat(v || []).indexOf(c.name) >= 0; return '<label class="chip' + (on ? " on" : "") + '"><input type="checkbox" data-col="' + esc(c.name) + '"' + (on ? " checked" : "") + "> " + esc(c.name) + "</label>"; }).join("") + "</div>";
    else if (f.type === "columns" || f.type === "list") input = '<textarea id="' + id + '" placeholder="one per line">' + esc([].concat(v || []).join("\n")) + "</textarea>";
    else if (f.type === "sql" || f.type === "code") input = '<textarea id="' + id + '" class="mono" style="min-height:90px">' + esc(v) + "</textarea>";
    else if (f.type === "column" && cols && cols.length) input = '<select id="' + id + '"><option value="">pick a column</option>' + cols.map(function (c) { return "<option value='" + esc(c.name) + "'" + (c.name === v ? " selected" : "") + ">" + esc(c.name) + (c.type ? "  (" + esc(c.type) + ")" : "") + "</option>"; }).join("") + "</select>";
    else input = '<input type="' + (f.type === "integer" || f.type === "number" ? "number" : "text") + '" id="' + id + '" value="' + esc(v) + '"' + (f.type === "metric" ? dl + ' class="mono"' : "") + ">";
    if (f.suffix) input = '<div class="suffix">' + input + "<span>" + esc(f.suffix) + "</span></div>";
    var help = f.help || (f.type === "metric" ? "num_rows, or <stat>:<column>: mean, sum, min, max, null_pct, null_count, distinct_count…" : "");
    return '<div class="field"><label>' + esc(f.label) + (f.required ? ' <span class="req">*</span>' : "") + "</label>" + (help ? '<div class="d">' + esc(help) + "</div>" : "") + input + "</div>";
  }
  function ckConfigure(kind) {
    var F = S.cform, cols = colsOf(F.asset);
    if (!F.nameTouched) {
      var stem = (F.asset.split("/").pop() + "_" + kind.id).toLowerCase().replace(/[^a-z0-9_]+/g, "_"), taken = (assetOf(F.asset) || {}).checks || [];
      F.name = stem; for (var i = 2; taken.indexOf(F.name) >= 0; i++) F.name = stem + "_" + i;
    }
    var h = "<h2>" + esc(kind.label) + " on <span class='mono'>" + esc(F.asset) + "</span></h2><p class='sub'>" + esc(kind.hint) + "</p>";
    if (cols === null) h += '<div class="small muted"><span class="spin"></span> Reading its columns…</div>';
    else if (!cols.length && kind.fields.some(function (f) { return f.type === "column" || f.type === "columns"; })) h += '<div class="note small">No column schema recorded for this asset, so type the column names.</div>';
    h += kind.fields.map(function (f) { return ckField(f, cols); }).join("");
    if (cols && cols.length) h += '<datalist id="cols">' + ["num_rows"].concat(cols.map(function (c) { return "mean:" + c.name; }), cols.map(function (c) { return "null_pct:" + c.name; })).map(function (x) { return "<option value='" + esc(x) + "'>"; }).join("") + "</datalist>";
    h += "<h3>When it fails</h3><div class='choices grid'>" +
      '<button class="choice wide' + (F.severity === "WARN" ? " on" : "") + '" data-sev="WARN"><b>Warn</b><span class="small muted">report it; downstream assets still run</span></button>' +
      '<button class="choice wide' + (F.severity === "ERROR" && !F.blocking ? " on" : "") + '" data-sev="ERROR"><b>Error</b><span class="small muted">mark the check failed</span></button>' +
      '<button class="choice wide' + (F.severity === "ERROR" && F.blocking ? " on" : "") + '" data-sev="BLOCK"><b>Error and block</b><span class="small muted">also stop downstream assets in the same run</span></button></div>';
    h += '<div class="field"><label>Check name</label><div class="d">How it shows in Dagster+ and here (snake_case).</div><input type="text" id="c_name" class="mono" value="' + esc(F.name) + '"></div>';
    return h;
  }
  function ckCron(sc) {
    var hm = String(sc.time || "07:00").split(":"), H = parseInt(hm[0], 10) || 0, M = parseInt(hm[1], 10) || 0;
    if (sc.mode === "hourly") return (parseInt(sc.minute, 10) || 0) + " * * * *";
    if (sc.mode === "daily") return M + " " + H + " * * *";
    if (sc.mode === "weekly") return M + " " + H + " * * " + sc.dow;
    if (sc.mode === "custom") return String(sc.cron || "").trim();
    return "";
  }
  function ckSchedule() {
    var F = S.cform, sc = F.schedule, A = assetOf(F.asset);
    var h = "<h2>Schedule</h2><p class='sub'>A check also runs whenever its asset is materialized" + (A && A.partitioned ? " (this asset is partitioned, so that's the way to run it)" : "") + ". A schedule runs it on its own as well.</p>";
    if (A && A.partitioned) return h;
    h += "<div class='choices'>" + [["none", "With the asset only"], ["hourly", "Hourly"], ["daily", "Daily"], ["weekly", "Weekly"], ["custom", "Custom"]].map(function (c) {
      return '<button class="choice' + (sc.mode === c[0] ? " on" : "") + '" data-mode="' + c[0] + '"><b>' + c[1] + "</b></button>";
    }).join("") + "</div>";
    if (sc.mode !== "none") {
      h += '<div class="row">';
      if (sc.mode === "hourly") h += '<div class="field"><label>At minute</label><input type="number" min="0" max="59" id="s_minute" value="' + esc(sc.minute) + '"></div>';
      if (sc.mode === "weekly") h += '<div class="field"><label>On</label><select id="s_dow">' + DOW.map(function (d, i) { return "<option value='" + i + "'" + (String(sc.dow) === String(i) ? " selected" : "") + ">" + d + "</option>"; }).join("") + "</select></div>";
      if (sc.mode === "daily" || sc.mode === "weekly") h += '<div class="field"><label>At</label><input type="time" id="s_time" value="' + esc(sc.time) + '"></div>';
      if (sc.mode === "custom") h += '<div class="field" style="flex:2"><label>Cron expression</label><input type="text" id="s_cron" class="mono" value="' + esc(sc.cron) + '" placeholder="0 7 * * 1-5"></div>';
      h += '<div class="field" style="flex:2"><label>Timezone</label><input type="text" id="s_tz" value="' + esc(sc.timezone) + '"></div></div>';
      h += '<label class="check"><input type="checkbox" id="s_status"' + (sc.status !== "STOPPED" ? " checked" : "") + "> Turn the schedule on as soon as it's deployed</label>";
    }
    return h;
  }
  function ckReview(kind) {
    var F = S.cform, cron = ckCron(F.schedule);
    var rows = [["Check", esc(kind.label) + " · <span class='mono'>" + esc(F.name) + "</span>", 0], ["Asset", "<span class='mono'>" + esc(F.asset) + "</span>" + (kind.no_source ? " · reads its run history" : F.source.type === "database" ? " · queries <span class='mono'>" + esc(F.source.table_name) + "</span> through " + (F.source.res === "__new__" ? "a new " + esc(F_conn().type) + " connection, <span class='mono'>" + esc(F_conn().resource_key) + "</span>" : "<span class='mono'>" + esc(F.source.res) + "</span>") : " · loads its value"), 1],
                ["On failure", F.severity === "WARN" ? "Warn" : F.blocking ? "Error and block downstream" : "Error", 2], ["Schedule", cron ? "<span class='mono'>" + esc(cron) + "</span> " + esc(F.schedule.timezone || "UTC") : "Runs with the asset", 3]];
    var h = "<h2>Review</h2><table class='sum'>" + rows.map(function (r) { return "<tr><th>" + r[0] + "</th><td>" + r[1] + '</td><td style="text-align:right"><a href="javascript:void 0" data-step="' + r[2] + '">Edit</a></td></tr>'; }).join("") + "</table>";
    h += '<div style="margin-top:14px" class="small muted">' + esc(F.path || CFG.new_check.defs_path + "/" + F.name + "/defs.yaml") + "</div>";
    h += F.yaml ? '<pre class="code">' + esc(F.yaml) + "</pre>" : F.error ? "" : '<div class="empty"><span class="spin"></span> Building defs.yaml…</div>';
    h += '<div class="row" style="margin-top:12px"><div class="field"><label>Requested by</label><div class="d">Your GitHub username. The pull request @mentions you (it\'s opened by the site\'s bot account).</div><input type="text" id="who" placeholder="octocat" value="' + esc(S.who.github) + '"></div>' +
      '<div class="field" style="flex:2"><label>Why</label><div class="d">Optional, for the reviewer.</div><input type="text" id="why" value="' + esc(S.who.note) + '"></div></div>';
    if (F.result && F.result.pr_url) h += '<div class="note">Pull request opened: <a target="_blank" href="' + esc(F.result.pr_url) + '">' + esc(F.result.pr_url) + "</a>. Merge it to deploy the check.</div>";
    else if (F.result) h += '<div class="note">Branch <span class="mono">' + esc(F.result.branch) + "</span> is ready with " + F.result.files.length + " files, but GitHub didn't let the site open the pull request (" + esc(F.result.pr_error) + '). <a class="btn primary" target="_blank" href="' + esc(F.result.compare_url) + '">Create the pull request on GitHub &#8599;</a></div>';
    return h;
  }
  function readCheck(kind) {
    var F = S.cform;
    if ($("who")) { S.who.github = $("who").value.trim(); S.who.note = $("why").value.trim(); try { localStorage.setItem("who", S.who.github); } catch (e) {} }
    if (kind) kind.fields.forEach(function (f) {
      if (f.type === "columns" && document.querySelector("[data-col]")) { F.params[f.name] = Array.prototype.filter.call(document.querySelectorAll("[data-col]"), function (c) { return c.checked; }).map(function (c) { return c.getAttribute("data-col"); }); return; }
      var el = $("p_" + f.name); if (!el) return;
      var v = el.value;
      if (f.type === "columns" || f.type === "list") v = v.split(/[\n,]/).map(function (x) { return x.trim(); }).filter(Boolean);
      F.params[f.name] = v;
    });
    if ($("c_name")) { var n = $("c_name").value.trim(); if (n !== F.name) F.nameTouched = true; F.name = n; }
    if ($("s_table")) F.source.table_name = $("s_table").value.trim();
    if ($("nc_key")) {
      var C = F_conn(); C.resource_key = $("nc_key").value.trim();
      Array.prototype.forEach.call(document.querySelectorAll("[id^=nc_]"), function (el) { if (el.id !== "nc_key") C.fields[el.id.slice(3)] = el.value.trim(); });
    }
    var sc = F.schedule;
    if ($("s_minute")) sc.minute = $("s_minute").value;
    if ($("s_dow")) sc.dow = $("s_dow").value;
    if ($("s_time")) sc.time = $("s_time").value;
    if ($("s_cron")) sc.cron = $("s_cron").value;
    if ($("s_tz")) sc.timezone = $("s_tz").value.trim();
    if ($("s_status")) sc.status = $("s_status").checked ? "RUNNING" : "STOPPED";
  }
  function checkBody(preview) {
    var F = S.cform, cron = ckCron(F.schedule), A = assetOf(F.asset);
    return { asset_key: F.asset, kind: F.kind, name: F.name, severity: F.severity, blocking: F.blocking, params: F.params, preview: preview, requested_by: S.who,
             source: F.source.type === "database" ? (F.source.res === "__new__"
               ? { type: "database", table_name: F.source.table_name, new_connection: F_conn() }
               : { type: "database", table_name: F.source.table_name, database_resource_key: F.source.res }) : { type: "dataframe" },
             schedule: cron && !(A && A.partitioned) ? { cron: cron, timezone: F.schedule.timezone, status: F.schedule.status } : null };
  }
  function ckGo(i) {
    var F = S.cform; F.step = i; F.error = null;
    if (WSTEPS[i][0] === "review") {
      F.yaml = ""; F.result = null;
      post("api/new_check", checkBody(true)).then(function (r) { F.yaml = r.yaml; F.path = r.path; }).catch(function (e) { F.error = e.message; }).then(function () { if (WSTEPS[F.step][0] === "review") newCheck(); });
    }
    newCheck(); window.scrollTo(0, 0);
  }
  function wireCheck(kind, key) {
    var F = S.cform;
    Array.prototype.forEach.call(document.querySelectorAll("[data-step]"), function (el) {
      el.onclick = function () { var i = parseInt(el.getAttribute("data-step"), 10); if (i > 0 && !F.kind) return; readCheck(kind); ckGo(i); };
    });
    function on(attr, fn) { Array.prototype.forEach.call(document.querySelectorAll("[" + attr + "]"), function (el) { el.onclick = function () { readCheck(kind); fn(el.getAttribute(attr)); newCheck(); }; }); }
    on("data-kind", function (v) { if (F.kind !== v) { F.kind = v; F.params = {}; } ckGo(F.asset ? 2 : 1); });
    on("data-asset", function (v) { if (F.asset !== v) { F.asset = v; F.source = { type: "", table_name: "", res: "" }; } });
    on("data-src", function (v) { F.source.type = v; });
    on("data-res", function (v) { F.source.res = v; });
    on("data-conn", function (v) { var C = F_conn(); if (C.type !== v) { C.type = v; C.fields = {}; } });
    on("data-sev", function (v) { F.severity = v === "WARN" ? "WARN" : "ERROR"; F.blocking = v === "BLOCK"; });
    on("data-mode", function (v) { F.schedule.mode = v; });
    Array.prototype.forEach.call(document.querySelectorAll("[data-col]"), function (el) { el.onchange = function () { el.parentNode.classList.toggle("on", el.checked); }; });
    if ($("aq")) $("aq").oninput = function () { F.assetQ = $("aq").value; var pos = $("aq").selectionStart; newCheck(); $("aq").focus(); $("aq").setSelectionRange(pos, pos); };
    if ($("back")) $("back").onclick = function () { readCheck(kind); ckGo(F.step - 1); };
    if ($("next")) $("next").onclick = function () {
      readCheck(kind);
      var p = [];
      if (key === "target") { if (!F.asset) p.push("Pick an asset"); if (F.source.type === "database") {
          if (!F.source.table_name) p.push("Name the table");
          if (F.source.res === "__new__") {
            var C = F_conn(), conn = (S.wiz.connections || []).filter(function (c) { return c.id === C.type; })[0];
            if (!conn) p.push("Pick the kind of database");
            else {
              if (!/^[a-z_][a-z0-9_]*$/.test(C.resource_key)) p.push("Resource name: lowercase letters, digits and _");
              conn.fields.forEach(function (f) { if (f.required && !C.fields[f.name]) p.push(f.label + " is required"); if (f.type === "env" && C.fields[f.name] && !/^[A-Za-z_][A-Za-z0-9_]*$/.test(C.fields[f.name])) p.push(f.label + ": the env var's name, not the password"); });
            }
          }
        } }
      if (key === "configure") {
        kind.fields.forEach(function (f) { var v = F.params[f.name]; if (f.required && (v == null || v === "" || (Array.isArray(v) && !v.length))) p.push(f.label + " is required"); });
        if (!/^[a-z0-9_]+$/.test(F.name)) p.push("Check name: lowercase letters, digits and _");
      }
      if (p.length) { F.error = p.join("\n"); return newCheck(); }
      ckGo(F.step + 1);
    };
    if ($("openpr")) $("openpr").onclick = function () {
      readCheck(kind);
      if (!confirm("Open a pull request on " + CFG.new_check.repo + " (into " + CFG.new_check.base_branch + ")?")) return;
      F.busy = "pr"; F.error = null; newCheck();
      post("api/new_check", checkBody(false)).then(function (r) { F.yaml = r.yaml; F.result = r; }).catch(function (e) { F.error = e.message; }).then(function () { F.busy = false; newCheck(); });
    };
  }

  render(); load();
})();
</script>
</body></html>
"""


# The wizard's check types as (id, enhanced_data_quality_checks list), read from the functions' own table so the two can't drift.
CHECK_KINDS = re.findall(r'\{ id: "([a-z_]+)", key: "([a-z_]+)"', NEW_CHECK_JS)
CONNECTION_TYPES = tuple(re.findall(r'\{ id: "([a-z_]+)", registry: "', NEW_CHECK_JS))
