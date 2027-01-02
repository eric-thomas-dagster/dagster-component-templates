"""ingestion_monitor_site: a Fivetran-style monitoring site for the ingestion assets of a Dagster+ deployment.

The asset writes a folder (index.html + server-side functions) that static_site_publish deploys to any host that runs
functions (vercel, netlify, cloudflare_pages, aws_lambda, azure_static_web_apps, cloud_run):

  /                   Overview: ingestion assets, healthy vs failing, last sync, rows, run success rate, runs per day.
  /#/assets           Every ingestion asset with its schedule or sensor, last sync, status, sync history and next tick.
  /#/asset/<key>      One asset: recent runs and durations, failures with their error, metadata, upstream and downstream lineage.
  /#/new              Build a new pipeline: pick an ingestion component from the community registry (or describe it to a
                      small agent that only knows those components), fill in its schema fields, and open a pull request.

The page reads live data on open through its own functions (api/state.js, api/asset.js), which query the Dagster+ GraphQL API
with a token from the host's env var (token_env_var). "Run now" (api/run.js) launches the asset through the same API and
"Open pull request" (api/pipeline.js) commits the generated defs.yaml with a GitHub token from another env var. No token
is written into the files, and none reaches the browser. Deploy it behind Vercel protection (vercel_protection: all) or a company sign-in (static_site_publish vercel_signin), or on another host (netlify, cloudflare_pages, aws_lambda, azure_static_web_apps, cloud_run) with static_site_publish protection.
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
REPO = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
SECRETISH = re.compile(r"(password|passwd|secret|token|api_?key|private_?key|access_?key|credentials?|client_secret|connection_string|dsn)$", re.I)
DEFAULT_REGISTRY = "https://raw.githubusercontent.com/eric-thomas-dagster/dagster-component-templates/main"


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


class AssetSelection(dg.Model):
    """Which assets count as ingestion assets. An asset matches when it passes every filter you set. With no filter set,
    every materializable asset with no upstream asset (a root of the graph: where data enters) is an ingestion asset."""
    groups: Optional[List[str]] = Field(default=None, description="Asset groups to include, e.g. [ingestion, raw].")
    kinds: Optional[List[str]] = Field(default=None, description="Kinds to include (any of), e.g. [dlt, fivetran, airbyte, sling].")
    key_prefixes: Optional[List[str]] = Field(default=None, description="Asset key prefixes to include (any of), e.g. [raw, stripe].")
    keys: Optional[List[str]] = Field(default=None, description="Exact asset keys to include, e.g. [raw/stripe_charges]. "
                                      "When set, these are always included even if other filters don't match.")
    tags: Optional[Dict[str, str]] = Field(default=None, description="Asset tags that must all match, e.g. {layer: bronze}. "
                                           "An empty value matches any value.")
    exclude_keys: Optional[List[str]] = Field(default=None, description="Asset keys never to include.")
    roots_only: bool = Field(default=False, description="Also require the asset to have no upstream asset.")


class VendorConfig(dg.Model):
    """Copy the chosen component into the target repo in the same pull request, the way `dagster-component add` vendors it,
    so the new defs.yaml loads without installing the community package."""
    components_path: str = Field(description="Repo path of the project's components package, e.g. "
                                 "projects/my_project/src/my_project/components.")
    module: str = Field(description="Python module of that package, e.g. my_project.components. defs.yaml gets "
                        "type: <module>.<ComponentClass>.")


class NewPipelineConfig(dg.Model):
    """The New pipeline tab: builds a defs.yaml for one ingestion component and opens a pull request with it."""
    repo: str = Field(description="GitHub repo the pull request is opened on, as owner/name.")
    base_branch: str = Field(default="main", description="Branch the pull request targets (use a scratch branch to try it out).")
    defs_path: str = Field(description="Repo path of the project's defs folder; each pipeline goes in <defs_path>/<folder>/defs.yaml, "
                           "e.g. projects/my_project/src/my_project/defs.")
    github_token_env_var: str = Field(default="GITHUB_TOKEN", description="Env var on the host holding a GitHub token that can push "
                                      "branches and open pull requests on repo (contents + pull requests: write).")
    branch_prefix: str = Field(default="new-pipeline/", description="Prefix of the branch each pull request is pushed to.")
    components: Optional[List[str]] = Field(default=None, description="Registry ids to offer (default: every component under "
                                            "assets/ingestion/ in the registry). Use it to allow only certain sources, e.g. "
                                            "[stripe_ingestion, hubspot_ingestion, postgres_ingestion].")
    destinations: Optional[List[str]] = Field(default=None, description="Destinations allowed (values of the components' "
                                              "destination field, e.g. [snowflake]). Components that can't load into one of them "
                                              "are not offered, and a single destination is picked for the user. Add none to also "
                                              "allow no destination (the asset's output, stored by the IO manager). Default: any.")
    defaults: Optional[Dict[str, Any]] = Field(default=None, description="Values the form starts with, for components that have "
                                               "the field, e.g. {destination_credentials_env_var: SNOWFLAKE_URL, persist_only: true}. "
                                               "The user can change them. Env var names only, never secrets.")
    registry_url: str = Field(default=DEFAULT_REGISTRY, description="Raw base URL of the component registry (its manifest.json and "
                              "each component's schema.json are read from here).")
    vendor: Optional[VendorConfig] = Field(default=None, description="Copy the component's files into the target repo in the same "
                                           "pull request (otherwise defs.yaml uses dagster_community_components.<Class>).")
    agent: bool = Field(default=True, description="Offer 'Describe it': a small agent (Claude) scoped to the ingestion components "
                        "that picks one and fills in the form for you to review. Needs anthropic_api_key_env_var on the host.")
    anthropic_api_key_env_var: str = Field(default="ANTHROPIC_API_KEY", description="Env var on the host holding the Anthropic API key.")
    model: str = Field(default="claude-sonnet-5-5", description="Claude model for the agent.")


class ExpectedBand(dg.Model):
    """How the expected band is drawn: the mean of the previous `window` values plus or minus `sigmas` standard deviations."""
    window: int = Field(default=10, description="Values before each one that its band is computed from.")
    sigmas: float = Field(default=3.0, description="Width of the band, in standard deviations (at least 1% of the mean).")
    min_points: int = Field(default=4, description="Values needed before a band is drawn.")


class FreshnessConfig(dg.Model):
    """The Freshness tab: each asset's expected cadence, whether it is late, its breaches over lookback_days and its share of
    syncs on time. The cadence comes from a fixed target when set (targets, target_minutes), else the asset's freshness
    policy, else its running schedule, else its own history."""
    tolerance: float = Field(default=1.5, description="How late a sync may be before it counts as a breach, as a multiple of "
                             "the cadence from a schedule or from history (a freshness policy's window is used as is).")
    min_history: int = Field(default=3, description="Gaps between syncs needed before history alone sets a cadence.")
    events: int = Field(default=200, description="Most recent materializations read per asset (sync times, rows and cost per run).")
    target_minutes: Optional[int] = Field(default=None, description="A fixed freshness target for every asset: a sync is due this "
                                          "many minutes after the last one and late past it (used as is, no tolerance). Overrides "
                                          "policy, schedule and history. null (the default): derive the cadence as before.")
    targets: Optional[Dict[str, int]] = Field(default=None, description="Fixed freshness targets per asset, in minutes, by asset "
                                              "key ('raw/stripe': 60). Wins over target_minutes for those assets.")


class IncidentsConfig(dg.Model):
    """The Incidents tab: failed runs grouped into incidents, with how long each lasted and what re-ran it."""
    gap_minutes: int = Field(default=30, description="Failures of different assets within this many minutes of each other "
                             "are one incident. Consecutive failures of one asset are always one incident, until it succeeds.")


DEFAULT_COST_KEYS = ["cost", "cost_usd", "dagster/cost", "estimated_cost", "estimated_cost_usd", "credits", "credits_used"]


class VolumeConfig(dg.Model):
    """Rows and cost per run, from materialization metadata. Shown only where the metadata has them."""
    cost_keys: List[str] = Field(default_factory=lambda: list(DEFAULT_COST_KEYS), description="Metadata labels that hold a cost "
                                 "(case-insensitive). The first one a materialization has counts; a run adds up its materializations.")
    cost_label: str = Field(default="Cost", description="What the cost is called on the page, e.g. 'Cost ($)' or 'Credits'.")


class NotifyChannel(dg.Model):
    """A place Notify me can send alerts: one or more of slack / teams / email, in failure_alert_sensor's shape (env var names only)."""
    label: str = Field(description="What people pick, e.g. '#data-alerts' or 'Email me'.")
    slack: Optional[Dict[str, Any]] = Field(default=None, description="failure_alert_sensor slack block, e.g. {webhook_url_env_var: SLACK_ALERTS_WEBHOOK_URL}.")
    teams: Optional[Dict[str, Any]] = Field(default=None, description="failure_alert_sensor teams block, e.g. {webhook_url_env_var: TEAMS_WEBHOOK_URL}.")
    email: Optional[Dict[str, Any]] = Field(default=None, description="failure_alert_sensor email block (from_addr, provider, ...). With ask_email, to is the address the person types.")
    ask_email: bool = Field(default=False, description="Ask the person for their email address and send there (needs an email block).")


class SubscriptionsConfig(dg.Model):
    """Notify me: a button on each asset page that opens a pull request adding a failure_alert_sensor for it. Off unless set."""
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
    href: str = Field(description="URL, e.g. the check monitor site.")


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


class IngestionMonitorSiteComponent(dg.Component, dg.Model, dg.Resolvable):
    """Fivetran-style ingestion monitoring site for a Dagster+ deployment: overview, every ingestion asset with its schedule,
    status and next tick, a page per asset (runs, failures, metadata, lineage), a Run now button and a New pipeline tab that
    opens a pull request. Live data through its own server-side functions; tokens stay in the host's env vars."""

    asset_name: str = Field(description="Name of the asset that writes the site folder.")
    output_dir: str = Field(description="Folder to write the site into (index.html, api/*.js, package.json, vercel.json).")
    graphql_url: str = Field(description="Dagster+ GraphQL endpoint of the deployment, e.g. "
                             "https://my-org.dagster.cloud/prod/graphql.")
    token_env_var: str = Field(default="DAGSTER_CLOUD_API_TOKEN", description="Env var on the host (Vercel, Netlify, ...) holding a Dagster+ user "
                               "token. Read by the functions only; it never reaches the page.")
    ui_url: Optional[str] = Field(default=None, description="Dagster+ UI base for links (default: graphql_url without /graphql).")
    selection: AssetSelection = Field(default_factory=AssetSelection, description="Which assets are ingestion assets.")
    run_now: bool = Field(default=True, description="Show a Run now button on each asset (launches only assets in selection).")
    lookback_days: int = Field(default=7, ge=1, le=90, description="Window for the run success rate, run counts and sync history.")
    max_runs: int = Field(default=500, ge=50, le=5000, description="Most runs read for that window.")
    refresh_seconds: int = Field(default=60, ge=0, description="Reload the data this often while the page is open (0: never).")
    trend_points: int = Field(default=20, ge=2, le=100, description="Recent materializations read per asset for the row count "
                              "trend in the asset list (each asset page reads 50).")
    show_preview_metadata: bool = Field(default=False, description="Show data-preview metadata entries (any label containing 'preview', such as dagster/preview tables) as tables on the page. Off by default: previews are long and meant for other tools.")
    expected_band: Optional[ExpectedBand] = Field(default_factory=ExpectedBand, description="The expected row count band on the "
                                                  "charts, and the flag on counts outside it. null: no band.")
    new_pipeline: Optional[NewPipelineConfig] = Field(default=None, description="Enable the New pipeline tab (opens pull requests).")
    freshness: Optional[FreshnessConfig] = Field(default_factory=FreshnessConfig, description="The Freshness tab (expected cadence, "
                                                 "late assets, breach history, share on time). null: off.")
    incidents: Optional[IncidentsConfig] = Field(default_factory=IncidentsConfig, description="The Incidents tab. null: off.")
    volume: Optional[VolumeConfig] = Field(default_factory=VolumeConfig, description="Rows and cost per run, where metadata has "
                                           "them. null: off.")
    site_title: str = Field(default="Ingestion", description="Page title.")
    tagline: Optional[str] = Field(default=None, description="Line under the title, e.g. the deployment name.")
    accent: str = Field(default="#4f46e5", description="Accent color.")
    logo_url: Optional[str] = Field(default=None, description="Web address of a logo, shown before the title.")
    logo_path: Optional[str] = Field(default=None, description="Picture file for the logo, such as branding/logo.png in the project's defs folder. It is built into the page. logo_url goes first.")
    font_family: Optional[str] = Field(default=None, description="Font for the page, such as 'Georgia, serif'.")
    font_files: Optional[List[str]] = Field(default=None, description="The font's own files (.ttf), such as [branding/Archivo-Regular.ttf, branding/Archivo-Bold.ttf], so visitors see it without having it.")
    branding_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of the Branding in this project (a branding_resource component). It fills in whichever of these are left empty: accent, logo_url, logo_path, font_family, font_files.",
    )
    theme: Literal["auto", "light", "dark"] = Field(default="auto", description="Color theme (auto follows the system; the page has a toggle).")
    links: Optional[List[NavLink]] = Field(default=None, description="Extra header links, e.g. to the check monitor site.")
    subscriptions: Optional[SubscriptionsConfig] = Field(default=None, description="Notify me: a button on each asset page that opens a "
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
        f = self.freshness
        if f and not (1 <= f.tolerance <= 10 and 2 <= f.min_history <= 100 and 10 <= f.events <= 1000):
            raise ValueError("freshness: tolerance is 1 to 10, min_history 2 to 100, events 10 to 1000")
        if f and any(m is not None and not 1 <= m <= 525600 for m in [f.target_minutes, *(f.targets or {}).values()]):
            raise ValueError("freshness: target_minutes and targets are 1 to 525600 minutes")
        if self.incidents and not 1 <= self.incidents.gap_minutes <= 1440:
            raise ValueError("incidents.gap_minutes is 1 to 1440")
        for name, value in (("token_env_var", self.token_env_var),
                            ("new_pipeline.github_token_env_var", self.new_pipeline and self.new_pipeline.github_token_env_var),
                            ("new_pipeline.anthropic_api_key_env_var", self.new_pipeline and self.new_pipeline.anthropic_api_key_env_var)):
            if value and not ENV_NAME.match(value):
                raise ValueError(f"{name} must name an environment variable (letters, digits, _), not hold a secret: got {value[:4]}...")
        if self.new_pipeline and not REPO.match(self.new_pipeline.repo) and not _ASK_TOKEN.search(self.new_pipeline.repo):
            raise ValueError("new_pipeline.repo must be owner/name")
        np = self.new_pipeline
        if np and np.destinations is not None and not [d for d in np.destinations if d]:
            raise ValueError("new_pipeline.destinations must list at least one destination (or leave it out to allow any)")
        for k, v in ((np and np.defaults) or {}).items():
            if re.search(r"(_env_var|_env)$", k) and not (isinstance(v, str) and ENV_NAME.match(v)):
                raise ValueError(f"new_pipeline.defaults.{k} must name an environment variable, not hold a secret")
            if SECRETISH.search(k) and not re.search(r"(_env_var|_env|_env_vars)$", k):
                raise ValueError(f"new_pipeline.defaults.{k} looks like a secret: give the component's *_env_var field instead")
        return self

    # ---- files -------------------------------------------------------------------------------------------------------
    @model_validator(mode="after")
    def _check_subscriptions(self):
        if self.subscriptions:
            check_subscriptions(self.subscriptions)
        return self

    def config(self) -> Dict[str, Any]:
        """What the functions read (api/_config.json). Env var names only, never their values."""
        sel = self.selection.model_dump()
        np = self.new_pipeline
        ui = (self.ui_url or re.sub(r"/graphql/?$", "", self.graphql_url)).rstrip("/")
        return {
            "graphql_url": self.graphql_url, "token_env_var": self.token_env_var, "ui_url": ui, "selection": sel,
            "run_now": self.run_now, "lookback_days": self.lookback_days, "max_runs": self.max_runs,
            "trend_points": self.trend_points, "band": self.expected_band.model_dump() if self.expected_band else None,
            "freshness": self.freshness.model_dump() if self.freshness else None,
            "freshness_events": self.freshness.events if self.freshness else 200,
            "incidents": self.incidents.model_dump() if self.incidents else None,
            "volume": self.volume.model_dump() if self.volume else None,
            "subscriptions": ({**self.subscriptions.model_dump(), "defs_path": self.subscriptions.defs_path.strip("/"),
                               "channels": {k: v.model_dump() for k, v in self.subscriptions.channels.items()}} if self.subscriptions else None),
            "new_pipeline": ({"repo": np.repo, "base_branch": np.base_branch, "defs_path": np.defs_path.strip("/"),
                              "github_token_env_var": np.github_token_env_var, "branch_prefix": np.branch_prefix,
                              "components": np.components, "registry_url": np.registry_url.rstrip("/"),
                              "destinations": np.destinations, "defaults": np.defaults or {},
                              "vendor": (np.vendor.model_dump() if np.vendor else None), "agent": np.agent,
                              "anthropic_api_key_env_var": np.anthropic_api_key_env_var, "model": np.model} if np else None),
        }

    def page_config(self) -> Dict[str, Any]:
        """What the page reads (embedded in index.html): no env var names, no repo internals beyond what it shows."""
        np = self.new_pipeline
        return {"title": self.site_title, "tagline": self.tagline, "accent": self.accent, "on_accent": _on_accent(self.accent), "accent_text": {"light": _accent_words(self.accent), "dark": _accent_words(self.accent, "#161b26")},
                "logo_plate": bool(self.branding_key),  # a brand's logo is made for white, so in the dark theme it gets a white plate
                "logo": self.logo_url or _logo_data_url(self.logo_path), "font": _font_stack(self.font_family), "theme": self.theme,
                "run_now": self.run_now, "refresh_seconds": self.refresh_seconds, "lookback_days": self.lookback_days,
                "links": [link.model_dump() for link in (self.links or [])],
                "show_previews": self.show_preview_metadata,
                "band": self.expected_band.model_dump() if self.expected_band else None,
                "freshness": self.freshness.model_dump() if self.freshness else None,
                "incidents": self.incidents.model_dump() if self.incidents else None,
                "volume": {"cost_label": self.volume.cost_label} if self.volume else None,
                "subscriptions": ({"repo": self.subscriptions.repo, "base_branch": self.subscriptions.base_branch,
                               "notify_on_recovery": self.subscriptions.notify_on_recovery,
                               "channels": [{"id": k, "label": v.label, "ask_email": v.ask_email, "kinds": [x for x in ("slack", "teams", "email") if getattr(v, x)]}
                                            for k, v in self.subscriptions.channels.items()]} if self.subscriptions else None),
                "new_pipeline": ({"repo": np.repo, "base_branch": np.base_branch, "defs_path": np.defs_path, "agent": np.agent} if np else None)}

    def site_files(self) -> Dict[str, str]:
        files = {
            "index.html": PAGE_HTML.replace("__TITLE__", _esc(self.site_title))
                                   .replace("/*__FONTS__*/", _font_face(self.font_family, self.font_files))
                                   .replace("__PAGECFG__", json.dumps(self.page_config()).replace("</", "<\\/")),
            "api/_config.json": json.dumps(self.config(), indent=2) + "\n",
            "api/_dagster.js": DAGSTER_JS + FEATURES_JS + BAND_JS + "module.exports.expectedBand = expectedBand;\nmodule.exports.bandVerdict = bandVerdict;\n",
            "api/state.js": STATE_JS,
            "api/asset.js": ASSET_JS,
            "api/run.js": RUN_JS,
        }
        fns = {"api/state.js": self.max_duration_seconds, "api/asset.js": self.max_duration_seconds, "api/run.js": 30}
        deps: Dict[str, str] = {}
        if self.new_pipeline:
            files["api/_registry.js"] = REGISTRY_JS
            files["api/catalog.js"] = CATALOG_JS
            files["api/pipeline.js"] = PIPELINE_JS
            fns.update({"api/catalog.js": 30, "api/pipeline.js": 60})
            if self.new_pipeline.agent:
                files["api/pipeline_agent.js"] = AGENT_JS
                fns["api/pipeline_agent.js"] = max(self.max_duration_seconds, 120)
                deps["@anthropic-ai/sdk"] = "^1.20.0"
        if self.subscriptions:
            files["api/subscribe.js"] = SUBSCRIBE_JS
            fns["api/subscribe.js"] = 30
        files["package.json"] = json.dumps({"private": True, "dependencies": deps}, indent=2) + "\n"
        files["vercel.json"] = json.dumps({"functions": {k: {"maxDuration": v} for k, v in fns.items()}}, indent=2) + "\n"
        return files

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
                  description=self.description or f"Ingestion monitor site for {self.graphql_url}, written to {self.output_dir}.")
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

DAGSTER_JS = r"""// api/_dagster.js -- written by the ingestion_monitor_site component. Shared by api/state.js, api/asset.js and api/run.js.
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

const META = `metadataEntries { label description __typename
  ... on TextMetadataEntry { text } ... on IntMetadataEntry { intValue intRepr } ... on FloatMetadataEntry { floatValue }
  ... on BoolMetadataEntry { boolValue } ... on JsonMetadataEntry { jsonString } ... on MarkdownMetadataEntry { mdStr }
  ... on UrlMetadataEntry { url } ... on PathMetadataEntry { path } ... on TimestampMetadataEntry { timestamp }
  ... on TableSchemaMetadataEntry { schema { columns { name type } } }
  ... on TableColumnLineageMetadataEntry { __typename } ... on CodeReferencesMetadataEntry { __typename } }`;

const NODES = `query MonitorNodes { assetNodes {
  assetKey { path } groupName kinds description jobNames isMaterializable isPartitioned
  tags { key value } owners { __typename ... on UserAssetOwner { email } ... on TeamAssetOwner { team } }
  repository { name location { name } }
  dependedByKeys { path } dependencyKeys { path }
  automationCondition { label }
  targetingInstigators { __typename
    ... on Schedule { name cronSchedule executionTimezone scheduleState { status } futureTicks(limit: 2) { results { timestamp } } }
    ... on Sensor { name sensorType minIntervalSeconds sensorState { status nextTick { timestamp } } } }
  assetMaterializations(limit: ${Number(CFG.trend_points) || 20}) { runId timestamp metadataEntries { label __typename ... on IntMetadataEntry { intValue } } }
} }`;

const LATEST = `query MonitorLatest($keys: [AssetKeyInput!]!) { assetsLatestInfo(assetKeys: $keys) {
  assetKey { path } unstartedRunIds inProgressRunIds
  latestRun { id status startTime endTime }
  latestMaterialization { timestamp runId } } }`;

const RUNS = `query MonitorRuns($limit: Int!, $after: Float) { runsOrError(limit: $limit, filter: { createdAfter: $after }) {
  __typename ... on Runs { results { runId status startTime endTime creationTime jobName
    assetSelection { path } tags { key value } } }
  ... on PythonError { message } } }`;

function matchesSelection(node, sel) {
  sel = sel || {};
  const key = keyStr(node.assetKey.path);
  if ((sel.exclude_keys || []).includes(key)) return false;
  if ((sel.keys || []).includes(key)) return true;
  const others = ["groups", "kinds", "key_prefixes"].some((f) => sel[f] && sel[f].length) || Object.keys(sel.tags || {}).length > 0;
  if ((sel.keys || []).length && !others) return false;  // only keys set: exactly those assets
  if (!node.isMaterializable) return false;
  const any = (want, have) => !want || !want.length || want.some((w) => have.includes(w));
  if (sel.groups && sel.groups.length && !sel.groups.includes(node.groupName)) return false;
  if (!any(sel.kinds, node.kinds || [])) return false;
  if (sel.key_prefixes && sel.key_prefixes.length && !sel.key_prefixes.some((p) => key === p || key.startsWith(p.replace(/\/$/, "") + "/"))) return false;
  const tags = Object.fromEntries((node.tags || []).map((t) => [t.key, t.value]));
  for (const [k, v] of Object.entries(sel.tags || {})) {
    if (!(k in tags) || (v && tags[k] !== v)) return false;
  }
  const filtered = ["groups", "kinds", "key_prefixes", "keys", "tags"].some((f) => sel[f] && (Array.isArray(sel[f]) ? sel[f].length : Object.keys(sel[f]).length));
  if ((sel.roots_only || !filtered) && (node.dependencyKeys || []).length) return false;
  return true;
}

function instigators(node) {
  return (node.targetingInstigators || []).map((i) => {
    if (i.__typename === "Schedule") {
      const ft = (i.futureTicks && i.futureTicks.results) || [], t = ft[0];
      return { type: "schedule", name: i.name, cron: i.cronSchedule, timezone: i.executionTimezone,
               status: i.scheduleState && i.scheduleState.status, next_tick: t ? Number(t.timestamp) : null,
               interval: ft.length > 1 ? Number(ft[1].timestamp) - Number(ft[0].timestamp) : null };
    }
    const t = i.sensorState && i.sensorState.nextTick;
    return { type: "sensor", name: i.name, sensor_type: i.sensorType, interval_seconds: i.minIntervalSeconds,
             status: i.sensorState && i.sensorState.status, next_tick: t ? Number(t.timestamp) : null };
  });
}

// Materialization timestamps are milliseconds (as strings); run times are seconds. Everything here returns seconds.
const matTs = (m) => (m && m.timestamp != null ? Number(m.timestamp) / 1000 : null);
const rowCount = (m) => {
  const e = ((m && m.metadataEntries) || []).find((x) => x.label === "dagster/row_count" || x.label === "row_count" || x.label === "rows");
  return e && e.intValue != null ? Number(e.intValue) : null;
};

function runAssets(run, byJob) {
  if (run.assetSelection && run.assetSelection.length) return run.assetSelection.map((k) => keyStr(k.path));
  if (run.assetSelection == null && run.jobName && !run.jobName.startsWith("__ASSET_JOB")) return byJob[run.jobName] || [];
  return [];
}

function statusOf(latest, mat) {
  if (latest && ((latest.inProgressRunIds || []).length || (latest.unstartedRunIds || []).length)) return "syncing";
  const run = latest && latest.latestRun;
  const lastMat = latest && latest.latestMaterialization ? matTs(latest.latestMaterialization) : matTs(mat);
  if (run && ["FAILURE", "CANCELED"].includes(run.status) && (!lastMat || (run.startTime || run.endTime || 0) >= lastMat - 1)) return "failing";
  if (lastMat) return "healthy";
  return "never";
}

function launchSelector(node) {
  const jobs = node.jobNames || [];
  const job = jobs.find((j) => j.startsWith("__ASSET_JOB")) || jobs[0];
  if (!job) throw new Error(`no job can materialize ${keyStr(node.assetKey.path)}`);
  return { repositoryLocationName: node.repository.location.name, repositoryName: node.repository.name, jobName: job,
           assetSelection: [{ path: node.assetKey.path }] };
}

// Freshness policies (newer Dagster: internalFreshnessPolicy; older: freshnessPolicy). Read on their own, so a Dagster
// without these fields only loses the policy as a cadence source.
const POLICIES = `query MonitorPolicies { assetNodes { assetKey { path }
  freshnessPolicy { maximumLagMinutes }
  internalFreshnessPolicy { __typename ... on TimeWindowFreshnessPolicy { failWindowSeconds warnWindowSeconds } } } }`;
const MAT_FIELDS = `runId timestamp metadataEntries { label __typename ... on IntMetadataEntry { intValue } ... on FloatMetadataEntry { floatValue } }`;

// The materializations of every picked asset (up to CFG.freshness_events each), 10 assets per request (Dagster+ refuses
// a field that appears more than 10 times in one query), in parallel: sync times for the freshness view, rows and cost per run.
async function materializations(picked) {
  const out = {};
  const limit = Number(CFG.freshness_events) || 200;
  const chunks = [];
  for (let i = 0; i < picked.length; i += 10) chunks.push(picked.slice(i, i + 10));
  await Promise.all(chunks.map(async (chunk) => {
    const fields = chunk.map((n, j) => `a${j}: assetOrError(assetKey: { path: ${JSON.stringify(n.assetKey.path)} }) { __typename ... on Asset { assetMaterializations(limit: ${limit}) { ${MAT_FIELDS} } } }`);
    const data = await gql(`query MonitorMats { ${fields.join("\n")} }`);
    chunk.forEach((n, j) => { const a = data[`a${j}`]; out[keyStr(n.assetKey.path)] = (a && a.assetMaterializations) || []; });
  }));
  return out;
}

async function policies() {
  const out = {};
  for (const n of (await gql(POLICIES)).assetNodes || []) {
    const ip = n.internalFreshnessPolicy, fp = n.freshnessPolicy;
    if (ip && ip.failWindowSeconds) out[keyStr(n.assetKey.path)] = { fail_seconds: Number(ip.failWindowSeconds), warn_seconds: ip.warnWindowSeconds ? Number(ip.warnWindowSeconds) : null };
    else if (fp && fp.maximumLagMinutes) out[keyStr(n.assetKey.path)] = { max_lag_minutes: Number(fp.maximumLagMinutes) };
  }
  return out;
}

// Load everything the overview and the asset list need: three queries, plus one or two for freshness and rows/cost
// per run when those are on (a failure there only drops that view; the reason is in state.notes).
async function loadState(now) {
  now = now || Date.now() / 1000;
  const nodes = (await gql(NODES)).assetNodes || [];
  const picked = nodes.filter((n) => matchesSelection(n, CFG.selection));
  const after = now - CFG.lookback_days * 86400;
  const wantMats = picked.length && (CFG.freshness || CFG.volume);
  const notes = [];
  const soft = (p, what) => p.catch((e) => { notes.push(`${what}: ${errMsg(e)}`); return null; });
  const [latestData, runsData, mats, pols] = await Promise.all([
    picked.length ? gql(LATEST, { keys: picked.map((n) => ({ path: n.assetKey.path })) }) : { assetsLatestInfo: [] },
    gql(RUNS, { limit: CFG.max_runs, after }),
    wantMats ? soft(materializations(picked), "materialization history") : null,
    picked.length && CFG.freshness ? soft(policies(), "freshness policies") : null,
  ]);
  const latestBy = Object.fromEntries((latestData.assetsLatestInfo || []).map((l) => [keyStr(l.assetKey.path), l]));
  const runs = (runsData.runsOrError && runsData.runsOrError.results) || [];
  const state = summarize(nodes, picked, latestBy, runs, now, { mats, policies: pols || {} });
  state.summary.runs_truncated = runs.length >= CFG.max_runs;
  if (notes.length) state.notes = notes;
  return state;
}

function summarize(nodes, picked, latestBy, runs, now, extra) {
  extra = extra || {};
  const pickedKeys = new Set(picked.map((n) => keyStr(n.assetKey.path)));
  const byJob = {};
  for (const n of picked) for (const j of n.jobNames || []) (byJob[j] = byJob[j] || []).push(keyStr(n.assetKey.path));
  const runsBy = {};
  const ingestionRuns = [];
  for (const r of runs) {
    const keys = runAssets(r, byJob).filter((k) => pickedKeys.has(k));
    if (!keys.length) continue;
    const run = { id: r.runId, status: r.status, start: r.startTime || r.creationTime, end: r.endTime, job: r.jobName,
                  duration: r.startTime && r.endTime ? r.endTime - r.startTime : null, assets: keys, trigger: triggerOf(r.tags) };
    ingestionRuns.push(run);
    for (const k of keys) (runsBy[k] = runsBy[k] || []).push(run);
  }
  const assets = picked.map((n) => {
    const key = keyStr(n.assetKey.path);
    const latest = latestBy[key];
    const mat = (n.assetMaterializations || [])[0];
    const own = (runsBy[key] || []).slice().sort((a, b) => (b.start || 0) - (a.start || 0));
    const done = own.filter((r) => ["SUCCESS", "FAILURE", "CANCELED"].includes(r.status));
    const ok = done.filter((r) => r.status === "SUCCESS").length;
    const durs = done.filter((r) => r.duration != null).map((r) => r.duration);
    const ins = instigators(n);
    const ticks = ins.filter((i) => i.status === "RUNNING" && i.next_tick).map((i) => i.next_tick);
    const lr = latest && latest.latestRun;
    // Row counts oldest first, and the band the latest one is judged against (from the ones before it).
    const trend = (n.assetMaterializations || []).slice().reverse().map((m) => ({ t: matTs(m), v: rowCount(m) })).filter((p) => p.v != null);
    const tv = trend.map((p) => p.v), latestRows = rowCount(mat);
    const band = latestRows != null && trend.length ? expectedBand(tv, tv.length - 1, CFG.band) : null;
    const since = now - CFG.lookback_days * 86400;
    const allMats = extra.mats ? (extra.mats[key] || []) : null;
    let freshness = null, volume = null;
    if (CFG.freshness && allMats) {
      const times = allMats.map(matTs);
      const lastT = (latest && latest.latestMaterialization && matTs(latest.latestMaterialization)) || null;
      if (lastT != null) times.push(lastT);
      const cad = cadenceOf((extra.policies || {})[key], ins, times, CFG.freshness, key);
      freshness = freshnessOf(cad, times, now, since, CFG.lookback_days);
    }
    if (CFG.volume && allMats) {
      const pr = perRun(allMats.map((m) => ({ run_id: m.runId, t: matTs(m), rows: rowCount(m), cost: costOf(m.metadataEntries, CFG.volume.cost_keys) })));
      const durBy = Object.fromEntries(own.map((r) => [r.id, r]));
      volume = pr.slice(0, 50).map((r) => Object.assign(r, { duration: durBy[r.run_id] ? durBy[r.run_id].duration : null }));
    }
    return {
      freshness, volume,
      key, path: n.assetKey.path, group: n.groupName, kinds: n.kinds || [], description: n.description,
      owners: (n.owners || []).map((o) => o.email || o.team).filter(Boolean),
      location: n.repository && n.repository.location.name, status: statusOf(latest, mat),
      last_sync: (latest && latest.latestMaterialization && matTs(latest.latestMaterialization)) || matTs(mat),
      last_sync_run: (latest && latest.latestMaterialization && latest.latestMaterialization.runId) || (mat && mat.runId) || null,
      rows: rowCount(mat), rows_trend: trend, rows_band: band, rows_flag: bandVerdict(latestRows, band),
      rows_next: expectedBand(tv, tv.length, CFG.band),
      last_run: lr ? { id: lr.id, status: lr.status, start: lr.startTime, end: lr.endTime,
                        duration: lr.startTime && lr.endTime ? lr.endTime - lr.startTime : null } : null,
      instigators: ins, automation: n.automationCondition ? n.automationCondition.label : null,
      next_tick: ticks.length ? Math.min(...ticks) : null,
      runs: own.length, success_rate: done.length ? ok / done.length : null,
      avg_duration: durs.length ? durs.reduce((a, b) => a + b, 0) / durs.length : null,
      history: own.slice(0, 30).map((r) => ({ id: r.id, status: r.status, start: r.start, duration: r.duration })),
      downstream: (n.dependedByKeys || []).length, can_run: CFG.run_now && n.isMaterializable && (n.jobNames || []).length > 0,
    };
  }).sort((a, b) => a.key.localeCompare(b.key));
  const done = ingestionRuns.filter((r) => ["SUCCESS", "FAILURE", "CANCELED"].includes(r.status));
  const ok = done.filter((r) => r.status === "SUCCESS").length;
  const count = (s) => assets.filter((a) => a.status === s).length;
  const days = {};
  for (let i = CFG.lookback_days - 1; i >= 0; i--) {
    const d = new Date((now - i * 86400) * 1000).toISOString().slice(0, 10);
    days[d] = { day: d, success: 0, failure: 0, other: 0 };
  }
  for (const r of ingestionRuns) {
    const d = r.start ? new Date(r.start * 1000).toISOString().slice(0, 10) : null;
    if (!d || !days[d]) continue;
    days[d][r.status === "SUCCESS" ? "success" : ["FAILURE", "CANCELED"].includes(r.status) ? "failure" : "other"] += 1;
  }
  const rows = assets.filter((a) => a.rows != null);
  const durs = done.filter((r) => r.duration != null).map((r) => r.duration);
  // Incidents: every finished run of an ingestion asset is a pass (SUCCESS) or a failure (FAILURE) of each asset it ran.
  let incidents = null;
  if (CFG.incidents) {
    const evs = [];
    for (const r of ingestionRuns) {
      if (r.status !== "SUCCESS" && r.status !== "FAILURE") continue;
      for (const k of r.assets) evs.push({ target: k, t: r.status === "SUCCESS" ? (r.end || r.start) : r.start, ok: r.status === "SUCCESS", run_id: r.id, trigger: r.trigger });
    }
    incidents = incidentsOf(evs, (CFG.incidents.gap_minutes || 30) * 60, now);
  }
  // Rows and cost per day across the ingestion assets, from each asset's materializations in the window.
  let volume = null;
  if (CFG.volume && extra.mats) {
    const since = now - CFG.lookback_days * 86400, vd = {};
    for (const k of Object.keys(days)) vd[k] = { day: k, rows: null, cost: null };
    for (const a of assets) for (const m of (extra.mats[a.key] || [])) {
      const t = matTs(m); if (t == null || t < since) continue;
      const d = vd[new Date(t * 1000).toISOString().slice(0, 10)]; if (!d) continue;
      const rc = rowCount(m), c = costOf(m.metadataEntries, CFG.volume.cost_keys);
      if (rc != null) d.rows = (d.rows || 0) + rc;
      if (c != null) d.cost = (d.cost || 0) + c;
    }
    const per = Object.values(vd), sum = (f) => per.reduce((s, d) => (d[f] == null ? s : (s || 0) + d[f]), null);
    volume = { per_day: per, rows: sum("rows"), cost: sum("cost"), cost_label: CFG.volume.cost_label };
  }
  const fr = assets.filter((a) => a.freshness);
  const syncs = fr.reduce((s, a) => s + a.freshness.syncs, 0), onTime = fr.reduce((s, a) => s + a.freshness.on_time, 0);
  return {
    incidents, volume,
    freshness: CFG.freshness && fr.length ? { late: fr.filter((a) => a.freshness.status === "late").length,
      due: fr.filter((a) => a.freshness.status === "due").length, on_time: fr.filter((a) => a.freshness.status === "on_time").length,
      no_cadence: fr.filter((a) => ["no_cadence", "never"].includes(a.freshness.status)).length,
      breaches: fr.reduce((s, a) => s + a.freshness.breaches.length, 0), syncs, on_time_syncs: onTime,
      on_time_share: syncs ? onTime / syncs : null, tolerance: CFG.freshness.tolerance } : null,
    generated_at: now, ui_url: CFG.ui_url, lookback_days: CFG.lookback_days, run_now: CFG.run_now,
    summary: {
      assets: assets.length, healthy: count("healthy"), failing: count("failing"), syncing: count("syncing"), never: count("never"),
      last_sync: assets.reduce((m, a) => Math.max(m, a.last_sync || 0), 0) || null,
      rows: rows.length ? rows.reduce((s, a) => s + a.rows, 0) : null, rows_assets: rows.length,
      rows_off: assets.filter((a) => a.rows_flag === "low" || a.rows_flag === "high").length,
      runs: ingestionRuns.length, finished: done.length, succeeded: ok, failed: done.length - ok,
      success_rate: done.length ? ok / done.length : null,
      avg_duration: durs.length ? durs.reduce((a, b) => a + b, 0) / durs.length : null,
      scheduled: assets.filter((a) => a.instigators.some((i) => i.status === "RUNNING")).length,
    },
    per_day: Object.values(days),
    recent_failures: ingestionRuns.filter((r) => ["FAILURE", "CANCELED"].includes(r.status)).slice(0, 10),
    assets,
  };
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

module.exports = { CFG, gql, keyStr, keyPath, META, NODES, LATEST, RUNS, matchesSelection, instigators, matTs, rowCount,
                   runAssets, statusOf, launchSelector, loadState, summarize, readBody, sameOrigin, send, errMsg, materializations, policies };
"""

STATE_JS = r"""// api/state.js -- written by the ingestion_monitor_site component. GET -> overview + every ingestion asset (live).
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

ASSET_JS = r"""// api/asset.js -- written by the ingestion_monitor_site component. GET ?key=a/b -> one ingestion asset in detail:
// recent materializations and runs (with durations and the error of each failure), metadata, upstream and downstream lineage.
const D = require("./_dagster.js");

const DETAIL = `query MonitorAsset($key: AssetKeyInput!, $limit: Int!) {
  assetOrError(assetKey: $key) { __typename ... on Asset {
    assetMaterializations(limit: $limit) { runId timestamp partition ${D.META} } } } }`;
const GRAPH = `query MonitorGraph { assetNodes { assetKey { path } groupName kinds dependedByKeys { path } dependencyKeys { path } } }`;
const RUN_ERRORS = `query MonitorRunErrors($id: ID!) { logsForRun(runId: $id, limit: 2000) { __typename
  ... on EventConnection { events { __typename
    ... on ExecutionStepFailureEvent { stepKey timestamp error { message className cause { message className cause { message className } } } }
    ... on RunFailureEvent { message timestamp } } } } }`;

function innermost(err) {
  let e = err, last = err;
  while (e) { last = e; e = e.cause; }
  return last;
}

async function failureOf(runId) {
  const data = await D.gql(RUN_ERRORS, { id: runId });
  const events = (data.logsForRun && data.logsForRun.events) || [];
  const step = events.find((e) => e.__typename === "ExecutionStepFailureEvent");
  if (step && step.error) {
    const root = innermost(step.error);
    return { step: step.stepKey, message: (root.message || step.error.message || "").trim().slice(0, 2000),
             class_name: root.className || step.error.className };
  }
  const runFail = events.find((e) => e.__typename === "RunFailureEvent");
  return runFail ? { step: null, message: String(runFail.message || "").slice(0, 2000), class_name: null } : null;
}

function lineage(nodes, start, dir, depth) {
  const by = Object.fromEntries(nodes.map((n) => [D.keyStr(n.assetKey.path), n]));
  const out = [], seen = new Set([start]);
  let frontier = [start];
  for (let level = 1; level <= depth && frontier.length; level++) {
    const next = [];
    for (const k of frontier) {
      const n = by[k];
      for (const c of ((n && (dir === "down" ? n.dependedByKeys : n.dependencyKeys)) || [])) {
        const ck = D.keyStr(c.path);
        if (seen.has(ck)) continue;
        seen.add(ck);
        next.push(ck);
        const cn = by[ck];
        out.push({ key: ck, level, parent: k, group: cn && cn.groupName, kinds: (cn && cn.kinds) || [] });
      }
    }
    frontier = next;
  }
  return out;
}

module.exports = async function handler(req, res) {
  if (req.method !== "GET") { res.setHeader("Allow", "GET"); return D.send(res, 405, { error: "method not allowed" }); }
  const key = D.keyStr(D.keyPath((req.query || {}).key));
  if (!key) return D.send(res, 400, { error: "key is required, e.g. ?key=raw/stripe_charges" });
  try {
    const state = await D.loadState();
    const asset = state.assets.find((a) => a.key === key);
    if (!asset) return D.send(res, 404, { error: `${key} is not one of the monitored ingestion assets` });
    const [detail, graph] = await Promise.all([D.gql(DETAIL, { key: { path: asset.path }, limit: 50 }), D.gql(GRAPH)]);
    const mats = (detail.assetOrError && detail.assetOrError.assetMaterializations) || [];
    const failedRuns = asset.history.filter((r) => ["FAILURE", "CANCELED"].includes(r.status)).slice(0, 5);
    const errors = await Promise.all(failedRuns.map((r) => failureOf(r.id).catch((e) => ({ message: "could not read the error: " + D.errMsg(e) }))));
    const failures = failedRuns.map((r, i) => Object.assign({}, r, { error: errors[i] }));
    const nodes = graph.assetNodes || [];
    D.send(res, 200, {
      generated_at: state.generated_at, ui_url: state.ui_url, lookback_days: state.lookback_days, asset,
      materializations: mats.map((m) => ({ run_id: m.runId, timestamp: D.matTs(m), partition: m.partition, rows: D.rowCount(m),
                                           metadata: m.metadataEntries || [] })),
      failures,
      upstream: lineage(nodes, key, "up", 2),
      downstream: lineage(nodes, key, "down", 4),
    });
  } catch (e) {
    D.send(res, 502, { error: D.errMsg(e) });
  }
};
"""

RUN_JS = r"""// api/run.js -- written by the ingestion_monitor_site component.
// POST {asset_key}  -> launches a run of that one ingestion asset (only assets the page monitors), returns {run_id, run_url}.
// GET  ?run_id=...  -> {status, log} of a run: the page follows the run it launched and streams its log (after=cursor).
const D = require("./_dagster.js");

const LAUNCH = `mutation MonitorLaunch($p: ExecutionParams!) { launchRun(executionParams: $p) { __typename
  ... on LaunchRunSuccess { run { runId status } }
  ... on RunConfigValidationInvalid { errors { message } }
  ... on Error { message } } }`;
const STATUS = `query MonitorRunStatus($id: ID!) { runOrError(runId: $id) { __typename ... on Run { status startTime endTime } ... on Error { message } } }`;

async function launch(body) {
  if (!D.CFG.run_now) return [403, { error: "Run now is turned off for this page." }];
  const key = D.keyStr(D.keyPath(body.asset_key));
  if (!key) return [400, { error: "asset_key is required" }];
  const nodes = (await D.gql(D.NODES)).assetNodes || [];
  const node = nodes.find((n) => D.keyStr(n.assetKey.path) === key);
  if (!node || !D.matchesSelection(node, D.CFG.selection)) return [403, { error: `${key} is not one of the monitored ingestion assets` }];
  const p = { selector: D.launchSelector(node), mode: "default",
              executionMetadata: { tags: [{ key: "dagster/from_ui", value: "true" }, { key: "monitor/launched_by", value: "ingestion_monitor_site" }] } };
  const data = await D.gql(LAUNCH, { p });
  const out = data.launchRun || {};
  if (out.__typename !== "LaunchRunSuccess") {
    const msg = out.message || (out.errors || []).map((e) => e.message).join("; ") || out.__typename;
    return [502, { error: `Dagster+ did not launch the run: ${msg}` }];
  }
  return [200, { run_id: out.run.runId, status: out.run.status, run_url: `${D.CFG.ui_url}/runs/${out.run.runId}` }];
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
"""

FEATURES_JS = r"""
// ---- freshness & SLA, incidents, rows and cost per run ----------------------------------------------------------------
// Pure functions over what loadState reads, so they can be tested without Dagster+.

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

const median = (xs) => { const s = xs.slice().sort((a, b) => a - b); return s.length ? (s.length % 2 ? s[(s.length - 1) / 2] : (s[s.length / 2 - 1] + s[s.length / 2]) / 2) : null; };

// The cadence an asset is expected to keep, in seconds, and where it comes from: its freshness policy, its running
// schedule (the gap between its next two ticks), or its own history (the median gap between its last syncs).
function cadenceOf(policy, instigatorsList, matTimes, opts, key) {
  opts = opts || {};
  const tol = opts.tolerance || 1.5;
  // A fixed target from the config (per asset, else global) wins when set; otherwise policy, schedule, history.
  const target = (opts.targets && key != null && opts.targets[key]) || opts.target_minutes;
  if (target) return { source: "target", expected: target * 60, allowed: target * 60, warn: null };
  if (policy && policy.fail_seconds) return { source: "freshness policy", expected: policy.fail_seconds, allowed: policy.fail_seconds, warn: policy.warn_seconds || null };
  if (policy && policy.max_lag_minutes) return { source: "freshness policy", expected: policy.max_lag_minutes * 60, allowed: policy.max_lag_minutes * 60, warn: null };
  const sched = (instigatorsList || []).filter((i) => i.type === "schedule" && i.status === "RUNNING" && i.interval);
  if (sched.length) {
    const iv = Math.min(...sched.map((i) => i.interval));
    return { source: "schedule", expected: iv, allowed: iv * tol, warn: iv };
  }
  const ts = (matTimes || []).slice().sort((a, b) => a - b);
  const gaps = [];
  for (let i = 1; i < ts.length; i++) if (ts[i] - ts[i - 1] > 60) gaps.push(ts[i] - ts[i - 1]);
  if (gaps.length >= (opts.min_history || 3)) {
    const m = median(gaps);
    return { source: "history", expected: m, allowed: m * tol, warn: m };
  }
  return null;
}

// Freshness and SLA of one asset over the window: whether it's late now, each breach (a gap longer than allowed: it
// starts when the asset fell due and ends at the next sync, or is still open), and the share of syncs that came on time.
function freshnessOf(cad, matTimes, now, since, days) {
  const ts = [...new Set((matTimes || []).filter((t) => t != null))].sort((a, b) => a - b);
  const last = ts.length ? ts[ts.length - 1] : null;
  const base = { last_success: last, cadence: cad ? { source: cad.source, expected: cad.expected, allowed: cad.allowed } : null };
  if (!cad) return Object.assign(base, { status: last ? "no_cadence" : "never", breaches: [], syncs: 0, on_time: 0, on_time_share: null, due_at: null, late_by: 0, days: [] });
  const breaches = [];
  let syncs = 0, onTime = 0;
  for (let i = 1; i < ts.length; i++) {
    if (ts[i] < since) continue;
    syncs += 1;
    const gap = ts[i] - ts[i - 1];
    if (gap <= cad.allowed + 1) onTime += 1;
    else breaches.push({ start: ts[i - 1] + cad.allowed, end: ts[i], duration: gap - cad.allowed });
  }
  const dueAt = last != null ? last + cad.allowed : null;
  const late = last == null || now > dueAt;
  if (last != null && late) breaches.push({ start: Math.max(dueAt, since), end: null, duration: now - dueAt, open: true });
  const lateBy = last != null && late ? now - dueAt : 0;
  const warn = !late && last != null && cad.warn && now - last > cad.warn;
  // One cell per day of the window: did a breach overlap it?
  const strip = [];
  for (let d = 0; d < days; d++) {
    const a = since + d * 86400, b = a + 86400;
    strip.push(breaches.some((x) => x.start < b && (x.end == null ? now : x.end) > a) ? 1 : 0);
  }
  return Object.assign(base, { status: last == null ? "never" : late ? "late" : warn ? "due" : "on_time", due_at: dueAt, late_by: lateBy,
                               breaches: breaches.filter((x) => (x.end == null ? now : x.end) >= since).reverse(), syncs, on_time: onTime,
                               on_time_share: syncs ? onTime / syncs : null, days: strip });
}

// Cost metadata: the first numeric entry whose label is one of costKeys (case-insensitive).
function costOf(entries, costKeys) {
  const want = (costKeys || []).map((k) => String(k).toLowerCase());
  for (const e of entries || []) {
    if (!want.includes(String(e.label || "").toLowerCase())) continue;
    const v = e.floatValue != null ? Number(e.floatValue) : e.intValue != null ? Number(e.intValue) : null;
    if (v != null && isFinite(v)) return v;
  }
  return null;
}

// Rows and cost per run, from materializations [{run_id, t, rows, cost}] (several per run when partitioned or multi-asset).
function perRun(mats) {
  const by = {};
  for (const m of mats) {
    if (!m.run_id) continue;
    const r = (by[m.run_id] = by[m.run_id] || { run_id: m.run_id, t: m.t, rows: null, cost: null, materializations: 0 });
    r.materializations += 1; r.t = Math.max(r.t || 0, m.t || 0);
    if (m.rows != null) r.rows = (r.rows || 0) + m.rows;
    if (m.cost != null) r.cost = (r.cost || 0) + m.cost;
  }
  return Object.values(by).sort((a, b) => b.t - a.t);
}

module.exports.triggerOf = triggerOf;
module.exports.incidentsOf = incidentsOf;
module.exports.cadenceOf = cadenceOf;
module.exports.freshnessOf = freshnessOf;
module.exports.costOf = costOf;
module.exports.perRun = perRun;
"""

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

REGISTRY_JS = r"""// api/_registry.js -- written by the ingestion_monitor_site component. Reads the community component registry
// (manifest.json + each component's schema.json), scoped to ingestion components, and turns a filled-in form into defs.yaml.
// Shared by api/catalog.js, api/pipeline.js and api/pipeline_agent.js.
const CFG = require("./_config.json");
const NP = CFG.new_pipeline || {};

let manifestCache = null;
async function manifest() {
  if (manifestCache && Date.now() - manifestCache.at < 10 * 60 * 1000) return manifestCache.data;
  const r = await fetch(`${NP.registry_url}/manifest.json`);
  if (!r.ok) throw new Error(`registry manifest: HTTP ${r.status}`);
  const data = await r.json();
  manifestCache = { at: Date.now(), data };
  return data;
}

// Only components under assets/ingestion/ (optionally narrowed to NP.components) are offered, described or written.
async function components() {
  const m = await manifest();
  return (m.components || []).filter((c) => String(c.path || "").startsWith("assets/ingestion/") && c.component_type &&
    (!NP.components || !NP.components.length || NP.components.includes(c.id)));
}

// NP.destinations: the destinations allowed ("none" = no destination, the asset's output). Null: any.
const DESTS = Array.isArray(NP.destinations) && NP.destinations.length ? NP.destinations.map(String) : null;
const allowsNone = () => !DESTS || DESTS.includes("none");

// The components the wizard offers: components(), less those that can't load into an allowed destination. That needs each
// one's schema, so with destinations set the list reads them (a few at a time, cached).
async function offered() {
  const list = await components();
  if (!DESTS) return list;
  const out = [];
  for (let i = 0; i < list.length; i += 24) {
    const part = list.slice(i, i + 24);
    const ok = await Promise.all(part.map((c) => rawSchema(c).then((s) => destinationsOf(s.attributes) !== null, () => false)));
    part.forEach((c, j) => { if (ok[j]) out.push(c); });
  }
  return out;
}

async function component(id) {
  const c = (await components()).find((x) => x.id === id);
  if (!c) throw Object.assign(new Error(`${id} is not an ingestion component in the registry`), { status: 400 });
  return c;
}

const schemaCache = new Map();
async function rawSchema(c) {
  const hit = schemaCache.get(c.id);
  if (hit && Date.now() - hit.at < 30 * 60 * 1000) return hit.data;
  const r = await fetch(`${NP.registry_url}/${c.path}/schema.json`);
  if (!r.ok) throw new Error(`schema for ${c.id}: HTTP ${r.status}`);
  const s = await r.json();
  const attrs = s.attributes || (s.properties ? Object.fromEntries(Object.entries(s.properties).map(([k, v]) =>
    [k, Object.assign({ required: (s.required || []).includes(k) }, v)])) : {});
  const data = { id: c.id, name: c.name, description: c.description, component_type: c.component_type, path: c.path,
                 readme_url: c.readme_url, attributes: attrs, pip: (c.dependencies && c.dependencies.pip) || [] };
  schemaCache.set(c.id, { at: Date.now(), data });
  return data;
}

// The allowed destinations a component can load into ([] = only "none"), or null when it can't meet NP.destinations.
function destinationsOf(attrs) {
  const spec = attrs.destination;
  const own = spec && Array.isArray(spec.enum) ? spec.enum : null;
  if (!DESTS) return own || [];
  const ok = own ? own.filter((d) => DESTS.includes(d)) : [];
  return ok.length || (allowsNone() && !(own && spec.required)) ? ok : null;
}

// A component's schema as the wizard uses it: its destination choices narrowed to NP.destinations (so validate() holds
// the form to them), plus the values the form starts with (NP.defaults, and the destination when only one is allowed).
async function schema(id) {
  const base = await rawSchema(await component(id));
  const dests = destinationsOf(base.attributes);
  if (dests === null) throw Object.assign(new Error(`${id} can't load into ${DESTS.join(" or ")}, so it isn't offered here`), { status: 400 });
  const attributes = Object.assign({}, base.attributes);
  if (DESTS && attributes.destination) {
    attributes.destination = Object.assign({}, attributes.destination, { enum: dests });
    if (!allowsNone()) attributes.destination.required = true;
    if (!dests.length) delete attributes.destination;
  }
  const defaults = {};
  for (const [k, v] of Object.entries(NP.defaults || {})) if (attributes[k]) defaults[k] = v;
  if (attributes.destination && dests.length === 1 && !allowsNone()) defaults.destination = dests[0];
  return Object.assign({}, base, { attributes, defaults, allow_no_destination: allowsNone() });
}

const SECRETISH = /(password|passwd|secret|token|api_?key|private_?key|access_?key|credentials?|client_secret|connection_string|dsn)$/i;
const isEnvField = (name) => /(_env_var|_env|_env_vars)$/i.test(name);

function typeOk(spec, v) {
  const t = spec.type;
  if (v === null) return true;
  if (t === "string") return typeof v === "string";
  if (t === "integer") return Number.isInteger(v);
  if (t === "number") return typeof v === "number" && isFinite(v);
  if (t === "boolean") return typeof v === "boolean";
  if (t === "array") return Array.isArray(v);
  if (t === "object") return v && typeof v === "object" && !Array.isArray(v);
  return true;
}

// Checks a filled-in form against the component's schema. Returns {attributes, errors}.
function validate(sch, attrs) {
  const errors = [];
  const out = {};
  for (const [k, v] of Object.entries(attrs || {})) {
    const spec = sch.attributes[k];
    if (!spec) { errors.push(`${k} is not a field of ${sch.id}`); continue; }
    if (v === "" || v === undefined || (Array.isArray(v) && !v.length)) continue;
    if (!typeOk(spec, v)) { errors.push(`${k} must be ${spec.type}`); continue; }
    if (spec.enum && !spec.enum.includes(v)) { errors.push(`${k} must be one of ${spec.enum.join(", ")}`); continue; }
    if (isEnvField(k) && typeof v === "string" && !/^[A-Za-z_][A-Za-z0-9_]*$/.test(v)) {
      errors.push(`${k} names an environment variable (letters, digits, _), not the secret itself`); continue;
    }
    const secretField = spec["x-dagster-secret"] === true || (spec["x-dagster-secret"] !== false && !isEnvField(k) && SECRETISH.test(k));
    if (secretField && typeof v === "string" && !/^\{\{\s*env\.[A-Za-z_][A-Za-z0-9_]*\s*\}\}$/.test(v)) {
      errors.push(`${k} looks like a secret: don't put secrets in defs.yaml. Use the component's *_env_var field, or write {{ env.MY_VAR }}`);
      continue;
    }
    out[k] = v;
  }
  for (const [k, spec] of Object.entries(sch.attributes)) {
    if (spec.required && spec.default == null && !(k in out)) errors.push(`${k} is required`);
  }
  return { attributes: out, errors };
}

// A small YAML writer: block style for maps and lists, plain scalars where YAML reads them back unchanged, JSON quoting otherwise.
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
      if (x && typeof x === "object" && !Array.isArray(x) && Object.keys(x).length) {
        const body = yaml(x, indent + 2).replace(/^\n/, "").replace(/^\s+/, "");
        return `\n${pad}- ${body}`;
      }
      return `\n${pad}-${x && typeof x === "object" ? yaml(x, indent + 2) : " " + scalar(x)}`;
    }).join("");
  }
  if (v && typeof v === "object") {
    const keys = Object.keys(v);
    if (!keys.length) return " {}";
    return keys.map((k) => {
      const x = v[k];
      return `\n${pad}${scalar(k)}:${x && typeof x === "object" ? yaml(x, indent + 2) : " " + scalar(x)}`;
    }).join("");
  }
  return " " + scalar(v);
}

const className = (componentType) => String(componentType).split(".").pop();

function defsYaml(sch, attributes, comment) {
  const type = NP.vendor ? `${NP.vendor.module}.${className(sch.component_type)}` : sch.component_type;
  const head = (comment ? comment.split("\n").map((l) => `# ${l}`).join("\n") + "\n" : "");
  return `${head}type: ${type}\nattributes:${yaml(attributes, 2)}\n`;
}

function slug(s) {
  return String(s || "").toLowerCase().replace(/[^a-z0-9_]+/g, "_").replace(/^_+|_+$/g, "").slice(0, 60);
}

// The wizard's Schedule step: a cron_schedule component (from the same registry) in the same defs.yaml, targeting the new asset.
// A time-partitioned asset gets a partitioned schedule (each tick runs the partition that just closed), so the cron must fire
// once per partition period; Dagster derives the rest from the partitions definition.
const TIME_PARTITIONS = ["hourly", "daily", "weekly", "monthly"];
const CRON_SHAPE = { hourly: /^\d+ \* \* \* \*$/, daily: /^\d+ \d+ \* \* \*$/, weekly: /^\d+ \d+ \* \* \d$/, monthly: /^\d+ \d+ \d+ \* \*$/ };

async function registryEntry(id) {
  const c = ((await manifest()).components || []).find((x) => x.id === id);
  if (!c) throw new Error(`${id} is not in the registry`);
  return { id: c.id, name: c.name, component_type: c.component_type, path: c.path, readme_url: c.readme_url, pip: (c.dependencies && c.dependencies.pip) || [] };
}

function scheduleAttributes(schedule, attributes, folder) {
  if (!schedule || !schedule.cron || schedule.mode === "none") return { attributes: null, errors: [] };
  const errors = [];
  const cron = String(schedule.cron).trim().replace(/\s+/g, " ");
  if (!/^[0-9*\/,\-]+( [0-9*\/,\-]+){4}$/.test(cron)) errors.push(`schedule: "${cron}" is not a 5-field cron expression`);
  const tz = String(schedule.timezone || "").trim();
  if (tz && !/^[A-Za-z_]+(\/[A-Za-z0-9_+\-]+)*$/.test(tz)) errors.push(`schedule: "${tz}" is not an IANA timezone (e.g. America/New_York)`);
  if (!attributes.asset_name) errors.push("schedule: the pipeline needs an asset_name to schedule");
  if (attributes.asset_shape === "multi_asset") errors.push("schedule: a multi_asset pipeline has one asset per resource; schedule it after merging, or use asset_shape single");
  const out = { schedule_name: `${folder}_schedule`, asset_keys: [attributes.asset_name], cron_expression: cron,
                default_status: schedule.status === "STOPPED" ? "STOPPED" : "RUNNING" };
  const pt = attributes.partition_type;
  if (pt && TIME_PARTITIONS.includes(pt)) {
    if (!CRON_SHAPE[pt].test(cron)) errors.push(`schedule: a ${pt}-partitioned asset needs a schedule that runs once per ${pt.replace(/ly$/, "").replace("dai", "day")}, not "${cron}"`);
    out.partition_type = pt;
    out.partition_start = attributes.partition_start;
    if (attributes.partition_timezone || tz) out.partition_timezone = attributes.partition_timezone || tz;
  } else if (pt) {
    errors.push(`schedule: ${pt} partitions can't be scheduled from here; add a schedule after merging`);
  } else if (tz) {
    out.execution_timezone = tz;
  }
  return { attributes: out, errors };
}

function scheduleYaml(entry, attrs) {
  const type = NP.vendor ? `${NP.vendor.module}.${className(entry.component_type)}` : entry.component_type;
  return `---\n# Runs it on a schedule (cron_schedule from the same registry).\ntype: ${type}\nattributes:${yaml(attrs, 2)}\n`;
}

module.exports = { CFG, NP, manifest, components, offered, component, schema, DESTS, validate, defsYaml, yaml, scalar, slug, className, isEnvField, SECRETISH,
                   registryEntry, scheduleAttributes, scheduleYaml, TIME_PARTITIONS };
"""

CATALOG_JS = r"""// api/catalog.js -- written by the ingestion_monitor_site component.
// GET          -> the ingestion components the New pipeline tab offers.
// GET ?id=x    -> that component's schema fields (from the registry), for the form.
const R = require("./_registry.js");
const D = require("./_dagster.js");

module.exports = async function handler(req, res) {
  if (req.method !== "GET") { res.setHeader("Allow", "GET"); return D.send(res, 405, { error: "method not allowed" }); }
  try {
    const id = String((req.query || {}).id || "");
    if (id) return D.send(res, 200, await R.schema(id));
    const list = (await R.offered()).map((c) => ({ id: c.id, name: c.name, description: c.description, tags: c.tags || [],
                                                      vendor: c.vendor || null, icon: c.icon || null }));
    D.send(res, 200, { components: list, repo: R.NP.repo, base_branch: R.NP.base_branch, defs_path: R.NP.defs_path, destinations: R.DESTS,
                       agent: !!(R.NP.agent && process.env[R.NP.anthropic_api_key_env_var]) });
  } catch (e) {
    D.send(res, e.status || 502, { error: D.errMsg(e) });
  }
};
"""

PIPELINE_JS = r"""// api/pipeline.js -- written by the ingestion_monitor_site component.
// POST {component_id, folder, attributes, schedule?: {cron, timezone, status}, preview?} -> checks the fields against the component's schema, writes
// <defs_path>/<folder>/defs.yaml (and, with vendor, the component's files) on a new branch, and opens a pull request.
// preview: true returns the defs.yaml without touching GitHub. The GitHub token comes from the host's env var only.
const R = require("./_registry.js");
const D = require("./_dagster.js");

const NP = R.NP;
const GH = "https://api.github.com";

async function gh(method, path, body) {
  const token = process.env[NP.github_token_env_var];
  if (!token) throw Object.assign(new Error(`${NP.github_token_env_var} is not set on the host`), { status: 500 });
  const r = await fetch(`${GH}${path}`, { method, headers: { Authorization: `Bearer ${token}`, Accept: "application/vnd.github+json",
    "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "ingestion-monitor-site", "Content-Type": "application/json" },
    body: body ? JSON.stringify(body) : undefined });
  const text = await r.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch (e) { data = { message: text.slice(0, 200) }; }
  return { status: r.status, data };
}

const b64 = (s) => Buffer.from(s, "utf8").toString("base64");
const fromB64 = (s) => Buffer.from(s, "base64").toString("utf8");
const enc = (p) => p.split("/").map(encodeURIComponent).join("/");

async function putFile(branch, path, content, message, sha) {
  const r = await gh("PUT", `/repos/${NP.repo}/contents/${enc(path)}`, { message, content: b64(content), branch, sha });
  if (r.status >= 300) throw new Error(`GitHub: writing ${path}: ${(r.data && r.data.message) || r.status}`);
}

async function getFile(branch, path) {
  const r = await gh("GET", `/repos/${NP.repo}/contents/${enc(path)}?ref=${encodeURIComponent(branch)}`);
  if (r.status === 404) return null;
  if (r.status >= 300) throw new Error(`GitHub: reading ${path}: ${(r.data && r.data.message) || r.status}`);
  return r.data;
}

// The re-export block `dagster-component add` maintains in <components>/__init__.py.
function addReexport(init, id, cls) {
  const line = `from .${id} import ${cls}`;
  if (init.includes(line)) return init;
  let out = init.includes("# END dagster-component managed re-exports")
    ? init.replace("# END dagster-component managed re-exports", `${line}\n# END dagster-component managed re-exports`)
    : init.replace(/\s*$/, "\n") + line + "\n";
  out = out.replace(/__all__\s*=\s*\[([^\]]*)\]/, (m, inner) => inner.includes(`"${cls}"`) ? m : `__all__ = [${inner.trim() ? inner.replace(/\s*$/, "") + ", " : ""}"${cls}"]`);
  return out;
}

async function vendorFiles(sch) {
  const files = {};
  for (const name of ["__init__.py", "component.py", "schema.json", "README.md", "example.yaml", "requirements.txt"]) {
    const r = await fetch(`${NP.registry_url}/${sch.path}/${name}`);
    if (r.ok) files[name] = await r.text();
  }
  if (!files["component.py"]) throw new Error(`could not read ${sch.id}/component.py from the registry`);
  return files;
}

// Copies a registry component into the repo's components package (unless it's there already) and adds its re-export.
async function vendorInto(branch, entry, changed) {
  const root = NP.vendor.components_path.replace(/\/$/, "");
  const dir = `${root}/${entry.id}`;
  if (await getFile(branch, `${dir}/component.py`)) return;
  const files = await vendorFiles(entry);
  for (const [name, text] of Object.entries(files)) {
    await putFile(branch, `${dir}/${name}`, text, `Vendor ${entry.id} from the community registry`);
    changed.push(`${dir}/${name}`);
  }
  const initPath = `${root}/__init__.py`;
  const init = await getFile(branch, initPath);
  const before = init ? fromB64(init.content) : "";
  const after = addReexport(before, entry.id, R.className(entry.component_type));
  if (after !== before) { await putFile(branch, initPath, after, `Export ${R.className(entry.component_type)}`, init && init.sha); changed.push(initPath); }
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

async function openPr(sch, folder, yamlText, attributes, cronEntry, who) {
  const base = await gh("GET", `/repos/${NP.repo}/git/ref/heads/${enc(NP.base_branch)}`);
  if (base.status >= 300) throw new Error(`GitHub: base branch ${NP.base_branch}: ${(base.data && base.data.message) || base.status}`);
  const defsFile = `${NP.defs_path}/${folder}/defs.yaml`;
  if (await getFile(NP.base_branch, defsFile)) throw Object.assign(new Error(`${defsFile} already exists on ${NP.base_branch}: pick another folder name`), { status: 409 });
  const branch = `${NP.branch_prefix}${folder}-${Date.now().toString(36)}`;
  const made = await gh("POST", `/repos/${NP.repo}/git/refs`, { ref: `refs/heads/${branch}`, sha: base.data.object.sha });
  if (made.status >= 300) throw new Error(`GitHub: creating ${branch}: ${(made.data && made.data.message) || made.status}`);
  const changed = [defsFile];
  await putFile(branch, defsFile, yamlText, `Add ${folder}: ${sch.name} pipeline`);
  if (NP.vendor) {
    await vendorInto(branch, sch, changed);
    if (cronEntry) await vendorInto(branch, cronEntry, changed);
  }
  const envs = Object.entries(attributes).filter(([k]) => R.isEnvField(k)).map(([k, v]) => `- \`${v}\` (${k})`);
  const body = [
    `Adds a **${sch.name}** ingestion pipeline (\`${sch.id}\` from the [community component registry](${sch.readme_url || NP.registry_url})).`,
    "", ...requesterLines(who), "**Files**", ...changed.map((f) => `- \`${f}\``), "",
    "**defs.yaml**", "```yaml", yamlText.trim(), "```", "",
    envs.length ? "**Env vars to set in Dagster+ before it runs**\n" + envs.join("\n") + "\n" : "",
    sch.pip && sch.pip.length ? `**Python packages it needs**: ${sch.pip.map((p) => "`" + p + "`").join(", ")}\n` : "",
    "Check it loads with `dg check defs` (CI runs it on this pull request if the repo has a deploy workflow).", "",
    "_Opened from the ingestion monitor's New pipeline tab._",
  ].join("\n");
  const pr = await gh("POST", `/repos/${NP.repo}/pulls`, { title: `Add ${folder} (${sch.name})`, head: branch, base: NP.base_branch, body });
  if (pr.status >= 300) {
    // The branch and its commits are in place; only opening the pull request failed (typically a token without
    // "Pull requests: write"). Hand back a link that opens GitHub's own "Open a pull request" page for that branch.
    const q = new URLSearchParams({ expand: "1", title: `Add ${folder} (${sch.name})` });
    if (body.length < 6000) q.set("body", body);
    return { pr_url: null, branch, files: changed, pr_error: String((pr.data && pr.data.message) || pr.status),
             compare_url: `https://github.com/${NP.repo}/compare/${enc(NP.base_branch)}...${enc(branch)}?${q}` };
  }
  return { pr_url: pr.data.html_url, pr_number: pr.data.number, branch, files: changed };
}

async function handle(body) {
  const id = String(body.component_id || "");
  const folder = R.slug(body.folder);
  if (!id) return [400, { error: "component_id is required" }];
  if (!folder) return [400, { error: "folder is required (letters, digits, _)" }];
  const sch = await R.schema(id);
  const { attributes, errors } = R.validate(sch, body.attributes || {});
  if (errors.length) return [400, { error: errors.join("; "), errors }];
  const sched = R.scheduleAttributes(body.schedule, attributes, folder);
  if (sched.errors.length) return [400, { error: sched.errors.join("; "), errors: sched.errors }];
  const who = requester(body);
  if (who.errors.length) return [400, { error: who.errors.join("; "), errors: who.errors }];
  const cronEntry = sched.attributes ? await R.registryEntry("cron_schedule") : null;
  let yamlText = R.defsYaml(sch, attributes, `${sch.name} pipeline. Built in the ingestion monitor's New pipeline tab.`);
  if (sched.attributes) yamlText += R.scheduleYaml(cronEntry, sched.attributes);
  if (body.preview) return [200, { yaml: yamlText, path: `${NP.defs_path}/${folder}/defs.yaml` }];
  return [200, Object.assign({ yaml: yamlText }, await openPr(sch, folder, yamlText, attributes, cronEntry, who))];
}

module.exports = async function handler(req, res) {
  if (req.method !== "POST") { res.setHeader("Allow", "POST"); return D.send(res, 405, { error: "method not allowed" }); }
  if (!D.sameOrigin(req)) return D.send(res, 403, { error: "cross-origin request refused" });
  try {
    const out = await handle(D.readBody(req));
    D.send(res, out[0], out[1]);
  } catch (e) {
    D.send(res, e.status || 502, { error: D.errMsg(e) });
  }
};
module.exports.handle = handle;
module.exports.addReexport = addReexport;
"""

AGENT_JS = r"""// api/pipeline_agent.js -- written by the ingestion_monitor_site component.
// POST {prompt} -> a small agent (Claude) that only knows the registry's ingestion components picks one and fills in its
// fields. It reads schemas through tools (as the DCC agent does) and answers with a proposal that the page loads into the
// form for review; nothing is written to GitHub here. The Anthropic key comes from the host's env var only.
const Anthropic = require("@anthropic-ai/sdk");
const R = require("./_registry.js");
const D = require("./_dagster.js");

const NP = R.NP;
const MAX_TURNS = 8;
const SYSTEM = `You help a data engineer add ONE ingestion pipeline to their Dagster project, built from a component in the
dagster-community-components registry. You may only use ingestion components that search_components returns.
Steps: search_components for the source the user names, fetch_component_schema for the best match, then call propose with
real field names from that schema. Rules:
- Fill every required field. Use the user's details; for anything they didn't say, use a sensible, clearly-named placeholder
  (e.g. a table name) and mention it in notes.
- Secrets never go in the attributes. Use the component's *_env_var / *_env fields with an UPPER_SNAKE env var name
  (e.g. STRIPE_API_KEY) and list each in env_vars.
- folder is a short snake_case name for the pipeline, e.g. stripe_charges.
- If the user says when it should run ("every morning at 7", "hourly"), put that in schedule (a 5-field cron and an IANA
  timezone if they named one), not in the component's freshness fields.
- If nothing in the registry fits, call propose with component_id "" and explain in notes.
Always answer with a tool call; plain text is never shown.`;

const TOOLS = [
  { name: "search_components", description: "Search the registry's ingestion components by source system or keywords. Returns up to 12 matches (id, name, description).",
    input_schema: { type: "object", properties: { query: { type: "string" } }, required: ["query"], additionalProperties: false } },
  { name: "fetch_component_schema", description: "The fields (name, type, required, default, description) of one ingestion component. Call before propose.",
    input_schema: { type: "object", properties: { component_id: { type: "string" } }, required: ["component_id"], additionalProperties: false } },
  { name: "propose", description: "Your final answer: the component and its filled-in fields. The user reviews it in a form before any pull request.",
    input_schema: { type: "object", properties: {
      component_id: { type: "string" }, folder: { type: "string" },
      attributes: { type: "object", description: "Field name -> value, using only fields from the schema." },
      env_vars: { type: "array", items: { type: "string" } }, notes: { type: "string" },
      schedule: { type: "object", description: "When it runs, if the user said: a 5-field cron and optional IANA timezone.",
                  properties: { cron: { type: "string" }, timezone: { type: "string" } }, required: ["cron"], additionalProperties: false } },
      required: ["component_id", "folder", "attributes", "notes"], additionalProperties: false } },
];

const tokens = (s) => String(s || "").toLowerCase().split(/[^a-z0-9]+/).filter((t) => t.length > 1);

async function search(query) {
  const want = tokens(query);
  const scored = (await R.offered()).map((c) => {
    const hay = tokens([c.id, c.name, c.description, (c.tags || []).join(" "), c.vendor].join(" "));
    const idt = tokens(c.id);
    const score = want.reduce((s, w) => s + (idt.includes(w) ? 5 : 0) + hay.filter((h) => h === w || h.startsWith(w)).length, 0);
    return { c, score };
  }).filter((x) => x.score > 0).sort((a, b) => b.score - a.score).slice(0, 12);
  return scored.map(({ c }) => ({ id: c.id, name: c.name, description: String(c.description || "").slice(0, 240) }));
}

async function schemaForModel(id) {
  const s = await R.schema(id);
  const fields = Object.fromEntries(Object.entries(s.attributes).map(([k, v]) => [k, {
    type: v.type, required: !!v.required, default: v.default, enum: v.enum, description: String(v.description || "").slice(0, 300) }]));
  return { id: s.id, name: s.name, component_type: s.component_type, fields };
}

async function runTool(name, input) {
  if (name === "search_components") return await search(input.query);
  if (name === "fetch_component_schema") return await schemaForModel(String(input.component_id || ""));
  throw new Error(`unknown tool ${name}`);
}

async function handle(body) {
  const prompt = String(body.prompt || "").trim();
  if (!prompt) return [400, { error: "Describe the pipeline, e.g. 'Load Stripe charges and customers daily into Snowflake'." }];
  if (prompt.length > 2000) return [400, { error: "Keep it under 2000 characters." }];
  const key = process.env[NP.anthropic_api_key_env_var];
  if (!NP.agent || !key) return [503, { error: "The pipeline agent isn't set up on this host. Use the form instead." }];
  const claude = new Anthropic({ apiKey: key });
  const messages = [{ role: "user", content: prompt }];
  const used = [];
  for (let turn = 0; turn < MAX_TURNS; turn++) {
    const msg = await claude.beta.messages.create({
      model: NP.model, max_tokens: 16000, system: SYSTEM + (R.DESTS ? `\nThis team only loads into: ${R.DESTS.map((d) => d === "none" ? "no destination (the asset's output)" : d).join(", ")}. Use one of those for destination.` : ""), tools: TOOLS, tool_choice: { type: "auto" },
      output_config: { effort: "low" }, messages,
      betas: ["server-side-fallback-2026-07-01"], fallbacks: "default",  // a declined request is retried on a fallback model
    });
    if (msg.stop_reason === "refusal") return [422, { error: "The model declined this request. Use the form instead." }];
    messages.push({ role: "assistant", content: msg.content });
    const calls = msg.content.filter((b) => b.type === "tool_use");
    const final = calls.find((b) => b.name === "propose");
    if (final) {
      const p = final.input || {};
      if (!p.component_id) return [200, { proposal: null, notes: p.notes || "No ingestion component fits.", tools: used }];
      const sch = await R.schema(p.component_id);
      const { attributes, errors } = R.validate(sch, Object.assign({}, sch.defaults, p.attributes || {}));
      const cron = p.schedule && String(p.schedule.cron || "").trim().replace(/\s+/g, " ");
      const schedule = cron && /^[0-9*\/,\-]+( [0-9*\/,\-]+){4}$/.test(cron) ? { cron, timezone: String(p.schedule.timezone || "").slice(0, 64) } : null;
      return [200, { proposal: { component_id: sch.id, folder: R.slug(p.folder) || R.slug(sch.id), attributes, env_vars: p.env_vars || [], schedule },
                     notes: p.notes || "", problems: errors, tools: used }];
    }
    if (!calls.length) {
      messages.push({ role: "user", content: "Answer with a tool call: search_components, fetch_component_schema or propose." });
      continue;
    }
    const results = [];
    for (const c of calls) {
      used.push(c.name);
      try { results.push({ type: "tool_result", tool_use_id: c.id, content: JSON.stringify(await runTool(c.name, c.input || {})) }); }
      catch (e) { results.push({ type: "tool_result", tool_use_id: c.id, is_error: true, content: D.errMsg(e) }); }
    }
    messages.push({ role: "user", content: results });
  }
  return [504, { error: "The agent didn't settle on a component. Try naming the source system, or use the form." }];
}

module.exports = async function handler(req, res) {
  if (req.method !== "POST") { res.setHeader("Allow", "POST"); return D.send(res, 405, { error: "method not allowed" }); }
  if (!D.sameOrigin(req)) return D.send(res, 403, { error: "cross-origin request refused" });
  try {
    const out = await handle(D.readBody(req));
    D.send(res, out[0], out[1]);
  } catch (e) {
    D.send(res, e.status || 502, { error: D.errMsg(e) });
  }
};
module.exports.search = search;
"""


# =====================================================================================================================
# The page: one index.html, hash routes, live data from the functions above.
# =====================================================================================================================

SUBSCRIBE_JS = r"""// api/subscribe.js -- written by the ingestion_monitor_site component. The Notify me button's server side: it writes a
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
.choices{display:flex;gap:8px;flex-wrap:wrap;margin:6px 0 16px}.choices.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(180px,1fr));gap:10px}.choices.grid .choice{min-width:0;height:100%;justify-content:flex-start}.choice{display:flex;flex-direction:column;align-items:flex-start;gap:2px;min-width:120px;text-align:left;border:1px solid var(--border);background:var(--card);color:var(--text);border-radius:10px;padding:9px 13px;font:inherit;cursor:pointer}
.choice:hover{border-color:var(--accent)}.choice.on{border-color:var(--accent);box-shadow:0 0 0 1px var(--accent) inset;background:var(--soft)}
.srcgrid{display:grid;grid-template-columns:repeat(auto-fill,minmax(230px,1fr));gap:8px;max-height:560px;overflow:auto}.srcgrid div[data-id]{border:1px solid var(--border);border-radius:10px;padding:10px 12px;cursor:pointer}.srcgrid div[data-id]:hover{border-color:var(--accent)}.srcgrid b{display:block}
.envin{display:flex;align-items:stretch}.envin span{display:flex;align-items:center;padding:0 9px;border:1px solid var(--border);border-right:0;border-radius:8px 0 0 8px;background:var(--soft);color:var(--muted);font-size:12px;font-family:ui-monospace,Menlo,monospace}.envin input{flex:1;border-radius:0 8px 8px 0!important;font-family:ui-monospace,Menlo,monospace}
.row{display:flex;gap:12px;flex-wrap:wrap}.row .field{flex:1;min-width:140px}.check{display:flex;gap:8px;align-items:center;margin-top:4px}.fname{font-weight:400;font-size:11.5px}
input[type=date],input[type=time]{border:1px solid var(--border);background:var(--card);color:var(--text);border-radius:8px;padding:6px 10px;font:inherit}
table.sum th{width:150px;text-transform:none;font-size:13px;letter-spacing:0;color:var(--muted)}
.spin{display:inline-block;width:12px;height:12px;border:2px solid currentColor;border-right-color:transparent;border-radius:50%;animation:s 1s linear infinite}@keyframes s{to{transform:rotate(360deg)}}
svg text{fill:var(--muted);font-size:11px}
.pv{max-height:420px;overflow:auto}
.strip{display:inline-flex;gap:2px;vertical-align:middle}.strip i{display:block;width:9px;height:18px;border-radius:2px;background:var(--okbg);border:1px solid var(--ok)}.strip i.b{background:var(--bad);border-color:var(--bad)}
.late,.open{background:var(--badbg);color:var(--bad)}.on_time,.resolved{background:var(--okbg);color:var(--ok)}.due{background:var(--warnbg);color:var(--warn)}.no_cadence{background:var(--soft);color:var(--none)}
.tl{position:relative;height:26px;background:var(--soft);border-radius:6px;margin:4px 0}.tl i{position:absolute;top:3px;bottom:3px;border-radius:4px;background:var(--bad);min-width:3px}.tl i.open{background:repeating-linear-gradient(45deg,var(--bad),var(--bad) 4px,#f97066 4px,#f97066 8px)}
.minis{display:grid;grid-template-columns:repeat(auto-fill,minmax(300px,1fr));gap:10px}.mini{border:1px solid var(--border);border-radius:10px;padding:8px 10px}.mini:hover{border-color:var(--accent)}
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
  var S = { who: { github: (function () { try { return localStorage.getItem("who") || ""; } catch (e) { return ""; } })(), note: "" }, state: null, error: null, loading: false, detail: {}, catalog: null, schema: {}, filter: { q: "", status: "" }, runs: {}, form: null };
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
  function dur(s) {
    if (s == null) return "—";
    s = Math.round(s); if (s < 60) return s + "s";
    if (s < 3600) return Math.floor(s / 60) + "m " + (s % 60) + "s";
    return Math.floor(s / 3600) + "h " + Math.floor((s % 3600) / 60) + "m";
  }
  function num(n) { return n == null || isNaN(n) ? "—" : n >= 1e9 ? (n / 1e9).toFixed(1) + "B" : n >= 1e6 ? (n / 1e6).toFixed(1) + "M" : n >= 1e4 ? (n / 1e3).toFixed(1) + "K" : Number(n).toLocaleString(); }
  function pct(x) { return x == null ? "—" : Math.round(x * 1000) / 10 + "%"; }
  var LABEL = { healthy: "Healthy", failing: "Failing", syncing: "Syncing", never: "Never synced" };
  function pill(status, label) { return '<span class="pill ' + esc(status) + '">' + esc(label || LABEL[status] || String(status).replace(/_/g, " ").toLowerCase()) + "</span>"; }
  function assetHref(key) { return "#/asset/" + key.split("/").map(encodeURIComponent).join("/"); }
  function go(key) { return " onclick=\"location.hash='" + esc(assetHref(key)) + "'\""; }
  function uiAsset(key) { return S.state ? S.state.ui_url + "/assets/" + key : "#"; }
  function uiRun(id) { return S.state ? S.state.ui_url + "/runs/" + id : "#"; }
  function hist(h) {
    var items = (h || []).slice(0, 20).reverse();
    if (!items.length) return '<span class="muted small">no runs</span>';
    return '<span class="hist" title="Last ' + items.length + ' runs, oldest first">' + items.map(function (r) {
      var c = ["SUCCESS", "FAILURE", "CANCELED"].indexOf(r.status) >= 0 ? r.status : "o";
      return '<i class="' + c + '" title="' + esc(r.status + " · " + abs(r.start) + (r.duration ? " · " + dur(r.duration) : "")) + '"></i>';
    }).join("") + "</span>";
  }
  function schedule(a) {
    if (!a.instigators.length) return a.automation ? '<span class="tag">automation</span> <span class="small muted">' + esc(a.automation) + "</span>" : '<span class="muted small">manual</span>';
    return a.instigators.map(function (i) {
      var on = i.status === "RUNNING";
      return '<div class="nowrap"><span class="tag">' + i.type + "</span>" + esc(i.name) + (on ? "" : ' <span class="pill paused">paused</span>') +
        (i.cron ? ' <span class="mono muted">' + esc(i.cron) + "</span>" : "") + "</div>";
    }).join("");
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
      // Keep the connector page that is on screen while its new detail loads, so a refresh never blanks it.
      var r = route(), keep = r.view === "asset" ? S.detail[r.key] : null;
      S.state = st; S.error = null; S.detail = {};
      if (keep && !keep.loading && !keep.error) { S.detail[r.key] = keep; refreshDetail(r.key); }
    })
      .catch(function (e) { S.error = e.message; })
      .then(function () { S.loading = false; $("updated").textContent = S.state ? "Updated " + new Date(S.state.generated_at * 1000).toLocaleTimeString() : ""; quietRender(); });
  }
  function quietRender() { var y = window.scrollY; render(); window.scrollTo(0, y); }
  function refreshDetail(key) {
    api("api/asset?key=" + encodeURIComponent(key)).then(function (x) { S.detail[key] = x; if (route().key === key) quietRender(); }).catch(function () {});
  }
  $("refresh").onclick = function () { load(); };
  if (CFG.refresh_seconds > 0) setInterval(function () { if (!document.hidden && route().view !== "new") load(true); }, CFG.refresh_seconds * 1000);

  // ---- run now ---------------------------------------------------------------------------------------------------
  var TERMINAL = ["SUCCESS", "FAILURE", "CANCELED"];
  window.__runNow = function (key, btn) {
    if (btn) { btn.disabled = true; btn.innerHTML = '<span class="spin"></span> Launching'; }
    post("api/run", { asset_key: key }).then(function (r) {
      S.runs[key] = { id: r.run_id, status: r.status, url: r.run_url, log: [] };
      var cur = location.hash; location.hash = assetHref(key); if (location.hash === cur) render();
      follow(key);
    }).catch(function (e) { S.runs[key] = { error: e.message }; render(); });
  };
  function follow(key) {
    var r = S.runs[key]; if (!r || !r.id) return;
    setTimeout(function () {
      api("api/run?run_id=" + encodeURIComponent(r.id) + (r.cursor ? "&after=" + encodeURIComponent(r.cursor) : "")).then(function (s) {
        var was = r.status; r.status = s.status;
        if (s.log) { r.log = (r.log || []).concat(s.log.events || []).slice(-2000); r.cursor = s.log.cursor || r.cursor; }
        var done = TERMINAL.indexOf(s.status) >= 0;
        if (was !== s.status) { render(); paintLog(key, true); } else paintLog(key);
        if (!done || (s.log && s.log.more)) follow(key); else load(true);
      }).catch(function () { follow(key); });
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
  function logPanel(key) {
    var r = S.runs[key]; if (!r || !r.id) return "";
    var done = TERMINAL.indexOf(r.status) >= 0;
    return '<div class="card"><h2 style="display:flex;gap:10px;align-items:center">' + (done ? "" : '<span class="spin"></span>') + "Live log " +
      '<span class="small muted" style="font-weight:400">run <a class="mono" target="_blank" href="' + esc(r.url) + '">' + esc(String(r.id).slice(0, 8)) + "</a> · " + esc(String(r.status).toLowerCase()) +
      '</span><a class="small" style="margin-left:auto;font-weight:400" target="_blank" href="' + esc(r.url) + '">Full logs in Dagster+ &#8599;</a></h2><div class="runlog" id="runlog" data-for="' + esc(key) + '">' + logLines(r) + "</div></div>";
  }
  function paintLog(key, force) {
    var el = document.getElementById("runlog"); if (!el || el.getAttribute("data-for") !== key) return;
    var stick = force || el.scrollHeight - el.scrollTop - el.clientHeight < 40;
    el.innerHTML = logLines(S.runs[key]); if (stick) el.scrollTop = el.scrollHeight;
  }
  function runBtn(a, big) {
    if (!CFG.run_now || !a.can_run) return "";
    var r = S.runs[a.key], cell = "";
    if (r && r.error) cell = '<div class="small" style="color:var(--bad);max-width:260px;white-space:normal">' + esc(r.error) + "</div>";
    if (r && r.id) {
      var done = TERMINAL.indexOf(r.status) >= 0;
      cell = '<div class="small"><a href="' + esc(r.url) + '" target="_blank" onclick="event.stopPropagation()">' + (done ? "" : '<span class="spin"></span> ') + "run " + esc(String(r.status).toLowerCase()) + "</a></div>";
      if (!done) return cell;
    }
    return '<button class="btn' + (big ? " primary" : "") + '" data-run="' + esc(a.key) + '">&#9654; Run now</button>' + cell;
  }
  document.addEventListener("click", function (ev) {
    var b = ev.target.closest && ev.target.closest("button[data-run]");
    if (!b) return;
    ev.stopPropagation(); ev.preventDefault();
    window.__runNow(b.getAttribute("data-run"), b);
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
    if (h.indexOf("asset/") === 0) return { view: "asset", key: h.slice(6).split("/").map(decodeURIComponent).join("/") };
    if (h === "assets" || h === "new" || h === "freshness" || h === "incidents") return { view: h };
    return { view: "overview" };
  }
  window.addEventListener("hashchange", function () { render(); window.scrollTo(0, 0); });
  document.addEventListener("click", function (ev) { var d = document.querySelector(".sites[open]"); if (d && !d.contains(ev.target)) d.removeAttribute("open"); });
  function nav(view) {
    var tabs = [["overview", "#/", "Overview"], ["assets", "#/assets", "Connectors"]];
    if (CFG.freshness) tabs.push(["freshness", "#/freshness", "Freshness"]);
    if (CFG.incidents) tabs.push(["incidents", "#/incidents", "Incidents"]);
    $("nav").innerHTML = tabs.map(function (t) { return '<a href="' + t[1] + '" class="' + (view === t[0] || (view === "asset" && t[0] === "assets") ? "on" : "") + '">' + t[2] + "</a>"; }).join("");
    // The page's own action is a button, and other sites sit in one menu, so the tab row stays short.
    var links = CFG.links || [];
    $("navx").innerHTML = (CFG.new_pipeline ? '<a class="btn primary' + (view === "new" ? " on" : "") + '" href="#/new">+ New pipeline</a>' : "") +
      (links.length ? '<details class="sites"><summary class="btn" title="Other monitoring sites">Sites &#9662;</summary><div class="menu">' +
        links.map(function (l) { return '<a href="' + esc(l.href) + '">' + esc(l.label) + " <span>&#8599;</span></a>"; }).join("") + "</div></details>" : "");
  }
  function render() {
    var r = route(); nav(r.view);
    if (r.view === "new") return newPipeline();
    if (S.error && !S.state) { $("main").innerHTML = '<div class="err">Could not load Dagster+ data: ' + esc(S.error) + "</div>"; return; }
    if (!S.state) return;
    if (r.view === "assets") return assets();
    if (r.view === "freshness") return freshnessView();
    if (r.view === "incidents") return incidentsView();
    if (r.view === "asset") return asset(r.key);
    overview();
  }

  // ---- overview --------------------------------------------------------------------------------------------------
  function bars(days) {
    var w = 640, h = 170, pad = 24, n = days.length, bw = Math.max(4, (w - pad * 2) / n - 6);
    var max = Math.max(1, Math.max.apply(null, days.map(function (d) { return d.success + d.failure + d.other; })));
    var out = '<svg viewBox="0 0 ' + w + " " + h + '" width="100%" role="img" aria-label="Runs per day">';
    days.forEach(function (d, i) {
      var x = pad + i * ((w - pad * 2) / n), y = h - 22, parts = [["success", "var(--ok)"], ["failure", "var(--bad)"], ["other", "var(--run)"]];
      parts.forEach(function (p) {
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
    var st = S.state, s = st.summary, A = st.assets;
    var failing = A.filter(function (a) { return a.status === "failing"; });
    var recent = A.filter(function (a) { return a.last_sync; }).sort(function (a, b) { return b.last_sync - a.last_sync; }).slice(0, 8);
    var upcoming = A.filter(function (a) { return a.next_tick; }).sort(function (a, b) { return a.next_tick - b.next_tick; }).slice(0, 6);
    var h = "<h1>Ingestion overview</h1><p class='sub'>Every ingestion asset in this Dagster+ deployment, live. Run stats cover the last " + st.lookback_days + " days.</p>";
    h += '<div class="kpis">' + kpi("Ingestion assets", s.assets, s.scheduled + " on a running schedule or sensor") +
      kpi("Healthy", s.healthy, s.assets ? pct(s.healthy / s.assets) + " of assets" : "", "ok") +
      kpi("Failing", s.failing, s.syncing + " syncing · " + s.never + " never synced", s.failing ? "bad" : "") +
      kpi("Last sync", rel(s.last_sync), abs(s.last_sync)) +
      kpi("Rows (latest syncs)", num(s.rows), s.rows_assets ? "from " + s.rows_assets + " assets that report rows" : "no asset reports row counts") +
      (BAND ? kpi("Unusual row counts", s.rows_off || 0, "latest sync outside its expected band", s.rows_off ? "bad" : "") : "") +
      kpi("Run success rate", pct(s.success_rate), s.succeeded + " of " + s.finished + " finished runs" + (s.runs_truncated ? " (latest only)" : ""), s.success_rate != null && s.success_rate < 0.9 ? "bad" : "") +
      kpi("Runs", s.runs, "avg " + dur(s.avg_duration)) +
      (st.freshness ? kpi("Late", st.freshness.late, "<a href='#/freshness'>" + pct(st.freshness.on_time_share) + " of syncs on time</a>", st.freshness.late ? "bad" : "ok") : "") +
      (st.incidents ? kpi("Incidents", st.incidents.length, "<a href='#/incidents'>" + st.incidents.filter(function (i) { return i.open; }).length + " open</a>", st.incidents.some(function (i) { return i.open; }) ? "bad" : "") : "") +
      (st.volume && st.volume.cost != null ? kpi(esc(st.volume.cost_label) + " (" + st.lookback_days + "d)", money(st.volume.cost), "from cost metadata") : "") + "</div>";
    h += '<div class="grid2"><div class="card"><h2>Runs per day</h2>' + bars(st.per_day) +
      '<div class="small muted"><span class="pill SUCCESS">success</span> <span class="pill FAILURE">failed</span> <span class="pill STARTED">other</span></div></div>';
    var odd = A.filter(function (a) { return a.status !== "failing" && (a.rows_flag === "low" || a.rows_flag === "high"); });
    var lateA = A.filter(function (a) { return a.status !== "failing" && a.freshness && a.freshness.status === "late"; });
    h += '<div class="card"><h2>Needs attention</h2>' + (failing.length || odd.length || lateA.length ? "<table>" + lateA.map(function (a) {
      return '<tr class="click"' + go(a.key) + '><td><b>' + esc(a.key) + '</b><div class="small" style="color:var(--bad)">late by ' + dur(a.freshness.late_by) + " (expected every " + dur(a.freshness.cadence.expected) + ")</div></td><td>" + runBtn(a) + "</td></tr>";
    }).join("") + failing.map(function (a) {
      return '<tr class="click"' + go(a.key) + '><td><b>' + esc(a.key) + '</b><div class="small muted">failed ' + rel(a.last_run && (a.last_run.end || a.last_run.start)) + "</div></td><td>" + runBtn(a) + "</td></tr>";
    }).join("") + odd.map(function (a) {
      return '<tr class="click"' + go(a.key) + '><td><b>' + esc(a.key) + '</b><div class="small muted">' + num(a.rows) + " rows</div>" + offBand(a.rows_flag, a.rows_band) + "</td><td>" + spark(a.rows_trend, a.rows_band) + "</td></tr>";
    }).join("") + "</table>" : '<div class="empty">Nothing is failing, and every row count is in its expected band.</div>') + "</div></div>";
    h += '<div class="grid2"><div class="card"><h2>Recently synced</h2><table><tr><th>Asset</th><th>Synced</th><th>Rows</th><th>Last run</th></tr>' + recent.map(function (a) {
      return '<tr class="click"' + go(a.key) + "><td>" + pill(a.status) + " " + esc(a.key) + "</td><td title='" + esc(abs(a.last_sync)) + "'>" + rel(a.last_sync) + "</td><td>" + num(a.rows) + "</td><td>" + dur(a.last_run && a.last_run.duration) + "</td></tr>";
    }).join("") + "</table></div>";
    h += '<div class="card"><h2>Next syncs</h2>' + (upcoming.length ? "<table>" + upcoming.map(function (a) {
      return '<tr class="click"' + go(a.key) + "><td>" + esc(a.key) + '</td><td class="nowrap" title="' + esc(abs(a.next_tick)) + '">' + rel(a.next_tick) + "</td></tr>";
    }).join("") + "</table>" : '<div class="empty">No running schedule or sensor targets these assets.</div>') + "</div></div>";
    var counted = A.filter(function (a) { return a.rows_trend && a.rows_trend.length >= 2; });
    if (counted.length) h += '<div class="card"><h2>Row counts</h2><div class="small muted" style="margin-bottom:8px">Rows per sync for every ingestion asset that reports them, over its last ' +
      Math.max.apply(null, counted.map(function (a) { return a.rows_trend.length; })) + " syncs. " + bandLegend(null) + '</div><div class="minis">' + counted.map(function (a) {
        return '<div class="mini click"' + go(a.key) + '><div class="small"><b>' + esc(a.key) + "</b> " + num(a.rows) + " rows</div>" + offBand(a.rows_flag, a.rows_band) +
          bandChart(a.rows_trend, { width: 320, height: 120, legend: false, label: a.key + " rows" }) + "</div>";
      }).join("") + "</div></div>";
    if (st.volume && (st.volume.rows != null || st.volume.cost != null)) h += volumeCard(st.volume, st.lookback_days);
    if (st.notes) h += '<div class="note small">Some views are partial: ' + esc(st.notes.join("; ")) + "</div>";
    if (st.recent_failures.length) h += '<div class="card"><h2>Recent failed runs</h2><table><tr><th>Run</th><th>Assets</th><th>Started</th><th>Duration</th></tr>' + st.recent_failures.map(function (r) {
      return "<tr><td><a class='mono' target='_blank' href='" + esc(uiRun(r.id)) + "'>" + esc(r.id.slice(0, 8)) + "</a></td><td>" + r.assets.map(function (k) { return "<a href='" + esc(assetHref(k)) + "'>" + esc(k) + "</a>"; }).join(", ") + "</td><td>" + rel(r.start) + "</td><td>" + dur(r.duration) + "</td></tr>";
    }).join("") + "</table></div>";
    $("main").innerHTML = h;
  }

  // ---- freshness & SLA ---------------------------------------------------------------------------------------------
  var FLABEL = { on_time: "On time", late: "Late", due: "Due", no_cadence: "No cadence", never: "Never synced" };
  function money(v) { return v == null ? "—" : Math.abs(v) >= 100 ? Math.round(v).toLocaleString() : (Math.round(v * 100) / 100).toLocaleString(); }
  function cadence(f) {
    if (!f.cadence) return '<span class="muted small">' + (f.status === "never" ? "never synced" : "not enough history") + "</span>";
    return "every " + dur(f.cadence.expected) + ' <span class="tag">' + esc(f.cadence.source) + "</span>";
  }
  function due(f) {
    if (f.status === "late") return '<span style="color:var(--bad)">late by ' + dur(f.late_by) + "</span>";
    if (f.due_at) return '<span title="' + esc(abs(f.due_at)) + '">due ' + rel(f.due_at) + "</span>";
    return '<span class="muted">—</span>';
  }
  function strip(f, days) {
    if (!f.days || !f.days.length) return '<span class="muted small">—</span>';
    var since = S.state.generated_at - days * 86400;
    return '<span class="strip">' + f.days.map(function (b, i) { return '<i class="' + (b ? "b" : "") + '" title="' + esc(new Date((since + i * 86400) * 1000).toLocaleDateString() + (b ? ": breached" : ": on time")) + '"></i>'; }).join("") + "</span>";
  }
  function freshnessView() {
    var st = S.state, F = st.freshness, A = st.assets.filter(function (a) { return a.freshness; });
    var h = "<h1>Freshness &amp; SLA</h1><p class='sub'>Each ingestion asset's expected cadence (from its freshness policy, else its running schedule, else its own history), when it last synced, and whether it is late. A breach is a gap between syncs longer than the cadence × " + (CFG.freshness ? CFG.freshness.tolerance : "") + " (a policy's window as is). Last " + st.lookback_days + " days.</p>";
    if (!F) { $("main").innerHTML = h + '<div class="empty">No freshness data' + (st.notes ? ": " + esc(st.notes.join("; ")) : "") + ".</div>"; return; }
    h += '<div class="kpis">' + kpi("On time", F.on_time, "of " + A.length + " assets", "ok") + kpi("Late", F.late, F.due + " due soon", F.late ? "bad" : "") +
      kpi("Syncs on time", pct(F.on_time_share), F.on_time_syncs + " of " + F.syncs + " syncs in " + st.lookback_days + " days", F.on_time_share != null && F.on_time_share < 0.95 ? "bad" : "") +
      kpi("Breaches", F.breaches, "in the window") + kpi("No cadence", F.no_cadence, "no policy, schedule or history yet") + "</div>";
    var order = { late: 0, due: 1, on_time: 2, no_cadence: 3, never: 4 };
    A = A.slice().sort(function (a, b) { return order[a.freshness.status] - order[b.freshness.status] || (b.freshness.late_by - a.freshness.late_by) || a.key.localeCompare(b.key); });
    h += '<div class="card" style="padding:4px 6px;overflow:auto"><table><tr><th>Status</th><th>Asset</th><th>Expected</th><th>Last success</th><th>Due</th><th>Breaches by day</th><th>Breaches</th><th>On time</th><th></th></tr>' + A.map(function (a) {
      var f = a.freshness;
      return '<tr class="click"' + go(a.key) + "><td>" + pill(f.status, FLABEL[f.status]) + "</td><td><b>" + esc(a.key) + "</b></td><td class='nowrap'>" + cadence(f) + "</td><td class='nowrap' title='" + esc(abs(f.last_success)) + "'>" + rel(f.last_success) +
        "</td><td class='nowrap'>" + due(f) + "</td><td>" + strip(f, st.lookback_days) + "</td><td>" + f.breaches.length + "</td><td>" + pct(f.on_time_share) + (f.syncs ? '<div class="small muted">' + f.on_time + " of " + f.syncs + "</div>" : "") + "</td><td>" + runBtn(a) + "</td></tr>";
    }).join("") + "</table></div>";
    $("main").innerHTML = h;
  }
  function freshnessCard(a) {
    var f = a.freshness, days = S.state.lookback_days, since = S.state.generated_at - days * 86400, span = S.state.generated_at - since;
    var h = '<div class="card"><h2>Freshness &amp; SLA ' + pill(f.status, FLABEL[f.status]) + "</h2>";
    h += '<div class="kpis">' + kpi("Expected", f.cadence ? "every " + dur(f.cadence.expected) : "—", f.cadence ? "from its " + esc(f.cadence.source) + " · breach after " + dur(f.cadence.allowed) : "no policy, schedule or history yet") +
      kpi("Last success", rel(f.last_success), abs(f.last_success)) + kpi(f.status === "late" ? "Late by" : "Due", f.status === "late" ? dur(f.late_by) : rel(f.due_at), f.due_at ? abs(f.due_at) : "", f.status === "late" ? "bad" : "") +
      kpi("Syncs on time", pct(f.on_time_share), f.syncs ? f.on_time + " of " + f.syncs + " in " + days + " days" : "no syncs in the window") + "</div>";
    if (f.cadence) {
      h += '<div class="small muted">Breaches over the last ' + days + " days (red: the asset was overdue)</div><div class='tl'>" + f.breaches.map(function (b) {
        var x0 = Math.max(0, (b.start - since) / span), x1 = Math.min(1, ((b.end == null ? S.state.generated_at : b.end) - since) / span);
        return '<i class="' + (b.end == null ? "open" : "") + '" style="left:' + (x0 * 100).toFixed(2) + "%;width:" + Math.max(0.3, (x1 - x0) * 100).toFixed(2) + '%" title="' + esc(abs(b.start) + " → " + (b.end ? abs(b.end) : "now") + " · " + dur(b.duration)) + '"></i>';
      }).join("") + '</div><div class="small muted" style="display:flex;justify-content:space-between"><span>' + esc(new Date(since * 1000).toLocaleDateString()) + "</span><span>now</span></div>";
      if (f.breaches.length) h += '<table style="margin-top:8px"><tr><th>Overdue from</th><th>Until</th><th>Overdue for</th></tr>' + f.breaches.map(function (b) {
        return "<tr><td>" + esc(abs(b.start)) + "</td><td>" + (b.end ? esc(abs(b.end)) : pill("open", "still late")) + "</td><td>" + dur(b.duration) + "</td></tr>";
      }).join("") + "</table>";
    }
    return h + "</div>";
  }

  // ---- incidents -------------------------------------------------------------------------------------------------
  function trig(t) {
    if (!t) return '<span class="muted">—</span>';
    return '<span class="tag">' + esc(t.kind) + "</span>" + esc(t.label) + (t.by ? ' <span class="small muted">by ' + esc(t.by) + "</span>" : "");
  }
  function incDur(i) { return i.duration != null ? i.duration : S.state.generated_at - i.start; }
  function incidentTable(list, compact) {
    return "<table><tr><th>Status</th>" + (compact ? "" : "<th>Assets</th>") + "<th>Started</th><th>Ended</th><th>Duration</th><th>Failures</th><th>Resolved by</th><th>Runs</th></tr>" + list.map(function (i) {
      var runs = i.failed_runs.slice(0, 6).map(function (id) { return "<a class='mono' target='_blank' href='" + esc(uiRun(id)) + "' title='failed run'>" + esc(id.slice(0, 8)) + "</a>"; });
      if (i.resolved_by && i.resolved_by.run_id) runs.push("<a class='mono' style='color:var(--ok)' target='_blank' href='" + esc(uiRun(i.resolved_by.run_id)) + "' title='run that fixed it'>" + esc(i.resolved_by.run_id.slice(0, 8)) + " &#10003;</a>");
      return "<tr><td>" + pill(i.open ? "open" : "resolved", i.open ? "Open" : "Resolved") + "</td>" + (compact ? "" : "<td>" + i.targets.map(function (k) { return "<a href='" + esc(assetHref(k)) + "'>" + esc(k) + "</a>"; }).join("<br>") + "</td>") +
        "<td class='nowrap' title='" + esc(abs(i.start)) + "'>" + esc(abs(i.start)) + "</td><td class='nowrap'>" + (i.end ? esc(abs(i.end)) : '<span class="muted">ongoing</span>') + "</td><td class='nowrap'>" + dur(incDur(i)) + (i.open ? " <span class='small muted'>so far</span>" : "") +
        "</td><td>" + i.failures + (i.retries ? ' <span class="small muted">(' + i.retries + " retries)</span>" : "") + "</td><td>" + (i.open ? '<span class="muted">not yet</span>' : trig(i.resolved_by && i.resolved_by.trigger)) + "</td><td class='small'>" + runs.join(" ") + "</td></tr>";
    }).join("") + "</table>";
  }
  function incidentsView() {
    var st = S.state, I = st.incidents || [];
    var h = "<h1>Incidents</h1><p class='sub'>Failed runs of ingestion assets over the last " + st.lookback_days + " days, grouped: consecutive failures of an asset are one incident until it succeeds, and failures of different assets within " + (CFG.incidents ? CFG.incidents.gap_minutes : "") + " minutes of each other join the same incident.</p>";
    var closed = I.filter(function (i) { return !i.open; }), mttr = closed.length ? closed.reduce(function (s, i) { return s + incDur(i); }, 0) / closed.length : null;
    var byKind = {}; closed.forEach(function (i) { var k = i.resolved_by && i.resolved_by.trigger ? i.resolved_by.trigger.kind : "other"; byKind[k] = (byKind[k] || 0) + 1; });
    h += '<div class="kpis">' + kpi("Incidents", I.length, "in " + st.lookback_days + " days") + kpi("Open", I.length - closed.length, "still failing", I.length - closed.length ? "bad" : "ok") +
      kpi("Mean time to recover", dur(mttr), closed.length + " resolved") + kpi("Downtime", dur(I.reduce(function (s, i) { return s + incDur(i); }, 0)), "summed over incidents") +
      kpi("Fixed by", Object.keys(byKind).length ? Object.keys(byKind).map(function (k) { return byKind[k] + " " + k; }).join(" · ") : "—", "what ran the passing run") + "</div>";
    h += '<div class="card" style="overflow:auto">' + (I.length ? incidentTable(I, false) : '<div class="empty">No failed runs in the last ' + st.lookback_days + " days.</div>") + "</div>";
    $("main").innerHTML = h;
  }

  // ---- rows and cost per run -------------------------------------------------------------------------------------
  function volumeCard(v, days) {
    var hasRows = v.rows != null, hasCost = v.cost != null, label = CFG.volume ? CFG.volume.cost_label : "Cost";
    var w = 640, hh = 150, pad = 24, n = v.per_day.length, bw = Math.max(4, (w - pad * 2) / n - 6);
    var chart = function (f, color) {
      var max = Math.max(1e-9, Math.max.apply(null, v.per_day.map(function (d) { return d[f] || 0; })));
      return '<svg viewBox="0 0 ' + w + " " + hh + '" width="100%">' + v.per_day.map(function (d, i) {
        var x = pad + i * ((w - pad * 2) / n), bh = ((d[f] || 0) / max) * (hh - 40);
        return '<rect x="' + x + '" y="' + (hh - 22 - bh) + '" width="' + bw + '" height="' + bh + '" rx="2" fill="' + color + '"><title>' + d.day + ": " + (f === "cost" ? money(d[f]) : num(d[f])) + "</title></rect>" +
          (n <= 14 || i % Math.ceil(n / 10) === 0 ? '<text x="' + (x + bw / 2) + '" y="' + (hh - 6) + '" text-anchor="middle">' + d.day.slice(5) + "</text>" : "");
      }).join("") + "</svg>";
    };
    return '<div class="grid2" style="grid-template-columns:1fr 1fr">' + (hasRows ? '<div class="card"><h2>Rows per day <span class="small muted" style="font-weight:400">' + num(v.rows) + " in " + days + " days</span></h2>" + chart("rows", "var(--accent)") + "</div>" : "") +
      (hasCost ? '<div class="card"><h2>' + esc(label) + ' per day <span class="small muted" style="font-weight:400">' + money(v.cost) + " in " + days + " days</span></h2>" + chart("cost", "var(--warn)") + "</div>" : "") + "</div>";
  }
  function perRunCard(rows) {
    var hasCost = rows.some(function (r) { return r.cost != null; }), label = CFG.volume ? CFG.volume.cost_label : "Cost";
    var withRows = rows.filter(function (r) { return r.rows != null; });
    return '<div class="card"><h2>Rows' + (hasCost ? " and " + esc(label.toLowerCase()) : "") + ' per run</h2><table><tr><th>Run</th><th>When</th><th>Rows</th>' + (hasCost ? "<th>" + esc(label) + "</th>" : "") + "<th>Rows / min</th><th>Duration</th><th>Materializations</th></tr>" + rows.slice(0, 20).map(function (r) {
      return "<tr><td><a class='mono' target='_blank' href='" + esc(uiRun(r.run_id)) + "'>" + esc(r.run_id.slice(0, 8)) + "</a></td><td title='" + esc(abs(r.t)) + "'>" + rel(r.t) + "</td><td>" + num(r.rows) + "</td>" + (hasCost ? "<td>" + money(r.cost) + "</td>" : "") +
        "<td>" + (r.rows != null && r.duration ? num(Math.round(r.rows / (r.duration / 60))) : "—") + "</td><td>" + dur(r.duration) + "</td><td>" + r.materializations + "</td></tr>";
    }).join("") + "</table>" + (withRows.length ? '<div class="small muted" style="margin-top:6px">Average ' + num(Math.round(withRows.reduce(function (s, r) { return s + r.rows; }, 0) / withRows.length)) + " rows per run over " + withRows.length + " runs.</div>" : "") + "</div>";
  }

  // ---- asset list ------------------------------------------------------------------------------------------------
  function assets() {
    var A = S.state.assets, f = S.filter;
    var shown = A.filter(function (a) {
      return (!f.status || a.status === f.status) && (!f.q || (a.key + " " + (a.group || "") + " " + a.kinds.join(" ")).toLowerCase().indexOf(f.q.toLowerCase()) >= 0);
    });
    var counts = {}; A.forEach(function (a) { counts[a.status] = (counts[a.status] || 0) + 1; });
    var h = "<h1>Connectors</h1><p class='sub'>" + A.length + " ingestion assets. Click one for its runs, errors, metadata and lineage.</p>";
    h += '<div class="filters"><input type="search" id="q" placeholder="Filter by name, group or kind" value="' + esc(f.q) + '">' +
      [["", "All", A.length], ["healthy", "Healthy"], ["failing", "Failing"], ["syncing", "Syncing"], ["never", "Never synced"]].map(function (c) {
        return '<button class="chip' + (f.status === c[0] ? " on" : "") + '" data-s="' + c[0] + '">' + c[1] + " " + (c[2] != null ? c[2] : counts[c[0]] || 0) + "</button>";
      }).join("") + "</div>";
    h += '<div class="card" style="padding:4px 6px;overflow:auto"><table><tr><th>Status</th><th>Asset</th><th>Schedule / sensor</th><th>Last sync</th><th>Rows</th><th>Row trend</th><th>Last run</th><th>Sync history</th><th>Success</th><th>Next tick</th><th></th></tr>' +
      (shown.length ? shown.map(function (a) {
        return '<tr class="click"' + go(a.key) + "><td>" + pill(a.status) + "</td><td><b>" + esc(a.key) + "</b><div>" +
          (a.group ? '<span class="tag">' + esc(a.group) + "</span>" : "") + a.kinds.map(function (k) { return '<span class="tag">' + esc(k) + "</span>"; }).join("") + "</div></td><td>" + schedule(a) +
          "</td><td class='nowrap' title='" + esc(abs(a.last_sync)) + "'>" + rel(a.last_sync) + "</td><td>" + num(a.rows) + offBand(a.rows_flag, a.rows_band) + "</td><td>" + spark(a.rows_trend || [], a.rows_band) + "</td><td class='nowrap'>" +
          (a.last_run ? pill(a.last_run.status) + '<div class="small muted">' + dur(a.last_run.duration) + "</div>" : '<span class="muted">—</span>') + "</td><td>" + hist(a.history) +
          "</td><td>" + pct(a.success_rate) + "</td><td class='nowrap' title='" + esc(abs(a.next_tick)) + "'>" + rel(a.next_tick) + "</td><td>" + runBtn(a) + "</td></tr>";
      }).join("") : '<tr><td colspan="11" class="empty">No ingestion assets match.</td></tr>') + "</table></div>";
    $("main").innerHTML = h;
    var q = $("q"); q.oninput = function () { f.q = q.value; var pos = q.selectionStart; assets(); var n = $("q"); n.focus(); n.setSelectionRange(pos, pos); };
    Array.prototype.forEach.call(document.querySelectorAll(".chip"), function (b) { b.onclick = function () { f.status = b.getAttribute("data-s"); assets(); }; });
  }

  // ---- asset detail ----------------------------------------------------------------------------------------------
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
      case "IntMetadataEntry": return num(e.intValue != null ? e.intValue : Number(e.intRepr));
      case "FloatMetadataEntry": return esc(e.floatValue);
      case "BoolMetadataEntry": return esc(e.boolValue);
      case "UrlMetadataEntry": return '<a target="_blank" href="' + esc(e.url) + '">' + esc(e.url) + "</a>";
      case "PathMetadataEntry": return '<span class="mono">' + esc(e.path) + "</span>";
      case "TimestampMetadataEntry": return esc(abs(e.timestamp));
      case "MarkdownMetadataEntry": return '<pre class="code">' + esc(e.mdStr) + "</pre>";
      case "JsonMetadataEntry": try { return '<pre class="code">' + esc(JSON.stringify(JSON.parse(e.jsonString), null, 2)) + "</pre>"; } catch (x) { return esc(e.jsonString); }
      case "TableSchemaMetadataEntry": return (e.schema && e.schema.columns || []).map(function (c) { return '<span class="tag">' + esc(c.name) + " " + esc(c.type) + "</span>"; }).join("");
      default: return '<span class="muted">' + esc(String(e.__typename).replace("MetadataEntry", "")) + "</span>";
    }
  }
  function asset(key) {
    var d = S.detail[key], crumbs = '<div class="crumbs"><a href="#/assets">Connectors</a> / ' + esc(key) + "</div>";
    if (!d) {
      $("main").innerHTML = crumbs + '<div class="empty"><span class="spin"></span> Loading ' + esc(key) + "…</div>";
      S.detail[key] = { loading: true };
      api("api/asset?key=" + encodeURIComponent(key)).then(function (x) { S.detail[key] = x; }).catch(function (e) { S.detail[key] = { error: e.message }; }).then(function () { if (route().key === key) render(); });
      return;
    }
    if (d.loading) return;
    if (d.error) { $("main").innerHTML = crumbs + '<div class="err">' + esc(d.error) + "</div>"; return; }
    var a = (S.state.assets.filter(function (x) { return x.key === key; })[0]) || d.asset;
    var h = crumbs + '<div style="display:flex;gap:14px;align-items:center;flex-wrap:wrap;margin-bottom:6px"><h1 style="margin:0">' + esc(key) + "</h1>" + pill(a.status) +
      '<span style="margin-left:auto;display:flex;gap:8px;align-items:center">' + runBtn(a, true) + notifyBtn({ kind: "asset", asset: key }) + '<a class="btn" target="_blank" href="' + esc(uiAsset(key)) + '">Open in Dagster+ &#8599;</a></span></div>';
    h += '<p class="sub">' + esc(a.description || "") + (a.group ? ' <span class="tag">' + esc(a.group) + "</span>" : "") + a.kinds.map(function (k) { return '<span class="tag">' + esc(k) + "</span>"; }).join("") +
      (a.owners.length ? ' <span class="small muted">owners: ' + esc(a.owners.join(", ")) + "</span>" : "") + "</p>" + logPanel(key) + notifyPanel({ kind: "asset", asset: key });
    h += '<div class="kpis">' + kpi("Last sync", rel(a.last_sync), abs(a.last_sync)) + kpi("Rows (last sync)", num(a.rows), a.rows_band ? "expected " + bnum(a.rows_band.lo) + " to " + bnum(a.rows_band.hi) : "", a.rows_flag === "low" || a.rows_flag === "high" ? "bad" : "") +
      kpi("Success rate", pct(a.success_rate), a.runs + " runs in " + d.lookback_days + " days", a.success_rate != null && a.success_rate < 0.9 ? "bad" : "") +
      kpi("Avg duration", dur(a.avg_duration)) + kpi("Next tick", rel(a.next_tick), abs(a.next_tick)) + "</div>";
    // Charts right under the stat tiles: they're what people open an asset to look at.
    var rc = bandChart(d.materializations.slice().reverse().map(function (m) { return { t: m.timestamp, v: m.rows, note: m.partition ? "partition " + m.partition : "" }; }), { label: "Row count" });
    h += '<div class="card"><h2>Row count per sync</h2>' + (rc || '<div class="empty">' + (d.materializations.some(function (m) { return m.rows != null; }) ? "Needs two syncs that report rows." : "This asset doesn't report a row count (dagster/row_count metadata).") + "</div>") + "</div>";
    if (a.volume && a.volume.some(function (r) { return r.rows != null || r.cost != null; })) h += perRunCard(a.volume);
    if (a.freshness) h += freshnessCard(a);
    var myInc = (S.state.incidents || []).filter(function (i) { return i.targets.indexOf(key) >= 0; });
    if (S.state.incidents) h += '<div class="card"><h2>Incidents <span class="small muted" style="font-weight:400">last ' + d.lookback_days + " days</span></h2>" + (myInc.length ? incidentTable(myInc, true) : '<div class="empty">No failed runs in the window.</div>') + "</div>";
    h += '<div class="card"><h2>Schedule &amp; sensors</h2>' + schedule(a) + "</div>";
    h += '<div class="card"><h2>Recent runs</h2>' + (a.history.length ? '<div style="margin-bottom:10px">' + hist(a.history) + "</div><table><tr><th>Run</th><th>Status</th><th>Started</th><th>Duration</th></tr>" + a.history.map(function (r) {
      return "<tr><td><a class='mono' target='_blank' href='" + esc(uiRun(r.id)) + "'>" + esc(r.id.slice(0, 8)) + "</a></td><td>" + pill(r.status) + "</td><td title='" + esc(abs(r.start)) + "'>" + rel(r.start) + "</td><td>" + dur(r.duration) + "</td></tr>";
    }).join("") + "</table>" : '<div class="empty">No runs in the last ' + d.lookback_days + " days.</div>") + "</div>";
    if (d.failures.length) h += '<div class="card"><h2>Failures</h2>' + d.failures.map(function (f) {
      var e = f.error || {};
      return '<div style="margin-bottom:14px"><div>' + pill(f.status) + ' <a class="mono" target="_blank" href="' + esc(uiRun(f.id)) + '">' + esc(f.id.slice(0, 8)) + "</a> <span class='muted small'>" + esc(abs(f.start)) +
        (e.step ? " · step " + esc(e.step) : "") + (e.class_name ? " · " + esc(e.class_name) : "") + "</span></div>" + (e.message ? '<div class="err mono">' + esc(e.message) + "</div>" : "") + "</div>";
    }).join("") + "</div>";
    var last = d.materializations[0], shown = last ? shownMeta(last.metadata) : [];
    h += '<div class="grid2" style="grid-template-columns:1fr 1fr"><div class="card"><h2>Latest metadata</h2>' + (shown.length ? '<div class="meta">' + shown.map(function (e) {
      return '<div class="k">' + esc(e.label) + "</div><div>" + metaValue(e) + "</div>";
    }).join("") + "</div>" : '<div class="empty">The last materialization recorded no metadata.</div>') + "</div>";
    h += '<div class="card"><h2>Lineage</h2><div class="small muted">Upstream</div><div class="tree">' + (d.upstream.length ? d.upstream.map(function (n) {
      return '<div style="padding-left:' + (n.level - 1) * 16 + 'px">&#8593; ' + esc(n.key) + "</div>"; }).join("") : '<div class="muted">none: this is where data enters</div>') +
      '</div><div class="small muted" style="margin-top:10px">Downstream</div><div class="tree">' + (d.downstream.length ? d.downstream.map(function (n) {
      var known = S.state.assets.some(function (x) { return x.key === n.key; });
      return '<div style="padding-left:' + (n.level - 1) * 16 + 'px">&#8595; ' + (known ? '<a href="' + esc(assetHref(n.key)) + '">' + esc(n.key) + "</a>" : '<a target="_blank" href="' + esc(uiAsset(n.key)) + '">' + esc(n.key) + "</a>") +
        (n.group ? ' <span class="tag">' + esc(n.group) + "</span>" : "") + "</div>"; }).join("") : '<div class="muted">nothing reads this asset</div>') + "</div></div></div>";
    h += previewCard(last && last.metadata);
    h += '<div class="card"><h2>Materializations</h2>' + (d.materializations.length ? "<table><tr><th>When</th><th>Rows</th><th>Partition</th><th>Run</th></tr>" + d.materializations.map(function (m) {
      return "<tr><td title='" + esc(abs(m.timestamp)) + "'>" + rel(m.timestamp) + "</td><td>" + num(m.rows) + "</td><td>" + esc(m.partition || "") + "</td><td><a class='mono' target='_blank' href='" + esc(uiRun(m.run_id)) + "'>" + esc(String(m.run_id).slice(0, 8)) + "</a></td></tr>";
    }).join("") + "</table>" : '<div class="empty">Never materialized.</div>') + "</div>";
    $("main").innerHTML = h;
  }

  // ---- new pipeline: a step wizard (Source, Connection, Destination, Partitions, Schedule, Review) -----------------
  // Every ingestion component in the registry shares the same field families (destination_*, partition_*, freshness_*,
  // retry_policy_*), so each step shows the few fields that matter there; everything else sits under "More options".
  var STEPS = [["source", "Source"], ["connection", "Connection"], ["destination", "Destination"], ["partitions", "Partitions"], ["schedule", "Schedule"], ["review", "Review"]];
  var RX = {
    dest: /^(destination($|_)|dataset_name$|bucket_url$|athena_query_result_bucket$|persist_only$|on_schema_change$|write_disposition$|if_exists$|schema_name$|table_name_map$|staging_)/,
    part: /^(partition_|backfill_policy)/,
    sched: /^(freshness_|retry_policy_)/,
    adv: /^(group_name|description|owners|kinds|deps|asset_tags|tags|include_preview_metadata|preview_rows|column_lineage|asset_shape|hash_columns|hash_salt|hash_salt_env_var|exclude_columns|max_rows_per_resource|resource_key|dry_run|verify_ssl|page_size|limit|max_pages|page_limit|column_mapping|dtype_mapping|code_version|op_tags|asset_key|max_messages)$/,
    env: /(_env_var|_env)$/i,
    secret: /(password|passwd|secret|token|api_?key|private_?key|access_?key|credentials?(_url)?|client_secret|connection_string|dsn)$/i,
    primarySource: /^(asset_name|resources|start_date|end_date|base_url|api_url|account_id|subdomain|domain|project_id|region|host|port|database|username|user|email|table_name|tables|query|file_format|path|url|endpoint|topic|owner|repo|repos|spreadsheet_id|sheet_name|site_id|base_id|workspace_id|organization|org|team_id)$/
  };
  var TIME = ["hourly", "daily", "weekly", "monthly"];
  var DOW = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];

  function specOf(n) { var sch = S.form && S.schema[S.form.id]; return (sch && sch.attributes && sch.attributes[n]) || {}; }
  function stepOf(n) {
    // A schema can place a field itself (as in Dagster Designer): x-dagster-step connect | load | destination | advanced.
    var hint = specOf(n)["x-dagster-step"];
    if (hint === "connect" || hint === "load") return "connection";
    if (hint === "destination") return "destination";
    if (hint === "advanced") return "review";
    if (RX.part.test(n)) return "partitions";
    if (RX.sched.test(n)) return "schedule";
    if (RX.dest.test(n)) return "destination";
    if (RX.adv.test(n)) return "review";
    return "connection";
  }
  function isEnv(n) { return RX.env.test(n); }
  function isSecret(n) { var x = specOf(n)["x-dagster-secret"]; return typeof x === "boolean" ? x : !isEnv(n) && RX.secret.test(n) && !/(^|_)resource_(key|name)$/.test(n); }
  var DEST_LABELS = { snowflake: "Snowflake", bigquery: "BigQuery", postgres: "Postgres", redshift: "Redshift", filesystem: "Cloud storage", duckdb: "DuckDB",
                      databricks: "Databricks", athena: "Athena", clickhouse: "ClickHouse", mssql: "SQL Server", motherduck: "MotherDuck" };
  function destName(d) { return DEST_LABELS[d] || nice(d); }
  function nice(n) {
    var words = n.replace(/_env_var$|_env$/, "").split("_");
    var up = { api: "API", url: "URL", id: "ID", sql: "SQL", ssl: "SSL", oauth: "OAuth", dsn: "DSN", s3: "S3", gcs: "GCS" };
    return words.map(function (w, i) { return up[w] || (i ? w : w.charAt(0).toUpperCase() + w.slice(1)); }).join(" ");
  }
  function hidden(n, attrs) { return isSecret(n) && !attrs[n].required && attrs[n + "_env_var"]; }  // the env-var twin replaces it
  function isReq(spec) { return spec.required && spec.default == null; }

  function blankForm() {
    return { step: 0, q: "", id: null, folder: "", values: {}, prompt: "", notes: null, busy: false, error: null, yaml: "", yamlPath: "", result: null,
             schedule: { mode: "none", minute: 0, time: "06:00", dow: 1, dom: 1, cron: "", timezone: (Intl.DateTimeFormat().resolvedOptions().timeZone || ""), status: "RUNNING" } };
  }

  function newPipeline() {
    var np = CFG.new_pipeline;
    if (!np) { $("main").innerHTML = '<div class="empty">The New pipeline tab is not enabled.</div>'; return; }
    if (!S.catalog) {
      $("main").innerHTML = '<div class="empty"><span class="spin"></span> Loading the ingestion components…</div>';
      S.catalog = { loading: true, components: [] };
      api("api/catalog").then(function (c) { S.catalog = c; }).catch(function (e) { S.catalog = { error: e.message, components: [] }; }).then(newPipeline);
      return;
    }
    if (S.catalog.loading) return;
    if (!S.form) S.form = blankForm();
    var F = S.form;
    if (F.step > 0 && F.id && !S.schema[F.id]) {
      $("main").innerHTML = '<div class="empty"><span class="spin"></span> Reading the component\'s fields…</div>';
      var want = F.id; S.schema[want] = { loading: true };
      api("api/catalog?id=" + encodeURIComponent(want)).then(function (s) { S.schema[want] = s; }).catch(function (e) { S.schema[want] = { error: e.message }; }).then(newPipeline);
      return;
    }
    var sch = F.id ? S.schema[F.id] : null;
    if (sch && sch.loading) return;
    if (sch && !sch.error && F.defaulted !== F.id) {  // the values this site starts every form with (new_pipeline.defaults)
      F.defaulted = F.id;
      Object.keys(sch.defaults || {}).forEach(function (n) { if (F.values[n] === undefined || F.values[n] === "") F.values[n] = sch.defaults[n]; });
    }
    var key = STEPS[F.step][0];
    var h = "<h1>New pipeline</h1><p class='sub'>Builds a <span class='mono'>defs.yaml</span> from a registry ingestion component and opens a pull request on <b>" +
      esc(np.repo) + "</b> (into <b>" + esc(np.base_branch) + "</b>). Nothing runs until it's merged and deployed.</p>";
    h += '<div class="steps">' + STEPS.map(function (s, i) {
      var can = i === 0 || F.id;
      return '<a class="' + (i === F.step ? "on" : i < F.step ? "done" : "") + (can ? "" : " off") + '" data-step="' + i + '"><b>' + (i < F.step ? "&#10003;" : i + 1) + "</b>" + s[1] + "</a>";
    }).join("") + "</div>";
    h += '<div class="card wiz">';
    if (sch && sch.error) h += '<div class="err">' + esc(sch.error) + "</div>";
    else if (key === "source") h += stepSource();
    else h += '<div class="wizhead"><b>' + esc(sch.name) + '</b> <span class="mono muted">' + esc(sch.id) + "</span>" +
      (sch.readme_url ? ' · <a target="_blank" href="' + esc(sch.readme_url.replace("raw.githubusercontent.com", "github.com").replace("/main/", "/blob/main/")) + '">README</a>' : "") + "</div>" +
      ({ connection: stepConnection, destination: stepDestination, partitions: stepPartitions, schedule: stepSchedule, review: stepReview })[key](sch);
    if (F.error) h += '<div class="err">' + esc(F.error) + "</div>";
    if (key !== "source") h += '<div class="wizfoot"><button class="btn" id="back">&larr; Back</button>' +
      (key === "review" ? '<button class="btn primary" id="openpr"' + (F.busy || F.result ? " disabled" : "") + ">" + (F.busy === "pr" ? '<span class="spin"></span> Opening…' : "Open pull request") + "</button>"
                        : '<button class="btn primary" id="next">Next: ' + STEPS[F.step + 1][1] + " &rarr;</button>") + "</div>";
    h += "</div>";
    $("main").innerHTML = h;
    wire(sch, key);
  }

  // ---- step bodies -------------------------------------------------------------------------------------------------
  function stepSource() {
    var F = S.form, C = S.catalog, h = "";
    if (C.error) h += '<div class="err">' + esc(C.error) + "</div>";
    if (C.agent) h += '<h2>Describe it</h2><div class="small muted" style="margin-bottom:6px">A small agent that only knows the registry\'s ingestion components picks one and fills in the steps for you to review.</div>' +
      '<textarea id="prompt" placeholder="e.g. Pull Stripe charges and customers into our Postgres warehouse every morning">' + esc(F.prompt) + '</textarea><div style="margin:8px 0 18px"><button class="btn primary" id="ask"' + (F.busy ? " disabled" : "") + ">" + (F.busy === "agent" ? '<span class="spin"></span> Thinking…' : "Suggest a pipeline") + "</button></div>" +
      (F.notes ? '<div class="note">' + esc(F.notes) + "</div>" : "") + "<h2>Or pick a source</h2>";
    else h += "<h2>Pick a source</h2>";
    if (C.destinations) h += '<div class="small muted" style="margin:-4px 0 8px">' + C.components.length + " source" + (C.components.length === 1 ? "" : "s") + " that load into " + C.destinations.map(function (d) { return d === "none" ? "the asset's output" : destName(d); }).join(" or ") + " (this site's choice).</div>";
    h += '<input type="search" id="cq" placeholder="Search ' + C.components.length + ' ingestion components (Stripe, Postgres, HubSpot…)" value="' + esc(F.q) + '" style="width:100%;margin-bottom:10px;min-width:0"><div class="srcgrid" id="picker"></div>';
    return h;
  }

  function field(sch, n, opts) {
    var F = S.form, s = sch.attributes[n], req = isReq(s);
    opts = opts || {};
    var label = opts.label || (isEnv(n) || isSecret(n) ? nice(n) : nice(n));
    var desc = opts.desc != null ? opts.desc : String(s.description || "").slice(0, 260);
    var input;
    if (isEnv(n) || isSecret(n)) {
      var raw = F.values[n] == null ? "" : String(F.values[n]);
      var m = raw.match(/^\{\{\s*env\.([A-Za-z_][A-Za-z0-9_]*)\s*\}\}$/);
      input = '<div class="envin"><span>env</span><input type="text" id="e_' + n + '" value="' + esc(isEnv(n) ? raw : m ? m[1] : "") + '" placeholder="' + esc(n.replace(/_env_var$|_env$/, "").toUpperCase()) + '" spellcheck="false"></div>';
      desc = "Name of an environment variable in Dagster+ that holds it. The value never goes in the YAML." + (desc ? " " + desc : "");
    } else input = fieldInput(n, s, F.values[n]);
    return '<div class="field"><label>' + (isEnv(n) || isSecret(n) ? "&#128274; " : "") + esc(label) + (req ? ' <span class="req">*</span>' : "") + ' <span class="mono muted fname">' + esc(n) + '</span></label><div class="d">' + esc(desc) + "</div>" + input + "</div>";
  }
  function more(sch, names, title) {
    names = names.filter(function (n) { return !hidden(n, sch.attributes); });
    if (!names.length) return "";
    var set = names.filter(function (n) { return S.form.values[n] != null && S.form.values[n] !== ""; }).length;
    return "<details" + (set ? " open" : "") + "><summary>" + (title || "More options") + " (" + names.length + ")</summary>" + names.map(function (n) { return field(sch, n); }).join("") + "</details>";
  }
  function inStep(sch, step) { return Object.keys(sch.attributes).filter(function (n) { return stepOf(n) === step && !hidden(n, sch.attributes); }); }

  function stepConnection(sch) {
    var F = S.form, A = sch.attributes, names = inStep(sch, "connection");
    var creds = names.filter(function (n) { return isEnv(n) || isSecret(n); });
    var main = names.filter(function (n) { return creds.indexOf(n) < 0 && (isReq(A[n]) || RX.primarySource.test(n) || (F.values[n] != null && F.values[n] !== "")); });
    var rest = names.filter(function (n) { return creds.indexOf(n) < 0 && main.indexOf(n) < 0; });
    var h = "<h2>Connection</h2><p class='sub'>How the pipeline reaches " + esc(sch.name.replace(/ Ingestion$/, "")) + " and what it pulls.</p>";
    h += '<div class="field"><label>Pipeline name <span class="req">*</span></label><div class="d">Its folder under <span class="mono">' + esc(CFG.new_pipeline.defs_path) + '</span> (snake_case).</div><input type="text" id="folder" value="' + esc(F.folder) + '"></div>';
    if (creds.length) h += "<h3>Credentials</h3>" + creds.map(function (n) { return field(sch, n); }).join("");
    if (main.length) h += "<h3>What to sync</h3>" + main.map(function (n) { return field(sch, n, n === "asset_name" ? { desc: "The Dagster asset this pipeline creates. Defaults to the pipeline name." } : null); }).join("");
    return h + more(sch, rest);
  }

  function stepDestination(sch) {
    var F = S.form, A = sch.attributes, names = inStep(sch, "destination");
    var h = "<h2>Destination</h2>";
    if (!names.length) return h + "<p class='sub'>This component returns its data as the asset's output (your IO manager stores it). Nothing to set here.</p>";
    var dest = F.values.destination || "";
    if (A.destination && A.destination.enum) {
      h += "<p class='sub'>Where the data lands." + (sch.allow_no_destination ? "" : " This site allows " + A.destination.enum.map(destName).join(", ") + ".") + "</p><div class='choices grid'>" + (sch.allow_no_destination ? [["", "Asset output", "the IO manager stores it"]] : []).concat(A.destination.enum.map(function (d) { return [d, destName(d), ""]; })).map(function (c) {
        return '<button class="choice' + (dest === c[0] ? " on" : "") + '" data-dest="' + esc(c[0]) + '"><b>' + esc(c[1]) + "</b>" + (c[2] ? '<span class="small muted">' + esc(c[2]) + "</span>" : "") + "</button>";
      }).join("") + "</div>";
    }
    var main = [];
    if (dest) {
      ["dataset_name", "destination_credentials_env_var"].forEach(function (n) { if (A[n]) main.push(n); });
      if ((dest === "filesystem" || dest === "athena") && A.bucket_url) main.push("bucket_url");
      if (dest === "athena" && A.athena_query_result_bucket) main.push("athena_query_result_bucket");
    }
    var rest = names.filter(function (n) { return n !== "destination" && main.indexOf(n) < 0; });
    if (!dest) rest = rest.filter(function (n) { return !/^(destination_|dataset_name|bucket_url|athena_)/.test(n); });
    h += main.map(function (n) {
      return field(sch, n, n === "destination_credentials_env_var" ? { label: destName(dest) + " connection", desc: "A connection string (URL) for " + destName(dest) + ", as dlt expects it." } : n === "dataset_name" ? { label: "Dataset / schema", desc: "Defaults to the asset name." } : null);
    }).join("");
    return h + more(sch, rest);
  }

  function stepPartitions(sch) {
    var F = S.form, A = sch.attributes, names = inStep(sch, "partitions");
    var h = "<h2>Partitions</h2>";
    if (!A.partition_type) return h + "<p class='sub'>This component isn't partitioned: every run syncs what the source returns.</p>";
    var pt = F.values.partition_type || "";
    h += "<p class='sub'>Split the data into time windows so a run (or a backfill) loads one window at a time.</p><div class='choices grid'>" +
      [["", "Not partitioned", "each run syncs everything new"]].concat(TIME.filter(function (t) { return !A.partition_type.enum || A.partition_type.enum.indexOf(t) >= 0; }).map(function (t) { return [t, nice(t), "one window per " + t.replace(/ly$/, "").replace("dai", "day")]; })).map(function (c) {
        return '<button class="choice' + (pt === c[0] ? " on" : "") + '" data-part="' + esc(c[0]) + '"><b>' + esc(c[1]) + '</b><span class="small muted">' + esc(c[2]) + "</span></button>";
      }).join("") + "</div>";
    var main = [];
    if (TIME.indexOf(pt) >= 0) ["partition_start", "partition_date_column", "backfill_policy"].forEach(function (n) { if (A[n]) main.push(n); });
    h += main.map(function (n) {
      return n === "partition_start" ? '<div class="field"><label>First partition <span class="req">*</span> <span class="mono muted fname">partition_start</span></label><div class="d">The earliest window a backfill can load.</div><input type="date" id="f_partition_start" value="' + esc(F.values.partition_start || "") + '"></div>'
        : n === "backfill_policy" ? field(sch, n, { label: "Backfills", desc: "single_run loads a whole backfill range in one run; multi_run runs each partition separately." })
        : field(sch, n, { label: "Date column", desc: "The column used to keep only the rows of the partition being loaded." });
    }).join("");
    var rest = names.filter(function (n) { return n !== "partition_type" && main.indexOf(n) < 0; });
    if (!pt) rest = [];
    return h + more(sch, rest, "Advanced partitioning");
  }

  function cronOf(sc, pt) {
    var hm = String(sc.time || "06:00").split(":"), H = parseInt(hm[0], 10) || 0, M = parseInt(hm[1], 10) || 0;
    var mode = TIME.indexOf(pt) >= 0 ? (sc.mode === "none" ? "none" : pt) : sc.mode;
    if (mode === "hourly") return (parseInt(sc.minute, 10) || 0) + " * * * *";
    if (mode === "daily") return M + " " + H + " * * *";
    if (mode === "weekly") return M + " " + H + " * * " + sc.dow;
    if (mode === "monthly") return M + " " + H + " " + sc.dom + " * *";
    if (mode === "custom") return String(sc.cron || "").trim();
    return "";
  }
  function stepSchedule(sch) {
    var F = S.form, sc = F.schedule, pt = F.values.partition_type || "", timed = TIME.indexOf(pt) >= 0;
    var h = "<h2>Schedule</h2>";
    var mode = timed ? (sc.mode === "none" ? "none" : pt) : sc.mode;
    if (timed) {
      h += "<p class='sub'>The asset is " + esc(pt) + "-partitioned, so a schedule runs each window once it has closed.</p><div class='choices'>" +
        [["none", "No schedule", "run it from Dagster+ or this page"], [pt, "Every " + pt.replace(/ly$/, "").replace("dai", "day"), "loads the window that just closed"]].map(function (c) {
          return '<button class="choice' + (mode === c[0] ? " on" : "") + '" data-mode="' + c[0] + '"><b>' + esc(c[1]) + '</b><span class="small muted">' + esc(c[2]) + "</span></button>";
        }).join("") + "</div>";
    } else {
      h += "<p class='sub'>When it runs. You can always run it from Dagster+ or with Run now.</p><div class='choices'>" +
        [["none", "No schedule", "run it by hand"], ["hourly", "Hourly", ""], ["daily", "Daily", ""], ["weekly", "Weekly", ""], ["custom", "Custom", "a cron expression"]].map(function (c) {
          return '<button class="choice' + (mode === c[0] ? " on" : "") + '" data-mode="' + c[0] + '"><b>' + esc(c[1]) + "</b>" + (c[2] ? '<span class="small muted">' + esc(c[2]) + "</span>" : "") + "</button>";
        }).join("") + "</div>";
    }
    if (mode !== "none") {
      h += '<div class="row">';
      if (mode === "hourly") h += '<div class="field"><label>At minute</label><input type="number" min="0" max="59" id="s_minute" value="' + esc(sc.minute) + '"></div>';
      if (mode === "weekly") h += '<div class="field"><label>On</label><select id="s_dow">' + DOW.map(function (d, i) { return "<option value='" + i + "'" + (String(sc.dow) === String(i) ? " selected" : "") + ">" + d + "</option>"; }).join("") + "</select></div>";
      if (mode === "monthly") h += '<div class="field"><label>On day</label><input type="number" min="1" max="28" id="s_dom" value="' + esc(sc.dom) + '"></div>';
      if (mode === "daily" || mode === "weekly" || mode === "monthly") h += '<div class="field"><label>At</label><input type="time" id="s_time" value="' + esc(sc.time) + '"></div>';
      if (mode === "custom") h += '<div class="field" style="flex:2"><label>Cron expression</label><input type="text" id="s_cron" class="mono" value="' + esc(sc.cron) + '" placeholder="0 6 * * 1-5"></div>';
      h += '<div class="field" style="flex:2"><label>Timezone</label><input type="text" id="s_tz" value="' + esc(sc.timezone) + '" placeholder="UTC"></div></div>';
      h += '<label class="check"><input type="checkbox" id="s_status"' + (sc.status !== "STOPPED" ? " checked" : "") + "> Turn the schedule on as soon as it's deployed</label>";
      var cron = cronOf(sc, pt);
      if (cron) h += '<div class="small muted" style="margin-top:6px">Cron: <span class="mono">' + esc(cron) + "</span></div>";
    }
    var A = sch.attributes, rel = ["freshness_max_lag_minutes", "retry_policy_max_retries"].filter(function (n) { return A[n]; });
    if (rel.length) h += "<h3>Reliability</h3>" + rel.map(function (n) {
      return field(sch, n, n === "freshness_max_lag_minutes" ? { label: "Late after (minutes)", desc: "Dagster flags the asset as late when its last sync is older than this." } : { label: "Retries", desc: "Retry a failed run this many times (rate limits, timeouts)." });
    }).join("");
    return h + more(sch, inStep(sch, "schedule").filter(function (n) { return rel.indexOf(n) < 0; }));
  }

  function summaryRows(sch) {
    var F = S.form, v = F.values, sc = F.schedule, rows = [];
    var creds = Object.keys(v).filter(function (n) { return isEnv(n) || isSecret(n); }).map(function (n) { var m = String(v[n]).match(/env\.([A-Za-z0-9_]+)/); return m ? m[1] : v[n]; });
    rows.push(["Source", esc(sch.name) + (v.resources ? ' <span class="muted">(' + esc([].concat(v.resources).map(function (r) { return r && typeof r === "object" ? (r.name || (r.endpoint && r.endpoint.path) || "resource") : r; }).join(", ")) + ")</span>" : ""), 1]);
    rows.push(["Credentials", creds.length ? creds.map(function (c) { return '<span class="mono">' + esc(c) + "</span>"; }).join(", ") + ' <span class="muted">env vars to set in Dagster+</span>' : '<span class="muted">none</span>', 1]);
    rows.push(["Destination", v.destination ? esc(destName(v.destination)) + (v.dataset_name ? " · " + esc(v.dataset_name) : "") : "Asset output (IO manager)", 2]);
    rows.push(["Partitions", v.partition_type ? esc(v.partition_type) + (v.partition_start ? " from " + esc(v.partition_start) : "") : "Not partitioned", 3]);
    var cron = cronOf(sc, v.partition_type || "");
    rows.push(["Schedule", cron ? '<span class="mono">' + esc(cron) + "</span> " + esc(sc.timezone || "UTC") + (sc.status === "STOPPED" ? " (off until you turn it on)" : "") : "None", 4]);
    return rows;
  }
  function stepReview(sch) {
    var F = S.form;
    var h = "<h2>Review</h2><table class='sum'>" + summaryRows(sch).map(function (r) {
      return "<tr><th>" + r[0] + "</th><td>" + r[1] + '</td><td style="text-align:right"><a href="javascript:void 0" data-step="' + r[2] + '">Edit</a></td></tr>';
    }).join("") + "</table>";
    h += more(sch, inStep(sch, "review"), "Asset details: group, owners, tags and more");
    h += '<div class="row" style="margin-top:12px"><div class="field"><label>Requested by</label><div class="d">Your GitHub username. The pull request @mentions you (it\'s opened by the site\'s bot account).</div><input type="text" id="who" placeholder="octocat" value="' + esc(S.who.github) + '"></div>' +
      '<div class="field" style="flex:2"><label>Why</label><div class="d">Optional, for the reviewer.</div><input type="text" id="why" value="' + esc(S.who.note) + '"></div></div>';
    h += '<div style="margin-top:14px" class="small muted">' + esc(F.yamlPath || CFG.new_pipeline.defs_path + "/" + (F.folder || "…") + "/defs.yaml") + "</div>";
    h += F.yaml ? '<pre class="code">' + esc(F.yaml) + "</pre>" : '<div class="empty"><span class="spin"></span> Building defs.yaml…</div>';
    if (F.result && F.result.pr_url) h += '<div class="note">Pull request opened: <a target="_blank" href="' + esc(F.result.pr_url) + '">' + esc(F.result.pr_url) + "</a> (branch <span class='mono'>" + esc(F.result.branch) + "</span>). Merge it to deploy the pipeline.</div>";
    else if (F.result) h += '<div class="note">Branch <span class="mono">' + esc(F.result.branch) + "</span> is ready with " + F.result.files.length + " files, but GitHub didn't let the site open the pull request (" + esc(F.result.pr_error) + '). <a class="btn primary" target="_blank" href="' + esc(F.result.compare_url) + '">Create the pull request on GitHub &#8599;</a></div>';
    return h;
  }

  // ---- reading inputs, moving between steps, talking to the functions ------------------------------------------------
  function readStep(sch) {
    var F = S.form;
    if ($("who")) { S.who.github = $("who").value.trim(); S.who.note = $("why").value.trim(); try { localStorage.setItem("who", S.who.github); } catch (e) {} }
    if ($("folder")) { var was = F.folder; F.folder = $("folder").value.trim(); if (F.values.asset_name === was && $("f_asset_name") && $("f_asset_name").value === was) $("f_asset_name").value = F.folder; }
    Object.keys(sch.attributes).forEach(function (n) {
      var spec = sch.attributes[n], e = $("e_" + n), v;
      if (e) { var name = e.value.trim(); v = !name ? undefined : isEnv(n) ? name : "{{ env." + name + " }}"; }
      else if ($("f_" + n)) v = readField(n, spec);
      else return;
      if (v === undefined) delete F.values[n]; else F.values[n] = v;
    });
    var sc = F.schedule;
    if ($("s_minute")) sc.minute = $("s_minute").value;
    if ($("s_dow")) sc.dow = $("s_dow").value;
    if ($("s_dom")) sc.dom = $("s_dom").value;
    if ($("s_time")) sc.time = $("s_time").value;
    if ($("s_cron")) sc.cron = $("s_cron").value;
    if ($("s_tz")) sc.timezone = $("s_tz").value.trim();
    if ($("s_status")) sc.status = $("s_status").checked ? "RUNNING" : "STOPPED";
    if (F.values.asset_name == null && sch.attributes.asset_name && F.folder) F.values.asset_name = F.folder.toLowerCase().replace(/[^a-z0-9_]+/g, "_");
  }
  function stepProblems(sch, key) {
    var F = S.form, A = sch.attributes, out = [];
    if (key === "connection") {
      if (!/^[A-Za-z0-9_]+$/.test(F.folder || "")) out.push("Pipeline name: letters, digits and _ only");
      Object.keys(A).forEach(function (n) { if (stepOf(n) === "connection" && isReq(A[n]) && !hidden(n, A) && (F.values[n] == null || F.values[n] === "")) out.push(nice(n) + " is required"); });
    }
    if (key === "partitions" && TIME.indexOf(F.values.partition_type) >= 0 && !F.values.partition_start) out.push("Pick the first partition date");
    if (key === "schedule" && F.schedule.mode === "custom" && TIME.indexOf(F.values.partition_type) < 0 && !/^\S+( \S+){4}$/.test(String(F.schedule.cron).trim())) out.push("A cron expression has 5 fields, e.g. 0 6 * * 1-5");
    return out;
  }
  function body(preview) {
    var F = S.form, pt = F.values.partition_type || "";
    var cron = cronOf(F.schedule, pt);
    return { component_id: F.id, folder: F.folder, attributes: F.values, preview: preview, requested_by: S.who,
             schedule: cron ? { cron: cron, timezone: F.schedule.timezone, status: F.schedule.status } : null };
  }
  function go2(i) { var F = S.form; F.step = i; F.error = null; if (STEPS[i][0] === "review") { F.yaml = ""; previewNow(); } newPipeline(); window.scrollTo(0, 0); }
  function previewNow() {
    var F = S.form;
    post("api/pipeline", body(true)).then(function (r) { F.yaml = r.yaml; F.yamlPath = r.path; F.error = null; })
      .catch(function (e) { F.yaml = ""; F.error = e.message; }).then(function () { if (STEPS[F.step][0] === "review") newPipeline(); });
  }
  function pick(id) {
    var F = S.form;
    if (F.id !== id) { var keep = { prompt: F.prompt, q: F.q }; S.form = F = blankForm(); F.prompt = keep.prompt; F.q = keep.q; F.id = id; F.folder = id.replace(/_ingestion$|_source$/, ""); F.values.asset_name = F.folder; }
    go2(1);
  }

  function wire(sch, key) {
    var F = S.form;
    Array.prototype.forEach.call(document.querySelectorAll("[data-step]"), function (el) {
      el.onclick = function () { var i = parseInt(el.getAttribute("data-step"), 10); if (i > 0 && !F.id) return; if (sch && key !== "source") readStep(sch); go2(i); };
    });
    if (key === "source") {
      renderPicker();
      $("cq").oninput = function () { F.q = $("cq").value; renderPicker(); };
      if ($("ask")) $("ask").onclick = function () {
        F.prompt = $("prompt").value; F.busy = "agent"; F.notes = null; newPipeline();
        post("api/pipeline_agent", { prompt: F.prompt }).then(function (r) {
          F.notes = (r.notes || "") + (r.problems && r.problems.length ? "\nCheck: " + r.problems.join("; ") : "");
          if (r.proposal) { var notes = F.notes, prompt = F.prompt; S.form = F = blankForm(); F.prompt = prompt; F.notes = notes; F.id = r.proposal.component_id; F.folder = r.proposal.folder; F.values = r.proposal.attributes; F.step = 1;
            if (r.proposal.schedule) { F.schedule.mode = "custom"; F.schedule.cron = r.proposal.schedule.cron; if (r.proposal.schedule.timezone) F.schedule.timezone = r.proposal.schedule.timezone; } }
        }).catch(function (e) { F.notes = "The agent failed: " + e.message; }).then(function () { F.busy = false; newPipeline(); });
      };
      return;
    }
    function choice(attr, apply) {
      Array.prototype.forEach.call(document.querySelectorAll("[" + attr + "]"), function (el) { el.onclick = function () { readStep(sch); apply(el.getAttribute(attr)); newPipeline(); }; });
    }
    choice("data-dest", function (v) { if (v) F.values.destination = v; else delete F.values.destination; });
    choice("data-part", function (v) { if (v) F.values.partition_type = v; else { Object.keys(F.values).forEach(function (n) { if (RX.part.test(n)) delete F.values[n]; }); } });
    choice("data-mode", function (v) { F.schedule.mode = v; });
    Array.prototype.forEach.call(document.querySelectorAll("#s_time,#s_minute,#s_dow,#s_dom,#s_cron"), function (el) { el.onchange = function () { readStep(sch); newPipeline(); }; });
    $("back").onclick = function () { readStep(sch); go2(F.step - 1); };
    if ($("next")) $("next").onclick = function () {
      readStep(sch);
      var p = stepProblems(sch, key);
      if (p.length) { F.error = p.join("\n"); return newPipeline(); }
      go2(F.step + 1);
    };
    if (key === "review") {
      Array.prototype.forEach.call(document.querySelectorAll("details input, details select, details textarea"), function (el) { el.onchange = function () { readStep(sch); F.yaml = ""; previewNow(); newPipeline(); }; });
      $("openpr").onclick = function () {
        readStep(sch);
        if (!confirm("Open a pull request on " + CFG.new_pipeline.repo + " (into " + CFG.new_pipeline.base_branch + ")?")) return;
        F.busy = "pr"; F.error = null; newPipeline();
        post("api/pipeline", body(false)).then(function (r) { F.yaml = r.yaml; F.result = r; }).catch(function (e) { F.error = e.message; }).then(function () { F.busy = false; newPipeline(); });
      };
    }
  }
  function renderPicker() {
    var F = S.form, q = F.q.toLowerCase();
    var list = S.catalog.components.filter(function (c) { return !q || (c.id + " " + c.name + " " + (c.description || "") + " " + (c.tags || []).join(" ")).toLowerCase().indexOf(q) >= 0; });
    $("picker").innerHTML = list.slice(0, 120).map(function (c) {
      return '<div data-id="' + esc(c.id) + '" class="' + (F.id === c.id ? "on" : "") + '"><b>' + esc(String(c.name).replace(/ Ingestion$/, "")) + '</b><span class="small muted">' + esc(String(c.description || "").slice(0, 90)) + "</span></div>";
    }).join("") || '<div class="muted">No match.</div>';
    if (list.length > 120) $("picker").innerHTML += '<div class="muted small">' + (list.length - 120) + " more: keep typing to narrow it down.</div>";
    Array.prototype.forEach.call(document.querySelectorAll("#picker div[data-id]"), function (el) { el.onclick = function () { pick(el.getAttribute("data-id")); }; });
  }
  function isList(spec) { return spec.type === "array" && (!spec.items || ["string", "number", "integer"].indexOf(spec.items.type) >= 0); }
  function fieldInput(name, spec, value) {
    var id = "f_" + name, t = spec.type, v = value == null ? "" : value, def = spec.default != null && typeof spec.default !== "object" ? spec.default : "";
    if (spec.enum) return '<select id="' + id + '"><option value="">(default' + (def !== "" ? ": " + esc(def) : "") + ")</option>" + spec.enum.map(function (o) { return "<option" + (String(v) === String(o) ? " selected" : "") + ">" + esc(o) + "</option>"; }).join("") + "</select>";
    if (t === "boolean") return '<select id="' + id + '"><option value="">(default' + (def !== "" ? ": " + esc(def) : "") + ')</option><option value="true"' + (v === true ? " selected" : "") + '>yes</option><option value="false"' + (v === false ? " selected" : "") + ">no</option></select>";
    if (t === "integer" || t === "number") return '<input type="number" id="' + id + '" value="' + esc(v) + '" placeholder="' + esc(def) + '">';
    if (isList(spec)) return '<textarea id="' + id + '" placeholder="one per line">' + esc(Array.isArray(v) ? v.join("\n") : v) + "</textarea>";
    if (t === "array" || t === "object") return '<textarea id="' + id + '" placeholder="JSON, e.g. ' + (t === "array" ? "[...]" : "{...}") + '">' + esc(v === "" ? "" : JSON.stringify(v, null, 2)) + "</textarea>";
    return '<input type="text" id="' + id + '" value="' + esc(typeof v === "object" ? JSON.stringify(v) : v) + '" placeholder="' + esc(def) + '">';
  }
  function readField(name, spec) {
    var el = $("f_" + name); if (!el) return undefined;
    var raw = el.value, t = spec.type;
    if (raw === "") return undefined;
    if (spec.enum) return t === "integer" || t === "number" ? Number(raw) : raw;
    if (t === "boolean") return raw === "true";
    if (t === "integer") return parseInt(raw, 10);
    if (t === "number") return Number(raw);
    if (isList(spec)) {
      var items = raw.split("\n").map(function (x) { return x.trim(); }).filter(Boolean);
      return spec.items && spec.items.type !== "string" ? items.map(Number) : items;
    }
    if (t === "array" || t === "object") { try { return JSON.parse(raw); } catch (e) { throw new Error(name + ": not valid JSON"); } }
    return raw;
  }

  render(); load();
})();
</script>
</body></html>
"""
