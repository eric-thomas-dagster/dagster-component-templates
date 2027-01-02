"""SmtpSendAssetComponent — send emails via SMTP.

Renders a templated subject/body using upstream-row fields, sends one email
per row (or one summary email per run). A body written in Markdown can go out
as a designed email (`text_format: markdown`), in the built-in design or in
your own Jinja2 template. Supports plain-text + HTML bodies, attachments referenced by file path, CC/BCC, and STARTTLS / SSL transports.

Common use:
  - Notifications from a pipeline: failed rows → on-call alert email
  - Outbound automation: invoice rendering → mail to customers
  - Daily digest: aggregated report → distribution list

Auth: SMTP server-specific. Gmail SMTP requires an app password
(smtp.gmail.com:587 with STARTTLS). Outlook/O365 SMTP requires
admin opt-in for basic auth. Self-hosted Postfix usually just works.

Not a replacement for Dagster+ notifications — for run-level alerts use
Dagster+'s built-in alerting. This is for data-row-driven outbound mail.
"""
import mimetypes
import re
import smtplib
import ssl
from email.message import EmailMessage
from email.utils import formataddr
from html import escape
from pathlib import Path
from typing import Any, Dict, List, Optional, Literal

import pandas as pd

from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    EnvVar,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    asset,
)
from pydantic import Field


def _render(template: str, row: Dict[str, Any]) -> str:
    """Render `{column}` placeholders against a dict. Missing keys yield empty string."""
    def sub(m):
        key = m.group(1)
        v = row.get(key)
        return "" if v is None else str(v)
    return re.sub(r"\{(\w+)\}", sub, template)



# How a designed email looks. Email programs are strict: no scripts, no stylesheets that all of them read, tables for the page, and
# every style on its own element. Replace it with html_template or html_template_url: Jinja2, with the names in _designed's `known`.
EMAIL_TEMPLATE = """\
<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="color-scheme" content="light"><title>{{ subject }}</title></head>
<body style="margin:0;padding:0;background:#f4f4f5">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:#f4f4f5"><tr><td align="center" style="padding:24px 12px">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="max-width:640px;background:#ffffff;border-top:6px solid {{ accent }}">
{% if logo_url %}<tr><td style="padding:24px 32px 0"><img src="{{ logo_url }}" alt="{{ company }}" style="display:block;height:auto;width:auto;max-height:32px;max-width:100%;border:0"></td></tr>{% elif company %}<tr><td style="padding:24px 32px 0;font-family:{{ font }};font-size:15px;line-height:1.3;font-weight:700;color:{{ accent_text }}">{{ company }}</td></tr>{% endif %}
<tr><td style="padding:24px 32px 4px;font-family:{{ font }};font-size:24px;line-height:1.3;font-weight:700;color:#17162b">{{ heading }}</td></tr>
<tr><td style="padding:4px 32px 24px;font-family:{{ font }};font-size:15px;line-height:1.55;color:#17162b">{{ body }}</td></tr>
{% if footer or run_url %}<tr><td style="padding:14px 32px 20px;border-top:1px solid #e4e4e7;font-family:{{ font }};font-size:12px;line-height:1.5;color:#6b6980">{{ footer }}{% if footer and run_url %} &middot; {% endif %}{% if run_url %}<a href="{{ run_url }}" style="color:#6b6980">See the run</a>{% endif %}</td></tr>{% endif %}
</table></td></tr></table>
</body></html>
"""
_FONT = "'Inter','Segoe UI',Helvetica,Arial,sans-serif"


def _inline(text: str, accent: str) -> str:
    """One line of Markdown as HTML. What isn't Markdown is escaped: the text may come from an AI, or from a customer."""
    kept: List[str] = []

    def keep(html: str) -> str:
        kept.append(html)
        return f"\x00{len(kept) - 1}\x00"

    text = text.replace("\x00", "")
    text = re.sub(r"`([^`]+)`", lambda m: keep(f'<code style="background:#f4f4f5;padding:1px 4px;font-family:Consolas,Menlo,monospace;font-size:13px">{escape(m[1])}</code>'), text)
    link = lambda name, url: keep(f'<a href="{escape(url)}" style="color:{escape(_accent_words(accent))};text-decoration:underline">') + name + keep("</a>")  # noqa: E731
    text = re.sub(r"!?\[([^\]\n]+)\]\(((?:https?://|mailto:)(?:[^\s()\x00]|\([^\s()\x00]*\))+)\)", lambda m: link(m[1], m[2]), text)
    text = re.sub(r"!?\[([^\]\n]+)\]\([^)\n]*\)", r"\1", text)  # a link that goes nowhere: only its name
    text = re.sub(r"(?<![\w\x00])https?://[^\s<>\x00]*[^\s<>\x00.,;:!?)\]'\"]", lambda m: link(m[0], m[0]), text)
    text = escape(text, quote=False)
    text = re.sub(r"\*\*(\S(?:.*?\S)?)\*\*", r"<strong>\1</strong>", text)
    text = re.sub(r"~~(\S(?:.*?\S)?)~~", r"<s>\1</s>", text)
    text = re.sub(r"(?<![\w*])[*](\S(?:[^*]*?\S)?)[*](?![\w*])|(?<!\w)_(\S(?:[^_]*?\S)?)_(?!\w)", lambda m: f"<em>{m[1] or m[2]}</em>", text)
    while "\x00" in text:
        text = re.sub(r"\x00(\d+)\x00", lambda m: kept[int(m[1])], text)
    return text


def markdown_to_email_html(text: str, accent: str = "#4136d1") -> str:
    """Markdown as HTML for an email: paragraphs, headings, lists, quotes, tables and code, each with its style on it."""
    out: List[str] = []
    lines, i = (text or "").replace("\r\n", "\n").split("\n"), 0
    item = re.compile(r"^(\s*)(?:([-*+\u2022])|(\d+)[.)])\s+(.*)$")
    headline = re.compile(r"^(<strong><a [^>]*>[^<]*</a></strong>)[:.]?\s+")  # a point that begins with a linked headline: the rest goes under it
    starts = re.compile(r"^\s*(?:[-*+\u2022]\s|\d+[.)]\s|>|#{1,6}\s|```|\|)")
    cells = lambda row: [c.strip().replace("\\|", "|") for c in re.split(r"(?<!\\)\|", row.strip().strip("|"))]  # noqa: E731
    while i < len(lines):
        line = lines[i]
        if not line.strip():
            i += 1
        elif line.strip().startswith("```"):
            code, i = [], i + 1
            while i < len(lines) and not lines[i].strip().startswith("```"):
                code.append(lines[i])
                i += 1
            i += 1
            out.append(f'<pre style="margin:12px 0;padding:12px;background:#f4f4f5;font-family:Consolas,Menlo,monospace;font-size:13px;line-height:1.45;white-space:pre-wrap">{escape(chr(10).join(code))}</pre>')
        elif re.match(r"^\s*(?:-{3,}|\*{3,}|_{3,})\s*$", line):
            out.append('<hr style="border:0;border-top:1px solid #e4e4e7;margin:20px 0">')
            i += 1
        elif (m := re.match(r"^#{1,6}\s+(.*)$", line)) or (m := re.match(r"^\s*(\*\*[^*\n]+\*\*:?)\s*$", line)):
            out.append(f'<h2 style="margin:22px 0 6px;font-size:17px;line-height:1.35;font-weight:700;color:#17162b">{_inline(m[1].replace("**", ""), accent)}</h2>')
            i += 1
        elif line.lstrip().startswith("|") and i + 1 < len(lines) and re.match(r"^\s*\|?\s*:?-+:?\s*(?:\|\s*:?-+:?\s*)*\|?\s*$", lines[i + 1]):
            head, rows, i = cells(line), [], i + 2
            while i < len(lines) and lines[i].lstrip().startswith("|"):
                rows.append((cells(lines[i]) + [""] * len(head))[:len(head)])
                i += 1
            number = [bool(rows) and all(re.fullmatch(r"[-+$\u20ac\u00a3]?[\d.,]+\s?%?", r[c].replace("**", "")) for r in rows) for c in range(len(head))]
            side = lambda c: "right" if number[c] else "left"  # noqa: E731
            top = "".join(f'<th align="{side(c)}" style="padding:8px 10px;border-bottom:2px solid {escape(accent)};font-size:13px;color:#17162b">{_inline(h, accent)}</th>' for c, h in enumerate(head))
            body = "".join("<tr>" + "".join(f'<td align="{side(c)}" style="padding:8px 10px;border-bottom:1px solid #e4e4e7;font-size:14px;color:#17162b">{_inline(v, accent)}</td>' for c, v in enumerate(r)) + "</tr>" for r in rows)
            out.append(f'<table width="100%" cellpadding="0" cellspacing="0" style="margin:12px 0;border-collapse:collapse"><tr>{top}</tr>{body}</table>')
        elif line.lstrip().startswith(">"):
            said = []
            while i < len(lines) and lines[i].lstrip().startswith(">"):
                said.append(_inline(lines[i].lstrip()[1:].strip(), accent))
                i += 1
            under = 22 if out and out[-1].endswith(("</ul>", "</ol>")) else 0
            out.append(f'<blockquote style="margin:8px 0 14px {under}px;padding:2px 0 2px 14px;border-left:3px solid {escape(accent)};font-style:italic;color:#45435c">{"<br>".join(said)}</blockquote>')
        elif m := item.match(line):
            tag, first, made = ("ol" if m[3] else "ul"), len(m[1]), []
            start = f' start="{m[3]}"' if m[3] and m[3] != "1" else ""
            while i < len(lines) and (m := item.match(lines[i])) and ("ol" if m[3] else "ul") == tag or (made and i < len(lines) and item.match(lines[i]) and len(item.match(lines[i])[1]) > first):
                m = item.match(lines[i])
                words, deeper, i = [m[4]], len(m[1]) > first, i + 1
                while i < len(lines) and lines[i].strip() and not starts.match(lines[i]):
                    words.append(lines[i].strip())
                    i += 1
                said = headline.sub(r"\1<br>", _inline(" ".join(words), accent))  # not in the f-string: Python before 3.12 takes no backslash there
                made.append(f'<li style="margin:0 0 6px{" 20px" if deeper else ""}">{said}</li>')
            out.append(f'<{tag}{start} style="margin:6px 0 12px;padding-left:22px">{"".join(made)}</{tag}>')
        else:
            words, i = [line.strip()], i + 1
            while i < len(lines) and lines[i].strip() and not starts.match(lines[i]):
                words.append(lines[i].strip())
                i += 1
            out.append(f'<p style="margin:0 0 12px">{"<br>".join(_inline(w, accent) for w in words)}</p>')
    return "\n".join(out)


def markdown_to_plain(text: str) -> str:
    """The same text for email programs that show no HTML: without the signs, and with addresses written out."""
    text = re.sub(r"!?\[([^\]\n]+)\]\(((?:https?://|mailto:)(?:[^\s()\x00]|\([^\s()\x00]*\))+)\)", lambda m: m[1] if m[1] == m[2] else f"{m[1]} ({m[2]})", text or "")
    text = re.sub(r"!?\[([^\]\n]+)\]\([^)\n]*\)", r"\1", text)
    text = re.sub(r"(?m)^#{1,6}\s+", "", text)
    text = re.sub(r"\*\*(\S(?:.*?\S)?)\*\*", r"\1", text)
    text = re.sub(r"(?m)^(\s*)[-*+]\s+", "\\1\u2022 ", text)
    return re.sub(r"`([^`\n]+)`", r"\1", text)


def _fetch_template(url: str, token_env_var: Optional[str]) -> str:
    import os
    import urllib.request
    if not url.startswith("https://"):
        raise ValueError("html_template_url must be an https:// address.")
    request = urllib.request.Request(url, headers={"User-Agent": "dagster-smtp-send"})
    if token_env_var:
        token = os.environ.get(token_env_var)
        if not token:
            raise ValueError(f"html_template_url needs a token, and {token_env_var} isn't set.")
        request.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(request, timeout=30) as answer:  # noqa: S310 -- https only, checked above
        return answer.read().decode("utf-8")


def _designed(template: str, known: Dict[str, Any]) -> str:
    """The email from its Jinja2 template. Values are escaped, except `body`, which is HTML made from Markdown already."""
    from jinja2.sandbox import SandboxedEnvironment
    from markupsafe import Markup

    accent = known["accent"]
    env = SandboxedEnvironment(autoescape=True)
    env.filters["markdown"] = lambda v: Markup(markdown_to_email_html(str(v or ""), accent))
    return env.from_string(template).render(**{**known, "body": Markup(known["body"]), "font": Markup(escape(known.get("font") or _FONT, quote=True).replace("&#x27;", "'")),
                                                   "accent_text": _accent_words(accent)})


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


# BEGIN partition date rows (inlined per component; keep copies identical, see tests/test_partition_date_rows.py)
def _in_partition_dates(context, values, date_key):
    """True for each date that falls inside the partition `date_key`: a day, hour, week or month (or a cron period).

    A date without a time zone counts as the partitions' own time zone."""
    import pandas as pd

    dates = pd.to_datetime(values, errors="coerce")
    missed = dates.isna() & values.notna()
    if missed.any() or dates.dtype == object:  # dates written in different ways in one column
        dates = pd.to_datetime(values, errors="coerce", format="mixed", utc=dates.dtype == object)
    try:
        partitions = context.assets_def.partitions_def
        for dimension in getattr(partitions, "partitions_defs", None) or ():
            if dimension.name == "date":
                partitions = dimension.partitions_def
        window = partitions.time_window_for_partition_key(str(date_key))
    except Exception:  # not a time partition: the key may still be a day, otherwise dates say nothing about it
        if pd.isna(pd.to_datetime(str(date_key), errors="coerce")):
            return dates.isna() | dates.notna()
        return dates.dt.strftime("%Y-%m-%d") == str(date_key)
    start, end = pd.Timestamp(window.start), pd.Timestamp(window.end)
    if dates.dt.tz is None:
        start, end = start.tz_localize(None), end.tz_localize(None)
    return (dates >= start) & (dates < end)
# END partition date rows


class SmtpSendAssetComponent(Component, Model, Resolvable):
    """Send emails via SMTP, one per upstream DataFrame row (or one summary)."""

    asset_name: str = Field(description="Output asset name (summary row).")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream DataFrame asset key.")

    host: str = Field(default="", description="SMTP server hostname. Set this or host_env_var.")
    host_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the SMTP hostname, used when host is empty.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    port: int = Field(default=587, description="SMTP port (587 STARTTLS, 465 SSL, 25 plain).")
    use_ssl: bool = Field(
        default=False,
        description="True for implicit SSL (port 465). For STARTTLS (587), leave False.",
    )
    use_starttls: bool = Field(
        default=True,
        description="Issue STARTTLS upgrade on a plain connection (port 587).",
    )

    username: Optional[str] = Field(
        default=None,
        description="SMTP username itself, where it isn't in an environment variable. With resource_key, the connection's is used. username_env_var goes first.",
    )
    username_env_var: Optional[str] = Field(
        default=None,
        description="Env var with SMTP username. Leave both env vars unset for a relay without authentication (no login).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a SMTP connection in this project (a smtp_resource component). It fills in whichever of these are left empty: host, port, username, password_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    password_env_var: Optional[str] = Field(
        default=None,
        description="Env var with SMTP password (Gmail: app password). Unset with username_env_var: no login.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    sender: str = Field(
        default="",
        description=(
            "From address. Either bare 'alerts@me.com' or display form "
            "'Pipeline Bot <alerts@me.com>'. Many providers reject mismatch with the auth user. "
            "Set this or sender_env_var."
        )
    )
    sender_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the From address, used when sender is empty.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    mode: str = Field(
        default="per_row",
        description=(
            "'per_row': one email per upstream row, using row fields in templates. "
            "'summary': one email per run, with all rows rendered in the body via summary_template."
        ),
    )

    to_template: str = Field(
        description=(
            "Recipient template — `{column}` placeholders against upstream row. "
            "Example: '{user_email}' or 'alerts@me.com,team@me.com' (literal list)."
        ),
    )
    cc_template: Optional[str] = Field(default=None, description="CC template (optional).")
    bcc_template: Optional[str] = Field(default=None, description="BCC template (optional).")

    subject_template: str = Field(
        default="Pipeline alert",
        description="Subject line, with `{column}` placeholders.",
    )
    body_template: str = Field(
        default="",
        description="Plain-text body, with `{column}` placeholders.",
    )
    html_body_template: Optional[str] = Field(
        default=None,
        description="HTML of your own for the body, with `{column}` placeholders put in as they are. For a designed email, use text_format 'markdown' or html_template.",
    )
    text_format: Literal["text", "markdown"] = Field(
        default="text",
        description=(
            "How the body is written. 'text': sent as it is. 'markdown': sent as a designed email, with headings, **bold**, "
            "[links](https://example.com), lists, > quotes and tables, and as plain text for email programs that show no HTML."
        ),
    )
    heading_template: Optional[str] = Field(
        default=None,
        description="Heading at the top of a designed email, with `{column}` placeholders. Left empty, it is the subject.",
    )
    logo_url: Optional[str] = Field(
        default=None,
        description="Web address of a picture for the top of a designed email. It has to be online: https://…",
    )
    logo_path: Optional[str] = Field(default=None, description="Picture file for the logo, such as branding/logo.png in the project's defs folder. It is built into the email, so it doesn't have to be online. logo_url goes first.")
    company_name: Optional[str] = Field(default=None, description="Your company's name, at the top of a designed email that has no logo.")
    font_family: Optional[str] = Field(default=None, description="Font of a designed email, such as 'Georgia, serif'. Readers who don't have it see one of the same kind.")
    branding_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of the Branding in this project (a branding_resource component). It fills in whichever of these are left empty: accent_color, logo_url, logo_path, company_name, font_family, footer_template.",
    )
    accent_color: str = Field(
        default="#4136d1",
        description="Color of the line at the top, links and quotes of a designed email, such as #4136d1.",
    )
    footer_template: Optional[str] = Field(
        default=None,
        description="Small line at the bottom of a designed email, with `{column}` placeholders. For example 'From the morning report'.",
    )
    include_run_link: bool = Field(
        default=False,
        description="Add a link to the Dagster run at the bottom of a designed email. Works by itself on Dagster+; elsewhere it needs webserver_base_url.",
    )
    webserver_base_url: Optional[str] = Field(
        default=None,
        description="Address of your Dagster, for the link to the run, such as 'https://dagster.example.com'. Not needed on Dagster+.",
    )
    html_template: Optional[str] = Field(
        default=None,
        description=(
            "Your own design instead of the built-in one: HTML with Jinja2. It can use subject, heading, body (the message as HTML), "
            "text, row (this row's columns), rows (all rows), footer, run_url, logo_url, company, accent, accent_text and font, and the filter `markdown`."
        ),
    )
    html_template_url: Optional[str] = Field(
        default=None,
        description="Get html_template from this https address at every run, such as a raw GitHub link.",
    )
    html_template_token_env_var: Optional[str] = Field(
        default=None,
        description="For html_template_url in a private repository: environment variable with a token.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    summary_template: Optional[str] = Field(
        default=None,
        description="For mode='summary', a template rendered against the whole DataFrame's row "
                    "summary (use Markdown — gets rendered into the body as text).",
    )

    attachment_path_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Columns whose values are local file paths to attach. Per row in per_row mode; "
            "in summary mode, deduplicated across all rows."
        ),
    )

    dry_run: bool = Field(
        default=False,
        description="If True, render and log every message but don't SMTP-send. Use for staging.",
    )

    max_send: Optional[int] = Field(
        default=None,
        description="Hard cap on emails sent per run. None = no limit.",
    )

    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)

    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on asset failure. Useful for transient errors like network glitches or rate limits.",
    )
    retry_policy_delay_seconds: Optional[int] = Field(
        default=None,
        description="Seconds between retries (default 1).",
    )
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "fires one write covering the whole backfill range (the partition "
            "tokens reflect the full range, comma-joined for partition_key) "
            "rather than one write per partition. 'multi_run' launches one run "
            "per partition (optionally capped via backfill_policy_max_partitions_per_run). "
            "Leave unset for Dagster's default (one run per partition, uncapped). "
            "Ignored when partition_type is not set. 'single_run' requires a "
            "partition-range-aware IO manager (e.g. a DB-table IO manager with "
            "partition_expr set) -- a generic filesystem/default IO manager cannot "
            "persist a single_run output spanning multiple partitions and will "
            "raise a clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'.",
    )

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily' / 'weekly' / 'monthly' / 'hourly' / 'static' / 'dynamic' / None for unpartitioned.",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static partitioning, e.g. 'us,eu,asia'.",
    )

    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current date partition (time partitions).",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current static/dynamic partition key (e.g. 'customer_id').",
    )
    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Name of the static axis in a multi-partition, e.g. 'customer' or 'region'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition when partition_type='dynamic'.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners',), csv=('partition_values',), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @model_validator(mode="after")
    def _check_host_and_sender(self):
        if not (self.host or self.host_env_var or self.resource_key):
            raise ValueError("smtp_send_asset: set host or host_env_var.")
        if not (self.sender or self.sender_env_var):
            raise ValueError("smtp_send_asset: set sender or sender_env_var.")
        if self.html_template and self.html_template_url:
            raise ValueError("smtp_send_asset: set html_template or html_template_url, not both.")
        if self.html_body_template and (self.text_format == "markdown" or self.html_template or self.html_template_url):
            raise ValueError("smtp_send_asset: html_body_template is the whole HTML. Leave it out to have the email designed.")
        if not re.fullmatch(r"#[0-9a-fA-F]{3,8}|[a-zA-Z]+", self.accent_color):
            raise ValueError("smtp_send_asset: accent_color is a color such as #4136d1.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Smtp Send Asset', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"host": "host", "port": "port", "username": "username", "password_env_var": "password_env_var"})
        branded = _use_connection(self, _brand_context(self, context), {"accent_color": "accent_color", "logo_url": "logo_url", "logo_path": "logo_path", "company_name": "company_name", "font_family": "font_family", "footer_template": "footer"}, key="branding_key")
        look = _brand_context(self, context)
        self = _settle_brand(self, branded, look)
        partitions_def = None
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim
        if self.partition_type:
            from dagster import (
                DailyPartitionsDefinition, WeeklyPartitionsDefinition,
                MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
                StaticPartitionsDefinition, DynamicPartitionsDefinition,
            )
            _pt = self.partition_type
            _values = [v.strip() for v in (self.partition_values or "").split(",") if v.strip()]
            if _pt in ("daily", "weekly", "monthly", "hourly") and not self.partition_start:
                raise ValueError(f"partition_type={_pt!r} requires partition_start (ISO date).")
            if _pt == "daily":
                partitions_def = DailyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "weekly":
                partitions_def = WeeklyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "monthly":
                partitions_def = MonthlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "hourly":
                partitions_def = HourlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "static":
                if not _values:
                    raise ValueError("partition_type='static' requires partition_values.")
                partitions_def = StaticPartitionsDefinition(_values)
            elif _pt == "dynamic":
                if not self.dynamic_partition_name:
                    raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
                partitions_def = DynamicPartitionsDefinition(name=self.dynamic_partition_name)

        freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy

            freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy

            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        asset_name = self.asset_name
        upstream_key = AssetKey.from_user_string(self.upstream_asset_key)
        host = self.host or (f"${{{self.host_env_var}}}" if self.host_env_var else "")
        host_env = self.host_env_var
        sender_env = self.sender_env_var
        port = self.port
        use_ssl = self.use_ssl
        use_starttls = self.use_starttls
        user_env = self.username_env_var
        plain_username = self.username
        pass_env = self.password_env_var
        sender = self.sender
        mode = self.mode
        to_t = self.to_template
        cc_t = self.cc_template
        bcc_t = self.bcc_template
        subj_t = self.subject_template
        body_t = self.body_template
        html_t = self.html_body_template
        summ_t = self.summary_template
        att_cols = self.attachment_path_columns or []
        dry = self.dry_run
        cap = self.max_send
        markdown = self.text_format == "markdown"
        heading_t, footer_t = self.heading_template, self.footer_template or ""
        logo_file, accent = self.logo_path if not self.logo_url else None, self.accent_color
        company, font = self.company_name or "", _font_stack(self.font_family)
        logo_url = "cid:logo" if logo_file else self.logo_url  # a picture inside the email itself: nothing has to be online
        run_link, own_url = self.include_run_link, self.webserver_base_url
        own_design, design_url, design_token = self.html_template, self.html_template_url, self.html_template_token_env_var

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"SMTP send via {host}:{port} (mode={mode}).",
            group_name=self.group_name,
            kinds={"smtp", "email"},
            tags=self.tags or None,
            owners=self.owners or None,
            ins={"upstream": AssetIn(key=upstream_key)},
            retry_policy=retry_policy,
            backfill_policy=backfill_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        def _asset(context: AssetExecutionContext, upstream: Any):
            # Defensive Output/MaterializeResult unwrap — see summarize for the rationale.
            # Tolerates upstream authors who annotate `-> Output` or
            # return `Output(value=df, ...)` / `MaterializeResult(value=df)`.
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
            # partition bridge dict-concat: when an unpartitioned
            # asset consumes a partitioned upstream, Dagster's IO
            # manager loads ALL partitions as a dict; concat to
            # a single DataFrame before any DataFrame ops.
            if isinstance(upstream, dict):
                _frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()
            # Filter to current partition if partitioned
            if context.has_partition_key or context.has_partition_key_range:
                # One filter pass per partition key: a normal tick gives exactly one,
                # a single_run backfill gives the whole range. Rows are selected by
                # position so keys that match overlapping rows never duplicate them.
                _pk_base = upstream
                _pk_pos = _pk_base.reset_index(drop=True) if hasattr(_pk_base, 'reset_index') else _pk_base
                _pk_keep = set()
                _pk_filtered = False
                for _pk_iter in context.partition_keys:
                    upstream = _pk_pos
                    _pk = _pk_iter
                    _is_multi = hasattr(_pk, "keys_by_dimension")
                    _date_key = _pk.keys_by_dimension.get("date", "") if _is_multi else str(_pk)
                    _static_key = next((_pk.keys_by_dimension[_d] for _d in (partition_static_dim, "static_dim", "segment") if _d and _d in _pk.keys_by_dimension), "") if _is_multi else None
                    if partition_date_column and partition_date_column in upstream.columns and _date_key:
                        _in_dates = _in_partition_dates(context, upstream[partition_date_column], _date_key)
                        upstream = upstream[_in_dates]
                    if partition_static_column and partition_static_column in upstream.columns and _static_key:
                        upstream = upstream[upstream[partition_static_column].astype(str) == _static_key]
                    elif partition_static_column and partition_static_column in upstream.columns and not _is_multi:
                        upstream = upstream[upstream[partition_static_column].astype(str) == str(_pk)]
                    if upstream is not _pk_pos:
                        _pk_filtered = True
                        _pk_keep.update(upstream.index)
                upstream = _pk_base.iloc[sorted(_pk_keep)] if _pk_filtered else _pk_base
            # host / sender: the literal, else the named env var (resolved at run time).
            smtp_host = self.host or (EnvVar(host_env).get_value() if host_env else None)
            from_addr = self.sender or (EnvVar(sender_env).get_value() if sender_env else None)
            if not smtp_host and not dry:
                raise ValueError(f"SMTP host missing — set host, or the env var {host_env!r}.")
            if not from_addr:
                raise ValueError(f"SMTP sender missing — set sender, or the env var {sender_env!r}.")
            # Authentication is optional: with neither env var named, no login is attempted.
            use_auth = bool(user_env or plain_username or pass_env)
            username = EnvVar(user_env).get_value() if user_env else plain_username
            password = EnvVar(pass_env).get_value() if pass_env else None
            if use_auth and not (username and password):
                missing = [what for what, value in (
                    (f"the env var {user_env!r}" if user_env else "username or username_env_var", username),
                    (f"the env var {pass_env!r}" if pass_env else "password_env_var", password)) if not value]
                raise ValueError(f"SMTP creds missing — set {' and '.join(missing)}.")

            def build_message(row: Dict[str, Any], body_text: str, body_html: Optional[str],
                              extra_attachments: List[str]) -> EmailMessage:
                m = EmailMessage()
                m["From"] = from_addr
                m["To"] = _render(to_t, row)
                if cc_t:
                    cc = _render(cc_t, row)
                    if cc:
                        m["Cc"] = cc
                if bcc_t:
                    bcc = _render(bcc_t, row)
                    if bcc:
                        m["Bcc"] = bcc
                m["Subject"] = _render(subj_t, row)
                m.set_content(body_text or "")
                if body_html:
                    m.add_alternative(body_html, subtype="html")
                    if logo_file and "cid:logo" in body_html:
                        if not Path(logo_file).is_file():
                            raise ValueError(f"The logo {logo_file!r} isn't there.")
                        kind = mimetypes.guess_type(logo_file)[0] or "image/png"
                        m.get_payload()[-1].add_related(Path(logo_file).read_bytes(), maintype="image", subtype=kind.split("/")[-1], cid="<logo>",
                                                        disposition="inline", filename=Path(logo_file).name)
                for path in extra_attachments:
                    if not path:
                        continue
                    p = Path(path)
                    if not p.exists():
                        context.log.warning(f"attachment not found: {p} — skipping")
                        continue
                    data = p.read_bytes()
                    # crude MIME inference
                    ext = p.suffix.lower().lstrip(".")
                    maintype, subtype = (
                        ("image", ext) if ext in ("png", "jpg", "jpeg", "gif") else
                        ("application", "pdf") if ext == "pdf" else
                        ("application", "octet-stream")
                    )
                    m.add_attachment(data, maintype=maintype, subtype=subtype, filename=p.name)
                return m

            design = _fetch_template(design_url, design_token) if design_url else own_design or (EMAIL_TEMPLATE if markdown else None)
            dagster_url = (own_url or getattr(context.instance, "dagit_url", None) or "").rstrip("/") if run_link else ""
            every_row = upstream.to_dict("records") if own_design or design_url else []

            def both(row: Dict[str, Any], text: str) -> tuple:
                """(the plain text, the HTML or None)"""
                if not design:
                    return text, _render(html_t, row) if html_t else None
                subject = _render(subj_t, row)
                return markdown_to_plain(text) if markdown else text, _designed(design, {
                    "subject": subject, "heading": _render(heading_t, row) if heading_t else subject, "text": text,
                    "body": markdown_to_email_html(text, accent) if markdown else escape(text).replace("\n", "<br>\n"),
                    "row": row, "rows": every_row, "footer": _render(footer_t, row), "logo_url": logo_url, "company": company, "accent": accent, "font": font,
                    "run_url": f"{dagster_url}/runs/{context.run_id}" if dagster_url else "",
                })

            messages: List[EmailMessage] = []
            if mode == "per_row":
                for _, src in upstream.iterrows():
                    row = src.to_dict()
                    text, html = both(row, _render(body_t, row) if body_t else "")
                    extras = [str(row.get(c) or "") for c in att_cols]
                    messages.append(build_message(row, text, html, extras))
                    if cap is not None and len(messages) >= cap:
                        break
            elif mode == "summary":
                row = {"row_count": len(upstream)}
                # Render summary_template against the entire DataFrame as markdown
                if summ_t:
                    # Provide table_md slot
                    table_md = upstream.head(50).to_markdown(index=False) if not upstream.empty else "(empty)"
                    row["table_md"] = table_md
                text = _render(body_t, row) if body_t else (summ_t or "")
                text, html = both(row, _render(text, row))
                # Deduplicated attachments across all rows
                extras = []
                seen = set()
                for c in att_cols:
                    for v in upstream[c].dropna().tolist() if c in upstream.columns else []:
                        if v and v not in seen:
                            extras.append(str(v))
                            seen.add(v)
                messages.append(build_message(row, text, html, extras))
            else:
                raise ValueError(f"unknown mode={mode!r} (must be 'per_row' or 'summary')")

            sent, failed, why = 0, 0, None
            errors: List[str] = []
            if dry:
                for m in messages:
                    context.log.info(
                        f"[DRY-RUN] To={m['To']} Subj={m['Subject']!r} bytes={len(bytes(m))}"
                    )
                sent = len(messages)
            else:
                ctx = ssl.create_default_context()
                conn_cls = smtplib.SMTP_SSL if use_ssl else smtplib.SMTP
                with conn_cls(smtp_host, port) as server:
                    if not use_ssl and use_starttls:
                        server.starttls(context=ctx)
                    # Skip LOGIN if the server doesn't advertise AUTH —
                    # supports auth-less local/dev relays (aiosmtpd, mailpit, etc.)
                    server.ehlo_or_helo_if_needed()
                    if not use_auth:
                        context.log.info("No SMTP credentials configured — sending without login.")
                    elif "auth" in server.esmtp_features:
                        server.login(username, password)
                    else:
                        context.log.info(
                            f"SMTP server at {host}:{port} did not advertise AUTH — skipping login."
                        )
                    for m in messages:
                        try:
                            server.send_message(m)
                            sent += 1
                        except Exception as e:
                            failed, why = failed + 1, why or e
                            errors.append(f"to={m['To']}: {e}")
                            context.log.warning(
                                f"send failed To={m['To']} Subj={m['Subject']!r}: {e}"
                            )

            if failed and not sent:
                raise RuntimeError(f"None of the {failed} email(s) could be sent. {why}")

            # Emit a one-row summary
            summary = pd.DataFrame([{
                "host": smtp_host or host,
                "port": port,
                "mode": mode,
                "messages_sent": sent,
                "messages_failed": failed,
                "dry_run": dry,
            }])
            return Output(
                value=summary,
                metadata={
                    "messages_sent": MetadataValue.int(sent),
                    "messages_failed": MetadataValue.int(failed),
                    "dry_run": MetadataValue.bool(dry),
                    "host": MetadataValue.text(f"{smtp_host or host}:{port}"),
                    **({"first_errors": MetadataValue.json(errors[:5])} if errors else {}),
                },
            )

        return Definitions(assets=[_asset])


# BEGIN freshness-policy compat (inlined per component; keep copies identical, see tests/test_freshness_policy_compat.py)
def _freshness_policy_compat(max_lag_minutes, cron_schedule=None):
    """Build a FreshnessPolicy on the current Dagster API (time_window / cron) and on the older constructor."""
    from datetime import timedelta

    from dagster import FreshnessPolicy

    lag = timedelta(minutes=max_lag_minutes)
    if hasattr(FreshnessPolicy, "time_window"):
        if cron_schedule:
            return FreshnessPolicy.cron(deadline_cron=cron_schedule, lower_bound_delta=lag)
        return FreshnessPolicy.time_window(fail_window=lag)
    return FreshnessPolicy(maximum_lag_minutes=max_lag_minutes, cron_schedule=cron_schedule)
# END freshness-policy compat
