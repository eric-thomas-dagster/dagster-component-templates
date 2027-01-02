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
import hashlib
import io
import json
import time
import mimetypes
import os
import re
# A setup placeholder such as __ASK_DAGSTER_GRAPHQL_URL__ (left by the DCC agent, listed in SETUP_TODO.md)
# passes load-time format checks so the project loads; the real value is needed before the asset runs.
_ASK_TOKEN = re.compile(r"__ASK_[A-Za-z0-9_]+__")
import shutil
import subprocess
import tempfile
import zipfile
from html.parser import HTMLParser
from typing import Any, Dict, List, Literal, Optional, Tuple

import dagster as dg
from pydantic import Field, model_validator


VERCEL_INLINE_LIMIT = 8_000_000  # bytes of base64 sent inline in one deployment request (Vercel's cap is 10 MB)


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
    """Sign-in on the site itself (vercel_signin on vercel; protection mode signin on netlify, aws_lambda and cloud_run) (OpenID Connect, e.g. Google Workspace), limited to company email domains."""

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
    session_hours: int = Field(default=12, description="How long a sign-in lasts (1 to 720 hours).")
    public_paths: Optional[List[str]] = Field(default=None, description="Paths anyone may open without signing in, e.g. "
                                              "[/robots.txt]; a trailing * matches a prefix.")
    privacy_note: Optional[str] = Field(default=None, description="Extra sentence(s) for the /api/auth/privacy page, for anything "
                                        "else the site keeps, e.g. 'Your questions and the answers are kept, with your email, "
                                        "to improve the bot.' (static_site chat with log_answers).")

    @model_validator(mode="after")
    def _check(self):
        if not self.allowed_email_domains and not self.allowed_emails:
            raise ValueError("sign-in needs allowed_email_domains or allowed_emails")
        self.allowed_email_domains = [d.strip() if _ASK_TOKEN.search(d.strip()) else d.strip().lower().lstrip("@") for d in self.allowed_email_domains]
        if any(not d or "@" in d or "." not in d for d in self.allowed_email_domains if not _ASK_TOKEN.search(d)):
            raise ValueError("allowed_email_domains are bare domains, e.g. example.com")
        if not self.issuer.startswith("https://"):
            raise ValueError("issuer must be an https:// URL")
        if not 1 <= self.session_hours <= 720:
            raise ValueError("sign-in session_hours is 1 to 720")
        return self

    def site_config(self) -> Dict[str, Any]:
        """What the generated files read. Env var NAMES on the host are fixed (SIGNIN_*); no values here."""
        return {"issuer": self.issuer.rstrip("/"), "domains": self.allowed_email_domains,
                "emails": [e.strip().lower() for e in (self.allowed_emails or [])],
                "hours": self.session_hours, "public": self.public_paths or [], "privacy_note": self.privacy_note or ""}


SIGNIN_COOKIE = "__Host-signin"
SIGNIN_FILES = ("middleware.js", "api/auth/_lib.js", "api/auth/login.js", "api/auth/callback.js", "api/auth/logout.js",
                "api/auth/privacy.js")


def signin_files(cfg: Dict[str, Any], look: Optional[Dict[str, Any]] = None) -> Dict[str, str]:
    """The files vercel_signin adds to a deployment: a routing middleware that gates every path, and three functions."""
    blob = json.dumps(cfg)
    return {"middleware.js": SIGNIN_MIDDLEWARE_JS.replace("__CFG__", blob), "api/auth/_lib.js": SIGNIN_LIB_JS.replace("__CFG__", blob).replace("__LOOK__", json.dumps(look or {})),
            "api/auth/login.js": SIGNIN_LOGIN_JS, "api/auth/callback.js": SIGNIN_CALLBACK_JS, "api/auth/logout.js": SIGNIN_LOGOUT_JS,
            "api/auth/privacy.js": SIGNIN_PRIVACY_JS}


def signin_host_files(cfg: Dict[str, Any], look: Optional[Dict[str, Any]] = None) -> Dict[str, bytes]:
    """protection mode signin: the same auth functions as vercel_signin (run through the host shim); the gate that
    vercel_signin's middleware.js does is done by the host's own gate (Netlify Edge Function, Lambda / Cloud Run server)."""
    return {k: v.encode("utf-8") for k, v in signin_files(cfg).items() if k != "middleware.js"}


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
const LOOK = Object.assign({ accent: "#4f46e5", words: "#fff", font: "system-ui,sans-serif", logo: "" }, __LOOK__);
const COOKIE = "__Host-signin";
const STATE = "__Host-signin-state";
let discovery = null;

function env(name) {
  const v = process.env[name];
  if (!v) throw new Error(`${name} is not set on this site's host`);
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
<title>${esc(title)}</title><style>body{font:16px/1.5 ${LOOK.font};margin:0;display:grid;place-items:center;min-height:100vh;background:#f6f7fb;color:#15172e}
main{max-width:440px;padding:32px;background:#fff;border:1px solid #dcddeb;border-radius:14px}h1{font-size:22px;margin:0 0 8px}
a{display:inline-block;margin-top:16px;padding:10px 16px;background:${LOOK.accent};color:${LOOK.words};border-radius:8px;text-decoration:none}img{display:block;max-height:32px;max-width:100%;margin:0 0 18px}</style></head>
<body><main>${LOOK.logo ? `<img src="${esc(LOOK.logo)}" alt="">` : ""}<h1>${esc(title)}</h1><p>${esc(text)}</p>${link ? `<a href="${esc(link[1])}">${esc(link[0])}</a>` : ""}</main></body></html>`);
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
    `shared or sold. If the site limits questions per day, it counts them against your email. ` +
    (A.CFG.privacy_note ? A.CFG.privacy_note.trim() + " " : "") +
    `Sign out at any time at /api/auth/logout. Questions: contact the team that runs this site.`, ["Open the site", "/"]);
};
"""


# =====================================================================================================================
# Function hosts other than Vercel: netlify, cloudflare_pages, aws_lambda.
# A site's functions are written for Vercel (api/*.js, `module.exports = async function handler(req, res)`). Rather than
# fork them, the publish step lays the folder out for the host and puts one thin adapter in front of each function; the
# adapters share _host/shim.js, which turns the host's request into the req/res the handlers already use.
# =====================================================================================================================

FUNCTION_HOSTS = ("netlify", "cloudflare_pages", "aws_lambda", "azure_static_web_apps", "cloud_run")
# Which protection modes each function host offers.
SIGNIN_HOSTS = ("netlify", "aws_lambda", "cloud_run")
PROTECTION_MODES = {"netlify": ("password", "signin", "managed"), "cloudflare_pages": ("password", "cloudflare_access", "managed"),
                    "aws_lambda": ("password", "signin", "managed"), "azure_static_web_apps": ("password", "azure_entra", "managed"),
                    "cloud_run": ("password", "signin", "iap", "managed")}
ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
# Files only Vercel reads: never served as static files on another host.
_VERCEL_ONLY = ("package.json", "package-lock.json", "vercel.json", "middleware.js")


class SiteProtection(dg.Model):
    """Who may open the site, on netlify, cloudflare_pages, aws_lambda, azure_static_web_apps or cloud_run (on vercel use
    vercel_protection or vercel_signin). Optional. One of:
    password: a browser password prompt on every path, checked on the host against a password it keeps as a secret
    (netlify, cloudflare_pages, aws_lambda and cloud_run on any plan, through a Netlify Edge Function, a Pages middleware or
    the server itself; azure_static_web_apps through its built-in password protection, Standard plan).
    cloudflare_access: a Cloudflare Access application in front of <project>.pages.dev and its previews, open to the email
    domains and addresses listed (Cloudflare Zero Trust; free for up to 50 users).
    azure_entra: Static Web Apps' built-in sign-in, limited to your Microsoft Entra tenant (Standard plan).
    iap: Google Identity-Aware Proxy in front of the Cloud Run service, open to the email domains and addresses listed.
    signin: sign-in on the site itself, the same as vercel_signin (Google Workspace or any OpenID Connect provider, limited
    to your email domains), on netlify, aws_lambda and cloud_run on any plan; configured under signin.
    managed: you protect the site yourself on the host; managed_by says how. On aws_lambda the function URL then needs IAM
    auth (AWS_IAM), and on cloud_run the service stops allowing unauthenticated calls."""

    mode: Literal["password", "signin", "cloudflare_access", "azure_entra", "iap", "managed"] = Field(
        description="password, signin (netlify, aws_lambda, cloud_run), cloudflare_access (cloudflare_pages), azure_entra "
                    "(azure_static_web_apps), iap (cloud_run) or managed.")
    signin: Optional[VercelSignIn] = Field(
        default=None,
        description="signin: the same settings as vercel_signin (allowed_email_domains, issuer, client_id_env_var, "
                    "client_secret_env_var, session_secret_env_var, session_hours, public_paths, privacy_note). Adds api/auth/* "
                    "and a gate in front of every path, and stores SIGNIN_CLIENT_ID, SIGNIN_CLIENT_SECRET and "
                    "SIGNIN_SESSION_SECRET on the host. Register https://<site>/api/auth/callback as the OAuth redirect URI.")
    password_env_var: str = Field(default="SITE_PASSWORD", description="password: env var here holding the password; it is "
                                  "stored on the host as the secret SITE_PASSWORD, never written to the site files.",
                                  json_schema_extra={"ui:widget": "env_var"})
    user: Optional[str] = Field(default=None, description="password: the user name to ask for (default: any user name).")
    allowed_email_domains: Optional[List[str]] = Field(default=None, description="cloudflare_access / iap: email domains that "
                                                       "may sign in, e.g. [example.com].")
    allowed_emails: Optional[List[str]] = Field(default=None, description="cloudflare_access / iap: single addresses that may also sign in.")
    azure_tenant_id: Optional[str] = Field(default=None, description="azure_entra: your Microsoft Entra tenant (directory) ID; "
                                           "only accounts in it can sign in.")
    client_id_env_var: str = Field(default="AZURE_SIGNIN_CLIENT_ID", description="azure_entra: env var with the Entra app "
                                   "registration's client ID (stored on the app as AAD_CLIENT_ID).", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: str = Field(default="AZURE_SIGNIN_CLIENT_SECRET", description="azure_entra: env var with its client "
                                       "secret (stored on the app as AAD_CLIENT_SECRET).", json_schema_extra={"ui:widget": "env_var"})
    session_duration: str = Field(default="24h", description="cloudflare_access: how long a sign-in lasts, e.g. 24h or 30m.")
    managed_by: Optional[str] = Field(default=None, description="managed: what protects the site, e.g. 'Netlify password "
                                      "protection (Pro)' or 'CloudFront + Cognito'. Recorded in the asset's metadata.")


def function_routes(files: List[str]) -> Dict[str, str]:
    """{route: file} for every Vercel function in the folder: api/**/*.js whose path has no segment starting with _."""
    routes = {}
    for rel in files:
        rel = rel.replace("\\", "/")
        if not (rel.startswith("api/") and rel.endswith(".js")):
            continue
        parts = rel[:-3].split("/")
        if any(p.startswith("_") for p in parts):
            continue
        if any("[" in p for p in parts):
            raise ValueError(f"{rel}: dynamic Vercel routes ([param].js) aren't supported on other hosts")
        route = "/" + "/".join(parts[:-1] if parts[-1] == "index" else parts)
        routes[route] = rel
    return routes


def _read_json(folder: str, rel: str, files: List[str]) -> Dict[str, Any]:
    if rel not in files:
        return {}
    with open(os.path.join(folder, rel), "rb") as f:
        return json.loads(f.read().decode("utf-8") or "{}")


def host_layout(folder: str, files: List[str], host: str, *, protection: Optional[str] = None, project: str = "site",
                compatibility_date: str = "2025-09-01", azure_tenant_id: Optional[str] = None,
                signin: Optional[Dict[str, Any]] = None, signin_look: Optional[Dict[str, Any]] = None) -> Dict[str, bytes]:
    """The deployment folder for `host` as {relative path: bytes}. Static files go under public/, every file under api/
    (functions, their shared modules and JSON) under _src/api/ where no host serves it as a static file, and each
    function gets an adapter in the host's own place. protection is "password" (adds the password gate), "signin" (adds
    the auth functions and the sign-in gate; signin is VercelSignIn.site_config()), or anything else."""
    files = [f.replace("\\", "/") for f in files]
    extra: Dict[str, bytes] = {}
    if protection == "signin":
        if host not in SIGNIN_HOSTS:
            raise ValueError(f"protection signin works on {', '.join(SIGNIN_HOSTS)}")
        clash = [f for f in files if f.startswith("api/auth/")]
        if clash:
            raise ValueError(f"protection signin adds api/auth/*; the site already has {', '.join(clash)}")
        extra = signin_host_files(signin or {}, signin_look)
        files = files + sorted(extra)
    if "middleware.js" in files:
        raise ValueError("middleware.js is Vercel Routing Middleware and only runs on vercel")
    routes = function_routes(files)
    out: Dict[str, bytes] = {}

    def read(rel):
        if rel in extra:
            return extra[rel]
        with open(os.path.join(folder, *rel.split("/")), "rb") as f:
            return f.read()
    for rel in files:
        if rel.startswith("api/"):
            out["_src/" + rel] = read(rel)
        elif rel in _VERCEL_ONLY or rel.startswith(("node_modules/", ".vercel/")):
            continue
        else:
            out["public/" + rel] = read(rel)
    pkg = _read_json(folder, "package.json", files)
    pkg.setdefault("private", True)
    pkg.setdefault("dependencies", {})
    pkg.pop("type", None)  # the handlers are CommonJS
    out["package.json"] = (json.dumps(pkg, indent=2) + "\n").encode("utf-8")
    signin_js = "const SIGNIN_CFG = " + json.dumps(signin or {"emails": [], "domains": [], "public": []}) + ";\n" + SIGNIN_GATE_JS
    shim = (HOST_SHIM_JS + GATE_CORE_JS + signin_js + "module.exports = { makeReq, makeRes, run, fromWeb, toWeb, toAzure, nodeInvoke, "
            "lambdaInvoke, passwordOk, CHALLENGE, loadEnv, signinGate };\n")
    out["_host/shim.js"] = shim.encode("utf-8")
    out["_host/gate.mjs"] = (GATE_HEAD_MJS + GATE_CORE_JS + signin_js + "export { passwordOk, CHALLENGE, signinGate };\n").encode("utf-8")
    gate = protection == "password"
    signin_on = "true" if protection == "signin" else "false"

    if host == "netlify":
        for route, rel in routes.items():
            name = route.strip("/").replace("/", "__")
            out[f"netlify/functions/{name}.mjs"] = (
                f"// {name}.mjs -- added by static_site_publish: runs {rel} (written for Vercel) as a Netlify Function.\n"
                f'import handler from "../../_src/{rel}";\nimport shim from "../../_host/shim.js";\n'
                f"export default shim.toWeb(handler);\nexport const config = {{ path: {json.dumps(route)} }};\n").encode("utf-8")
        toml = ['# netlify.toml -- added by static_site_publish', '[build]', '  publish = "public"',
                '  edge_functions = "netlify/edge-functions"', '[functions]', '  directory = "netlify/functions"',
                '  node_bundler = "esbuild"', '  included_files = ["_src/**"]']
        out["netlify.toml"] = ("\n".join(toml) + "\n").encode("utf-8")
        if gate:
            out["netlify/edge-functions/site-gate.js"] = NETLIFY_GATE_JS.encode("utf-8")
        elif protection == "signin":
            out["netlify/edge-functions/site-gate.js"] = NETLIFY_SIGNIN_GATE_JS.encode("utf-8")
    elif host == "cloudflare_pages":
        out["functions/package.json"] = b'{ "type": "module" }\n'
        for route, rel in routes.items():
            depth = route.count("/")  # functions/api/x.js -> ../../
            up = "../" * depth
            out[f"functions{route}.js"] = (
                f"// functions{route}.js -- added by static_site_publish: runs {rel} (written for Vercel) as a Cloudflare Pages Function.\n"
                f"// process.env is filled from the project's env bindings (ctx.env) on each request; fetch is the Workers one.\n"
                f'import handler from "{up}_src/{rel}";\nimport shim from "{up}_host/shim.js";\n'
                f"const fn = shim.toWeb(handler);\nexport const onRequest = (ctx) => fn(ctx.request, ctx);\n").encode("utf-8")
        if gate:
            out["functions/_middleware.js"] = CLOUDFLARE_GATE_JS.encode("utf-8")
        toml = ["# wrangler.toml -- added by static_site_publish", f"name = {json.dumps(project)}",
                'pages_build_output_dir = "public"', f'compatibility_date = "{compatibility_date}"',
                'compatibility_flags = ["nodejs_compat"]']
        out["wrangler.toml"] = ("\n".join(toml) + "\n").encode("utf-8")
    elif host == "aws_lambda":
        out["_host/static.js"] = STATIC_JS.encode("utf-8")
        out["index.js"] = (LAMBDA_INDEX_JS.replace("__ROUTES__", json.dumps({r: "./_src/" + f for r, f in routes.items()}))
                           .replace("__GATE__", "true" if gate else "false").replace("__SIGNIN__", signin_on)).encode("utf-8")
    elif host == "cloud_run":
        out["_host/static.js"] = STATIC_JS.encode("utf-8")
        out["server.js"] = (CLOUD_RUN_SERVER_JS.replace("__ROUTES__", json.dumps({r: "./_src/" + f for r, f in routes.items()}))
                            .replace("__GATE__", "true" if gate else "false").replace("__SIGNIN__", signin_on)).encode("utf-8")
        out["Dockerfile"] = CLOUD_RUN_DOCKERFILE.encode("utf-8")
        out[".dockerignore"] = b"node_modules\n"
        out[".gcloudignore"] = b"node_modules/\n"
    elif host == "azure_static_web_apps":
        # Managed functions live in api/ (Azure Functions, Node v4 model); everything they load moves in with them.
        out.pop("_host/gate.mjs", None)
        for rel in [k for k in out if k.startswith(("_src/", "_host/"))]:
            out["api/" + rel] = out.pop(rel)
        pkg = json.loads(out.pop("package.json"))
        pkg["main"] = "functions/*.js"
        pkg["dependencies"] = dict(pkg.get("dependencies") or {}, **{"@azure/functions": "^4.5.0"})
        out["api/package.json"] = (json.dumps(pkg, indent=2) + "\n").encode("utf-8")
        out["api/host.json"] = (json.dumps({"version": "2.0", "extensionBundle": {
            "id": "Microsoft.Azure.Functions.ExtensionBundle", "version": "[4.*, 5.0.0)"}}, indent=2) + "\n").encode("utf-8")
        for route, rel in routes.items():
            name = route.strip("/").replace("/", "__")
            out[f"api/functions/{name}.js"] = (
                f"// api/functions/{name}.js -- added by static_site_publish: runs {rel} (written for Vercel) as an Azure Function.\n"
                'const { app } = require("@azure/functions");\nconst shim = require("../_host/shim.js");\n\n'
                f'app.http({json.dumps(name)}, {{ route: {json.dumps(route[len("/api/"):])}, authLevel: "anonymous",\n'
                '  methods: ["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"],\n'
                f'  handler: shim.toAzure(require("../_src/{rel}")) }});\n').encode("utf-8")
        cfg = json.loads(out.pop("public/staticwebapp.config.json", b"{}").decode("utf-8") or "{}")
        cfg.setdefault("platform", {"apiRuntime": "node:20"})
        if protection == "azure_entra":
            cfg.setdefault("auth", {})["identityProviders"] = {"azureActiveDirectory": {"registration": {
                "openIdIssuer": f"https://login.microsoftonline.com/{azure_tenant_id}/v2.0",
                "clientIdSettingName": "AAD_CLIENT_ID", "clientSecretSettingName": "AAD_CLIENT_SECRET"}}}
            cfg["routes"] = ([{"route": f"/.auth/login/{p}", "statusCode": 404} for p in ("github", "twitter", "google", "facebook", "apple")]
                             + [r for r in cfg.get("routes", []) if r.get("route") != "/*"]
                             + [{"route": "/*", "allowedRoles": ["authenticated"]}])
            cfg.setdefault("responseOverrides", {})["401"] = {"redirect": "/.auth/login/aad?post_login_redirect_uri=.referrer", "statusCode": 302}
        out["public/staticwebapp.config.json"] = (json.dumps(cfg, indent=2) + "\n").encode("utf-8")
    else:
        raise ValueError(f"no host layout for {host}")
    return out


def lambda_timeout(folder: str, files: List[str]) -> int:
    """The longest maxDuration in vercel.json (Lambda allows up to 900 s), at least 30."""
    fns = (_read_json(folder, "vercel.json", files).get("functions") or {})
    longest = max([int(v.get("maxDuration") or 0) for v in fns.values() if isinstance(v, dict)] + [30])
    return min(longest, 900)


HOST_SHIM_JS = r"""// _host/shim.js -- added by static_site_publish. Runs a function written for Vercel's Node runtime
// (module.exports = async function handler(req, res)) on another host: it turns the host's request into the req/res shape
// the handler uses (req.method, req.url, req.headers, req.query, req.cookies, req.body parsed like Vercel does; res.status(),
// res.json(), res.send(), res.setHeader(), res.writeHead(), res.write() streaming, res.end(), res.redirect()).
// toWeb(handler) -> (Request, ctx) => Response   for Netlify Functions (v2) and Cloudflare Pages Functions
// lambdaInvoke(handler, event) -> result          for AWS Lambda function URLs / API Gateway HTTP APIs (payload 2.0 or 1.0)
"use strict";

function parseQuery(search) {
  const q = {};
  for (const [k, v] of new URLSearchParams(search || "")) {
    if (Object.prototype.hasOwnProperty.call(q, k)) q[k] = [].concat(q[k], v); else q[k] = v;
  }
  return q;
}

function parseCookies(header) {
  const out = {};
  for (const part of String(header || "").split(";")) {
    const i = part.indexOf("=");
    if (i < 0) continue;
    const k = part.slice(0, i).trim();
    let v = part.slice(i + 1).trim();
    try { v = decodeURIComponent(v); } catch (e) { /* keep it raw */ }
    if (k && !(k in out)) out[k] = v;
  }
  return out;
}

// Like Vercel: JSON -> object, form -> object, other text -> string, no body -> undefined.
function parseBody(text, type) {
  if (text == null || text === "") return undefined;
  type = String(type || "").toLowerCase();
  if (type.includes("application/json") || type.includes("+json")) { try { return JSON.parse(text); } catch (e) { return text; } }
  if (type.includes("application/x-www-form-urlencoded")) return parseQuery(text);
  return text;
}

function makeReq(o) {
  const u = new URL(o.url || "/", "http://localhost");
  const headers = {};
  for (const [k, v] of Object.entries(o.headers || {})) headers[k.toLowerCase()] = v;
  const ip = String(headers["x-forwarded-for"] || headers["cf-connecting-ip"] || "").split(",")[0].trim();
  const noop = function () { return req; };
  const req = {
    method: String(o.method || "GET").toUpperCase(), url: u.pathname + u.search, headers,
    query: parseQuery(u.search), cookies: parseCookies(headers.cookie), body: parseBody(o.body, headers["content-type"]),
    socket: { remoteAddress: ip }, connection: { remoteAddress: ip }, on: noop, once: noop,
  };
  return req;
}

const ENC = new TextEncoder();
const toBytes = (c) => (typeof c === "string" ? ENC.encode(c) : c instanceof Uint8Array ? c : ENC.encode(String(c)));

// sink: { head(status, headers), write(bytes), close() } -- head() comes once, before the first write.
function makeRes(sink) {
  const headers = {};
  let started = false;
  function head() {
    if (started) return;
    started = true;
    res.headersSent = true;
    sink.head(res.statusCode, Object.assign({}, headers));
  }
  const res = {
    statusCode: 200, headersSent: false, finished: false, writableEnded: false,
    setHeader(k, v) { headers[String(k).toLowerCase()] = v; return res; },
    getHeader(k) { return headers[String(k).toLowerCase()]; },
    getHeaders() { return Object.assign({}, headers); },
    hasHeader(k) { return String(k).toLowerCase() in headers; },
    removeHeader(k) { delete headers[String(k).toLowerCase()]; },
    status(code) { res.statusCode = code; return res; },
    writeHead(code, a, b) {
      res.statusCode = code;
      const h = a && typeof a === "object" ? a : b;
      for (const k of Object.keys(h || {})) res.setHeader(k, h[k]);
      head();
      return res;
    },
    flushHeaders() { head(); },
    write(chunk) { head(); if (chunk != null && chunk !== "") sink.write(toBytes(chunk)); return true; },
    end(chunk) {
      if (res.writableEnded) return res;
      if (typeof chunk === "function") chunk = undefined;
      head();
      if (chunk != null && chunk !== "") sink.write(toBytes(chunk));
      res.writableEnded = res.finished = true;
      sink.close();
      return res;
    },
    json(body) {
      if (!res.hasHeader("content-type")) res.setHeader("Content-Type", "application/json; charset=utf-8");
      return res.end(JSON.stringify(body));
    },
    send(body) {
      if (body != null && typeof body === "object" && !(body instanceof Uint8Array)) return res.json(body);
      if (!res.hasHeader("content-type")) res.setHeader("Content-Type", typeof body === "string" ? "text/html; charset=utf-8" : "application/octet-stream");
      return res.end(body);
    },
    redirect(a, b) {
      const [code, url] = typeof a === "number" ? [a, b] : [307, a];
      res.statusCode = code;
      res.setHeader("Location", url);
      return res.end();
    },
    on() { return res; }, once() { return res; },
  };
  return res;
}

// Runs the handler to the end; an uncaught error becomes a 500 (or ends a response already streaming).
async function run(handler, req, sink) {
  const fn = typeof handler === "function" ? handler : handler && handler.default;
  const res = makeRes(sink);
  try {
    await fn(req, res);
  } catch (e) {
    if (!res.headersSent) { res.statusCode = 500; res.json({ error: "function failed: " + String((e && e.message) || e).slice(0, 300) }); }
  }
  if (!res.writableEnded) res.end();
  return res;
}

// Cloudflare passes secrets and vars as ctx.env; the handlers read process.env.
function loadEnv(env) {
  if (!env) return;
  if (typeof process === "undefined") globalThis.process = { env: {} };
  if (!process.env) process.env = {};
  for (const [k, v] of Object.entries(env)) if (typeof v === "string") process.env[k] = v;
}

function webHeaders(h) {
  const out = new Headers();
  for (const [k, v] of Object.entries(h)) for (const one of [].concat(v)) out.append(k, String(one));
  return out;
}

// A web Request (or anything shaped like one: Azure Functions' HttpRequest) -> the handler's req.
async function fromWeb(request) {
  const url = new URL(request.url);
  const headers = {};
  request.headers.forEach((v, k) => { headers[k] = v; });
  if (!headers.host) headers.host = url.host;
  const body = request.method === "GET" || request.method === "HEAD" ? undefined : await request.text();
  return makeReq({ method: request.method, url: url.pathname + url.search, headers, body });
}

function toWeb(handler) {
  return async function (request, ctx) {
    loadEnv(ctx && ctx.env);
    const req = await fromWeb(request);
    const ts = new TransformStream();
    const writer = ts.writable.getWriter();
    let gotHead;
    const headP = new Promise((r) => { gotHead = r; });
    const sink = { head: (status, h) => gotHead({ status, h }), write: (b) => { writer.write(b).catch(() => {}); },
                   close: () => { writer.close().catch(() => {}); } };
    const done = run(handler, req, sink);
    if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(done);
    const { status, h } = await headP;
    const empty = request.method === "HEAD" || status === 204 || status === 304;
    if (empty) ts.readable.cancel().catch(() => {});
    return new Response(empty ? null : ts.readable, { status, headers: webHeaders(h) });
  };
}

function lambdaResult(status, h, buf) {
  const headers = {}, cookies = [];
  for (const [k, v] of Object.entries(h)) {
    if (k === "set-cookie") cookies.push(...[].concat(v).map(String));
    else headers[k] = Array.isArray(v) ? v.join(", ") : String(v);
  }
  const ct = headers["content-type"] || "";
  const text = !ct || /^text\/|json|javascript|xml|svg|ndjson|x-www-form-urlencoded/.test(ct);
  return { statusCode: status, headers, cookies, body: text ? buf.toString("utf8") : buf.toString("base64"), isBase64Encoded: !text };
}

// Azure Functions (Node v4 model): (HttpRequest, context) -> { status, headers, body }. Buffered.
function toAzure(handler) {
  return async function (request) {
    const req = await fromWeb(request);
    const chunks = [];
    let head = { status: 200, h: {} };
    await run(handler, req, { head: (status, h) => { head = { status, h }; }, write: (b) => chunks.push(Buffer.from(b)), close: () => {} });
    return { status: head.status, headers: webHeaders(head.h), body: Buffer.concat(chunks) };
  };
}

// A plain Node http server (Cloud Run): streams straight to the ServerResponse.
async function nodeInvoke(handler, nreq, nres) {
  const parts = [];
  for await (const c of nreq) parts.push(c);
  const body = parts.length ? Buffer.concat(parts).toString("utf8") : undefined;
  const req = makeReq({ method: nreq.method, url: nreq.url, headers: nreq.headers, body });
  await run(handler, req, {
    head: (status, h) => { for (const [k, v] of Object.entries(h)) nres.setHeader(k, v); nres.writeHead(status); },
    write: (b) => nres.write(b), close: () => nres.end() });
}

async function lambdaInvoke(handler, event) {
  const http = (event.requestContext && event.requestContext.http) || {};
  const method = http.method || event.httpMethod || "GET";
  const path = event.rawPath || event.path || "/";
  const qs = event.rawQueryString != null ? event.rawQueryString : new URLSearchParams(event.queryStringParameters || {}).toString();
  const headers = Object.assign({}, event.headers || {});
  if (event.cookies && event.cookies.length && !headers.cookie) headers.cookie = event.cookies.join("; ");
  let body = event.body;
  if (body != null && event.isBase64Encoded) body = Buffer.from(body, "base64").toString("utf8");
  const req = makeReq({ method, url: path + (qs ? "?" + qs : ""), headers, body });
  const chunks = [];
  let head = { status: 200, h: {} };
  await run(handler, req, { head: (status, h) => { head = { status, h }; }, write: (b) => chunks.push(Buffer.from(b)), close: () => {} });
  return lambdaResult(head.status, head.h, Buffer.concat(chunks));
}
"""

GATE_HEAD_MJS = """// _host/gate.mjs -- added by static_site_publish. The password check of protection: password, for the Netlify Edge
// Function and the Cloudflare Pages middleware (the Lambda uses the same code from _host/shim.js).
"""

GATE_CORE_JS = r"""
// ---- protection: password (HTTP Basic on every path; the password is the host's secret SITE_PASSWORD) -------------------
function subtle() { return (globalThis.crypto && globalThis.crypto.subtle) || require("crypto").webcrypto.subtle; }
async function sha256hex(s) {
  const d = await subtle().digest("SHA-256", new TextEncoder().encode(s));
  return Array.from(new Uint8Array(d), (b) => b.toString(16).padStart(2, "0")).join("");
}
// true when the Authorization header carries the password (and the user name, when one is set). Compares digests in
// constant time, so the time taken says nothing about the password.
async function passwordOk(authorization, password, user) {
  if (!password) return false;
  const m = /^Basic\s+(\S+)\s*$/i.exec(authorization || "");
  if (!m) return false;
  let decoded;
  try { decoded = new TextDecoder().decode(Uint8Array.from(atob(m[1]), (c) => c.charCodeAt(0))); } catch (e) { return false; }
  const i = decoded.indexOf(":");
  if (i < 0) return false;
  const [a, b] = await Promise.all([sha256hex(decoded.slice(i + 1)), sha256hex(password)]);
  let diff = 0;
  for (let j = 0; j < a.length; j++) diff |= a.charCodeAt(j) ^ b.charCodeAt(j);
  return diff === 0 && (!user || decoded.slice(0, i) === user);
}
const CHALLENGE = { status: 401, body: "Sign in to open this site.\n",
  headers: { "WWW-Authenticate": 'Basic realm="site", charset="UTF-8"', "Cache-Control": "no-store", "Content-Type": "text/plain; charset=utf-8" } };
"""

SIGNIN_GATE_JS = r"""
// ---- protection: signin (the same check as vercel_signin's middleware.js: a session cookie signed with the host's
// SIGNIN_SESSION_SECRET, for an allowed email, not expired). null lets the request through; otherwise the response to send.
function _b64urlToBytes(s) {
  s = s.replace(/-/g, "+").replace(/_/g, "/");
  const bin = atob(s + "===".slice((s.length + 3) % 4));
  return Uint8Array.from(bin, (c) => c.charCodeAt(0));
}
function signinAllowed(email) {
  email = String(email || "").toLowerCase();
  const at = email.lastIndexOf("@");
  return at > 0 && (SIGNIN_CFG.emails.includes(email) || SIGNIN_CFG.domains.includes(email.slice(at + 1)));
}
async function signinVerify(token, secret) {
  const dot = (token || "").indexOf(".");
  if (!secret || dot < 1) return null;
  const body = token.slice(0, dot), sig = token.slice(dot + 1);
  const key = await subtle().importKey("raw", new TextEncoder().encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["verify"]);
  let ok = false;
  try { ok = await subtle().verify("HMAC", key, _b64urlToBytes(sig), new TextEncoder().encode(body)); } catch (e) { ok = false; }
  if (!ok) return null;
  let v;
  try { v = JSON.parse(new TextDecoder().decode(_b64urlToBytes(body))); } catch (e) { return null; }
  if (!v || typeof v.e !== "string" || !(v.x > Date.now() / 1000)) return null;
  return signinAllowed(v.e) ? v : null;
}
function _signinCookie(header) {
  for (const part of String(header || "").split(";")) {
    const i = part.indexOf("=");
    if (i > 0 && part.slice(0, i).trim() === "__Host-signin") { try { return decodeURIComponent(part.slice(i + 1).trim()); } catch (e) { return null; } }
  }
  return null;
}
async function signinGate(method, pathname, search, accept, cookieHeader, secret) {
  if (pathname.startsWith("/api/auth/")) return null;
  if (SIGNIN_CFG.public.some((p) => (p.endsWith("*") ? pathname.startsWith(p.slice(0, -1)) : pathname === p))) return null;
  if (!secret) return { status: 500, headers: { "content-type": "text/plain; charset=utf-8" }, body: "This site's SIGNIN_SESSION_SECRET is not set.\n" };
  if (await signinVerify(_signinCookie(cookieHeader), secret)) return null;
  const page = method === "GET" && !pathname.startsWith("/api/") && String(accept || "").includes("text/html");
  if (page) return { status: 302, headers: { location: "/api/auth/login?next=" + encodeURIComponent(pathname + (search || "")), "cache-control": "no-store" }, body: "" };
  return { status: 401, headers: { "content-type": "application/json", "cache-control": "no-store" },
           body: JSON.stringify({ error: "Sign in to use this site.", signin: "/api/auth/login" }) };
}
"""

NETLIFY_SIGNIN_GATE_JS = r"""// netlify/edge-functions/site-gate.js -- added by static_site_publish (protection: signin). Runs before every path
// (pages, files and functions): no valid sign-in, no site. SIGNIN_* are the site's env vars.
import { signinGate } from "../../_host/gate.mjs";

export default async (request, context) => {
  const url = new URL(request.url);
  const r = await signinGate(request.method, url.pathname, url.search, request.headers.get("accept"), request.headers.get("cookie"),
                             Netlify.env.get("SIGNIN_SESSION_SECRET"));
  return r ? new Response(r.body, { status: r.status, headers: r.headers }) : context.next();
};
export const config = { path: "/*" };
"""

NETLIFY_GATE_JS = r"""// netlify/edge-functions/site-gate.js -- added by static_site_publish (protection: password). Runs before every
// path (pages, files and functions): no password, no site. SITE_PASSWORD (and SITE_USER) are the site's env vars.
import { passwordOk, CHALLENGE } from "../../_host/gate.mjs";

export default async (request, context) => {
  const password = Netlify.env.get("SITE_PASSWORD");
  if (!password) return new Response("This site's SITE_PASSWORD is not set.\n", { status: 500 });
  if (await passwordOk(request.headers.get("authorization"), password, Netlify.env.get("SITE_USER"))) return context.next();
  return new Response(CHALLENGE.body, { status: CHALLENGE.status, headers: CHALLENGE.headers });
};
export const config = { path: "/*" };
"""

CLOUDFLARE_GATE_JS = r"""// functions/_middleware.js -- added by static_site_publish (protection: password). Runs before every path (pages,
// files and functions): no password, no site. SITE_PASSWORD (and SITE_USER) are the project's secrets.
import { passwordOk, CHALLENGE } from "../_host/gate.mjs";


export async function onRequest(ctx) {
  const password = ctx.env.SITE_PASSWORD;
  if (!password) return new Response("This site's SITE_PASSWORD is not set.\n", { status: 500 });
  if (await passwordOk(ctx.request.headers.get("authorization"), password, ctx.env.SITE_USER)) return ctx.next();
  return new Response(CHALLENGE.body, { status: CHALLENGE.status, headers: CHALLENGE.headers });
}
"""

LAMBDA_INDEX_JS = r"""// index.js -- added by static_site_publish. One AWS Lambda behind a function URL serves the whole site: the
// functions (written for Vercel, run through _host/shim.js) and the static files under public/.
"use strict";
const path = require("path");
const shim = require("./_host/shim.js");
const files = require("./_host/static.js");

const ROUTES = __ROUTES__;
const GATE = __GATE__;
const SIGNIN = __SIGNIN__;
const PUBLIC = path.join(__dirname, "public");

exports.handler = async (event) => {
  const http = (event.requestContext && event.requestContext.http) || {};
  const method = http.method || event.httpMethod || "GET";
  const urlPath = event.rawPath || event.path || "/";
  if (GATE) {
    const password = process.env.SITE_PASSWORD;
    if (!password) return { statusCode: 500, body: "This site's SITE_PASSWORD is not set.\n" };
    const h = event.headers || {};
    if (!(await shim.passwordOk(h.authorization || h.Authorization, password, process.env.SITE_USER)))
      return { statusCode: shim.CHALLENGE.status, headers: Object.assign({}, shim.CHALLENGE.headers), body: shim.CHALLENGE.body };
  }
  if (SIGNIN) {
    const h = event.headers || {};
    const cookies = (event.cookies && event.cookies.length ? event.cookies.join("; ") : "") || h.cookie || h.Cookie || "";
    const r = await shim.signinGate(method, urlPath, event.rawQueryString ? "?" + event.rawQueryString : "", h.accept || h.Accept, cookies,
                                    process.env.SIGNIN_SESSION_SECRET);
    if (r) return { statusCode: r.status, headers: r.headers, body: r.body };
  }
  const route = ROUTES[urlPath.replace(/\/+$/, "")];
  if (route) return shim.lambdaInvoke(require(route), event);
  const f = files.find(PUBLIC, urlPath);
  if (!f.path) return { statusCode: 404, headers: { "content-type": "text/plain; charset=utf-8" }, body: "Not found\n" };
  const buf = files.read(f.path);
  return { statusCode: f.status, headers: { "content-type": f.type, "cache-control": "no-cache" },
           body: method === "HEAD" ? "" : f.text ? buf.toString("utf8") : buf.toString("base64"), isBase64Encoded: !f.text && method !== "HEAD" };
};
"""

STATIC_JS = r"""// _host/static.js -- added by static_site_publish. Finds the file under public/ for a URL path (index.html for folders,
// .html for clean URLs, 404.html when nothing matches), never outside public/.
"use strict";
const fs = require("fs");
const path = require("path");

const TYPES = { ".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".mjs": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8", ".json": "application/json", ".svg": "image/svg+xml", ".png": "image/png", ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg", ".gif": "image/gif", ".webp": "image/webp", ".ico": "image/x-icon", ".txt": "text/plain; charset=utf-8",
  ".csv": "text/csv; charset=utf-8", ".xml": "application/xml", ".woff2": "font/woff2", ".woff": "font/woff", ".pdf": "application/pdf",
  ".geojson": "application/geo+json", ".map": "application/json", ".md": "text/markdown; charset=utf-8", ".parquet": "application/octet-stream" };

function file(p) {
  try { const st = fs.statSync(p); return st.isFile() ? p : st.isDirectory() ? file(path.join(p, "index.html")) : null; } catch (e) { return null; }
}

// -> { path, status, type, text } (path null: nothing to serve)
function find(root, urlPath) {
  let rel;
  try { rel = decodeURIComponent(String(urlPath).split("?")[0]); } catch (e) { rel = urlPath; }
  const full = path.normalize(path.join(root, rel));
  let hit = full === root || full.startsWith(root + path.sep) ? file(full) || file(full + ".html") : null;
  let status = 200;
  if (!hit) { hit = file(path.join(root, "404.html")); status = 404; }
  if (!hit) return { path: null, status: 404 };
  const type = TYPES[path.extname(hit).toLowerCase()] || "application/octet-stream";
  return { path: hit, status, type, text: /^text\/|json|xml|svg/.test(type) };
}

module.exports = { find, read: (p) => fs.readFileSync(p), stream: (p) => fs.createReadStream(p), TYPES };
"""

CLOUD_RUN_SERVER_JS = r"""// server.js -- added by static_site_publish. A Node http server for Cloud Run (or any container host): the functions
// (written for Vercel, run through _host/shim.js, streaming) and the static files under public/.
"use strict";
const http = require("http");
const path = require("path");
const shim = require("./_host/shim.js");
const files = require("./_host/static.js");

const ROUTES = __ROUTES__;
const GATE = __GATE__;
const SIGNIN = __SIGNIN__;
const PUBLIC = path.join(__dirname, "public");

async function handle(req, res) {
  const urlPath = new URL(req.url, "http://localhost").pathname;
  if (GATE) {
    const password = process.env.SITE_PASSWORD;
    if (!password) { res.writeHead(500, { "content-type": "text/plain" }); return res.end("This site's SITE_PASSWORD is not set.\n"); }
    if (!(await shim.passwordOk(req.headers.authorization, password, process.env.SITE_USER))) {
      res.writeHead(shim.CHALLENGE.status, shim.CHALLENGE.headers);
      return res.end(shim.CHALLENGE.body);
    }
  }
  if (SIGNIN) {
    const u = new URL(req.url, "http://localhost");
    const r = await shim.signinGate(req.method, urlPath, u.search, req.headers.accept, req.headers.cookie, process.env.SIGNIN_SESSION_SECRET);
    if (r) { res.writeHead(r.status, r.headers); return res.end(r.body); }
  }
  const route = ROUTES[urlPath.replace(/\/+$/, "")];
  if (route) return shim.nodeInvoke(require(route), req, res);
  const f = files.find(PUBLIC, urlPath);
  if (!f.path) { res.writeHead(404, { "content-type": "text/plain; charset=utf-8" }); return res.end("Not found\n"); }
  res.writeHead(f.status, { "content-type": f.type, "cache-control": "no-cache" });
  if (req.method === "HEAD") return res.end();
  files.stream(f.path).pipe(res);
}

const server = http.createServer((req, res) => {
  handle(req, res).catch((e) => {
    if (!res.headersSent) res.writeHead(500, { "content-type": "application/json" });
    res.end(res.headersSent ? undefined : JSON.stringify({ error: "server error: " + String((e && e.message) || e).slice(0, 300) }));
  });
});
if (require.main === module) server.listen(Number(process.env.PORT) || 8080);
module.exports = { server, handle };
"""

CLOUD_RUN_DOCKERFILE = """# Dockerfile -- added by static_site_publish. Cloud Build builds it on `gcloud run deploy --source`.
FROM node:22-slim
WORKDIR /app
COPY . .
RUN if node -e "process.exit(Object.keys(require('./package.json').dependencies || {}).length ? 0 : 1)"; \\
    then npm install --omit=dev --no-audit --no-fund; fi
ENV NODE_ENV=production
CMD ["node", "server.js"]
"""


class StaticSitePublishComponent(dg.Component, dg.Model, dg.Resolvable):
    """Publish a folder of static files (e.g. html_dashboard's output) to S3, GCS, Azure $web, GitHub Pages, Netlify, Vercel,
    Cloudflare Pages, AWS Lambda, Notion or a folder. Sites with functions (api/*.js, written for Vercel) run on vercel,
    netlify, cloudflare_pages, aws_lambda, azure_static_web_apps and cloud_run; protection puts a login in front of them."""

    asset_name: str = Field(description="Name of the asset this component creates (one row per published file).")
    accent_color: str = Field(default="#4f46e5", description="Sign-in pages: color of the button.")
    logo_url: Optional[str] = Field(default=None, description="Sign-in pages: web address of a logo that anyone can open.")
    logo_path: Optional[str] = Field(default=None, description="Sign-in pages: picture file for the logo, such as branding/logo.png in the project's defs folder. It is built into the page. logo_url goes first.")
    font_family: Optional[str] = Field(default=None, description="Sign-in pages: font, such as 'Georgia, serif'.")
    branding_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of the Branding in this project (a branding_resource component), for the sign-in pages. It fills in whichever of these are left empty: accent_color, logo_url, logo_path, font_family. The site itself gets its look from the step that makes it.",
    )
    hosting_resource_key: Optional[str] = Field(default=None, description="Site hosting connection (site_hosting_resource) with the host, its key and who may open the pages, shared by every site. This step's own settings win. Then only what is this site's own is "
        "needed here, e.g. vercel_project.")
    target: Optional[Literal["s3", "gcs", "azure_blob", "github_pages", "netlify", "vercel", "cloudflare_pages", "aws_lambda",
                             "azure_static_web_apps", "cloud_run", "notion", "local"]] = Field(
        default=None, description="Where to publish (needed unless hosting_resource_key is set): s3, gcs, azure_blob, github_pages, netlify, vercel, cloudflare_pages, aws_lambda (one "
                    "Lambda + function URL serves the site), azure_static_web_apps, cloud_run (one container serves the site), "
                    "notion (HTML converted to Notion pages), or local (copy to dest_dir). A site with functions (api/*.js) needs "
                    "vercel, netlify, cloudflare_pages, aws_lambda, azure_static_web_apps or cloud_run.")
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(default=None, description="Asset whose value is html_dashboard's {output_dir, files} or a folder path.")
    source_dir: Optional[str] = Field(default=None, description="Folder to publish when there is no upstream asset (or to override it).")
    only_changed: bool = Field(default=True, description="Publish only the files the upstream wrote this run (ignored by netlify, vercel, cloudflare_pages, aws_lambda, azure_static_web_apps and cloud_run, which deploy the whole folder).")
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
    create_repo: bool = Field(default=True, description="github_pages: create the repository (empty; PUBLIC unless repo_visibility: private) when it doesn't exist yet. The token then needs permission to create repositories: a classic token with `repo` (or `public_repo`), or a fine-grained token with 'All repositories' access and Administration: write. A fine-grained token limited to selected repositories can't create one; the run then fails with HTTP 403 asking you to create the repo by hand first.")
    repo_visibility: Literal["public", "private"] = Field(default="public", description="github_pages with create_repo: visibility of a repository this component creates. Default 'public' (unchanged). 'private' keeps the source private; GitHub Pages from a private repo needs a paid plan (Pro / Team / Enterprise), and the published site itself is still public except on Enterprise Cloud. Never changes an existing repository.")
    # netlify
    site_id: Optional[str] = Field(default=None, description="netlify: site ID (or name.netlify.app).")
    netlify_token_env_var: str = Field(default="NETLIFY_AUTH_TOKEN", description="netlify: env var with a personal access token.", json_schema_extra={"ui:widget": "env_var"})
    # cloudflare_pages
    cloudflare_project: Optional[str] = Field(default=None, description="cloudflare_pages: Pages project name (created on first "
                                              "deploy); the site is https://<project>.pages.dev.")
    cloudflare_account_id: Optional[str] = Field(default=None, description="cloudflare_pages: account ID (default: env var "
                                                 "CLOUDFLARE_ACCOUNT_ID).")
    cloudflare_token_env_var: str = Field(default="CLOUDFLARE_API_TOKEN", description="cloudflare_pages: env var with an API token "
                                          "(Pages: Edit; plus Access: Apps and Policies: Edit for protection cloudflare_access).",
                                          json_schema_extra={"ui:widget": "env_var"})
    cloudflare_branch: str = Field(default="main", description="cloudflare_pages: branch to deploy as (the project's production branch).")
    # aws_lambda
    lambda_function_name: Optional[str] = Field(default=None, description="aws_lambda: function name (created on first deploy). "
                                                "Credentials come from the standard AWS env vars / profile; region from region.")
    lambda_role_arn: Optional[str] = Field(default=None, description="aws_lambda: execution role ARN, needed when the function "
                                           "is created (e.g. one with AWSLambdaBasicExecutionRole).")
    lambda_memory_mb: int = Field(default=512, description="aws_lambda: memory size in MB.")
    lambda_runtime: str = Field(default="nodejs22.x", description="aws_lambda: Node runtime.")
    # azure_static_web_apps
    azure_static_web_app: Optional[str] = Field(default=None, description="azure_static_web_apps: the Static Web App's name.")
    azure_resource_group: Optional[str] = Field(default=None, description="azure_static_web_apps: its resource group. With it the "
                                                "publisher manages the app through Azure Resource Manager (DefaultAzureCredential: "
                                                "AZURE_CLIENT_ID/SECRET/TENANT_ID, az login, managed identity): creates it, sets "
                                                "function_env and protection, and gets the deployment token. Without it, only "
                                                "deploys, with the token in azure_deployment_token_env_var.")
    azure_subscription_id: Optional[str] = Field(default=None, description="azure_static_web_apps: subscription ID (default: env var "
                                                 "AZURE_SUBSCRIPTION_ID).")
    azure_location: str = Field(default="eastus2", description="azure_static_web_apps: region for a new app.")
    azure_sku: Literal["Free", "Standard"] = Field(default="Free", description="azure_static_web_apps: plan for a new app "
                                                    "(protection password and azure_entra need Standard).")
    azure_deployment_token_env_var: str = Field(default="AZURE_STATIC_WEB_APPS_API_TOKEN", description="azure_static_web_apps: env "
                                                "var with the app's deployment token, when there is no azure_resource_group.",
                                                json_schema_extra={"ui:widget": "env_var"})
    # cloud_run
    cloud_run_service: Optional[str] = Field(default=None, description="cloud_run: service name (created on first deploy). Deploys "
                                             "with `gcloud run deploy --source` (gcloud on the machine; credentials from gcloud or "
                                             "GOOGLE_APPLICATION_CREDENTIALS).")
    gcp_project: Optional[str] = Field(default=None, description="cloud_run: Google Cloud project (default: gcloud's).")
    cloud_run_region: str = Field(default="us-central1", description="cloud_run: region.")
    cloud_run_memory: str = Field(default="512Mi", description="cloud_run: memory per instance, e.g. 512Mi or 1Gi.")
    # every function host but vercel
    function_env: Optional[Dict[str, str]] = Field(
        default=None,
        description="netlify / cloudflare_pages / aws_lambda / azure_static_web_apps / cloud_run: env vars the functions read, as "
                    "{NAME_ON_HOST: ENV_VAR_HERE}; each value is read from this run's environment and stored on the host (Netlify "
                    "env vars, Cloudflare secrets, Lambda environment, Static Web App settings, Cloud Run env vars), e.g. "
                    "{DAGSTER_CHAT_API_TOKEN: DAGSTER_CHAT_API_TOKEN}. Values never appear in YAML or the files.")
    protection: Optional[SiteProtection] = Field(
        default=None,
        description="netlify / cloudflare_pages / aws_lambda / azure_static_web_apps / cloud_run: a login in front of the site. "
                    "Optional; without it anyone with the URL can open the site and call its functions (the publish says so). "
                    "password, signin (company sign-in, like vercel_signin), cloudflare_access, azure_entra, iap or managed.")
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
        if self.hosting_resource_key:
            return self    # checked in the run, together with the connection's settings
        if not self.target:
            raise ValueError("set target, or hosting_resource_key for a shared site hosting connection")
        need = {"s3": "bucket", "gcs": "bucket", "github_pages": "repo", "netlify": "site_id", "vercel": "vercel_project",
                "cloudflare_pages": "cloudflare_project", "aws_lambda": "lambda_function_name",
                "azure_static_web_apps": "azure_static_web_app", "cloud_run": "cloud_run_service",
                "notion": "notion_page_id", "local": "dest_dir"}.get(self.target)
        if need and not getattr(self, need):
            raise ValueError(f"target {self.target} needs {need}")
        if self.vercel_signin and self.target != "vercel":
            raise ValueError("vercel_signin works with target: vercel only")
        if self.vercel_signin and self.vercel_protection in ("all",):
            raise ValueError("vercel_signin and vercel_protection: all would ask for two logins; use vercel_protection: off or previews")
        pr = self.protection
        if pr and self.target not in FUNCTION_HOSTS:
            raise ValueError(f"protection works with targets {', '.join(FUNCTION_HOSTS)}"
                             + ("; on vercel use vercel_protection or vercel_signin" if self.target == "vercel" else ""))
        if pr and pr.mode not in PROTECTION_MODES[self.target]:
            raise ValueError(f"protection mode {pr.mode} doesn't work with target {self.target}; it offers "
                             + ", ".join(PROTECTION_MODES[self.target]))
        if pr and pr.mode in ("cloudflare_access", "iap") and not (pr.allowed_email_domains or pr.allowed_emails):
            raise ValueError(f"protection {pr.mode} needs allowed_email_domains or allowed_emails")
        if pr and pr.mode == "azure_entra" and not re.match(r"^[0-9a-fA-F-]{36}$", pr.azure_tenant_id or ""):
            raise ValueError("protection azure_entra needs azure_tenant_id (your Entra directory ID, a GUID)")
        if pr and pr.mode == "azure_entra" and not (ENV_NAME.match(pr.client_id_env_var) and ENV_NAME.match(pr.client_secret_env_var)):
            raise ValueError("protection client_id_env_var / client_secret_env_var must name environment variables")
        if pr and pr.mode == "signin" and not pr.signin:
            raise ValueError("protection signin needs signin: {allowed_email_domains: [...]} (the same settings as vercel_signin)")
        if pr and pr.signin and pr.mode != "signin":
            raise ValueError("protection.signin is for mode: signin")
        if pr and pr.signin and not all(ENV_NAME.match(n) for n in (pr.signin.client_id_env_var, pr.signin.client_secret_env_var,
                                                                     pr.signin.session_secret_env_var)):
            raise ValueError("protection.signin *_env_var fields must name environment variables")
        if pr and pr.mode == "iap" and not self.gcp_project:
            raise ValueError("protection iap needs gcp_project")
        if self.target == "azure_static_web_apps" and not self.azure_resource_group and (
                self.function_env or (pr and pr.mode in ("password", "azure_entra"))):
            raise ValueError("azure_static_web_apps: function_env and protection password / azure_entra are set through Azure "
                             "Resource Manager; set azure_resource_group (and azure_subscription_id or AZURE_SUBSCRIPTION_ID)")
        if pr and pr.mode == "managed" and not (pr.managed_by or "").strip():
            raise ValueError("protection managed needs managed_by: what protects the site on the host")
        if pr and not ENV_NAME.match(pr.password_env_var):
            raise ValueError("protection.password_env_var must name an environment variable, not hold the password")
        if pr and pr.allowed_email_domains is not None and not [d for d in pr.allowed_email_domains if d.strip()]:
            raise ValueError("protection.allowed_email_domains must list at least one domain")
        for name, src in (self.function_env or {}).items():
            if not (ENV_NAME.match(name) and ENV_NAME.match(src)):
                raise ValueError(f"function_env maps env var names to env var names here (not values): {name}")
            if name in ("SITE_PASSWORD", "SITE_USER"):
                raise ValueError(f"function_env: {name} is set by protection: password")
            if name in ("SIGNIN_CLIENT_ID", "SIGNIN_CLIENT_SECRET", "SIGNIN_SESSION_SECRET"):
                raise ValueError(f"function_env: {name} is set by protection: signin")
        if self.function_env and self.target not in FUNCTION_HOSTS:
            raise ValueError("function_env works with targets netlify, cloudflare_pages, aws_lambda, azure_static_web_apps and "
                             "cloud_run (on vercel use vercel_env)")
        if not 128 <= self.lambda_memory_mb <= 10240:
            raise ValueError("lambda_memory_mb is 128 to 10240")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Static Site Publish", editable=True)

    def with_hosting(self, hosting: Any) -> "StaticSitePublishComponent":
        """This step with the shared connection's settings filled in where it has none of its own."""
        fields = type(self).model_fields
        own = {k: getattr(self, k) for k in fields if k != "hosting_resource_key" and getattr(self, k) != fields[k].get_default(call_default_factory=True)}
        shared = hosting.publish_settings()
        if own.get("target") not in (None, shared.get("target")):
            raise ValueError(f"target {own['target']} isn't what the hosting connection {self.hosting_resource_key!r} is for ({shared.get('target')})")
        if own.get("vercel_signin") or own.get("vercel_protection"):      # one login of its own replaces the shared one
            shared.pop("vercel_signin", None), shared.pop("vercel_protection", None)
        for env in ("vercel_env", "function_env"):
            if shared.get(env) and own.get(env):
                own[env] = {**shared[env], **own[env]}
        return type(self)(**{**shared, **own})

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
        r = _http("POST", url, headers=headers, json={"name": name, "private": self.repo_visibility == "private", "auto_init": False,
                                                      "description": f"Published by Dagster ({self.asset_name})"})
        if r.status_code == 403:  # e.g. "Resource not accessible by personal access token": no Administration permission
            raise RuntimeError(
                f"GitHub refused to create the repository {self.repo} (HTTP 403): this token can't create repositories. "
                f"Fix: create {self.repo} by hand (empty, {self.repo_visibility}) and re-run, or set create_repo: false once it exists; "
                "Pages will be enabled on the branch. Or give the token permission to create repos: a classic token with the "
                "`repo` scope, or a fine-grained token with 'All repositories' access and Administration: write (a fine-grained "
                f"token limited to selected repositories can never create a new one). GitHub said: {r.text[:200]}")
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
        if self.vercel_protection == "all":  # tightening: before the deployment, so it is never served unprotected
            out["protection"] = self._vercel_set_protection(headers, params)
        return out

    def _vercel_set_protection(self, headers: Dict[str, str], params: Optional[Dict[str, str]]) -> str:
        if self.vercel_protection == "off":
            body, kind = {"ssoProtection": None}, "off"
        else:
            kind = "all" if self.vercel_protection == "all" else "preview"
            body = {"ssoProtection": {"deploymentType": kind}}
        r = _http("PATCH", f"https://api.vercel.com/v9/projects/{self.vercel_project}", params=params, headers=headers, json=body)
        return kind if r.status_code == 200 else f"not set (HTTP {r.status_code}: {r.text[:160]})"

    def _vercel_wait_ready(self, deploy_id: str, headers: Dict[str, str], params: Optional[Dict[str, str]],
                           timeout: float = 600, poll: float = 5) -> str:
        """Wait for a deployment to finish building; returns its readyState (READY, ERROR, CANCELED, or the last one seen)."""
        state, end = "", time.monotonic() + timeout
        while time.monotonic() < end:
            r = _http("GET", f"https://api.vercel.com/v13/deployments/{deploy_id}", params=params, headers=headers)
            if r.status_code == 200:
                state = r.json().get("readyState") or r.json().get("status") or ""
                if state in ("READY", "ERROR", "CANCELED"):
                    return state
            time.sleep(poll)
        return state or "UNKNOWN"

    def signin_look(self) -> Dict[str, Any]:
        """What the sign-in's own pages (not allowed, expired, and so on) look like."""
        look = {"accent": _hex6(self.accent_color), "words": _on_accent(self.accent_color), "font": _font_stack(self.font_family),
                "logo": self.logo_url or _logo_data_url(self.logo_path)}
        return {k: v for k, v in look.items() if v}

    def _signin_payload(self, folder: str, files: List[str]) -> Dict[str, bytes]:
        """vercel_signin: the files to add or replace in the deployment (middleware, auth functions, package.json, vercel.json)."""
        clash = [f for f in files if f in SIGNIN_FILES or f.startswith("api/auth/")]
        if clash:
            raise ValueError(f"vercel_signin adds {', '.join(SIGNIN_FILES)}; the site already has {', '.join(clash)}")
        extra = {k: v.encode("utf-8") for k, v in signin_files(self.vercel_signin.site_config(), self.signin_look()).items()}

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
        contents: Dict[str, bytes] = {}
        for rel in files:
            if rel in extra:
                continue
            with open(os.path.join(folder, rel), "rb") as f:
                contents[rel] = f.read()
        contents.update(extra)
        params = {"teamId": self.vercel_team_id} if self.vercel_team_id else None
        headers = {"Authorization": f"Bearer {self._env(self.vercel_token_env_var)}"}
        # Vercel refuses a deployment request over 10 MB, and inline files go in base64 (4/3 the size). Files are sent
        # inline while the request stays well under that; past it, the biggest go up first through /v2/files and the
        # deployment names them by SHA-1, so a large dashboard or workbook page still publishes.
        by_sha = set()
        inline_total = sum(len(b) * 4 // 3 for b in contents.values())
        for rel in sorted(contents, key=lambda r: -len(contents[r])):
            if inline_total <= VERCEL_INLINE_LIMIT:
                break
            self._vercel_upload_file(contents[rel], rel, headers, params)
            by_sha.add(rel)
            inline_total -= len(contents[rel]) * 4 // 3
        payload_files = [
            {"file": rel, "sha": hashlib.sha1(data).hexdigest(), "size": len(data)} if rel in by_sha
            else {"file": rel, "data": base64.b64encode(data).decode("ascii"), "encoding": "base64"}
            for rel, data in contents.items()
        ]
        body = {"name": self.vercel_project, "project": self.vercel_project, "files": payload_files,
                "projectSettings": {"framework": None}}
        if self.vercel_production:
            body["target"] = "production"
        setup = self._vercel_project_setup(headers, params) if (self.vercel_env or self.vercel_protection or self.vercel_signin) else {}
        r = _http("POST", "https://api.vercel.com/v13/deployments", params=params, json=body, headers=headers)
        if r.status_code not in (200, 201):
            raise RuntimeError(f"Vercel deploy failed: HTTP {r.status_code} {r.text[:300]}")
        d = r.json()
        url = d.get("url")
        if self.vercel_protection in ("off", "previews"):
            # Loosening Vercel's login (usually because vercel_signin now gates the site): only once the new deployment
            # is live, or the previous, ungated deployment would be open to anyone in between.
            state = self._vercel_wait_ready(d.get("id"), headers, params)
            if state != "READY":
                raise RuntimeError(f"Vercel deployment {d.get('id')} ended {state}; Vercel protection was left as it was")
            setup["protection"] = self._vercel_set_protection(headers, params)
        return {"deploy_id": d.get("id"), "url": (f"https://{url}" if url and not url.startswith("http") else url),
                "production_url": f"https://{self.vercel_project}.vercel.app" if self.vercel_production else None, **setup}

    def _vercel_upload_file(self, data: bytes, rel: str, headers: Dict[str, str], params) -> None:
        """POST /v2/files: Vercel keeps the file under its SHA-1 for a deployment to name; one already there is fine."""
        r = _http("POST", "https://api.vercel.com/v2/files", params=params, data=data, timeout=300,
                  headers={**headers, "Content-Type": "application/octet-stream", "x-vercel-digest": hashlib.sha1(data).hexdigest()})
        if r.status_code not in (200, 201, 409):
            raise RuntimeError(f"Vercel file upload failed for {rel}: HTTP {r.status_code} {r.text[:300]}")

    # -- function hosts other than vercel ------------------------------------------------------------------------
    def _protection_label(self) -> Optional[str]:
        pr = self.protection
        if pr:
            return f"managed: {pr.managed_by}" if pr.mode == "managed" else pr.mode
        return None

    def _host_secrets(self) -> Dict[str, str]:
        """{NAME_ON_HOST: value}: function_env, plus SITE_PASSWORD / SITE_USER for protection: password. Read here, sent to the host."""
        out = {name: self._env(src) for name, src in (self.function_env or {}).items()}
        pr = self.protection
        if pr and pr.mode == "password":
            pw = self._env(pr.password_env_var)
            if len(pw) < 12:
                raise ValueError(f"{pr.password_env_var} must be at least 12 characters")
            out["SITE_PASSWORD"] = pw
            if pr.user:
                out["SITE_USER"] = pr.user
        if pr and pr.mode == "signin":
            si = pr.signin
            out["SIGNIN_CLIENT_ID"] = self._env(si.client_id_env_var)
            out["SIGNIN_CLIENT_SECRET"] = self._env(si.client_secret_env_var)
            secret = self._env(si.session_secret_env_var)
            if len(secret) < 32:
                raise ValueError(f"{si.session_secret_env_var} must be at least 32 characters (e.g. openssl rand -hex 32)")
            out["SIGNIN_SESSION_SECRET"] = secret
        return out

    def _layout(self, folder: str, files: List[str]) -> Dict[str, bytes]:
        pr = self.protection
        return host_layout(folder, files, self.target, protection=pr.mode if pr else None, project=self.cloudflare_project or "site",
                           azure_tenant_id=pr.azure_tenant_id if pr else None,
                           signin=pr.signin.site_config() if pr and pr.signin else None, signin_look=self.signin_look())

    def _build_host_dir(self, folder: str, files: List[str]) -> str:
        """Write the host layout to a temp folder and install the functions' npm dependencies (needs npm on PATH)."""
        layout = self._layout(folder, files)
        d = tempfile.mkdtemp(prefix=f"site-{self.target}-")
        for rel, data in layout.items():
            path = os.path.join(d, *rel.split("/"))
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as f:
                f.write(data)
        if self.target != "cloud_run":  # Cloud Build installs them in the container
            for pkg in ("package.json", "api/package.json"):
                if pkg in layout and json.loads(layout[pkg]).get("dependencies"):
                    self._run([self._tool("npm"), "install", "--omit=dev", "--no-audit", "--no-fund"],
                              os.path.join(d, *pkg.split("/")[:-1]), {})
        return d

    def _tool(self, name: str) -> str:
        path = shutil.which(name)
        if not path:
            raise RuntimeError(f"target {self.target} needs {'the gcloud CLI' if name == 'gcloud' else 'Node.js (' + name + ')'} "
                               "on the machine that runs this asset")
        return path

    def _run(self, args: List[str], cwd: str, env: Dict[str, str]) -> str:
        r = subprocess.run(args, cwd=cwd, env={**os.environ, **env}, capture_output=True, text=True, timeout=900, encoding="utf-8", errors="replace")
        if r.returncode != 0:
            tail = (r.stderr or r.stdout or "")[-1500:]
            for secret in env.values():  # never echo a token
                tail = tail.replace(secret, "***")
            raise RuntimeError(f"{os.path.basename(args[0])} {' '.join(args[1:3])} failed ({r.returncode}): {tail}")
        return r.stdout

    def _netlify_env(self, headers: Dict[str, str], values: Dict[str, str]) -> None:
        api = "https://api.netlify.com/api/v1"
        r = _http("GET", f"{api}/sites/{self.site_id}", headers=headers)
        if r.status_code != 200:
            raise RuntimeError(f"Netlify site {self.site_id}: HTTP {r.status_code} {r.text[:200]}")
        site = r.json()
        account, sid = site.get("account_id") or site.get("account_slug"), site.get("id") or self.site_id
        for key, value in values.items():
            body = {"key": key, "values": [{"value": value, "context": "all"}]}
            r = _http("PUT", f"{api}/accounts/{account}/env/{key}", params={"site_id": sid}, headers=headers, json=body)
            if r.status_code == 404:
                r = _http("POST", f"{api}/accounts/{account}/env", params={"site_id": sid}, headers=headers, json=[body])
            if r.status_code not in (200, 201):
                raise RuntimeError(f"Netlify env {key} failed: HTTP {r.status_code} {r.text[:200]}")

    def _netlify_functions(self, folder: str, files: List[str]) -> Dict[str, Any]:
        """netlify with functions (or protection: password): env vars by API, then the Netlify CLI bundles and deploys."""
        token = self._env(self.netlify_token_env_var)
        secrets = self._host_secrets()
        if secrets:
            self._netlify_env({"Authorization": f"Bearer {token}"}, secrets)
        d = self._build_host_dir(folder, files)
        try:
            out = self._run([self._tool("npx"), "--yes", "netlify-cli", "deploy", "--no-build", "--dir", "public", "--functions",
                             "netlify/functions", "--site", self.site_id, "--prod", "--json"], d, {"NETLIFY_AUTH_TOKEN": token})
        finally:
            shutil.rmtree(d, ignore_errors=True)
        try:
            info = json.loads(out[out.index("{"):])
        except ValueError:
            info = {}
        return {"deploy_id": info.get("deploy_id"), "url": info.get("url"), "deploy_url": info.get("deploy_url"),
                **({"env_set": sorted(secrets)} if secrets else {})}

    def _cloudflare_access(self, api: str, headers: Dict[str, str]) -> str:
        """An Access application for <project>.pages.dev (and its previews) with an allow policy for the listed people."""
        pr, name = self.protection, self.cloudflare_project
        domain = f"{name}.pages.dev"
        include = ([{"email_domain": {"domain": d.strip()}} for d in (pr.allowed_email_domains or []) if d.strip()]
                   + [{"email": {"email": e.strip()}} for e in (pr.allowed_emails or []) if e.strip()])
        policy = {"name": f"{name} site (static_site_publish)", "decision": "allow", "include": include,
                  "session_duration": pr.session_duration}

        def call(method, path, **kw):
            r = _http(method, f"{api}/access/{path}", headers=headers, **kw)
            if r.status_code not in (200, 201):
                raise RuntimeError(f"Cloudflare Access {method} {path}: HTTP {r.status_code} {r.text[:200]} (the token needs "
                                   "Access: Apps and Policies: Edit, and the account needs Zero Trust, free up to 50 users)")
            return r.json().get("result")
        existing = next((p for p in (call("GET", "policies") or []) if p.get("name") == policy["name"]), None)
        pid = (call("PUT", f"policies/{existing['id']}", json=policy) if existing else call("POST", "policies", json=policy))["id"]
        apps = call("GET", "apps") or []
        app = next((a for a in apps if a.get("domain") == domain or any((x or {}).get("uri") == domain for x in a.get("destinations") or [])), None)
        if app:
            return f"cloudflare_access (existing application {app.get('name') or app.get('id')})"
        call("POST", "apps", json={"name": f"{name} site", "type": "self_hosted", "domain": domain,
                                   "destinations": [{"type": "public", "uri": domain}, {"type": "public", "uri": f"*.{domain}"}],
                                   "session_duration": pr.session_duration, "policies": [{"id": pid, "precedence": 1}]})
        return "cloudflare_access"

    def _cloudflare(self, folder: str, files: List[str]) -> Dict[str, Any]:
        token = self._env(self.cloudflare_token_env_var)
        account = self.cloudflare_account_id or self._env("CLOUDFLARE_ACCOUNT_ID")
        api = f"https://api.cloudflare.com/client/v4/accounts/{account}"
        headers = {"Authorization": f"Bearer {token}"}
        name = self.cloudflare_project
        r = _http("GET", f"{api}/pages/projects/{name}", headers=headers)
        if r.status_code == 404:
            r = _http("POST", f"{api}/pages/projects", headers=headers, json={"name": name, "production_branch": self.cloudflare_branch})
        if r.status_code not in (200, 201):
            raise RuntimeError(f"Cloudflare Pages project {name}: HTTP {r.status_code} {r.text[:200]}")
        out: Dict[str, Any] = {}
        # Access first: the deployment must never be live before its protection.
        if self.protection and self.protection.mode == "cloudflare_access":
            out["protection"] = self._cloudflare_access(api, headers)
        secrets = self._host_secrets()
        if secrets:
            env_vars = {k: {"type": "secret_text", "value": v} for k, v in secrets.items()}
            r = _http("PATCH", f"{api}/pages/projects/{name}", headers=headers,
                      json={"deployment_configs": {"production": {"env_vars": env_vars}, "preview": {"env_vars": env_vars}}})
            if r.status_code != 200:
                raise RuntimeError(f"Cloudflare Pages secrets failed: HTTP {r.status_code} {r.text[:200]}")
            out["env_set"] = sorted(secrets)
        d = self._build_host_dir(folder, files)
        try:
            log = self._run([self._tool("npx"), "--yes", "wrangler", "pages", "deploy", "public", "--project-name", name,
                             "--branch", self.cloudflare_branch, "--commit-dirty=true"], d,
                            {"CLOUDFLARE_API_TOKEN": token, "CLOUDFLARE_ACCOUNT_ID": account})
        finally:
            shutil.rmtree(d, ignore_errors=True)
        urls = re.findall(r"https://[\w.-]+\.pages\.dev", log)
        return {"url": f"https://{name}.pages.dev", "deploy_url": urls[-1] if urls else None, **out}

    def _aws_lambda(self, folder: str, files: List[str]) -> Dict[str, Any]:
        """One Lambda (Node) serves the whole site through a function URL; NONE auth with the password gate, AWS_IAM when managed."""
        import boto3
        from botocore.exceptions import ClientError
        lam = boto3.client("lambda", region_name=self.region) if self.region else boto3.client("lambda")
        name = self.lambda_function_name
        d = self._build_host_dir(folder, files)
        try:
            buf = io.BytesIO()
            with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
                for root, _dirs, names in os.walk(d):
                    for n in names:
                        full = os.path.join(root, n)
                        z.write(full, os.path.relpath(full, d).replace(os.sep, "/"))
        finally:
            shutil.rmtree(d, ignore_errors=True)
        code = buf.getvalue()
        if len(code) > 50 * 1024 * 1024:
            raise ValueError(f"the site zips to {len(code) // 1048576} MB; Lambda takes at most 50 MB uploaded directly")
        mode = self.protection.mode if self.protection else None
        auth = "AWS_IAM" if mode == "managed" else "NONE"

        def missing(e):
            return isinstance(e, ClientError) and e.response.get("Error", {}).get("Code") == "ResourceNotFoundException"
        try:
            current = lam.get_function(FunctionName=name)
        except ClientError as e:
            if not missing(e):
                raise
            current = None
        env = dict(((current or {}).get("Configuration", {}).get("Environment") or {}).get("Variables") or {})
        for k in ("SITE_PASSWORD", "SITE_USER"):
            env.pop(k, None)
        env.update(self._host_secrets())
        cfg = dict(Runtime=self.lambda_runtime, Handler="index.handler", Timeout=lambda_timeout(folder, files),
                   MemorySize=self.lambda_memory_mb, Environment={"Variables": env})
        if current:
            lam.update_function_code(FunctionName=name, ZipFile=code)
            lam.get_waiter("function_updated_v2").wait(FunctionName=name)
            lam.update_function_configuration(FunctionName=name, **cfg)
            lam.get_waiter("function_updated_v2").wait(FunctionName=name)
        else:
            if not self.lambda_role_arn:
                raise ValueError(f"aws_lambda: {name} doesn't exist yet; set lambda_role_arn so it can be created")
            lam.create_function(FunctionName=name, Role=self.lambda_role_arn, Code={"ZipFile": code}, **cfg)
            lam.get_waiter("function_active_v2").wait(FunctionName=name)
        try:
            url = lam.get_function_url_config(FunctionName=name)
            if url.get("AuthType") != auth:
                url = lam.update_function_url_config(FunctionName=name, AuthType=auth)
        except ClientError as e:
            if not missing(e):
                raise
            url = lam.create_function_url_config(FunctionName=name, AuthType=auth)
        public = [("public-url", dict(Action="lambda:InvokeFunctionUrl", FunctionUrlAuthType="NONE")),
                  ("public-url-invoke", dict(Action="lambda:InvokeFunction", InvokedViaFunctionUrl=True))]
        for sid, extra in public:
            try:
                if auth == "NONE":
                    lam.add_permission(FunctionName=name, StatementId=sid, Principal="*", **extra)
                else:
                    lam.remove_permission(FunctionName=name, StatementId=sid)
            except Exception:  # already there / already gone / an older botocore without InvokedViaFunctionUrl
                pass
        return {"url": url.get("FunctionUrl"), "function_arn": url.get("FunctionArn"), "auth_type": auth,
                **({"env_set": sorted(k for k in env if k in (self.function_env or {}) or k.startswith("SITE_"))} if env else {})}

    def _azure_swa(self, folder: str, files: List[str]) -> Dict[str, Any]:
        """Azure Static Web Apps: with azure_resource_group, Resource Manager creates the app if needed, sets app settings,
        Entra sign-in secrets and password protection, and hands out the deployment token; the SWA CLI then deploys."""
        name, out = self.azure_static_web_app, {}
        secrets = self._host_secrets()
        password = secrets.pop("SITE_PASSWORD", None)
        secrets.pop("SITE_USER", None)  # Static Web Apps' password protection asks for a password only
        pr = self.protection
        if pr and pr.mode == "azure_entra":
            secrets["AAD_CLIENT_ID"] = self._env(pr.client_id_env_var)
            secrets["AAD_CLIENT_SECRET"] = self._env(pr.client_secret_env_var)
        host = None
        if self.azure_resource_group:
            from azure.identity import DefaultAzureCredential
            sub = self.azure_subscription_id or self._env("AZURE_SUBSCRIPTION_ID")
            arm = DefaultAzureCredential().get_token("https://management.azure.com/.default").token
            base = (f"https://management.azure.com/subscriptions/{sub}/resourceGroups/{self.azure_resource_group}"
                    f"/providers/Microsoft.Web/staticSites/{name}")
            headers, q = {"Authorization": f"Bearer {arm}"}, {"api-version": "2023-01-01"}

            def call(method, path="", ok=(200, 201), **kw):
                r = _http(method, base + path, params=q, headers=headers, **kw)
                if r.status_code not in ok:
                    raise RuntimeError(f"Azure {method} staticSites/{name}{path}: HTTP {r.status_code} {r.text[:200]}")
                return r
            r = call("GET", ok=(200, 404))
            if r.status_code == 404:
                r = call("PUT", json={"location": self.azure_location, "sku": {"name": self.azure_sku, "tier": self.azure_sku},
                                      "properties": {}})
            site = r.json() or {}
            host = (site.get("properties") or {}).get("defaultHostname")
            if (pr and pr.mode in ("password", "azure_entra")) and (site.get("sku") or {}).get("name", self.azure_sku) == "Free":
                raise ValueError(f"protection {pr.mode} on Azure Static Web Apps needs the Standard plan; {name} is on Free")
            if secrets:
                current = (call("POST", "/listAppSettings").json() or {}).get("properties") or {}
                call("PUT", "/config/appsettings", json={"properties": dict(current, **secrets)})
                out["env_set"] = sorted(k for k in secrets if not k.startswith("AAD_"))
            if pr and pr.mode == "password":
                call("PUT", "/basicAuth/default", json={"properties": {"password": password, "secretUrl": "",
                                                                       "applicableEnvironmentsMode": "AllEnvironments"}})
            token = (call("POST", "/listSecrets").json() or {}).get("properties", {}).get("apiKey")
        else:
            token = self._env(self.azure_deployment_token_env_var)
        d = self._build_host_dir(folder, files)
        try:
            log = self._run([self._tool("npx"), "--yes", "@azure/static-web-apps-cli", "deploy", "public", "--api-location", "api",
                             "--api-language", "node", "--api-version", "20", "--env", "production"], d,
                            {"SWA_CLI_DEPLOYMENT_TOKEN": token})
        finally:
            shutil.rmtree(d, ignore_errors=True)
        urls = re.findall(r"https://[\w.-]+\.azurestaticapps\.net", log)
        return {"url": f"https://{host}" if host else (urls[-1] if urls else None), **out}

    def _cloud_run(self, folder: str, files: List[str]) -> Dict[str, Any]:
        """Cloud Run: `gcloud run deploy --source` builds the container (Dockerfile + server.js) with Cloud Build."""
        gcloud = self._tool("gcloud")
        env: Dict[str, str] = {}
        if os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"):
            env["CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE"] = os.environ["GOOGLE_APPLICATION_CREDENTIALS"]
        name, region, pr = self.cloud_run_service, self.cloud_run_region, self.protection
        project = ["--project", self.gcp_project] if self.gcp_project else []
        mode = pr.mode if pr else None
        secrets = self._host_secrets()
        d = self._build_host_dir(folder, files)
        envfile = None
        try:
            args = [gcloud, "run", "deploy", name, "--source", d, "--region", region, "--quiet", "--format", "json",
                    "--memory", self.cloud_run_memory, "--timeout", str(min(lambda_timeout(folder, files), 3600))] + project
            args += ["--no-allow-unauthenticated"] + (["--iap"] if mode == "iap" else []) if mode in ("iap", "managed") \
                else ["--allow-unauthenticated"]
            if secrets:  # in a file outside the source folder, so values never reach the command line or the image
                fd, envfile = tempfile.mkstemp(suffix=".json")
                with os.fdopen(fd, "w", encoding="utf-8") as f:
                    json.dump(secrets, f)
                args += ["--env-vars-file", envfile]
            log = self._run(args, d, env)
        finally:
            shutil.rmtree(d, ignore_errors=True)
            if envfile:
                os.remove(envfile)
        try:
            svc = json.loads(log[log.index("{"):])
        except ValueError:
            svc = {}
        out: Dict[str, Any] = {"url": (svc.get("status") or {}).get("url")}
        if secrets:
            out["env_set"] = sorted(secrets)
        if mode == "iap":
            number = self._run([gcloud, "projects", "describe", self.gcp_project, "--format", "value(projectNumber)"], ".", env).strip()
            self._run([gcloud, "run", "services", "add-iam-policy-binding", name, "--region", region, *project, "--quiet",
                       f"--member=serviceAccount:service-{number}@gcp-sa-iap.iam.gserviceaccount.com", "--role=roles/run.invoker"], ".", env)
            members = ([f"domain:{x.strip()}" for x in (pr.allowed_email_domains or []) if x.strip()]
                       + [f"user:{x.strip()}" for x in (pr.allowed_emails or []) if x.strip()])
            for m in members:
                self._run([gcloud, "iap", "web", "add-iam-policy-binding", "--resource-type=cloud-run", f"--service={name}",
                           f"--region={region}", *project, "--quiet", f"--member={m}", "--role=roles/iap.httpsResourceAccessor"], ".", env)
            out["protection"] = f"iap ({len(members)} member{'s' if len(members) != 1 else ''})"
        return out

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
        whole = self.target in ("vercel",) + FUNCTION_HOSTS
        folder, files = resolve_source(upstream, self.source_dir, self.only_changed and not whole)
        if not files:
            raise ValueError(f"nothing to publish in {folder}")
        functions = sorted(function_routes(files).values())
        if functions and self.target == "notion":
            raise ValueError(f"{functions} are serverless functions (e.g. a static_site chat page): an interactive page like that "
                             "can't run in Notion; publish it with target: vercel")
        if functions and not whole:
            raise ValueError(f"{functions} are serverless functions (e.g. a static_site chat page's api/ask.js) that {self.target} "
                             "can't run; publish this site with target: vercel, netlify, cloudflare_pages, aws_lambda, "
                             "azure_static_web_apps or cloud_run")
        gated = bool(self.protection and self.protection.mode == "password")
        info: Dict[str, Any] = {}
        if self.dry_run and self.target in FUNCTION_HOSTS and (functions or gated or self.target != "netlify"):
            info = {"host_files": sorted(self._layout(folder, files))}
        elif not self.dry_run and self.target == "notion":
            info = self._notion(folder, files, notion_page_map)
        elif not self.dry_run and self.target == "netlify" and (functions or gated):
            info = self._netlify_functions(folder, files)
        elif not self.dry_run:
            info = {"s3": self._s3, "gcs": self._gcs, "azure_blob": self._azure, "github_pages": self._github,
                    "netlify": self._netlify, "vercel": self._vercel, "cloudflare_pages": self._cloudflare,
                    "aws_lambda": self._aws_lambda, "azure_static_web_apps": self._azure_swa, "cloud_run": self._cloud_run,
                    "local": self._local}[self.target](folder, files)
        if self.target in FUNCTION_HOSTS and "protection" not in info:
            info["protection"] = self._protection_label() or "none"
        if functions and self.target in FUNCTION_HOSTS and not self.protection:
            info["warning"] = (f"published with no protection: anyone with the URL can open the site and call {', '.join(functions)}; "
                               f"set protection ({', '.join(PROTECTION_MODES[self.target])}) to put a login in front of it")
        return {"target": self.target, "source_dir": folder, "files": [self._key(f) for f in files], "dry_run": self.dry_run,
                # Notion's page is the published site; public_url there is only the web version interactive parts link to
                "url": (info.get("url") or self.public_url) if self.target == "notion" else (self.public_url or info.get("url")),
                **{k: v for k, v in info.items() if k != "url"}}

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        branded = _use_connection(self, _brand_context(self, context), {"accent_color": "accent_color", "logo_url": "logo_url", "logo_path": "logo_path", "font_family": "font_family"}, key="branding_key")
        look = _brand_context(self, context)
        self = _settle_brand(self, branded, look)
        ins = {"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))} if self.upstream_asset_key else {}

        @dg.asset(name=self.asset_name, ins=ins, group_name=self.group_name, kinds={{"cloudflare_pages": "cloudflare", "aws_lambda": "aws", "azure_static_web_apps": "azure", "cloud_run": "googlecloud"}.get(self.target, (self.target or "html").replace("_", ""))},
                  required_resource_keys={self.hosting_resource_key} if self.hosting_resource_key else set(),
                  description=self.description or f"Static files published to {self.target or 'the shared host'}.")
        def _publish(context: dg.AssetExecutionContext, **kwargs):
            import pandas as pd
            component = self.with_hosting(getattr(context.resources, self.hosting_resource_key)) if self.hosting_resource_key else self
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
            for k in ("deploy_id", "invalidation_id", "protection", "auth_type"):
                if result.get(k):
                    meta[k] = result[k]
            context.add_output_metadata(meta)
            if result.get("warning"):
                context.log.warning(result["warning"])
            if result["dry_run"]:
                context.log.info(f"dry_run: would publish {result['files']} to {result['target']}")
            return pd.DataFrame([{"file": f, "target": result["target"], "published": not result["dry_run"],
                                  "url": result.get("url")} for f in result["files"]])

        return dg.Definitions(assets=[_publish])

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""
