"""PdfReport.

Render an upstream DataFrame to a PDF report file.

Three modes via `template`:

- `report` — a designed report (cover, summary, KPI tiles, sections, tables, page numbers) from the
  built-in template (published next to this file as template.html.j2), filled from an optional
  content document (e.g. an agentic_pipeline `op: extract` step) plus the upstream DataFrame as a
  table. Style it with accent / colors / font_family / custom_css / logo_url, or replace the template
  with your own copy via template_url (e.g. a raw GitHub URL, fetched every run).

- `table` (default) — a plain tabular dump of the DataFrame using
  `reportlab`'s `Table` flowable. Good for "send me the rows as a PDF".
- `template_html` — render an HTML template (Jinja2) against the
  DataFrame and convert to PDF via `weasyprint`. Use for branded /
  multi-section reports.

The file is written to `file_path` (local or any fsspec URL — `s3://`,
`gs://`, `abfs://`). Set the path to an object-storage URL for
Dagster+ Cloud deployments.
"""
import datetime as _dt
import html as _html
import json
import os
import re
from typing import Annotated, Any, Dict, List, Literal, Optional, Union

import pandas as pd
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    Resolvable,
    asset,
)
from pydantic import BeforeValidator, Field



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

def _str_list_item(v):
    """A column/group name can be a numeric-looking YAML scalar (e.g. a column
    literally named 2024). Dagster's Resolver builds its own validation model
    straight from the field's type annotation and checks the raw YAML/templated
    value against THAT first -- a plain List[str] annotation would reject a bare
    int right there, before this class's own model_validator ever runs (same
    root cause documented on soda_check's `variables` field). Attaching the
    str-ification to the annotation itself (BeforeValidator), instead of a
    class-level model_validator, makes it run as part of that first pass too.
    """
    if isinstance(v, list):
        return [str(x) if isinstance(x, (int, float)) and not isinstance(x, bool) else x for x in v]
    return v


_StrList = Annotated[List[str], BeforeValidator(_str_list_item)]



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


# BEGIN brand pdf fonts (inlined per component; keep copies identical, see tests/test_branding.py)
def _pdf_fonts(font, font_files):
    """(regular, bold) names for a PDF: the company's own font when its files came along, otherwise the one every reader has."""
    import logging
    import os

    from reportlab.pdfbase import pdfmetrics
    from reportlab.pdfbase.ttfonts import TTFError, TTFont

    log = logging.getLogger(__name__)
    mine = [(path, weight) for path, weight, italic, _ in _brand_fonts(font, font_files) if not italic]
    names = []
    for want in (400, 700):
        path, weight = min(mine, key=lambda f: abs(f[1] - want), default=(None, 0))
        if not path:
            return "Helvetica", "Helvetica-Bold"
        name = "brand-" + "".join(c for c in os.path.basename(path).lower() if c.isalnum())
        try:
            if name not in pdfmetrics.getRegisteredFontNames():
                pdfmetrics.registerFont(TTFont(name, path))
        except TTFError as e:  # reportlab reads TrueType outlines only
            log.warning("%s can't be used in PDF files (%s); they keep the standard font", os.path.basename(path), e)
            return "Helvetica", "Helvetica-Bold"
        names.append(name)
    if names[0] == names[1]:
        log.warning("%s came without a bold file, so headings in PDF files aren't bold; add one to font_files.", font or "The font")
    pdfmetrics.registerFontFamily(names[0], normal=names[0], bold=names[1], italic=names[0], boldItalic=names[1])
    return names[0], names[1]
# END brand pdf fonts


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


class PdfReportComponent(Component, Model, Resolvable):
    """Render an upstream DataFrame to a PDF report file."""

    asset_name: str = Field(description="Output Dagster asset name")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream asset key providing a DataFrame")
    file_path: str = Field(
        description=(
            "Output PDF path (local or fsspec URL: s3://, gs://, abfs://, etc.). ~ and ${ENV_VAR} / %VAR% are "
            "expanded. template='html_rows': a per-row path template, {column} placeholders filled from each "
            "row (e.g. ${OUT_DIR}/invoice_{InvoiceID}.pdf), unless output_path_column is set."
        )
    )
    title: str = Field(default="Report", description="Report title shown at the top of the first page")
    template: str = Field(
        default="table",
        description=(
            "Rendering mode: 'table' (DataFrame as a tabular PDF via reportlab), 'report' (designed report from the "
            "built-in template, filled from content_asset_key and the DataFrame; via weasyprint), or "
            "'template_html' (your own Jinja2 HTML template + weasyprint; set html_template or template_url), or "
            "'html_rows' (Alteryx Render to PDF: one PDF per row from the HTML in html_column, via weasyprint)."
        ),
    )
    content_asset_key: Optional[str] = Field(
        default=None,
        description="template='report': upstream asset with the report document (dict or JSON text, e.g. agentic_pipeline op: extract): "
                    "title, subtitle, summary, metrics[{label,value,delta,tone}], sections[{heading,body,bullets,table{columns,rows},sources,page_break}], footer.",
    )
    subtitle: Optional[str] = Field(default=None, description="template='report': line under the title (the document's subtitle wins).")
    summary: Optional[str] = Field(default=None, description="template='report': highlighted summary paragraph (the document's summary wins).")
    footer: Optional[str] = Field(default=None, description="template='report': footer text, e.g. a disclaimer (the document's footer wins).")
    table_title: Optional[str] = Field(default=None, description="template='report': heading over the upstream DataFrame's table. Empty = no heading.")
    include_table: bool = Field(default=True, description="template='report': render the upstream DataFrame as a table after the sections.")
    max_table_rows: int = Field(default=500, description="template='report': most DataFrame rows in the table (a note says how many were left out).")
    accent: str = Field(default="#4f46e5", description="template='report': accent color (CSS hex).")
    colors: Optional[Dict[str, str]] = Field(
        default=None, description="template='report': override colors: text, muted, border, panel, accent, positive, negative, warning, neutral.")
    font_family: Optional[str] = Field(default=None, description="template='report': CSS font-family, e.g. 'Georgia, serif'.")
    font_files: Optional[List[str]] = Field(default=None, description="The font's own files (.ttf), such as [branding/Archivo-Regular.ttf, branding/Archivo-Bold.ttf], so the report shows it wherever it is made.")
    custom_css: Optional[str] = Field(default=None, description="template='report': extra CSS appended to the built-in styles.")
    logo_url: Optional[str] = Field(default=None, description="template='report': logo image URL (https or data:) shown above the title.")
    logo_path: Optional[str] = Field(default=None, description="Picture file for the logo, such as branding/logo.png in the project's defs folder. It is built into the report, so it doesn't have to be online. logo_url goes first.")
    branding_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of the Branding in this project (a branding_resource component). It fills in whichever of these are left empty: accent, logo_url, logo_path, font_family, font_files, footer. template='table' gets these only from a branding.",
    )
    timezone: str = Field(default="UTC", description="template='report': IANA timezone for the date under the title.")
    template_url: Optional[str] = Field(
        default=None, description="template='report' or 'template_html': fetch the template from this https URL every run "
                                  "(e.g. a raw.githubusercontent.com link to your copy of template.html.j2).")
    template_token_env_var: Optional[str] = Field(
        default=None, description="template_url in a private repo: env var with a token sent as a Bearer header (e.g. GITHUB_TOKEN).",
        json_schema_extra={"ui:widget": "env_var"})
    html_template: Optional[str] = Field(
        default=None,
        description="Jinja2 HTML template (file path OR inline string). Required when template='template_html'.",
    )
    html_column: Optional[str] = Field(
        default=None,
        description="template='html_rows': column holding each row's HTML document. Required for that mode.",
    )
    output_path_column: Optional[str] = Field(
        default=None,
        description=(
            "template='html_rows': column holding each row's output path (env vars and ~ expanded); a value "
            "without a directory is written next to file_path. Default unset: file_path is the per-row template."
        ),
    )
    rows_per_page: int = Field(
        default=40,
        description="For template='table': max rows per page (chunked into multiple Table flowables).",
    )
    columns: Optional[_StrList] = Field(
        default=None,
        description="Subset of columns to include. None = all columns.",
    )
    page_size: str = Field(
        default="LETTER",
        description="Page size: 'LETTER' (default), 'A4', 'LEGAL', 'TABLOID'.",
    )

    group_name: Optional[str] = Field(default=None)

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', or None for unpartitioned. A partitioned run sends only the rows in its partition.",
    )

    partition_cron_schedule: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_type='cron'. A cron expression restricting the date axis to a "
            "custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on "
            "Dagster's TimeWindowPartitionsDefinition(cron_schedule=...)."
        ),
    )
    partition_cron_fmt: Optional[str] = Field(
        default="%Y-%m-%d",
        description="strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule.",
    )
    partition_end_offset: int = Field(
        default=0,
        description=(
            "Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron "
            "partitions definition. 0 (the Dagster default) means a time-based "
            "partition set only ever holds COMPLETED windows -- e.g. a daily set "
            "never includes today until tomorrow. Set to 1 to include the "
            "current, still-in-progress window."
        ),
    )
    partition_timezone: Optional[str] = Field(
        default=None,
        description="IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default).",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides the flat partition fields.",
    )
    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the rows upstream rows to the current date partition (time partitions).",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current static/dynamic partition key.",
    )
    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Name of the static axis in a multi-partition, e.g. 'customer' or 'region'.",
    )
    description: Optional[str] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None)
    deps: Optional[List[str]] = Field(default=None)
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "renders one PDF covering the whole backfill range's rows (the "
            "date-window filter already handles a multi-partition range "
            "correctly). 'multi_run' launches one run per partition (optionally "
            "capped via backfill_policy_max_partitions_per_run). Leave unset for "
            "Dagster's default (one run per partition, uncapped). Ignored when "
            "partition_type is not set or there is no upstream_asset_key."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    @model_validator(mode="after")
    def _check_report(self):
        if self.template not in ("table", "report", "template_html", "html_rows"):
            raise ValueError("template must be 'table', 'report', 'template_html' or 'html_rows'")
        if self.template == "html_rows" and not self.html_column:
            raise ValueError("template='html_rows' needs html_column")
        if self.template == "template_html" and not (self.html_template or self.template_url):
            raise ValueError("template='template_html' needs html_template or template_url")
        if self.template_url and not self.template_url.startswith("https://"):
            raise ValueError("template_url must be an https:// URL")
        bad = sorted(set(self.colors or {}) - set(REPORT_COLOR_KEYS))
        if bad:
            raise ValueError(f"unknown colors {bad}; use {list(REPORT_COLOR_KEYS)}")
        for name in ("font_family", "custom_css"):
            if "<" in (getattr(self, name) or ""):
                raise ValueError(f"{name} can't contain '<'")
        if self.content_asset_key and self.template != "report":
            raise ValueError("content_asset_key is only used with template='report'")
        return self

    def report_style(self) -> Dict[str, Any]:
        return {"accent": self.accent, "colors": self.colors or {}, "font_family": _font_stack(self.font_family),
                "accent_text": _accent_words((self.colors or {}).get("accent") or self.accent), "font_css": _font_face(self.font_family, self.font_files),
                "custom_css": self.custom_css, "logo_url": self.logo_url or _logo_data_url(self.logo_path), "page_size": self.page_size}

    def report_html(self, df: "pd.DataFrame", content: Any = None, now: Optional[_dt.datetime] = None) -> str:
        """The report's HTML (what WeasyPrint turns into the PDF). Usable without Dagster or WeasyPrint."""
        if now is None:
            try:
                from zoneinfo import ZoneInfo
                now = _dt.datetime.now(ZoneInfo(self.timezone))
            except Exception:
                now = _dt.datetime.now(_dt.timezone.utc)
        doc = parse_report_document(content)
        ctx = build_report_context(doc, df, title=self.title, subtitle=self.subtitle, summary=self.summary, footer=self.footer,
                                   include_table=self.include_table, table_title=self.table_title,
                                   max_table_rows=self.max_table_rows, generated_at=now.strftime("%B %d, %Y").replace(" 0", " "))
        source = fetch_template(self.template_url, self.template_token_env_var) if self.template_url else REPORT_TEMPLATE
        return render_report(ctx, source, **self.report_style())

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=(), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Pdf Report', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        branded = _use_connection(self, _brand_context(self, context), {"accent": "accent_color", "logo_url": "logo_url", "logo_path": "logo_path", "font_family": "font_family", "font_files": "font_files", "footer": "footer"}, key="branding_key")
        look = _brand_context(self, context)
        self = _settle_brand(self, branded, look)
        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions
        ,
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim
        if partitions_def is not None and not self.upstream_asset_key:
            raise ValueError("partition_type needs upstream_asset_key: without an upstream frame there are no rows to partition.")

        _self = self
        asset_name = self.asset_name

        tags = dict(self.asset_tags or {})
        for k in (self.kinds or ["python", "report", "pdf"]):
            tags[f"dagster/kind/{k}"] = ""

        # Allow upstream_asset_key="" — standalone report node with no DataFrame
        # input (e.g. cover page, static report block). Emits a degenerate
        # @asset that writes an empty-frame placeholder. Two code paths so
        # Dagster's `ins` inference (from the function signature) doesn't try
        # to wire a phantom 'upstream' input when there's no real upstream.
        _has_upstream = bool(self.upstream_asset_key)

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        content_ins = (
            {"content": AssetIn(key=AssetKey.from_user_string(self.content_asset_key))} if self.content_asset_key else {}
        )

        def _do_render(df: pd.DataFrame, context: AssetExecutionContext, content: Any = None) -> Any:
            if _self.columns is not None:
                df = df[[c for c in _self.columns if c in df.columns]]
            file_path = os.path.expanduser(os.path.expandvars(_self.file_path))
            if _self.template == "html_rows":
                paths = _render_html_rows(df, file_path, _self.html_column, _self.output_path_column)
                context.log.info(f"pdf_report: rendered {len(paths)} PDF(s), one per row of {_self.html_column!r}")
                context.add_output_metadata({
                    "dagster/row_count": MetadataValue.int(len(df)),
                    "file_count": MetadataValue.int(len(paths)),
                    "file_paths": MetadataValue.json(paths),
                    "template": MetadataValue.text(_self.template),
                })
                return paths
            if _self.template == "report":
                _write_pdf_from_html(_self.report_html(df, content), file_path)
            elif _self.template == "template_html":
                source = (fetch_template(_self.template_url, _self.template_token_env_var) if _self.template_url
                          else _self.html_template)
                _write_html_pdf(df, file_path, _self.title, source, _self.page_size)
            else:
                _write_table_pdf(df, file_path, _self.title, _self.rows_per_page, _self.page_size, brand=_self if _self.branding_key else None)
            context.log.info(f"pdf_report: wrote {len(df)} rows × {len(df.columns)} cols to {file_path}")
            context.add_output_metadata({
                "dagster/row_count": MetadataValue.int(len(df)),
                "file_path": MetadataValue.text(file_path),
                "template": MetadataValue.text(_self.template),
                "title": MetadataValue.text(_self.title),
            })
            return file_path

        if _has_upstream:
            @asset(partitions_def=partitions_def,
                key=AssetKey.from_user_string(asset_name),
                ins={"upstream": AssetIn(key=AssetKey.from_user_string(self.upstream_asset_key)), **content_ins},
                group_name=self.group_name,
                description=self.description or f"Render {self.upstream_asset_key} to PDF at {self.file_path}.",
                tags=tags,
                owners=self.owners or [],
                deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
                backfill_policy=backfill_policy,
            )
            def _asset(context: AssetExecutionContext, upstream: Any, **inputs: Any) -> Any:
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
                return _do_render(upstream, context, inputs.get("content"))
        else:
            @asset(
                key=AssetKey.from_user_string(asset_name),
                ins=content_ins,
                group_name=self.group_name,
                description=self.description or f"Render (no upstream) to PDF at {self.file_path}.",
                tags=tags,
                owners=self.owners or [],
                deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
            )
            def _asset(context: AssetExecutionContext, **inputs: Any) -> Any:
                return _do_render(pd.DataFrame(), context, inputs.get("content"))

        return Definitions(assets=[_asset])

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""


def _write_table_pdf(df: "pd.DataFrame", file_path: str, title: str, rows_per_page: int, page_size: str, brand=None) -> None:
    try:
        from reportlab.lib.pagesizes import LETTER, A4, LEGAL, TABLOID
        from reportlab.lib.styles import getSampleStyleSheet
        from reportlab.platypus import (
            SimpleDocTemplate, Table, TableStyle, Paragraph, Spacer, PageBreak,
        )
        from reportlab.lib import colors
    except ImportError as exc:
        raise ImportError(
            "reportlab is required for pdf_report (template='table'): pip install reportlab"
        ) from exc

    page = {"LETTER": LETTER, "A4": A4, "LEGAL": LEGAL, "TABLOID": TABLOID}.get(
        page_size.upper(), LETTER,
    )
    # fsspec for cloud paths
    if "://" in file_path:
        import io
        import fsspec
        buf = io.BytesIO()
        doc = SimpleDocTemplate(buf, pagesize=page)
        _build_table_story(doc, df, title, rows_per_page, brand)
        with fsspec.open(file_path, "wb") as f:
            f.write(buf.getvalue())
    else:
        os.makedirs(os.path.dirname(os.path.abspath(file_path)) or ".", exist_ok=True)
        doc = SimpleDocTemplate(file_path, pagesize=page)
        _build_table_story(doc, df, title, rows_per_page, brand)


def _build_table_story(doc, df: "pd.DataFrame", title: str, rows_per_page: int, brand=None) -> None:
    """The table, page by page. `brand`: the component, when a branding gives it a logo, a main color, a font and a footer."""
    from reportlab.lib.styles import getSampleStyleSheet
    from reportlab.platypus import Table, TableStyle, Paragraph, Spacer, PageBreak
    from reportlab.lib import colors

    styles = getSampleStyleSheet()
    story, head, page = [], [("BACKGROUND", (0, 0), (-1, 0), colors.lightgrey), ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold")], {}
    if brand:
        regular, bold = _pdf_fonts(str(brand.font_family or "").split(",")[0].strip(" '\""), brand.font_files)
        styles["Title"].fontName, styles["Title"].alignment, styles["Normal"].fontName = bold, 0, regular
        accent = _hex6(brand.accent) or "#4f46e5"
        head = [("FONTNAME", (0, 0), (-1, -1), regular), ("FONTNAME", (0, 0), (-1, 0), bold),
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor(accent)), ("TEXTCOLOR", (0, 0), (-1, 0), colors.HexColor(_text_on(accent)))]
        if brand.logo_path:
            from reportlab.lib.utils import ImageReader
            from reportlab.platypus import Image
            try:
                picture = ImageReader(brand.logo_path)
                picture.getRGBData()  # reads all of it now: a broken one would cost the whole table later
                w, h = picture.getSize()
                scale = min(200 / w, 30 / h)
                story += [Image(brand.logo_path, w * scale, h * scale, hAlign="LEFT"), Spacer(1, 10)]
            except OSError:
                import logging
                logging.getLogger(__name__).warning("The logo %s can't go in a table report (a PNG or JPG can); going on without it.", brand.logo_path)

        def foot(canvas, doc):
            canvas.setFont(regular, 8)
            canvas.setFillColor(colors.HexColor("#666666"))
            canvas.drawString(doc.leftMargin, 40, brand.footer or "")
            canvas.drawRightString(doc.leftMargin + doc.width, 40, str(doc.page))
        page = {"onFirstPage": foot, "onLaterPages": foot}
    story += [Paragraph(title, styles["Title"]), Spacer(1, 12)]
    # Guard 0-col / 0-row frames — reportlab.Table rejects them with
    # "1 rows x 0 cols ... must have at least a row and column".
    if df.shape[1] == 0:
        story.append(Paragraph("(no columns to render)", styles["Normal"]))
        doc.build(story, **page)
        return
    header = [str(c) for c in df.columns]
    # Truncate per-cell text so wide / lengthy values don't push the Table
    # past the page width (reportlab raises LayoutError when a flowable
    # exceeds the frame).
    _MAX_CELL = 40
    def _trunc(v: str) -> str:
        s = str(v)
        return s if len(s) <= _MAX_CELL else s[: _MAX_CELL - 1] + "…"
    header = [_trunc(c) for c in header]
    rows = [[_trunc(v) for v in r] for r in df.astype(str).values.tolist()]
    if not rows:
        rows = [[""] * len(header)]
    # Compute per-column width so the table fits the printable page width.
    _avail = max(doc.width or 540, 200)
    _ncols = len(header)
    _col_w = _avail / max(_ncols, 1)
    # Auto-shrink font size for wide tables (≥ 12 cols) so labels fit.
    _font = 7 if _ncols >= 8 else 8
    if _ncols >= 18:
        _font = 6
    for i in range(0, max(len(rows), 1), rows_per_page):
        chunk = rows[i: i + rows_per_page]
        data = [header] + chunk
        tbl = Table(data, colWidths=[_col_w] * _ncols, repeatRows=1)
        tbl.setStyle(TableStyle([
            *head,
            ("GRID", (0, 0), (-1, -1), 0.25, colors.grey),
            ("FONTSIZE", (0, 0), (-1, -1), _font),
            ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.whitesmoke, colors.white]),
        ]))
        story.append(tbl)
        if i + rows_per_page < len(rows):
            story.append(PageBreak())
    # Build with last-resort fallback: if reportlab still rejects the
    # layout, emit a 1-cell placeholder so the asset doesn't fail the run.
    try:
        doc.build(story, **page)
    except Exception as _layout_err:
        from reportlab.platypus import SimpleDocTemplate, Paragraph
        _placeholder = [
            Paragraph(title, styles["Title"]),
            Paragraph(
                f"(reportlab couldn't lay out {len(rows)} rows × {_ncols} cols: "
                f"{_layout_err}. Try `template='template_html'` for wider tables.)",
                styles["Normal"],
            ),
        ]
        doc.build(_placeholder, **page)


def _write_html_pdf(df: "pd.DataFrame", file_path: str, title: str, html_template: Optional[str], page_size: str) -> None:
    try:
        from jinja2 import Template
        from weasyprint import HTML
    except ImportError as exc:
        raise ImportError(
            "jinja2 and weasyprint are required for pdf_report (template='template_html'): "
            "pip install jinja2 weasyprint"
        ) from exc

    if html_template is None:
        raise ValueError("html_template is required when template='template_html'.")

    # If it's a path, read; else use inline.
    if os.path.isfile(html_template):
        tmpl_text = open(html_template, encoding="utf-8").read()
    else:
        tmpl_text = html_template

    html = Template(tmpl_text).render(title=title, df=df, rows=df.to_dict(orient="records"), columns=list(df.columns))
    if "://" in file_path:
        import io
        import fsspec
        with fsspec.open(file_path, "wb") as f:
            HTML(string=html).write_pdf(f)
    else:
        os.makedirs(os.path.dirname(os.path.abspath(file_path)) or ".", exist_ok=True)
        HTML(string=html).write_pdf(file_path)


# ---------------------------------------------------------------------------- report mode

REPORT_COLOR_KEYS = ("text", "muted", "border", "panel", "accent", "positive", "negative", "warning", "neutral")


def _strip_fences(text: str) -> str:
    m = re.search(r"```(?:json)?\s*(.*?)```", text, re.S)
    return m.group(1) if m else text


def parse_report_document(value: Any) -> Dict[str, Any]:
    """A report document from a dict, JSON text, or an agentic_pipeline step output ({"text": ..., "extracted": ...})."""
    if value is None:
        return {}
    if isinstance(value, pd.DataFrame):
        raise ValueError("content_asset_key points at a DataFrame; use upstream_asset_key for the table")
    if isinstance(value, dict):
        if isinstance(value.get("extracted"), dict):
            return value["extracted"]
        if any(k in value for k in ("sections", "summary", "metrics", "headline_metrics", "title")):
            return value
        for k in ("text", "output", "content"):
            if isinstance(value.get(k), str):
                return parse_report_document(value[k])
        raise ValueError(f"content dict has no report keys (sections/summary/metrics) or text; keys: {sorted(value)}")
    if isinstance(value, str):
        text = _strip_fences(value).strip()
        start, end = text.find("{"), text.rfind("}")
        if start == -1 or end <= start:
            return {"summary": text} if text else {}
        doc = json.loads(text[start:end + 1])
        if not isinstance(doc, dict):
            raise ValueError("content JSON must be an object")
        return doc
    raise ValueError(f"unsupported content type {type(value).__name__}")


def _cell(v: Any) -> str:
    if v is None or (isinstance(v, float) and v != v):
        return ""
    if isinstance(v, float):
        return f"{v:,.2f}" if abs(v) < 1e15 else str(v)
    if isinstance(v, int) and not isinstance(v, bool):
        return f"{v:,}"
    return str(v)


def build_report_context(doc: Dict[str, Any], df: "pd.DataFrame", *, title: str, subtitle: Optional[str] = None,
                         summary: Optional[str] = None, footer: Optional[str] = None, include_table: bool = True,
                         table_title: Optional[str] = None, max_table_rows: int = 500,
                         generated_at: Optional[str] = None) -> Dict[str, Any]:
    tables: List[Dict[str, Any]] = list(doc.get("tables") or [])
    if include_table and df is not None and df.shape[1] > 0 and len(df) > 0:
        shown = df.head(max_table_rows)
        tables.append({
            "title": table_title, "columns": [str(c) for c in shown.columns],
            "rows": [[_cell(v) for v in r] for r in shown.itertuples(index=False, name=None)],
            "align": ["right" if pd.api.types.is_numeric_dtype(shown[col]) and not pd.api.types.is_bool_dtype(shown[col]) else "left"
                      for col in shown.columns],
            "note": f"Showing {len(shown):,} of {len(df):,} rows." if len(df) > len(shown) else None,
        })
    return {
        "title": doc.get("title") or title, "subtitle": doc.get("subtitle") or subtitle,
        "summary": doc.get("summary") or summary, "metrics": doc.get("metrics") or doc.get("headline_metrics") or [],
        "sections": doc.get("sections") or [], "tables": tables, "footer": doc.get("footer") or footer,
        "generated_at": generated_at,
    }


def rich(text: Any) -> str:
    """Escape, then allow **bold**, [text](https://...) links and line breaks."""
    if text is None:
        return ""
    out = _html.escape(str(text))
    out = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", out)
    out = re.sub(r"\[([^\]]+)\]\((https?://[^)\s]+)\)", r'<a href="\2">\1</a>', out)
    return out.replace("\n", "<br>")


def fetch_template(url: str, token_env_var: Optional[str] = None) -> str:
    """Download a template (e.g. a raw.githubusercontent.com URL); a token in token_env_var is sent as a Bearer header."""
    import urllib.request
    if not url.startswith("https://"):
        raise ValueError("template_url must be an https:// URL")
    req = urllib.request.Request(url, headers={"User-Agent": "dagster-pdf-report"})
    token = os.environ.get(token_env_var) if token_env_var else None
    if token_env_var and not token:
        raise RuntimeError(f"template_url needs a token in env var {token_env_var}")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(req, timeout=30) as r:  # noqa: S310 -- https only, checked above
        return r.read().decode("utf-8")


def render_report(context: Dict[str, Any], template_source: str, **style: Any) -> str:
    try:
        import jinja2
    except ImportError as exc:
        raise ImportError("jinja2 is required for pdf_report (template='report'): pip install jinja2") from exc
    from markupsafe import Markup
    env = jinja2.Environment(autoescape=True)
    env.filters["rich"] = lambda v: Markup(rich(v))
    env.filters["host"] = lambda u: re.sub(r"^https?://(www\.)?", "", str(u)).split("/")[0]
    return env.from_string(template_source).render(**{**context, **style})


def _render_html_rows(df: "pd.DataFrame", file_path: str, html_column: str, output_path_column: Optional[str]) -> List[str]:
    """Alteryx Render to PDF: one PDF per row from the HTML in html_column. Returns the paths written."""
    if html_column not in df.columns:
        raise ValueError(f"pdf_report: html_column {html_column!r} is not in the DataFrame.")
    if output_path_column and output_path_column not in df.columns:
        raise ValueError(f"pdf_report: output_path_column {output_path_column!r} is not in the DataFrame.")
    base_dir = file_path[: max(file_path.rfind("/"), file_path.rfind("\\")) + 1]
    paths = []
    for row in df.to_dict(orient="records"):
        if output_path_column:
            path = os.path.expanduser(os.path.expandvars(str(row[output_path_column])))
            if not any(sep in path for sep in ("/", "\\")):
                path = base_dir + path
        else:
            path = file_path.format_map({str(k): ("" if v is None or (isinstance(v, float) and v != v) else v) for k, v in row.items()})
        html = row[html_column]
        _write_pdf_from_html("" if html is None or (isinstance(html, float) and html != html) else str(html), path)
        paths.append(path)
    return paths


def _write_pdf_from_html(html: str, file_path: str) -> None:
    try:
        from weasyprint import HTML
    except ImportError as exc:
        raise ImportError("weasyprint is required for pdf_report (template='report' / 'html_rows'): pip install weasyprint") from exc
    if "://" in file_path:
        import fsspec
        with fsspec.open(file_path, "wb") as f:
            HTML(string=html).write_pdf(f)
    else:
        os.makedirs(os.path.dirname(os.path.abspath(file_path)) or ".", exist_ok=True)
        HTML(string=html).write_pdf(file_path)


REPORT_TEMPLATE = r"""<!DOCTYPE html>
{#- pdf_report built-in report template (template: report). Rendered to PDF by WeasyPrint, and unchanged by Nunjucks
    for the DCC agent's live preview: keep to syntax both understand (no slices, no Python methods). Filters: rich, host.
    Context: title subtitle summary metrics sections tables footer generated_at logo_url page_size accent colors
    font_family custom_css preview_banner. -#}
{%- set pages = {"LETTER": ["letter", "8.5in"], "A4": ["A4", "210mm"], "LEGAL": ["legal", "8.5in"], "TABLOID": ["11in 17in", "11in"]} -%}
{%- set pg = pages[(page_size or "LETTER")|upper] or pages["LETTER"] -%}
{%- set c = colors or {} -%}
{%- set tones = ["positive", "negative", "neutral", "warning"] -%}
<html lang="en">
<head>
<meta charset="utf-8">
<title>{{ title }}</title>
<style>
{{ (font_css or "")|safe }}
@page{size:{{ pg[0] }};margin:16mm 16mm 18mm;@bottom-left{content:"{{ title|replace('"', '') }}";font:8pt var(--font);color:#9aa0ae}@bottom-right{content:counter(page) " / " counter(pages);font:8pt var(--font);color:#9aa0ae}}
@page:first{@bottom-left{content:none}}
:root{--accent:{{ c.accent or accent or "#4f46e5" }};--accent-text:{{ accent_text or "var(--accent)" }};--text:{{ c.text or "#0f172a" }};--muted:{{ c.muted or "#64748b" }};
--border:{{ c.border or "#e2e8f0" }};--panel:{{ c.panel or "#f8fafc" }};--positive:{{ c.positive or "#059669" }};
--negative:{{ c.negative or "#dc2626" }};--warning:{{ c.warning or "#d97706" }};--neutral:{{ c.neutral or "#64748b" }};
--font:{{ (font_family or 'Inter,"Segoe UI","Helvetica Neue",Helvetica,Arial,sans-serif')|safe }}}
*{box-sizing:border-box}
body{margin:0;color:var(--text);font:10pt/1.55 var(--font);background:#fff;-webkit-font-smoothing:antialiased}
@media screen{body{background:#eef0f4;padding:24px 12px}.paper{background:#fff;max-width:{{ pg[1] }};margin:0 auto;padding:16mm;box-shadow:0 1px 3px rgba(15,23,42,.08),0 8px 28px rgba(15,23,42,.10);border-radius:2px}}
.preview-banner{background:#f59e0b;color:#111;text-align:center;font:600 12px/1.4 var(--font);padding:6px 10px;margin:-24px -12px 18px}
a{color:var(--accent-text);text-decoration:none}
.cover{position:relative;margin:0 0 22px;padding:18px 0 16px}
.cover::before{content:"";position:absolute;left:0;top:0;width:44px;height:4px;border-radius:2px;background:var(--accent)}
.logo{max-height:30px;max-width:150px;display:block;margin:4px 0 14px}
.eyebrow{color:var(--accent-text);font-size:8.5pt;font-weight:700;letter-spacing:.12em;text-transform:uppercase;margin-bottom:6px}
h1{margin:0;font-size:25pt;line-height:1.12;letter-spacing:-.02em;font-weight:750}
.meta{color:var(--muted);font-size:9pt;margin-top:8px}
.summary{position:relative;padding:12px 16px;margin:0 0 20px;font-size:11pt;line-height:1.6;border-radius:8px;border:1px solid var(--border);background:var(--panel)}
.summary::before{content:"";position:absolute;left:0;top:10px;bottom:10px;width:3px;border-radius:2px;background:var(--accent)}
.kpis{display:flex;flex-wrap:wrap;gap:10px;margin:0 0 24px}
.kpi{flex:1 1 110px;border:1px solid var(--border);border-radius:8px;padding:10px 12px 9px;break-inside:avoid}
.kpi .l{color:var(--muted);font-size:7.5pt;font-weight:600;text-transform:uppercase;letter-spacing:.08em}
.kpi .v{font-size:17pt;font-weight:700;letter-spacing:-.01em;margin-top:2px;font-variant-numeric:tabular-nums}
.kpi .d{display:inline-block;font-size:8pt;font-weight:600;margin-top:3px}
.tone-positive{color:var(--positive)}.tone-negative{color:var(--negative)}.tone-warning{color:var(--warning)}.tone-neutral{color:var(--neutral)}
.sec{margin:0 0 20px}.sec.break{break-before:page}
h2{font-size:12.5pt;font-weight:700;margin:0 0 8px;letter-spacing:-.005em;break-after:avoid}
h2::before{content:"";display:inline-block;width:8px;height:8px;border-radius:2px;background:var(--accent);margin:0 8px 1px 0}
p{margin:0 0 7px}ul{margin:2px 0 8px;padding-left:16px}li{margin:3px 0;padding-left:2px}li::marker{color:var(--accent)}
table{width:100%;border-collapse:separate;border-spacing:0;font-size:8.8pt;font-variant-numeric:tabular-nums;margin-top:6px;border:1px solid var(--border);border-radius:8px;overflow:hidden}
thead{display:table-header-group}tr{break-inside:avoid}
th{background:var(--panel);color:var(--muted);text-align:left;font-weight:600;font-size:7.8pt;letter-spacing:.04em;text-transform:uppercase;border-bottom:1px solid var(--border)}
th,td{padding:6px 10px}td{border-top:1px solid var(--border)}tbody tr:first-child td{border-top:0}
tbody tr:nth-child(even) td{background:var(--panel)}
.num{text-align:right}
.note{color:var(--muted);font-size:8pt;margin-top:5px}
footer{margin-top:26px;padding-top:10px;border-top:1px solid var(--border);color:var(--muted);font-size:8.5pt}
{{ (custom_css or "")|safe }}
</style>
</head>
<body>
{% if preview_banner %}<div class="preview-banner">{{ preview_banner }}</div>{% endif %}
<div class="paper">
<header class="cover">
  {% if logo_url %}<img class="logo" src="{{ logo_url }}" alt="">{% endif %}
  {% if subtitle %}<div class="eyebrow">{{ subtitle }}</div>{% endif %}
  <h1>{{ title }}</h1>
  {% if generated_at %}<div class="meta">{{ generated_at }}</div>{% endif %}
</header>
{% if summary %}<div class="summary">{{ summary|rich }}</div>{% endif %}
{% if metrics %}<div class="kpis">{% for m in metrics %}
  {%- set mt = m.tone if m.tone in tones else "neutral" %}
  <div class="kpi"><div class="l">{{ m.label }}</div><div class="v">{{ m.value }}</div>{% if m.delta %}<div class="d tone-{{ mt }}">{{ m.delta }}</div>{% endif %}</div>
{% endfor %}</div>{% endif %}
{% for s in sections or [] %}
<section class="sec{% if s.page_break %} break{% endif %}">
  {% if s.heading %}<h2{% if s.tone in tones %} class="tone-{{ s.tone }}"{% endif %}>{{ s.heading }}</h2>{% endif %}
  {% if s.body %}<p>{{ s.body|rich }}</p>{% endif %}
  {% if s.bullets %}<ul>{% for b in s.bullets %}<li>{{ b|rich }}</li>{% endfor %}</ul>{% endif %}
  {% if s.table %}<table><thead><tr>{% for col in s.table.columns %}<th>{{ col }}</th>{% endfor %}</tr></thead>
    <tbody>{% for r in s.table.rows %}<tr>{% for v in r %}<td>{{ v }}</td>{% endfor %}</tr>{% endfor %}</tbody></table>{% endif %}
  {% if s.sources %}<div class="note">Sources: {% for src in s.sources %}<a href="{{ src.url }}">{{ src.title or (src.url|host) }}</a>{% if not loop.last %} · {% endif %}{% endfor %}</div>{% endif %}
</section>
{% endfor %}
{% for tb in tables or [] %}
<section class="sec{% if tb.page_break %} break{% endif %}">
  {% if tb.title %}<h2>{{ tb.title }}</h2>{% endif %}
  <table><thead><tr>{% for col in tb.columns %}<th{% if tb.align and tb.align[loop.index0] == "right" %} class="num"{% endif %}>{{ col }}</th>{% endfor %}</tr></thead>
  <tbody>{% for r in tb.rows %}<tr>{% for v in r %}<td{% if tb.align and tb.align[loop.index0] == "right" %} class="num"{% endif %}>{{ v }}</td>{% endfor %}</tr>{% endfor %}</tbody></table>
  {% if tb.note %}<div class="note">{{ tb.note }}</div>{% endif %}
</section>
{% endfor %}
{% if footer %}<footer>{{ footer|rich }}</footer>{% endif %}
</div>
</body>
</html>"""


# BEGIN scaffold partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port_scaffold.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from dagster import (  # noqa: E402,F401
    DailyPartitionsDefinition,
    DynamicPartitionsDefinition,
    HourlyPartitionsDefinition,
    MonthlyPartitionsDefinition,
    MultiPartitionsDefinition,
    StaticPartitionsDefinition,
    WeeklyPartitionsDefinition,
)


def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields.

    Strict: raises ValueError on misconfigured combinations rather than
    silently picking a default. Specifically:
      - time-based partition_type without partition_start
      - partition_type=multi without partition_values
      - partition_type=dynamic without dynamic_partition_name
      - both partition_dimensions AND flat fields set (ambiguous intent)
    """
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    if partition_dimensions and partition_type:
        raise ValueError(
            "Set either partition_type (flat-fields shape) or "
            "partition_dimensions (multi-axis shape), not both."
        )

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily":
            return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":
            return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly":
            return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":
            return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "cron":
            from dagster import TimeWindowPartitionsDefinition
            if not spec.get("start"):
                raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
            if not spec.get("cron_schedule"):
                raise ValueError("partition dimension type='cron' requires 'cron_schedule'")
            return TimeWindowPartitionsDefinition(start=spec["start"], fmt=spec.get("fmt") or "%Y-%m-%d", cron_schedule=spec["cron_schedule"], end_offset=_end_offset, timezone=_timezone)
        if t == "static":
            vals = spec.get("values") or []
            if isinstance(vals, str):
                vals = [v.strip() for v in vals.split(",") if v.strip()]
            if not vals:
                raise ValueError("partition dimension type='static' requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dimension type='dynamic' requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        axes = {d["name"]: _build_axis(d) for d in partition_dimensions}
        return MultiPartitionsDefinition(axes)

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(
            f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01')."
        )
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError(
                "partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only."
            )
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError(
                "partition_type='dynamic' requires dynamic_partition_name."
            )
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values:
            raise ValueError("partition_type='multi' requires partition_values (comma-separated).")
        if not partition_start:
            raise ValueError("partition_type='multi' requires partition_start (the date axis start).")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")
# END scaffold partitions-def builder
