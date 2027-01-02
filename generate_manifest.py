#!/usr/bin/env python3
"""Sync manifest.json against the real component tree.

This is a MERGE, not a regenerate-from-scratch: manifest.json carries a lot
of hand-curated, non-derivable metadata per entry (icon, validation,
agent_hints, keywords, produces, consumes, component_type -- see any
existing entry) that nothing on disk can reconstruct. A prior version of
this script did a naive one-level-deep `assets/*` + `sensors/*` scan and
wrote a brand new manifest from scratch, which (a) missed every component
because the real layout is `assets/<category>/<name>/` plus a dozen other
top-level dirs (resources/, integrations/, sensors/, ...), and (b) would
have thrown away all the hand-curated fields for anything it did find.

Discovery mirrors tools/check_component_registry.py's walk exactly (same
EXCLUDE_TOP, same rglob("component.py") + sibling schema.json check) so the
two tools can never silently disagree on what counts as a component.

For each discovered component dir:
  - id already in manifest.json -> update only the fields this script can
    legitimately re-derive from source (name/category/description/tags from
    schema.json, dependencies.pip from requirements.txt, the *_url fields).
    Every other existing key on that entry (icon, validation, agent_hints,
    keywords, produces, consumes, component_type, dependencies.brew, etc.)
    is left byte-for-byte alone.
  - id not yet in manifest.json -> insert a new entry with just the
    derivable fields above. It will be missing icon/agent_hints/etc. (every
    existing entry has icon + agent_hints, no entry is considered "done"
    without them) -- printed as a loud warning so it gets manually enriched,
    the same way every component built this session had those fields added
    by hand rather than by this script.

Stale manifest entries (id on disk no longer exists) are reported, not
deleted -- same conservative, additive-first philosophy as
check_component_registry.py --fix.

Usage:
    python3 generate_manifest.py           # sync + write manifest.json
    python3 generate_manifest.py --check   # report only, exit 1 if out of sync
"""

import argparse
import importlib.util
import json
import re
import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent
MANIFEST_PATH = REPO_ROOT / "manifest.json"
BASE_URL = "https://raw.githubusercontent.com/eric-thomas-dagster/dagster-component-templates/main"

# Must match tools/check_component_registry.py's EXCLUDE_TOP exactly -- the
# two scripts' notion of "what is a component" must never diverge.
EXCLUDE_TOP = {
    ".git", "node_modules", "dagster_community_components", ".claude",
    "docs", "tests", "tools", "cli", ".pytest_cache", "__pycache__",
    ".venv", "venv", "env", ".env",
}

DERIVABLE_KEYS = {
    "name", "category", "description", "tags", "path",
    "readme_url", "component_url", "schema_url", "example_url", "requirements_url",
    "unavailable_reason",
}

# `option_requirements` ({"field=value": ["pip spec", ...]} -- packages needed only for a
# specific config option, e.g. knowledge_graph_builder's {"extract.method=spacy": ["spacy"]})
# is a RECOGNIZED but deliberately NOT-derivable key, same as icon/agent_hints/validation: a
# component's requirements.txt mixes always-required deps with free-form prose comment blocks
# per option ("# extract op method='spacy':\n#   pip install spacy"), which aren't reliably
# machine-parseable into a clean {condition: [specs]} structure (checked directly across this
# repo's requirements.txt files -- the phrasing varies too much: "Optional -- only when...",
# "Only required if you use...", inline "# for s3://" comments on the install line itself,
# etc.). Hand-author it per component as a worked example (see knowledge_graph_builder's own
# entry) rather than guessing a parser that would silently mis-parse most of them.
#
# PIP package name -> real importable module name, for the common cases where they differ --
# used by `_unavailable_reason` below to check a component's HARD (always-required, uncommented)
# pip_deps against what's actually importable in the environment that ran this script. Starting
# narrow and explicit on purpose: a wrong guess here would wrongly report an installed package as
# "unavailable" (worse than just not checking it at all), so anything not listed here AND not a
# simple lowercase single-word name (which trivially equals its own import name, e.g. "pandas",
# "networkx", "litellm") is left unchecked rather than guessed.
PIP_TO_IMPORT_NAME = {
    "beautifulsoup4": "bs4",
    "scikit-learn": "sklearn",
    "pyyaml": "yaml",
    "python-dotenv": "dotenv",
    "pillow": "PIL",
    "protobuf": "google.protobuf",
    "psycopg2-binary": "psycopg2",
    "google-cloud-speech": "google.cloud.speech",
    "google-cloud-bigquery": "google.cloud.bigquery",
    "snowflake-connector-python": "snowflake.connector",
    "azure-storage-blob": "azure.storage.blob",
    "duckdb-engine": "duckdb_engine",
}


def _unavailable_reason(pip_deps: list[str]) -> str | None:
    """Best-effort, environment-dependent check: are this component's HARD pip_deps (the
    always-required, uncommented lines in requirements.txt -- never the optional per-option ones
    documented only as comments) importable right now, in whatever environment ran this script?
    This reflects THIS repo's own CI/dev install at generation time, not necessarily the
    environment a given user's Dagster deployment actually runs in -- a best-effort heads-up for
    the UI to show ("this type may need `pip install X`"), not a live guarantee for any specific
    deployment. Returns None when every hard dep either resolves or can't be confidently checked
    (never a false "unavailable" from a wrong import-name guess)."""
    missing = []
    for spec in pip_deps:
        pkg_name = re.split(r"[<>=!~\[\s;]", spec, maxsplit=1)[0].strip().lower()
        if not pkg_name:
            continue
        import_name = PIP_TO_IMPORT_NAME.get(pkg_name)
        if import_name is None:
            if "-" in pkg_name or "." in pkg_name:
                continue  # not a confident guess -- never flag a package we can't name correctly
            import_name = pkg_name
        try:
            found = importlib.util.find_spec(import_name) is not None
        except (ImportError, ModuleNotFoundError, ValueError):
            found = False
        if not found:
            missing.append(pkg_name)
    if not missing:
        return None
    return f"pip install {' '.join(sorted(missing))} (missing in the environment that generated this manifest)"


def find_component_dirs() -> list[Path]:
    """Every directory (anywhere in the repo) holding both component.py and
    schema.json, excluding the same paths check_component_registry.py does."""
    dirs = []
    for p in REPO_ROOT.rglob("component.py"):
        rel = p.relative_to(REPO_ROOT)
        # Any path segment, not just the first -- a stray .venv nested inside
        # a quickstart (e.g. quickstarts/synthetic_commerce/.venv/...) is just
        # as real as one at the repo root, and rel.parts[0]-only checking
        # misses it (confirmed live: it walked an installed package copy
        # under quickstarts/synthetic_commerce/.venv and nearly doubled the
        # manifest with vendored duplicates -- same bug check_component_registry.py
        # already fixed for the same reason, see its matching comment).
        if set(rel.parts) & EXCLUDE_TOP:
            continue
        if "tests" in rel.parts or "__pycache__" in rel.parts:
            continue
        if (p.parent / "schema.json").exists():
            dirs.append(p.parent)
    return sorted(dirs, key=lambda d: d.name)


FIELD_INDEX_PATH = REPO_ROOT / "field_index.json"


def build_field_index(component_dirs: list[Path]) -> dict:
    """{component id: its YAML field names} from each schema.json's attributes, so a registry UI can find
    a component by a field (e.g. run_window_only_on) without fetching every schema."""
    fields, connections = {}, {}
    for d in component_dirs:
        try:
            with open(d / "schema.json", encoding="utf-8") as f:
                attrs = json.load(f).get("attributes") or {}
        except (OSError, ValueError):
            continue
        if isinstance(attrs, dict) and attrs:
            fields[d.name] = sorted(attrs)
            takes = [{"field": name, "types": spec["x-dagster-resource-type"],
                      **({"service": spec["x-dagster-resource-service"]} if spec.get("x-dagster-resource-service") else {})}
                     for name, spec in sorted(attrs.items()) if isinstance(spec, dict) and spec.get("x-dagster-resource-type")]
            if takes:
                connections[d.name] = takes
    return {"description": "YAML field names of every component, from schema.json attributes "
                           "(written by generate_manifest.py; search index for registry UIs).",
            "components": dict(sorted(fields.items())),
            # which saved connections each component accepts, and in which field
            "connections": dict(sorted(connections.items()))}


def _schema_display_name(schema_name, component_id: str) -> str | None:
    """schema.json's "name" when it is a real display name; None when it is missing or just the
    snake_case id (e.g. "agent_review_queue"), which is not a display name."""
    if not isinstance(schema_name, str) or not schema_name.strip():
        return None
    if schema_name.strip() == component_id or re.fullmatch(r"[a-z0-9_]+", schema_name.strip()):
        return None
    return schema_name


def build_derivable_fields(component_dir: Path, existing: dict | None = None,
                           check_availability: bool = False) -> dict:
    """Fields re-derived from the component's own files. `existing` is the component's current
    manifest entry: hand-curated values there win over generated fallbacks (a display name when
    schema.json has none, tags when schema.json lists none)."""
    existing = existing or {}
    rel = component_dir.relative_to(REPO_ROOT)
    component_id = component_dir.name
    rel_str = str(rel).replace("\\", "/")

    with open(component_dir / "schema.json", encoding="utf-8") as f:
        schema = json.load(f)

    entry = {
        "id": component_id,
        "name": (_schema_display_name(schema.get("name"), component_id)
                 or existing.get("name") or _display_name(component_id)),
        "category": schema.get("category", "other"),
        "description": schema.get("description", ""),
        "path": rel_str,
        "tags": schema.get("tags") or existing.get("tags") or [],
        "readme_url": f"{BASE_URL}/{rel_str}/README.md",
        "component_url": f"{BASE_URL}/{rel_str}/component.py",
        "schema_url": f"{BASE_URL}/{rel_str}/schema.json",
        "example_url": f"{BASE_URL}/{rel_str}/example.yaml",
    }
    # One-line catalog-card subtitle, shorter and plainer than `description`. Optional (most
    # schemas don't have one yet) -- only written when present, so a component that hasn't been
    # given one yet doesn't get an empty "summary": "" in manifest.json.
    summary = schema.get("summary") or existing.get("summary")
    if summary:
        entry["summary"] = summary
    # The `type:` string a YAML resolves against (manifest consumers map it back to a component id).
    # schema.json is authoritative; without this, entries inserted for new components had none.
    component_type = schema.get("component_type") or existing.get("component_type")
    if component_type:
        entry["component_type"] = component_type

    requirements_file = component_dir / "requirements.txt"
    pip_deps: list[str] = []
    if requirements_file.exists():
        entry["requirements_url"] = f"{BASE_URL}/{rel_str}/requirements.txt"
        with open(requirements_file, encoding="utf-8") as f:
            for raw_line in f:
                # Strip a trailing inline comment too (e.g. "mcp>=1.30,<3   # verified
                # with..."), not just whole-line comments -- a UI reading this to say
                # "what's missing" shouldn't see explanatory prose baked into a pip spec.
                line = raw_line.split("#", 1)[0].strip()
                if line:
                    pip_deps.append(line)
    if check_availability:
        # Environment-dependent (what the machine running this script has installed), so only on
        # request: a plain refresh on a dev box must not flag hundreds of components unavailable.
        reason = _unavailable_reason(pip_deps)
        entry["unavailable_reason"] = reason  # None = clear it; caller drops None
    entry["_pip_deps"] = pip_deps  # consumed by caller, not written as-is
    return entry



def _first_added_by_id() -> dict[str, str]:
    """When each component first appeared: {component id (its directory name): ISO timestamp of the
    earliest commit that added a component.py in a directory of that name}. The earliest across paths,
    so a component moved to another category keeps its original date. Empty when git or the history
    is unavailable (a shallow CI checkout): callers then keep what the manifest has, or use today."""
    try:
        out = subprocess.run(
            ["git", "log", "--no-renames", "--diff-filter=A", "--format=@@%cI", "--name-only", "--", "*component.py"],
            cwd=REPO_ROOT, capture_output=True, text=True, check=True, timeout=120, encoding="utf-8", errors="replace",
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return {}
    found: dict[str, str] = {}
    when = None
    for line in out.splitlines():  # newest commit first, so older commits overwrite
        if line.startswith("@@"):
            when = line[2:].strip()
        elif line.strip().endswith("component.py") and when:
            parts = line.strip().split("/")
            if len(parts) >= 2:
                cid = parts[-2]
                if cid not in found or when < found[cid]:
                    found[cid] = when
    return found


def _to_utc(stamp: str | None) -> str | None:
    """A git ISO timestamp (any offset) as UTC, so first_added values sort as plain strings."""
    if not stamp:
        return None
    try:
        return datetime.fromisoformat(stamp).astimezone(timezone.utc).isoformat()
    except ValueError:
        return None


def sync(check_only: bool, check_availability: bool = False) -> int:
    with open(MANIFEST_PATH, encoding="utf-8") as f:
        manifest = json.load(f)

    existing_by_id = {c["id"]: c for c in manifest["components"]}
    on_disk_dirs = find_component_dirs()
    on_disk_ids = {d.name for d in on_disk_dirs}

    new_ids = []
    updated_ids = []
    merged_components = []

    for component_dir in on_disk_dirs:
        derived = build_derivable_fields(component_dir, existing_by_id.get(component_dir.name),
                                         check_availability)
        pip_deps = derived.pop("_pip_deps")
        # Only with --check-availability: a reason sets it, None clears it. Otherwise it is untouched.
        clear_reason = check_availability and derived.get("unavailable_reason") is None
        if derived.get("unavailable_reason") is None:
            derived.pop("unavailable_reason", None)
        component_id = derived["id"]

        if component_id in existing_by_id:
            entry = dict(existing_by_id[component_id])  # preserve all extra keys
            changed = any(entry.get(k) != v for k, v in derived.items())
            entry.update(derived)
            if clear_reason and entry.pop("unavailable_reason", None) is not None:
                # Re-derived clean this run (the previously-missing package is now importable, or
                # requirements.txt no longer lists it) -- dict.update() alone never clears a key
                # that's simply absent from `derived`, so this has to be done explicitly.
                changed = True
            deps = dict(entry.get("dependencies") or {})
            if deps.get("pip") != pip_deps:
                changed = True
            deps["pip"] = pip_deps
            entry["dependencies"] = deps
            if changed:
                updated_ids.append(component_id)
        else:
            entry = dict(derived)
            entry["version"] = "1.0.0"
            entry["author"] = "Eric Thomas"
            entry["dependencies"] = {"pip": pip_deps}
            new_ids.append(component_id)

        merged_components.append(entry)

    stale_ids = sorted(set(existing_by_id) - on_disk_ids)

    # first_added: when the component first appeared (the site's "New in the catalog" sorts by it).
    # Set once and kept; filled from git history, or today for a component git can't date yet.
    if not check_only and any(not c.get("first_added") for c in merged_components):
        dates = _first_added_by_id()
        now = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
        for c in merged_components:
            if not c.get("first_added"):
                c["first_added"] = _to_utc(dates.get(c["id"])) or now

    merged_components.sort(key=lambda c: c["id"])
    manifest["components"] = merged_components
    manifest["total"] = len(merged_components)

    field_index = build_field_index(on_disk_dirs)
    index_stale = True
    if FIELD_INDEX_PATH.exists():
        try:
            index_stale = json.loads(FIELD_INDEX_PATH.read_text(encoding="utf-8")) != field_index
        except ValueError:
            pass

    if check_only:
        print(f"On disk: {len(on_disk_ids)} components. Manifest: {len(existing_by_id)}.")
        if index_stale:
            print("field_index.json is out of date (run generate_manifest.py).")
        if new_ids:
            print(f"Missing from manifest.json ({len(new_ids)}): {new_ids}")
        if stale_ids:
            print(f"Stale manifest.json entries, no longer on disk ({len(stale_ids)}): {stale_ids}")
        if updated_ids:
            print(f"Out of date (derivable fields changed) ({len(updated_ids)}): {updated_ids}")
        if not (new_ids or stale_ids or updated_ids or index_stale):
            print("manifest.json is in sync.")
            return 0
        return 1

    manifest["last_updated"] = date.today().isoformat()
    # ASCII-escaped with LF endings, matching the committed file, so a refresh only diffs real changes.
    with open(MANIFEST_PATH, "w", encoding="utf-8", newline="\n") as f:
        json.dump(manifest, f, indent=2, ensure_ascii=True)
        f.write("\n")

    with open(FIELD_INDEX_PATH, "w", encoding="utf-8", newline="\n") as f:
        json.dump(field_index, f, separators=(",", ":"), ensure_ascii=False)
        f.write("\n")

    sys.path.insert(0, str(REPO_ROOT / "tools"))
    import settings_history
    history = settings_history.brought_up_to_date()
    with open(settings_history.PATH, "w", encoding="utf-8", newline="\n") as f:
        f.write(history)

    print(f"Synced manifest.json: {len(merged_components)} components.")
    if new_ids:
        print(f"  + {len(new_ids)} new (missing icon/agent_hints/validation -- enrich by hand): {new_ids}")
    if updated_ids:
        print(f"  ~ {len(updated_ids)} updated (name/category/description/tags/deps/urls refreshed): {updated_ids}")
    if stale_ids:
        print(f"  ! {len(stale_ids)} stale entries kept as-is, not deleted (no longer on disk): {stale_ids}")
    return 0


_ACRONYMS = {"mcp": "MCP", "api": "API", "aws": "AWS", "gcp": "GCP", "llm": "LLM", "pdf": "PDF", "html": "HTML",
             "csv": "CSV", "sql": "SQL", "ai": "AI", "url": "URL", "sms": "SMS", "kb": "KB", "rss": "RSS", "s3": "S3"}


def _display_name(component_id: str) -> str:
    """Fallback when schema.json has no "name": 'context7_mcp_server' -> 'Context7 MCP Server'."""
    return " ".join(_ACRONYMS.get(w, w[:1].upper() + w[1:]) for w in component_id.split("_") if w)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Report only, exit 1 if out of sync.")
    parser.add_argument("--check-availability", action="store_true",
                        help="Also re-derive unavailable_reason from the packages importable in THIS "
                             "environment (run it where every component's requirements are installed). "
                             "Without it, existing unavailable_reason values are kept as they are.")
    args = parser.parse_args()
    return sync(check_only=args.check, check_availability=args.check_availability)


if __name__ == "__main__":
    sys.exit(main())
