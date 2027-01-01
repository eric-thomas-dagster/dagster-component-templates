#!/usr/bin/env python3
"""Regenerate dagster_community_components/library_snapshot.json -- a precomputed, per-component
snapshot of exactly the data Dagster's own component-discovery walk needs (get_model_cls().model_json_schema(),
get_spec(), __doc__, __module__), so the lazy stub mechanism in dagster_community_components/__init__.py can
answer the discovery walk WITHOUT importing the real module.

Why this exists: Dagster builds a "library JSON" snapshot of every registered component type on every
defs load (dagster.components.core.snapshot.get_package_entry_snap, called once per dir(pkg) entry). It calls
obj.get_model_cls().model_json_schema(), obj.get_spec(), and reads obj.__doc__/obj.__module__. Our lazy stubs
already avoid importing the real module for isinstance/issubclass/hasattr checks, but get_model_cls()/get_spec()
used to unconditionally delegate to the real class -- forcing a real import of ALL ~1,600 components on every
single defs load, regardless of which few a project's defs.yaml files actually reference (measured: 9.3s / 3,102
modules imported vs. 2.5s / 55 modules with the registry skipped entirely). This file lets the stub answer the
walk from precomputed data instead, closing that gap without giving up the add-component picker.

This script imports the REAL component modules (that's fine -- it's a one-off, run-at-release-time cost, not a
per-run one) and calls the REAL Component classmethods directly, so the precomputed data is byte-for-byte what a
real import would have produced, never a hand/schema.json-derived approximation.

Usage:
    python3 tools/gen_library_snapshot.py          # check only, exit 1 if the file is stale
    python3 tools/gen_library_snapshot.py --fix    # regenerate the file in place

The committed file must be generated with the `tests` workflow's exact packages
(.github/actions/install-test-deps); a local --fix usually imports a different set of components. Refresh it
from CI instead: commit the `library-snapshot` artifact a failed `tests` run uploads, or run the
`regen library snapshot` workflow on your branch (.github/workflows/regen-library-snapshot.yml).
"""

import argparse
import ast
import importlib.util
import json
import re
import sys
import types
import warnings
from pathlib import Path
from typing import Any

_OBJECT_ADDRESS_RE = re.compile(r" at 0x[0-9a-fA-F]+>")
# Python < 3.11 prints `typing.Annotated[...]` in an auto-generated signature docstring, 3.11+ prints
# `Annotated[...]`; CI runs 3.10 and 3.12 against the same file, so use the newer spelling.
_TYPING_ANNOTATED_RE = re.compile(r"\btyping\.Annotated\[")

REPO_ROOT = Path(__file__).resolve().parent.parent
PKG_INIT = REPO_ROOT / "dagster_community_components" / "__init__.py"
OUT_PATH = REPO_ROOT / "dagster_community_components" / "library_snapshot.json"


def _load_init_module():
    """Load dagster_community_components/__init__.py by path (not `import
    dagster_community_components`), so we read _CLASS_PATHS without running any of its own
    lazy-stub machinery -- we build our own, simpler loader below instead, since the real
    __init__.py's _load_real_class assumes an installed-wheel layout (assets/ nested under
    dagster_community_components/) that a dev checkout doesn't have."""
    spec = importlib.util.spec_from_file_location("dcc_init_for_snapshot_gen", PKG_INIT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _mod_name_for(rel: str) -> str:
    rel_no_ext = rel[:-3] if rel.endswith(".py") else rel
    return "dagster_community_components." + rel_no_ext.replace("/", ".")


def _ensure_namespace_packages(mod_name: str) -> None:
    """Pre-register every parent package segment of `mod_name` as an empty namespace package in
    sys.modules, so `spec_from_file_location(mod_name, path)` + exec_module succeeds even though
    this dev checkout has no real `dagster_community_components/<segment>/...` directory tree (that
    nesting only exists in the built wheel, via hatchling's force-include). Mirrors the exact
    technique tests/test_lazy_stub_load.py already uses for the same reason."""
    parts = mod_name.split(".")
    for i in range(1, len(parts)):
        dotted = ".".join(parts[:i])
        if dotted not in sys.modules:
            pkg = types.ModuleType(dotted)
            pkg.__path__ = []
            sys.modules[dotted] = pkg


def _docstring_via_ast(path: Path, class_name: str) -> str | None:
    """Best-effort docstring extraction without executing the file -- used only when a real
    import fails (missing optional dependency), so a stale/absent snapshot entry still carries a
    reasonable description for the add-component picker."""
    try:
        tree = ast.parse(path.read_text(encoding="utf-8", errors="ignore"))
    except Exception:  # noqa: BLE001 -- best-effort only
        return None
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef) and node.name == class_name:
            doc = ast.get_docstring(node)
            return doc
    return None


def _state_backed(path: Path, class_name: str, cls: Any = None) -> bool:
    """Whether Dagster fetches state for it. Read from the file too, for a component whose packages aren't installed here."""
    try:
        from dagster.components.component.state_backed_component import StateBackedComponent

        if isinstance(cls, type) and issubclass(cls, StateBackedComponent):
            return True
        tree = ast.parse(path.read_text(encoding="utf-8", errors="ignore"))
    except Exception:  # noqa: BLE001 -- best-effort only
        return False
    bases = {n.name: [getattr(b, "id", getattr(b, "attr", "")) for b in n.bases] for n in ast.walk(tree) if isinstance(n, ast.ClassDef)}
    look = [class_name]
    for name in look:
        look.extend(b for b in bases.get(name, []) if b not in look)
    return "StateBackedComponent" in look


def _normalize_doc(doc: str | None) -> str | None:
    """Some auto-generated docstrings (default-repr'd dataclass-style signatures) embed a
    Python object's own memory address (e.g. a Resolver instance's default repr) -- different
    on every process/run, which would make this file "stale" against itself with zero actual
    code changes. Normalize it out so the drift test is deterministic."""
    if doc is None:
        return None
    return _TYPING_ANNOTATED_RE.sub("Annotated[", _OBJECT_ADDRESS_RE.sub(" at 0x...>", doc))


def _spec_to_dict(spec: Any) -> dict:
    return {
        "description": spec.description,
        "tags": list(spec.tags),
        "owners": list(spec.owners),
        "metadata": dict(spec.metadata),
        "produces": list(spec.produces),
    }


_DEFAULT_SPEC_DICT = {"description": None, "tags": [], "owners": [], "metadata": {}, "produces": []}


def build_snapshot(class_paths: dict[str, str]) -> dict[str, dict]:
    out: dict[str, dict] = {}
    n_ok, n_missing_deps, n_other_err, n_non_component = 0, 0, 0, 0
    for name in sorted(class_paths):
        rel = class_paths[name]
        path = REPO_ROOT / rel
        mod_name = _mod_name_for(rel)
        entry: dict[str, Any] = {"module": mod_name, "schema": None, "spec": dict(_DEFAULT_SPEC_DICT), "doc": None, "deps_missing": False}
        if not path.exists():
            entry["doc"] = None
            out[name] = entry
            n_other_err += 1
            continue
        if _state_backed(path, name):  # only written when true
            entry["state_backed"] = True
        _ensure_namespace_packages(mod_name)
        try:
            spec_obj = importlib.util.spec_from_file_location(mod_name, path)
            mod = importlib.util.module_from_spec(spec_obj)
            sys.modules[mod_name] = mod
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                spec_obj.loader.exec_module(mod)
        except ImportError as e:
            entry["deps_missing"] = True
            entry["doc"] = _docstring_via_ast(path, name)
            out[name] = entry
            n_missing_deps += 1
            continue
        except Exception as e:  # noqa: BLE001 -- one bad component must not abort the whole run
            entry["doc"] = _docstring_via_ast(path, name)
            entry["error"] = f"{type(e).__name__}: {e}"[:300]
            out[name] = entry
            n_other_err += 1
            continue

        cls = getattr(mod, name, None)
        if cls is None:
            entry["doc"] = _docstring_via_ast(path, name)
            out[name] = entry
            n_other_err += 1
            continue

        entry["doc"] = _normalize_doc(cls.__doc__)
        if _state_backed(path, name, cls):
            entry["state_backed"] = True
        get_model_cls = getattr(cls, "get_model_cls", None)
        if callable(get_model_cls):
            try:
                model_cls = get_model_cls()
                entry["schema"] = model_cls.model_json_schema() if model_cls else None
            except Exception as e:  # noqa: BLE001 -- not every _CLASS_PATHS entry is a real Component
                entry["schema"] = None
        else:
            n_non_component += 1

        get_spec = getattr(cls, "get_spec", None)
        if callable(get_spec):
            try:
                entry["spec"] = _spec_to_dict(get_spec())
            except Exception:  # noqa: BLE001
                pass

        out[name] = entry
        n_ok += 1

    print(
        f"gen_library_snapshot: {n_ok} ok, {n_missing_deps} missing-deps, "
        f"{n_other_err} other-errors, {n_non_component} non-Component entries "
        f"(of {len(class_paths)} total)",
        file=sys.stderr,
    )
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fix", action="store_true", help="write the regenerated file in place")
    args = parser.parse_args()

    init_mod = _load_init_module()
    fresh = build_snapshot(init_mod._CLASS_PATHS)
    fresh_text = json.dumps(fresh, indent=2, sort_keys=True) + "\n"

    if args.fix:
        OUT_PATH.write_text(fresh_text, encoding="utf-8")
        print(f"Wrote {OUT_PATH} ({len(fresh)} entries).")
        return

    current_text = OUT_PATH.read_text(encoding="utf-8") if OUT_PATH.exists() else ""
    if current_text != fresh_text:
        print(
            f"{OUT_PATH} is stale vs. the live component registry -- run: "
            "python3 tools/gen_library_snapshot.py --fix",
            file=sys.stderr,
        )
        sys.exit(1)
    print("library_snapshot.json is up to date.")


if __name__ == "__main__":
    main()
