"""UvScriptAssetComponent -- DEPRECATED: use `pipes_python_asset` with `mode: uv`.

Kept so existing defs.yaml files keep loading. `build_defs` warns (DeprecationWarning) and builds
the asset with `PipesPythonAssetComponent` (assets/infrastructure/pipes_python_asset, loaded from
the sibling file) with `mode: uv` and `value_from_custom_message: true`; every other field keeps its
name (asset_name, script_path, requirements, python_version, index_urls, extras,
upstream_asset_keys, args, env_vars, cwd, uv_executable, deps, group_name, description, owners,
asset_tags, kinds).

Each run is `uv run --no-project --isolated --with dagster-pipes [--with <requirement> ...]
[--python <version>] [--index-url <first> --extra-index-url <rest> ...] python <script_path> [<args>]`
launched through Dagster Pipes. `context.extras` holds `extras` plus `inputs` (one entry per
upstream asset key); reported metadata becomes the asset's metadata and the last custom message
its value.
"""
import os
import warnings
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field, model_validator


def _pipes_python_module():
    """assets/infrastructure/pipes_python_asset/component.py, the component this one delegates to.
    Loaded from the sibling file (so the two always match), else from the installed package."""
    import importlib
    import importlib.util
    import pathlib
    import sys

    name = "_dagster_community_pipes_python_for_uv_script"
    cached = sys.modules.get(name)
    if cached is not None:
        return cached
    path = pathlib.Path(__file__).resolve().parents[1] / "pipes_python_asset" / "component.py"
    if path.is_file():
        spec = importlib.util.spec_from_file_location(name, path)
        mod = importlib.util.module_from_spec(spec)
        sys.modules[name] = mod
        try:
            spec.loader.exec_module(mod)
        except BaseException:
            sys.modules.pop(name, None)
            raise
        return mod
    try:
        return importlib.import_module("dagster_community_components.assets.infrastructure.pipes_python_asset.component")
    except ImportError as exc:
        raise ImportError(
            "uv_script_asset uses assets/infrastructure/pipes_python_asset/component.py from Eric's component library at the same relative path "
            "(the library's folder layout) -- or pip install dagster-community-components."
        ) from exc


def build_uv_command(
    script_path: str,
    requirements: Optional[List[str]] = None,
    python_version: Optional[str] = None,
    index_urls: Optional[List[str]] = None,
    args: Optional[List[str]] = None,
    uv_executable: str = "uv",
) -> List[str]:
    """The `uv run --no-project --isolated ...` command line (pipes_python_asset's build_uv_command)."""
    return _pipes_python_module().build_uv_command(script_path, requirements, python_version, index_urls, args, uv_executable)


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


class UvScriptAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Deprecated: use `pipes_python_asset` with `mode: uv`. Run a Python script through Dagster Pipes in a
    uv environment built at run time from `requirements`."""

    asset_name: str = Field(description="Dagster asset key emitted by this component.")
    script_path: str = Field(
        description="The Python script to run (absolute, relative to the working directory, or relative to this "
        "component's folder). It calls dagster_pipes.open_dagster_pipes(); see the README."
    )
    requirements: Optional[List[str]] = Field(
        default=None,
        description="Package specs installed into the run-time environment with `uv run --with`, e.g. "
        "['pandas==2.2.2', 'requests>=2.31']. dagster-pipes is always added.",
    )
    python_version: Optional[str] = Field(
        default=None,
        description="Python for the environment (`uv run --python`), e.g. '3.11'. uv downloads it if missing. "
        "Default: uv's choice (the first Python on PATH).",
    )
    index_urls: Optional[List[str]] = Field(
        default=None,
        description="Package indexes: the first becomes --index-url, the rest --extra-index-url (pip's "
        "index_urls convention). Put credentials in UV_INDEX_* env vars, not in the URL.",
    )
    extras: Optional[Dict[str, Any]] = Field(
        default=None,
        description="JSON passed to the script as Pipes extras (context.extras / context.get_extra(name)).",
    )
    upstream_asset_keys: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Upstream assets whose values are passed to the script in context.extras['inputs'], keyed by "
        "asset key ('a/b' style). A DataFrame is passed as a list of row dicts; other values as JSON.",
    )
    args: Optional[List[str]] = Field(default=None, description="Command-line arguments after the script path.")
    env_vars: Optional[Dict[str, str]] = Field(
        default=None,
        description="Extra environment variables for the script (merged over the process environment). Not for "
        "secrets in YAML: use Dagster env templating.",
    )
    cwd: Optional[str] = Field(default=None, description="Working directory for the script.")
    uv_executable: str = Field(default="uv", description="The uv executable (a name on PATH or a path).")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage only (no value passed).")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Additional key-value tags applied to the asset.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog (auto-includes 'python').")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners', 'deps'), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="multi", optional=True)

    @model_validator(mode="before")
    @classmethod
    def _coerce_lists(cls, data):
        if isinstance(data, dict):
            for key in ("requirements", "index_urls", "upstream_asset_keys", "args", "deps", "owners", "kinds"):
                if isinstance(data.get(key), str):
                    data = {**data, key: [data[key]]}
        return data

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="uv Script Asset", editable=True)

    def _script(self, context) -> str:
        path = self.script_path
        if not os.path.isabs(path) and not os.path.exists(path) and getattr(context, "path", None) is not None:
            candidate = os.path.join(str(context.path), path)
            if os.path.exists(candidate):
                return candidate
        return path

    def to_pipes_python_attributes(self, context=None) -> Dict[str, Any]:
        """The equivalent `pipes_python_asset` attributes."""
        script = self._script(context)
        attrs: Dict[str, Any] = {
            "asset_name": self.asset_name,
            "script_path": script,
            "mode": "uv",
            "value_from_custom_message": True,
            "requirements": self.requirements,
            "python_version": self.python_version,
            "index_urls": self.index_urls,
            "uv_executable": self.uv_executable,
            "extras": self.extras,
            "upstream_asset_keys": self.upstream_asset_keys,
            "args": self.args,
            "env_vars": self.env_vars,
            "cwd": self.cwd,
            "deps": self.deps,
            "group_name": self.group_name,
            "description": self.description or f"uv run {os.path.basename(script)} (Dagster Pipes)",
            "owners": self.owners,
            "asset_tags": self.asset_tags,
            "kinds": sorted(set(self.kinds or []) | {"python"}),
        }
        return {k: v for k, v in attrs.items() if v is not None or k == "group_name"}

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        warnings.warn(
            "uv_script_asset is deprecated: use pipes_python_asset (mode: uv, value_from_custom_message: true)",
            DeprecationWarning,
            stacklevel=2,
        )
        pipes = _pipes_python_module().PipesPythonAssetComponent(**self.to_pipes_python_attributes(context))
        return pipes.build_defs(context)
