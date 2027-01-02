"""AssetJobComponent.

Creates a job over the configured asset and/or asset check selection so it shows up as a discrete unit in the Dagster UI's Jobs tab. Useful when you want a one-button 'run this subset' experience without committing to a schedule.
"""
import contextlib
import os
from typing import Dict, List, Optional

import dagster as dg
from dagster import (
    AssetCheckKey,
    AssetKey,
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    ScheduleDefinition,
    define_asset_job,
)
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


@contextlib.contextmanager
def _in_dbt_project_dir(project):
    """Evaluate dbt selections relative to the dbt project directory.

    dbt resolves `path:` selectors (and bare path terms such as `models/staging`) against its
    `project_root` context variable, falling back to the current working directory. The Dagster
    process's cwd is the Dagster project, and older dagster-dbt (0.28.x) never sets that
    variable, so such selections silently matched nothing. Set it here (no process-wide state);
    with a dbt-core that has no such variable, chdir to the project dir and restore the cwd after."""
    project_dir = getattr(project, "project_dir", None) if project is not None else None
    if not project_dir or not os.path.isdir(str(project_dir)):
        yield
        return
    try:
        from dbt_common.events.contextvars import task_contextvars
    except ImportError:
        task_contextvars = None
    if task_contextvars is not None:
        with task_contextvars(project_root=str(project_dir)):
            yield
        return
    previous = os.getcwd()
    os.chdir(str(project_dir))
    try:
        yield
    finally:
        os.chdir(previous)


def _dbt_lazy_selection(spec: Dict[str, Any], job_name: str):
    """An AssetSelection that runs a dbt selection when the job resolves (definitions load),
    against every @dbt_assets definition in the asset graph (optionally one dbt project)."""
    from dagster._record import record  # same base dagster-dbt's DbtManifestAssetSelection uses

    @record
    class DbtLazyAssetSelection(AssetSelection):
        select: str
        exclude: str
        selector: str
        project_name: str
        job: str

        def _resolved(self, asset_graph):
            from dagster_dbt.asset_utils import get_asset_check_key_for_test, get_manifest_and_translator_from_dbt_assets
            from dagster_dbt import build_dbt_asset_selection
            from dagster_dbt.utils import select_unique_ids

            assets_defs = {}
            for node in getattr(asset_graph, "asset_nodes", []):
                ad = getattr(node, "assets_def", None)
                if ad is not None:
                    assets_defs.setdefault(id(ad), ad)
            assets_defs = list(assets_defs.values())
            if not assets_defs and not hasattr(asset_graph, "asset_nodes"):
                raise ValueError(f"asset_job {self.job!r}: dbt_selection needs the code location's own asset graph.")
            keys, checks, matched = set(), set(), []
            for ad in assets_defs:
                try:
                    manifest, translator, project = get_manifest_and_translator_from_dbt_assets([ad])
                except Exception:
                    continue  # not a dbt assets definition
                name = (manifest.get("metadata") or {}).get("project_name")
                if self.project_name and name != self.project_name:
                    continue
                matched.append(name or ad.node_def.name)
                with _in_dbt_project_dir(project):
                    sel = build_dbt_asset_selection(
                        [ad], dbt_select=self.select or "fqn:*", dbt_exclude=self.exclude, dbt_selector=self.selector
                    )
                    keys |= set(sel.resolve(asset_graph, allow_missing=True))
                    ad_checks = set(sel.resolve_checks(asset_graph, allow_missing=True))
                    excluded = set()
                    if self.exclude:
                        excluded = set(select_unique_ids(select=self.exclude, exclude="", selector="",
                                                         manifest_json=manifest, project=project))
                if self.exclude:
                    # dbt's indirect exclusion: drop a test when any of its parents is excluded.
                    for uid, node in (manifest.get("nodes") or {}).items():
                        if node.get("resource_type") != "test":
                            continue
                        if excluded & set((node.get("depends_on") or {}).get("nodes") or []):
                            ck = get_asset_check_key_for_test(manifest, translator, test_unique_id=uid, project=project)
                            if ck:
                                ad_checks.discard(ck)
                checks |= ad_checks
            if not matched:
                which = f" for dbt project {self.project_name!r}" if self.project_name else ""
                raise ValueError(f"asset_job {self.job!r}: dbt_selection found no dbt assets{which} in this code location.")
            return keys, checks

        def resolve_inner(self, asset_graph, allow_missing=False):
            return self._resolved(asset_graph)[0]

        def resolve_checks_inner(self, asset_graph, allow_missing=False):
            return self._resolved(asset_graph)[1]

    try:
        import dagster_dbt  # noqa: F401
    except ImportError as e:
        raise ValueError(f"asset_job {job_name!r}: dbt_selection requires dagster-dbt (pip install dagster-dbt).") from e
    return DbtLazyAssetSelection(
        select=str(spec.get("select") or ""),
        exclude=str(spec.get("exclude") or ""),
        selector=str(spec.get("selector") or ""),
        project_name=str(spec.get("project") or ""),
        job=job_name,
    )


class AssetJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Define a named Dagster job from a set of asset keys and/or asset check keys (without scheduling it)."""

    job_name: str = Field(description="Unique job name shown in the Jobs tab.")
    asset_keys: Optional[List[str]] = Field(
        default=None,
        description="Slash-separated asset keys included in the job. Set this, asset_check_keys, or both.",
    )
    asset_check_keys: Optional[List[str]] = Field(
        default=None,
        description=(
            "Asset check keys included in the job, as '<asset_key>:<check_name>' "
            "(asset key segments slash-separated, e.g. 'marts/orders:row_count_check'). "
            "Runs just the check -- via Dagster's real AssetSelection.checks(...), "
            "confirmed to execute with zero re-materialization of the parent asset "
            "-- for a one-button 'just re-run this check' job. Combine with "
            "asset_keys to also materialize assets in the same job."
        ),
    )
    asset_selection: Optional[str] = Field(
        default=None,
        description=(
            "Which assets the job runs, in Dagster's selection language, instead of a fixed list of keys: "
            "'group:\"sales\"' for a whole group, '+key:\"orders\"' for an asset and everything before it. "
            "An asset added to the group later joins the job. Combines (union) with asset_keys."
        ),
    )
    description: Optional[str] = Field(default=None, description="Description shown in the UI.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Tags applied to runs of this job.")
    tags_from_env: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Run tags whose VALUES come from environment variables, as {tag_name: ENV_VAR_NAME}: "
            "read from the deployment's environment when the code location loads, so one YAML "
            "gives each Dagster deployment its own value and the value is never written into "
            "YAML. An unset variable leaves its tag off (with a warning). Tags are visible in "
            "the UI: never name a variable that holds a secret. Overrides `tags` on a clash."
        ),
    )
    asset_checks: str = Field(
        default="all",
        description=(
            "'all' (default, today's behaviour): the job also runs every asset check defined "
            "on the selected assets. 'listed': it runs the selected assets WITHOUT their "
            "checks (AssetSelection.assets(...).without_checks()) plus exactly the checks in "
            "asset_check_keys -- e.g. to leave out a test whose other parent is excluded "
            "from the job."
        ),
    )

    dbt_selection: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "A dbt selection resolved when definitions load, against the manifest of the dbt "
            "assets in this code location (e.g. a DbtProjectComponent), instead of a fixed list "
            "of keys: {select: 'tag:finance', exclude: 'tag:weekly', selector: <yaml selector "
            "name>, project: <dbt project name, when the location has several>}. A model that "
            "later gets the tag joins the job without editing YAML. Selected dbt tests come in "
            "as asset checks, with dbt's indirect exclusion enforced: a test with an excluded "
            "parent is left out (some dagster-dbt versions keep it). Requires dagster-dbt; fails at "
            "load if no dbt assets match. Combines (union) with asset_keys / asset_check_keys."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))

    @model_validator(mode="after")
    def _validate_dbt_selection(self):
        sel = self.dbt_selection
        if sel is None:
            return self
        unknown = set(sel) - {"select", "exclude", "selector", "project"}
        if unknown:
            raise ValueError(f"dbt_selection: unknown keys {sorted(unknown)}; use select / exclude / selector / project.")
        if not any(str(sel.get(k) or "").strip() for k in ("select", "selector")):
            raise ValueError("dbt_selection: set select (a dbt selection string) or selector (a YAML selector name).")
        return self

    @model_validator(mode="after")
    def _validate_asset_checks(self):
        if self.asset_checks not in ("all", "listed"):
            raise ValueError(f"asset_checks must be 'all' or 'listed'; got {self.asset_checks!r}.")
        for tag, var in (self.tags_from_env or {}).items():
            if not str(var).strip():
                raise ValueError(f"tags_from_env[{tag!r}]: name an environment variable.")
        return self

    def _resolved_tags(self) -> Dict[str, str]:
        """`tags` plus tags_from_env values read from the environment now (load time)."""
        import logging
        import os

        out: Dict[str, Any] = dict(self.tags) if isinstance(self.tags, dict) else {}
        for tag, var in (self.tags_from_env or {}).items():
            value = os.environ.get(str(var).strip())
            if value is None:
                logging.getLogger(__name__).warning(
                    f"asset_job {self.job_name!r}: tags_from_env[{tag!r}] -- environment variable "
                    f"{var!r} is not set; the tag is left off."
                )
                continue
            out[tag] = value
        return out

    @classmethod
    def get_form_config(cls):
        """UI-editable via the Dagster / Dagster+ Components tab
        (dagster>=1.13.8 + `flagComponentInstanceUI`)."""
        from dagster.components.resolved.form_config import ComponentFormConfig

        return ComponentFormConfig(label="Asset Job", editable=True)

    @staticmethod
    def _parse_check_key(raw: str) -> AssetCheckKey:
        """Parse '<asset_key>:<check_name>' (asset key segments slash-separated)
        into a real AssetCheckKey. Splits on the LAST colon so a check name
        can't accidentally swallow part of the asset key."""
        asset_part, sep, check_name = raw.rpartition(":")
        if not sep or not asset_part or not check_name:
            raise ValueError(
                f"asset_check_keys entry {raw!r} must be '<asset_key>:<check_name>', "
                f"e.g. 'marts/orders:row_count_check'."
            )
        return AssetCheckKey(AssetKey.from_user_string(asset_part), check_name)

    def build_defs(self, context: dg.ComponentLoadContext) -> Definitions:
        _self = self
        targets = [AssetKey.from_user_string(k) for k in (self.asset_keys or [])]
        selection = AssetSelection.assets(*targets) if targets else None
        if (self.asset_selection or "").strip():
            by_text = AssetSelection.from_string(self.asset_selection.strip())
            selection = by_text if selection is None else selection | by_text
        if selection is not None and self.asset_checks == "listed":
            selection = selection.without_checks()
        if self.dbt_selection:
            dbt_sel = _dbt_lazy_selection(self.dbt_selection, self.job_name)
            selection = dbt_sel if selection is None else selection | dbt_sel
        if self.asset_check_keys:
            check_keys = [self._parse_check_key(k) for k in self.asset_check_keys]
            check_selection = AssetSelection.checks(*check_keys)
            selection = check_selection if selection is None else selection | check_selection
        if selection is None:
            raise ValueError("Set at least one of asset_keys or asset_check_keys (or asset_selection, or dbt_selection).")
        job = define_asset_job(
            name=self.job_name,
            selection=selection,
            description=self.description,
            tags=self._resolved_tags() if (self.tags_from_env or isinstance(self.tags, dict)) else (self.tags or {}),
        )
        return Definitions(jobs=[job])

