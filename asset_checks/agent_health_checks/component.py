"""AgentHealthChecksComponent -- asset checks that say when an agent gets expensive or its answers get worse.

Attaches up to three checks to a result of an agentic_pipeline that is already in the project:

- ``usual_cost`` fails when the agent's last runs cost clearly more than the ones before them.
- ``good_ratings`` fails when too few of its last ratings are good.
- ``backup_not_needed`` fails when one of its ``fallback_models`` had to answer in the last run. The work was done, but an account
  needs a top-up or a new key. This one also goes on a data_enricher, image_captioner or image_llm_extractor.

They only read what Dagster already has: the ``agentic_*`` metadata each run leaves on the agent's assets, and the
``context_receipts/recent_ratings`` that the usage sensor of a context_receipt_store puts there. No model is asked, nothing else is
stored, and it works the same on Dagster+. The checks run together with the agent, after it.
"""
from statistics import median
from typing import Any, Dict, List, Literal, Optional, Tuple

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


COST, TOKENS = "agentic_cost_usd", "agentic_tokens"
RATINGS = "context_receipts/recent_ratings"


def _number(metadata: Any, label: str) -> Optional[float]:
    value = getattr((metadata or {}).get(label), "value", None)
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def runs_of(instance: Any, keys: List[dg.AssetKey], limit: int) -> List[Dict[str, Any]]:
    """What each run of the agent used, newest first: {run_id, at, cost, tokens}. `cost` is None when a call in it had no known price."""
    runs: Dict[str, Dict[str, Any]] = {}
    for key in keys:
        for record in instance.fetch_materializations(key, limit=limit).records:
            said = record.asset_materialization.metadata if record.asset_materialization else {}
            # The totals of a run are on one of its assets only.
            if (tokens := _number(said, TOKENS)) is None or (cost := _number(said, COST)) is None:
                continue
            runs[record.run_id] = {"run_id": record.run_id, "at": record.timestamp, "tokens": tokens,
                                   "cost": None if _number(said, "agentic_unknown_cost_calls") else cost}
    return sorted(runs.values(), key=lambda r: r["at"], reverse=True)[:limit]


def judge_cost(runs: List[Dict[str, Any]], recent: int, times: float, min_usual: int, min_usd: float) -> Tuple[bool, Dict[str, Any]]:
    """(fine, metadata). The middle one of the last runs against the middle one of those before, so that a single odd run says nothing."""
    now, before = runs[:recent], runs[recent:]
    if len(now) < recent or len(before) < min_usual:
        return True, {"summary": f"Not enough runs to compare yet: {len(runs)} of {recent + min_usual}."}
    # A plan has no price per run, and some models have no known one. Then what the model read and wrote says it.
    priced = all(r["cost"] is not None for r in runs) and median([r["cost"] for r in before]) > 0
    what = "cost" if priced else "tokens"
    last, usual = median([r[what] for r in now]), median([r[what] for r in before])
    show = (lambda v: f"${v:.4f}") if priced else (lambda v: f"{v:,.0f} tokens")
    more = last / usual if usual else 1.0
    fine = more <= times or (priced and last - usual < min_usd)
    return fine, {
        "summary": f"Its last {recent} runs took {show(last)} each, {more:.1f} times the usual {show(usual)}." if not fine
        else f"Its last {recent} runs took {show(last)} each. Usual is {show(usual)}.",
        "recent": last, "usual": usual, "times_usual": round(more, 2), "allowed_times_usual": times, "measured_in": "usd" if priced else "tokens"}


def ratings_of(instance: Any, keys: List[dg.AssetKey]) -> List[Dict[str, Any]]:
    """The last ratings of the agent's answers, newest first. One person's newer rating of an answer replaces the older one."""
    kept: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for key in keys:
        for record in instance.fetch_observations(key, limit=20).records:
            said = getattr((record.asset_observation.metadata if record.asset_observation else {}).get(RATINGS), "value", None)
            if isinstance(said, dict):  # the newest observation that has them has them all
                for r in said.get("ratings") or []:
                    if isinstance(r, dict) and isinstance(r.get("value"), (int, float)) and r["value"] != 0:
                        who = (str(r.get("receipt_id")), str(r.get("outcome_ref")))
                        if who not in kept or str(r.get("occurred_at")) > str(kept[who].get("occurred_at")):
                            kept[who] = r
                break
    return sorted(kept.values(), key=lambda r: str(r.get("occurred_at")), reverse=True)


def judge_ratings(ratings: List[Dict[str, Any]], recent: int, share: float, min_ratings: int) -> Tuple[bool, Dict[str, Any]]:
    last = ratings[:recent]
    if len(last) < min_ratings:
        return True, {"summary": f"Not enough ratings to judge yet: {len(last)} of {min_ratings}."}
    good = sum(r["value"] > 0 for r in last)
    return good / len(last) >= share, {"summary": f"Good ratings: {good} of its last {len(last)}.", "good": good, "rated": len(last), "wanted_share": share}


def judge_backup(instance: Any, keys: List[dg.AssetKey]) -> Tuple[bool, Dict[str, Any]]:
    """Whether the last run did without a backup model."""
    last = [r[0] for key in keys if (r := instance.fetch_materializations(key, limit=1).records)]
    newest = max((r.timestamp for r in last), default=0)
    run = next((r.run_id for r in last if r.timestamp == newest), None)
    said = [r.asset_materialization.metadata for r in last if r.run_id == run and r.asset_materialization]
    counts = [n for m in said if (n := _number(m, "backup_model/answers")) is not None]
    if not counts:
        return True, {"summary": "No backup model is set, or it hasn't run yet."}
    if not max(counts):
        return True, {"summary": "The model answered by itself.", "answers_by_a_backup": 0}
    why = next((str(m["backup_model/why"].value) for m in said if "backup_model/why" in m), "")
    return False, {"summary": f"A backup model had to step in. {why}", "answers_by_a_backup": int(max(counts))}


class AgentHealthChecksComponent(dg.Component, dg.Model, dg.Resolvable):
    """Asset checks on an agent: one fails when its last runs cost clearly more than usual, one when too few of its last ratings are good, and one when a backup model had to answer."""

    asset_key: str = Field(description="The agent's result the checks go on, e.g. 'inbox_answer'. Pick one that every run of the agent makes.")
    result_keys: Optional[List[str]] = Field(default=None, description="All results of the agent. Dagster has a run's cost on one of them, and ratings on the one that was rated. Default: only asset_key.")
    check_cost: bool = Field(default=True, description="Add the check usual_cost.")
    max_times_usual: float = Field(default=2.0, gt=1, description="usual_cost fails when the last runs cost more than this many times the usual. 2 means twice as much.")
    min_increase_usd: float = Field(default=0.01, ge=0, description="usual_cost ignores a smaller increase per run than this, in US dollars.")
    recent_runs: int = Field(default=3, ge=1, le=50, description="How many of the last runs usual_cost looks at.")
    usual_runs: int = Field(default=20, ge=1, le=200, description="How many runs before those say what is usual.")
    min_usual_runs: int = Field(default=5, ge=1, le=200, description="usual_cost passes until there are this many runs to compare with.")
    check_ratings: bool = Field(default=True, description="Add the check good_ratings. Needs a context_receipt_store with its usage sensor on, which puts the ratings on the agent's assets.")
    min_good_share: float = Field(default=0.7, ge=0, le=1, description="good_ratings fails when a smaller share of the last ratings is good. 0.7 means 7 of 10.")
    recent_ratings: int = Field(default=10, ge=1, le=100, description="How many of the last ratings good_ratings looks at.")
    min_ratings: int = Field(default=5, ge=1, le=100, description="good_ratings passes until there are this many ratings.")
    check_backup: bool = Field(default=False, description="Add the check backup_not_needed: it fails when one of the fallback_models had to answer in the last run, because the model's account is out of credits, its key is refused, or it can't be reached.")
    severity: Literal["error", "warn"] = Field(default="error", description="How serious a failed check is. The run itself succeeds either way.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data: Any) -> Any:
        return coerce_field_shapes(data, lists=("result_keys",))

    @model_validator(mode="after")
    def _makes_sense(self) -> "AgentHealthChecksComponent":
        if not (self.check_cost or self.check_ratings or self.check_backup):
            raise ValueError("Set check_cost, check_ratings or check_backup: with all off there is nothing to check.")
        if self.min_usual_runs > self.usual_runs:
            raise ValueError("min_usual_runs can't be more than usual_runs.")
        if self.min_ratings > self.recent_ratings:
            raise ValueError("min_ratings can't be more than recent_ratings.")
        return self

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        key = dg.AssetKey.from_user_string(self.asset_key)
        keys = list(dict.fromkeys([key, *(dg.AssetKey.from_user_string(k) for k in self.result_keys or [])]))
        severity = dg.AssetCheckSeverity.WARN if self.severity == "warn" else dg.AssetCheckSeverity.ERROR
        checks = []
        if self.check_cost:
            @dg.asset_check(asset=key, name="usual_cost", description=f"Its last {self.recent_runs} runs cost no more than {self.max_times_usual:g} times the usual.")
            def usual_cost(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
                runs = runs_of(context.instance, keys, self.recent_runs + self.usual_runs)
                fine, said = judge_cost(runs, self.recent_runs, self.max_times_usual, self.min_usual_runs, self.min_increase_usd)
                return dg.AssetCheckResult(passed=fine, severity=severity, description=said["summary"], metadata=said)
            checks.append(usual_cost)
        if self.check_ratings:
            @dg.asset_check(asset=key, name="good_ratings", description=f"At least {self.min_good_share:.0%} of its last {self.recent_ratings} ratings are good.")
            def good_ratings(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
                fine, said = judge_ratings(ratings_of(context.instance, keys), self.recent_ratings, self.min_good_share, self.min_ratings)
                return dg.AssetCheckResult(passed=fine, severity=severity, description=said["summary"], metadata=said)
            checks.append(good_ratings)
        if self.check_backup:
            @dg.asset_check(asset=key, name="backup_not_needed", description="In its last run, no backup model had to answer.")
            def backup_not_needed(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
                fine, said = judge_backup(context.instance, keys)
                return dg.AssetCheckResult(passed=fine, severity=severity, description=said["summary"], metadata=said)
            checks.append(backup_not_needed)
        return dg.Definitions(asset_checks=checks)
