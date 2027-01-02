"""AgenticPipelineComponent — one YAML, whole agentic pipeline.

Same "pipeline component" shape as `polars_pipeline`, `warehouse_pipeline`,
`pyspark_pipeline`, `snowpark_pipeline`, `ml_pipeline`: **one YAML file
declares the whole pipeline**, `steps:` list defines the DAG in reading order,
`outputs:` declares which step outputs become first-class Dagster assets and
where side text/JSON files get written.

Example (route → answer → critique → synthesize):

    type: dagster_community_components.AgenticPipelineComponent
    attributes:
      asset_name_prefix: research_bot
      source:
        kind: literal
        text: "Explain how a transformer attention head works, plus one concrete example."
      steps:
        - {id: routed,   op: route,
                         router: {model: gpt-5.4-mini, api_key_env_var: OPENAI_API_KEY},
                         specialists:
                           - {name: technical, description: "Deep technical CS / ML questions.",
                              model: gpt-4o, api_key_env_var: OPENAI_API_KEY,
                              system_prompt: "You are a senior ML engineer. Be precise."}
                           - {name: general,   description: "General knowledge.",
                              model: gpt-5.4-mini, api_key_env_var: OPENAI_API_KEY,
                              system_prompt: "You are a helpful assistant."}
                         fallback: general}
        - {id: critiqued, op: critique_loop, source: routed,
                          drafter: {model: gpt-4o, api_key_env_var: OPENAI_API_KEY,
                                    system_prompt: "You are a technical writer."},
                          critic:  {model: gpt-4o, api_key_env_var: OPENAI_API_KEY,
                                    system_prompt: "Critique for clarity + accuracy."},
                          iterations: 2}
        - {id: debated,   op: debate, source: critiqued,
                          proposers:
                            - {model: gpt-4o, api_key_env_var: OPENAI_API_KEY,
                               system_prompt: "Argue this is a great answer."}
                            - {model: gpt-4o, api_key_env_var: OPENAI_API_KEY,
                               system_prompt: "Argue this answer needs improvement."}
                          arbitrator: {model: gpt-4o, api_key_env_var: OPENAI_API_KEY,
                                       system_prompt: "Pick the stronger argument."}}
      outputs:
        assets: [routed, critiqued, debated]
        text_sinks:
          - {from: critiqued, path: /tmp/final_answer.txt}

Standardization — that's the point. Every agentic pipeline in the org uses
the same YAML shape, the same ops, the same output conventions.

Op coverage (v2 = 6):

- llm_call       — single LLM call; uses source step's text as user prompt
- route          — router picks best specialist; specialist answers
- debate         — N proposers → arbitrator picks winner
- critique_loop  — drafter → critic → drafter, N iterations
- synthesize     — merge multiple upstream step texts into one summary
- mcp_call       — direct MCP tool call (stdio / http / sse), no LLM;
                   turns "fetch grounding data" into a first-class asset with
                   lineage + metadata; string `tool_args` support `{text}`
                   substitution against source
- plan / best_of_n / cascade / verify / eval / decide / approve — reasoning and
                   governance ops (plan-and-replan, verifier-selected or voted
                   candidates, cheapest-model-first escalation, grounding check,
                   rubric eval, named-outcome decisions, human gate with a review
                   queue); any step also accepts `when:` and a narrowing `policy:`
- delegate       — dynamic sibling of `route`/`agent_call`: an LLM picks the
                   best-matching agent from a DISCOVERED pool (sibling
                   AgentCardComponent instances in this project, and/or an
                   external agent-card manifest) instead of a fixed inline
                   list, then invokes the pick over MCP or plain HTTP

State model:

Every step's output is a dict `{"text": str, ...op-specific fields}`. Steps
read text from a prior step via `source: <id>` (default = the pipeline's
original input, NOT "whatever step ran last" — dependency structure is
always declared, never implied by position in the list, so two steps that
don't reference each other are independent branches off the same input
regardless of the order they're written in or executed in). Use typed
`inputs: {name: {from: <id>}}` for multi-parent fan-in.
The `assets:` list picks which step outputs become first-class Dagster
assets; each is emitted as a dict with the full op output preserved.
"""
import json
import os
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

import dagster as dg
from pydantic import Field

# Current Claude models (Fable, Mythos, Opus 5.x / 4.7 / 4.8, Sonnet 5.x, Haiku 5.x) reject
# `thinking={type: enabled, budget_tokens}` with a 400; they think adaptively instead.
_CURRENT_CLAUDE = re.compile(r"claude-(fable|mythos|opus-5|sonnet-5|haiku-5|opus-4-[78])")


def _anthropic_thinking(model: str, thinking_budget: int) -> Dict[str, Any]:
    if _CURRENT_CLAUDE.search(str(model)):
        return {"type": "adaptive"}
    return {"type": "enabled", "budget_tokens": int(thinking_budget)}


# ── Ingestion ────────────────────────────────────────────────────────

import builtins as _builtins  # noqa: E402

# exception groups are built in from Python 3.11; on 3.10 anyio/mcp raise the `exceptiongroup` backport's class
_BaseExceptionGroup = getattr(_builtins, "BaseExceptionGroup", None)
if _BaseExceptionGroup is None:
    try:
        from exceptiongroup import BaseExceptionGroup as _BaseExceptionGroup
    except ImportError:  # nothing can be a group here; keep `except`/isinstance clauses valid
        class _BaseExceptionGroup(BaseException):  # type: ignore[no-redef]
            exceptions: tuple = ()



# BEGIN agent outcome ledger (inlined per component; keep copies identical -- see tests/test_agent_outcome_ledger_drift.py)
# A tool server (github_pr_tools/linear_ticket_tools) WRITES one JSON-lines entry per consequential
# action it takes, keyed by the Dagster run_id an agent component threads through MCP's out-of-band
# request _meta (see each agent component's own `meta={"dagster_run_id": ...}` call in session.call_tool).
# An agent's own companion outcome asset READS that run's entries and collapses them into four buckets:
# filed (a real write happened), would_file (practice mode -- would have, but didn't), refused (a
# guardrail declined it -- e.g. a duplicate, a protected path), decisions_for_you (flagged for a human,
# e.g. an APPROVE a risk rule refuses). Matched by run_id, not a wall-clock time window -- a window
# mixes concurrent runs together.
import json as _oal_json
import os as _oal_os
import threading as _oal_threading
from datetime import datetime as _oal_datetime, timezone as _oal_timezone

_OUTCOME_LEDGER_LOCK = _oal_threading.Lock()


def _outcome_ledger_file(ledger_path: str, run_id: str) -> str:
    return _oal_os.path.join(_oal_os.path.expanduser(ledger_path), f"{run_id}.jsonl")


def write_outcome_ledger_entry(ledger_path: Optional[str], run_id: Optional[str], entry: Dict[str, Any]) -> None:
    """No-op unless both ledger_path and run_id are set -- zero behavior change for a tool server that
    hasn't configured a ledger_path, and zero entries for a call made with no run_id behind it (e.g. a
    human using `claude mcp add` directly, outside any Dagster run)."""
    if not ledger_path or not run_id:
        return
    path = _outcome_ledger_file(ledger_path, run_id)
    record = dict(entry)
    record.setdefault("ts", _oal_datetime.now(_oal_timezone.utc).isoformat(timespec="seconds"))
    record.setdefault("run_id", run_id)
    with _OUTCOME_LEDGER_LOCK:
        _oal_os.makedirs(_oal_os.path.dirname(path), exist_ok=True)
        with open(path, "a", encoding="utf-8") as f:
            f.write(_oal_json.dumps(record, default=str) + "\n")


def read_outcome_ledger_entries(ledger_path: Optional[str], run_id: Optional[str]) -> List[Dict[str, Any]]:
    if not ledger_path or not run_id:
        return []
    path = _outcome_ledger_file(ledger_path, run_id)
    if not _oal_os.path.isfile(path):
        return []
    entries: List[Dict[str, Any]] = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                entries.append(_oal_json.loads(line))
            except ValueError:
                continue
    return entries


def _answer_decisions(answer: Any, marker: str) -> List[str]:
    """The lines under a trailing "<marker>:" heading in an agent's final answer (the LAST occurrence, any case),
    as plain strings. "none" / an empty section yields []. Capped at 10."""
    import re
    if not marker or not isinstance(answer, str):
        return []
    idx = answer.lower().rfind(marker.lower())
    if idx < 0:
        return []
    items = []
    for line in re.sub(r"^[\s:*_#]+", "", answer[idx + len(marker):]).splitlines():
        item = re.sub(r"^\s*(?:[-*\u2022]+|\d+[.)])\s*", "", line).strip()
        if re.search(r"\w", item) and item.strip(" .*_").lower() != "none":
            items.append(item)
    return items[:10]


def _answer_summary(answer: Any, marker: str, limit: int = 700) -> str:
    """The agent's final answer up to (not including) its "<marker>" section, trimmed to `limit` characters."""
    text = answer if isinstance(answer, str) else ""
    idx = text.lower().rfind(marker.lower()) if marker else -1
    if idx >= 0:
        text = text[:idx].rstrip("#*_:\t\n ")
    text = text.strip()
    return text[:limit] + ("\u2026" if len(text) > limit else "")


def summarize_outcome_ledger(entries: List[Dict[str, Any]], answer: Any = "",
                             decisions_marker: str = "decisions for you") -> Dict[str, Any]:
    """Collapse one run's ledger entries (+ the agent's final answer) into {status, filed, would_file, refused,
    decisions_for_you, summary}. status: needs_human (a decision_needed ledger entry) > filed (anything filed) >
    practice (only would_file entries: practice mode drafted, nothing was filed) > refused > nothing_new (no entries).
    decisions_for_you = decision_needed ledger entries (objects) then lines under the answer's `decisions_marker`
    section (strings); the answer's own decisions never change `status`."""
    filed, would_file, refused, decisions_for_you = [], [], [], []
    for e in entries:
        bucket = e.get("bucket")
        detail = {k: v for k, v in e.items() if k not in ("bucket", "run_id")}
        if bucket == "filed":
            filed.append(detail)
        elif bucket == "would_file":
            would_file.append(detail)
        elif bucket == "refused":
            refused.append(detail)
        elif bucket == "decision_needed":
            decisions_for_you.append(detail)
    if decisions_for_you:
        status = "needs_human"
    elif filed:
        status = "filed"
    elif would_file:
        status = "practice"
    elif refused:
        status = "refused"
    else:
        status = "nothing_new"
    return {
        "status": status, "filed": filed, "would_file": would_file,
        "refused": refused, "decisions_for_you": decisions_for_you + _answer_decisions(answer, decisions_marker),
        "summary": _answer_summary(answer, decisions_marker),
    }
# END agent outcome ledger


def _drafts_markdown(filed: List[Dict[str, Any]], would_file: List[Dict[str, Any]]) -> str:
    """The full text of what was filed, or what would have been filed in practice mode, as one
    markdown blob readable in the Dagster UI without digging through the run's own tool-call
    logs -- a readable outcome, not just counts."""
    parts = []
    for row in would_file:
        parts.append(f"## {row.get('title', '(untitled)')}\n\n_Practice mode, not filed ({row.get('component', '')})._\n\n{row.get('body', '')}")
    for row in filed:
        link = f" {row['url']}" if row.get("url") else ""
        parts.append(f"## {row.get('title', row.get('kind', 'filed'))}\n\n_Filed ({row.get('kind', '')}).{link}_\n\n{row.get('body', '')}")
    return "\n\n---\n\n".join(parts) or "Nothing was filed or drafted."


def _require_env(name: str, purpose: Optional[str] = None) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    from dagster import EnvVar

    _p = _pol()
    if _p is not None:
        _p.check_env(name)
    value = EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r}{f' (for {purpose})' if purpose else ''} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value



# ── Agent policy: guardrails at the component boundary ───────────────────────
#
# An optional `policy:` block limits what the pipeline will do ON THE AGENT'S BEHALF: which env vars it may
# read (and hand to MCP subprocesses), which paths it may read/write, which hosts it may call, which tools the
# model may use (and with what arguments), which components it may invoke, and how much it may spend. With no
# `policy:` every check below is a no-op, so existing pipelines behave exactly as before.
#
# This is enforcement at the component's boundary -- the pipeline refuses to do the thing -- not an OS sandbox.
# An MCP stdio server is a subprocess that runs with the worker's OS permissions; the policy decides which env
# vars it is given and which of its tools the model may call, not what the server code does once running. For
# hard isolation run the code location in a container.

import base64
import contextlib
import contextvars
import functools
import hashlib
import shutil
import threading
import uuid
import fnmatch
import logging
from types import SimpleNamespace
from urllib.parse import urlparse

_POLICY_SECTIONS = {
    "on_violation": None,
    "env": {"allow"},
    "filesystem": {"read", "write"},
    "network": {"allow_hosts"},
    "tools": {"allow", "deny", "max_calls_per_run", "arg_rules"},
    "components": {"allow"},
    "budget": {"max_cost_usd", "max_tokens", "max_llm_calls", "max_seconds",
               "max_cost_usd_per_day", "max_tokens_per_day", "max_cost_usd_per_partition", "max_cost_usd_per_month",
               "ledger", "breaker", "on_unknown_cost"},
}
# Cross-run caps: (budget key, ledger scope, usage field). They need `budget.ledger` (the durable record they are summed from).
_LEDGER_CAPS = (
    ("max_cost_usd_per_day", "day", "cost_usd"),
    ("max_tokens_per_day", "day", "tokens"),
    ("max_cost_usd_per_month", "month", "cost_usd"),
    ("max_cost_usd_per_partition", "partition", "cost_usd"),
)
_COST_CAP_KEYS = ("max_cost_usd", "max_cost_usd_per_day", "max_cost_usd_per_month", "max_cost_usd_per_partition")
_ARG_RULE_KEYS = {"tool", "arg", "under", "hosts", "allow_regex", "deny_regex"}
# What a stdio MCP subprocess always gets when `policy.env.allow` is set (so `npx`, `uvx`, etc. still run).
_SAFE_SUBPROCESS_ENV = (
    "PATH", "HOME", "USER", "LOGNAME", "SHELL", "TERM", "LANG", "LC_ALL", "TMPDIR", "TEMP", "TMP",
    "SYSTEMROOT", "COMSPEC", "PATHEXT",
)


class PolicyViolation(RuntimeError):
    """The pipeline tried to do something its `policy:` does not allow (and `on_violation` is `fail`)."""


class ApprovalRejected(RuntimeError):
    """An approve step was rejected (by a reviewer, or by on_timeout: reject | fail) and `on_reject: stop` ends the pipeline."""


def _validate_budget_extras(sub: str, v: Any, root: bool) -> None:
    where = f"policy.budget.{sub}"
    if sub in ("ledger", "breaker") and not root:
        raise ValueError(f"{where} is only valid in the pipeline-level policy (a step policy shares the pipeline's ledger)")
    if sub == "ledger":
        if not isinstance(v, dict) or not isinstance(v.get("dir"), str) or not v["dir"]:
            raise ValueError("policy.budget.ledger must be a mapping with a non-empty `dir` (local path or fsspec URL)")
        bad = set(v) - {"dir", "compact_after_days"}
        if bad:
            raise ValueError(f"unknown policy.budget.ledger key(s) {sorted(bad)}; valid: ['compact_after_days', 'dir']")
        c = v.get("compact_after_days")
        if c is not None and (not isinstance(c, (int, float)) or isinstance(c, bool) or c <= 0):
            raise ValueError("policy.budget.ledger.compact_after_days must be a number > 0")
    elif sub == "breaker":
        if not isinstance(v, dict):
            raise ValueError("policy.budget.breaker must be a mapping")
        bad = set(v) - {"trip_after_violations", "cool_down_minutes", "window_minutes"}
        if bad:
            raise ValueError(f"unknown policy.budget.breaker key(s) {sorted(bad)}")
        n = v.get("trip_after_violations")
        if not isinstance(n, int) or isinstance(n, bool) or n < 1:
            raise ValueError("policy.budget.breaker.trip_after_violations must be an integer >= 1")
        for k in ("cool_down_minutes", "window_minutes"):
            x = v.get(k)
            if (k == "cool_down_minutes" and x is None) or (x is not None and (not isinstance(x, (int, float)) or isinstance(x, bool) or x <= 0)):
                raise ValueError(f"policy.budget.breaker.{k} must be a number > 0")
    elif sub == "on_unknown_cost" and v not in ("warn", "fail"):
        raise ValueError("policy.budget.on_unknown_cost must be 'warn' or 'fail'")


def _validate_policy(cfg: Any, root: bool = True) -> Dict[str, Any]:
    """Reject typos loudly: a misspelled `filesystm:` silently allowing everything would be a security footgun."""
    if cfg in (None, {}):
        return {}
    if not isinstance(cfg, dict):
        raise ValueError(f"policy must be a mapping, got {type(cfg).__name__}")
    for key, val in cfg.items():
        if key not in _POLICY_SECTIONS:
            raise ValueError(f"unknown policy key {key!r}; valid: {sorted(_POLICY_SECTIONS)}")
        if key == "on_violation":
            if val not in ("fail", "warn"):
                raise ValueError("policy.on_violation must be 'fail' or 'warn'")
            continue
        if not isinstance(val, dict):
            raise ValueError(f"policy.{key} must be a mapping")
        bad = set(val) - _POLICY_SECTIONS[key]
        if bad:
            raise ValueError(f"unknown policy.{key} key(s) {sorted(bad)}; valid: {sorted(_POLICY_SECTIONS[key])}")
        if key == "budget" and root and any(k in val for k, _, _ in _LEDGER_CAPS) and "ledger" not in val:
            raise ValueError("policy.budget per-day/per-month/per-partition caps need policy.budget.ledger: {dir: ...} "
                             "(the durable record they are summed from)")
        for sub, v in val.items():
            if key == "budget" and sub in ("ledger", "breaker", "on_unknown_cost"):
                _validate_budget_extras(sub, v, root)
            elif sub in ("max_cost_usd", "max_tokens", "max_llm_calls", "max_seconds", "max_calls_per_run",
                         "max_cost_usd_per_day", "max_tokens_per_day", "max_cost_usd_per_partition", "max_cost_usd_per_month"):
                if not isinstance(v, (int, float)) or isinstance(v, bool) or v < 0:
                    raise ValueError(f"policy.{key}.{sub} must be a non-negative number")
            elif sub == "arg_rules":
                if not isinstance(v, list):
                    raise ValueError("policy.tools.arg_rules must be a list")
                for rule in v:
                    if not isinstance(rule, dict) or "arg" not in rule or set(rule) - _ARG_RULE_KEYS:
                        raise ValueError(
                            f"each policy.tools.arg_rules entry needs `arg` and only keys {sorted(_ARG_RULE_KEYS)}; got {rule!r}"
                        )
            elif not isinstance(v, list) or not all(isinstance(x, str) for x in v):
                raise ValueError(f"policy.{key}.{sub} must be a list of strings")
    return cfg


class _Policy:
    """One run's view of the policy. `usage` is a plain dict that lives in the pipeline state so counters
    accumulate across every step (and across per-step ops in graph mode)."""

    def __init__(self, cfg: Dict[str, Any], usage: Dict[str, Any], parent: Optional["_Policy"] = None, scoped: bool = False):
        self.cfg = cfg or {}
        self.usage = usage
        self.parent = parent  # a step-level policy narrows its parent: every check must pass BOTH
        usage.setdefault("started_at", time.time())
        for k, zero in (("llm_calls", 0), ("tool_calls", 0), ("tokens", 0), ("cost_usd", 0.0)):
            usage.setdefault(k, zero)
        usage.setdefault("violations", [])
        # a scoped (per-step) policy budgets only what THIS step spends
        self._base = {k: usage[k] for k in ("llm_calls", "tool_calls", "tokens", "cost_usd")} if scoped else None
        self._t0 = time.time()

    def _spent(self) -> Dict[str, Any]:
        u = self.usage
        if self._base is None:
            return {**{k: u[k] for k in ("llm_calls", "tool_calls", "tokens", "cost_usd")}, "elapsed": time.time() - u["started_at"]}
        return {**{k: u[k] - self._base[k] for k in self._base}, "elapsed": time.time() - self._t0}

    def _mode(self) -> str:
        return self.cfg.get("on_violation") or (self.parent._mode() if self.parent else "fail")

    def _sec(self, name: str) -> Dict[str, Any]:
        return self.cfg.get(name) or {}

    def violate(self, kind: str, detail: str, *, hard: bool = True) -> None:
        """Record a violation; raise unless on_violation is 'warn' (or the caller handles refusal itself)."""
        self.usage["violations"].append({"kind": kind, "detail": detail, "at": _now_iso()})
        if kind == "budget":
            self._breaker_record(detail)
        if hard and self._mode() != "warn":
            raise PolicyViolation(f"[policy:{kind}] {detail}")
        logging.getLogger(__name__).warning("[policy:%s] %s", kind, detail)

    # environment
    def env_allowed(self, name: str) -> bool:
        if self.parent is not None and not self.parent.env_allowed(name):
            return False
        allow = self._sec("env").get("allow")
        return allow is None or any(fnmatch.fnmatchcase(name, p) for p in allow)

    def check_env(self, name: str) -> None:
        if self.parent is not None:
            self.parent.check_env(name)
        if not self.env_allowed(name):
            self.violate("env", f"reading environment variable {name!r} is not allowed (policy.env.allow)")

    # filesystem
    @staticmethod
    def _under(path: str, roots: List[str]) -> bool:
        real = os.path.realpath(os.path.abspath(str(path)))
        for r in roots:
            base = os.path.realpath(os.path.abspath(re.sub(r"(/\*{1,2})+$", "", str(r)) or "."))
            if real == base or real.startswith(base + os.sep):
                return True
        return False

    def check_path(self, path: Any, mode: str) -> None:
        if self.parent is not None:
            self.parent.check_path(path, mode)
        roots = self._sec("filesystem").get(mode)
        if roots is not None and not self._under(str(path), roots):
            self.violate("filesystem", f"{mode} of {str(path)!r} is outside policy.filesystem.{mode} {list(roots)}")

    # network
    @staticmethod
    def _host_ok(url: str, patterns: List[str]) -> bool:
        host = (urlparse(str(url)).hostname or "").lower()
        return bool(host) and any(fnmatch.fnmatchcase(host, p.lower()) for p in patterns)

    def check_url(self, url: Any) -> None:
        if self.parent is not None:
            self.parent.check_url(url)
        hosts = self._sec("network").get("allow_hosts")
        if hosts is not None and not self._host_ok(str(url), hosts):
            self.violate("network", f"call to {str(url)!r} is not in policy.network.allow_hosts {list(hosts)}")

    # components
    def check_component(self, component_type: str) -> None:
        if self.parent is not None:
            self.parent.check_component(component_type)
        allow = self._sec("components").get("allow")
        name = str(component_type).rsplit(".", 1)[-1]
        if allow is not None and not any(fnmatch.fnmatchcase(name, p) for p in allow):
            self.violate("components", f"invoking component {name!r} is not in policy.components.allow {list(allow)}")

    # budget
    def _root(self) -> "_Policy":
        p = self
        while p.parent is not None:
            p = p.parent
        return p

    def _ledger(self) -> Optional["_SpendLedger"]:
        r = self._root()
        if not hasattr(r, "_ledger_obj"):
            cfg = r._sec("budget").get("ledger")
            r._ledger_obj = _SpendLedger(cfg) if cfg else None
        return r._ledger_obj

    def _breaker_cfg(self) -> Optional[Dict[str, Any]]:
        return self._root()._sec("budget").get("breaker")

    def _breaker_record(self, detail: str) -> None:
        cfg, ld = self._breaker_cfg(), self._ledger()
        if cfg and ld is not None:
            ld.breaker_record(detail, cfg)

    def _breaker_check(self) -> None:
        cfg, ld = self._breaker_cfg(), self._ledger()
        if not cfg or ld is None:
            return
        until = ld.breaker_open_until(cfg)
        if until is not None:
            detail = (f"circuit breaker open: {cfg['trip_after_violations']} budget violations within "
                      f"{cfg.get('window_minutes', cfg['cool_down_minutes'])} min; no LLM calls until {until.isoformat()} "
                      f"(cool_down_minutes={cfg['cool_down_minutes']})")
            self.usage["violations"].append({"kind": "breaker", "detail": detail, "at": _now_iso()})
            raise PolicyViolation(f"[policy:breaker] {detail}")  # a tripped breaker refuses regardless of on_violation

    def _cost_caps_here(self) -> bool:
        b = self._sec("budget")
        return any(b.get(k) is not None for k in _COST_CAP_KEYS)

    def _unknown_cost_mode(self) -> str:
        p: Optional[_Policy] = self
        while p is not None:
            m = p._sec("budget").get("on_unknown_cost")
            if m:
                return m
            p = p.parent
        return "warn"

    def _check_ledger_caps(self, after: bool) -> None:
        b = self._sec("budget")
        wanted = [(k, sc, fld) for k, sc, fld in _LEDGER_CAPS if b.get(k) is not None]
        if not wanted:
            return
        ld = self._ledger()
        if ld is None:
            raise ValueError("policy.budget per-day/month/partition caps need the pipeline policy to set budget.ledger")
        now = _ledger_now()
        pk = self.usage.get("partition_key")
        for k, scope, fld in wanted:
            key = ld.scope_key(scope, now, pk)
            if key is None:
                continue  # per-partition cap on an unpartitioned run: nothing to sum
            spent = ld.total(scope, key)[fld]
            cap = b[k]
            if (spent > cap) if after else (spent >= cap):
                shown = f"{spent:.4f}" if fld == "cost_usd" else str(int(spent))
                self.violate("budget", f"policy.budget.{k}={cap} {'exceeded' if after else 'reached'} for {scope} "
                                       f"{key!r} (spent {shown} across all runs sharing the ledger)")

    def before_llm_call(self) -> None:
        if self.parent is not None:
            self.parent.before_llm_call()
        else:
            self._breaker_check()
            ld = self._ledger()
            if ld is not None and not self.usage.get("ledger_compacted"):
                self.usage["ledger_compacted"] = True
                ld.compact(self._root()._sec("budget").get("ledger", {}).get("compact_after_days"))
        b, u = self._sec("budget"), self._spent()
        if b.get("max_llm_calls") is not None and u["llm_calls"] >= b["max_llm_calls"]:
            self.violate("budget", f"policy.budget.max_llm_calls={b['max_llm_calls']} reached")
        if b.get("max_seconds") is not None and u["elapsed"] > b["max_seconds"]:
            self.violate("budget", f"policy.budget.max_seconds={b['max_seconds']} exceeded")
        if b.get("max_cost_usd") is not None and u["cost_usd"] >= b["max_cost_usd"]:
            self.violate("budget", f"policy.budget.max_cost_usd={b['max_cost_usd']} reached (spent {u['cost_usd']:.4f})")
        if b.get("max_tokens") is not None and u["tokens"] >= b["max_tokens"]:
            self.violate("budget", f"policy.budget.max_tokens={b['max_tokens']} reached (used {u['tokens']})")
        self._check_ledger_caps(after=False)

    def after_llm_call(self, cost_usd: Optional[float], tokens: Optional[int], model: Optional[str] = None) -> None:
        if self.parent is not None:
            self.parent.after_llm_call(cost_usd, tokens, model)  # the root accumulates the shared counters exactly once
        else:
            u0 = self.usage
            u0["llm_calls"] += 1
            u0["tokens"] += int(tokens or 0)
            u0["cost_usd"] += float(cost_usd or 0.0)
            if cost_usd is None:
                u0["unknown_cost_calls"] = u0.get("unknown_cost_calls", 0) + 1
            ld = self._ledger()
            if ld is not None:
                ld.record_call(self.usage)
        if cost_usd is None and self._cost_caps_here():
            msg = (f"cost of model {model!r} is unknown (litellm has no price for it), so the cost cap(s) in this policy "
                   f"cannot be enforced for this call; token caps still apply (policy.budget.on_unknown_cost)")
            if self._unknown_cost_mode() == "fail":
                self.usage["violations"].append({"kind": "budget", "detail": msg, "at": _now_iso()})
                raise PolicyViolation(f"[policy:budget] {msg}")
            if model not in self.usage.setdefault("unknown_cost_warned", []):
                self.usage["unknown_cost_warned"].append(model)
                logging.getLogger(__name__).warning("[policy:budget] %s", msg)
        self._check_ledger_caps(after=True)
        u = self._spent()
        b = self._sec("budget")
        if b.get("max_cost_usd") is not None and u["cost_usd"] > b["max_cost_usd"]:
            self.violate("budget", f"policy.budget.max_cost_usd={b['max_cost_usd']} exceeded (spent {u['cost_usd']:.4f})")
        if b.get("max_tokens") is not None and u["tokens"] > b["max_tokens"]:
            self.violate("budget", f"policy.budget.max_tokens={b['max_tokens']} exceeded (used {u['tokens']})")

    # tools -- the model can only act through the tools the pipeline gives it
    def tool_visible(self, *names: str) -> bool:
        """Static allow/deny (no counters): used to decide which tools the model is even shown."""
        if self.parent is not None and not self.parent.tool_visible(*names):
            return False
        t = self._sec("tools")
        if any(fnmatch.fnmatchcase(n, p) for n in names if n for p in (t.get("deny") or [])):
            return False
        allow = t.get("allow")
        return allow is None or any(fnmatch.fnmatchcase(n, p) for n in names if n for p in allow)

    def tool_refusal(self, tool: str, real_name: str, args: Any) -> Optional[str]:
        """Why this specific call must be refused, or None. Never raises: the refusal goes back to the model."""
        t = self._sec("tools")
        if self.parent is not None:
            inherited = self.parent.tool_refusal(tool, real_name, args)
            if inherited:
                return inherited
        if not self.tool_visible(tool, real_name):
            return f"tool {tool!r} is not permitted by policy.tools (allow/deny)"
        cap = t.get("max_calls_per_run")
        if cap is not None and self._spent()["tool_calls"] >= cap:
            return f"policy.tools.max_calls_per_run={cap} reached"
        args = args if isinstance(args, dict) else {}
        for rule in t.get("arg_rules") or []:
            if not any(fnmatch.fnmatchcase(n, rule.get("tool", "*")) for n in (tool, real_name) if n):
                continue
            arg = rule["arg"]
            if arg not in args:
                continue
            val = args[arg]
            sval = val if isinstance(val, str) else json.dumps(val, default=str)
            if "under" in rule and not self._under(sval, rule["under"]):
                return f"argument {arg!r}={sval!r} is outside {list(rule['under'])}"
            if "hosts" in rule and not self._host_ok(sval, rule["hosts"]):
                return f"argument {arg!r}={sval!r} is not an allowed host {list(rule['hosts'])}"
            if "allow_regex" in rule and not re.search(rule["allow_regex"], sval):
                return f"argument {arg!r} does not match required pattern {rule['allow_regex']!r}"
            if "deny_regex" in rule and re.search(rule["deny_regex"], sval):
                return f"argument {arg!r} matches forbidden pattern {rule['deny_regex']!r}"
        return None

    def guard_tool(self, tool: str, real_name: str, args: Any) -> Optional[str]:
        """Returns a refusal reason (caller must NOT run the tool) or None (allowed; counted)."""
        reason = self.tool_refusal(tool, real_name, args)
        if reason:
            self.violate("tools", reason, hard=False)
            if self._mode() == "warn":
                reason = None  # warn mode: record + log, but let the call through
        if reason is None:
            self.usage["tool_calls"] += 1
        return reason



# ── Cross-run spend ledger ────────────────────────────────────────────────────
#
# Durable, append-only record of LLM spend so budgets can span runs (per UTC day / month / partition) and a circuit
# breaker can remember. Layout under `budget.ledger.dir` (local path or any fsspec URL):
#
#   day/<YYYY-MM-DD>/<run_id>__<step>.json     one file per (run, step); only that run's step ever writes it
#   month/<YYYY-MM>/...        partition/<key>/...        breaker/<ts>-<uuid>.json
#
# Because each entry file has exactly ONE writer there is no read-modify-write race between concurrent runs: a reader
# just sums the directory. Re-writing the same (run_id, step) overwrites (per-field max), so a re-delivered/retried step
# is never counted twice. The cost is read cost: a cap check lists + reads every entry in the scope's directory, up to 3
# directories per LLM call -- set `ledger.compact_after_days` to fold old entries into one `_compacted-*.json` file.

_LEDGER_FIELDS = ("cost_usd", "tokens", "llm_calls", "unknown_cost_calls")


def _ledger_now() -> datetime:
    """UTC 'now' for the ledger and breaker (a module-level seam so tests can move the clock)."""
    return datetime.now(timezone.utc)


class _SpendLedger:
    def __init__(self, cfg: Dict[str, Any]):
        self.store = _ApprovalStore(cfg["dir"])
        self.compact_after_days = cfg.get("compact_after_days")

    # -- layout
    @staticmethod
    def scope_key(scope: str, now: datetime, partition_key: Optional[str]) -> Optional[str]:
        if scope == "day":
            return now.strftime("%Y-%m-%d")
        if scope == "month":
            return now.strftime("%Y-%m")
        if scope == "partition":
            return None if partition_key is None else _approval_key(partition_key)
        raise ValueError(scope)

    def _names(self, dirpath: str) -> List[str]:
        st = self.store
        try:
            if st.is_uri:
                return [x.rstrip("/").rsplit("/", 1)[-1] for x in st.fs.ls(dirpath, detail=False)]
            return os.listdir(dirpath)
        except (OSError, FileNotFoundError):
            return []

    def _write_atomic(self, path: str, text: str) -> None:
        st = self.store
        if st.is_uri:
            st.fs.makedirs(path.rsplit("/", 1)[0], exist_ok=True)
            st.fs.pipe_file(path, text.encode("utf-8"))
            return
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = f"{path}.{uuid.uuid4().hex}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(text)
        os.replace(tmp, path)

    def _read_json(self, path: str) -> Optional[Dict[str, Any]]:
        try:
            return json.loads(self.store.read_text(path))
        except (OSError, ValueError):
            return None  # half-written / unreadable entry: skipped, never fatal

    # -- entries
    @staticmethod
    def _merge(a: Dict[str, Any], b: Dict[str, Any]) -> Dict[str, Any]:
        out = dict(a)
        for k, v in b.items():
            out[k] = max(out.get(k, 0), v) if k in _LEDGER_FIELDS else v
        return out

    def write_entry(self, scope: str, key: str, entry_id: str, values: Dict[str, Any]) -> None:
        path = self.store.path(scope, key, f"{entry_id}.json")
        if self.store.exists(path):
            old = self._read_json(path)
            if old:
                values = self._merge(old, values)  # a retried step starts from 0 again: never shrink what was recorded
        self._write_atomic(path, json.dumps(values))

    def entries(self, scope: str, key: str) -> Dict[str, Dict[str, Any]]:
        d = self.store.path(scope, key)
        out: Dict[str, Dict[str, Any]] = {}
        for name in self._names(d):
            if not name.endswith(".json"):
                continue
            data = self._read_json(self.store.path(scope, key, name))
            if not data:
                continue
            for eid, vals in (data["entries"].items() if "entries" in data else [(name[:-5], data)]):
                out[eid] = self._merge(out[eid], vals) if eid in out else dict(vals)
        return out

    def total(self, scope: str, key: str) -> Dict[str, float]:
        tot = {k: 0 for k in _LEDGER_FIELDS}
        for vals in self.entries(scope, key).values():
            for k in _LEDGER_FIELDS:
                tot[k] += vals.get(k, 0)
        return tot

    def record_call(self, usage: Dict[str, Any]) -> None:
        """Persist the current step's own spend (cumulative for this attempt) under every scope this run counts toward."""
        spend, step_key = _STEP_SPEND.get(), "/".join(_STEP_STACK.get()) or "_"
        if spend is None:
            return
        slots = usage.setdefault("ledger_slots", {})
        now = _ledger_now()
        slot = slots.setdefault(step_key, {"ts": now.isoformat(), "day": self.scope_key("day", now, None),
                                           "month": self.scope_key("month", now, None)})
        run_id = str(usage.get("run_id") or "local")
        eid = f"{_approval_key(run_id)}__{_approval_key(step_key)}"
        with _SPEND_LOCK:
            vals = {k: spend[k] for k in _LEDGER_FIELDS}
            vals.update(ts=slot["ts"], run_id=run_id, step=step_key)
            self.write_entry("day", slot["day"], eid, vals)
            self.write_entry("month", slot["month"], eid, vals)
            pk = self.scope_key("partition", now, usage.get("partition_key"))
            if pk is not None:
                self.write_entry("partition", pk, eid, vals)

    def snapshot(self, caps: Dict[str, Any], partition_key: Optional[str]) -> Dict[str, float]:
        now = _ledger_now()
        out: Dict[str, float] = {}
        day, month = self.total("day", self.scope_key("day", now, None)), self.total("month", self.scope_key("month", now, None))
        out["spent_today_usd"], out["spent_month_usd"], out["tokens_today"] = day["cost_usd"], month["cost_usd"], day["tokens"]
        if caps.get("max_cost_usd_per_day") is not None:
            out["remaining_today_usd"] = max(0.0, caps["max_cost_usd_per_day"] - day["cost_usd"])
        if caps.get("max_cost_usd_per_month") is not None:
            out["remaining_month_usd"] = max(0.0, caps["max_cost_usd_per_month"] - month["cost_usd"])
        pk = self.scope_key("partition", now, partition_key)
        if pk is not None:
            out["spent_partition_usd"] = self.total("partition", pk)["cost_usd"]
        return out

    def compact(self, after_days: Optional[float]) -> None:
        """Fold entries older than `after_days` into one `_compacted-*.json` per directory. Idempotent under races: the
        compacted file keeps entry ids, and readers merge by id, so two compactors folding the same entries cannot double count."""
        if not after_days:
            return
        cutoff = _ledger_now().timestamp() - float(after_days) * 86400
        for scope in ("day", "month", "partition"):
            for key in self._names(self.store.path(scope)):
                old: Dict[str, Dict[str, Any]] = {}
                files: List[str] = []
                for name in self._names(self.store.path(scope, key)):
                    if not name.endswith(".json") or name.startswith("_compacted-"):
                        continue
                    data = self._read_json(self.store.path(scope, key, name))
                    try:
                        ts = datetime.fromisoformat(data["ts"]).timestamp() if data else None
                    except (KeyError, ValueError):
                        ts = None
                    if ts is not None and ts < cutoff:
                        old[name[:-5]] = data
                        files.append(name)
                if len(files) < 2:
                    continue
                self._write_atomic(self.store.path(scope, key, f"_compacted-{uuid.uuid4().hex[:12]}.json"),
                                   json.dumps({"entries": old}))
                for name in files:
                    self.store.remove(self.store.path(scope, key, name))

    # -- circuit breaker
    def breaker_record(self, detail: str, cfg: Dict[str, Any]) -> None:
        now = _ledger_now()
        self._write_atomic(self.store.path("breaker", f"{now.strftime('%Y%m%dT%H%M%S%f')}-{uuid.uuid4().hex[:8]}.json"),
                           json.dumps({"ts": now.isoformat(), "detail": detail}))
        horizon = (cfg.get("window_minutes") or cfg["cool_down_minutes"]) + cfg["cool_down_minutes"]
        for name in self._names(self.store.path("breaker")):  # events older than window+cool-down can never matter again
            d = self._read_json(self.store.path("breaker", name))
            try:
                if d and (now - datetime.fromisoformat(d["ts"])).total_seconds() > horizon * 60:
                    self.store.remove(self.store.path("breaker", name))
            except (KeyError, ValueError):
                pass

    def breaker_open_until(self, cfg: Dict[str, Any]) -> Optional[datetime]:
        n, cool = int(cfg["trip_after_violations"]), float(cfg["cool_down_minutes"]) * 60
        window = float(cfg.get("window_minutes") or cfg["cool_down_minutes"]) * 60
        ts: List[datetime] = []
        for name in self._names(self.store.path("breaker")):
            d = self._read_json(self.store.path("breaker", name))
            try:
                ts.append(datetime.fromisoformat(d["ts"]))
            except (TypeError, KeyError, ValueError):
                continue
        ts.sort()
        trip = None
        for i in range(n - 1, len(ts)):
            if (ts[i] - ts[i - n + 1]).total_seconds() <= window:
                trip = ts[i]  # the latest moment N violations sat inside one window
        if trip is None:
            return None
        until = trip.timestamp() + cool
        return datetime.fromtimestamp(until, tz=timezone.utc) if _ledger_now().timestamp() < until else None


# Per-step spend, tracked ALWAYS (policy or not): `_STEP_SPEND` is the innermost running step's own counters; a step
# nested in a sub_pipeline rolls its total up into its parent's `children`.
_SPEND_LOCK = threading.Lock()
_STEP_SPEND: "contextvars.ContextVar[Optional[Dict[str, Any]]]" = contextvars.ContextVar("agentic_step_spend", default=None)
_STEP_STACK: "contextvars.ContextVar[tuple]" = contextvars.ContextVar("agentic_step_stack", default=())


def _new_spend() -> Dict[str, Any]:
    return {"cost_usd": 0.0, "tokens": 0, "llm_calls": 0, "unknown_cost_calls": 0, "tool_calls": 0, "backups": [],
            "children": {"cost_usd": 0.0, "tokens": 0, "llm_calls": 0, "unknown_cost_calls": 0, "tool_calls": 0}}


def _note_spend(cost_usd: Optional[float], tokens: Optional[int]) -> None:
    sp = _STEP_SPEND.get()
    if sp is None:
        return
    with _SPEND_LOCK:
        sp["llm_calls"] += 1
        sp["tokens"] += int(tokens or 0)
        if cost_usd is None:
            sp["unknown_cost_calls"] += 1
        else:
            sp["cost_usd"] += float(cost_usd)


def _note_backup(lines: List[str]) -> None:
    sp = _STEP_SPEND.get()
    if sp is not None and lines:
        with _SPEND_LOCK:
            sp["backups"] += lines


def _note_tool_call() -> None:
    sp = _STEP_SPEND.get()
    if sp is not None:
        with _SPEND_LOCK:
            sp["tool_calls"] += 1


def _spend_total(sp: Dict[str, Any]) -> Dict[str, Any]:
    return {k: (round(sp[k] + sp["children"][k], 6) if k == "cost_usd" else sp[k] + sp["children"][k])
            for k in ("cost_usd", "tokens", "llm_calls", "unknown_cost_calls", "tool_calls")}


@contextlib.contextmanager
def _policy_scope(cfg: Optional[Dict[str, Any]], usage: Dict[str, Any]):
    """Activate the policy for code that runs OUTSIDE a step (file/database ingest, sinks). No-op without a policy."""
    if not cfg:
        yield None
        return
    policy = _Policy(cfg, usage)
    token = _ACTIVE_POLICY.set(policy)
    try:
        yield policy
    finally:
        try:
            _ACTIVE_POLICY.reset(token)
        except ValueError:  # generator finalised in a different context; nothing active to restore
            pass


_ACTIVE_POLICY: "contextvars.ContextVar[Optional[_Policy]]" = contextvars.ContextVar("agentic_policy", default=None)
_REASONING_TRACE: "contextvars.ContextVar[Optional[list]]" = contextvars.ContextVar("agentic_reasoning", default=None)
_CONTEXT_NOTES: "contextvars.ContextVar[Optional[str]]" = contextvars.ContextVar("agentic_context_notes", default=None)


# The login of the pipeline's model connection, for the steps that have none of their own. Only the connection's name is ever put in
# `state`, which is saved between ops and by parked runs.
_MODEL_LOGIN: "contextvars.ContextVar[Optional[dict]]" = contextvars.ContextVar("agentic_model_login", default=None)
# The pipeline's fallback_models.
_BACKUPS: "contextvars.ContextVar[Optional[List[str]]]" = contextvars.ContextVar("agentic_backups", default=None)


def _connection_login(api_key_env_var: Optional[str], api_base_env_var: Optional[str]) -> Dict[str, Any]:
    """What a model call adds to sign in with the pipeline's connection: nothing when the step names a key or address itself."""
    login = {} if api_key_env_var or api_base_env_var else (_MODEL_LOGIN.get() or {})
    if login.get("api_base"):
        _pol_url(login["api_base"])
    return login


def _pol() -> Optional[_Policy]:
    return _ACTIVE_POLICY.get()


# Set while a step changes an earlier answer: what to change, and that answer.
_CHANGE: "contextvars.ContextVar[Optional[str]]" = contextvars.ContextVar("agentic_change", default=None)


def _ctx_notes() -> Optional[str]:
    return _CONTEXT_NOTES.get()


def _with_context_notes(system_prompt: Optional[str]) -> Optional[str]:
    """Append the active pipeline's context_notes (what's deliberate in the repo/environment
    this pipeline reviews) to a system prompt under its own heading -- same block shape
    litellm_agent uses, so every LLM-calling op in a pipeline gets the same guidance with no
    copy-paste. No-op when context_notes isn't configured."""
    if _CHANGE.get():
        system_prompt = "\n\n".join(p for p in (system_prompt, _CHANGE.get()) if p)
    notes = _ctx_notes()
    if not notes:
        return system_prompt
    block = f"## What's deliberate here (not a problem)\n{notes}"
    return (system_prompt + "\n\n" + block) if system_prompt else block


def _env_get(name: str, default: Optional[str] = None) -> Optional[str]:
    """os.environ.get, subject to policy.env.allow."""
    p = _pol()
    if p is not None:
        p.check_env(name)
    return os.environ.get(name, default)


def _pol_path(path: Any, mode: str) -> None:
    p = _pol()
    if p is not None:
        p.check_path(path, mode)


def _pol_url(url: Any) -> None:
    p = _pol()
    if p is not None and url:
        p.check_url(url)


def _pol_component(component_type: str) -> None:
    p = _pol()
    if p is not None:
        p.check_component(component_type)


def _mcp_subprocess_env(extra: Optional[Dict[str, Any]] = None) -> Dict[str, str]:
    """Env handed to a stdio MCP server: the full process env (historical behaviour) unless policy.env.allow is
    set, in which case only allowed vars + a minimal baseline. The server's own YAML `env:` always applies."""
    p = _pol()
    if p is not None and p._sec("env").get("allow") is not None:
        base = {k: v for k, v in os.environ.items() if k in _SAFE_SUBPROCESS_ENV or p.env_allowed(k)}
    else:
        base = dict(os.environ)
    base.update({str(k): str(v) for k, v in (extra or {}).items()})
    return base


# ── Model-output normalisation (Qwen / DeepSeek-R1 style local models) ────────

_THINK_BLOCK = re.compile(r"<think>(.*?)</think>", re.S | re.I)
_TOOL_CALL_BLOCK = re.compile(r"<tool_call>\s*(\{.*?\})\s*</tool_call>", re.S)


def _split_reasoning(content: str) -> "tuple[str, Optional[str]]":
    """Split `<think>…</think>` reasoning out of model text -> (answer, reasoning).

    Handles the three shapes seen in practice: a closed block, an UNCLOSED block (output truncated by
    max_tokens mid-thought -> everything after `<think>` is reasoning and there is no answer yet), and a bare
    closing tag (some chat templates put the opening tag in the prompt)."""
    if not content or "think>" not in content.lower():
        return content, None
    parts = [m.strip() for m in _THINK_BLOCK.findall(content) if m.strip()]
    rest = _THINK_BLOCK.sub("", content)
    m = re.search(r"<think>(.*)$", rest, re.S | re.I)
    if m:  # unclosed
        if m.group(1).strip():
            parts.append(m.group(1).strip())
        rest = rest[: m.start()]
    elif re.search(r"</think>", rest, re.I) and not parts:  # bare closing tag
        before, after = re.split(r"</think>", rest, maxsplit=1, flags=re.I)
        if before.strip():
            parts.append(before.strip())
        rest = after
    return rest.strip(), ("\n\n".join(parts) if parts else None)


def _parse_text_tool_calls(content: str) -> "tuple[str, list]":
    """Some Qwen/Hermes-style models emit `<tool_call>{"name":…,"arguments":{…}}</tool_call>` as plain text when the
    server did not parse it into structured tool_calls. Recover those -> (remaining text, [{name, arguments(json str)}])."""
    calls = []
    for raw in _TOOL_CALL_BLOCK.findall(content or ""):
        try:
            obj = json.loads(raw)
        except json.JSONDecodeError:
            continue
        name = obj.get("name")
        if not name:
            continue
        args = obj.get("arguments", obj.get("parameters", {}))
        calls.append({"name": name, "arguments": args if isinstance(args, str) else json.dumps(args)})
    return (_TOOL_CALL_BLOCK.sub("", content).strip() if calls else content), calls


def _ollama_chat_model(model: str, has_tools: bool) -> str:
    """LiteLLM's `ollama/` route uses /api/generate (no tool support); `ollama_chat/` uses /api/chat, which does."""
    if has_tools and model.lower().startswith("ollama/"):
        return "ollama_chat/" + model.split("/", 1)[1]
    return model


def _note_reasoning(model: str, text: Optional[str]) -> None:
    trace = _REASONING_TRACE.get()
    if trace is not None and text:
        trace.append({"model": model, "text": text})


def _apply_partition_template(s: str, partition_key: Optional[str]) -> str:
    """Substitute `{partition_key}` into a string. No-op when unpartitioned."""
    if partition_key is None or "{partition_key}" not in s:
        return s
    return s.replace("{partition_key}", str(partition_key))


def _parse_partition_key(partition_key: Optional[str], parser: Optional[str]) -> Dict[str, Any]:
    """Invert a `partition_key_parser` template against `partition_key` to
    extract named fields. Supports typed placeholders: `{name}` (str, default),
    `{name:int}`, `{name:float}`, `{name:bool}` — the extracted value is
    coerced to that type in the returned dict. Callers use this so
    substitution can preserve type when a target string is exactly a single
    `{partition.<name>}` placeholder (e.g. tool_args expecting int).

    Returns {} on any mismatch — substitution then leaves placeholders in
    place so the gap is visible in logs.
    """
    if not partition_key or not parser:
        return {}
    import re
    # Match `{name}` or `{name:type}`.
    field_re = re.compile(r"\{([a-zA-Z_][a-zA-Z0-9_]*)(?::([a-z]+))?\}")
    # Split parser into literal + (field_name, type) pieces.
    parts: list = []
    last = 0
    for m in field_re.finditer(parser):
        parts.append(("lit", parser[last:m.start()]))
        parts.append(("field", m.group(1), m.group(2) or "str"))
        last = m.end()
    parts.append(("lit", parser[last:]))
    if not any(p[0] == "field" for p in parts):
        return {}
    regex_parts = []
    field_types: Dict[str, str] = {}
    field_seq = [i for i, p in enumerate(parts) if p[0] == "field"]
    for i, p in enumerate(parts):
        if p[0] == "lit":
            regex_parts.append(re.escape(p[1]))
        else:
            name, typ = p[1], p[2]
            field_types[name] = typ
            is_last = i == field_seq[-1]
            # Next literal char guides the greedy stop for middle fields.
            next_lit = parts[i + 1][1] if i + 1 < len(parts) and parts[i + 1][0] == "lit" else ""
            regex_parts.append(f"(?P<{name}>.+)" if is_last else f"(?P<{name}>[^{re.escape(next_lit[:1]) if next_lit else ''}]+)")
    pattern = "^" + "".join(regex_parts) + "$"
    m = re.match(pattern, partition_key)
    if not m:
        return {}
    raw = m.groupdict()
    typed: Dict[str, Any] = {}
    for k, v in raw.items():
        t = field_types.get(k, "str")
        try:
            if t == "int":
                typed[k] = int(v)
            elif t == "float":
                typed[k] = float(v)
            elif t == "bool":
                typed[k] = v.lower() in ("true", "1", "yes")
            else:
                typed[k] = v
        except (ValueError, TypeError):
            typed[k] = v  # fall back to string on coercion failure
    return typed


def _apply_ctx_substitutions(
    s: Any,
    partition_key: Optional[str],
    partition_fields: Optional[Dict[str, Any]],
    run_input: Optional[str] = None,
) -> Any:
    """Apply run-context substitutions: `{partition_key}` + `{partition.<name>}` + `{input}`.

    Returns the input unchanged if it's not a string. When the input is
    EXACTLY a single `{partition.<name>}` placeholder (nothing else) and
    `partition_fields[name]` has a non-string type (int / float / bool),
    return the typed value rather than str-coerced — this is what makes
    `tool_args: {issue_number: "{partition.issue_number:int}"}` land as
    int 30000 in the MCP call instead of the string "30000".

    `{input}` is `run_input_tag`'s run tag value (see AgenticPipelineComponent's
    `run_input_tag` field) -- a per-run value for the pipeline's prompts without
    needing a dynamic partition per question (no sanitized/truncated key, no
    id-suffix collision avoidance).

    Ports (`{port_name}`) are handled separately by `_substitute_ports`
    since they're per-op inputs, not run-level context.
    """
    if not isinstance(s, str):
        return s
    # Type-preserving fast-path: whole value is `{partition.<name>}`.
    if partition_fields and s.startswith("{partition.") and s.endswith("}") and s.count("{") == 1:
        name = s[len("{partition."):-1]
        if name in partition_fields:
            return partition_fields[name]
    # Normal string substitution.
    if partition_key is not None and "{partition_key}" in s:
        s = s.replace("{partition_key}", str(partition_key))
    if partition_fields:
        for k, v in partition_fields.items():
            s = s.replace("{partition." + k + "}", str(v))
    if run_input is not None and "{input}" in s:
        s = s.replace("{input}", str(run_input))
    return s


def _ctx_of(state: Dict[str, Any]) -> Dict[str, Any]:
    """Fetch the run-context stash from state (partition_key + parsed fields).
    Empty dict when the pipeline isn't running under a partition."""
    return state.get("__ctx__") or {}


_SRC_PLACEHOLDER_RE = re.compile(r"\{(partition_key|partition_start|partition_end|partition\.[A-Za-z0-9_\-]+)\}")


def _partition_window(partition_key: Optional[str], partitions_def) -> Optional[Dict[str, str]]:
    """{"partition_start", "partition_end"} (ISO) for a time-window partition (or the time dimension of a multi-partition),
    else None."""
    if partition_key is None or partitions_def is None:
        return None
    from dagster import MultiPartitionsDefinition, TimeWindowPartitionsDefinition
    try:
        if isinstance(partitions_def, TimeWindowPartitionsDefinition):
            w = partitions_def.time_window_for_partition_key(partition_key)
        elif isinstance(partitions_def, MultiPartitionsDefinition):
            kbd = getattr(partition_key, "keys_by_dimension", None)
            if kbd is None:
                return None
            w = None
            for d in partitions_def.partitions_defs:
                if isinstance(d.partitions_def, TimeWindowPartitionsDefinition):
                    w = d.partitions_def.time_window_for_partition_key(kbd[d.name])
                    break
        else:
            return None
    except Exception:
        return None
    return {"partition_start": w.start.isoformat(), "partition_end": w.end.isoformat()} if w is not None else None


def _source_placeholders(s: Any) -> List[str]:
    """Partition placeholders in a source string ({{ and }} are literal-brace escapes)."""
    return _SRC_PLACEHOLDER_RE.findall(str(s).replace("{{", "\0").replace("}}", "\0"))


def _bind_source_sql(sql: str, partition_key: Optional[str], partition_fields: Optional[Dict[str, Any]],
                     window: Optional[Dict[str, str]]) -> str:
    """Bind {partition_key} / {partition.<dim>} / {partition_start} / {partition_end} into a `database` source query as COMPLETE
    single-quoted SQL string literals (embedded quotes doubled; `{{` / `}}` are literal braces) -- same semantics as
    context_engineering_pipeline's warehouse_query source. Write `WHERE day = {partition_key}`, not `'{partition_key}'`: a
    placeholder already wrapped in quotes is rejected rather than double-quoted. The query runs through sqlalchemy.text(), so
    colons inside bound values are escaped (`\\:`) to avoid being read as bind parameters."""
    names = _source_placeholders(sql)
    unescape = lambda t: t.replace("{{", "{").replace("}}", "}")  # noqa: E731
    if not names:
        return unescape(sql)
    bindings: Dict[str, Any] = {}
    if partition_key is not None:
        bindings["partition_key"] = partition_key
    for k, v in (partition_fields or {}).items():
        bindings[f"partition.{k}"] = v
    bindings.update(window or {})
    for n in set(names):
        if n not in bindings:
            raise ValueError(f"source.query: placeholder {{{n}}} is not available for this run; available: {sorted(bindings)}")
        if re.search(rf"[\'\"`]\{{{re.escape(n)}\}}|\{{{re.escape(n)}\}}[\'\"`]", sql):
            raise ValueError(f"source.query: {{{n}}} is replaced by a complete quoted string literal; remove the quotes around it")
    protected = sql.replace("{{", "\0L").replace("}}", "\0R")

    def quote(m):
        v = str(bindings[m.group(1)]).replace("'", "''").replace(":", "\\:")
        return f"'{v}'"
    out = _SRC_PLACEHOLDER_RE.sub(quote, protected)
    return out.replace("\0L", "{").replace("\0R", "}")


def _resolve_source_headers(source_config: dict, sub) -> Dict[str, str]:
    """`url` source request headers. `headers` = {name: value} with partition placeholders templated; `headers_env` =
    {name: ENV_VAR} resolved at run time via dagster.EnvVar so tokens never sit in YAML. Values are never logged; an unset
    env var raises naming the variable and the header (not the value)."""
    out: Dict[str, str] = {}
    for k, v in (source_config.get("headers") or {}).items():
        out[str(k)] = str(sub(str(v)))
    for header_name, env_var in (source_config.get("headers_env") or {}).items():
        out[str(header_name)] = _require_env(str(env_var), purpose=f"source.headers_env header {header_name!r}")
    return out


def _upstream_asset_text(source: Any) -> str:
    """Turn an `upstream_asset` source's materialized value into source text. A `str` or a
    dict with a `text` key is used as-is; a pandas `DataFrame` is serialized to a JSON list of
    records (the same shape a `{kind: file, path: *.json}` source gives) -- `str(df)` truncates
    columns/rows with '...' and the real cell text never reaches the model. Anything else is
    `str()`'d as a last resort."""
    if isinstance(source, dict) and "text" in source:
        return source["text"]
    if isinstance(source, str):
        return source
    try:
        import pandas as pd
    except ImportError:
        pd = None
    if pd is not None and isinstance(source, pd.DataFrame):
        return json.dumps(source.to_dict(orient="records"), default=str)
    return str(source)


def _ingest(
    source_config: dict,
    context,
    partition_key: Optional[str] = None,
    partition_fields: Optional[Dict[str, str]] = None,
    partitions_def=None,
    run_input: Optional[str] = None,
) -> Dict[str, Any]:
    """Return the initial state dict: {"text": str, "source_kind": str, ...}."""
    kind = source_config.get("kind", "literal")
    if partitions_def is None and partition_key is not None:
        try:  # partitions attached via post_processing are only visible on the running asset
            partitions_def = context.assets_def.partitions_def
        except Exception:
            pass
    window = _partition_window(partition_key, partitions_def)

    def _sub(s: Any) -> Any:
        s = _apply_ctx_substitutions(s, partition_key, partition_fields, run_input)
        if window and isinstance(s, str):
            for k, v in window.items():
                s = s.replace("{" + k + "}", v)
        return s

    if kind == "literal":
        raw = source_config["text"]
        # YAML may parse `text: 30000` as int / `text: 3.14` as float —
        # downstream ops assume text is a string, so coerce here.
        text = _sub(raw if isinstance(raw, str) else str(raw))
        return {"text": text, "source_kind": "literal"}

    if kind == "file":
        path = _sub(source_config["path"])
        _pol_path(path, "read")
        with open(path, encoding="utf-8") as f:
            text = f.read()
        return {"text": text, "source_kind": "file", "source_path": path}

    if kind == "url":
        import requests
        url = _sub(source_config["url"])
        _pol_url(url)
        headers = _resolve_source_headers(source_config, _sub)
        response = requests.get(url, headers=headers or None, timeout=source_config.get("timeout", 30))
        response.raise_for_status()
        return {"text": response.text, "source_kind": "url", "source_url": url}

    if kind == "database":
        import os
        import sqlalchemy
        import pandas as pd

        database_url = source_config.get("database_url")
        database_url_env_var = source_config.get("database_url_env_var")
        if database_url:
            url = database_url
        elif database_url_env_var:
            url = _env_get(database_url_env_var)
            if not url:
                raise EnvironmentError(f"Env var {database_url_env_var!r} is not set")
        else:
            raise ValueError("source kind=database requires 'database_url' or 'database_url_env_var'")

        query = _bind_source_sql(source_config["query"], partition_key, partition_fields, window)
        row_limit = source_config.get("row_limit", 500)

        engine = sqlalchemy.create_engine(url)
        try:
            with engine.begin() as conn:
                df = pd.read_sql(sqlalchemy.text(query), conn)
        finally:
            engine.dispose()

        truncated = len(df) > row_limit
        if truncated:
            df = df.head(row_limit)

        cols = list(df.columns)
        text = (
            "| " + " | ".join(cols) + " |\n"
            "| " + " | ".join(["---"] * len(cols)) + " |\n" +
            "\n".join("| " + " | ".join(str(v) for v in row) + " |" for row in df.itertuples(index=False))
        )
        if truncated:
            text += f"\n\n_(truncated to {row_limit} rows)_"

        return {
            "text": text,
            "source_kind": "database",
            "source_row_count": len(df),
        }

    if kind == "jsonl_lookup":
        return _ingest_jsonl_lookup(source_config, context, _sub)

    # upstream_asset ingestion happens outside this function (it's a compute input).
    raise ValueError(
        f"unknown source kind: {kind!r}. valid: literal | file | url | database | jsonl_lookup | upstream_asset"
    )


def _jsonl_dotted(obj: Any, dotted_path: str) -> Any:
    for part in str(dotted_path).split("."):
        if not isinstance(obj, dict) or part not in obj:
            return None
        obj = obj[part]
    return obj


def _ingest_jsonl_lookup(source_config: dict, context, sub) -> Dict[str, Any]:
    """`kind: jsonl_lookup` -- ONE record out of a shared JSONL file, found by id. Built for
    webhook_inbox_receiver's inbox (one file, one line per webhook): a run started by
    webhook_inbox_sensor in per-event mode knows its event's id (the `webhook/event_id` tag, or the
    partition key), and this reads that event back in full -- no tag size limit involved.

    `key` (default `{partition_key}`) takes `{partition_key}` / `{partition.<name>}` / `{input}` and
    `{tag.<run tag>}`; `match_field` is the dotted path compared to it (default `id`; `body.id` for
    the webhook inbox). The webhook sensor falls back to a `sha256:<16 hex>` hash of the body when a
    payload has no id field: set `hash_field: body` to match those keys too. When several lines
    match (a vendor retry), the LAST one wins. `select` (dotted) keeps a sub-object (e.g. `body`).
    A missing file or no matching line fails the run, naming the key."""
    import hashlib

    try:
        tags = dict(context.run.tags or {})
    except Exception:  # noqa: BLE001 -- a bare build context has no run
        tags = {}
    path = _substitute_run_tags(sub(str(source_config["path"])), tags)
    key = _substitute_run_tags(sub(str(source_config.get("key", "{partition_key}"))), tags)
    if re.search(r"\{[A-Za-z_][^{}]*\}", key):
        raise ValueError(f"source.key {key!r} has an unresolved placeholder (is the run tag / partition key set on this run?)")
    match_field = str(source_config.get("match_field") or "id")
    hash_field = source_config.get("hash_field")
    select = source_config.get("select")
    _pol_path(path, "read")

    found, found_line = None, None
    with open(path, encoding="utf-8") as f:
        for line_no, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
            except ValueError:
                continue  # a corrupt or half-written line is not the one we want
            value = _jsonl_dotted(record, match_field)
            hit = value is not None and str(value) == key
            if not hit and hash_field and key.startswith("sha256:"):
                canonical = json.dumps(_jsonl_dotted(record, hash_field), sort_keys=True, default=str)
                hit = key == "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
            if hit:
                found, found_line = record, line_no
    if found is None:
        raise ValueError(f"source kind=jsonl_lookup: no line in {path} has {match_field} == {key!r}")
    out = _jsonl_dotted(found, select) if select else found
    text = out if isinstance(out, str) else json.dumps(out, default=str, indent=2)
    return {"text": text, "source_kind": "jsonl_lookup", "source_path": path, "source_line": found_line, "source_key": key}


# ── LLM helper ───────────────────────────────────────────────────────

# Models that refused a setting, by name: the newest Claude models take no temperature, and litellm's drop_params doesn't
# know every model yet.
_REFUSED: Dict[str, set] = {}


def _asked_to_call_the_tool(kwargs: Dict[str, Any]) -> Dict[str, Any]:
    """The same request with the tool asked for in words. Newest Claude models refuse a forced tool_choice."""
    names = [t["function"]["name"] for t in kwargs.get("tools") or [] if t.get("function")]
    which = f"the `{names[0]}` tool" if len(names) == 1 else "exactly one of the tools"
    messages = [*(kwargs.get("messages") or [])]
    ask = f"Answer only by calling {which}. Don't write anything else."
    if messages and messages[-1].get("role") == "user" and isinstance(messages[-1].get("content"), str):
        messages[-1] = {**messages[-1], "content": messages[-1]["content"] + "\n\n" + ask}
    else:
        messages.append({"role": "user", "content": ask})
    return {**kwargs, "tool_choice": "auto", "messages": messages}


def _answered_in_text(answer: Any) -> bool:
    """A finished answer without a tool call. One that was cut off would be cut off again, and JSON written as text is
    read as it is."""
    choice = (getattr(answer, "choices", None) or [None])[0]
    if choice is None or getattr(choice, "finish_reason", None) in ("length", "max_tokens", "content_filter", "refusal"):
        return False
    return not getattr(choice.message, "tool_calls", None) and "{" not in (getattr(choice.message, "content", None) or "")


def _complete(litellm: Any, kwargs: Dict[str, Any]) -> Any:
    """The model's answer, or that of one of the pipeline's fallback_models when it can't answer."""
    stepped_in: List[str] = []
    answer = _ask_or_backup(lambda call: _complete_with(litellm, call), kwargs, _BACKUPS.get(), stepped_in)
    _note_backup(stepped_in)
    return answer


def _complete_with(litellm: Any, kwargs: Dict[str, Any]) -> Any:
    """The model's answer. A sampling setting it says it doesn't take is left out, now and for its next calls. One that
    can't be made to call a tool is asked to instead."""
    refused = _REFUSED.setdefault(str(kwargs.get("model")), set())
    forced = kwargs.get("tool_choice") not in (None, "auto", "none")
    if forced and "tool_choice" in refused:
        kwargs = _asked_to_call_the_tool(kwargs)
    sent = {k: v for k, v in kwargs.items() if k == "tool_choice" or k not in refused}
    try:
        answer = _ask_model(litellm.completion, **sent)
        # LiteLLM turns a forced tool into an optional one for models that would refuse it, without saying so. Those
        # answer in text now and then: ask in words, now and for the model's next calls.
        if forced and "tool_choice" not in refused and _answered_in_text(answer):
            refused.add("tool_choice")
            return _complete_with(litellm, kwargs)
        return answer
    except Exception as e:  # noqa: BLE001 - which class it is differs per provider
        kind, said = type(e).__name__.lower(), str(e).lower()
        about = {k for k in ("temperature", "top_p", "top_k") if k in sent and k in said}
        if forced and "tool_choice" not in refused and "tool_choice" in said and ("badrequest" in kind or "unsupported" in kind):
            refused.add("tool_choice")
            return _complete_with(litellm, kwargs)
        if not about or not ("badrequest" in kind or "unsupported" in kind):
            raise
        refused |= about
        return litellm.completion(**{k: v for k, v in sent.items() if k not in about})


def _completion(
    *,
    model: str,
    system_prompt: Optional[str],
    user_prompt: str,
    api_key_env_var: Optional[str],
    api_base_env_var: Optional[str],
    temperature: float,
    max_tokens: int,
    tools: Optional[List[Dict[str, Any]]] = None,
    tool_choice: Optional[str] = None,
    reasoning_effort: Optional[str] = None,
    thinking_budget: Optional[int] = None,
    prompt_caching: bool = False,
) -> Dict[str, Any]:
    """Thin LiteLLM wrapper. Returns {"content": str, "tool_calls": [...], "usage": {...}}.

    Reasoning params (both optional, silently dropped on non-reasoning models):
      - reasoning_effort: 'low' | 'medium' | 'high' — OpenAI o1/o3, Gemini 2.5+
      - thinking_budget: int — max reasoning-trace tokens for Gemini 2.5+
                         (native) or Anthropic thinking mode (auto-mapped to
                         `thinking={type: enabled, budget_tokens: N}`, or to
                         `thinking={type: adaptive}` on current Claude models,
                         which reject budget_tokens).

    Prompt caching (`prompt_caching=True`): wraps the system prompt with
    Anthropic's `cache_control: {type: ephemeral}` block. Only applied to
    Anthropic-family models — silently ignored on OpenAI / Gemini / etc.
    First hit warms the cache (~25% surcharge on that call); subsequent
    calls within 5 min read from cache (~90% cheaper on the cached prefix).
    """
    try:
        import litellm
    except ImportError:
        raise ImportError("agentic_pipeline requires litellm: pip install 'litellm>=1.30.0'")

    # Silently drop params a specific model doesn't accept (e.g. Claude
    # Sonnet 5 only allows temperature=1; setting anything else without
    # this flag raises UnsupportedParamsError). Setting it here — not
    # globally at import time — keeps the change local to LLM calls
    # from this component.
    litellm.drop_params = True

    # Provider detection is used for reasoning-param routing AND for the
    # Anthropic-only prompt_caching wrapping (compute once, reuse below).
    # Widened to also catch the BARE (unprefixed) form of each model
    # family, not just already-prefixed ones -- confirmed live this
    # component only ever received bare names in practice (every config
    # its own docstrings/examples use is a bare "gpt-4o"/"gpt-5.4-mini"),
    # and `is_gemini` previously could never be true for the form a user
    # would actually type.
    m_lower = model.lower()
    is_openai_ish = m_lower.startswith(("gpt-", "o1", "o3", "o4", "openai/", "azure/", "groq/"))
    is_gemini = m_lower.startswith(("gemini/", "google/", "vertex_ai/gemini", "gemini-"))
    is_anthropic = not _by_claude_code(model) and (
        "claude" in m_lower
        or m_lower.startswith(("anthropic/", "bedrock/anthropic."))
    )

    if _is_decision_model(model):
        raise ValueError(f"{model} answers fixed questions and can't write text, so it can't do this step. It works in `classify`, `decide` and `verify`; "
                         "pick a chat model here.")

    system_prompt = _with_context_notes(system_prompt)
    messages: List[Dict[str, Any]] = []
    if system_prompt:
        # Anthropic prompt caching: wrap the system prompt with a
        # cache_control block. LiteLLM translates this to Anthropic's
        # native cache_control header on the outbound request. Only
        # sends the wrapped shape to Anthropic — string shape used
        # everywhere else (OpenAI etc. don't accept the block shape).
        if prompt_caching and is_anthropic:
            messages.append({
                "role": "system",
                "content": [
                    {"type": "text", "text": system_prompt,
                     "cache_control": {"type": "ephemeral"}}
                ],
            })
        else:
            messages.append({"role": "system", "content": system_prompt})
    messages.append({"role": "user", "content": user_prompt})

    # NOT an Anthropic-specific quirk -- confirmed live against the real
    # litellm package: `gpt-4o` resolves bare because OpenAI is the one
    # family litellm's own provider-detection treats as an implicit
    # default; bare `claude-haiku-4-5-20251001`, `gemini-2.0-flash`,
    # `command-r-plus`, and `mistral-large-latest` ALL raise the same
    # "LLM Provider NOT provided" error without an explicit prefix. Worse
    # for Gemini specifically: `gemini-2.5-pro` bare doesn't error at all
    # -- it silently resolves to the `vertex_ai` route (GCP project/
    # location auth) instead of the direct Google AI Studio API an
    # `api_key_env_var` is actually meant for, so relying on litellm's
    # implicit fallback there is actively unsafe, not just inconsistent.
    # is_anthropic/is_gemini above already detect the bare forms (for
    # prompt-caching/reasoning-param gating) -- reusing that detection to
    # also fix the provider routing itself, rather than just the two
    # families this was first caught on, covers every model choice
    # Designer's own planner actually offers (Claude, Gemini; GPT-4o
    # already works unprefixed) plus the other common bare-name
    # families below. An unrecognized family (someone's own
    # OpenAI-compatible endpoint, a brand new provider) passes through
    # unprefixed exactly as before -- this only ever ADDS a prefix it's
    # confident about, never guesses.
    _BARE_PREFIX_BY_FAMILY: List[tuple] = [
        ("anthropic/", is_anthropic, ("anthropic/", "bedrock/anthropic.")),
        ("gemini/", is_gemini, ("gemini/", "google/", "vertex_ai/")),
        ("cohere/", m_lower.startswith("command"), ("cohere/",)),
        ("mistral/", m_lower.startswith(("mistral-", "open-mixtral", "open-mistral", "codestral")), ("mistral/",)),
        ("deepseek/", m_lower.startswith("deepseek"), ("deepseek/",)),
        ("xai/", m_lower.startswith("grok"), ("xai/",)),
    ]
    effective_model = model
    for prefix, detected, already_prefixed in _BARE_PREFIX_BY_FAMILY:
        if detected and not m_lower.startswith(already_prefixed):
            effective_model = f"{prefix}{model}"
            break

    kwargs: Dict[str, Any] = {
        "model": effective_model,
        "messages": messages,
        "temperature": temperature,
        "max_tokens": max_tokens,
    }
    if api_key_env_var:
        kwargs["api_key"] = _require_env(api_key_env_var)
    if api_base_env_var:
        kwargs["api_base"] = _require_env(api_base_env_var)
        _pol_url(kwargs["api_base"])
    kwargs.update(_connection_login(api_key_env_var, api_base_env_var))
    if tools:
        kwargs["tools"] = tools
    if tool_choice:
        kwargs["tool_choice"] = tool_choice
    if tools and m_lower.startswith("ollama/"):
        # `ollama/` is /api/generate (no tool support); `ollama_chat/` is /api/chat. Ollama's chat API also has no
        # tool_choice="required", so ask for "auto" (callers already fall back when the model emits no tool call).
        kwargs["model"] = _ollama_chat_model(effective_model, True)
        if kwargs.get("tool_choice") == "required":
            kwargs["tool_choice"] = "auto"
    # Reasoning params are provider-specific. LiteLLM's `drop_params=True`
    # doesn't reliably strip them when forwarding to a provider that
    # doesn't accept them (thinking_budget → OpenAI reaches the wire and
    # errors), so filter client-side by model family (detected above).
    if reasoning_effort is not None and (is_openai_ish or is_gemini or _by_claude_code(model)):
        kwargs["reasoning_effort"] = reasoning_effort
    if thinking_budget is not None:
        if is_gemini:
            kwargs["thinking_budget"] = int(thinking_budget)
        elif is_anthropic:
            kwargs["thinking"] = _anthropic_thinking(model, thinking_budget)

    _p = _pol()
    if _p is not None:
        _p.before_llm_call()
    call_started_at = time.time()
    response = _complete(litellm, kwargs)
    latency_ms = int((time.time() - call_started_at) * 1000)
    msg = response.choices[0].message
    finish_reason = getattr(response.choices[0], "finish_reason", None)
    # Reasoning models (Qwen3, DeepSeek-R1, ...) often inline their chain of thought as <think>…</think>. Keep it
    # out of the answer (downstream JSON parsing / routing would choke on it) and surface it as step metadata.
    content, _think = _split_reasoning(msg.content or "")

    # Surface reasoning traces when the provider returns them (Claude
    # thinking blocks, DeepSeek reasoning_content, some LiteLLM-wrapped
    # providers expose it on the message). Silently None for models that
    # don't emit reasoning.
    reasoning_content = getattr(msg, "reasoning_content", None) or None
    if not reasoning_content:
        # LiteLLM sometimes shoves it into `provider_specific_fields`.
        psf = getattr(msg, "provider_specific_fields", None)
        if isinstance(psf, dict):
            reasoning_content = psf.get("reasoning_content")
    reasoning_content = reasoning_content or _think
    _note_reasoning(effective_model, reasoning_content)

    tool_calls_out = []
    for tc in (msg.tool_calls or []):
        tool_calls_out.append({
            "name": tc.function.name,
            "arguments": tc.function.arguments,
        })
    if tools and not tool_calls_out:
        # Qwen/Hermes-style models sometimes emit <tool_call>{...}</tool_call> as plain text; recover it.
        content, _text_calls = _parse_text_tool_calls(content)
        tool_calls_out.extend(_text_calls)

    usage = None
    u = getattr(response, "usage", None)
    if u is not None:
        try:
            usage = u.model_dump()
        except AttributeError:
            try:
                usage = dict(u)
            except (TypeError, ValueError):
                usage = None

    # LiteLLM ships a maintained pricing table; fall back to None on providers
    # it doesn't know about (self-hosted / niche models).
    cost_usd = None
    try:
        # On a Claude plan nothing is billed for the call.
        cost_usd = 0.0 if _by_claude_code(getattr(response, "model", None)) else float(litellm.completion_cost(completion_response=response))
    except Exception:
        cost_usd = None

    tokens_total = None
    cache_read_tokens = 0
    cache_creation_tokens = 0
    if usage is not None:
        # Both litellm and openai use the same key name.
        tt = usage.get("total_tokens")
        if isinstance(tt, (int, float)):
            tokens_total = int(tt)
        # LiteLLM surfaces Anthropic's cache-hit counters here for
        # anthropic/claude models when prompt_caching is on. Silently 0
        # when caching is off OR provider is non-Anthropic.
        for k in ("cache_read_input_tokens", "cache_read"):
            v = usage.get(k)
            if isinstance(v, (int, float)):
                cache_read_tokens = int(v)
                break
        for k in ("cache_creation_input_tokens", "cache_creation"):
            v = usage.get(k)
            if isinstance(v, (int, float)):
                cache_creation_tokens = int(v)
                break

    _note_spend(cost_usd, tokens_total)
    if _p is not None:
        _p.after_llm_call(cost_usd, tokens_total, effective_model)

    return {
        "content": content,
        "tool_calls": tool_calls_out,
        "usage": usage,
        "cost_usd": cost_usd,
        "latency_ms": latency_ms,
        "tokens_total": tokens_total,
        "temperature": temperature,
        "reasoning_content": reasoning_content,
        "cache_read_tokens": cache_read_tokens,
        "cache_creation_tokens": cache_creation_tokens,
        "finish_reason": finish_reason,
    }


def _is_decision_model(model: Any) -> bool:
    """Whether it is a model that answers fixed questions, with how sure it is, and can't write text: TypeSafe's Jev."""
    return "typesafe/" in str(model or "").lower()


def _decisions(cfg: Dict[str, Any], text: str, questions: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Ask a decision model these questions about the text. Gives {"answers": {name: answer}} and what the call used, as `_completion` does."""
    import litellm

    if not hasattr(litellm, "decisions"):
        raise ImportError(f"{cfg['model']} needs a newer LiteLLM: pip install 'litellm>=1.115.0'")
    login: Dict[str, Any] = {}
    if cfg.get("api_key_env_var"):
        login["api_key"] = _require_env(cfg["api_key_env_var"])
    if cfg.get("api_base_env_var"):
        login["api_base"] = _require_env(cfg["api_base_env_var"])
        _pol_url(login["api_base"])
    login.update(_connection_login(cfg.get("api_key_env_var"), cfg.get("api_base_env_var")))
    policy = _pol()
    if policy is not None:
        policy.before_llm_call()
    began = time.time()
    r = litellm.decisions(model=cfg["model"], input=text or "(empty)", questions=questions, timeout=120, **login)
    tokens = int(getattr(r.usage, "input_tokens", 0) or 0) + int(getattr(r.usage, "output_tokens", 0) or 0)
    cost = (getattr(r, "_hidden_params", None) or {}).get("response_cost")
    _note_spend(cost, tokens)
    if policy is not None:
        policy.after_llm_call(cost, tokens, cfg["model"])
    return {"answers": {a.name: a for a in r.answers}, "cost_usd": cost, "tokens_total": tokens, "latency_ms": int((time.time() - began) * 1000)}


def _pick(cfg: Dict[str, Any], text: str, question: str, options: Dict[str, str]) -> Tuple[Optional[str], Optional[float], Dict[str, Any]]:
    """(the option a decision model picks, how sure it is, what the call used). No option when it declined to answer."""
    r = _decisions(cfg, text, [{"name": "pick", "type": "choice", "instructions": question,
                                "choices": [{"value": k, **({"description": v} if v else {})} for k, v in options.items()]}])
    a = r["answers"].get("pick")
    if a is None or a.type != "choice":
        return None, None, r
    sure = a.confidence if a.confidence is not None else max((p.probability for p in a.probabilities or []), default=None)
    return a.choice, sure, r


def _statements(text: str) -> List[str]:
    """What a text says, one sentence or list item at a time. Headings and scraps without a word are left out."""
    out = []
    for line in str(text or "").splitlines():
        if re.match(r"\s*(#{1,6}\s|```|\|?[\s:|-]+\|?$)", line):
            continue
        line = re.sub(r"^\s*(?:[-*+•]|\d+[.)])\s+", "", line)
        out += [p.strip() for p in re.split(r"(?<=[.!?])\s+(?=[^\s\d)])", line) if len(re.findall(r"\w+", p)) > 1]
    return out


_ROOT_SOURCE_ID = "source"
"""The reserved state key holding the pipeline's initial ingested entry.

A step that omits `source:` (and has no `sources:`/`inputs:`) defaults to
this — the pipeline's original input — NOT "whatever step happened to run
immediately before it." Dependency structure is declared, never implied by
position in the `steps:` list: two steps that don't reference each other
are independent regardless of execution order, and a step that wants a
specific prior step's output must say so explicitly via `source: <id>` or
typed `inputs: {name: {from: <id>}}`.
"""


def _get_source_text(state: Dict[str, Any], source_id: str) -> str:
    """Extract text from a prior step's output."""
    if source_id not in state:
        raise ValueError(f"step source={source_id!r} not found; known steps: {sorted(state.keys())}")
    entry = state[source_id]
    if isinstance(entry, dict):
        if "text" not in entry:
            raise ValueError(f"step {source_id!r} output has no 'text' field (keys: {list(entry.keys())})")
        return entry["text"]
    return str(entry)


def _last_step_id(state: Dict[str, Any]) -> str:
    """The most recent step id in state. Used only by `sub_pipeline`'s
    `output_step_id` default (a nested sub-pipeline's natural return value
    is its last step, the same way a function returns its last expression —
    unrelated to cross-step dependency resolution, which never implies a
    dependency from list position; see `_ROOT_SOURCE_ID`).
    Skips reserved keys prefixed with `__` (e.g. `__ctx__`)."""
    for k in reversed(list(state.keys())):
        if not (isinstance(k, str) and k.startswith("__")):
            return k
    raise ValueError("no user step outputs in state")


def _build_backfill_policy(partitions_def, policy: Optional[str], max_per_run: Optional[int]):
    """Validate `backfill_policy` / `backfill_policy_max_partitions_per_run` and return a dagster BackfillPolicy (or None).

    This pipeline resolves `{partition_key}` / `{partition.<name>}` in its source, steps, sinks and approval keys from the
    ONE partition a run was launched for, and its output is one value per partition. A run that covers several partitions
    (single_run, or multi_run with max_partitions_per_run > 1) has no single partition key, so those substitutions and the
    per-partition approval tokens would silently collapse. Only one partition per run is therefore supported."""
    where = "AgenticPipelineComponent"
    if max_per_run is not None and policy != "multi_run":
        raise ValueError(f"{where}: backfill_policy_max_partitions_per_run only applies to backfill_policy='multi_run'")
    if policy is None:
        return None
    if policy not in ("single_run", "multi_run"):
        raise ValueError(f"{where}: backfill_policy must be 'single_run' or 'multi_run', got {policy!r}")
    if partitions_def is None:
        return None  # ignored when the component is not partitioned, same as the other components
    if policy == "single_run":
        raise ValueError(
            f"{where}: backfill_policy='single_run' is not supported. A single run covering a whole partition range has no "
            "single partition_key, so {partition_key} templates, per-partition approval keys and sink paths cannot be resolved; "
            "use backfill_policy='multi_run' (one partition per run, optionally a cap on concurrent runs is set in the "
            "backfill itself).")
    if max_per_run is not None and (isinstance(max_per_run, bool) or not isinstance(max_per_run, int) or max_per_run < 1):
        raise ValueError(f"{where}: backfill_policy_max_partitions_per_run must be an integer >= 1")
    if max_per_run not in (None, 1):
        raise ValueError(
            f"{where}: backfill_policy_max_partitions_per_run={max_per_run} is not supported: a run with several partitions has "
            "no single partition_key (see backfill_policy='single_run'). Leave it unset or use 1.")
    return dg.BackfillPolicy.multi_run(max_partitions_per_run=1)


def _step_strings(obj: Any):
    if isinstance(obj, str):
        yield obj
    elif isinstance(obj, dict):
        for v in obj.values():
            yield from _step_strings(v)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            yield from _step_strings(v)


def _validate_source_partitioning(source_config: Dict[str, Any], steps: List[Dict[str, Any]], partitions_def) -> None:
    """A partitioned pipeline whose INPUT never mentions the partition reads the same input in every partition.

    Per source kind (what can be templated, and what an identical read means):
      * upstream_asset -- nothing to template: a partitioned upstream maps partition-to-partition automatically. No check.
      * literal -- constant text can never differ between partitions: RAISE, unless some step consumes the partition
        (a prompt_template / tool_args / ... with a partition placeholder), which makes a fixed source a deliberate choice.
      * file / url -- WARN: the content behind a static path/URL may legitimately change between runs (a "latest" snapshot),
        but a backfill cannot reproduce past partitions from it. Raising would forbid that real use.
      * database -- WARN: the query CAN be bound to the partition ({partition_key}, {partition_start}/{partition_end}); without
        it every partition reads the whole table. (Not an error: a deliberate full re-read per partition is possible.)
    Placeholders that cannot resolve (e.g. {partition_start} without a time-window partition) always raise."""
    kind = source_config.get("kind", "literal")
    if source_config.get("full_read_per_partition") is not None:
        if kind not in ("file", "url", "database"):
            raise ValueError(f"source.full_read_per_partition has no meaning for kind={kind!r} (only file | url | database)")
        if not isinstance(source_config["full_read_per_partition"], bool):
            raise ValueError("source.full_read_per_partition must be true or false")
    field = {"literal": "text", "file": "path", "url": "url", "database": "query"}.get(kind)
    if field is None:
        return
    value = str(source_config.get(field, ""))
    names = set(_source_placeholders(value))
    if names & {"partition_start", "partition_end"}:
        from dagster import MultiPartitionsDefinition, TimeWindowPartitionsDefinition
        timed = isinstance(partitions_def, TimeWindowPartitionsDefinition) or (
            isinstance(partitions_def, MultiPartitionsDefinition)
            and any(isinstance(d.partitions_def, TimeWindowPartitionsDefinition) for d in partitions_def.partitions_defs))
        if not timed:
            raise ValueError(f"source.{field}: {{partition_start}} / {{partition_end}} need a daily/weekly/monthly/hourly partition "
                             "(or a multi-partition with a time dimension)")
    if partitions_def is None:
        if names and kind == "database":
            raise ValueError(f"source.query uses partition placeholder(s) {sorted(names)} but no partitioning is configured")
        return
    if names:
        return
    used_in_steps = any(
        _source_placeholders(t) for st in steps for k, v in st.items()
        if not (st.get("op") == "approve" and k in ("key", "approval_dir")) for t in _step_strings(v))
    if kind == "literal" and not used_in_steps:
        raise ValueError(
            "partitioned pipeline, but the literal source text has no {partition_key} / {partition.<name>} / {partition_start} / "
            "{partition_end} placeholder and no step uses one either: every partition would process the identical input. "
            "Template the source (or a step's prompt), or drop the partitioning.")
    if kind in ("file", "url", "database") and not (kind != "database" and used_in_steps) \
            and not source_config.get("full_read_per_partition"):
        logging.getLogger(__name__).warning(
            "agentic_pipeline: partitioned, but source.%s (kind=%s) has no partition placeholder ({partition_key}, "
            "{partition.<name>}, {partition_start}, {partition_end}): every partition reads the SAME input%s. "
            "If that is deliberate (a 'latest snapshot'), set source.full_read_per_partition: true to silence this.",
            field, kind, " (the whole query result)" if kind == "database" else "")


def _validate_approve_partitioning(steps: List[Dict[str, Any]], partitioned: bool) -> None:
    """Approval tokens live at `<approval_dir>/<key>.json`, so under partitioning every `approve` step needs a key that is
    unique per partition AND per step, or one human decision silently approves other partitions / other gates."""
    if not partitioned:
        return
    approves = [st for st in steps if st.get("op") == "approve"]
    for st in approves:
        k = st.get("key")
        if k and "{partition" not in str(k):
            raise ValueError(
                f"approve step {st.get('id')!r}: key {k!r} is the same for every partition, so one approval would clear all of them; "
                "include {partition_key} (or a {partition.<name>}) in the key, or omit `key` to use the partition key")
    if sum(1 for st in approves if not st.get("key")) > 1:
        raise ValueError(
            "several approve steps without an explicit `key` under partitioning would share one token per partition (the "
            "default key is the partition key); give each a key such as '{partition_key}-<step id>'")


def _run_is_partitioned(context) -> bool:
    """True when this run targets partitions although the component declared none (partitions attached via post_processing)."""
    try:
        if context.has_partition_key_range:
            return True
    except Exception:
        pass
    try:
        return context.assets_def.partitions_def is not None
    except Exception:
        return False


def _require_one_partition(context, partitioned: bool) -> None:
    """A partitioned run must be for exactly one partition; otherwise partition_key would be None and every
    `{partition_key}` template / approval key would silently resolve as if unpartitioned.

    `partitioned` is what the component's own fields declared at load. Partitions attached later (post_processing) are
    invisible then, so the run itself is also asked: a run that targets a partition RANGE (or an asset whose partitions_def
    was set elsewhere) without a single partition key is rejected the same way."""
    if context.has_partition_key:
        return
    if partitioned or _run_is_partitioned(context):
        raise RuntimeError(
            "AgenticPipelineComponent: this run covers several partitions (or none), but the pipeline resolves "
            "{partition_key}, sink paths and approval keys per single partition. Launch one partition per run -- "
            "Materialize and backfills already do this for you (one run per partition), splitting any range you "
            "select automatically; this error means a run was launched directly against a partition range by hand "
            "(e.g. a custom RunRequest/launchRun call), not through either of those.")


_BARE_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_HOURLY_START_RE = re.compile(r"^\d{4}-\d{2}-\d{2}-\d{2}:\d{2}$")


def _normalize_hourly_start(value: Any) -> str:
    """HourlyPartitionsDefinition(start_date=...) requires 'YYYY-MM-DD-HH:MM' and otherwise raises a raw strptime
    ValueError from deep inside Dagster ("time data '...' does not match format '%Y-%m-%d-%H:%M%z'") -- confusing,
    since every other partition_type here accepts a bare 'YYYY-MM-DD'. Accept the bare date too (treated as
    midnight); anything else gets a clear error naming the expected format instead of letting Dagster's raise through."""
    v = str(value).strip()
    if _BARE_DATE_RE.match(v):
        return f"{v}-00:00"
    if _HOURLY_START_RE.match(v):
        return v
    raise ValueError(
        f"partition_type='hourly' requires partition_start in 'YYYY-MM-DD-HH:MM' format (e.g. '2026-01-01-00:00'), "
        f"or a bare 'YYYY-MM-DD' (treated as midnight) -- got {value!r}."
    )


def _build_partitions_def(
    partition_type, partition_start, partition_values,
    dynamic_partition_name, partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Build a Dagster PartitionsDefinition from the first-class fields.

    Mirrors the pattern used by HumanApprovalGateComponent — same
    field names, same shape, same coercions (comma-string OR list for
    `partition_values`).
    """
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )
    if partition_dimensions and partition_type:
        raise ValueError("Set either partition_type or partition_dimensions, not both.")

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily": return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly": return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly": return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly": return HourlyPartitionsDefinition(start_date=_normalize_hourly_start(spec["start"]), end_offset=_end_offset, timezone=_timezone)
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
        return MultiPartitionsDefinition({d["name"]: _build_axis(d) for d in partition_dimensions})

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start (ISO date).")
    if partition_type == "daily": return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly": return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly": return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly": return HourlyPartitionsDefinition(start_date=_normalize_hourly_start(partition_start), end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values: raise ValueError("partition_type='static' requires partition_values.")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")


def _resolve_inputs(step: dict, state: Dict[str, Any]) -> Dict[str, str]:
    """Resolve `inputs:` field into a `{port_name: text}` dict for template substitution.

    Shape (any op can use this):

        inputs:
          <port_name>: {from: <step_id>}      # read prior step's text output
          <port_name>: {literal: <value>}     # inline literal value (str-coerced)

    Returns an empty dict if `inputs:` is absent — every op falls back to
    its legacy single-source `source:` / `sources:` behavior in that case,
    so old YAML keeps working unchanged.

    This is the "typed named I/O" primitive that lets any step join from
    any number of upstream steps by port name — matches the fan-out /
    fan-in shape common in agentic-orchestration graphs (Prefect-style
    execution plans, LangGraph joins, etc.).
    """
    raw = step.get("inputs") or {}
    if not raw:
        return {}
    if not isinstance(raw, dict):
        raise ValueError(
            f"step {step.get('id')!r}: `inputs:` must be a dict mapping port "
            f"name → {{from: <step_id>}} | {{literal: <value>}}."
        )
    resolved: Dict[str, str] = {}
    for name, spec in raw.items():
        if not isinstance(spec, dict):
            raise ValueError(
                f"step {step.get('id')!r}: input {name!r} must be "
                f"{{from: <step_id>}} or {{literal: <value>}}, got {type(spec).__name__}."
            )
        if "from" in spec:
            source_id = spec["from"]
            if source_id not in state:
                raise ValueError(
                    f"step {step.get('id')!r}: input {name!r} references "
                    f"unknown upstream step {source_id!r}. Known: {sorted(state.keys())}"
                )
            resolved[name] = _get_source_text(state, source_id)
        elif "literal" in spec:
            resolved[name] = str(spec["literal"])
        else:
            raise ValueError(
                f"step {step.get('id')!r}: input {name!r} needs `from:` or `literal:`."
            )
    return resolved


def _substitute_ports(template: str, ports: Dict[str, str]) -> str:
    """Substitute `{port_name}` placeholders in a template with resolved text.

    Uses plain str.replace (not `.format`) so `{` / `}` inside prompts
    (e.g. JSON braces) don't blow up. Ports missing from `ports` are
    left as `{port_name}` in the output — the LLM sees it as literal,
    which is a useful debugging signal when a template references a
    port name that wasn't declared.
    """
    if not template or not ports:
        return template
    for k, v in ports.items():
        template = template.replace("{" + k + "}", v)
    return template


# ── Op executors ─────────────────────────────────────────────────────

def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sum_cost(*results) -> Optional[float]:
    xs = [r.get("cost_usd") for r in results if r and r.get("cost_usd") is not None]
    return round(sum(xs), 6) if xs else None


def _sum_latency(*results) -> int:
    return sum((r.get("latency_ms") or 0) for r in results if r)


def _sum_tokens(*results) -> Optional[int]:
    xs = [r.get("tokens_total") for r in results if r and r.get("tokens_total") is not None]
    return sum(xs) if xs else None


def _do_llm_call(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Single LLM call.

    Two input modes (mutually compatible — inputs takes precedence for
    named substitution, source still resolves for the `{text}` fallback):

    1. Legacy single-source: `source: <step_id>` → prompt_template's `{text}`
       placeholder substitutes with that step's text. Omit `source:` and this
       reads the pipeline's root input instead -- same root-input default as
       every other op (NOT "whatever step ran last"; see _ROOT_SOURCE_ID).

    2. Typed named inputs: `inputs: {port_name: {from: step_id} | {literal: value}}` →
       each port name becomes a `{port_name}` placeholder in prompt_template
       AND system_prompt. Enables multi-input joins from arbitrary upstream
       steps (the "any op joins from any prior op" shape).

    prompt_template supports both — `{text}` for legacy source, `{port_name}`
    for typed inputs.
    """
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id)

    inputs = _resolve_inputs(step, state)

    # {partition_key} + {partition.<name>} were substituted upstream in
    # _run_step. Only {text} + {port_name} are per-op here.
    prompt_template = step.get("prompt_template", "{text}")
    user_prompt = prompt_template.replace("{text}", src_text)
    user_prompt = _substitute_ports(user_prompt, inputs)
    system_prompt = step.get("system_prompt")
    if system_prompt and inputs:
        system_prompt = _substitute_ports(system_prompt, inputs)

    temperature = step.get("temperature", 0.0)

    result = _completion(
        model=step["model"],
        system_prompt=system_prompt,
        user_prompt=user_prompt,
        api_key_env_var=step.get("api_key_env_var"),
        api_base_env_var=step.get("api_base_env_var"),
        temperature=temperature,
        max_tokens=step.get("max_tokens", 2048),
        reasoning_effort=step.get("reasoning_effort"),
        thinking_budget=step.get("thinking_budget"),
        prompt_caching=bool(step.get("prompt_caching", False)),
    )
    return {
        "text": result["content"],
        "model": step["model"],
        "model_fingerprint": f"{step['model']}@t{temperature}",
        "materialized_at": materialized_at,
        "cost_usd": _sum_cost(result),
        "latency_ms": _sum_latency(result),
        "tokens_total": _sum_tokens(result),
        "n_llm_calls": 1,
        "usage": result["usage"],
        "prompt": user_prompt,
        "inputs_used": list(inputs.keys()) if inputs else None,
        "op": "llm_call",
    }


def _route_tool_schemas(specialists: List[dict], include_reasoning: bool) -> List[dict]:
    """One tool per specialist, so the router model calls exactly one."""
    tools = []
    for s in specialists:
        params = {"type": "object", "properties": {}, "required": []}
        if include_reasoning:
            params["properties"]["reasoning"] = {
                "type": "string",
                "description": "One-sentence reason this specialist fits.",
            }
            params["required"].append("reasoning")
        tools.append({
            "type": "function",
            "function": {
                "name": s["name"],
                "description": s["description"],
                "parameters": params,
            },
        })
    return tools


def _run_specialist_completion(specialist: dict, text: str, context, *, label: str) -> Dict[str, Any]:
    """Run ONE specialist's turn for `route`/`conditional_route`: a plain LLM completion by
    default, or -- when the specialist declares `mcp_servers:` -- a full tool-use loop over
    those servers, so a route/conditional_route specialist can reach tools the same way a
    `tool_use_loop` step already does. Reuses `_do_tool_use_loop` itself (built a synthetic
    one-step/one-source `state`) rather than a second, parallel tool-calling implementation --
    every piece of that machinery (MCP discovery, the finalize tool, required_tool_calls,
    allowed_tools, policy, skill_keys) comes along for free and can never drift from
    `tool_use_loop`'s own behavior.

    Normalizes both shapes to the same `_completion`-compatible keys (content, usage, cost_usd,
    latency_ms, tokens_total, n_llm_calls) so `_route_pick_one`/`_do_conditional_route` don't
    need to know which path ran."""
    if not specialist.get("mcp_servers"):
        result = _completion(
            model=specialist["model"],
            system_prompt=specialist.get("system_prompt"),
            user_prompt=text,
            api_key_env_var=specialist.get("api_key_env_var"),
            api_base_env_var=specialist.get("api_base_env_var"),
            temperature=specialist.get("temperature", 0.0),
            max_tokens=specialist.get("max_tokens", 2048),
            reasoning_effort=specialist.get("reasoning_effort"),
            thinking_budget=specialist.get("thinking_budget"),
            prompt_caching=bool(specialist.get("prompt_caching", False)),
        )
        result["n_llm_calls"] = 1
        return result

    synth_step = {
        "id": f"{label}:specialist", "op": "tool_use_loop",
        "model": specialist["model"],
        "api_key_env_var": specialist.get("api_key_env_var"),
        "api_base_env_var": specialist.get("api_base_env_var"),
        "system_prompt": specialist.get("system_prompt"),
        "prompt_template": "{text}",
        "temperature": specialist.get("temperature", 0.0),
        "max_tokens": specialist.get("max_tokens", 2048),
        "reasoning_effort": specialist.get("reasoning_effort"),
        "thinking_budget": specialist.get("thinking_budget"),
        "prompt_caching": bool(specialist.get("prompt_caching", False)),
        "mcp_servers": specialist["mcp_servers"],
        "max_iterations": specialist.get("max_iterations", 10),
        "allowed_tools": specialist.get("allowed_tools"),
        "on_allowed_tools_unmatched": specialist.get("on_allowed_tools_unmatched", "fail"),
        "required_tool_calls": specialist.get("required_tool_calls"),
        "on_required_tool_calls_missing": specialist.get("on_required_tool_calls_missing", "fail"),
        "finalize_tool_name": specialist.get("finalize_tool_name", "finalize"),
        "source": "__specialist_input__",
    }
    synth_state = {"__specialist_input__": {"text": text}}
    tul_result = _do_tool_use_loop(synth_step, synth_state, context)
    return {
        "content": tul_result["text"],
        "usage": {"tokens_in": tul_result.get("tokens_in"), "tokens_out": tul_result.get("tokens_out")},
        "cost_usd": tul_result.get("cost_usd"),
        "latency_ms": tul_result.get("latency_ms"),
        "tokens_total": tul_result.get("tokens_total"),
        "n_llm_calls": tul_result.get("n_llm_calls") or 1,
        "n_tool_calls": tul_result.get("n_tool_calls"),
        "tool_call_trace": tul_result.get("tool_call_trace"),
        "stop_reason": tul_result.get("stop_reason"),
    }


def _route_pick_one(router: dict, specialists: List[dict], names: List[str], fallback: Optional[str],
                     include_reasoning: bool, tools: List[dict], text: str, context, label: str):
    """One router decision + one specialist answer for `text`. `label` names what's being routed
    ('step <id>' for the whole-batch path, 'item <i>' for per_item) only for the "no fallback"
    error. Returns (selected, reasoning, routing_source, router_result, specialist_result)."""
    import json

    router_system = router.get("system_prompt") or _default_router_prompt(specialists)
    router_result = _completion(
        model=router["model"],
        system_prompt=router_system,
        user_prompt=text,
        api_key_env_var=router.get("api_key_env_var"),
        api_base_env_var=router.get("api_base_env_var"),
        temperature=router.get("temperature", 0.0),
        max_tokens=router.get("max_tokens", 512),
        tools=tools,
        tool_choice="required",
        reasoning_effort=router.get("reasoning_effort"),
        thinking_budget=router.get("thinking_budget"),
        prompt_caching=bool(router.get("prompt_caching", False)),
    )

    selected = None
    reasoning = None
    routing_source = "router_tool_call"
    if router_result["tool_calls"]:
        pick = router_result["tool_calls"][0]["name"]
        if pick in names:
            selected = pick
            if include_reasoning:
                try:
                    args = json.loads(router_result["tool_calls"][0]["arguments"] or "{}")
                    reasoning = args.get("reasoning")
                except json.JSONDecodeError:
                    reasoning = None
        else:
            context.log.warning(f"[route] router picked unknown specialist {pick!r} for {label}")

    if selected is None:
        if fallback is None:
            raise RuntimeError(f"[route] router failed to pick a valid specialist for {label} and no fallback set")
        context.log.warning(f"[route] falling back to {fallback!r} for {label}")
        selected = fallback
        routing_source = "fallback"

    specialist = next(s for s in specialists if s["name"] == selected)
    specialist_result = _run_specialist_completion(specialist, text, context, label=label)
    return selected, reasoning, routing_source, router_result, specialist_result


def _join_per_item_route_results(results: List[Optional[Dict[str, Any]]], output_join: str) -> str:
    """Join route/conditional_route per_item results into the step's `text` field -- same
    newlines/jsonl/none/records shapes `map`'s `output_join` offers, so a synthesize/sink step
    downstream of a per-item route reads it the way it already reads a map."""
    if output_join == "newlines":
        return "\n\n".join(r["text"] for r in results if r)
    if output_join == "jsonl":
        return "\n".join(json.dumps(r) for r in results if r)
    if output_join == "none":
        return ""
    if output_join == "records":
        merged = []
        for r in results:
            if not r:
                continue
            base = r["item"] if isinstance(r["item"], dict) else {"item": r["item"]}
            extra = {k: v for k, v in r.items() if k != "item"}
            merged.append({**base, **extra})
        return json.dumps(merged, default=str)
    raise ValueError(f"output_join must be 'newlines' | 'jsonl' | 'none' | 'records'; got {output_join!r}")


def _do_route(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Router picks best specialist; specialist answers.

    router: {model, api_key_env_var, [system_prompt, temperature, max_tokens]}
    specialists: [{name, description, model, [api_key_env_var, system_prompt, temperature, max_tokens]}]
    fallback: <specialist_name>  (optional)

    per_item (default false): source's text is parsed as a list (same rule map/invoke_component
    use: a JSON array, a dict with a data/items/results/values list, or (if none of those match) a dict with exactly one list-valued key under any name, else non-empty lines) and
    this runs once PER ITEM -- a fresh router decision + specialist answer per item, not one
    decision for the whole batch. max_concurrent thread-pools the per-item calls (default 1,
    sequential); output_join ('newlines' default | 'jsonl' | 'none' | 'records') shapes the
    joined `text`, same meaning as map's. Metadata in this mode: routing_counts
    ({specialist_name: count}), n_items, n_fallbacks; n_llm_calls/cost_usd/tokens_total/
    latency_ms cover every router + specialist call across all items.
    """
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id)

    router = step["router"]
    specialists = step["specialists"]
    fallback = step.get("fallback")
    include_reasoning = step.get("include_reasoning", True)
    per_item = bool(step.get("per_item", False))

    names = [s["name"] for s in specialists]
    if len(set(names)) != len(names):
        raise ValueError(f"specialist names must be unique: got {names}")
    for n in names:
        if not n.replace("_", "").isalnum():
            raise ValueError(
                f"specialist name {n!r} must be a valid identifier — router uses it as tool name."
            )
    if fallback is not None and fallback not in names:
        raise ValueError(f"fallback={fallback!r} not in specialists {names}")

    tools = _route_tool_schemas(specialists, include_reasoning)

    if not per_item:
        context.log.info(f"[route:{step.get('id', '?')}] routing through {router['model']} across {len(specialists)} specialists")
        selected, reasoning, routing_source, router_result, specialist_result = _route_pick_one(
            router, specialists, names, fallback, include_reasoning, tools, src_text, context,
            label=f"step {step.get('id', '?')!r}",
        )
        specialist = next(s for s in specialists if s["name"] == selected)
        context.log.info(f"[route] selected specialist={selected} → {specialist['model']}")
        result = {
            "text": specialist_result["content"],
            "selected_specialist": selected,
            "router_reasoning": reasoning,
            "routing_source": routing_source,
            "router_model": router["model"],
            "specialist_model": specialist["model"],
            "model_fingerprint": f"{router['model']}→{specialist['model']}",
            "materialized_at": materialized_at,
            "cost_usd": _sum_cost(router_result, specialist_result),
            "latency_ms": _sum_latency(router_result, specialist_result),
            "tokens_total": _sum_tokens(router_result, specialist_result),
            # 1 router call + however many LLM calls the specialist actually made (1 for a plain
            # completion; N for a tool-using specialist's tool-use loop -- see mcp_servers above).
            "n_llm_calls": 1 + (specialist_result.get("n_llm_calls") or 1),
            "usage": {"router": router_result["usage"], "specialist": specialist_result.get("usage")},
            "op": "route",
        }
        if specialist_result.get("tool_call_trace") is not None:
            result["tool_call_trace"] = specialist_result["tool_call_trace"]
            result["n_tool_calls"] = specialist_result.get("n_tool_calls")
            result["specialist_stop_reason"] = specialist_result.get("stop_reason")
        return result

    # ── per_item ──────────────────────────────────────────────────────────
    items = _parse_items(src_text)
    if not items:
        context.log.warning(f"[route:{step.get('id', '?')}] per_item: no items parsed from source")
    max_concurrent = int(step.get("max_concurrent", 1))
    output_join = step.get("output_join", "newlines")

    def _run_one(index_and_item):
        i, item = index_and_item
        item_str = json.dumps(item) if not isinstance(item, str) else item
        selected, reasoning, routing_source, router_result, specialist_result = _route_pick_one(
            router, specialists, names, fallback, include_reasoning, tools, item_str, context,
            label=f"item {item!r}",
        )
        return i, item, selected, reasoning, routing_source, router_result, specialist_result

    results: List[Any] = [None] * len(items)
    all_llm_results: List[Dict[str, Any]] = []
    counts: Dict[str, int] = {}
    n_fallbacks = 0
    n_llm_calls = 0

    def _store(i, item, selected, reasoning, routing_source, router_result, specialist_result):
        nonlocal n_fallbacks, n_llm_calls
        results[i] = {
            "item": item, "selected_specialist": selected, "router_reasoning": reasoning,
            "routing_source": routing_source, "text": specialist_result["content"],
        }
        all_llm_results.append(router_result)
        all_llm_results.append(specialist_result)
        # 1 router call + however many LLM calls this item's specialist actually made (>1 for a
        # tool-using specialist's own tool-use loop -- see mcp_servers above).
        n_llm_calls += 1 + (specialist_result.get("n_llm_calls") or 1)
        counts[selected] = counts.get(selected, 0) + 1
        if routing_source == "fallback":
            n_fallbacks += 1

    context.log.info(f"[route:{step.get('id', '?')}] per_item: {len(items)} item(s) × max_concurrent={max_concurrent}")

    if max_concurrent > 1 and len(items) > 1:
        from concurrent.futures import ThreadPoolExecutor
        _cctx = contextvars.copy_context()  # workers must see the active policy + spend counters
        with ThreadPoolExecutor(max_workers=max_concurrent) as pool:
            for i, item, selected, reasoning, routing_source, router_result, specialist_result in pool.map(
                lambda pair: _cctx.copy().run(_run_one, pair), enumerate(items)
            ):
                _store(i, item, selected, reasoning, routing_source, router_result, specialist_result)
    else:
        for pair in enumerate(items):
            _store(*_run_one(pair))

    return {
        "text": _join_per_item_route_results(results, output_join),
        "items": results,
        "n_items": len(items),
        "n_fallbacks": n_fallbacks,
        "routing_counts": counts,
        "router_model": router["model"],
        "model_fingerprint": f"{router['model']}(per_item)→{'|'.join(names)}",
        "materialized_at": materialized_at,
        "cost_usd": _sum_cost(*all_llm_results),
        "latency_ms": _sum_latency(*all_llm_results),
        "tokens_total": _sum_tokens(*all_llm_results),
        "n_llm_calls": n_llm_calls,
        "op": "route",
    }


def _evaluate_condition(src_text: str, cond: Dict[str, Any]) -> bool:
    """Deterministic condition evaluator for `conditional_route`.

    Recognized predicates in `cond`:
      regex:      Python regex against src_text (re.search, case-insensitive).
      contains:   substring test (case-insensitive).
      equals:     exact match after strip().
      jsonpath:   dotted key/index path against src_text parsed as JSON.
                  e.g. `$.labels[0]` on `{"labels":["bug"]}` → "bug".
                  Non-JSON src_text → False. Pair with `equals:` / `contains:`
                  on `value:` to test the resolved node, e.g.
                  `{jsonpath: "$.priority", equals: "p0"}`.
    Exactly one comparison predicate must be present (regex | contains |
    equals | jsonpath+value).
    """
    keys = set(cond.keys())
    if "regex" in keys:
        return re.search(cond["regex"], src_text, re.IGNORECASE) is not None
    if "contains" in keys:
        return cond["contains"].lower() in src_text.lower()
    if "equals" in keys:
        return src_text.strip() == cond["equals"]
    if "jsonpath" in keys:
        try:
            payload = json.loads(src_text)
        except (json.JSONDecodeError, ValueError):
            return False
        path = cond["jsonpath"]
        if path.startswith("$."):
            path = path[2:]
        elif path.startswith("$"):
            path = path[1:].lstrip(".")
        node: Any = payload
        for part in path.split("."):
            if not part:
                continue
            # Array-index chunks: `labels[0]` → `labels` then `[0]`.
            while "[" in part and part.endswith("]"):
                base, idx = part[:-1].split("[", 1)
                if base:
                    if not isinstance(node, dict) or base not in node:
                        return False
                    node = node[base]
                try:
                    node = node[int(idx)]
                except (ValueError, IndexError, TypeError):
                    return False
                part = ""
            if part:
                if not isinstance(node, dict) or part not in node:
                    return False
                node = node[part]
        node_str = json.dumps(node) if not isinstance(node, str) else node
        if "equals" in keys:  # unreachable (already returned above) — kept for clarity
            return node_str == cond["equals"]
        if "value_equals" in keys:
            return node_str.strip() == str(cond["value_equals"])
        if "value_contains" in keys:
            return str(cond["value_contains"]).lower() in node_str.lower()
        # Bare jsonpath: truthy check on resolved node.
        return bool(node)
    raise ValueError(
        f"conditional_route: condition must contain one of "
        f"`regex` | `contains` | `equals` | `jsonpath`; got {sorted(keys)}"
    )


def _pick_conditional(conditions: List[dict], default: str, text: str):
    """Evaluate `conditions` in order against `text`; first match wins. Returns
    (selected, routing_source, match_index, matched_condition)."""
    for i, cond in enumerate(conditions):
        when = cond.get("when") or {}
        if not when:
            raise ValueError(f"conditional_route: condition {cond!r} missing `when: {{...}}`")
        try:
            if _evaluate_condition(text, when):
                return cond["then"], "condition_match", i, cond
        except Exception as e:  # noqa: BLE001 — surface bad conditions clearly
            raise ValueError(
                f"conditional_route: condition #{i} ({cond!r}) failed to evaluate: {e}"
            ) from e
    return default, "default", -1, None


def _do_conditional_route(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Deterministic router — picks specialist by regex / contains / equals /
    JSON-path against upstream text (no router LLM). Then the picked
    specialist runs a normal LLM call. Sibling of `route`, but the pick
    is a code path, not a model call.

    conditions:  [{when: {regex|contains|equals|jsonpath: ...}, then: <specialist_name>}, ...]
                 (evaluated in order — first match wins)
    default:     <specialist_name>   (required — runs when no condition matches)
    specialists: [{name, description, model, [api_key_env_var, system_prompt,
                   temperature, max_tokens]}]

    Use when you want branching that's reviewable in code / cheap / testable:
    label-based triage (`labels: ["bug"]` → bug_specialist), priority tags
    (regex `p[01]` → high_priority), size-based routing, etc. When the
    signal is soft ("does this issue read as a question?"), prefer `route`.

    per_item (default false): same per-item fan-out as `route`'s per_item -- source's text is
    parsed as a list and each item is matched against `conditions` independently (by that item's
    own field value, for a jsonpath condition) instead of once for the whole batch.
    """
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id)

    conditions = step.get("conditions") or []
    default = step.get("default")
    specialists = step.get("specialists") or []
    per_item = bool(step.get("per_item", False))
    if not specialists:
        raise ValueError("conditional_route requires `specialists: [...]`.")
    if not default:
        raise ValueError(
            "conditional_route requires `default: <specialist_name>` — "
            "the specialist that runs when no condition matches."
        )

    names = [s["name"] for s in specialists]
    if len(set(names)) != len(names):
        raise ValueError(f"specialist names must be unique: got {names}")
    if default not in names:
        raise ValueError(f"default={default!r} not in specialists {names}")
    for cond in conditions:
        then = cond.get("then")
        if not then:
            raise ValueError(f"conditional_route: condition {cond!r} missing `then: <specialist>`")
        if then not in names:
            raise ValueError(
                f"conditional_route: condition points at unknown specialist {then!r}. Known: {names}"
            )

    if not per_item:
        selected, routing_source, match_index, matched_condition = _pick_conditional(conditions, default, src_text)
        specialist = next(s for s in specialists if s["name"] == selected)
        context.log.info(
            f"[conditional_route:{step.get('id', '?')}] picked={selected!r} "
            f"via={routing_source} (condition #{match_index})"
        )
        specialist_result = _run_specialist_completion(
            specialist, src_text, context, label=f"step {step.get('id', '?')!r}"
        )
        result = {
            "text": specialist_result["content"],
            "selected_specialist": selected,
            "routing_source": routing_source,
            "match_index": match_index,
            "matched_condition": matched_condition,
            "specialist_model": specialist["model"],
            "model_fingerprint": f"[deterministic]→{specialist['model']}",
            "materialized_at": materialized_at,
            "cost_usd": _sum_cost(specialist_result),
            "latency_ms": _sum_latency(specialist_result),
            "tokens_total": _sum_tokens(specialist_result),
            "n_llm_calls": specialist_result.get("n_llm_calls") or 1,
            "usage": {"specialist": specialist_result.get("usage")},
            "op": "conditional_route",
        }
        if specialist_result.get("tool_call_trace") is not None:
            result["tool_call_trace"] = specialist_result["tool_call_trace"]
            result["n_tool_calls"] = specialist_result.get("n_tool_calls")
            result["specialist_stop_reason"] = specialist_result.get("stop_reason")
        return result

    # ── per_item ──────────────────────────────────────────────────────────
    items = _parse_items(src_text)
    if not items:
        context.log.warning(f"[conditional_route:{step.get('id', '?')}] per_item: no items parsed from source")
    max_concurrent = int(step.get("max_concurrent", 1))
    output_join = step.get("output_join", "newlines")

    def _run_one(index_and_item):
        i, item = index_and_item
        item_str = json.dumps(item) if not isinstance(item, str) else item
        selected, routing_source, match_index, _matched = _pick_conditional(conditions, default, item_str)
        specialist = next(s for s in specialists if s["name"] == selected)
        specialist_result = _run_specialist_completion(specialist, item_str, context, label=f"item {item!r}")
        return i, item, selected, routing_source, match_index, specialist_result

    results: List[Any] = [None] * len(items)
    all_llm_results: List[Dict[str, Any]] = []
    counts: Dict[str, int] = {}
    n_defaulted = 0
    n_llm_calls = 0

    def _store(i, item, selected, routing_source, match_index, specialist_result):
        nonlocal n_defaulted, n_llm_calls
        results[i] = {
            "item": item, "selected_specialist": selected, "routing_source": routing_source,
            "match_index": match_index, "text": specialist_result["content"],
        }
        all_llm_results.append(specialist_result)
        n_llm_calls += specialist_result.get("n_llm_calls") or 1
        counts[selected] = counts.get(selected, 0) + 1
        if routing_source == "default":
            n_defaulted += 1

    context.log.info(f"[conditional_route:{step.get('id', '?')}] per_item: {len(items)} item(s) × max_concurrent={max_concurrent}")

    if max_concurrent > 1 and len(items) > 1:
        from concurrent.futures import ThreadPoolExecutor
        _cctx = contextvars.copy_context()
        with ThreadPoolExecutor(max_workers=max_concurrent) as pool:
            for i, item, selected, routing_source, match_index, specialist_result in pool.map(
                lambda pair: _cctx.copy().run(_run_one, pair), enumerate(items)
            ):
                _store(i, item, selected, routing_source, match_index, specialist_result)
    else:
        for pair in enumerate(items):
            _store(*_run_one(pair))

    return {
        "text": _join_per_item_route_results(results, output_join),
        "items": results,
        "n_items": len(items),
        "n_defaulted": n_defaulted,
        "routing_counts": counts,
        "model_fingerprint": f"[deterministic](per_item)→{'|'.join(names)}",
        "materialized_at": materialized_at,
        "cost_usd": _sum_cost(*all_llm_results),
        "latency_ms": _sum_latency(*all_llm_results),
        "tokens_total": _sum_tokens(*all_llm_results),
        "n_llm_calls": n_llm_calls,
        "op": "conditional_route",
    }


def _do_debate(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """N proposers each write a proposal; arbitrator picks the winner.

    proposers:  [{model, [system_prompt, api_key_env_var, temperature, max_tokens]}]
    arbitrator: {model, [system_prompt, api_key_env_var, temperature, max_tokens]}
    """
    import json

    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id)

    proposers = step["proposers"]
    arbitrator = step["arbitrator"]

    if len(proposers) < 2:
        raise ValueError(f"debate requires >=2 proposers; got {len(proposers)}")

    context.log.info(f"[debate:{step.get('id', '?')}] {len(proposers)} proposers → arbitrator {arbitrator['model']}")

    proposals = []
    proposer_usage = []
    proposer_results = []
    for i, p in enumerate(proposers):
        context.log.info(f"[debate] proposer {i} ({p['model']}) writing proposal")
        r = _completion(
            model=p["model"],
            system_prompt=p.get("system_prompt"),
            user_prompt=src_text,
            api_key_env_var=p.get("api_key_env_var"),
            api_base_env_var=p.get("api_base_env_var"),
            temperature=p.get("temperature", 0.7),
            max_tokens=p.get("max_tokens", 2048),
            reasoning_effort=p.get("reasoning_effort"),
            thinking_budget=p.get("thinking_budget"),
            prompt_caching=bool(p.get("prompt_caching", False)),
        )
        proposals.append({"index": i, "model": p["model"], "text": r["content"]})
        proposer_usage.append(r["usage"])
        proposer_results.append(r)

    # Arbitrator picks via function call (one tool per proposal index).
    tools = []
    for i in range(len(proposals)):
        tools.append({
            "type": "function",
            "function": {
                "name": f"pick_{i}",
                "description": f"Select proposal {i} as the winner.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "reasoning": {"type": "string", "description": "Why this proposal wins."}
                    },
                    "required": ["reasoning"],
                },
            },
        })

    arb_prompt_parts = [f"Original question / context:\n{src_text}\n\nProposals to judge:\n"]
    for p in proposals:
        arb_prompt_parts.append(f"\n--- Proposal {p['index']} (model={p['model']}) ---\n{p['text']}\n")
    arb_prompt_parts.append(
        f"\nCall exactly one of pick_0..pick_{len(proposals) - 1} with a one-sentence reasoning."
    )
    arb_prompt = "".join(arb_prompt_parts)

    arb_system = arbitrator.get("system_prompt") or (
        "You are an impartial judge. Read the original question and every proposal, "
        "then pick the strongest by calling exactly one of the provided pick_N tools."
    )

    arb_result = _completion(
        model=arbitrator["model"],
        system_prompt=arb_system,
        user_prompt=arb_prompt,
        api_key_env_var=arbitrator.get("api_key_env_var"),
        api_base_env_var=arbitrator.get("api_base_env_var"),
        temperature=arbitrator.get("temperature", 0.0),
        max_tokens=arbitrator.get("max_tokens", 512),
        tools=tools,
        tool_choice="required",
        reasoning_effort=arbitrator.get("reasoning_effort"),
        thinking_budget=arbitrator.get("thinking_budget"),
        prompt_caching=bool(arbitrator.get("prompt_caching", False)),
    )

    winner_index = None
    arb_reasoning = None
    if arb_result["tool_calls"]:
        tool_name = arb_result["tool_calls"][0]["name"]
        if tool_name.startswith("pick_"):
            try:
                winner_index = int(tool_name.split("_", 1)[1])
                args = json.loads(arb_result["tool_calls"][0]["arguments"] or "{}")
                arb_reasoning = args.get("reasoning")
            except (ValueError, json.JSONDecodeError):
                winner_index = None

    if winner_index is None or winner_index not in range(len(proposals)):
        context.log.warning("[debate] arbitrator failed to pick; defaulting to proposal 0")
        winner_index = 0
        arb_reasoning = arb_reasoning or "(arbitrator failed to pick, defaulted to proposal 0)"

    winner = proposals[winner_index]
    context.log.info(f"[debate] winner=proposal {winner_index} ({winner['model']})")

    proposer_models = ",".join(p["model"] for p in proposers)
    return {
        "text": winner["text"],
        "winner_index": winner_index,
        "winner_model": winner["model"],
        "arbitrator_reasoning": arb_reasoning,
        "all_proposals": proposals,
        "arbitrator_model": arbitrator["model"],
        "model_fingerprint": f"[{proposer_models}]→{arbitrator['model']}",
        "materialized_at": materialized_at,
        "cost_usd": _sum_cost(*proposer_results, arb_result),
        "latency_ms": _sum_latency(*proposer_results, arb_result),
        "tokens_total": _sum_tokens(*proposer_results, arb_result),
        "n_llm_calls": len(proposer_results) + 1,
        "usage": {"proposers": proposer_usage, "arbitrator": arb_result["usage"]},
        "op": "debate",
    }


_SCORE_RE = re.compile(r"SCORE\s*[:=]\s*(\d+(?:\.\d+)?)\s*/\s*100", re.IGNORECASE)


def _extract_critic_score(text: str) -> Optional[float]:
    """Pull `SCORE: N/100` (case-insensitive, tolerant of `SCORE=` / whitespace)
    out of a critic response. Returns None if not present or unparseable —
    callers treat "no score" as "keep iterating"."""
    if not text:
        return None
    m = _SCORE_RE.search(text)
    if not m:
        return None
    try:
        return float(m.group(1))
    except ValueError:
        return None


def _do_critique_loop(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Drafter writes; critic reviews; drafter revises. Repeat.

    drafter:   {model, [system_prompt, api_key_env_var, temperature, max_tokens]}
    critic:    {model, [system_prompt, api_key_env_var, temperature, max_tokens]}
    iterations: 2   (number of critique/revise cycles; >=1). Hard cap even when
                    `until_score_gte:` is set — think of it as the timeout.
    until_score_gte: Optional[float] (0-100). When set, appends a scoring
                    instruction to the critic's system prompt; after each
                    critique, extracts `SCORE: N/100` and stops early (skipping
                    the revise step) when N >= threshold. The current draft is
                    already good enough. Preserves `iterations` as an upper bound.
    """
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id)

    drafter = step["drafter"]
    critic = step["critic"]
    iterations = int(step.get("iterations", 2))
    if iterations < 1:
        raise ValueError(f"critique_loop iterations must be >=1; got {iterations}")

    until_score_gte = step.get("until_score_gte")
    if until_score_gte is not None:
        try:
            until_score_gte = float(until_score_gte)
        except (TypeError, ValueError) as e:
            raise ValueError(
                f"critique_loop until_score_gte must be a number (0-100); got {step['until_score_gte']!r}"
            ) from e
        if not (0 <= until_score_gte <= 100):
            raise ValueError(
                f"critique_loop until_score_gte must be between 0 and 100; got {until_score_gte}"
            )

    all_llm_results = []
    stop_reason = "iterations_exhausted"
    final_score: Optional[float] = None

    context.log.info(
        f"[critique_loop:{step.get('id', '?')}] drafter={drafter['model']} "
        f"critic={critic['model']} iterations={iterations}"
    )

    # Initial draft.
    draft_result = _completion(
        model=drafter["model"],
        system_prompt=drafter.get("system_prompt"),
        user_prompt=src_text,
        api_key_env_var=drafter.get("api_key_env_var"),
        api_base_env_var=drafter.get("api_base_env_var"),
        temperature=drafter.get("temperature", 0.0),
        max_tokens=drafter.get("max_tokens", 2048),
        reasoning_effort=drafter.get("reasoning_effort"),
        thinking_budget=drafter.get("thinking_budget"),
        prompt_caching=bool(drafter.get("prompt_caching", False)),
    )
    current_draft = draft_result["content"]
    history = [{"iteration": 0, "phase": "initial_draft", "text": current_draft}]
    drafter_usage = [draft_result["usage"]]
    critic_usage = []
    all_llm_results.append(draft_result)

    for i in range(iterations):
        # Critic reviews.
        base_system = (
            critic.get("system_prompt")
            or "You are a careful reviewer. Give short, specific, actionable critique."
        )
        if until_score_gte is not None:
            critic_system = (
                base_system
                + f"\n\nEnd your response with a line exactly of the form `SCORE: N/100` where N is your quality rating "
                + f"of the current draft (0-100). Iteration stops early when N >= {until_score_gte:g}."
            )
        else:
            critic_system = base_system

        critic_prompt = (
            f"Original task:\n{src_text}\n\n"
            f"Current draft:\n{current_draft}\n\n"
            f"Provide specific, actionable critique. Focus on what to improve, not what's good. "
            f"If the draft is already excellent, say so explicitly."
        )
        critique_result = _completion(
            model=critic["model"],
            system_prompt=critic_system,
            user_prompt=critic_prompt,
            api_key_env_var=critic.get("api_key_env_var"),
            api_base_env_var=critic.get("api_base_env_var"),
            temperature=critic.get("temperature", 0.0),
            max_tokens=critic.get("max_tokens", 1024),
            reasoning_effort=critic.get("reasoning_effort"),
            thinking_budget=critic.get("thinking_budget"),
            prompt_caching=bool(critic.get("prompt_caching", False)),
        )
        critique = critique_result["content"]
        entry = {"iteration": i + 1, "phase": "critique", "text": critique}
        if until_score_gte is not None:
            score = _extract_critic_score(critique)
            if score is not None:
                entry["score"] = score
                final_score = score
            else:
                context.log.warning(
                    f"[critique_loop iter={i + 1}] until_score_gte={until_score_gte} set but critic omitted `SCORE: N/100`; continuing"
                )
        history.append(entry)
        critic_usage.append(critique_result["usage"])
        all_llm_results.append(critique_result)

        # Early termination: critic gave a high-enough score → don't revise;
        # the current draft is already the answer.
        if until_score_gte is not None and final_score is not None and final_score >= until_score_gte:
            stop_reason = f"score_gte_threshold (score={final_score:g} >= {until_score_gte:g})"
            context.log.info(
                f"[critique_loop iter={i + 1}] stopping early: critic score {final_score:g}/100 >= {until_score_gte:g}/100"
            )
            break

        # Drafter revises.
        revise_prompt = (
            f"Original task:\n{src_text}\n\n"
            f"Your previous draft:\n{current_draft}\n\n"
            f"Reviewer critique:\n{critique}\n\n"
            f"Revise the draft to address the critique. Output only the revised draft."
        )
        revise_result = _completion(
            model=drafter["model"],
            system_prompt=drafter.get("system_prompt"),
            user_prompt=revise_prompt,
            api_key_env_var=drafter.get("api_key_env_var"),
            api_base_env_var=drafter.get("api_base_env_var"),
            temperature=drafter.get("temperature", 0.0),
            max_tokens=drafter.get("max_tokens", 2048),
            reasoning_effort=drafter.get("reasoning_effort"),
            thinking_budget=drafter.get("thinking_budget"),
        )
        current_draft = revise_result["content"]
        history.append({"iteration": i + 1, "phase": "revised_draft", "text": current_draft})
        drafter_usage.append(revise_result["usage"])
        all_llm_results.append(revise_result)

    iterations_done = sum(1 for h in history if h.get("phase") == "critique")
    return {
        "text": current_draft,
        "iterations_done": iterations_done,
        "iterations_max": iterations,
        "stop_reason": stop_reason,
        "final_score": final_score,
        "until_score_gte": until_score_gte,
        "history": history,
        "drafter_model": drafter["model"],
        "critic_model": critic["model"],
        "model_fingerprint": f"{drafter['model']}//{critic['model']}×{iterations_done}"
            + (f"@score>={until_score_gte:g}" if until_score_gte is not None else ""),
        "materialized_at": materialized_at,
        "cost_usd": _sum_cost(*all_llm_results),
        "latency_ms": _sum_latency(*all_llm_results),
        "tokens_total": _sum_tokens(*all_llm_results),
        "n_llm_calls": len(all_llm_results),
        "usage": {"drafter": drafter_usage, "critic": critic_usage},
        "op": "critique_loop",
    }


def _do_synthesize(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Merge multiple upstream step outputs into one via an LLM.

    Two input modes (pick one):

    1. Legacy list: `sources: [<step_id>, ...]` → each becomes a labeled
       section, prompt_template's `{combined}` + `{n_sources}` substitute.

    2. Typed named inputs: `inputs: {port_name: {from: step_id} | {literal: value}}` →
       each port name becomes a `{port_name}` placeholder in prompt_template
       AND system_prompt. Named join — clearer than positional `sources:`
       when the synthesizer needs to reason about specific upstream roles.

    Shared: model, [system_prompt, api_key_env_var, temperature, max_tokens].
    """
    materialized_at = _now_iso()
    inputs = _resolve_inputs(step, state)
    source_ids = step.get("sources") or []
    if not inputs and not source_ids:
        raise ValueError(
            "synthesize needs either `inputs: {port: {from: id}, ...}` or "
            "`sources: [step_id, ...]` (>=1 upstream)."
        )

    temperature = step.get("temperature", 0.0)

    if inputs:
        prompt_template = step.get(
            "prompt_template",
            # Default: label each input with its port name
            "\n\n".join(f"## {k}\n{{{k}}}" for k in inputs.keys()),
        )
        user_prompt = _substitute_ports(prompt_template, inputs)
        system_prompt = step.get("system_prompt")
        if system_prompt:
            system_prompt = _substitute_ports(system_prompt, inputs)
    else:
        parts = []
        for sid in source_ids:
            parts.append(f"--- {sid} ---\n{_get_source_text(state, sid)}")
        combined = "\n\n".join(parts)

        prompt_template = step.get(
            "prompt_template",
            "You have {n_sources} labeled sections below. Synthesize them into a single coherent response.\n\n{combined}",
        )
        user_prompt = prompt_template.replace("{combined}", combined).replace("{n_sources}", str(len(source_ids)))
        system_prompt = step.get("system_prompt")

    result = _completion(
        model=step["model"],
        system_prompt=system_prompt,
        user_prompt=user_prompt,
        api_key_env_var=step.get("api_key_env_var"),
        api_base_env_var=step.get("api_base_env_var"),
        temperature=temperature,
        max_tokens=step.get("max_tokens", 4096),
        reasoning_effort=step.get("reasoning_effort"),
        thinking_budget=step.get("thinking_budget"),
        prompt_caching=bool(step.get("prompt_caching", False)),
    )

    return {
        "text": result["content"],
        "sources_used": list(source_ids),
        "inputs_used": list(inputs.keys()) if inputs else None,
        "model": step["model"],
        "model_fingerprint": f"{step['model']}@t{temperature}",
        "materialized_at": materialized_at,
        "cost_usd": _sum_cost(result),
        "latency_ms": _sum_latency(result),
        "tokens_total": _sum_tokens(result),
        "n_llm_calls": 1,
        "usage": result["usage"],
        "op": "synthesize",
    }


# ── mcp_call op ──────────────────────────────────────────────────────

def _resolve_mcp_headers(cfg: Dict[str, Any], server_name: str) -> Dict[str, str]:
    """http/sse headers: `headers` = literal, `headers_env` = deferred env lookup."""
    import os
    headers: Dict[str, str] = {}
    import os as _hdr_os
    import re as _hdr_re
    for k, v in (cfg.get("headers") or {}).items():
        # "${ENV_VAR}" in a literal header is read from the env, e.g. Authorization: "Bearer ${MY_TOKEN}"
        # when the env var holds only the token.
        def _env_ref(m, _k=k):
            val = _hdr_os.environ.get(m.group(1))
            if val is None:
                raise ValueError(f"MCP server {server_name!r} header {_k!r} references env var {m.group(1)!r}, but it isn't set.")
            return val
        headers[k] = _hdr_re.sub(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}", _env_ref, str(v))
    for header_name, env_var in (cfg.get("headers_env") or {}).items():
        val = _env_get(env_var)
        if val is None:
            raise ValueError(
                f"MCP server {server_name!r} references env var {env_var!r} for header "
                f"{header_name!r}, but it isn't set."
            )
        headers[header_name] = val
    return headers


_re_tag_token = re.compile(r"\{tag\.([^{}]+)\}")


def _substitute_run_tags(value: Any, tags: Dict[str, str]) -> Any:
    """Substitute `{tag.<key>}` -- any Dagster run tag, including slash-namespaced keys like
    `slack/thread_ts` -- recursing through dicts/lists so a server's `env: {...}` can nest a
    tag reference anywhere. A tag that isn't set leaves the placeholder untouched (same
    graceful-fallback shape as litellm_agent's own `_substitute`/`{tag.<key>}`, which this
    mirrors), rather than silently substituting an empty string. Lets a Slack/Teams-triggered
    run hand its own identifiers (channel, thread, requester -- see
    sensors/slack_agent_request_sensor, which tags ids only, never free text) into an MCP
    server's subprocess env without ever putting message text in a tag -- previously only
    litellm_agent resolved these; routing it through `_resolve_mcp_server_cfg` makes it work
    for any agentic_pipeline step that uses an MCP server (mcp_call, tool_use_loop,
    plan.executor, route/conditional_route specialists)."""
    if isinstance(value, str):
        if not tags or "{tag." not in value:
            return value
        return _re_tag_token.sub(lambda m: str(tags[m.group(1)]) if m.group(1) in tags else m.group(0), value)
    if isinstance(value, dict):
        return {k: _substitute_run_tags(v, tags) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_substitute_run_tags(v, tags) for v in value)
    return value


def _resolve_mcp_server_cfg(cfg: Dict[str, Any], context, *, where: str) -> Dict[str, Any]:
    """Resolve a step-declared MCP server config -- either inline (today's shape: `name` +
    transport fields) or, when `server_resource_key` is set, from a shared MCPServerResource
    registered via a resources/mcp_server_resource component -- lets `mcp_call`/`tool_use_loop`
    steps (and `plan`'s `executor.mcp_servers`, which `tool_use_loop` also handles) share one
    registered server instead of repeating the same inline spec. Exactly one of the two is
    required; `where` names the op + step id in the error message.

    Also resolves `{tag.<key>}` in the server's own `env:` against this run's tags (see
    `_substitute_run_tags`), and `{run_id}` as litellm_agent does -- report_tools_server's and
    knowledge_search_server's `run_id_template` count on it: without it every run's files went to one
    folder named "{run_id}", where slack_reply and teams_reply never find them -- always a fresh dict, never mutating the step's static config,
    since that config is shared across every run of this asset."""
    resource_key = cfg.get("server_resource_key")
    has_inline = bool(cfg.get("name"))
    if bool(resource_key) == has_inline:
        raise ValueError(
            f"{where}: MCP server config requires exactly one of inline connection fields "
            f"(`name` + command/url/...) or `server_resource_key` (an MCPServerResource "
            f"component's resource_key); got {cfg!r}"
        )
    if resource_key:
        resolved = getattr(context.resources, resource_key).model_dump()
    else:
        resolved = cfg
    if isinstance(resolved.get("env"), dict):
        tags = dict(getattr(getattr(context, "run", None), "tags", None) or {})
        env = _substitute_run_tags(resolved["env"], tags)
        run_id = getattr(context, "run_id", None)
        if run_id:
            env = {k: v.replace("{run_id}", str(run_id)) if isinstance(v, str) else v for k, v in env.items()}
        resolved = {**resolved, "env": env}
    return resolved


def _collect_mcp_server_resource_keys(steps: List[Dict[str, Any]]) -> "set[str]":
    """Static union of every `server_resource_key` referenced by a `mcp_call` step's
    `server` or a `tool_use_loop` step's `mcp_servers` entries, across `steps` AND any
    `sub_pipeline` step's nested `steps:` (recursively -- a sub_pipeline can nest another
    sub_pipeline). Used to set `required_resource_keys` on the asset(s) that execute these
    steps, since the YAML is static at build_defs time even though which path (inline vs.
    shared resource) each entry takes is only read at materialization time.

    `plan` steps forward `executor.mcp_servers` into a synthetic `tool_use_loop` step dict
    at RUN time (see `_do_plan`), not via `self.steps`, so they are covered here too --
    `executor` is just a step-level dict, same as any other op's config.
    `route`/`conditional_route` specialists do the same with `specialists[].mcp_servers` (see
    `_run_specialist_completion`), so those are covered as well.

    `delegate` steps are NOT covered here: their MCP server comes from a DISCOVERED
    AgentCardComponent's `invocation.mcp_server`, not from this component's own step config.
    build_defs adds the keys those cards name.
    """
    keys: "set[str]" = set()
    for step in steps or []:
        server = step.get("server")
        if isinstance(server, dict) and server.get("server_resource_key"):
            keys.add(server["server_resource_key"])
        for entry in (step.get("mcp_servers") or []):
            if isinstance(entry, dict) and entry.get("server_resource_key"):
                keys.add(entry["server_resource_key"])
        if step.get("github_resource_key"):
            keys.add(step["github_resource_key"])
        for nested in [step.get("executor"), *(step.get("specialists") or [])]:
            for entry in ((nested.get("mcp_servers") or []) if isinstance(nested, dict) else []):
                if isinstance(entry, dict) and entry.get("server_resource_key"):
                    keys.add(entry["server_resource_key"])
        if step.get("op") == "sub_pipeline":
            keys |= _collect_mcp_server_resource_keys(step.get("steps") or [])
    return keys


def _collect_skill_resource_keys(steps: List[Dict[str, Any]]) -> "set[str]":
    """Static union of every `skill_keys` entry on a `tool_use_loop` step, across `steps`
    AND any `sub_pipeline` step's nested `steps:` (recursively -- a sub_pipeline can nest
    another sub_pipeline). Mirrors `_collect_mcp_server_resource_keys` exactly, for skills
    instead of MCP servers. Used both to set `required_resource_keys` on the asset(s) that
    execute these steps, and to stamp the `dagster-community/skill` tag.

    Only `tool_use_loop` steps carry `skill_keys` -- `mcp_call` is a single non-looping
    call, so there is no turn-by-turn "choose a skill" moment for it to apply to.
    """
    keys: "set[str]" = set()
    for step in steps or []:
        if step.get("op") == "tool_use_loop":
            for key in (step.get("skill_keys") or []):
                if isinstance(key, str):
                    keys.add(key)
        if step.get("op") == "sub_pipeline":
            keys |= _collect_skill_resource_keys(step.get("steps") or [])
    return keys


_PLACEHOLDER_RE = re.compile(r"\{[A-Za-z_][A-Za-z0-9_]*\}")


def _static_pipeline_checks(steps: List[Dict[str, Any]], source_config: Dict[str, Any]) -> List[str]:
    """Structural checks `build_defs`/`validate_pipeline` can make before ever running a step --
    these are drafts that parse fine (every field is individually valid) but are wrong at run
    time: no data reaches the model, a strict schema silently drops an item on one bad value,
    or a whole JSON list gets treated as a single document. Recurses into `sub_pipeline` steps
    the same way `_collect_skill_resource_keys` does.
    """
    problems: List[str] = []
    step_by_id = {s.get("id"): s for s in steps if s.get("id")}

    def _effective_source_id(step: Dict[str, Any]) -> str:
        src = step.get("source")
        if isinstance(src, str):
            return src
        for spec in (step.get("inputs") or {}).values():
            if isinstance(spec, dict) and isinstance(spec.get("from"), str):
                return spec["from"]
        return _ROOT_SOURCE_ID

    root_is_json_list = (
        source_config.get("kind") == "file"
        and isinstance(source_config.get("path"), str)
        # ".json" alone is ambiguous -- it's just as often a single object (e.g. one run's
        # evidence dict) as a list, so only ".jsonl" (JSON Lines, inherently one-record-per-line)
        # is a reliable static signal that the root source is a list of items.
        and source_config["path"].rstrip().lower().endswith(".jsonl")
    )

    for step in steps or []:
        sid = step.get("id") or "?"
        op = step.get("op")

        if op == "synthesize" and not step.get("sources") and not step.get("inputs"):
            problems.append(
                f"step {sid} (synthesize) reads no data: add sources: [step_ids] or "
                f"inputs: {{port: {{from: step_id}}}} -- a bare source: is ignored by synthesize."
            )

        if op in ("llm_call", "extract", "synthesize", "reduce"):
            templates: List[str] = []
            if op == "reduce":
                for field in ("initial_prompt_template", "fold_prompt_template"):
                    val = step.get(field)
                    if isinstance(val, str):
                        templates.append(val)
            else:
                val = step.get("prompt_template")
                if isinstance(val, str):
                    templates.append(val)
            for tpl in templates:
                if not _PLACEHOLDER_RE.search(tpl):
                    problems.append(
                        f"step {sid} ({op}) prompt_template has no {{...}} placeholder, so the step "
                        f"never sees its input and the model will invent an answer: add {{text}}, "
                        f"{{item}}, {{combined}}, {{items}}/{{prior}}, or a named {{port}}."
                    )

        if op == "map":
            map_tpl = step.get("prompt_template", "{item}")
            if isinstance(map_tpl, str):
                wrong_tokens = [tok for tok in ("{text}", "{combined}") if tok in map_tpl]
                if wrong_tokens and "{item}" not in map_tpl:
                    wrong_desc = " and ".join(wrong_tokens)
                    problems.append(
                        f"step {sid} (map) reads {wrong_desc}; a map step's placeholder is "
                        f"{{item}} (the current item), not {wrong_desc} -- that reads the WHOLE "
                        f"source text/list, repeated identically for every item, instead of the "
                        f"one item being processed. Replace with {{item}}."
                    )

        _map_omf = step.get("on_missing_field") if op == "map" else None
        if (
            op in ("map", "extract")
            and step.get("strict", True)
            and _map_omf not in ("default", "retry_once", "skip")
            and isinstance(step.get("output_schema"), dict)
        ):
            schema = step["output_schema"]
            props = schema.get("properties") or {}
            for field_name in (schema.get("required") or []):
                if (props.get(field_name) or {}).get("type") == "boolean":
                    fix = (
                        "Set on_missing_field: default|retry_once|skip, or use a string enum instead "
                        f"(e.g. '{field_name}_true'/'{field_name}_false')"
                        if op == "map" else
                        f"Use a string enum instead (e.g. '{field_name}_true'/'{field_name}_false'), or set strict: false"
                    )
                    problems.append(
                        f"step {sid} ({op}, strict) requires boolean field '{field_name}': a model "
                        f"that omits a false value fails the whole run. {fix}."
                    )

        if op in ("classify", "extract", "route", "conditional_route") and not (
            op in ("route", "conditional_route") and step.get("per_item")
        ):
            eff_source = _effective_source_id(step)
            producer = step_by_id.get(eff_source)
            source_is_list = (eff_source == _ROOT_SOURCE_ID and root_is_json_list) or (
                producer is not None
                and (
                    (producer.get("op") == "map" and producer.get("output_join") in ("jsonl", "records"))
                    or producer.get("op") == "group"
                )
            )
            if source_is_list and op in ("route", "conditional_route"):
                problems.append(
                    f"step {sid} ({op}) reads '{eff_source}', a JSON list: without per_item: true, "
                    f"{op} is batch-level -- it picks ONE specialist for the WHOLE list, which then "
                    f"answers every item (3 urgent tickets of different kinds all get the same "
                    f"specialist's answer). Set per_item: true to route one item at a time instead."
                )
            elif source_is_list:
                problems.append(
                    f"step {sid} ({op}) reads '{eff_source}', a JSON list: {op} treats the whole "
                    f"list as one document and returns a single label/extraction, not one per item. "
                    f"Use map instead (its prompt_template reads {{item}})."
                )

        if op == "sub_pipeline":
            problems.extend(
                _static_pipeline_checks(step.get("steps") or [], step.get("sub_source") or source_config)
            )

    return problems


def _safe_tag_value(value: str) -> str:
    """Dagster's tag-value validation only allows alphanumerics + '_'/'-'/'.', <=63 chars --
    a raw comma-joined list of skill_keys would otherwise crash build_defs with
    DagsterInvalidDefinitionError as soon as 2+ keys are configured (',' isn't allowed)."""
    v = re.sub(r"[^A-Za-z0-9_.\-]", "-", str(value))
    v = re.sub(r"-+", "-", v).strip("-")[:63]
    return v or "-"


def _validate_tool_args_against_schema(
    tool_args: Dict[str, Any], schema: Optional[Dict[str, Any]], tool_name: str
) -> None:
    """Validate rendered MCP tool_args against the tool's own real,
    server-declared `inputSchema` -- a required field on every MCP `Tool`
    (see mcp.types.Tool) -- before making the live call. Raises with the
    validation error pre-call instead of letting a mismatched call reach the
    server (a confusing live MCP error, or worse, silently-wrong data the
    server happens to tolerate)."""
    if not schema:
        return
    import jsonschema

    try:
        jsonschema.validate(instance=tool_args, schema=schema)
    except jsonschema.ValidationError as e:
        raise ValueError(
            f"delegate: tool_args for MCP tool {tool_name!r} failed its server's "
            f"declared inputSchema: {e.message} (path: {list(e.path)}). "
            f"Rendered args: {tool_args!r}"
        ) from e


async def _open_mcp_streamable_http(stack, url: str, headers: Optional[Dict[str, str]]):
    """Enter a streamable-HTTP MCP client on `stack`; returns (read, write). Works on mcp 1.x and 2.x.

    mcp 2.x removed `streamablehttp_client(url, headers=...)` (headers now ride on an `httpx2.AsyncClient` passed as
    `http_client=`) and yields a 2-tuple instead of 1.x's (read, write, get_session_id). mcp >=1.24 also has
    `streamable_http_client(url, http_client=...)`; older 1.x only has the deprecated `streamablehttp_client`."""
    try:
        from mcp.client.streamable_http import streamable_http_client
    except ImportError:  # older mcp 1.x
        from mcp.client.streamable_http import streamablehttp_client
        streams = await stack.enter_async_context(streamablehttp_client(url, headers=headers or None))
        return streams[0], streams[1]
    http_client = None
    if headers:
        from mcp.shared._httpx_utils import create_mcp_http_client  # httpx on 1.x, httpx2 on 2.x
        http_client = await stack.enter_async_context(create_mcp_http_client(headers=dict(headers)))
    streams = await stack.enter_async_context(streamable_http_client(url, http_client=http_client))
    return streams[0], streams[1]


# ── MCP client core (shared by mcp_call / tool_use_loop / delegate) ──────────
#
# One connect routine (`_mcp_connect`) serves discovery and calls on every transport (stdio / http / sse / fastmcp), so
# the transports cannot drift apart. Behaviour that is deliberate and tested (tests/test_mcp_client_*.py):
#   * every server entry takes `timeout_seconds` (default 300; bounds connect + handshake + the call, and a hung tool is
#     torn down: stdio subprocess terminated and reaped) and `startup_timeout_seconds` (default 60; bounds the MCP
#     `initialize` handshake of the SDK transports; for `type: fastmcp` only the overall timeout applies).
#   * failures surface as `MCPServerError` naming the server, transport and tool (a crash used to read just
#     "Connection closed" inside two nested ExceptionGroups). Config/validation/policy errors keep their own type.
#   * `tools/list` is followed through every `nextCursor` page; duplicate server names or colliding namespaced tool names
#     are rejected at discovery (they used to silently route calls to the wrong server).
#   * non-text content is never dumped into the text: text parts and embedded text resources are returned verbatim;
#     images, audio, binary resources and resource links become one-line placeholders and are listed in `content_parts`.
#   * a tool-level failure (isError) is a normal result with `is_error: True` on every transport (fastmcp's client
#     raises by default; we ask it not to).
# A stdio server is started per call (the loop reconnects each time), so a stateful server does not keep state between
# calls; the command line is logged without its arguments because they may carry secrets.

_MCP_DEFAULT_TIMEOUT_S = 300.0
_MCP_DEFAULT_STARTUP_TIMEOUT_S = 60.0
_MCP_MAX_LIST_PAGES = 1000


class MCPServerError(RuntimeError):
    """An MCP server connection / call failed; the message names the server, transport and operation."""


def _mcp_seconds(server_cfg: Dict[str, Any], key: str, default: float) -> Optional[float]:
    raw = server_cfg.get(key, default)
    if raw is None:
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError):
        raise ValueError(f"MCP server {server_cfg.get('name') or 'server'!r}: {key} must be a number of seconds, got {raw!r}")
    if val <= 0:
        raise ValueError(f"MCP server {server_cfg.get('name') or 'server'!r}: {key} must be > 0, got {raw!r}")
    return val


def _mcp_leaf(exc: BaseException) -> BaseException:
    while isinstance(exc, _BaseExceptionGroup) and exc.exceptions:
        exc = exc.exceptions[0]
    return exc


def _mcp_wrap_errors(server_cfg: Dict[str, Any], what: str, exc: BaseException) -> BaseException:
    """The exception to raise for `exc` raised while talking to a server: config/validation/policy errors keep their type
    (their message already says what is wrong); everything else becomes an MCPServerError that names the server."""
    leaf = _mcp_leaf(exc)
    if isinstance(leaf, (ValueError, ImportError, PolicyViolation, MCPServerError, KeyboardInterrupt, SystemExit)):
        return leaf
    name = server_cfg.get("name") or "server"
    transport = server_cfg.get("type", "stdio")
    if isinstance(leaf, TimeoutError) and not str(leaf):
        limit = _mcp_seconds(server_cfg, "timeout_seconds", _MCP_DEFAULT_TIMEOUT_S)
        return MCPServerError(f"MCP server {name!r} ({transport}): {what} timed out after {limit:g}s (timeout_seconds)")
    detail = str(leaf) or repr(leaf)
    hint = ""
    if "Connection closed" in detail:
        hint = " -- the server process exited or closed the connection (crashed?)"
    return MCPServerError(f"MCP server {name!r} ({transport}): {what} failed: {type(leaf).__name__}: {detail}{hint}")


def _mcp_content_parts(content: Any) -> "tuple[str, List[Dict[str, Any]]]":
    """Flatten a CallToolResult's content list -> (text, [{type, mime?, bytes?, omitted}]). Text and embedded text resources
    pass through; non-text parts become explicit one-line placeholders instead of `str(part)` (which dumped whole base64
    payloads, or the repr of the model, into the text an LLM then reads)."""
    texts: List[str] = []
    summary: List[Dict[str, Any]] = []
    for c in content or []:
        ctype = _mcp_field(c, "type", None) or type(c).__name__
        txt = _mcp_field(c, "text", None)
        if ctype == "text" or (txt is not None and ctype not in ("resource",)):
            texts.append(txt if txt is not None else "")
            summary.append({"type": "text", "chars": len(txt or ""), "omitted": False})
        elif ctype in ("image", "audio"):
            data = _mcp_field(c, "data", "") or ""
            mime = _mcp_field(c, "mimeType", None) or "unknown"
            size = len(data) * 3 // 4
            texts.append(f"[{ctype} omitted: {mime}, ~{size} bytes]")
            summary.append({"type": ctype, "mime": mime, "bytes": size, "omitted": True})
        elif ctype == "resource":
            res = _mcp_field(c, "resource", None)
            uri = str(_mcp_field(res, "uri", "") or "") if res is not None else ""
            mime = (_mcp_field(res, "mimeType", None) if res is not None else None) or "unknown"
            rtext = _mcp_field(res, "text", None) if res is not None else None
            if rtext is not None:
                texts.append(rtext)
                summary.append({"type": "resource", "uri": uri, "mime": mime, "chars": len(rtext), "omitted": False})
            else:
                blob = (_mcp_field(res, "blob", "") if res is not None else "") or ""
                size = len(blob) * 3 // 4
                texts.append(f"[binary resource omitted: {uri} ({mime}, ~{size} bytes)]")
                summary.append({"type": "resource", "uri": uri, "mime": mime, "bytes": size, "omitted": True})
        elif ctype == "resource_link":
            uri = str(_mcp_field(c, "uri", "") or "")
            texts.append(f"[resource_link: {uri} ({_mcp_field(c, 'name', '') or ''})]")
            summary.append({"type": "resource_link", "uri": uri, "omitted": True})
        else:
            texts.append(f"[unsupported content type {ctype!r} omitted]")
            summary.append({"type": str(ctype), "omitted": True})
    return "\n".join(texts), summary


class _McpConn:
    """Uniform handle over an SDK ClientSession or a fastmcp Client."""

    def __init__(self, kind: str, obj: Any):
        self.kind, self.obj = kind, obj

    async def list_tools(self) -> List[Any]:
        if self.kind == "fastmcp":
            # fastmcp 3.x/4.x `list_tools()` follows nextCursor itself (it has `max_pages`); fastmcp 2.x returns ONLY the first page and
            # its `list_tools_mcp()` takes no cursor, so there we page through the underlying SDK session ourselves (found by the weekly
            # canary: a server with 21 tools in pages of 4 yielded 4 tools on 2.14.7).
            import inspect
            if "max_pages" not in inspect.signature(self.obj.list_tools).parameters and getattr(self.obj, "session", None) is not None:
                return await _McpConn("sdk", self.obj.session).list_tools()
            res = await self.obj.list_tools()
            return list(getattr(res, "tools", None) or res or [])
        tools: List[Any] = []
        cursor = None
        seen = set()
        for _ in range(_MCP_MAX_LIST_PAGES):
            if cursor is None:
                res = await self.obj.list_tools()
            else:
                try:
                    from mcp.types import PaginatedRequestParams
                    res = await self.obj.list_tools(params=PaginatedRequestParams(cursor=cursor))
                except (ImportError, TypeError):  # old 1.x: list_tools(cursor=...)
                    res = await self.obj.list_tools(cursor)
            tools.extend(getattr(res, "tools", None) or [])
            cursor = _mcp_field(res, "nextCursor", None)
            if not cursor:
                return tools
            if cursor in seen:
                raise MCPServerError(f"tools/list pagination loops (cursor {cursor!r} repeated)")
            seen.add(cursor)
        raise MCPServerError(f"tools/list returned more than {_MCP_MAX_LIST_PAGES} pages")

    async def call_tool(self, tool_name: str, tool_args: Dict[str, Any], meta: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """-> {text, parts, structured, is_error} for every transport.

        meta (MCP's own out-of-band request metadata, NOT a tool argument -- a server reads it
        via Context.request_context.meta) carries dagster_run_id, same as litellm_agent already
        sends on every call, so a ledger-aware tool server can record which Dagster run a write
        action belongs to. Defensively dropped (TypeError fallback) against an installed
        mcp/fastmcp version too old to accept it."""
        if self.kind == "fastmcp":
            try:
                try:
                    res = await self.obj.call_tool(tool_name, tool_args, raise_on_error=False, meta=meta)
                except TypeError:  # old fastmcp missing raise_on_error and/or meta
                    try:
                        res = await self.obj.call_tool(tool_name, tool_args, meta=meta)
                    except TypeError:
                        res = await self.obj.call_tool(tool_name, tool_args)
            except Exception as e:  # noqa: BLE001
                if type(e).__name__ == "ToolError":
                    return {"text": str(e), "parts": [{"type": "text", "chars": len(str(e)), "omitted": False}],
                            "structured": None, "is_error": True}
                raise
        else:
            try:
                res = await self.obj.call_tool(tool_name, tool_args, meta=meta)
            except TypeError:  # old mcp SDK missing meta
                res = await self.obj.call_tool(tool_name, tool_args)
        content = _mcp_field(res, "content", None)
        if content is None and not isinstance(res, dict) and not hasattr(res, "content"):
            raise MCPServerError(f"tool {tool_name!r} returned {type(res).__name__}, not a tool result (server asked for input / task claim?)")
        text, parts = _mcp_content_parts(content)
        structured = _mcp_field(res, "structuredContent", None)
        if not any(not p["omitted"] for p in parts) and structured is not None:  # structured-only (or only non-text parts)
            text = "\n".join(x for x in (text, json.dumps(structured, default=str)) if x)
        return {"text": text, "parts": parts, "structured": structured, "is_error": bool(_mcp_field(res, "isError", False))}


def _mcp_fastmcp_urls_check(url: Optional[str], config: Any) -> None:
    """Policy network.allow_hosts for `type: fastmcp` (url and every url in an inline mcp.json-style config)."""
    if url:
        _pol_url(url)
    if isinstance(config, dict):
        for entry in (config.get("mcpServers") or {}).values():
            if isinstance(entry, dict) and entry.get("url"):
                _pol_url(entry["url"])


async def _mcp_connect(stack, server_cfg: Dict[str, Any], log) -> _McpConn:
    """Start/attach to the configured server on `stack` (closed when the stack exits) and complete the MCP handshake."""
    import anyio

    name = server_cfg.get("name") or "server"
    transport = server_cfg.get("type", "stdio")
    startup = _mcp_seconds(server_cfg, "startup_timeout_seconds", _MCP_DEFAULT_STARTUP_TIMEOUT_S)

    async def _handshake(session) -> None:
        try:
            with anyio.fail_after(startup):
                await session.initialize()
        except TimeoutError:
            raise MCPServerError(
                f"MCP server {name!r} ({transport}): no response to the MCP initialize handshake within {startup:g}s "
                f"(startup_timeout_seconds)") from None

    if transport == "stdio":
        from mcp import ClientSession, StdioServerParameters
        from mcp.client.stdio import stdio_client

        cmd = server_cfg.get("command") or []
        if not cmd:
            raise ValueError(f"MCP server {name!r} is stdio but command is empty.")
        if isinstance(cmd, str):
            # Common LLM-composed mistake: `command: "npx -y @foo"` (string) rather than the required list form.
            raise ValueError(
                f"MCP server {name!r} `command:` must be a LIST of "
                f"strings, got a bare string: {cmd!r}. Use YAML list "
                f"syntax: `command: [npx, -y, \"@modelcontextprotocol/server-github\"]` "
                f"or the block form: `command:\\n  - npx\\n  - -y\\n  - \"@...\"`."
            )
        # Forward the full parent-process environment (or, under policy.env.allow, only the allowed vars + a minimal
        # baseline): without an explicit env the mcp library applies a tight whitelist and silently strips tokens the
        # server needs. YAML `env:` values override inherited ones.
        params = StdioServerParameters(command=cmd[0], args=list(cmd[1:]), env=_mcp_subprocess_env(server_cfg.get("env")))
        log.info(f"[mcp:{name}] starting stdio server: {cmd[0]} (+{len(cmd) - 1} arg(s))")
        read, write = await stack.enter_async_context(stdio_client(params))
        session = await stack.enter_async_context(ClientSession(read, write))
        await _handshake(session)
        return _McpConn("sdk", session)
    if transport in ("http", "streamable_http", "streamable-http"):
        from mcp import ClientSession

        url = server_cfg.get("url")
        if not url:
            raise ValueError(f"MCP server {name!r} is http but url is empty.")
        headers = _resolve_mcp_headers(server_cfg, name)
        _pol_url(url)
        read, write = await _open_mcp_streamable_http(stack, url, headers)
        session = await stack.enter_async_context(ClientSession(read, write))
        await _handshake(session)
        return _McpConn("sdk", session)
    if transport == "sse":
        from mcp import ClientSession
        from mcp.client.sse import sse_client

        url = server_cfg.get("url")
        if not url:
            raise ValueError(f"MCP server {name!r} is sse but url is empty.")
        headers = _resolve_mcp_headers(server_cfg, name)
        _pol_url(url)
        read, write = await stack.enter_async_context(sse_client(url, headers=headers or None))
        session = await stack.enter_async_context(ClientSession(read, write))
        await _handshake(session)
        return _McpConn("sdk", session)
    if transport == "fastmcp":
        # FastMCP client: auto transport detection (URL or inline `mcp.json`-style `config` dict), bearer auth.
        try:
            from fastmcp import Client as FastMCPClient
        except ImportError as e:
            raise ImportError("type: fastmcp requires the fastmcp package: pip install 'fastmcp>=2.0'") from e
        url = server_cfg.get("url")
        config = server_cfg.get("config")  # optional inline mcp.json-style dict
        headers = _resolve_mcp_headers(server_cfg, name)
        bearer_env = server_cfg.get("bearer_env")  # `bearer_env: MCP_TOKEN` -> `Authorization: Bearer <value>` at call time
        if bearer_env and _env_get(bearer_env):
            headers = {**(headers or {}), "Authorization": f"Bearer {_require_env(bearer_env)}"}
        if not config and not url:
            raise ValueError(f"MCP server {name!r} is fastmcp but neither `url` nor `config` is set.")
        _mcp_fastmcp_urls_check(url, config)
        if config:
            client_ctx = FastMCPClient(config)
        elif headers:
            # headers need an explicit transport object; pick it the way fastmcp's own URL inference does (a path ending in
            # /sse is an SSE endpoint -- forcing streamable-http on it failed with "Server returned an error response")
            from urllib.parse import urlparse as _up
            from fastmcp.client.transports import SSETransport, StreamableHttpTransport
            _tcls = SSETransport if _up(url).path.rstrip("/").endswith("/sse") else StreamableHttpTransport
            client_ctx = FastMCPClient(_tcls(url=url, headers=headers))
        else:
            client_ctx = FastMCPClient(url)
        log.info(f"[mcp:{name}] fastmcp client connecting to {url or 'inline config'}")
        client = await stack.enter_async_context(client_ctx)
        return _McpConn("fastmcp", client)
    raise ValueError(f"MCP server {name!r} has unknown transport: {transport!r}")


async def _call_mcp_tool_async(
    *,
    log,
    server_cfg: Dict[str, Any],
    tool_name: str,
    tool_args: Dict[str, Any],
    parse_as: str,
    validate_input_schema: bool = False,
    run_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Async MCP tool call over stdio / http / sse / fastmcp (see the client-core note above for the contract).

    Returns {value, raw, is_error, kind, content_parts, structured_content}.

    validate_input_schema: when True, lists the server's tools, finds `tool_name`'s real inputSchema, and validates
    `tool_args` against it before calling. Only set True by `delegate` (a dynamically-picked agent might have a
    tool_args_template that doesn't actually match the real tool) -- `mcp_call` passes hand-authored, already-tested
    tool_args, so it keeps the prior behavior (False) by default.

    run_id: the Dagster run's id, sent as request _meta {dagster_run_id: run_id} -- same mechanism
    litellm_agent already uses so a ledger-aware tool server (github_pr_tools, linear_ticket_tools)
    can key a practice-mode/outcome ledger entry on the real run. Without this, mcp_call and
    tool_use_loop steps call tools "anonymously": the server has no run id to key a ledger entry
    on, so it silently writes nothing (or writes under no run at all).
    """
    import anyio
    from contextlib import AsyncExitStack

    timeout = _mcp_seconds(server_cfg, "timeout_seconds", _MCP_DEFAULT_TIMEOUT_S)
    try:
        with anyio.fail_after(timeout):
            async with AsyncExitStack() as stack:
                conn = await _mcp_connect(stack, server_cfg, log)
                if validate_input_schema:
                    tool_list = await conn.list_tools()
                    matching = next((t for t in tool_list if _mcp_field(t, "name", None) == tool_name), None)
                    if matching is None:
                        available = [_mcp_field(t, "name", None) for t in tool_list]
                        raise ValueError(
                            f"MCP server {server_cfg.get('name') or 'server'!r} has no tool named {tool_name!r} -- available: {available}"
                        )
                    _validate_tool_args_against_schema(tool_args, _mcp_field(matching, "inputSchema", None), tool_name)
                meta = {"dagster_run_id": run_id} if run_id else None
                res = await conn.call_tool(tool_name, tool_args, meta=meta)
    except (Exception, _BaseExceptionGroup) as e:  # noqa: BLE001
        wrapped = _mcp_wrap_errors(server_cfg, f"tool {tool_name!r}", e)
        if wrapped is e:
            raise
        raise wrapped from e
    raw = res["text"]
    is_error = res["is_error"]
    extra = {"content_parts": res["parts"], "structured_content": res["structured"]}
    if parse_as == "text":
        return {"value": raw, "raw": raw, "is_error": is_error, "kind": "text", **extra}
    if parse_as in ("json", "auto"):
        try:
            value = json.loads(raw)
            return {"value": value, "raw": raw, "is_error": is_error, "kind": "json", **extra}
        except (json.JSONDecodeError, ValueError):
            if parse_as == "json":
                raise
            return {"value": raw, "raw": raw, "is_error": is_error, "kind": "text", **extra}
    return {"value": raw, "raw": raw, "is_error": is_error, "kind": "text", **extra}


def _mcp_call_first_leaf(eg: "_BaseExceptionGroup") -> BaseException:
    """Recursively unwrap nested anyio ExceptionGroups (mcp lib nests session-level and
    stdio_client-level task groups) so the real underlying error -- subprocess exit, MCP
    protocol error, tool-arg validation -- surfaces instead of a generic "unhandled errors
    in a TaskGroup"."""
    exc: BaseException = eg
    while isinstance(exc, _BaseExceptionGroup) and exc.exceptions:
        exc = exc.exceptions[0]
    return exc


def _do_mcp_call(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Direct MCP tool call — no LLM, deterministic step in the pipeline.

    server: {name, type: stdio|http|sse|fastmcp, command|url, env|headers|headers_env} OR
            {server_resource_key: <an MCPServerResource component's resource_key>} to share
            one registered server across steps/components instead of declaring it inline --
            exactly one of the two is required.
    mcp_tool_name: <tool name as the MCP server exposes it>
    tool_args: {arg_name: value}      (string values are `{text}`-templated against source,
               plus `{item}` / `{item.field}` per-item below)
    parse_as: 'auto' | 'json' | 'text'  (default 'auto')

    Use for the "fetch grounding data before the LLM specialists fan out"
    pattern — swap a URL/file `source:` for a first-class MCP step so the
    fetch is a Dagster asset with lineage + metadata. Also the deterministic
    "file one thing per finding" pattern: a step upstream decides on 0-N
    items (e.g. an LLM step whose output is a JSON array of findings); this
    step calls the tool once per item, so filing can never be skipped the
    way a free-text prompt instruction can be.

    per_item (default false): source's text is parsed as a list (same rule map/route/
    invoke_component use: a JSON array, a dict with a data/items/results/values list, or (if none of those match) a dict with exactly one list-valued key under any name, else
    non-empty lines) and this calls the tool once PER ITEM instead of once for the whole
    batch, substituting `{item}` (whole item) / `{item.field}` (one key, when the item is a
    JSON object -- a missing field is that item's own isolated error, not a step-wide failure)
    into tool_args for each. max_concurrent thread-pools the
    per-item calls (default 1, sequential); output_join ('newlines' default | 'jsonl' |
    'none' | 'records') shapes the joined `text`, same meaning as map's/route's. A single
    item's call raising doesn't abort the rest -- that item's entry carries is_error: true +
    error instead, and n_errors on the overall result counts them; an empty list makes zero
    calls (n_items: 0), not an error.
    """
    import asyncio
    import os

    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""

    inputs = _resolve_inputs(step, state)

    server_cfg = step.get("server") or {}
    if not server_cfg:
        raise ValueError("mcp_call requires `server: {name, type, ...}` or `server: {server_resource_key: <key>}`")
    server_cfg = _resolve_mcp_server_cfg(server_cfg, context, where=f"mcp_call step {step.get('id')!r}")
    tool_name = step.get("mcp_tool_name")
    if not tool_name:
        raise ValueError("mcp_call requires `mcp_tool_name: <name-on-the-server>`")
    parse_as = step.get("parse_as", "auto")
    per_item = bool(step.get("per_item", False))

    # {partition_key} + {partition.<name>} were already substituted deep in
    # `step` at dispatch time (see _run_step). {text} + {port_name} (+ {item}
    # / {item.field} for per_item) are per-op.
    def _resolve_args(item: Any = None, has_item: bool = False) -> Dict[str, Any]:
        raw_args = step.get("tool_args") or {}
        resolved: Dict[str, Any] = {}
        item_str = (json.dumps(item) if not isinstance(item, str) else item) if has_item else None

        def _item_field(m: "re.Match") -> str:
            path = m.group(1)
            cur = item
            for part in path.split("."):
                if isinstance(cur, dict) and part in cur:
                    cur = cur[part]
                else:
                    raise ValueError(
                        f"mcp_call per_item: tool_args references '{{item.{path}}}' but this item "
                        f"has no field {part!r} (item={item!r})"
                    )
            return cur if isinstance(cur, str) else json.dumps(cur, default=str)

        for k, v in raw_args.items():
            if isinstance(v, str):
                v = v.replace("{text}", src_text)
                if has_item:
                    v = re.sub(r"\{item\.([a-zA-Z0-9_.]+)\}", _item_field, v)
                    v = v.replace("{item}", item_str)
                v = _substitute_ports(v, inputs)
                resolved[k] = v
            else:
                resolved[k] = v
        return resolved

    def _call_once(tool_args: Dict[str, Any]) -> Dict[str, Any]:
        _p = _pol()
        if _p is not None:
            _refusal = _p.guard_tool(f"{server_cfg.get('name', 'mcp')}__{tool_name}", tool_name, tool_args)
            if _refusal:
                raise PolicyViolation(f"[policy:tools] mcp_call step {step.get('id')!r}: {_refusal}")
        _note_tool_call()
        t0 = time.time()
        result = asyncio.run(
            _call_mcp_tool_async(
                log=context.log,
                server_cfg=server_cfg,
                tool_name=tool_name,
                tool_args=tool_args,
                parse_as=parse_as,
                run_id=getattr(context, "run_id", None),
            )
        )
        latency_ms = int((time.time() - t0) * 1000)
        # Stringify JSON value so downstream steps' `source: <this step id>`
        # can consume it as text.
        text = json.dumps(result["value"], indent=2, default=str) if result["kind"] == "json" else result["raw"]
        if result["is_error"]:
            context.log.warning(
                f"[mcp_call:{step.get('id')}] server returned isError=True; treating as failure"
            )
        return {
            "text": text,
            "raw": result["raw"],
            "value": result["value"],
            "kind": result["kind"],
            "is_error": result["is_error"],
            "content_parts": result.get("content_parts", []),
            "tool_args_resolved": tool_args,
            "latency_ms": latency_ms,
        }

    if not per_item:
        resolved_args = _resolve_args()
        context.log.info(
            f"[mcp_call:{step.get('id')}] tool={tool_name} args={resolved_args}"
        )
        try:
            out = _call_once(resolved_args)
        except _BaseExceptionGroup as eg:
            inner = _mcp_call_first_leaf(eg)
            context.log.error(
                f"[mcp_call:{step.get('id')}] failed: {type(inner).__name__}: {inner}"
            )
            raise inner from eg
        return {
            "text": out["text"],
            "raw": out["raw"],
            "value": out["value"],
            "kind": out["kind"],
            "is_error": out["is_error"],
            "content_parts": out["content_parts"],
            "tool_name": tool_name,
            "server_name": server_cfg.get("name") or "server",
            "transport": server_cfg.get("type", "stdio"),
            "tool_args_resolved": out["tool_args_resolved"],
            "materialized_at": materialized_at,
            "latency_ms": out["latency_ms"],
            "op": "mcp_call",
        }

    # ── per_item ──────────────────────────────────────────────────────────
    items = _parse_items(src_text)
    if not items:
        context.log.warning(f"[mcp_call:{step.get('id', '?')}] per_item: no items parsed from source")
    max_concurrent = int(step.get("max_concurrent", 1))
    output_join = step.get("output_join", "newlines")

    def _process_item(index_and_item):
        i, item = index_and_item
        try:
            resolved_args = _resolve_args(item=item, has_item=True)
            out = _call_once(resolved_args)
            return i, {
                "item": item,
                "text": out["text"],
                "is_error": out["is_error"],
                "value": out["value"],
                "kind": out["kind"],
                "tool_args_resolved": out["tool_args_resolved"],
            }
        except _BaseExceptionGroup as eg:
            inner = _mcp_call_first_leaf(eg)
            context.log.error(f"[mcp_call:{step.get('id', '?')}] item {item!r} failed: {type(inner).__name__}: {inner}")
            return i, {"item": item, "text": "", "is_error": True, "error": f"{type(inner).__name__}: {inner}", "tool_args_resolved": None}
        except Exception as e:
            context.log.error(f"[mcp_call:{step.get('id', '?')}] item {item!r} failed: {type(e).__name__}: {e}")
            return i, {"item": item, "text": "", "is_error": True, "error": f"{type(e).__name__}: {e}", "tool_args_resolved": None}

    results: List[Any] = [None] * len(items)
    context.log.info(f"[mcp_call:{step.get('id', '?')}] per_item: {len(items)} item(s) × max_concurrent={max_concurrent} tool={tool_name}")

    if max_concurrent > 1 and len(items) > 1:
        from concurrent.futures import ThreadPoolExecutor
        _cctx = contextvars.copy_context()  # workers must see the active policy + spend counters
        with ThreadPoolExecutor(max_workers=max_concurrent) as pool:
            for i, entry in pool.map(lambda pair: _cctx.copy().run(_process_item, pair), enumerate(items)):
                results[i] = entry
    else:
        for pair in enumerate(items):
            i, entry = _process_item(pair)
            results[i] = entry

    n_errors = sum(1 for r in results if r and r.get("is_error"))
    return {
        "text": _join_per_item_route_results(results, output_join),
        "items": results,
        "n_items": len(items),
        "n_errors": n_errors,
        "tool_name": tool_name,
        "server_name": server_cfg.get("name") or "server",
        "transport": server_cfg.get("type", "stdio"),
        "materialized_at": materialized_at,
        "op": "mcp_call",
    }


# ── tool_use_loop op ────────────────────────────────────────────────
#
# Open-ended tool-use loop — LLM picks a tool, tool runs, LLM sees the
# result, picks the next tool, ..., emits a final answer. Bounded by
# `max_iterations`. Tools come from MCP servers declared on the step.
#
# This is the shape LangGraph is known for, done as a first-class Dagster
# asset: one asset materializes, containing the final answer + the full
# tool-call trajectory in metadata. Cost/latency/tokens are rolled up
# across every LLM call + tool call in the loop.


def _mcp_field(obj: Any, key: str, default: Any = None) -> Any:
    """Read `key` (camelCase) from an MCP SDK object or dict. mcp 2.x renamed model attributes to snake_case
    (`inputSchema`->`input_schema`, `isError`->`is_error`, `structuredContent`->`structured_content`) and the models
    have no dict-style `.get`; fastmcp-client variants may return plain dicts."""
    if isinstance(obj, dict):
        return obj.get(key, default)
    import re
    snake = re.sub(r"(?<!^)(?=[A-Z])", "_", key).lower()
    for k in (key, snake):  # mcp 1.x models expose camelCase (inputSchema/isError); mcp 2.x snake_case (input_schema/is_error)
        val = getattr(obj, k, None)
        if val is not None:
            return val
    return default


async def _discover_mcp_tools_async(
    log, mcp_servers: List[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """For each configured MCP server, connect + list_tools() (following every `nextCursor` page) + capture
    the JSON schema for each. Returns a flat list of
    `{server, name, description, input_schema}` — the `server` field lets
    us route tool calls back to the right MCP client during the loop.

    Server names must be unique (calls are routed by name) and so must the namespaced `{server}__{tool}` names; a
    clash raises ValueError at discovery instead of silently routing calls to the wrong server.
    """
    import anyio
    from contextlib import AsyncExitStack

    names: List[str] = [s.get("name") or "server" for s in mcp_servers]
    dups = sorted({n for n in names if names.count(n) > 1})
    if dups:
        raise ValueError(
            f"duplicate MCP server name(s) {dups}: calls are routed by server name, so each entry in mcp_servers "
            f"needs a distinct `name:`")
    tools: List[Dict[str, Any]] = []
    namespaced_seen: Dict[str, str] = {}
    for server_cfg in mcp_servers:
        name = server_cfg.get("name") or "server"
        transport = server_cfg.get("type", "stdio")
        log.info(f"[tool_use_loop] discovering tools on {name!r} ({transport})")
        try:
            with anyio.fail_after(_mcp_seconds(server_cfg, "timeout_seconds", _MCP_DEFAULT_TIMEOUT_S)):
                async with AsyncExitStack() as stack:
                    conn = await _mcp_connect(stack, server_cfg, log)
                    listed = await conn.list_tools()
        except (Exception, _BaseExceptionGroup) as e:  # noqa: BLE001
            wrapped = _mcp_wrap_errors(server_cfg, "tool discovery (tools/list)", e)
            if wrapped is e:
                raise
            raise wrapped from e
        for t in listed:
            tname = _mcp_field(t, "name", "")
            ns = f"{name}__{tname}"
            if ns in namespaced_seen:
                raise ValueError(
                    f"MCP tool name collision: {ns!r} is produced by both server {namespaced_seen[ns]!r} and server {name!r} "
                    f"(namespacing is `<server name>__<tool name>`); rename a server")
            namespaced_seen[ns] = name
            tools.append({
                "server": name,
                "name": tname,
                "description": _mcp_field(t, "description", "") or "",
                "input_schema": _mcp_field(t, "inputSchema", None) or {"type": "object", "properties": {}},
                "safe_to_repeat": any(_mcp_field(_mcp_field(t, "annotations", None) or {}, h, None) is True for h in ("readOnlyHint", "idempotentHint")),
            })
    return tools


def _tool_matches_allowed(bare_name: str, namespaced_name: str, patterns: List[str]) -> bool:
    """allowed_tools matching: accepts EITHER the bare tool name (`read_file`) or the
    server-namespaced name (`repo_tools_gh__read_file`) the model actually sees and
    required_tool_calls already matches against, with fnmatch '*' globs on either form --
    so allowed_tools can be written the same way litellm_agent's own allowed_tools already
    is (namespaced, with globs) without silently matching nothing."""
    return any(fnmatch.fnmatch(bare_name, p) or fnmatch.fnmatch(namespaced_name, p) for p in patterns)


def _unmatched_allowed_tool_patterns(mcp_tools: List[Dict[str, Any]], allowed: List[str]) -> List[str]:
    """allowed_tools entries that match zero discovered tools (by either bare or namespaced
    name) -- a typo'd or wrong-form entry should be a loud, debuggable error, not a silently
    empty effective tool list."""
    all_names = []
    for t in mcp_tools:
        all_names.append(t["name"])
        all_names.append(f"{t['server']}__{t['name']}")
    return [p for p in allowed if not any(fnmatch.fnmatch(n, p) for n in all_names)]


def _mcp_tools_to_openai_schema(
    mcp_tools: List[Dict[str, Any]], allowed: Optional[List[str]]
) -> List[Dict[str, Any]]:
    """MCP tool defs → OpenAI-style tool_call schema. Namespaces the tool
    name with `{server}__{name}` so the loop can route the call back
    without ambiguity when two servers expose tools of the same name."""
    schemas = []
    for t in mcp_tools:
        namespaced = f"{t['server']}__{t['name']}"
        if allowed and not _tool_matches_allowed(t["name"], namespaced, allowed):
            continue
        schemas.append({
            "type": "function",
            "function": {
                "name": namespaced,
                "description": t["description"] or "",
                "parameters": t["input_schema"] or {"type": "object", "properties": {}},
            },
        })
    return schemas


def _missing_required_tool_groups(called_names: "List[tuple[str, str]]", required_tool_calls: List[Any]) -> List[Any]:
    """required_tool_calls: each entry is a single pattern (required) or a list of patterns (an
    'any of' group). `called_names` is `[(bare_name, namespaced_name), ...]` for every tool actually
    called (whether it errored or not) -- matched via the SAME `_tool_matches_allowed` helper
    `allowed_tools` already uses, so a bare, unnamespaced pattern ("open_issue") matches a real call
    to the namespaced tool ("svc__open_issue") the same way an allowed_tools entry already does,
    instead of only ever matching the fully-namespaced form (the inconsistency this fixes: before
    this, a required_tool_calls pattern was fnmatch'd ONLY against the namespaced name, via a second,
    separate matching function -- a bare pattern silently never matched anything a real tool_use_loop
    ever calls). Returns the entries never satisfied by any called tool."""
    missing = []
    for entry in required_tool_calls:
        patterns = entry if isinstance(entry, list) else [entry]
        if not any(_tool_matches_allowed(bare, namespaced, patterns) for bare, namespaced in called_names):
            missing.append(entry)
    return missing


def _required_tools_reminder_text(missing: List[Any]) -> str:
    parts = [("one of: " + ", ".join(g)) if isinstance(g, list) else g for g in missing]
    return (
        "Before finishing, you still need to call: " + "; ".join(parts) + ". "
        "Call the required tool(s) now, then give your final answer."
    )


# ── Finished calls: a tool-using step that is cut off doesn't start over ─────────────────────────────────────
#
# Every finished model call and tool call of a `tool_use_loop` is one small file, in a folder that belongs to the run AND to what
# continues it: a Dagster retry, a re-execution from failure, the next attempt of an approved run. Doing the step again reads
# them back in order and goes on with the first call that isn't there. A new run (also "re-execute all") starts fresh, and the
# folder goes when the run is done. Layout: <dir>/agentic_calls/<run it started with>/<step + what it was asked>-<n>/{m1,t1.0,...}.json

_CALLS_SETTING: "contextvars.ContextVar[Dict[str, Any]]" = contextvars.ContextVar("agentic_finished_calls", default={})
_CALLS_KEEP_DAYS = 7  # what a run that was never continued leaves behind
_CALLS_SEEN: Dict[Any, int] = {}
_CALLS_LOCK = threading.Lock()
_CALL_CUT_OFF = ("ERROR: this call was cut off before its result arrived. It may or may not have gone through. "
                 "Check that before you do it again. If you can't check, say so in your answer.")


def _calls_run(context) -> Optional[str]:
    """The run whose finished calls count: its own, or the one it continues."""
    run, instance = getattr(context, "run", None), getattr(context, "instance", None)
    if run is None or instance is None:
        return None
    for _ in range(50):
        tags = run.tags or {}
        if tags.get(_PARK_TAG_CHECKPOINT):
            return _approval_key(f"{tags[_PARK_TAG_CHECKPOINT]}.{tags.get(_PARK_TAG_OF_RUN)}")
        tagged = tags.get("dagster/parent_run_id")
        parent = tagged or getattr(run, "parent_run_id", None)
        # "Re-execute all" carries the parent tag and none of these. A re-execution started from Python carries no tags at all and
        # doesn't say which kind it is: it goes on too, since doing a tool's work twice is the worse mistake.
        if not parent or tagged and not (tags.get("dagster/retry_number") or "true" in (
                tags.get("dagster/is_resume_retry"), tags.get("dagster/is_asset_resume_retry"))):
            break
        before = instance.get_run_by_id(parent)
        if before is None:
            break
        run = before
    return _approval_key(run.run_id)


def _calls_store(context, setting: Dict[str, Any]) -> "_ApprovalStore":
    chosen = setting.get("dir")
    if chosen:
        _pol_url(chosen) if "://" in chosen else _pol_path(chosen, "write")
    return _ApprovalStore(f"{(chosen or context.instance.storage_directory()).rstrip('/')}/agentic_calls")


def _calls_prune(store: "_ApprovalStore") -> None:
    """Folders of runs nobody continued. (A bucket has its own expiry rules.)"""
    if store.is_uri:
        return
    for name in store.list_names():
        p = store.path(name)
        try:
            if os.path.isdir(p) and time.time() - os.path.getmtime(p) > _CALLS_KEEP_DAYS * 86400:
                shutil.rmtree(p, ignore_errors=True)
        except OSError:
            pass


def _calls_forget(context, setting: Dict[str, Any]) -> None:
    """The run is done: nothing will continue it."""
    try:
        run = _calls_run(context) if setting.get("on", True) else None
        if run:
            store = _calls_store(context, setting)
            store.fs.rm(store.path(run), recursive=True) if store.is_uri and store.exists(store.path(run)) else shutil.rmtree(store.path(run), ignore_errors=True)
    except Exception as e:  # noqa: BLE001 - only housekeeping
        context.log.debug(f"finished calls not removed: {e}")


class _FinishedCalls:
    """What one tool-using step finished so far. Off (it keeps and knows nothing) outside a Dagster run, or when it can't be written."""

    def __init__(self, step: Dict[str, Any], state: Dict[str, Any], context, asked: Any, say: bool = True):
        self.log, self.run_id, self.store, self.known = context.log, getattr(context, "run_id", None), None, set()
        setting = _ctx_of(state).get("finished_calls") or _CALLS_SETTING.get()
        if not setting.get("on", True) or not self.run_id:
            return
        try:
            run = _calls_run(context)
            if run is None:
                return
            store = _calls_store(context, setting)
        except (PolicyViolation, ImportError):
            raise
        except Exception as e:  # noqa: BLE001
            return self._off(e)
        op = getattr(context, "op_execution_context", context)
        try:
            where = op.get_step_execution_context().step.key
        except Exception:  # noqa: BLE001
            where = ""
        which = hashlib.sha256(json.dumps([where, _STEP_STACK.get(), step.get("id"), asked], sort_keys=True, default=str).encode("utf-8")).hexdigest()[:20]
        seen = (self.run_id, getattr(op, "retry_number", 0), run, which)
        with _CALLS_LOCK:  # asked the very same thing twice in one run: two different answers
            n = _CALLS_SEEN[seen] = _CALLS_SEEN.get(seen, -1) + 1
        self.folder = (run, f"{which}-{n}")
        self.store = store
        if not store.list_names(run):
            _calls_prune(store)
        self.known = set(store.list_names(*self.folder))
        if self.known and say:
            self.log.info(f"[tool_use_loop:{step.get('id', '?')}] continues after {sum(k.endswith('.json') for k in self.known)} finished call(s) of an earlier attempt")

    def _off(self, why: Any) -> None:
        self.store = None
        self.log.warning(f"finished calls can't be remembered ({why}); if this step is cut off, it starts over")

    def _read(self, name: str) -> Optional[Dict[str, Any]]:
        if self.store is None or name not in self.known:
            return None
        try:
            return json.loads(self.store.read_text(self.store.path(*self.folder, name)))
        except (OSError, ValueError):
            return None

    def _write(self, name: str, data: Dict[str, Any]) -> None:
        if self.store is None:
            return
        try:
            self.store.write_atomic(self.store.path(*self.folder, name), json.dumps({"run_id": self.run_id, **data}, default=str))
            self.known.add(name)
        except Exception as e:  # noqa: BLE001 - it must never cost the step its work
            self._off(e)

    def get(self, name: str) -> Optional[Dict[str, Any]]:
        return self._read(f"{name}.json")

    def keep(self, name: str, **data: Any) -> None:
        self._write(f"{name}.json", data)

    def from_here(self, iteration: int) -> None:
        """The model was asked anew: what is kept for this turn and later ones answered something else."""
        self.known = {k for k in self.known if int(re.match(r"[mt](\d+)", k)[1]) < iteration}

    def begin(self, name: str) -> None:
        self._write(f"{name}.begun", {})

    def cut_off(self, name: str) -> bool:
        return f"{name}.begun" in self.known and f"{name}.json" not in self.known

    def mine(self, kept: Dict[str, Any]) -> bool:
        """Made by an earlier try of this same run, so it's part of what this run used."""
        return kept.get("run_id") == self.run_id

    def drop(self) -> None:
        """The step came to its end and that end is no good: the next attempt has to do it differently."""
        for name in list(self.known) if self.store is not None else []:
            self.store.remove(self.store.path(*self.folder, name))
        self.known = set()


def _do_tool_use_loop(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Open-ended tool-use loop. LLM picks tools, executes them via MCP,
    sees results, picks next tool — bounded by `max_iterations` OR the
    LLM emitting a final answer with no tool call OR the LLM calling
    the synthetic `finalize` tool.

    Emits ONE Dagster asset with the final answer text in `text` +
    the full tool-call trajectory in `tool_call_trace` metadata. Cost /
    latency / tokens are aggregated across all LLM calls + tool calls
    in the loop. Finished calls are kept until the run is done, so an attempt
    that is cut off is continued, not repeated (see _FinishedCalls).

    Config:
      model, api_key_env_var: LLM the agent runs on
      mcp_servers: list of MCP server configs; each entry is the same shape as mcp_call.server
                   (inline, or {server_resource_key: <key>} to share a registered server)
      max_iterations: hard cap on loop iterations (default 10)
      system_prompt: agent instructions
      allowed_tools: optional allowlist (defaults to all discovered tools) -- entries may be
          the bare tool name or the server-namespaced name (fnmatch globs work on either);
          an entry matching zero discovered tools fails loudly by default
          (on_allowed_tools_unmatched)
      finalize_tool_name: synthetic tool name the LLM calls when done
                         (default "finalize")
    """
    import asyncio
    import time as _time

    try:
        import litellm
    except ImportError:
        raise ImportError("agentic_pipeline tool_use_loop requires litellm.")
    litellm.drop_params = True

    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    inputs = _resolve_inputs(step, state)

    model = step["model"]
    api_key_env_var = step.get("api_key_env_var")
    api_base_env_var = step.get("api_base_env_var")
    max_iterations = int(step.get("max_iterations", 10))
    temperature = step.get("temperature", 0.0)
    max_tokens_per_call = step.get("max_tokens", 2048)
    reasoning_effort = step.get("reasoning_effort")
    thinking_budget = step.get("thinking_budget")
    prompt_caching = bool(step.get("prompt_caching", False))
    finalize_name = step.get("finalize_tool_name", "finalize")
    # chars of a tool result shown to the model (the rest is cut with a visible marker; 0/null = no cap); the full text is
    # never stored in the trajectory either way (tool_result_preview is 600 chars + tool_result_chars gives the real size)
    max_result_chars = step.get("tool_result_max_chars", 20000)
    max_result_chars = int(max_result_chars) if max_result_chars else 0
    required_tool_calls = step.get("required_tool_calls")
    on_required_tool_calls_missing = step.get("on_required_tool_calls_missing", "fail")
    required_tool_calls_unless_empty = bool(step.get("required_tool_calls_unless_empty", False))
    required_tool_calls_skipped_empty_source = False
    if required_tool_calls and required_tool_calls_unless_empty and not _parse_items(src_text):
        # The step's driving input (e.g. an upstream per-item step's 0-item findings list) is
        # empty -- there is nothing for the model to call a required tool ABOUT, so don't force
        # a reminder/failure over a tool call that couldn't possibly apply this run.
        context.log.info(
            f"[tool_use_loop:{step.get('id', '?')}] required_tool_calls skipped: source is empty "
            f"and required_tool_calls_unless_empty is set."
        )
        required_tool_calls_skipped_empty_source = True
        required_tool_calls = None

    system_prompt = step.get("system_prompt") or (
        "You are a tool-using agent. You have access to MCP tools. "
        "Call tools to gather information; when you have enough to answer, "
        f"call the special `{finalize_name}` tool with your final answer. "
        "Do not answer without calling `finalize` — the caller only sees "
        "what you pass to `finalize`."
    )
    system_prompt = _substitute_ports(system_prompt, inputs)

    user_prompt = step.get("prompt_template", "{text}").replace("{text}", src_text)
    user_prompt = _substitute_ports(user_prompt, inputs)

    mcp_servers = step.get("mcp_servers") or []
    if not mcp_servers:
        raise ValueError("tool_use_loop requires `mcp_servers: [...]`.")
    mcp_servers = [
        _resolve_mcp_server_cfg(s, context, where=f"tool_use_loop step {step.get('id', '?')!r}")
        for s in mcp_servers
    ]

    # skill_keys — each key must resolve to a registered SkillResource (see
    # resources/skill_resource). name/description are cheap (no I/O) and go
    # straight into the system prompt; the full SKILL.md body is only
    # fetched if/when the model actually calls `load_skill`.
    skill_resources: Dict[str, Any] = {}  # name -> resource object
    for key in step.get("skill_keys") or []:
        try:
            res = getattr(context.resources, key)
        except Exception as e:
            raise ValueError(f"skill_keys references {key!r} but no resource is registered under that key: {e}") from e
        if not (hasattr(res, "describe") and hasattr(res, "load")):
            raise ValueError(f"skill_keys references {key!r}, but the resource registered under that key is not a SkillResource (missing describe()/load()).")
        info = res.describe()
        skill_resources[info["name"]] = res

    # A skill that needs code execution (bundled scripts, or SKILL.md text that tells the
    # model to run one) can't actually be used through load_skill/read_skill_file -- this
    # loop has no code execution at all (that's a separate, hosted-sandbox mechanism).
    # Filtered into a SEPARATE dict (not `skill_resources` itself) so the step's own
    # skills_available result below still shows every CONFIGURED skill; only the
    # model-facing listing, the synthetic tool schemas, and the dispatch lookups further
    # down use the filtered one.
    _unusable_skills = [name for name, res in skill_resources.items() if not res.describe().get("runnable_here", True)]
    for _name in _unusable_skills:
        _d = skill_resources[_name].describe()
        context.log.warning(
            f"skill {_name!r} needs code execution ({_d.get('code_execution_files')}) -- omitted "
            "from skill_keys (tool_use_loop has no code execution)."
        )
    usable_skill_resources = {k: v for k, v in skill_resources.items() if k not in _unusable_skills}

    if usable_skill_resources:
        skills_block = "\n".join(
            f"- {res.describe()['name']}: {res.describe()['description']}"
            for res in usable_skill_resources.values()
        )
        system_prompt = system_prompt + (
            "\n\nAvailable skills (call load_skill with the skill's name to load its full "
            f"instructions before using it):\n{skills_block}"
        )
    system_prompt = _with_context_notes(system_prompt)

    context.log.info(
        f"[tool_use_loop:{step.get('id', '?')}] discovering tools across "
        f"{len(mcp_servers)} MCP server(s)…"
    )
    mcp_tools = asyncio.run(_discover_mcp_tools_async(context.log, mcp_servers))
    allowed = step.get("allowed_tools")
    on_allowed_tools_unmatched = step.get("on_allowed_tools_unmatched", "fail")
    if allowed:
        _unmatched_allowed = _unmatched_allowed_tool_patterns(mcp_tools, allowed)
        if _unmatched_allowed:
            _discovered_names = sorted(
                {t["name"] for t in mcp_tools} | {f"{t['server']}__{t['name']}" for t in mcp_tools}
            )
            _msg = (
                f"[tool_use_loop:{step.get('id', '?')}] allowed_tools "
                f"{_unmatched_allowed} matched zero discovered tools (bare or namespaced name). "
                f"Discovered tools: {_discovered_names}"
            )
            if on_allowed_tools_unmatched == "fail":
                raise ValueError(_msg)
            context.log.warning(_msg)
    tool_schemas = _mcp_tools_to_openai_schema(mcp_tools, allowed)
    # Synthetic finalize tool — LLM calls this when done.
    tool_schemas.append({
        "type": "function",
        "function": {
            "name": finalize_name,
            "description": "Return your final answer to the caller and end the loop. Call this when you have enough information.",
            "parameters": {
                "type": "object",
                "properties": {
                    "answer": {"type": "string", "description": "The final answer text."}
                },
                "required": ["answer"],
            },
        },
    })
    # Synthetic skill tools — only offered when skill_keys resolved at least
    # one SkillResource. `load_skill` fetches the full SKILL.md body (only
    # once the model actually chooses the skill — progressive disclosure,
    # never inlined up front); `read_skill_file` reads one bundled file.
    if usable_skill_resources:
        tool_schemas.append({
            "type": "function",
            "function": {
                "name": "load_skill",
                "description": "Load the full instructions for an available skill by name, before using it.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string", "description": "The skill's name, as listed in the system prompt."}
                    },
                    "required": ["name"],
                },
            },
        })
        tool_schemas.append({
            "type": "function",
            "function": {
                "name": "read_skill_file",
                "description": "Read one file bundled alongside a skill, by its path relative to the skill's folder.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string", "description": "The skill's name."},
                        "relative_path": {"type": "string", "description": "Path to the bundled file, relative to the skill folder."},
                    },
                    "required": ["name", "relative_path"],
                },
            },
        })
    # Index tools by their namespaced name for O(1) lookup during the loop.
    tool_index = {f"{t['server']}__{t['name']}": t for t in mcp_tools}
    if allowed:
        tool_index = {k: v for k, v in tool_index.items() if _tool_matches_allowed(v["name"], k, allowed)}

    _p = _pol()
    if _p is not None:
        # The model can only act through the tools it is shown: hide denied / non-allowlisted ones entirely.
        tool_index = {k: v for k, v in tool_index.items() if _p.tool_visible(k, v["name"])}
        tool_schemas = [
            t for t in tool_schemas
            if t["function"]["name"] in (finalize_name, "load_skill", "read_skill_file") or t["function"]["name"] in tool_index
        ]

    context.log.info(
        f"[tool_use_loop:{step.get('id', '?')}] {len(tool_index)} tool(s) "
        f"available: {sorted(tool_index.keys())[:10]}"
        + (" …" if len(tool_index) > 10 else "")
    )

    # Provider detection (used for reasoning-param routing + cache_control below).
    _ml = model.lower()
    _is_openai_ish = _ml.startswith(("gpt-", "o1", "o3", "o4", "openai/", "azure/", "groq/"))
    _is_gemini = _ml.startswith(("gemini/", "google/", "vertex_ai/gemini"))
    _is_anthropic = (
        "claude" in _ml or _ml.startswith(("anthropic/", "bedrock/anthropic."))
    )

    # Message history — accumulates across iterations. When prompt_caching
    # is on AND provider is Anthropic, wrap the system prompt with
    # cache_control so the (typically-long) system prompt + tool schemas
    # are cached across every iteration of this loop. Cache lives ~5 min;
    # subsequent iterations hit it directly.
    if prompt_caching and _is_anthropic:
        system_msg: Dict[str, Any] = {
            "role": "system",
            "content": [
                {"type": "text", "text": system_prompt,
                 "cache_control": {"type": "ephemeral"}}
            ],
        }
    else:
        system_msg = {"role": "system", "content": system_prompt}
    messages: List[Dict[str, Any]] = [
        system_msg,
        {"role": "user", "content": user_prompt},
    ]

    trajectory: List[Dict[str, Any]] = []
    total_cost_usd = 0.0
    total_llm_latency_ms = 0
    total_tool_latency_ms = 0
    total_tokens_in = 0
    total_tokens_out = 0
    n_llm_calls = 0
    n_tool_calls = 0
    final_answer: Optional[str] = None
    stop_reason = "max_iterations"
    loaded_skill_names: "set[str]" = set()
    skill_load_count = 0
    required_tools_reminder_sent = False
    calls = _FinishedCalls(step, state, context, [
        model, messages, sorted(json.dumps(t, sort_keys=True, default=str) for t in tool_schemas), temperature,
        max_tokens_per_call, reasoning_effort, thinking_budget, max_result_chars])
    remembered = {"llm": 0, "tool": 0, "cost": 0.0}  # paid for by an earlier run, not by this one

    def _called_tool_names() -> "List[tuple[str, str]]":
        """[(bare_name, namespaced_name), ...] for every tool call attempted this loop -- `tool_name` in the
        trajectory is always the NAMESPACED form (what the model actually called; see tool_index's keys), so
        the bare form is recovered from tool_index (falls back to the namespaced name itself for a synthetic
        tool like load_skill/read_skill_file, which was never namespaced to begin with)."""
        return [
            (tool_index.get(t["tool_name"], {}).get("name", t["tool_name"]), t["tool_name"])
            for t in trajectory if str(t.get("phase", "")).startswith("tool_call") and t.get("tool_name")
        ]

    for iteration in range(1, max_iterations + 1):
        _resume_still_mine(state, context)
        kwargs: Dict[str, Any] = {
            "model": _ollama_chat_model(model, True),
            "messages": messages,
            "temperature": temperature,
            "max_tokens": max_tokens_per_call,
            "tools": tool_schemas,
            "tool_choice": "auto",
        }
        # Provider-aware reasoning-param routing (see _completion()).
        if reasoning_effort is not None and (_is_openai_ish or _is_gemini):
            kwargs["reasoning_effort"] = reasoning_effort
        if thinking_budget is not None:
            if _is_gemini:
                kwargs["thinking_budget"] = int(thinking_budget)
            elif _is_anthropic:
                kwargs["thinking"] = _anthropic_thinking(model, thinking_budget)
        if api_key_env_var and _env_get(api_key_env_var):
            kwargs["api_key"] = _require_env(api_key_env_var)
        if api_base_env_var and _env_get(api_base_env_var):
            kwargs["api_base"] = _require_env(api_base_env_var)
            _pol_url(kwargs["api_base"])
        kwargs.update(_connection_login(api_key_env_var, api_base_env_var))

        _p = _pol()
        kept = calls.get(f"m{iteration}")
        if kept is not None:
            llm_ms, iter_cost, _tokens_in, _tokens_out, _iter_tokens = (kept[k] for k in ("ms", "cost", "tokens_in", "tokens_out", "tokens"))
            msg = SimpleNamespace(content=kept["content"], tool_calls=[
                SimpleNamespace(id=c["id"], function=SimpleNamespace(name=c["name"], arguments=c["arguments"])) for c in kept["tool_calls"]])
        else:
            if _p is not None:
                _p.before_llm_call()
            t0 = _time.time()
            response = _complete(litellm, kwargs)
            llm_ms = int((_time.time() - t0) * 1000)
            iter_cost = None
            try:
                iter_cost = float(litellm.completion_cost(completion_response=response))
            except Exception:  # noqa: BLE001
                pass
            usage = getattr(response, "usage", None) or {}
            _tokens_in = (
                getattr(usage, "prompt_tokens", 0)
                or (usage.get("prompt_tokens", 0) if isinstance(usage, dict) else 0)
            )
            _tokens_out = (
                getattr(usage, "completion_tokens", 0)
                or (usage.get("completion_tokens", 0) if isinstance(usage, dict) else 0)
            )
            _iter_tokens = (
                getattr(usage, "total_tokens", None)
                or (usage.get("total_tokens") if isinstance(usage, dict) else None)
            )
            msg = response.choices[0].message
            calls.from_here(iteration)
            calls.keep(f"m{iteration}", content=msg.content, ms=llm_ms, cost=iter_cost, tokens_in=_tokens_in, tokens_out=_tokens_out,
                       tokens=_iter_tokens, tool_calls=[{"id": tc.id, "name": tc.function.name, "arguments": tc.function.arguments}
                                                        for tc in getattr(msg, "tool_calls", None) or []])
        tool_calls = getattr(msg, "tool_calls", None) or []
        if kept is not None and not calls.mine(kept):
            remembered["llm"] += 1
            remembered["cost"] += iter_cost or 0.0
        else:
            n_llm_calls += 1
            total_llm_latency_ms += llm_ms
            total_cost_usd += iter_cost or 0.0
            total_tokens_in += _tokens_in
            total_tokens_out += _tokens_out
            # Roll this call into the step's own __spend__ bucket (agentic_step_cost_usd/_tokens
            # and the pipeline-level agentic_cost_usd/agentic_tokens roll-up both read from this) --
            # every other LLM-calling op goes through _completion(), which already does this; this
            # loop calls litellm directly (it needs tool_calls/tool_choice turn-by-turn) and was the
            # one path that never told _STEP_SPEND about its calls.
            if _p is not None:
                _p.after_llm_call(iter_cost, _iter_tokens)
            _note_spend(iter_cost, _iter_tokens)
        _content_clean, _think = _split_reasoning(msg.content or "")
        _note_reasoning(model, _think)
        if not tool_calls:
            _content_clean, _text_calls = _parse_text_tool_calls(_content_clean)
            if _text_calls:  # Qwen/Hermes-style <tool_call> text the server did not parse
                tool_calls = [
                    SimpleNamespace(id=f"textcall_{iteration}_{i}", function=SimpleNamespace(name=c["name"], arguments=c["arguments"]))
                    for i, c in enumerate(_text_calls)
                ]

        if not tool_calls:
            # LLM emitted content without a tool call — treat as final answer,
            # unless required_tool_calls is still unsatisfied and it hasn't had
            # its one reminder yet.
            content = _content_clean
            if required_tool_calls and not required_tools_reminder_sent:
                _missing = _missing_required_tool_groups(_called_tool_names(), required_tool_calls)
                if _missing:
                    required_tools_reminder_sent = True
                    messages.append({"role": "assistant", "content": content})
                    messages.append({"role": "user", "content": _required_tools_reminder_text(_missing)})
                    context.log.info(
                        f"[tool_use_loop iter={iteration}] required_tool_calls unsatisfied {_missing}; sending one reminder instead of stopping."
                    )
                    continue
            trajectory.append({
                "iteration": iteration,
                "phase": "final_answer_no_tool",
                "text": content,
                "llm_latency_ms": llm_ms,
            })
            final_answer = content
            stop_reason = "final_answer_no_tool"
            context.log.info(
                f"[tool_use_loop iter={iteration}] LLM emitted final answer without tool call ({len(content)} chars); stopping."
            )
            break

        # Append the assistant's tool-call message to history so the LLM
        # sees what it just did on the next iteration.
        messages.append({
            "role": "assistant",
            "content": _content_clean,
            "tool_calls": [
                {
                    "id": tc.id,
                    "type": "function",
                    "function": {"name": tc.function.name, "arguments": tc.function.arguments},
                }
                for tc in tool_calls
            ],
        })

        # Handle each tool call in this iteration.
        # (LLMs typically emit ONE tool call per iteration in agent loops;
        # we handle N to be safe.)
        done_this_iter = False
        for _nth, tc in enumerate(tool_calls):
            tool_name = tc.function.name
            try:
                tool_args = json.loads(tc.function.arguments or "{}")
            except json.JSONDecodeError:
                tool_args = {"_raw_args": tc.function.arguments}

            # finalize → capture answer + stop
            if tool_name == finalize_name:
                answer = tool_args.get("answer", "")
                if required_tool_calls and not required_tools_reminder_sent:
                    _missing = _missing_required_tool_groups(_called_tool_names(), required_tool_calls)
                    if _missing:
                        required_tools_reminder_sent = True
                        messages.append({
                            "role": "tool", "tool_call_id": tc.id,
                            "content": "Not yet — " + _required_tools_reminder_text(_missing),
                        })
                        trajectory.append({
                            "iteration": iteration,
                            "phase": "finalize_rejected",
                            "tool_name": finalize_name,
                            "tool_args": tool_args,
                            "error": _required_tools_reminder_text(_missing),
                        })
                        context.log.info(
                            f"[tool_use_loop iter={iteration}] finalize called but required_tool_calls unsatisfied {_missing}; rejecting, one reminder sent."
                        )
                        continue
                trajectory.append({
                    "iteration": iteration,
                    "phase": "finalize",
                    "tool_name": finalize_name,
                    "tool_args": tool_args,
                    "text": answer,
                    "llm_latency_ms": llm_ms,
                })
                final_answer = answer
                stop_reason = "finalize_called"
                done_this_iter = True
                context.log.info(
                    f"[tool_use_loop iter={iteration}] finalize called ({len(answer)} chars); stopping."
                )
                break

            # load_skill → fetch the full SKILL.md body for a resolved skill
            # (progressive disclosure: only fetched once the model actually
            # chooses it). Not an MCP tool, so handled before tool_index routing.
            if tool_name == "load_skill":
                skill_name = tool_args.get("name")
                res = usable_skill_resources.get(skill_name)
                if res is None:
                    error_msg = f"unknown skill: {skill_name!r}; available: {sorted(usable_skill_resources.keys())}"
                    messages.append({"role": "tool", "tool_call_id": tc.id, "content": f"ERROR: {error_msg}"})
                    trajectory.append({
                        "iteration": iteration, "phase": "tool_call_error",
                        "tool_name": tool_name, "tool_args": tool_args, "error": error_msg,
                    })
                    n_tool_calls += 1
                    continue
                loaded = res.load()
                content = loaded.get("content", "")
                loaded_skill_names.add(skill_name)
                skill_load_count += 1
                n_tool_calls += 1
                messages.append({"role": "tool", "tool_call_id": tc.id, "content": content})
                trajectory.append({
                    "iteration": iteration,
                    "phase": "tool_call",
                    "tool_name": tool_name,
                    "tool_args": tool_args,
                    "tool_result_preview": content[:600],
                    "tool_result_chars": len(content),
                })
                context.log.info(f"[tool_use_loop iter={iteration}] load_skill({skill_name!r}) → {len(content)} chars")
                continue

            # read_skill_file → read one bundled file by path, relative to a
            # resolved skill's folder. Does NOT count toward skill_load_count.
            if tool_name == "read_skill_file":
                skill_name = tool_args.get("name")
                relative_path = tool_args.get("relative_path")
                res = usable_skill_resources.get(skill_name)
                error_msg = None
                if res is None:
                    error_msg = f"unknown skill: {skill_name!r}; available: {sorted(usable_skill_resources.keys())}"
                elif not relative_path:
                    error_msg = "read_skill_file requires `relative_path`"
                if error_msg is not None:
                    messages.append({"role": "tool", "tool_call_id": tc.id, "content": f"ERROR: {error_msg}"})
                    trajectory.append({
                        "iteration": iteration, "phase": "tool_call_error",
                        "tool_name": tool_name, "tool_args": tool_args, "error": error_msg,
                    })
                    n_tool_calls += 1
                    continue
                try:
                    content = res.read_file(relative_path)
                except (ValueError, FileNotFoundError) as e:
                    error_msg = str(e)
                    messages.append({"role": "tool", "tool_call_id": tc.id, "content": f"ERROR: {error_msg}"})
                    trajectory.append({
                        "iteration": iteration, "phase": "tool_call_error",
                        "tool_name": tool_name, "tool_args": tool_args, "error": error_msg,
                    })
                    n_tool_calls += 1
                    continue
                n_tool_calls += 1
                messages.append({"role": "tool", "tool_call_id": tc.id, "content": content})
                trajectory.append({
                    "iteration": iteration,
                    "phase": "tool_call",
                    "tool_name": tool_name,
                    "tool_args": tool_args,
                    "tool_result_preview": content[:600],
                    "tool_result_chars": len(content),
                })
                context.log.info(
                    f"[tool_use_loop iter={iteration}] read_skill_file({skill_name!r}, {relative_path!r}) → {len(content)} chars"
                )
                continue

            # Real MCP tool → route to correct server + call.
            tool_meta = tool_index.get(tool_name)
            if tool_meta is None:
                error_msg = f"unknown tool: {tool_name!r}"
                trajectory.append({
                    "iteration": iteration,
                    "phase": "tool_call_error",
                    "tool_name": tool_name,
                    "tool_args": tool_args,
                    "error": error_msg,
                })
                messages.append({
                    "role": "tool", "tool_call_id": tc.id, "content": f"ERROR: {error_msg}",
                })
                n_tool_calls += 1
                continue

            # Find the server_cfg for this tool + invoke via existing helper.
            server_cfg = next(
                (s for s in mcp_servers if s.get("name") == tool_meta["server"]),
                None,
            )
            if server_cfg is None:
                error_msg = f"internal: server config missing for tool {tool_name!r}"
                messages.append({"role": "tool", "tool_call_id": tc.id, "content": f"ERROR: {error_msg}"})
                trajectory.append({
                    "iteration": iteration, "phase": "tool_call_error",
                    "tool_name": tool_name, "tool_args": tool_args, "error": error_msg,
                })
                continue

            _call = f"t{iteration}.{_nth}"
            kept = calls.get(_call)
            if kept is not None:
                messages.append({"role": "tool", "tool_call_id": tc.id, "content": kept["content"]})
                trajectory.append({**kept["step"], "remembered": True})
                if not calls.mine(kept):
                    remembered["tool"] += 1
                    continue
                n_tool_calls += 1
                total_tool_latency_ms += kept["step"].get("tool_latency_ms") or 0
                if kept["step"]["phase"] != "tool_call_blocked":
                    _note_tool_call()
                    if _p is not None:
                        _p.usage["tool_calls"] += 1
                continue
            if calls.cut_off(_call) and not tool_meta.get("safe_to_repeat"):
                messages.append({"role": "tool", "tool_call_id": tc.id, "content": _CALL_CUT_OFF})
                trajectory.append({"iteration": iteration, "phase": "tool_call_cut_off", "tool_name": tool_name, "tool_args": tool_args, "error": _CALL_CUT_OFF})
                calls.keep(_call, content=_CALL_CUT_OFF, step=trajectory[-1])
                context.log.warning(f"[tool_use_loop iter={iteration}] {tool_name} was cut off in an earlier attempt and may have gone through; "
                                    "the model is told, and it isn't repeated by itself")
                n_tool_calls += 1
                continue

            if _p is not None:
                _refusal = _p.guard_tool(tool_name, tool_meta["name"], tool_args)
                if _refusal:
                    messages.append({"role": "tool", "tool_call_id": tc.id, "content": f"ERROR: blocked by policy: {_refusal}"})
                    trajectory.append({
                        "iteration": iteration, "phase": "tool_call_blocked",
                        "tool_name": tool_name, "tool_args": tool_args, "error": _refusal,
                    })
                    context.log.warning(f"[tool_use_loop iter={iteration}] {tool_name} blocked by policy: {_refusal}")
                    calls.keep(_call, content=messages[-1]["content"], step=trajectory[-1])
                    n_tool_calls += 1
                    continue

            _note_tool_call()
            calls.begin(_call)
            t_tool = _time.time()
            try:
                tool_result = asyncio.run(_call_mcp_tool_async(
                    log=context.log,
                    server_cfg=server_cfg,
                    tool_name=tool_meta["name"],  # un-namespaced real name
                    tool_args=tool_args,
                    parse_as="auto",
                    run_id=getattr(context, "run_id", None),
                ))
                tool_ms = int((_time.time() - t_tool) * 1000)
                total_tool_latency_ms += tool_ms
                n_tool_calls += 1

                # Feed the result back to the LLM as a tool message.
                result_text = tool_result.get("raw", "")
                if tool_result.get("is_error"):
                    result_text = f"ERROR: tool reported failure: {result_text}"  # the model must not read a failure as data
                _cap = max_result_chars
                _truncated = bool(_cap) and len(result_text) > _cap
                messages.append({
                    "role": "tool", "tool_call_id": tc.id,
                    "content": (result_text[:_cap] + f"\n...[truncated: {len(result_text) - _cap} more chars not shown]") if _truncated else result_text,
                })
                trajectory.append({
                    "iteration": iteration,
                    "phase": "tool_call",
                    "tool_name": tool_name,
                    "tool_args": tool_args,
                    "tool_result_preview": result_text[:600],
                    "tool_result_kind": tool_result.get("kind"),
                    "tool_result_chars": len(result_text),
                    "tool_result_truncated": _truncated,
                    "tool_result_is_error": bool(tool_result.get("is_error")),
                    "tool_latency_ms": tool_ms,
                    "llm_latency_ms": llm_ms,
                })
                context.log.info(
                    f"[tool_use_loop iter={iteration}] {tool_name}({str(tool_args)[:80]}) → "
                    f"{tool_ms}ms {len(result_text)} chars"
                )
            except _BaseExceptionGroup as eg:
                def _first_leaf(exc):
                    while isinstance(exc, _BaseExceptionGroup) and exc.exceptions:
                        exc = exc.exceptions[0]
                    return exc
                inner = _first_leaf(eg)
                error_msg = f"{type(inner).__name__}: {inner}"
                messages.append({"role": "tool", "tool_call_id": tc.id, "content": f"ERROR: {error_msg}"})
                trajectory.append({
                    "iteration": iteration, "phase": "tool_call_error",
                    "tool_name": tool_name, "tool_args": tool_args, "error": error_msg,
                })
                context.log.warning(f"[tool_use_loop iter={iteration}] {tool_name} failed: {error_msg}")
            except Exception as e:  # noqa: BLE001
                error_msg = f"{type(e).__name__}: {e}"
                messages.append({"role": "tool", "tool_call_id": tc.id, "content": f"ERROR: {error_msg}"})
                trajectory.append({
                    "iteration": iteration, "phase": "tool_call_error",
                    "tool_name": tool_name, "tool_args": tool_args, "error": error_msg,
                })
                context.log.warning(f"[tool_use_loop iter={iteration}] {tool_name} failed: {error_msg}")
            calls.keep(_call, content=messages[-1]["content"], step=trajectory[-1])

        if done_this_iter:
            break

    if final_answer is None:
        # Hit max_iterations without finalize. Use the last LLM content
        # or a fallback message.
        final_answer = (
            f"(loop terminated after {max_iterations} iterations without "
            f"calling `{finalize_name}`; showing raw trajectory)"
        )
        stop_reason = "max_iterations_hit"

    total_latency_ms = total_llm_latency_ms + total_tool_latency_ms

    result = {
        "text": final_answer,
        "op": "tool_use_loop",
        "model": model,
        "model_fingerprint": f"{model}@t{temperature}",
        "n_iterations": len(trajectory) if stop_reason != "max_iterations_hit" else max_iterations,
        "n_llm_calls": n_llm_calls,
        "n_tool_calls": n_tool_calls,
        "stop_reason": stop_reason,
        "cost_usd": round(total_cost_usd, 6) if total_cost_usd > 0 else None,
        "latency_ms": total_latency_ms,
        "llm_latency_ms": total_llm_latency_ms,
        "tool_latency_ms": total_tool_latency_ms,
        "tokens_in": total_tokens_in or None,
        "tokens_out": total_tokens_out or None,
        "tokens_total": (total_tokens_in + total_tokens_out) or None,
        "tool_call_trace": trajectory,
        "tools_available": sorted(tool_index.keys()),
        "materialized_at": materialized_at,
    }
    if remembered["llm"] or remembered["tool"]:
        result["remembered_llm_calls"], result["remembered_tool_calls"] = remembered["llm"], remembered["tool"]
        result["remembered_cost_usd"] = round(remembered["cost"], 6)
    if required_tool_calls_unless_empty:
        result["required_tool_calls_skipped_empty_source"] = required_tool_calls_skipped_empty_source
    # Only surfaced when skill_keys was actually configured for this step --
    # an unconfigured step emits none of these three keys at all.
    if skill_resources:
        result["skills_available"] = [res.describe() for res in skill_resources.values()]
        result["skills_loaded"] = sorted(loaded_skill_names)
        result["skill_load_count"] = skill_load_count
    if required_tool_calls:
        required_tools_missing = _missing_required_tool_groups(_called_tool_names(), required_tool_calls)
        result["required_tools_missing"] = required_tools_missing
        if required_tools_missing and on_required_tool_calls_missing == "fail":
            calls.drop()
            raise RuntimeError(
                f"[tool_use_loop:{step.get('id', '?')}] required_tool_calls not satisfied: "
                + _required_tools_reminder_text(required_tools_missing)
            )
    return result


# ── Op dispatcher ────────────────────────────────────────────────────

def _do_handoff(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Framework-composition op. Hands off to a user-provided callable —
    bring your own LangGraph / AutoGen / CrewAI / Llama Index Agents /
    DSPy. The callable receives `initial_state` (post-substitution) as
    kwargs and returns a dict; we pull the final text from
    `output_text_key`. Framework's internal node-by-node lineage is
    lost (one asset materializes, containing the final answer +
    framework metadata) — that's the intentional trade at ONE step of a
    Dagster pipeline. Adjacent steps stay Dagster-native (fan-out, MCP,
    HITL gates), so this is composition, not wrapping.

    Config:
      entry_module     — Python module path with the callable
      entry_callable   — name of the callable in that module. Signature:
                         `def fn(**initial_state) -> dict`
      initial_state    — dict of kwargs passed to the callable. String
                         values get `{text}` (source) + `{port_name}`
                         (typed input) substitution before the call.
      output_text_key  — key in the returned dict whose value is the
                         final text downstream steps consume (default
                         `final_answer`)
      framework        — metadata-only label ("langgraph" / "autogen" /
                         "crewai" / "dspy" / etc.); surfaces in asset
                         metadata + logs; not enforced.

    Example (`initial_state` with source-text substitution):

        - id: complex_reasoning
          op: handoff
          framework: langgraph
          entry_module: my_project.agents
          entry_callable: run_deep_reasoning
          initial_state:
            prompt: "{text}"
            max_depth: 5
          output_text_key: final_answer

    User's callable — 5 lines of glue in their own project:

        def run_deep_reasoning(prompt: str, max_depth: int = 5) -> dict:
            graph = build_graph()  # user's LangGraph
            result = graph.invoke({"prompt": prompt, "max_depth": max_depth})
            return {"final_answer": result["output"], "n_nodes": result.get("n_nodes")}
    """
    import importlib
    import time as _time

    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    inputs = _resolve_inputs(step, state)

    entry_module = step.get("entry_module")
    entry_callable = step.get("entry_callable")
    if not entry_module or not entry_callable:
        raise ValueError(
            "handoff requires `entry_module` + `entry_callable` — the Python "
            "module path + function name of a callable that takes "
            "**initial_state and returns a dict."
        )
    initial_state = dict(step.get("initial_state") or {})
    output_text_key = step.get("output_text_key", "final_answer")
    framework = step.get("framework")  # metadata only

    # {text} + {port_name} substitution on string values of initial_state.
    # {partition_key} + {partition.<name>} are already substituted by
    # _run_step's _deep_apply_ctx_substitutions.
    for k, v in list(initial_state.items()):
        if isinstance(v, str):
            v = v.replace("{text}", src_text)
            v = _substitute_ports(v, inputs)
            initial_state[k] = v

    try:
        mod = importlib.import_module(entry_module)
    except ImportError as e:
        raise ImportError(
            f"handoff: could not import {entry_module!r}: {e}. "
            f"Install the module (or its parent package) in the project's "
            f"venv, or fix the module path."
        ) from e
    fn = getattr(mod, entry_callable, None)
    if fn is None or not callable(fn):
        raise ValueError(
            f"handoff: {entry_callable!r} is not a callable in {entry_module!r}. "
            f"Available names: {[n for n in dir(mod) if callable(getattr(mod, n, None)) and not n.startswith('_')][:20]}"
        )

    context.log.info(
        f"[handoff:{step.get('id', '?')}] {framework or 'user'} → "
        f"{entry_module}.{entry_callable}({sorted(initial_state.keys())})"
    )
    t0 = _time.time()
    try:
        result = fn(**initial_state)
    except Exception as e:  # noqa: BLE001
        raise RuntimeError(
            f"handoff to {entry_module}.{entry_callable} raised "
            f"{type(e).__name__}: {e}"
        ) from e
    latency_ms = int((_time.time() - t0) * 1000)

    # Extract downstream text via output_text_key.
    text = ""
    if isinstance(result, dict):
        raw_text = result.get(output_text_key, "")
        text = raw_text if isinstance(raw_text, str) else json.dumps(raw_text, default=str)
    elif isinstance(result, str):
        text = result
    else:
        text = str(result)

    context.log.info(
        f"[handoff:{step.get('id', '?')}] completed in {latency_ms}ms, "
        f"{len(text)} chars"
    )

    # Pass the whole framework result through as `framework_result` so
    # downstream steps or the emitting asset can inspect internal keys
    # (n_nodes_executed, tool_call_trace, cost_usd if the framework
    # tracks it, etc.).
    framework_result = result if isinstance(result, dict) else {"_result": result}
    # Best-effort roll-up: if the callable's return dict has these keys,
    # surface them at the top level so they land in Insights.
    rolled: Dict[str, Any] = {}
    for k in ("cost_usd", "n_nodes_executed", "n_llm_calls", "n_tool_calls", "tokens_total"):
        if isinstance(result, dict) and k in result:
            rolled[k] = result[k]

    return {
        "text": text,
        "framework": framework,
        "entry_module": entry_module,
        "entry_callable": entry_callable,
        "framework_result": framework_result,
        "latency_ms": latency_ms,
        "materialized_at": materialized_at,
        "op": "handoff",
        **rolled,
    }


# ── map op ────────────────────────────────────────────────────────────
#
# Fan-out an LLM call over each item in a list source (JSON array).
# Aggregates per-item results into one asset. Sequential by default;
# `max_concurrent` opt-in threading for I/O-bound workloads.


def _parse_items(text: str) -> List[Any]:
    """Best-effort parse of a source text into a list of items.
    Accepts a JSON array OR falls back to non-empty newlines.

    A free-text `llm_call` step (no output_schema / forced tool-calling the way
    map/extract have) commonly wraps its JSON in a ```json ... ``` fence, or adds a
    sentence of preamble/trailing prose around it -- so before falling back to a
    newline split, also try: the text with a surrounding ``` fence stripped, and the
    substring from the first `[`/`{` to the matching last `]`/`}` (whichever pair the
    text starts with)."""

    def _try(candidate: str) -> Optional[List[Any]]:
        try:
            parsed = json.loads(candidate)
        except (json.JSONDecodeError, ValueError):
            return None
        if isinstance(parsed, list):
            return parsed
        if isinstance(parsed, dict):
            for key in ("data", "items", "results", "values"):
                v = parsed.get(key)
                if isinstance(v, list):
                    return v
            # No recognized wrapper key -- but if exactly one key in the object
            # holds a list (e.g. {"findings": [...]}), that's unambiguously the
            # items list regardless of its name. Two or more list-valued keys
            # is genuinely ambiguous and falls through unchanged (conservative:
            # never silently guesses between two real candidates).
            list_values = [v for v in parsed.values() if isinstance(v, list)]
            if len(list_values) == 1:
                return list_values[0]
        return None

    out = _try(text)
    if out is not None:
        return out

    fenced = re.search(r"```(?:json)?\s*(.*?)\s*```", text, re.DOTALL)
    if fenced:
        out = _try(fenced.group(1))
        if out is not None:
            return out

    stripped = text.strip()
    if stripped and stripped[0] in "[{":
        open_ch, close_ch = ("[", "]") if stripped[0] == "[" else ("{", "}")
        last = stripped.rfind(close_ch)
        if last != -1:
            out = _try(stripped[: last + 1])
            if out is not None:
                return out

    # Fallback: split on newlines.
    return [ln for ln in text.splitlines() if ln.strip()]


def _default_for_schema_prop(prop: Dict[str, Any]) -> Any:
    """map's on_missing_field='default': the property's own JSON Schema `default:` if it
    declares one, else a type-based fallback."""
    if "default" in prop:
        return prop["default"]
    return {"string": "", "integer": 0, "number": 0, "boolean": False, "array": [], "object": {}}.get(prop.get("type"))


def _do_map(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Apply an LLM call to each item in a list source; aggregate.

    Config:
      source / inputs   — usual upstream ref; source's text is parsed as JSON list
      model, api_key_env_var, system_prompt, temperature, max_tokens
      prompt_template   — supports `{item}` (current item) + `{index}` (0-based)
                          + `{n}` (total count) + `{text}` + `{port_name}`
      max_concurrent    — 1 (sequential; default) OR N (thread-pooled)
      output_schema     — optional JSON Schema (object). When set, each
                          per-item call is FORCED tool-calling (same
                          tool_choice="required" mechanism `extract` uses),
                          not a free-text completion — reliable structured
                          per-item output instead of hoping the model's
                          free text happens to be parseable. Each item's
                          `extracted` dict is validated the same way
                          `extract`'s `strict` does (missing required
                          fields raise).
      output_join       — 'newlines' (default) | 'jsonl' | 'none' | 'records'
                          ('none' returns empty text — downstream reads
                          items[]; 'records' REQUIRES output_schema — joins
                          `{**item, **extracted}` per item into one JSON
                          array, directly consumable downstream by
                          `invoke_component`/`map`/`reduce`'s own
                          _parse_items, for an agent-categorize →
                          deterministic-filter → agent-triage pipeline)
      on_missing_field  — with output_schema + strict (the default): what to
                          do about one item missing a required field, instead
                          of failing the WHOLE step over one item (a common
                          gpt-4o-mini failure mode: a boolean required field
                          silently left out). 'fail' (default when unset):
                          today's behavior, raises naming the item.
                          'retry_once': re-issues that one item's call one
                          more time; raises (naming the item) if the retry is
                          STILL missing the field. 'default': fills the
                          missing field with its JSON Schema `default:` if
                          the property declares one, else a type-based
                          fallback ("": 0: false: []: {}), and keeps the
                          item. 'skip': drops that one item entirely (it's
                          absent from items[]/text/records, n_skipped counts
                          it) -- everything else still runs. `strict: false`
                          (no on_missing_field set) keeps its old meaning:
                          the item is kept with the field simply absent, no
                          raise, no retry, no fill.
    """
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    inputs = _resolve_inputs(step, state)

    items = _parse_items(src_text)
    if not items:
        context.log.warning(f"[map:{step.get('id', '?')}] no items parsed from source")

    model = step["model"]
    api_key_env_var = step.get("api_key_env_var")
    api_base_env_var = step.get("api_base_env_var")
    temperature = step.get("temperature", 0.0)
    max_tokens = step.get("max_tokens", 1024)
    reasoning_effort = step.get("reasoning_effort")
    thinking_budget = step.get("thinking_budget")
    prompt_caching = bool(step.get("prompt_caching", False))
    prompt_template = step.get("prompt_template", "{item}")
    system_prompt = step.get("system_prompt")
    if system_prompt:
        system_prompt = _substitute_ports(system_prompt, inputs)
    max_concurrent = int(step.get("max_concurrent", 1))
    output_join = step.get("output_join", "newlines")
    output_schema = step.get("output_schema")
    strict = bool(step.get("strict", True))
    on_missing_field = step.get("on_missing_field")
    if on_missing_field is not None and on_missing_field not in ("fail", "default", "retry_once", "skip"):
        raise ValueError(f"map: on_missing_field must be 'fail' | 'default' | 'retry_once' | 'skip'; got {on_missing_field!r}")
    # Unset: today's strict (True: raise: "fail") / non-strict ("passthrough": keep as-is, no raise) meaning.
    effective_missing_mode = on_missing_field or ("fail" if strict else "passthrough")

    if output_join == "records" and not output_schema:
        raise ValueError("map: output_join='records' requires `output_schema` to be set.")

    tool = None
    if output_schema:
        if not isinstance(output_schema, dict):
            raise ValueError("map: output_schema must be a JSON Schema object (dict).")
        tool = {
            "type": "function",
            "function": {
                "name": "extract_data",
                "description": "Return extracted data matching the schema.",
                "parameters": output_schema,
            },
        }

    def _run_one(index_and_item):
        i, item = index_and_item
        item_str = json.dumps(item) if not isinstance(item, str) else item
        user_prompt = (
            prompt_template
            .replace("{item}", item_str)
            .replace("{index}", str(i))
            .replace("{n}", str(len(items)))
            .replace("{text}", src_text)
        )
        user_prompt = _substitute_ports(user_prompt, inputs)
        return i, item, _completion(
            model=model, system_prompt=system_prompt, user_prompt=user_prompt,
            api_key_env_var=api_key_env_var, api_base_env_var=api_base_env_var,
            temperature=temperature, max_tokens=max_tokens,
            reasoning_effort=reasoning_effort, thinking_budget=thinking_budget,
            prompt_caching=prompt_caching,
            tools=[tool] if tool else None,
            tool_choice="required" if tool else None,
        )

    def _extract_from_result(item, result):
        if not result["tool_calls"]:
            raise RuntimeError(
                f"map: LLM did not emit a tool call for item {item!r}. This "
                f"usually means the model doesn't support forced tool calls "
                f"— try a different model."
            )
        raw_args = result["tool_calls"][0].get("arguments") or "{}"
        try:
            extracted = json.loads(raw_args)
        except json.JSONDecodeError as e:
            raise RuntimeError(
                f"map: LLM returned invalid JSON for item {item!r}: {e}. "
                f"Raw: {raw_args[:300]}"
            ) from e
        required = output_schema.get("required") or []
        missing = [k for k in required if k not in extracted]
        return extracted, missing

    def _resolve_missing(item, extracted, missing):
        """Apply on_missing_field once any retry is exhausted. Returns (extracted, skip)."""
        if effective_missing_mode == "passthrough":
            return extracted, False
        if effective_missing_mode in ("fail", "retry_once"):
            suffix = " even after one retry" if effective_missing_mode == "retry_once" else ""
            raise RuntimeError(
                f"map ({effective_missing_mode}): missing required fields {missing} in "
                f"extracted data for item {item!r}{suffix}."
            )
        if effective_missing_mode == "skip":
            return None, True
        props = output_schema.get("properties") or {}
        for k in missing:
            extracted[k] = _default_for_schema_prop(props.get(k) or {})
        return extracted, False

    def _process_item(index_and_item):
        i, item, result = _run_one(index_and_item)
        extra_results = [result]
        if not tool:
            return i, item, {"item": item, "text": result["content"]}, extra_results
        extracted, missing = _extract_from_result(item, result)
        if missing and effective_missing_mode == "retry_once":
            context.log.warning(f"[map:{step.get('id', '?')}] item {item!r} missing {missing} on first try, retrying once")
            _, _, result = _run_one(index_and_item)
            extra_results.append(result)
            extracted, missing = _extract_from_result(item, result)
        if missing:
            extracted, skip = _resolve_missing(item, extracted, missing)
            if skip:
                return i, item, None, extra_results
        return i, item, {"item": item, "text": json.dumps(extracted), "extracted": extracted}, extra_results

    results: List[Any] = [None] * len(items)  # per-item output blobs (stays None for a skipped item)
    all_llm_results = []

    context.log.info(
        f"[map:{step.get('id', '?')}] {len(items)} item(s) × max_concurrent={max_concurrent}"
        + (" (structured)" if tool else "")
    )

    if max_concurrent > 1 and len(items) > 1:
        from concurrent.futures import ThreadPoolExecutor
        _cctx = contextvars.copy_context()  # workers must see the active policy + spend counters (they did not)
        with ThreadPoolExecutor(max_workers=max_concurrent) as pool:
            for i, item, entry, extra_results in pool.map(lambda pair: _cctx.copy().run(_process_item, pair), enumerate(items)):
                results[i] = entry
                all_llm_results.extend(extra_results)
    else:
        for pair in enumerate(items):
            i, item, entry, extra_results = _process_item(pair)
            results[i] = entry
            all_llm_results.extend(extra_results)

    # Join per-item texts into the top-level `text` field.
    joined_text: str
    if output_join == "newlines":
        joined_text = "\n\n".join(r["text"] for r in results if r)
    elif output_join == "jsonl":
        joined_text = "\n".join(json.dumps(r) for r in results if r)
    elif output_join == "none":
        joined_text = ""
    elif output_join == "records":
        merged = []
        for r in results:
            if not r:
                continue
            base = r["item"] if isinstance(r["item"], dict) else {"item": r["item"]}
            merged.append({**base, **r["extracted"]})
        joined_text = json.dumps(merged, default=str)
    else:
        raise ValueError(
            f"map: output_join must be 'newlines' | 'jsonl' | 'none' | 'records'; got {output_join!r}"
        )

    return {
        "text": joined_text,
        "items": results,
        "n_items": len(items),
        "n_skipped": sum(1 for r in results if r is None),
        "model": model,
        "model_fingerprint": f"{model}@t{temperature}×{len(items)}",
        "materialized_at": materialized_at,
        "cost_usd": _sum_cost(*all_llm_results),
        "latency_ms": _sum_latency(*all_llm_results),
        "tokens_total": _sum_tokens(*all_llm_results),
        "n_llm_calls": len(all_llm_results),
        "op": "map",
    }


# ── extract op ────────────────────────────────────────────────────────
#
# Structured JSON extraction — text → dict matching a schema. Uses
# tool_choice="required" with a single function that has the schema as
# parameters. More reliable than prompt-engineering "return JSON" —
# LiteLLM+model round-trips the JSON as a tool call.


def _do_extract(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Extract structured JSON from unstructured text using an output schema.

    Config:
      source / inputs        — upstream ref
      model, api_key_env_var — LLM to use
      output_schema          — JSON Schema (object) — the shape of the returned dict
      system_prompt          — override default ("You extract structured data...")
      prompt_template        — override default (`{text}`)
      strict                 — true (default; missing required fields raise) |
                               false (missing → None)
    """
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    inputs = _resolve_inputs(step, state)

    output_schema = step.get("output_schema")
    if not output_schema or not isinstance(output_schema, dict):
        raise ValueError(
            "extract requires `output_schema: {type: object, properties: {...}}` "
            "(a JSON Schema object)."
        )
    strict = bool(step.get("strict", True))

    system_prompt = step.get("system_prompt") or (
        "Extract structured metadata from the input text. Call the "
        "`extract_data` tool with the extracted fields. Return only the tool call."
    )
    system_prompt = _substitute_ports(system_prompt, inputs)
    user_prompt = step.get("prompt_template", "{text}").replace("{text}", src_text)
    user_prompt = _substitute_ports(user_prompt, inputs)

    tool = {
        "type": "function",
        "function": {
            "name": "extract_data",
            "description": "Return extracted data matching the schema.",
            "parameters": output_schema,
        },
    }

    result = _completion(
        model=step["model"],
        system_prompt=system_prompt,
        user_prompt=user_prompt,
        api_key_env_var=step.get("api_key_env_var"),
        api_base_env_var=step.get("api_base_env_var"),
        temperature=step.get("temperature", 0.0),
        max_tokens=step.get("max_tokens", 1024),
        tools=[tool],
        tool_choice="required",
        reasoning_effort=step.get("reasoning_effort"),
        thinking_budget=step.get("thinking_budget"),
        prompt_caching=bool(step.get("prompt_caching", False)),
    )

    extracted: Optional[Dict[str, Any]] = None
    if result["tool_calls"]:
        raw_args = result["tool_calls"][0].get("arguments") or "{}"
        try:
            extracted = json.loads(raw_args)
        except json.JSONDecodeError as e:
            raise RuntimeError(
                f"extract: LLM returned invalid JSON in tool call: {e}. "
                f"Raw: {raw_args[:300]}"
            ) from e

    if extracted is None:
        # Some models can't be forced to call a tool (Claude models with thinking always on: LiteLLM downgrades
        # tool_choice to "auto") and answer with the JSON as text instead. Accept that when it parses.
        _content = result.get("content") or ""
        _start, _end = _content.find("{"), _content.rfind("}")
        if _start != -1 and _end > _start:
            try:
                _parsed = json.loads(_content[_start:_end + 1])
                if isinstance(_parsed, dict):
                    extracted = _parsed
            except json.JSONDecodeError:
                pass
    if extracted is None:
        if result.get("finish_reason") in ("length", "max_tokens"):
            raise RuntimeError(
                f"extract: the response hit max_tokens ({step.get('max_tokens', 1024)}) before the model called the "
                "extract_data tool. Raise this step's max_tokens: a thinking model's reasoning counts against it too."
            )
        raise RuntimeError(
            "extract: LLM did not emit a tool call. This usually means the "
            "model doesn't support forced tool calls — try a different model."
        )

    if strict:
        required = output_schema.get("required") or []
        missing = [k for k in required if k not in extracted]
        if missing:
            hint = ""
            if result.get("finish_reason") in ("length", "max_tokens"):
                hint = (
                    f" The response hit max_tokens ({step.get('max_tokens', 1024)}) before the tool call was complete:"
                    " raise this step's max_tokens (a thinking model's reasoning counts against it too)."
                )
            raise RuntimeError(
                f"extract (strict): missing required fields {missing} in extracted data"
                f" (got keys {sorted(extracted)}).{hint}"
            )

    return {
        "text": json.dumps(extracted, indent=2),
        "extracted": extracted,
        "output_schema": output_schema,
        "model": step["model"],
        "model_fingerprint": f"{step['model']}@extract",
        "materialized_at": materialized_at,
        "cost_usd": _sum_cost(result),
        "latency_ms": _sum_latency(result),
        "tokens_total": _sum_tokens(result),
        "n_llm_calls": 1,
        "op": "extract",
    }


# ── classify op ───────────────────────────────────────────────────────
#
# Text → label from a fixed set. Simplest, most common enterprise use case.
# Uses tool_choice="required" with a single-field enum parameter.


def _do_classify(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Classify source text into one of a fixed set of labels.

    Config:
      source / inputs        — upstream ref
      model, api_key_env_var — LLM
      labels                 — list of label strings (enum)
      include_rationale      — true (default) — include a one-sentence rationale
                               false → skip; smaller / cheaper prompt
      system_prompt          — override default
      prompt_template        — override default (`{text}`)
    """
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    inputs = _resolve_inputs(step, state)

    labels = step.get("labels")
    if not labels or not isinstance(labels, list):
        raise ValueError("classify requires `labels: [...]` (non-empty list of strings).")
    labels = [str(l) for l in labels]

    include_rationale = bool(step.get("include_rationale", True))

    if _is_decision_model(step.get("model")):
        words = _substitute_ports(step.get("prompt_template", "{text}").replace("{text}", src_text), inputs)
        label, sure, result = _pick(step, words, _substitute_ports(step.get("system_prompt") or "Which label fits this text best?", inputs), {l: "" for l in labels})
        if label not in labels:
            raise RuntimeError(f"classify: {step['model']} gave no label.")
        return {"text": label, "label": label, "rationale": None, "confidence": sure, "labels": labels, "model": step["model"],
                "model_fingerprint": f"{step['model']}@classify", "materialized_at": materialized_at, "op": "classify", **_agg([result])}

    props: Dict[str, Any] = {
        "label": {"type": "string", "enum": labels, "description": "The chosen label."},
    }
    required = ["label"]
    if include_rationale:
        props["rationale"] = {"type": "string", "description": "One-sentence reason for the choice."}
        required.append("rationale")

    tool = {
        "type": "function",
        "function": {
            "name": "classify",
            "description": f"Pick one label from: {', '.join(labels)}.",
            "parameters": {"type": "object", "properties": props, "required": required},
        },
    }

    system_prompt = step.get("system_prompt") or (
        f"You are a classifier. Read the input and call `classify` with one of: "
        f"{', '.join(labels)}."
    )
    system_prompt = _substitute_ports(system_prompt, inputs)
    user_prompt = step.get("prompt_template", "{text}").replace("{text}", src_text)
    user_prompt = _substitute_ports(user_prompt, inputs)

    result = _completion(
        model=step["model"],
        system_prompt=system_prompt,
        user_prompt=user_prompt,
        api_key_env_var=step.get("api_key_env_var"),
        api_base_env_var=step.get("api_base_env_var"),
        temperature=step.get("temperature", 0.0),
        max_tokens=step.get("max_tokens", 256),
        tools=[tool],
        tool_choice="required",
        reasoning_effort=step.get("reasoning_effort"),
        thinking_budget=step.get("thinking_budget"),
        prompt_caching=bool(step.get("prompt_caching", False)),
    )

    label: Optional[str] = None
    rationale: Optional[str] = None
    if result["tool_calls"]:
        try:
            args = json.loads(result["tool_calls"][0].get("arguments") or "{}")
            label = args.get("label")
            rationale = args.get("rationale")
        except json.JSONDecodeError:
            label = None

    if label not in labels:
        raise RuntimeError(
            f"classify: LLM returned invalid label {label!r} (not in {labels})."
        )

    return {
        "text": label,
        "label": label,
        "rationale": rationale,
        "labels": labels,
        "model": step["model"],
        "model_fingerprint": f"{step['model']}@classify",
        "materialized_at": materialized_at,
        "cost_usd": _sum_cost(result),
        "latency_ms": _sum_latency(result),
        "tokens_total": _sum_tokens(result),
        "n_llm_calls": 1,
        "op": "classify",
    }


# ── reduce op ─────────────────────────────────────────────────────────
#
# LLM-fold over a list — chunk-by-chunk, prior summary + next chunk →
# updated summary. Solves the "list too big for one context window"
# problem without hand-unrolling.


def _do_reduce(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Fold an LLM over chunks of a list.

    Config:
      source / inputs           — upstream returning a JSON list
      model, api_key_env_var    — LLM
      chunk_size                — items per LLM call (default 10)
      initial_prompt_template   — first-chunk prompt.
                                  Placeholders: {items}, {n}
      fold_prompt_template      — subsequent-chunk prompt.
                                  Placeholders: {prior}, {items}, {n}, {chunk_index}, {n_chunks}
      system_prompt             — optional
    """
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    inputs = _resolve_inputs(step, state)

    items = _parse_items(src_text)
    if not items:
        raise ValueError("reduce: source parsed as empty list. Provide a JSON array.")

    chunk_size = int(step.get("chunk_size", 10))
    model = step["model"]
    api_key_env_var = step.get("api_key_env_var")
    api_base_env_var = step.get("api_base_env_var")
    temperature = step.get("temperature", 0.0)
    max_tokens = step.get("max_tokens", 2048)

    system_prompt = step.get("system_prompt")
    if system_prompt:
        system_prompt = _substitute_ports(system_prompt, inputs)

    initial_tmpl = step.get(
        "initial_prompt_template",
        "You have {n} items below. Summarize them into a single coherent paragraph.\n\n{items}",
    )
    fold_tmpl = step.get(
        "fold_prompt_template",
        "Prior summary (do NOT lose information from it):\n{prior}\n\n"
        "New items ({chunk_index}/{n_chunks}, {n} items in this batch):\n{items}\n\n"
        "Update the summary to include the new items. Return one coherent paragraph.",
    )

    def _render_items(chunk: List[Any]) -> str:
        return "\n".join(
            f"- {json.dumps(it) if not isinstance(it, str) else it}"
            for it in chunk
        )

    chunks = [items[i:i + chunk_size] for i in range(0, len(items), chunk_size)]
    n_chunks = len(chunks)
    context.log.info(
        f"[reduce:{step.get('id', '?')}] folding {len(items)} item(s) in {n_chunks} chunk(s)"
    )

    all_llm_results = []
    prior_summary: str = ""

    for i, chunk in enumerate(chunks):
        rendered = _render_items(chunk)
        if i == 0:
            user_prompt = (
                initial_tmpl
                .replace("{items}", rendered)
                .replace("{n}", str(len(chunk)))
            )
        else:
            user_prompt = (
                fold_tmpl
                .replace("{prior}", prior_summary)
                .replace("{items}", rendered)
                .replace("{n}", str(len(chunk)))
                .replace("{chunk_index}", str(i + 1))
                .replace("{n_chunks}", str(n_chunks))
            )
        user_prompt = _substitute_ports(user_prompt, inputs)
        result = _completion(
            model=model, system_prompt=system_prompt, user_prompt=user_prompt,
            api_key_env_var=api_key_env_var, api_base_env_var=api_base_env_var,
            temperature=temperature, max_tokens=max_tokens,
            reasoning_effort=step.get("reasoning_effort"),
            thinking_budget=step.get("thinking_budget"),
            prompt_caching=bool(step.get("prompt_caching", False)),
        )
        all_llm_results.append(result)
        prior_summary = result["content"]

    return {
        "text": prior_summary,
        "n_items": len(items),
        "n_chunks": n_chunks,
        "chunk_size": chunk_size,
        "model": model,
        "model_fingerprint": f"{model}@reduce×{n_chunks}",
        "materialized_at": materialized_at,
        "cost_usd": _sum_cost(*all_llm_results),
        "latency_ms": _sum_latency(*all_llm_results),
        "tokens_total": _sum_tokens(*all_llm_results),
        "n_llm_calls": len(all_llm_results),
        "op": "reduce",
    }


# ── self_reflect op ───────────────────────────────────────────────────
#
# ONE LLM call producing draft + critique + revised. Cost-sensitive
# alternative to critique_loop (which is 2N+1 calls). Prompt forces the
# model to structure its response so we can parse out the revised part.


_REFLECT_RE = re.compile(
    r"REVISED\s*:\s*(.+?)(?:$|\Z)", re.IGNORECASE | re.DOTALL,
)
_DRAFT_RE = re.compile(r"DRAFT\s*:\s*(.+?)(?:CRITIQUE|REVISED)", re.IGNORECASE | re.DOTALL)
_CRITIQUE_RE = re.compile(r"CRITIQUE\s*:\s*(.+?)(?:REVISED)", re.IGNORECASE | re.DOTALL)


def _do_self_reflect(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """One-shot draft + self-critique + revised output.

    Config:
      source / inputs        — upstream ref
      model, api_key_env_var — LLM
      system_prompt          — override default (see below)
      prompt_template        — override default (`{text}`)

    The default system prompt asks for three-section output:
        DRAFT: ...
        CRITIQUE: ...
        REVISED: ...

    Parses the REVISED section as `text`; DRAFT + CRITIQUE surface in
    metadata. If the model returns a non-structured response, the entire
    content is returned as `text` and the metadata sections are None.
    """
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    inputs = _resolve_inputs(step, state)

    system_prompt = step.get("system_prompt") or (
        "You are a careful writer. Produce your response in EXACTLY three sections, "
        "each on its own set of lines:\n\n"
        "DRAFT: <your initial answer>\n\n"
        "CRITIQUE: <one paragraph of self-critique — what's weak in the draft>\n\n"
        "REVISED: <the revised answer, addressing the critique>"
    )
    system_prompt = _substitute_ports(system_prompt, inputs)
    user_prompt = step.get("prompt_template", "{text}").replace("{text}", src_text)
    user_prompt = _substitute_ports(user_prompt, inputs)

    result = _completion(
        model=step["model"],
        system_prompt=system_prompt,
        user_prompt=user_prompt,
        api_key_env_var=step.get("api_key_env_var"),
        api_base_env_var=step.get("api_base_env_var"),
        temperature=step.get("temperature", 0.0),
        max_tokens=step.get("max_tokens", 4096),
        reasoning_effort=step.get("reasoning_effort"),
        thinking_budget=step.get("thinking_budget"),
        prompt_caching=bool(step.get("prompt_caching", False)),
    )
    content = result["content"] or ""

    draft = _DRAFT_RE.search(content)
    critique = _CRITIQUE_RE.search(content)
    revised = _REFLECT_RE.search(content)

    parsed = revised is not None
    text = revised.group(1).strip() if revised else content
    if not parsed:
        context.log.warning(
            f"[self_reflect:{step.get('id', '?')}] response didn't match DRAFT/CRITIQUE/REVISED structure; "
            f"returning full content as text"
        )

    return {
        "text": text,
        "draft": draft.group(1).strip() if draft else None,
        "critique": critique.group(1).strip() if critique else None,
        "revised": revised.group(1).strip() if revised else None,
        "parsed": parsed,
        "model": step["model"],
        "model_fingerprint": f"{step['model']}@self_reflect",
        "materialized_at": materialized_at,
        "cost_usd": _sum_cost(result),
        "latency_ms": _sum_latency(result),
        "tokens_total": _sum_tokens(result),
        "n_llm_calls": 1,
        "op": "self_reflect",
    }


# ── sub_pipeline op ───────────────────────────────────────────────────
#
# Invoke an inline sub-pipeline (a `steps:` list) as ONE step of the
# outer pipeline. Enables composition + reuse of common patterns
# without duplicating YAML. The sub-pipeline runs in the same process;
# its state is completely isolated from the outer pipeline's state.


def _do_sub_pipeline(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Execute an inline sub-pipeline. Returns the specified sub-step's output.

    Config:
      source / inputs   — upstream ref (its text becomes the sub-pipeline's initial source.text)
      steps             — sub-pipeline's step list (same schema as top-level `steps:`)
      output_step_id    — which sub-step's output flows back into this asset's `text`.
                          Defaults to the last step in the sub-pipeline.
      sub_source        — optional override: `{kind: literal|file|url|database, ...}`
                          If unset, source.text = the upstream text from `source:` / `inputs:`.
    """
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    inputs = _resolve_inputs(step, state)

    sub_steps = step.get("steps")
    if not sub_steps or not isinstance(sub_steps, list):
        raise ValueError("sub_pipeline requires `steps: [...]` (inline sub-pipeline).")

    # Isolated state — no leakage from outer pipeline.
    sub_state: Dict[str, Any] = {
        "source": {"text": src_text, "source_kind": "sub_pipeline_input"},
        "__ctx__": _ctx_of(state),  # inherit partition context
        "__personas__": state.get("__personas__") or {},  # inherit personas
        "__policy__": state.get("__policy__") or {},  # inherit policy; share ONE usage dict so budgets are run-wide
        "__policy_usage__": state.setdefault("__policy_usage__", {}),
        "__agents__": state.get("__agents__") or {},  # inherit agents
    }
    sub_source = step.get("sub_source")
    if sub_source:
        sub_ctx = _ctx_of(state)
        sub_entry = _ingest(
            sub_source, context,
            partition_key=sub_ctx.get("partition_key"),
            partition_fields=sub_ctx.get("partition_fields"),
        )
        sub_state["source"] = sub_entry

    # Merge outer inputs into sub-pipeline's source text via port substitution
    # in EACH sub-step's string fields is not possible transparently; instead
    # we make outer inputs available as pre-populated sub-state entries. Any
    # sub-step can read them via `source: <port_name>`.
    for port_name, port_value in inputs.items():
        # inputs values are already resolved to text (via _resolve_inputs);
        # wrap in a step-like dict so `_get_source_text(sub_state, port_name)` works.
        sub_state[port_name] = {"text": port_value if isinstance(port_value, str) else str(port_value)}

    total_llm_calls = 0
    total_cost = 0.0
    total_latency_ms = 0
    total_tokens = 0

    for sub_step in sub_steps:
        pre_keys = set(sub_state.keys())
        _run_step(sub_step, sub_state, context)
        if sub_state.get("__parked__"):
            raise RuntimeError(f"approve step {sub_state['__parked__']['step']!r} is mode: park inside a sub_pipeline, which cannot be "
                               "checkpointed and resumed; put the gate in the outer steps, or use mode: wait")
        # Sum cost/latency across the sub-step's output.
        new_key = next(iter(set(sub_state.keys()) - pre_keys), None)
        if new_key and isinstance(sub_state[new_key], dict):
            r = sub_state[new_key]
            if r.get("cost_usd") is not None:
                total_cost += float(r["cost_usd"])
            if r.get("latency_ms") is not None:
                total_latency_ms += int(r["latency_ms"])
            if r.get("tokens_total") is not None:
                total_tokens += int(r["tokens_total"])
            if r.get("n_llm_calls") is not None:
                total_llm_calls += int(r["n_llm_calls"])

    # Return the requested step's output text.
    output_step_id = step.get("output_step_id") or _last_step_id(sub_state)
    if output_step_id not in sub_state:
        raise ValueError(
            f"sub_pipeline: output_step_id {output_step_id!r} not in sub-pipeline state. "
            f"Available: {[k for k in sub_state if not k.startswith('__')]}"
        )
    output_entry = sub_state[output_step_id]
    output_text = (
        output_entry.get("text", "") if isinstance(output_entry, dict) else str(output_entry)
    )

    return {
        "text": output_text,
        "sub_steps_run": [s.get("id") for s in sub_steps if s.get("id")],
        "output_step_id": output_step_id,
        "cost_usd": total_cost if total_cost > 0 else None,
        "latency_ms": total_latency_ms,
        "tokens_total": total_tokens if total_tokens > 0 else None,
        "n_llm_calls": total_llm_calls,
        "model_fingerprint": f"sub_pipeline[{len(sub_steps)} steps]",
        "materialized_at": materialized_at,
        "op": "sub_pipeline",
    }


# ── agent_call op ─────────────────────────────────────────────────────
#
# Universal dispatcher for pre-built agents declared in the top-level
# `agents:` block. The step-level YAML is agent-kind-agnostic:
#
#     - id: security_review
#       op: agent_call
#       agent: cisobot                    # name in agents: block
#       prompt_template: "Review: {text}"
#       extra_context:                    # optional dict merged into payload
#         priority: "{partition.priority}"
#
# Three kinds handled: openai_assistant, remote_agent, handoff.


def _json_path_get(obj: Any, path: str) -> Any:
    """Very light JSON-path — supports dot navigation into dicts + [N]
    integer indexing into lists. `$.foo.bar[0].baz`. Returns None on any
    miss rather than raising."""
    if not path or path == "$":
        return obj
    if path.startswith("$."):
        path = path[2:]
    elif path.startswith("$"):
        path = path[1:].lstrip(".")
    node: Any = obj
    for part in path.split("."):
        if not part:
            continue
        while "[" in part and part.endswith("]"):
            base, idx = part[:-1].split("[", 1)
            if base:
                if not isinstance(node, dict) or base not in node:
                    return None
                node = node[base]
            try:
                node = node[int(idx)]
            except (ValueError, IndexError, TypeError):
                return None
            part = ""
        if part:
            if not isinstance(node, dict) or part not in node:
                return None
            node = node[part]
    return node


def _sub_agent_placeholders(value: Any, prompt: str, extra: Dict[str, Any]) -> Any:
    """Deep-substitute `{prompt}` and `{extra.<key>}` into all string
    values in a dict/list/scalar tree. Non-strings pass through."""
    if isinstance(value, str):
        result = value.replace("{prompt}", prompt)
        for k, v in (extra or {}).items():
            result = result.replace("{extra." + k + "}", str(v) if not isinstance(v, str) else v)
        return result
    if isinstance(value, list):
        return [_sub_agent_placeholders(x, prompt, extra) for x in value]
    if isinstance(value, dict):
        return {k: _sub_agent_placeholders(v, prompt, extra) for k, v in value.items()}
    return value


def _call_openai_assistant(agent_cfg: Dict[str, Any], prompt: str, context) -> Dict[str, Any]:
    """OpenAI Assistants API — create thread + add message + create run +
    poll to completion + extract latest assistant message."""
    try:
        from openai import OpenAI
    except ImportError as e:
        raise ImportError(
            "agent_call (kind=openai_assistant) requires the openai SDK: "
            "pip install 'openai>=1.30.0'"
        ) from e

    assistant_id = agent_cfg.get("assistant_id")
    if not assistant_id and agent_cfg.get("assistant_id_env_var"):
        assistant_id = _env_get(agent_cfg["assistant_id_env_var"])
    if not assistant_id:
        raise ValueError(
            "openai_assistant agent needs `assistant_id:` OR `assistant_id_env_var:`"
        )

    client_kwargs: Dict[str, Any] = {}
    if agent_cfg.get("api_key_env_var"):
        v = _env_get(agent_cfg["api_key_env_var"])
        if v:
            client_kwargs["api_key"] = v
    if agent_cfg.get("api_base_env_var"):
        v = _env_get(agent_cfg["api_base_env_var"])
        if v:
            client_kwargs["base_url"] = v
    _pol_url(client_kwargs.get("base_url") or "https://api.openai.com/v1")
    client = OpenAI(**client_kwargs)

    max_wait = int(agent_cfg.get("max_wait_seconds", 300))
    thread_id = agent_cfg.get("thread_id")
    if not thread_id and agent_cfg.get("thread_id_env_var"):
        thread_id = _env_get(agent_cfg["thread_id_env_var"])

    t0 = time.time()
    if thread_id:
        context.log.info(f"[agent_call/openai_assistant] reusing thread {thread_id}")
        thread = client.beta.threads.retrieve(thread_id)
    else:
        thread = client.beta.threads.create()

    client.beta.threads.messages.create(thread_id=thread.id, role="user", content=prompt)
    run = client.beta.threads.runs.create_and_poll(
        thread_id=thread.id, assistant_id=assistant_id, timeout=max_wait,
    )
    latency_ms = int((time.time() - t0) * 1000)

    if run.status != "completed":
        raise RuntimeError(
            f"openai_assistant run status={run.status!r}: {getattr(run, 'last_error', None)}"
        )

    messages = client.beta.threads.messages.list(thread_id=thread.id, order="desc", limit=1)
    if not messages.data:
        raise RuntimeError("openai_assistant run completed but returned no messages")
    latest = messages.data[0]
    parts = [b.text.value for b in (latest.content or []) if getattr(b, "type", None) == "text"]
    text = "\n".join(parts)

    tokens_total = None
    usage = getattr(run, "usage", None)
    if usage is not None:
        try:
            tokens_total = int(usage.total_tokens)
        except (AttributeError, TypeError):
            tokens_total = None

    return {
        "text": text,
        "thread_id": thread.id,
        "run_id": run.id,
        "assistant_id": assistant_id,
        "status": run.status,
        "latency_ms": latency_ms,
        "tokens_total": tokens_total,
        "n_llm_calls": 1,
    }


def _call_remote_agent(
    agent_cfg: Dict[str, Any], prompt: str, extra: Dict[str, Any], context,
) -> Dict[str, Any]:
    """Generic HTTP agent — sync POST/GET/PUT OR async poll pattern.
    Auth via bearer OR arbitrary headers (literal + env-backed)."""
    import requests

    url = agent_cfg.get("url")
    if not url and agent_cfg.get("url_env_var"):
        url = _env_get(agent_cfg["url_env_var"])
    if not url:
        raise ValueError("remote_agent needs `url:` OR `url_env_var:`")

    method = str(agent_cfg.get("method", "POST")).upper()
    timeout = int(agent_cfg.get("timeout_seconds", 60))

    headers: Dict[str, str] = {}
    if agent_cfg.get("auth_bearer_env_var"):
        tok = _env_get(agent_cfg["auth_bearer_env_var"])
        if not tok:
            raise ValueError(
                f"remote_agent auth_bearer_env_var {agent_cfg['auth_bearer_env_var']!r} not set"
            )
        headers["Authorization"] = f"Bearer {tok}"
    for k, v in (agent_cfg.get("headers") or {}).items():
        headers[str(k)] = str(v)
    for header_name, env_var in (agent_cfg.get("headers_env") or {}).items():
        val = _env_get(env_var)
        if val is None:
            raise ValueError(
                f"remote_agent headers_env {header_name!r} references env {env_var!r} but it's unset"
            )
        headers[header_name] = val

    payload = agent_cfg.get("payload_template")
    body_str = agent_cfg.get("body_template")
    content_type = agent_cfg.get("content_type", "application/json")

    request_kwargs: Dict[str, Any] = {"headers": headers, "timeout": timeout}
    if payload is not None:
        request_kwargs["json"] = _sub_agent_placeholders(payload, prompt, extra)
    elif body_str is not None:
        request_kwargs["data"] = _sub_agent_placeholders(body_str, prompt, extra)
        headers.setdefault("Content-Type", content_type)
    else:
        if method == "POST":
            request_kwargs["json"] = {"prompt": prompt, **(extra or {})}

    t0 = time.time()
    context.log.info(f"[agent_call/remote_agent] {method} {url}")
    _pol_url(url)
    resp = requests.request(method, url, **request_kwargs)
    resp.raise_for_status()
    body = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {"_raw": resp.text}

    poll_url_path = agent_cfg.get("poll_url_path")
    poll_url: Optional[str] = _json_path_get(body, poll_url_path) if poll_url_path else None
    if poll_url:
        status_path = agent_cfg.get("poll_terminal_status_path", "$.status")
        success = set(agent_cfg.get("poll_terminal_success", ["completed", "succeeded", "done"]))
        failure = set(agent_cfg.get("poll_terminal_failure", ["failed", "cancelled", "error"]))
        poll_interval = int(agent_cfg.get("poll_interval_seconds", 5))
        poll_timeout = int(agent_cfg.get("poll_timeout_seconds", 300))

        deadline = time.time() + poll_timeout
        while time.time() < deadline:
            time.sleep(poll_interval)
            _pol_url(poll_url)
            pr = requests.get(poll_url, headers=headers, timeout=timeout)
            pr.raise_for_status()
            body = pr.json()
            status = _json_path_get(body, status_path)
            context.log.info(f"[agent_call/remote_agent] poll status={status!r}")
            if status in success:
                break
            if status in failure:
                raise RuntimeError(f"remote_agent async job failed: status={status!r}")
        else:
            raise RuntimeError(f"remote_agent async job did not complete within {poll_timeout}s")

    latency_ms = int((time.time() - t0) * 1000)

    text_path = agent_cfg.get("response_text_path", "$.text")
    text = _json_path_get(body, text_path)
    if text is None:
        text = json.dumps(body, indent=2, default=str)[:2000]
        context.log.warning(
            f"[agent_call/remote_agent] response_text_path {text_path!r} extracted no value; "
            f"returning raw body preview instead"
        )

    return {
        "text": str(text),
        "url": url,
        "method": method,
        "status_code": resp.status_code,
        "response_body": body,
        "polled": bool(poll_url),
        "latency_ms": latency_ms,
    }


def _call_handoff_agent(
    agent_cfg: Dict[str, Any], prompt: str, extra: Dict[str, Any], context,
) -> Dict[str, Any]:
    """Handoff kind — invoke a Python callable. Same shape as the
    stand-alone `handoff` op, packaged as an agents:-block entry so
    step-level YAML matches openai_assistant / remote_agent."""
    import importlib

    entry_module = agent_cfg.get("entry_module")
    entry_callable = agent_cfg.get("entry_callable")
    if not entry_module or not entry_callable:
        raise ValueError("handoff agent needs `entry_module` + `entry_callable`")
    output_text_key = agent_cfg.get("output_text_key", "final_answer")
    framework = agent_cfg.get("framework")

    initial_state = {"prompt": prompt}
    initial_state.update(extra or {})

    try:
        mod = importlib.import_module(entry_module)
    except ImportError as e:
        raise ImportError(f"handoff agent: could not import {entry_module!r}: {e}") from e
    fn = getattr(mod, entry_callable, None)
    if fn is None or not callable(fn):
        raise ValueError(f"handoff agent: {entry_callable!r} is not callable in {entry_module!r}")

    t0 = time.time()
    context.log.info(f"[agent_call/handoff] {framework or 'user'} → {entry_module}.{entry_callable}")
    result = fn(**initial_state)
    latency_ms = int((time.time() - t0) * 1000)

    if isinstance(result, dict):
        text_val = result.get(output_text_key, "")
        text = text_val if isinstance(text_val, str) else json.dumps(text_val, default=str)
    elif isinstance(result, str):
        text = result
    else:
        text = str(result)

    return {
        "text": text,
        "framework": framework,
        "entry_module": entry_module,
        "entry_callable": entry_callable,
        "framework_result": result if isinstance(result, dict) else {"_result": result},
        "latency_ms": latency_ms,
    }


_AGENT_KIND_HANDLERS = {
    "openai_assistant": _call_openai_assistant,
    "remote_agent": _call_remote_agent,
    "handoff": _call_handoff_agent,
}


def _do_agent_call(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Dispatch to a pre-built agent declared in the top-level `agents:` block.

    Config:
      agent           — name in `agents:` (required)
      prompt_template — user prompt (default `{text}`). Placeholders:
                        `{text}` (source), `{port_name}` (typed inputs),
                        `{partition.<name>}` (composite partition key parts).
      source / inputs — usual upstream ref
      extra_context   — optional dict; merged into the agent's payload
                        (available as `{extra.<key>}` in payload_template).
    """
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    inputs = _resolve_inputs(step, state)

    agents = state.get("__agents__") or {}
    agent_name = step.get("agent")
    if not agent_name:
        raise ValueError("agent_call requires `agent: <name>` (a name in the top-level agents: block)")
    if agent_name not in agents:
        raise ValueError(
            f"agent_call: agent {agent_name!r} not in `agents:` block. "
            f"Available: {sorted(agents.keys())}"
        )
    agent_cfg = dict(agents[agent_name])
    kind = agent_cfg.pop("kind", None)
    if kind not in _AGENT_KIND_HANDLERS:
        raise ValueError(
            f"agent_call: agent {agent_name!r} has invalid kind {kind!r}. "
            f"Valid: {sorted(_AGENT_KIND_HANDLERS.keys())}"
        )

    prompt_template = step.get("prompt_template", "{text}")
    prompt = prompt_template.replace("{text}", src_text)
    prompt = _substitute_ports(prompt, inputs)
    extra_context = _sub_agent_placeholders(step.get("extra_context") or {}, src_text, {})
    for k, v in inputs.items():
        prompt = prompt.replace("{" + k + "}", v if isinstance(v, str) else str(v))

    handler = _AGENT_KIND_HANDLERS[kind]
    if kind == "openai_assistant":
        result = handler(agent_cfg, prompt, context)
    else:
        result = handler(agent_cfg, prompt, extra_context, context)

    return {
        **result,
        "agent": agent_name,
        "agent_kind": kind,
        "materialized_at": materialized_at,
        "op": "agent_call",
    }


# ── delegate op ──────────────────────────────────────────────────────
#
# Dynamic sibling of `route`/`agent_call`: instead of picking from a fixed,
# inline-YAML specialist/agent list, the candidate pool is DISCOVERED --
# from AgentCardComponent instances declared in the same project (sibling
# scan, same mechanism EnhancedDataQualityChecks uses to auto-inherit a
# checked asset's partitions_def) and/or an external agent-card manifest
# (same manifest_url/manifest_path dual-source loader as
# CatalogAgentComponent). The picker LLM reuses `route`'s exact
# forced-function-call mechanism, just over a dynamic list instead of a
# static one. Invocation reuses this file's own _call_mcp_tool_async /
# _call_remote_agent verbatim -- no new network-call code.


def _discover_sibling_agent_cards(context: dg.ComponentLoadContext) -> List[Dict[str, Any]]:
    """Scan sibling components in the same defs folder for AgentCardComponent
    instances and pull each one's `agent_card` metadata off its AssetSpec.

    Mirrors EnhancedDataQualityChecks._discover_sibling_assets
    (asset_checks/enhanced_data_quality_checks/component.py) almost exactly:
    same context.build_defs(parent_path) mechanism, same bare
    try/except: pass fallback so a broken sibling can't break this
    pipeline's own load. Must run at BUILD time (this needs a real
    ComponentLoadContext) -- build_defs() calls this once and threads the
    result into runtime state via __sibling_agent_cards__, since the
    runtime AssetExecutionContext _do_delegate actually runs with has no
    .build_defs()/.path of its own.
    """
    cards: List[Dict[str, Any]] = []
    try:
        parent_path = context.path.parent if hasattr(context.path, "parent") else None
        if not parent_path:
            return cards
        sibling_defs = context.build_defs(parent_path)
        if sibling_defs:
            # AgentCardComponent/AgentCardWorkspaceComponent emit bare
            # dg.AssetSpec entries (declare-only, no compute) -- those don't
            # have .keys/.get_asset_spec like an AssetsDefinition does, so
            # resolve_all_asset_specs() is needed here to normalize both
            # shapes instead of iterating sibling_defs.assets directly.
            for spec in sibling_defs.resolve_all_asset_specs():
                card = (spec.metadata or {}).get("agent_card") if spec else None
                if card and card.get("agent_id"):
                    cards.append(card)
    except Exception:
        pass
    return cards


def _load_external_agent_manifest(
    manifest_path: Optional[str], manifest_url: Optional[str], log
) -> List[Dict[str, Any]]:
    """Load a flat JSON array of agent-card dicts -- same manifest_path
    (local-file precedence) / manifest_url (urlopen) dual-source loader as
    CatalogAgentComponent (assets/ai/catalog_agent/component.py), reading
    agent cards instead of component-schema entries."""
    if not manifest_path and not manifest_url:
        return []
    try:
        if manifest_path:
            with open(manifest_path, encoding="utf-8") as f:
                data = json.load(f)
        else:
            from urllib.request import urlopen
            _pol_url(manifest_url)
            with urlopen(manifest_url, timeout=30) as resp:
                data = json.load(resp)
        if isinstance(data, dict):
            data = data.get("agents") or data.get("cards") or []
        return [c for c in data if isinstance(c, dict) and c.get("agent_id")]
    except Exception as e:
        log.warning(f"[delegate] failed to load agent registry manifest: {e}")
        return []


def _do_delegate(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Dynamic sibling of `route`: an LLM picks the best-matching agent card
    from a DISCOVERED pool (sibling AgentCardComponent instances + an
    optional external manifest) instead of a fixed, inline-YAML list, then
    invokes the pick over MCP or plain HTTP.

    Config:
      task                 — free-text description of what this step needs
                             done (also passed to the invoked agent as its
                             instruction).
      required_tags        — optional list; pre-filters candidates by skill
                             tag (topic/domain) before the picker LLM ever
                             sees them.
      required_capabilities — optional list; pre-filters candidates by
                             card.capabilities (OUR OWN verb taxonomy --
                             e.g. critique, supervise, triage, translate,
                             summarize, classify, lookup, extract, generate,
                             code_review -- NOT part of the A2A or MCP
                             standard, just a convention for this repo. See
                             agent_card/README.md for the recommended starter
                             list). This is the lever that keeps delegate
                             usable at fleet scale: narrow hundreds of
                             registered agents down to the handful that can
                             even perform the kind of action needed, before
                             any LLM reasoning over prose descriptions.
      input_mode           — MIME type of what this step is actually sending
                             (default "text/plain", the common case for this
                             text-based pipeline). Candidates that DO declare
                             default_input_modes (a real, required A2A
                             AgentCard field) but don't list this mode are
                             dropped before picking. Cards that don't declare
                             modes at all are never excluded by this check
                             (permissive-if-undeclared).
      registry             — {manifest_url, manifest_path, discover_siblings=True,
                             max_candidates=20}. Sibling cards are discovered ONCE
                             at build time (see build_defs) and passed in via
                             state["__sibling_agent_cards__"] -- this op only
                             reads them, it does not call context.build_defs()
                             itself (that method only exists on the build-time
                             ComponentLoadContext, not the runtime
                             AssetExecutionContext this op actually runs with).
      picker                — {model, api_key_env_var, [api_base_env_var,
                             temperature, max_tokens, reasoning_effort,
                             thinking_budget]}
      fallback              — agent_id to use if the picker fails to pick validly.
      validate_mcp_schema   — default True. For an MCP-backed pick, lists the
                             server's tools and validates the rendered
                             tool_args against the tool's own real,
                             server-declared inputSchema (a required MCP
                             field) BEFORE calling -- catches a
                             tool_args_template that doesn't actually match
                             the real tool, with a clear error, instead of a
                             confusing live MCP failure or silently-wrong
                             data the server happens to tolerate. Set False
                             only if a server's schema introspection is
                             broken/unreliable.
      source / inputs       — usual upstream ref; optional (task: stands alone).

    Note on ceiling: required_tags/required_capabilities/input_mode and
    validate_mcp_schema are the real enforcement surfaces available (A2A
    modes + MCP inputSchema, plus this project's own capability-tag convention) --
    there's no standard for deeper semantic/structural matching than "does
    the declared MIME type match" / "does the JSON Schema validate." An
    agent can still be the wrong SEMANTIC fit for a task even if it passes
    every check here; that's still the picker LLM's job.
    """
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    inputs = _resolve_inputs(step, state)

    task = step.get("task")
    if not task:
        raise ValueError("delegate requires `task: <free text>`")
    # `{port_name}` substitution from `inputs:` (same primitive every other
    # op uses) -- the docstring above has always claimed this works; it
    # didn't, until now (found while building a 3-step debate example that
    # needed an arbitrator step's task to reference BOTH prior arguments by
    # name). Substituting here means {prompt} downstream (tool_args_template/
    # HTTP payload) already carries the joined content too, for free.
    task = _substitute_ports(task, inputs)

    registry = step.get("registry") or {}
    sibling_cards = state.get("__sibling_agent_cards__") or []
    if not registry.get("discover_siblings", True):
        sibling_cards = []
    external_cards = _load_external_agent_manifest(
        registry.get("manifest_path"), registry.get("manifest_url"), context.log
    )

    pool: Dict[str, Dict[str, Any]] = {}
    for card in external_cards:  # external first, siblings win on agent_id conflict
        pool[card["agent_id"]] = card
    for card in sibling_cards:
        pool[card["agent_id"]] = card

    candidates = list(pool.values())

    required_tags = set(step.get("required_tags") or [])
    if required_tags:
        candidates = [
            c for c in candidates
            if required_tags & {t for s in (c.get("skills") or []) for t in (s.get("tags") or [])}
        ]

    required_capabilities = set(step.get("required_capabilities") or [])
    if required_capabilities:
        candidates = [
            c for c in candidates
            if required_capabilities & set(c.get("capabilities") or [])
        ]

    input_mode = step.get("input_mode", "text/plain")
    candidates = [
        c for c in candidates
        if not c.get("default_input_modes") or input_mode in c["default_input_modes"]
    ]

    max_candidates = registry.get("max_candidates", 20)
    candidates = candidates[:max_candidates]

    if not candidates:
        raise RuntimeError(
            "delegate: no agent cards available (checked sibling AgentCardComponent "
            "instances + registry.manifest_url/manifest_path, after required_tags/"
            "required_capabilities/input_mode filtering)."
        )

    ids = [c["agent_id"] for c in candidates]
    if len(set(ids)) != len(ids):
        raise ValueError(f"delegate: duplicate agent_id in discovered pool: {ids}")

    # One tool per candidate card -- same forced-function-call mechanism as
    # `route`, just over a dynamic list instead of a static `specialists:`.
    # Surfacing capabilities/modes here is a soft guard (helps the picker
    # avoid an implausible pick) on top of the hard filters above -- it does
    # NOT fetch live MCP schemas per candidate (that would mean one network
    # round-trip per candidate just to build this prompt, which doesn't
    # scale to hundreds of agents). Live schema validation happens once,
    # after a pick is made, in the invocation step below.
    tools = []
    for c in candidates:
        skills_desc = "; ".join(
            f"{s.get('name', s.get('id', ''))}: {s.get('description', '')}"
            for s in (c.get("skills") or [])
        )
        description = f"{c.get('description', '')} Skills: {skills_desc}"
        if c.get("capabilities"):
            description += f" Capabilities: {', '.join(c['capabilities'])}."
        if c.get("default_input_modes") or c.get("default_output_modes"):
            description += (
                f" Accepts: {', '.join(c.get('default_input_modes') or ['any'])}."
                f" Returns: {', '.join(c.get('default_output_modes') or ['any'])}."
            )
        description = description[:1000]
        tools.append({
            "type": "function",
            "function": {
                "name": c["agent_id"],
                "description": description,
                "parameters": {
                    "type": "object",
                    "properties": {
                        "reasoning": {
                            "type": "string",
                            "description": "One-sentence reason this agent fits the task.",
                        },
                    },
                    "required": ["reasoning"],
                },
            },
        })

    picker = step.get("picker") or {}
    picker_model = picker.get("model")
    if not picker_model:
        raise ValueError("delegate requires `picker: {model: ...}`")

    picker_system = (
        "You are an agent router. Given a task, pick the ONE registered "
        "agent best suited to perform it, from the function list provided. "
        "You must call exactly one function."
    )
    context.log.info(
        f"[delegate:{step.get('id', '?')}] picking among {len(candidates)} "
        f"registered agents via {picker_model}"
    )

    picker_result = _completion(
        model=picker_model,
        system_prompt=picker_system,
        user_prompt=task if not src_text else f"{task}\n\nContext:\n{src_text}",
        api_key_env_var=picker.get("api_key_env_var"),
        api_base_env_var=picker.get("api_base_env_var"),
        temperature=picker.get("temperature", 0.0),
        max_tokens=picker.get("max_tokens", 300),
        tools=tools,
        tool_choice="required",
        reasoning_effort=picker.get("reasoning_effort"),
        thinking_budget=picker.get("thinking_budget"),
    )

    selected = None
    reasoning = None
    picking_source = "picker_tool_call"
    if picker_result["tool_calls"]:
        pick = picker_result["tool_calls"][0]["name"]
        if pick in ids:
            selected = pick
            try:
                args = json.loads(picker_result["tool_calls"][0]["arguments"] or "{}")
                reasoning = args.get("reasoning")
            except json.JSONDecodeError:
                reasoning = None
        else:
            context.log.warning(f"[delegate] picker chose unknown agent_id {pick!r}")

    fallback = step.get("fallback")
    if selected is None:
        if fallback is None or fallback not in ids:
            raise RuntimeError(
                f"delegate: picker failed to choose a valid agent and no valid "
                f"fallback set (candidates: {ids})"
            )
        context.log.warning(f"[delegate] falling back to {fallback!r}")
        selected = fallback
        picking_source = "fallback"

    card = next(c for c in candidates if c["agent_id"] == selected)
    invocation = card.get("invocation") or {}
    context.log.info(f"[delegate] selected agent_id={selected}")

    t0 = time.time()
    if invocation.get("mcp_server"):
        import asyncio
        server_cfg = _resolve_mcp_server_cfg(invocation["mcp_server"], context, where=f"delegate:{selected}")
        tool_name = invocation.get("tool_name")
        if not tool_name:
            raise ValueError(
                f"delegate: agent {selected!r} invocation.mcp_server set but "
                f"no invocation.tool_name"
            )
        args_template = invocation.get("tool_args_template") or {"task": "{prompt}"}
        tool_args = _sub_agent_placeholders(args_template, task, {"src_text": src_text})
        try:
            mcp_result = asyncio.run(
                _call_mcp_tool_async(
                    log=context.log, server_cfg=server_cfg, tool_name=tool_name,
                    tool_args=tool_args, parse_as="auto",
                    validate_input_schema=step.get("validate_mcp_schema", True),
                    run_id=getattr(context, "run_id", None),
                )
            )
        except _BaseExceptionGroup as eg:
            # Recursively unwrap nested anyio ExceptionGroups (mcp lib nests
            # session-level and stdio_client-level task groups) -- same
            # unwrapping as _do_mcp_call, for the same reason.
            def _first_leaf(exc):
                while isinstance(exc, _BaseExceptionGroup) and exc.exceptions:
                    exc = exc.exceptions[0]
                return exc

            inner = _first_leaf(eg)
            context.log.error(f"[delegate] mcp call failed: {type(inner).__name__}: {inner}")
            raise inner from eg
        if mcp_result["is_error"]:  # what went wrong is not an answer
            raise RuntimeError(f"delegate: agent {selected!r} failed: {mcp_result['raw'][:1000]}")
        value = mcp_result["value"]
        if invocation.get("response_text_path"):
            value = _json_path_get(value, invocation["response_text_path"])
            if value is None:
                raise RuntimeError(f"delegate: agent {selected!r} answered without {invocation['response_text_path']}: {mcp_result['raw'][:500]}")
        text = (
            value if isinstance(value, str) else json.dumps(value, indent=2, default=str)
            if mcp_result["kind"] == "json" else mcp_result["raw"]
        )
        invocation_mode = "mcp"
        invocation_detail = {"tool_name": tool_name, "transport": server_cfg.get("type", "stdio")}
    elif invocation.get("http"):
        extra_context = {"src_text": src_text}
        remote_result = _call_remote_agent(invocation["http"], task, extra_context, context)
        text = remote_result["text"]
        invocation_mode = "http"
        invocation_detail = {"url": remote_result["url"], "status_code": remote_result["status_code"]}
    else:
        raise ValueError(
            f"delegate: agent {selected!r} card has no invocation.mcp_server "
            f"or invocation.http"
        )
    latency_ms = int((time.time() - t0) * 1000)

    return {
        "text": text,
        "picked_agent_id": selected,
        "picker_reasoning": reasoning,
        "picking_source": picking_source,
        "invocation_mode": invocation_mode,
        "invocation_detail": invocation_detail,
        "candidates_considered": ids,
        "materialized_at": materialized_at,
        "latency_ms": latency_ms,
        "op": "delegate",
    }


def _resolve_component_class(component_type: str):
    """Resolve a dotted `component_type` string to a real class, at STEP
    EXECUTION time (inside a running op) -- NOT via a full `dg` CLI /
    component-tree bootstrap, which this environment can't always do.

    For `dagster_community_components.<ClassName>` (how every component in
    this repo is addressed, in YAML `type:` and everywhere else), resolves
    via that package's own `_CLASS_PATHS` registry + `_PACKAGE_ROOT`, trying
    both the installed-package layout (`assets/` nested under the package)
    and this repo's own dev layout (`assets/` as a sibling of the package
    dir) -- both are real, valid layouts depending on how this is deployed.

    For anything else, falls back to a plain `importlib.import_module` +
    getattr (same convention as the `handoff` op's entry_module/entry_callable).
    """
    import importlib
    import importlib.util
    from pathlib import Path

    if component_type.startswith("dagster_community_components."):
        class_name = component_type.rsplit(".", 1)[1]
        import dagster_community_components as dcc

        rel_path = dcc._CLASS_PATHS.get(class_name)
        if not rel_path:
            raise ValueError(
                f"invoke_component: {class_name!r} is not registered in "
                f"dagster_community_components._CLASS_PATHS."
            )
        pkg_dir = Path(dcc.__file__).resolve().parent
        for candidate_root in (pkg_dir, pkg_dir.parent):
            full_path = candidate_root / rel_path
            if full_path.exists():
                spec = importlib.util.spec_from_file_location(class_name, full_path)
                mod = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(mod)
                return getattr(mod, class_name)
        raise ImportError(
            f"invoke_component: could not locate {class_name}'s component.py at "
            f"either {pkg_dir / rel_path} or {pkg_dir.parent / rel_path}."
        )

    module_path, _, class_name = component_type.rpartition(".")
    if not module_path:
        raise ValueError(
            f"invoke_component: component_type must be a dotted path "
            f"'module.ClassName', got {component_type!r}"
        )
    try:
        mod = importlib.import_module(module_path)
    except ImportError as e:
        raise ImportError(f"invoke_component: could not import {module_path!r}: {e}") from e
    cls = getattr(mod, class_name, None)
    if cls is None:
        raise ValueError(f"invoke_component: {class_name!r} not found in {module_path!r}")
    return cls


def _fill_invoke_component_graph_placeholders(cls: Any, attributes: Dict[str, Any], step_id: str) -> Dict[str, Any]:
    """invoke_component bypasses the asset graph entirely, but most components' own Pydantic model still
    requires `asset_name`, and exactly one of `upstream_asset_key`/`source`, just to construct -- their
    VALUE never matters here (no real asset gets registered). Rather than make every pipeline author
    discover and hand-write a placeholder for these (the repo-wide field names for this are consistent
    enough to rely on), fill in a harmless one for whichever of these three the target component
    actually declares as a field AND `attributes` left unset. Never overrides a value the author did
    set. Any OTHER required field the target has (uncommon for invoke_component's usual deterministic-
    transform targets) still surfaces via the instantiate/build_defs error messages below, unchanged."""
    fields = getattr(cls, "model_fields", None) or {}
    filled = dict(attributes)
    if "asset_name" in fields and "asset_name" not in filled:
        filled["asset_name"] = f"invoke_component_{step_id}"
    has_upstream_key_field = "upstream_asset_key" in fields
    has_source_field = "source" in fields
    if has_upstream_key_field and "upstream_asset_key" not in filled and (not has_source_field or "source" not in filled):
        filled["upstream_asset_key"] = "invoke_component/unused_upstream"
    return filled


def _json_safe_record(obj: Any) -> Any:
    """Recursively coerce a value into something guaranteed JSON-safe (None/str/bool/int/float/list/dict with str
    keys) -- the exact set `_to_jsonable` (the park checkpoint writer) accepts. Duck-typed, no numpy/pandas import
    needed: a numpy scalar's `.item()` returns its native Python equivalent; a pandas Timestamp/date's `.isoformat()`
    returns a string; NaN/NaT-like sentinels compare unequal to themselves. Never raises -- anything unrecognized
    is stringified, the same fallback `json.dumps(..., default=str)` already uses for the human-readable preview.
    Used by `_do_invoke_component` so its `items` output can always be park-checkpointed, regardless of what the
    invoked component's own compute function returned (a DataFrame, a list of dicts, anything)."""
    if obj is None:
        return None
    if isinstance(obj, (str, bool, int, float)):
        if isinstance(obj, float) and obj != obj:  # NaN
            return None
        return obj
    if isinstance(obj, dict):
        return {str(k): _json_safe_record(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_json_safe_record(v) for v in obj]
    try:
        if obj != obj:  # NaN/NaT-like sentinels
            return None
    except Exception:
        pass
    item = getattr(obj, "item", None)
    if callable(item):
        try:
            return _json_safe_record(item())
        except Exception:
            pass
    isoformat = getattr(obj, "isoformat", None)
    if callable(isoformat):
        try:
            return isoformat()
        except Exception:
            pass
    return str(obj)


def _do_invoke_component(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Invoke an EXISTING component's real asset compute function directly,
    in-process, against the pipeline's current in-flight data -- without
    registering it as a Dagster asset or touching the asset graph/lineage at
    all. This is how a deterministic transform already in the component
    catalog (filter, rank, dedupe, ...) gets reused mid-pipeline, between two
    agent steps, instead of reimplementing its logic here.

    Mechanism: resolve `component_type` (see _resolve_component_class),
    instantiate it with `attributes` (same shape as its own YAML config),
    call its REAL build_defs() to get the real AssetsDefinition, then call
    THAT directly as a function -- Dagster assets are directly callable,
    the same mechanism Dagster's own testing docs use -- with a
    `dagster.build_asset_context()` (a real, public Dagster testing utility
    for invoking an asset's body outside of a real run) and the pipeline's
    current data converted to a DataFrame. No real run, no materialization
    event, no new node in the asset graph.

    Config:
      component_type  — dotted path, e.g.
                        "dagster_community_components.FilterComponent".
      attributes      — dict passed to the component's constructor (same
                        fields as its own YAML `attributes:` block).
                        `asset_name` and (exactly one of) `upstream_asset_key`/
                        `source` are filled in automatically with a harmless
                        placeholder when the target component declares them
                        and `attributes` leaves them unset -- their VALUE
                        never matters here (no real asset gets registered).
                        Set them explicitly only if you want to override the
                        placeholder. A target with some OTHER required,
                        asset-graph-only field still needs it passed by hand
                        (the instantiate/build_defs error below names it).
      input_kwarg     — which of the target asset's input names receives
                        the data. Auto-detected when the asset declares
                        exactly one input (the common case for a
                        single-upstream transform); required if it
                        declares more than one or zero.
      asset_name      — if the target's build_defs() returns more than one
                        asset, the (Dagster) asset name to pick.
      resources       — optional dict forwarded to
                        dg.build_asset_context(resources=...), for a target
                        that needs a real Dagster resource (e.g. a
                        warehouse client) to run.
      partition_key   — optional, forwarded to build_asset_context.
      source / inputs — usual upstream ref; its text is parsed as a JSON
                        list (same _parse_items as `map`/`reduce`) and
                        turned into a DataFrame for the target's input.
    """
    import pandas as pd

    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""

    component_type = step.get("component_type")
    if not component_type:
        raise ValueError("invoke_component requires `component_type: <dotted path>`")
    attributes = dict(step.get("attributes") or {})

    _pol_component(component_type)

    cls = _resolve_component_class(component_type)
    attributes = _fill_invoke_component_graph_placeholders(cls, attributes, step.get("id", "?"))
    try:
        comp = cls(**attributes)
    except Exception as e:
        raise ValueError(
            f"invoke_component: failed to instantiate {component_type!r} with "
            f"attributes={attributes!r}: {e}. If the error names an asset-graph-only field "
            f"(upstream_asset_key, source, asset_name, ...), its value doesn't matter here -- "
            f"no real asset gets registered -- pass any placeholder, e.g. "
            f"upstream_asset_key: 'placeholder/upstream'."
        ) from e

    try:
        defs = comp.build_defs(None)
    except Exception as e:
        raise ValueError(
            f"invoke_component: {component_type!r}.build_defs() failed: {e}. "
            f"Check that `attributes` satisfies that component's own required "
            f"fields -- asset-graph-only ones included (upstream_asset_key, source, "
            f"asset_name, ...): their value doesn't matter here, no real asset gets "
            f"registered, so pass any placeholder, e.g. upstream_asset_key: "
            f"'placeholder/upstream'."
        ) from e

    assets_defs = [a for a in (defs.assets or []) if hasattr(a, "op")]
    if not assets_defs:
        raise ValueError(
            f"invoke_component: {component_type!r}'s build_defs() produced no "
            f"invokable AssetsDefinition (a declare-only/external component "
            f"isn't valid here -- there's no compute function to call)."
        )
    asset_selector = step.get("asset_name")
    if asset_selector:
        matching = [a for a in assets_defs if asset_selector in [k.to_user_string() for k in a.keys]]
        if not matching:
            available = [k.to_user_string() for a in assets_defs for k in a.keys]
            raise ValueError(
                f"invoke_component: no asset named {asset_selector!r} in "
                f"{component_type!r}'s build_defs() (available: {available})"
            )
        assets_def = matching[0]
    elif len(assets_defs) == 1:
        assets_def = assets_defs[0]
    else:
        available = [k.to_user_string() for a in assets_defs for k in a.keys]
        raise ValueError(
            f"invoke_component: {component_type!r}'s build_defs() produced "
            f"{len(assets_defs)} assets ({available}); set `asset_name` to pick one."
        )

    input_names = list(assets_def.op.ins.keys())
    input_kwarg = step.get("input_kwarg")
    if not input_kwarg:
        if len(input_names) == 1:
            input_kwarg = input_names[0]
        elif len(input_names) == 0:
            input_kwarg = None
        else:
            raise ValueError(
                f"invoke_component: {component_type!r}'s asset takes multiple "
                f"inputs {input_names} -- set `input_kwarg` to pick which one "
                f"receives this step's data."
            )

    items = _parse_items(src_text) if src_text else []
    df = pd.DataFrame(items)

    resources = step.get("resources") or None
    partition_key = step.get("partition_key")
    asset_ctx = dg.build_asset_context(resources=resources, partition_key=partition_key)

    call_kwargs = {input_kwarg: df} if input_kwarg else {}
    context.log.info(
        f"[invoke_component:{step.get('id', '?')}] {component_type} "
        f"({len(items)} input row(s) → {input_kwarg or 'no input'})"
    )
    t0 = time.time()
    try:
        result = assets_def(asset_ctx, **call_kwargs)
    except Exception as e:
        raise RuntimeError(
            f"invoke_component: {component_type!r} raised during direct "
            f"invocation: {e}"
        ) from e
    latency_ms = int((time.time() - t0) * 1000)

    # Defensive Output/MaterializeResult unwrap -- same convention several
    # components (e.g. FilterComponent, for ITS OWN upstream input) already
    # use for authors who annotate `-> Output` instead of the value type.
    if hasattr(result, "value") and hasattr(result, "metadata"):
        result = result.value
    try:
        import polars as pl
        if isinstance(result, pl.DataFrame):
            result = result.to_pandas()
    except ImportError:
        pass

    if isinstance(result, pd.DataFrame):
        records = result.to_dict(orient="records")
    elif isinstance(result, list):
        records = result
    elif isinstance(result, dict):
        records = [result]
    else:
        records = None

    if records is not None:
        # Coerced JSON-safe (not just str()-ified): numpy/pandas scalar types (int64, Timestamp, NaN, ...) a
        # DataFrame result commonly carries are not guaranteed JSON-safe on their own, and a park gate later in
        # the pipeline checkpoints the full state as strict JSON (_to_jsonable) -- see _json_safe_record.
        safe_records = [_json_safe_record(r) for r in records]
        text = json.dumps(safe_records, default=str)
        items_out = [{"item": r, "text": json.dumps(r, default=str)} for r in safe_records]
        n_items = len(records)
    else:
        text = str(result)
        items_out = None
        n_items = None

    return {
        "text": text,
        "items": items_out,
        "n_items": n_items,
        "component_type": component_type,
        "asset_name": [k.to_user_string() for k in assets_def.keys][0] if assets_def.keys else None,
        "input_kwarg": input_kwarg,
        "n_input_rows": len(items),
        "materialized_at": materialized_at,
        "latency_ms": latency_ms,
        "op": "invoke_component",
    }


def _do_filter(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Deterministic row filter -- no LLM, no asset/lineage node, no invoke_component overhead. Same `condition`
    syntax as the standalone FilterComponent (a pandas `.query()` expression, e.g. `'amount > 10 and status ==
    "urgent"'`) -- the common "label, keep the matching ones, ask a person" shape without reaching for
    invoke_component just to filter rows. Output is always JSON-safe (built via pandas' own `to_json`, which
    correctly converts numpy/pandas scalar types), so it composes freely with a later `approve: {mode: park}` gate."""
    import pandas as pd

    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    condition = step.get("condition")
    if not condition:
        raise ValueError("filter requires `condition:` (a pandas query expression)")
    negate = bool(step.get("negate", False))

    items_in = _parse_items(src_text) if src_text else []
    df = pd.DataFrame(items_in)
    t0 = time.time()
    if df.empty:
        kept = df
    else:
        expr = condition if not negate else f"not ({condition})"
        try:
            kept = df.query(expr)
        except Exception as e:
            raise ValueError(f"filter: condition {condition!r} failed: {e}") from e
    records = json.loads(kept.to_json(orient="records")) if not kept.empty else []
    latency_ms = int((time.time() - t0) * 1000)
    text = json.dumps(records)
    items_out = [{"item": r, "text": json.dumps(r)} for r in records]
    context.log.info(f"[filter:{step.get('id', '?')}] {len(items_in)} row(s) -> {len(records)} kept (condition={condition!r}, negate={negate})")

    return {
        "text": text,
        "items": items_out,
        "n_items": len(records),
        "n_input_rows": len(items_in),
        "condition": condition,
        "negate": negate,
        "materialized_at": materialized_at,
        "latency_ms": latency_ms,
        "op": "filter",
    }


def _do_group(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Deterministic grouping -- no LLM. Groups the source's list items by one field's value into
    `{key, records: [...]}` shapes, one per distinct value -- so a downstream step sees a group's
    full records together (list-of-dicts), instead of the parallel-lists shape
    `invoke_component`+`SummarizeComponent` groupby+aggregation produces (awkward for a model to
    read: times/amounts/countries as separate same-length lists the model must zip back together
    itself). A group's `records` is itself a list of items, so it composes directly with `map`'s
    own `{item}` handling (map a prompt over each group) or a `synthesize`/`llm_call` reading the
    group as one unit.

    Config:
      source / inputs — usual upstream ref; its text is parsed as a JSON list (same _parse_items
                        as map/reduce/filter)
      key             — field name to group records by (required). Records missing this field are
                        dropped (counted in `n_missing_key`), not put in their own null group.
      sort            — 'none' (default; groups appear in first-seen order) | 'key' (sorted
                        ascending by key value)
    """
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    key_field = step.get("key")
    if not key_field:
        raise ValueError("group requires `key:` (the field name to group records by)")
    sort = step.get("sort", "none")
    if sort not in ("none", "key"):
        raise ValueError(f"group: sort must be 'none' or 'key', got {sort!r}")

    items_in = _parse_items(src_text) if src_text else []
    t0 = time.time()
    groups: Dict[str, Dict[str, Any]] = {}
    order: List[str] = []
    n_missing_key = 0
    for item in items_in:
        if not isinstance(item, dict) or key_field not in item:
            n_missing_key += 1
            continue
        key_val = item[key_field]
        key_str = key_val if isinstance(key_val, str) else json.dumps(key_val, default=str)
        if key_str not in groups:
            groups[key_str] = {"key": key_val, "records": []}
            order.append(key_str)
        groups[key_str]["records"].append(item)
    group_keys = sorted(order, key=lambda k: groups[k]["key"]) if sort == "key" else order
    records = [groups[k] for k in group_keys]
    latency_ms = int((time.time() - t0) * 1000)
    text = json.dumps(records)
    items_out = [{"item": r, "text": json.dumps(r)} for r in records]
    if n_missing_key:
        context.log.warning(f"[group:{step.get('id', '?')}] {n_missing_key} item(s) missing key {key_field!r}, skipped")
    context.log.info(f"[group:{step.get('id', '?')}] {len(items_in)} row(s) -> {len(records)} group(s) by {key_field!r}")

    return {
        "text": text,
        "items": items_out,
        "n_items": len(records),
        "n_input_rows": len(items_in),
        "n_missing_key": n_missing_key,
        "key_field": key_field,
        "materialized_at": materialized_at,
        "latency_ms": latency_ms,
        "op": "group",
    }


# ── Reasoning & governance ops ───────────────────────────────────────────────
#
#   verify     check an answer against evidence (grounding): verdict + score + unsupported claims
#   eval       score an output against a weighted rubric (LLM-as-judge), optional reference, hard gate
#   best_of_n  N candidates -> pick the best by a verifier (or majority vote / self-consistency)
#   cascade    cheapest model first, escalate to stronger models until a verifier accepts
#   plan       plan -> execute (optionally with tools) -> verify each step -> REPLAN on failure -> synthesize
#   decide     pick one of a fixed set of NAMED outcomes with rationale + cited evidence (a decision record)
#   approve    human gate: pending record (the review queue), wait window, safe default on timeout
#
# plus a generic `when:` guard on any step ("review only the exceptions") and a per-step `policy:` that narrows the
# pipeline policy (a step can only get MORE restricted than the pipeline, never less).

_PLAN_JSON_HINT = (
    'Return ONLY JSON of the form {"steps": [{"id": "s1", "task": "what to do"}, ...]} -- no prose, no code fences.'
)


_JSON_META_KEYS = {"candidates", "escalations", "plan", "steps", "scores", "rationales", "unsupported_claims", "issues", "evidence",
                   "skills_available", "skills_loaded", "routing_counts", "files_changed", "tools_refused"}


def _code_version(obj: Any) -> str:
    """Stable short hash of a config fragment -> Dagster `code_version` (so editing a step marks exactly it, and what depends on
    it, stale) and the `pipeline_version` shown on every materialization."""
    import hashlib
    return hashlib.sha1(json.dumps(obj, sort_keys=True, default=str).encode()).hexdigest()[:12]


# Keys that wire a step into the graph or gate it at run time; they do not change what the model is asked, so they are
# not part of its prompt version.
_PROMPT_VERSION_EXCLUDE = ("id", "source", "sources", "inputs", "when", "policy", "version", "persona", "description")


def _policy_for_version(policy: Any) -> Any:
    """The policy minus `budget`: spend limits change often and do not change what a step computes, so tuning a cap must
    not mark every asset stale."""
    if not isinstance(policy, dict):
        return policy
    return {k: v for k, v in policy.items() if k != "budget"}


def _has_model(node: Any) -> bool:
    if isinstance(node, dict):
        return bool(node.get("model")) or any(_has_model(v) for v in node.values())
    if isinstance(node, list):
        return any(_has_model(v) for v in node)
    return False


def prompt_versions(component_attrs: Dict[str, Any]) -> Dict[str, Dict[str, str]]:
    """Pure: `{step_id: {"version": ..., "hash": ...}}` for every step that makes an LLM call.

    `hash` (`p-` + 8 hex chars) covers everything that shapes the request and nothing that is run-time data: the declared
    prompt template(s) / system prompt(s) with placeholders left as written (`{text}`, `{partition_key}`), the model,
    temperature and the other LLM params, persona fields merged in, and every nested sub-config. Wiring (id, source,
    inputs, when, policy) is excluded. `version` is the human name when given -- `version: "v3"` on the step, else on the
    step's top-level `persona` -- otherwise it equals `hash`. Steps without a model (mcp_call, approve, ...) are omitted."""
    personas = component_attrs.get("personas") or {}
    out: Dict[str, Dict[str, str]] = {}
    for st in component_attrs.get("steps") or []:
        if not isinstance(st, dict) or not st.get("id"):
            continue
        resolved = _resolve_persona(st, personas)
        if not _has_model(resolved):
            continue
        core = {k: v for k, v in resolved.items() if k not in _PROMPT_VERSION_EXCLUDE}
        h = "p-" + _code_version({"op": st.get("op"), "core": core})[:8]
        named = st.get("version")
        if named is None and isinstance(st.get("persona"), str):
            named = (personas.get(st["persona"]) or {}).get("version")
        out[str(st["id"])] = {"version": str(named) if named is not None else h, "hash": h}
    return out


_OUTLINE_KEYS = (
    "id", "op", "source", "sources", "evidence_source", "reference_source", "labels", "per_item", "iterations", "max_iterations",
    "max_steps", "n", "until_score_gte",
)


def _outline_tools(owner: Any) -> List[Dict[str, str]]:
    """What a step may call, by name only: a server's address, command and headers can hold secrets."""
    servers = [s for s in (owner.get("mcp_servers") or []) if isinstance(s, dict)] if isinstance(owner, dict) else []
    names = [s.get("server_resource_key") or s.get("name") for s in servers]
    return [{"name": str(n)} for n in names if n]


def _agent_outline(steps: List[Dict[str, Any]], source: Dict[str, Any]) -> Dict[str, Any]:
    """How the steps fit together, for tools that draw the agent from Dagster's API. Only names, order and choices:
    instructions, models, tool arguments and addresses stay out, because everybody who can see the asset can read this."""
    out = []
    for st in steps:
        line: Dict[str, Any] = {k: st[k] for k in _OUTLINE_KEYS if isinstance(st.get(k), (str, int, float, bool, list))}
        if isinstance(st.get("inputs"), dict):
            line["inputs"] = {k: {"from": v["from"]} for k, v in st["inputs"].items() if isinstance(v, dict) and isinstance(v.get("from"), str)}
        if isinstance(st.get("when"), dict):
            line["when"] = {k: v for k, v in st["when"].items() if isinstance(v, (str, int, float, bool))}
        if isinstance(st.get("outcomes"), dict):
            line["outcomes"] = {str(k): "" for k in st["outcomes"]}
        if isinstance(st.get("specialists"), list):
            line["specialists"] = [{"name": str(x.get("name") or ""), "mcp_servers": _outline_tools(x)} for x in st["specialists"] if isinstance(x, dict)]
        tools = _outline_tools(st) + _outline_tools(st.get("executor")) + _outline_tools({"mcp_servers": [st.get("server")]})
        if tools:
            line["mcp_servers"] = tools
        out.append(line)
    return {"version": 1, "source": {k: source[k] for k in ("kind", "upstream_asset_key") if isinstance(source.get(k), str)}, "steps": out}


def _step_code_version(step: Optional[dict], personas: Any, policy: Any) -> str:
    """Dagster `code_version` of one step: the step as written with ITS persona resolved (not every persona) plus the
    non-budget policy. Editing one step's prompt changes only that step's version."""
    resolved = _resolve_persona(step, personas or {}) if step else step
    pname = step.get("persona") if isinstance(step, dict) else None
    pver = (personas or {}).get(pname, {}).get("version") if isinstance(pname, str) else None  # a renamed persona version counts
    return _code_version({"step": resolved, "policy": _policy_for_version(policy), "persona_version": pver})


# Dagster+ Insights custom metrics this component emits as NUMERIC asset metadata, under exactly these keys. Register
# them once per deployment (unit_type is what Insights formats them with); after that Insights aggregates every
# asset that emits the key. The pipeline-level totals are attached to ONE emitted asset per materialization (the first), so
# summing across assets does not multiply them; per-step numbers use `agentic_step_*` keys (not listed here).
INSIGHTS_METRICS = [
    {"metadata_key": "agentic_cost_usd", "unit_type": "FLOAT", "display_name": "Agentic pipeline cost (USD)", "description": "Total LLM spend of one pipeline materialization, in USD (litellm pricing; calls on unpriced models count as 0)."},
    {"metadata_key": "agentic_tokens", "unit_type": "INTEGER", "display_name": "Agentic pipeline tokens", "description": "Total tokens used by all LLM calls in one pipeline materialization."},
    {"metadata_key": "agentic_llm_calls", "unit_type": "INTEGER", "display_name": "Agentic pipeline LLM calls", "description": "Number of LLM calls made by one pipeline materialization."},
    {"metadata_key": "agentic_tool_calls", "unit_type": "INTEGER", "display_name": "Agentic pipeline tool calls", "description": "Number of tool / MCP calls executed by one pipeline materialization."},
    {"metadata_key": "agentic_latency_ms", "unit_type": "TIME_MS", "display_name": "Agentic pipeline wall time", "description": "Wall-clock time of the pipeline body for one materialization, in milliseconds."},
    {"metadata_key": "agentic_budget_violations", "unit_type": "INTEGER", "display_name": "Agentic budget violations", "description": "Budget violations recorded during one pipeline materialization (cap reached/exceeded, breaker refusals)."},
    {"metadata_key": "agentic_spent_today_usd", "unit_type": "FLOAT", "display_name": "Agentic spend today (USD, ledger)", "description": "Cumulative UTC-day spend across all runs sharing the policy.budget.ledger, at the end of this materialization."},
    {"metadata_key": "agentic_failures", "unit_type": "INTEGER", "display_name": "Agentic pipeline failures", "description": "1 on the failure observation logged when a pipeline step fails (see the failure observation contract): chart or alert on failures per asset."},
    {"metadata_key": "agentic_parked_runs", "unit_type": "INTEGER", "display_name": "Agentic parked runs", "description": "Runs of this pipeline parked at an approve gate (mode: park) and not yet resumed, counted when a run parks (emitted only by a run that parks)."},
    {"metadata_key": "agentic_remaining_today_usd", "unit_type": "FLOAT", "display_name": "Agentic budget remaining today (USD)", "description": "max_cost_usd_per_day minus the ledger's spend today (only emitted when a daily cap is set)."},
]


def _ledger_snapshot(policy: Optional[Dict[str, Any]], state: Dict[str, Any]) -> Dict[str, float]:
    b = (policy or {}).get("budget") or {}
    if not b.get("ledger"):
        return {}
    return _SpendLedger(b["ledger"]).snapshot(b, (state.get("__ctx__") or {}).get("partition_key"))


def _agentic_metadata(aid: str, entry: Any, state: Dict[str, Any], *, first: bool, pv: Dict[str, Dict[str, str]],
                      snapshot: Dict[str, float]) -> Dict[str, Any]:
    """Spend + version metadata for one emitted asset. Always emitted (zeros included), numeric where it can be charted:
    per-step `agentic_step_*`; pipeline totals `agentic_*` (see INSIGHTS_METRICS) on the first emitted asset only."""
    import dagster as dg
    md: Dict[str, Any] = {}
    sp = (entry.get("agentic_spend") if isinstance(entry, dict) else None) or {}
    md["agentic_step_cost_usd"] = dg.MetadataValue.float(float(sp.get("cost_usd", 0.0)))
    md["agentic_step_tokens"] = dg.MetadataValue.int(int(sp.get("tokens", 0)))
    md["agentic_step_llm_calls"] = dg.MetadataValue.int(int(sp.get("llm_calls", 0)))
    md["agentic_step_tool_calls"] = dg.MetadataValue.int(int(sp.get("tool_calls", 0)))
    md["agentic_step_unknown_cost_calls"] = dg.MetadataValue.int(int(sp.get("unknown_cost_calls", 0)))
    if aid in pv:
        md["agentic_prompt_version"] = dg.MetadataValue.text(pv[aid]["version"])
        md["agentic_prompt_hash"] = dg.MetadataValue.text(pv[aid]["hash"])
    md["agentic_prompt_versions"] = dg.MetadataValue.json({k: v["version"] for k, v in pv.items()})
    md.update(_experiment_metadata(state))
    if state.get("__fallback_models__"):  # of the whole pipeline, on each of its assets
        md.update(_backup_metadata([line for lines in (state.get("__backups__") or {}).values() for line in lines]))
    if first:
        tot = {k: 0 for k in ("cost_usd", "tokens", "llm_calls", "tool_calls", "unknown_cost_calls")}
        for v in (state.get("__spend__") or {}).values():
            for k in tot:
                tot[k] += v.get(k, 0)
        md["agentic_cost_usd"] = dg.MetadataValue.float(round(float(tot["cost_usd"]), 6))
        md["agentic_tokens"] = dg.MetadataValue.int(int(tot["tokens"]))
        md["agentic_llm_calls"] = dg.MetadataValue.int(int(tot["llm_calls"]))
        md["agentic_tool_calls"] = dg.MetadataValue.int(int(tot["tool_calls"]))
        md["agentic_unknown_cost_calls"] = dg.MetadataValue.int(int(tot["unknown_cost_calls"]))
        if state.get("__t0__") is not None:
            md["agentic_latency_ms"] = dg.MetadataValue.int(int((time.time() - state["__t0__"]) * 1000))
        md["agentic_budget_violations"] = dg.MetadataValue.int(len((state.get("__policy_usage__") or {}).get("violations", [])))
        for src, dst in (("spent_today_usd", "agentic_spent_today_usd"), ("remaining_today_usd", "agentic_remaining_today_usd"),
                         ("spent_month_usd", "agentic_spent_month_usd"), ("remaining_month_usd", "agentic_remaining_month_usd"),
                         ("spent_partition_usd", "agentic_spent_partition_usd"), ("tokens_today", "agentic_tokens_today")):
            if src in snapshot:
                md[dst] = dg.MetadataValue.float(float(snapshot[src])) if src.endswith("usd") else dg.MetadataValue.int(int(snapshot[src]))
    return md


def _parse_json_loose(text: Optional[str]) -> Any:
    """Parse the JSON a model produced even when it wrapped it in a code fence or added a sentence around it."""
    t = (text or "").strip()
    if not t:
        return None
    fenced = re.search(r"```(?:json)?\s*(.*?)```", t, re.S | re.I)
    if fenced:
        t = fenced.group(1).strip()
    try:
        return json.loads(t)
    except (json.JSONDecodeError, ValueError):
        pass
    m = re.search(r"(\{.*\}|\[.*\])", t, re.S)
    if m:
        try:
            return json.loads(m.group(1))
        except (json.JSONDecodeError, ValueError):
            return None
    return None


def _llm(cfg: Dict[str, Any], system: Optional[str], user: str, *, max_tokens: Optional[int] = None,
         temperature: Optional[float] = None, default_max_tokens: int = 1024) -> Dict[str, Any]:
    """One model call from a step / sub-config dict (model, api_key_env_var, api_base_env_var, temperature, ...)."""
    if not cfg.get("model"):
        raise ValueError("this op needs a `model:` (on the step or on the sub-config that makes the call)")
    return _completion(
        model=cfg["model"], system_prompt=system, user_prompt=user,
        api_key_env_var=cfg.get("api_key_env_var"), api_base_env_var=cfg.get("api_base_env_var"),
        temperature=cfg.get("temperature", 0.0) if temperature is None else temperature,
        max_tokens=max_tokens or cfg.get("max_tokens", default_max_tokens),
        reasoning_effort=cfg.get("reasoning_effort"), thinking_budget=cfg.get("thinking_budget"),
        prompt_caching=bool(cfg.get("prompt_caching", False)),
    )


def _base_llm_cfg(step: Dict[str, Any], sub: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """A sub-config (planner/executor/verifier/...) inherits the step's model settings unless it sets its own."""
    base = {k: step[k] for k in ("model", "api_key_env_var", "api_base_env_var", "temperature", "max_tokens",
                                 "reasoning_effort", "thinking_budget", "prompt_caching") if step.get(k) is not None}
    base.update(sub or {})
    return base


def _agg(results: List[Dict[str, Any]]) -> Dict[str, Any]:
    return {"cost_usd": _sum_cost(*results), "latency_ms": _sum_latency(*results),
            "tokens_total": _sum_tokens(*results), "n_llm_calls": len(results)}


def _clip(s: Any, n: int = 1500) -> str:
    s = "" if s is None else str(s)
    return s if len(s) <= n else s[:n] + f"… [+{len(s) - n} chars]"


# ── shared verifier (best_of_n, cascade, plan) ───────────────────────────────

def _run_verifier(vcfg: Dict[str, Any], candidate: str, task: str, step: Dict[str, Any]) -> Dict[str, Any]:
    """Score one candidate. kinds: regex | json | contains | llm (default when a model is available).
    Returns {passed, score(0..1), reason, llm_results[]}."""
    kind = vcfg.get("kind") or ("llm" if (vcfg.get("model") or step.get("model")) else "regex")
    text = candidate or ""
    if kind == "regex":
        ok = re.search(vcfg["pattern"], text, re.I | re.S) is not None
        return {"passed": ok, "score": 1.0 if ok else 0.0, "reason": f"regex {vcfg['pattern']!r} {'matched' if ok else 'did not match'}", "llm_results": []}
    if kind == "contains":
        needles = vcfg["contains"] if isinstance(vcfg["contains"], list) else [vcfg["contains"]]
        hit = [n for n in needles if str(n).lower() in text.lower()]
        ok = len(hit) == len(needles) if vcfg.get("all", True) else bool(hit)
        return {"passed": ok, "score": len(hit) / max(len(needles), 1), "reason": f"contains {hit} of {needles}", "llm_results": []}
    if kind == "json":
        obj = _parse_json_loose(text)
        keys = vcfg.get("required_keys") or []
        ok = obj is not None and (not keys or (isinstance(obj, dict) and all(k in obj for k in keys)))
        return {"passed": ok, "score": 1.0 if ok else 0.0, "reason": "valid JSON" + (f" with keys {keys}" if keys and ok else "") if ok else "not valid JSON or missing required keys", "llm_results": []}
    if kind != "llm":
        raise ValueError(f"unknown verifier kind {kind!r}; valid: llm, regex, json, contains")
    cfg = _base_llm_cfg(step, vcfg)
    rubric = vcfg.get("rubric") or "The answer is correct, complete, and directly addresses the task."
    system = (
        "You are a strict verifier. Judge the CANDIDATE against the TASK and this rubric:\n"
        f"{rubric}\n\n"
        'Return ONLY JSON: {"score": <number 0 to 1>, "reason": "<one sentence>"}. 1 = fully meets the rubric, 0 = not at all.'
    )
    r = _llm(cfg, system, f"TASK:\n{_clip(task, 4000)}\n\nCANDIDATE:\n{_clip(text, 6000)}", max_tokens=vcfg.get("max_tokens", 300), temperature=0.0)
    obj = _parse_json_loose(r["content"]) or {}
    try:
        score = max(0.0, min(1.0, float(obj.get("score"))))
    except (TypeError, ValueError):
        score = 0.0
    min_score = float(vcfg.get("min_score", 0.7))
    return {"passed": score >= min_score, "score": score, "reason": str(obj.get("reason") or "(verifier gave no reason)"), "llm_results": [r]}


# ── verify ───────────────────────────────────────────────────────────────────

def _own_words(step: dict, role: str, answer_format: str) -> str:
    """The system prompt of a step whose answer is read as JSON. The step's own `system_prompt` replaces only the role: without
    the answer format the model replies in prose, and the step then quietly uses its default outcome or lowest score."""
    own = step.get("system_prompt")
    return f"{own}\n\n{answer_format}" if own else role + answer_format


def _do_verify(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Check an answer against evidence. `source` = the answer; evidence from `evidence_source: <step id | [ids]>` or
    `inputs: {evidence: …}`. Returns text (the answer, passed through) + verdict / score / passed / unsupported_claims.

    Config: model, min_score (default 0.7), on_fail: continue | fail (default continue)."""
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    answer = _get_source_text(state, source_id)
    inputs = _resolve_inputs(step, state)
    ev_ids = step.get("evidence_source") or []
    ev_ids = [ev_ids] if isinstance(ev_ids, str) else list(ev_ids)
    evidence_parts = [f"[{i}]\n{_get_source_text(state, i)}" for i in ev_ids]
    if "evidence" in inputs:
        evidence_parts.append(inputs["evidence"])
    if not evidence_parts:
        raise ValueError("verify needs evidence: set `evidence_source: <step id>` (or a list) or `inputs: {evidence: {from: …}}`")
    cfg = _base_llm_cfg(step)
    if _is_decision_model(cfg.get("model")):
        obj, results = _check_statements(cfg, chr(10).join(evidence_parts), answer, step.get("system_prompt"))
        return _verified(step, state, context, answer, obj, cfg, results, materialized_at)
    system = _own_words(step,
        "You verify an ANSWER strictly against the EVIDENCE. A claim is supported only if the evidence states or clearly "
        "implies it; anything else is unsupported. ",
        "Return ONLY JSON: "
        '{"verdict": "supported" | "partially_supported" | "unsupported", "score": <0 to 1, share of the answer that is supported>, '
        '"unsupported_claims": ["…"], "issues": ["…"]}'
    )
    r = _llm(cfg, system, f"EVIDENCE:\n{_clip(chr(10).join(evidence_parts), 12000)}\n\nANSWER:\n{_clip(answer, 6000)}", default_max_tokens=800)
    return _verified(step, state, context, answer, _parse_json_loose(r["content"]) or {}, cfg, [r], materialized_at)


def _check_statements(cfg: Dict[str, Any], evidence: str, answer: str, own_words: Optional[str]) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """A decision model says of each statement in the answer whether the evidence supports it, so what isn't supported can be named."""
    said, results, unsupported = _statements(answer), [], []
    if not said:
        return {"verdict": "unsupported", "score": 0.0, "issues": ["The answer says nothing that can be checked."]}, results
    ask = own_words or "Does the text state or clearly imply this?"
    for i in range(0, len(said), 20):
        part = said[i:i + 20]
        r = _decisions(cfg, _clip(evidence, 12000), [{"name": f"s{n}", "type": "predicate", "instructions": f"{ask}\n{_clip(claim, 600)}"} for n, claim in enumerate(part)])
        results.append(r)
        for n, claim in enumerate(part):
            a = r["answers"].get(f"s{n}")
            if a is None or a.type != "predicate" or a.probability < 0.5:  # not answered is not supported
                unsupported.append(claim)
    share = 1 - len(unsupported) / len(said)
    return {"verdict": "supported" if not unsupported else "partially_supported" if share else "unsupported", "score": share, "unsupported_claims": unsupported}, results


def _verified(step: dict, state: Dict[str, Any], context, answer: str, obj: Dict[str, Any], cfg: Dict[str, Any], results: List[Dict[str, Any]],
              materialized_at: str) -> Dict[str, Any]:
    """The result of `verify` from what the model found."""
    try:
        score = max(0.0, min(1.0, float(obj.get("score"))))
    except (TypeError, ValueError):
        score = 0.0
    verdict = obj.get("verdict") if obj.get("verdict") in ("supported", "partially_supported", "unsupported") else "unsupported"
    min_score = float(step.get("min_score", 0.7))
    passed = score >= min_score and verdict != "unsupported"
    _auto_signal(state, context, step, "verify", passed=passed)
    if not passed and step.get("on_fail", "continue") == "fail":
        raise RuntimeError(f"[verify:{step.get('id')}] failed: verdict={verdict} score={score:.2f} (< {min_score}); "
                           f"unsupported={obj.get('unsupported_claims')}")
    return {
        "text": answer, "op": "verify", "verdict": verdict, "score": round(score, 3), "passed": passed,
        "unsupported_claims": obj.get("unsupported_claims") or [], "issues": obj.get("issues") or [],
        "model": cfg["model"], "model_fingerprint": f"{cfg['model']}@verify", "materialized_at": materialized_at,
        "usage": results[0].get("usage") if results else None, **_agg(results),
    }


# ── eval ─────────────────────────────────────────────────────────────────────

def _do_eval(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Score an output on a weighted rubric (LLM-as-judge).

    Config: criteria: [name | {name, description, weight}], scale (default 5), reference_source (optional expected answer),
    fail_below (hard gate on the weighted mean, in `scale` units), model."""
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    output = _get_source_text(state, source_id)
    raw = step.get("criteria") or ["overall quality"]
    criteria: List[Dict[str, Any]] = []
    for c in raw:
        criteria.append({"name": c, "description": "", "weight": 1.0} if isinstance(c, str)
                        else {"name": c["name"], "description": c.get("description", ""), "weight": float(c.get("weight", 1.0))})
    scale = int(step.get("scale", 5))
    ref = _get_source_text(state, step["reference_source"]) if step.get("reference_source") else None
    cfg = _base_llm_cfg(step)
    rubric = "\n".join(f"- {c['name']}" + (f": {c['description']}" if c["description"] else "") for c in criteria)
    system = _own_words(step,
        "You are an impartial evaluator. ", f"Score the OUTPUT on each criterion from 1 (poor) to {scale} (excellent), "
        'with a one-sentence rationale. Return ONLY JSON: {"scores": {"<criterion>": {"score": <int>, "rationale": "…"}}}'
        f"\n\nCriteria:\n{rubric}"
    )
    user = f"OUTPUT:\n{_clip(output, 8000)}" + (f"\n\nREFERENCE (expected):\n{_clip(ref, 4000)}" if ref else "")
    r = _llm(cfg, system, user, default_max_tokens=900)
    obj = _parse_json_loose(r["content"]) or {}
    got = obj.get("scores") if isinstance(obj.get("scores"), dict) else {}
    scores: Dict[str, float] = {}
    rationales: Dict[str, str] = {}
    for c in criteria:
        entry = got.get(c["name"], {})
        try:
            scores[c["name"]] = max(1.0, min(float(scale), float(entry.get("score") if isinstance(entry, dict) else entry)))
        except (TypeError, ValueError):
            scores[c["name"]] = 1.0  # an unscored criterion counts against the output rather than silently passing
        rationales[c["name"]] = str(entry.get("rationale", "")) if isinstance(entry, dict) else ""
    total_w = sum(c["weight"] for c in criteria) or 1.0
    overall = sum(scores[c["name"]] * c["weight"] for c in criteria) / total_w
    fail_below = step.get("fail_below")
    passed = fail_below is None or overall >= float(fail_below)
    _auto_signal(state, context, step, "eval", overall=overall, scale=scale)
    if not passed:
        raise RuntimeError(f"[eval:{step.get('id')}] overall {overall:.2f}/{scale} is below fail_below={fail_below}: {scores}")
    return {
        "text": output, "op": "eval", "overall": round(overall, 3), "scale": scale, "scores": scores, "rationales": rationales,
        "passed": passed, "model": cfg["model"], "model_fingerprint": f"{cfg['model']}@eval", "materialized_at": materialized_at,
        "usage": r.get("usage"), **_agg([r]),
    }


# ── best_of_n ────────────────────────────────────────────────────────────────

def _norm_answer(t: str) -> str:
    return re.sub(r"\s+", " ", (t or "").strip().lower()).strip(" .")


def _do_best_of_n(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Generate N candidates and keep the best. select: verifier (score each, highest wins) | vote (majority of normalised
    answers -- self-consistency) | first_valid. Config: n, models (cycle for an ensemble), temperature (default 0.8),
    verifier {kind: llm|regex|json|contains, …, min_score}, parallel (default true), on_none_pass: best | fail."""
    import concurrent.futures
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    inputs = _resolve_inputs(step, state)
    n = int(step.get("n", 3))
    if n < 1:
        raise ValueError("best_of_n needs n >= 1")
    user = _substitute_ports(step.get("prompt_template", "{text}").replace("{text}", src_text), inputs)
    system = step.get("system_prompt")
    if system:
        system = _substitute_ports(system, inputs)
    models = step.get("models") or [step.get("model")]
    verifier = step.get("verifier")
    select = step.get("select") or ("verifier" if verifier else "vote")
    if select == "verifier" and not verifier:
        raise ValueError("best_of_n select=verifier needs a `verifier:` block")
    temperature = step.get("temperature", 0.8)

    def gen(i: int) -> Dict[str, Any]:
        cfg = _base_llm_cfg(step, {"model": models[i % len(models)]})
        r = _llm(cfg, system, user, temperature=temperature, default_max_tokens=2048)
        return {"index": i, "model": cfg["model"], "text": r["content"], "result": r}

    ctx = contextvars.copy_context()  # worker threads must see the active policy + reasoning trace
    if step.get("parallel", True) and n > 1:
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(n, int(step.get("max_workers", 4)))) as ex:
            cands = list(ex.map(lambda i: ctx.copy().run(gen, i), range(n)))
    else:
        cands = [gen(i) for i in range(n)]
    llm_results = [c["result"] for c in cands]

    if verifier:
        for c in cands:
            v = _run_verifier(verifier, c["text"], user, step)
            c.update(score=v["score"], passed=v["passed"], reason=v["reason"])
            llm_results.extend(v["llm_results"])
    agreement = None
    if select == "vote":
        groups: Dict[str, List[int]] = {}
        for c in cands:
            groups.setdefault(_norm_answer(c["text"]), []).append(c["index"])
        best_key = max(groups, key=lambda k: (len(groups[k]), -groups[k][0]))
        winner = cands[groups[best_key][0]]
        agreement = round(len(groups[best_key]) / n, 3)
        for c in cands:
            c.setdefault("score", None)
    elif select == "first_valid":
        valid = [c for c in cands if c.get("passed")]
        winner = valid[0] if valid else cands[0]
    else:
        winner = max(cands, key=lambda c: (c["score"], -c["index"]))
    any_passed = any(c.get("passed") for c in cands) if verifier else True
    if verifier and not any_passed and step.get("on_none_pass", "best") == "fail":
        raise RuntimeError(f"[best_of_n:{step.get('id')}] none of {n} candidates passed the verifier; best score {winner['score']:.2f}")
    return {
        "text": winner["text"], "op": "best_of_n", "selected_index": winner["index"], "selected_model": winner["model"],
        "select": select, "n": n, "any_passed": any_passed, "agreement": agreement,
        "candidates": [{"index": c["index"], "model": c["model"], "text": _clip(c["text"], 400), "score": c.get("score"),
                        "passed": c.get("passed"), "reason": c.get("reason")} for c in cands],
        "model": ",".join(sorted({str(m) for m in models})), "model_fingerprint": f"{'+'.join(sorted({str(m) for m in models}))}@best_of_{n}",
        "materialized_at": materialized_at, **_agg(llm_results),
    }


# ── cascade ──────────────────────────────────────────────────────────────────

def _do_cascade(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Try `models` cheapest-first; escalate to the next only when the previous answer fails `accept` (a verifier) or errors.
    The point is cost control with evidence: `escalations` records exactly which model answered and why earlier ones didn't.
    Config: models (ordered), accept {kind: llm|regex|json|contains, …} (omit = accept any non-empty answer),
    on_exhausted: last | fail (default last)."""
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    inputs = _resolve_inputs(step, state)
    models = step.get("models") or []
    if len(models) < 1:
        raise ValueError("cascade needs `models: [cheapest, …, strongest]`")
    user = _substitute_ports(step.get("prompt_template", "{text}").replace("{text}", src_text), inputs)
    system = step.get("system_prompt")
    if system:
        system = _substitute_ports(system, inputs)
    accept = step.get("accept")
    llm_results: List[Dict[str, Any]] = []
    escalations: List[Dict[str, Any]] = []
    answer, used, accepted = "", None, False
    for i, model in enumerate(models):
        cfg = _base_llm_cfg(step, {"model": model})
        try:
            r = _llm(cfg, system, user, default_max_tokens=2048)
        except PolicyViolation:
            raise
        except Exception as e:  # noqa: BLE001 -- a failing cheap model is exactly when to escalate
            escalations.append({"model": model, "error": f"{type(e).__name__}: {e}", "accepted": False})
            continue
        llm_results.append(r)
        answer, used = r["content"], model
        if accept:
            v = _run_verifier(accept, answer, user, step)
            llm_results.extend(v["llm_results"])
            ok, score, reason = v["passed"], v["score"], v["reason"]
        else:
            ok, score, reason = bool(answer.strip()), None, "non-empty answer" if answer.strip() else "empty answer"
        escalations.append({"model": model, "accepted": ok, "score": score, "reason": reason, "cost_usd": r.get("cost_usd")})
        if ok:
            accepted = True
            break
    if not accepted and step.get("on_exhausted", "last") == "fail":
        raise RuntimeError(f"[cascade:{step.get('id')}] no model in {models} produced an accepted answer")
    return {
        "text": answer, "op": "cascade", "model_used": used, "accepted": accepted, "n_escalations": max(len(escalations) - 1, 0),
        "escalations": escalations, "model": used or models[0], "model_fingerprint": f"{'>'.join(map(str, models))}@cascade",
        "materialized_at": materialized_at, **_agg(llm_results),
    }


# ── plan (plan -> execute -> verify -> replan -> synthesize) ──────────────────

def _do_plan(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Plan-and-execute with replanning. A planner breaks the goal into ordered tasks; an executor (a plain LLM call, or a tool
    loop when `executor.mcp_servers` is set) carries each out with the results so far; an optional `verifier` checks each task's
    output and a failure triggers a REPLAN of the remaining work (up to max_replans); finally a synthesis call writes the answer.

    Config: model (default for all roles), planner {…}, executor {…, mcp_servers}, verifier {…}, goal_template ('{text}'),
    max_steps (8), max_replans (2), synthesize (true), on_fail: continue | fail (default continue)."""
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    inputs = _resolve_inputs(step, state)
    goal = _substitute_ports(step.get("goal_template", "{text}").replace("{text}", src_text), inputs)
    planner_cfg = _base_llm_cfg(step, step.get("planner"))
    executor_cfg = _base_llm_cfg(step, step.get("executor"))
    verifier = step.get("verifier")
    max_steps, max_replans = int(step.get("max_steps", 8)), int(step.get("max_replans", 2))
    llm_results: List[Dict[str, Any]] = []
    extra_cost: List[Dict[str, Any]] = []

    def plan_tasks(done: List[Dict[str, Any]], failure: Optional[Dict[str, Any]]) -> List[Dict[str, str]]:
        if failure is None:
            system = f"You are a careful planner. Break the goal into at most {max_steps} concrete, ordered steps. {_PLAN_JSON_HINT}"
            user = f"GOAL:\n{goal}"
        else:
            system = (f"You are replanning after a step failed. Plan ONLY the remaining work (at most {max_steps - len(done)} steps), "
                      f"taking the completed results into account and avoiding what just failed. {_PLAN_JSON_HINT}")
            done_txt = "\n".join(f"- {d['id']}: {d['task']} -> {_clip(d['output'], 600)}" for d in done if d["ok"]) or "(none)"
            user = (f"GOAL:\n{goal}\n\nCOMPLETED:\n{done_txt}\n\nFAILED STEP: {failure['task']}\nITS OUTPUT: {_clip(failure['output'], 800)}\n"
                    f"WHY IT FAILED: {failure['reason']}")
        r = _llm(planner_cfg, system, user, default_max_tokens=900)
        llm_results.append(r)
        obj = _parse_json_loose(r["content"])
        steps_raw = obj.get("steps") if isinstance(obj, dict) else obj if isinstance(obj, list) else None
        tasks = []
        for i, s in enumerate(steps_raw or []):
            task = s.get("task") if isinstance(s, dict) else str(s)
            if task:
                tasks.append({"id": (s.get("id") if isinstance(s, dict) and s.get("id") else f"s{len(done) + i + 1}"), "task": str(task)})
        if not tasks:
            context.log.warning(f"[plan:{step.get('id', '?')}] planner returned no parseable steps; falling back to a single step")
            tasks = [{"id": f"s{len(done) + 1}", "task": goal}]
        return tasks[: max(max_steps - len(done), 1)]

    def execute(task: Dict[str, str], done: List[Dict[str, Any]]) -> "tuple[str, Optional[str]]":
        ctx_txt = "\n".join(f"{d['id']} ({d['task']}): {_clip(d['output'], 800)}" for d in done if d["ok"]) or "(nothing yet)"
        prompt = f"OVERALL GOAL:\n{goal}\n\nCOMPLETED STEPS:\n{ctx_txt}\n\nCURRENT STEP ({task['id']}):\n{task['task']}"
        try:
            if executor_cfg.get("mcp_servers"):
                sub = {**executor_cfg, "id": f"{step.get('id', 'plan')}__{task['id']}", "op": "tool_use_loop", "prompt_template": "{text}"}
                out = _do_tool_use_loop(sub, {"source": {"text": prompt}, "__ctx__": state.get("__ctx__", {})}, context)
                extra_cost.append(out)
                return out["text"], None
            r = _llm(executor_cfg, executor_cfg.get("system_prompt") or (
                "You are carrying out ONE step of a larger plan. Use the completed steps as context and respond with the result of "
                "this step only."), prompt, default_max_tokens=2048)
            llm_results.append(r)
            return r["content"], None
        except PolicyViolation:
            raise
        except Exception as e:  # noqa: BLE001
            return "", f"{type(e).__name__}: {e}"

    initial = plan_tasks([], None)
    queue, done, n_replans, status = list(initial), [], 0, "completed"
    while queue:
        if len(done) >= max_steps:
            status = "max_steps"
            break
        task = queue.pop(0)
        out, err = execute(task, done)
        ok, reason = err is None, err
        if ok and verifier:
            v = _run_verifier(verifier, out, f"{goal}\n\nSTEP: {task['task']}", step)
            llm_results.extend(v["llm_results"])
            ok, reason = v["passed"], v["reason"]
        done.append({"id": task["id"], "task": task["task"], "output": out, "ok": ok, "reason": reason})
        if not ok:
            if n_replans >= max_replans:
                status = "failed"
                break
            n_replans += 1
            queue = plan_tasks(done, done[-1])
            context.log.info(f"[plan:{step.get('id', '?')}] step {task['id']} failed ({reason}); replanned -> {len(queue)} step(s)")
    good = [d for d in done if d["ok"]]
    if step.get("synthesize", True) and good:
        r = _llm(planner_cfg, "Compose the final answer to the GOAL from the step results. Be complete and do not invent facts "
                 "that the results do not support.", f"GOAL:\n{goal}\n\nRESULTS:\n" + "\n\n".join(f"{d['id']} - {d['task']}:\n{_clip(d['output'], 2500)}" for d in good),
                 default_max_tokens=2048)
        llm_results.append(r)
        text = r["content"]
    else:
        text = good[-1]["output"] if good else ""
    if status == "failed" and step.get("on_fail", "continue") == "fail":
        raise RuntimeError(f"[plan:{step.get('id')}] failed after {n_replans} replan(s); last: {done[-1]['reason']}")
    agg = _agg(llm_results)
    for o in extra_cost:  # tool-loop executors report their own totals
        agg["cost_usd"] = round((agg["cost_usd"] or 0) + (o.get("cost_usd") or 0), 6) or None
        agg["latency_ms"] += o.get("latency_ms") or 0
        agg["tokens_total"] = (agg["tokens_total"] or 0) + (o.get("tokens_total") or 0) or None
        agg["n_llm_calls"] += o.get("n_llm_calls") or 0
    return {
        "text": text, "op": "plan", "status": status, "n_replans": n_replans, "n_steps_executed": len(done),
        "plan": initial, "steps": [{**d, "output": _clip(d["output"], 800)} for d in done],
        "model": planner_cfg.get("model"), "model_fingerprint": f"{planner_cfg.get('model')}@plan", "materialized_at": materialized_at, **agg,
    }


# ── plan, per_step_ops=True: each planned TASK is a real Dagster op, independent ──
# ── tasks run as genuine concurrent steps, round by round ────────────────────────
#
# `_do_plan` above runs the planner call, every task's execution, verification and
# replanning all inside ONE opaque Python function -- a single Dagster step, with no
# per-task retries/logs/lineage. In per_step_ops=True mode that is avoidable.
#
# A plan step is expanded (see `_build_per_step_ops_defs`'s `step_ops` construction)
# into a FIXED chain of up to `max_steps` ROUND graphs (`@dg.graph`-composed
# callables, each taking/returning the whole pipeline `state` dict exactly like a
# plain step op does -- confirmed live that a graph-composed callable slots into the
# existing `for step_op in step_ops: state = step_op(state)` loop with zero changes
# to that loop). Each round is itself three real ops:
#   1. a planner op: builds the initial plan on round 1 (or replans after a prior
#      round's failure), then picks a BATCH of tasks ready to run this round -- the
#      longest prefix of the remaining queue whose `inputs.<port>.from` references
#      are all already in `done` (never each other -- see below) -- and yields one
#      `DynamicOutput` per task in that batch (empty batch = zero DynamicOutputs,
#      confirmed live: `.collect()` on zero mapped outputs is a clean `[]`, no dummy
#      pass-through task needed).
#   2. a mapped per-task op, ONE REAL STEP PER TASK in the batch -- own retries (now
#      scoped to just that task, not the whole round -- a precision improvement over
#      an earlier version of this design, which retried a whole slot's planning too),
#      own logs, own lineage node (named by its task id, the DynamicOutput mapping
#      key). Dagster's own executor is free to run these concurrently: there is no
#      data dependency between them.
#   3. a collector op: merges the batch's results into `done`, decides whether to
#      replan (same `max_replans` cap as before, now incremented once per round with
#      any failure rather than once per failed task, since several can fail in one
#      round), and -- only on the LAST round (index == max_steps, same as the
#      original design: a plan that finishes early just leaves later rounds as cheap
#      no-ops, finalization is always deferred to the end) -- synthesizes and writes
#      `state[step_id]` in the exact same shape `_do_plan`'s return dict uses, so every
#      downstream consumer (sinks, other steps' `source`/`inputs`, the extract op)
#      sees an identical output contract regardless of which mode built it.
#
# Why this needed a second look: an EARLIER version of this file tried a flat,
# single-task-per-slot sequential chain and documented true parallelism as an
# unclosed, structural gap -- reasoning that `.map()`'d tasks run blind to each
# other, which would break `plan`'s real value (task N's prompt needing task N-1's
# REAL output; a failed verification replanning the REMAINING work adaptively). That
# conclusion was right for a FLAT fan-out, but wrong that no design could thread the
# needle: nesting a DynamicOutput/.map()/.collect() sub-graph INSIDE one link of the
# outer sequential chain gets both at once -- real concurrent steps for tasks that
# are actually independent, confirmed live, while full sequential/adaptive context
# is preserved ACROSS rounds (a round only starts once the PRIOR round's collector
# has actually run, so every earlier round's real results are in `done` before the
# next round's batch is even chosen).
#
# `needs` (AIP-113's "this task's context comes from these specific other tasks"):
# unchanged from the flat-chain version -- this component already has a general
# named-port system (`inputs: {port: {from: step_id}}`, resolved by
# `_resolve_inputs`/`_substitute_ports`), and a planned task's own `inputs: {port:
# {from: task_id}}` is the same idea one level down. `_build_task_context_v2` builds
# a task's prompt from ONLY the ports it actually named. `_validate_plan_inputs`
# (reused byte-for-byte from the flat-chain version, not rewritten) already enforces
# that `inputs.<port>.from` can only name an EARLIER task in the same plan or an
# already-done one -- which turns out to be exactly the invariant the round-batcher
# needs too: it scans the queue in that same order and stops extending the current
# batch the moment it reaches a task whose deps aren't satisfied by `done` alone (an
# intra-batch dependency is a dependency on a task NOT YET in `done`, since tasks
# never add themselves to `done` until their own round's collector runs) -- so a
# planner that expresses "s2 needs s1" within one response is automatically split
# across two rounds, no rejection or re-prompt needed, no new validator required.
# This is a real improvement over an initial design sketch for this change, which
# would have rejected/re-prompted on any same-batch reference -- unnecessary and a
# needless behavior change for plans that were already valid under the flat chain.
#
# Honest, narrower limit this does NOT close: `.collect()` is a ROUND-level barrier
# -- a task in round 2 still waits for EVERY task in round 1 to finish, even ones it
# doesn't actually depend on, because the round boundary is where Dagster's own
# dynamic-fan-in happens. Fully fine-grained "start the instant your own specific
# dependencies are done, regardless of what else in an earlier round is still
# running" scheduling remains out of reach without sacrificing either lineage
# accuracy or race-condition safety -- a real, narrower, and more honestly stated
# ceiling than "no parallelism recovery at all."

_PLAN_JSON_HINT_V2 = (
    'Return ONLY JSON of the form {"steps": [{"id": "s1", "task": "what to do", '
    '"inputs": {"port_name": {"from": "s0"}}}, ...]} -- "inputs" is optional; each "from" value must name an '
    'EARLIER id already in this same list (or an id already completed from a prior round), never a later or '
    'unknown one. No prose, no code fences.'
)


def _plan_tasks_v2(*, goal: str, planner_cfg: Dict[str, Any], max_steps: int, done: List[Dict[str, Any]],
                    failure: Optional[Dict[str, Any]], context, step_id: str, llm_results: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Same planner call `_do_plan`'s own (closure-local) `plan_tasks` makes, duplicated (not shared) as a
    top-level function so per_step_ops=True's slot ops can call it -- `_do_plan` itself (bundled mode) is left
    completely unchanged. Each returned task may carry `inputs: {port: {from: id}}` in addition to `id`/`task`."""
    if failure is None:
        system = f"You are a careful planner. Break the goal into at most {max_steps} concrete, ordered steps. {_PLAN_JSON_HINT_V2}"
        user = f"GOAL:\n{goal}"
    else:
        system = (f"You are replanning after a step failed. Plan ONLY the remaining work (at most {max_steps - len(done)} steps), "
                  f"taking the completed results into account and avoiding what just failed. {_PLAN_JSON_HINT_V2}")
        done_txt = "\n".join(f"- {d['id']}: {d['task']} -> {_clip(d['output'], 600)}" for d in done if d["ok"]) or "(none)"
        user = (f"GOAL:\n{goal}\n\nCOMPLETED:\n{done_txt}\n\nFAILED STEP: {failure['task']}\nITS OUTPUT: {_clip(failure['output'], 800)}\n"
                f"WHY IT FAILED: {failure['reason']}")
    r = _llm(planner_cfg, system, user, default_max_tokens=900)
    llm_results.append(r)
    obj = _parse_json_loose(r["content"])
    steps_raw = obj.get("steps") if isinstance(obj, dict) else obj if isinstance(obj, list) else None
    tasks: List[Dict[str, Any]] = []
    for i, s in enumerate(steps_raw or []):
        if not isinstance(s, dict):
            task_text = str(s)
            if task_text:
                tasks.append({"id": f"s{len(done) + i + 1}", "task": task_text, "inputs": {}})
            continue
        task_text = s.get("task")
        if not task_text:
            continue
        raw_inputs = s.get("inputs") if isinstance(s.get("inputs"), dict) else {}
        tasks.append({"id": (s.get("id") if s.get("id") else f"s{len(done) + i + 1}"), "task": str(task_text), "inputs": raw_inputs})
    if not tasks:
        context.log.warning(f"[plan:{step_id}] planner returned no parseable steps; falling back to a single step")
        tasks = [{"id": f"s{len(done) + 1}", "task": goal, "inputs": {}}]
    return tasks[: max(max_steps - len(done), 1)]


def _validate_plan_inputs(tasks: List[Dict[str, Any]], done: List[Dict[str, Any]]) -> Optional[str]:
    """None if every task's `inputs.<port>.from` names an id that is either already in `done` or an earlier task
    in THIS SAME `tasks` list; else a clear message naming the offending task/port/reference."""
    known = {d["id"] for d in done}
    for idx, t in enumerate(tasks):
        seen_so_far = known | {tt["id"] for tt in tasks[:idx]}
        for port, spec in (t.get("inputs") or {}).items():
            if not isinstance(spec, dict):
                return f"task {t['id']!r} input {port!r} must be a dict ({{from: id}} or {{literal: value}}), got {type(spec).__name__}"
            if "from" in spec:
                if spec["from"] not in seen_so_far:
                    return f"task {t['id']!r} input {port!r} references {spec['from']!r}, which is not an earlier task (known so far: {sorted(seen_so_far)})"
            elif "literal" not in spec:
                return f"task {t['id']!r} input {port!r} needs `from` or `literal`"
    return None


def _build_task_context_v2(task: Dict[str, Any], done: List[Dict[str, Any]], goal: str) -> str:
    """A task's execution prompt. If it declared `inputs`, build labeled sections from ONLY those referenced
    tasks' outputs (the same '## port\\n{value}' labeling `_do_synthesize`'s own default prompt_template already
    uses for named ports) -- not every completed task's output. A task with no `inputs` at all falls back to the
    full `done` dump `_do_plan`'s own `execute()` always used, so a planner that never uses the new field behaves
    exactly like before."""
    raw_inputs = task.get("inputs") or {}
    if not raw_inputs:
        ctx_txt = "\n".join(f"{d['id']} ({d['task']}): {_clip(d['output'], 800)}" for d in done if d["ok"]) or "(nothing yet)"
        return f"OVERALL GOAL:\n{goal}\n\nCOMPLETED STEPS:\n{ctx_txt}\n\nCURRENT STEP ({task['id']}):\n{task['task']}"
    done_by_id = {d["id"]: d for d in done}
    labeled_parts = []
    for port, spec in raw_inputs.items():
        if "from" in spec:
            d = done_by_id.get(spec["from"])
            value = _clip(d["output"], 800) if d and d["ok"] else ""
        else:
            value = str(spec.get("literal", ""))
        labeled_parts.append(f"## {port}\n{value}")
    labeled = "\n\n".join(labeled_parts)
    return f"OVERALL GOAL:\n{goal}\n\n{labeled}\n\nCURRENT STEP ({task['id']}):\n{task['task']}"


def _execute_task_v2(task: Dict[str, Any], done: List[Dict[str, Any]], goal: str, executor_cfg: Dict[str, Any],
                      step: dict, state: Dict[str, Any], context, llm_results: List[Dict[str, Any]],
                      extra_cost: List[Dict[str, Any]], *, retry_on_failure: bool) -> "tuple[str, Optional[str]]":
    """Same executor call `_do_plan`'s own (closure-local) `execute` makes, duplicated as a top-level function --
    only the prompt-building differs (`_build_task_context_v2`'s `inputs`-filtered context instead of a blanket
    `done` dump).

    `retry_on_failure` (true exactly when `task_retry_policy_max_retries` is set on the step): an executor
    exception is normally caught here and turned into a soft task failure (`(\"\", error)`), which `_do_plan`'s own
    replan mechanism then plans AROUND -- a different approach next time, never a Dagster-level retry, since the op
    never raises. That is the right default: most task failures (a content-policy block, a genuinely bad approach)
    should be replanned, not blindly retried. But it also means a bare `task_retry_policy_max_retries` would
    otherwise retry nothing -- the slot op never raises for the retry policy to catch. So when it IS set, a plain
    executor exception is re-raised instead of swallowed, letting Dagster's own RetryPolicy retry the WHOLE slot op
    from scratch (re-running that slot's own planning/replanning logic too, if it's slot 1 -- a real, confirmed
    cost of this choice, documented in the README) up to max_retries times, failing the run for real if still
    failing after that -- the fitting behavior for a transient, retry-worthy failure (a rate limit, a network
    blip), as opposed to a failure that calls for a different approach."""
    prompt = _build_task_context_v2(task, done, goal)
    try:
        if executor_cfg.get("mcp_servers"):
            sub = {**executor_cfg, "id": f"{step.get('id', 'plan')}__{task['id']}", "op": "tool_use_loop", "prompt_template": "{text}"}
            out = _do_tool_use_loop(sub, {"source": {"text": prompt}, "__ctx__": state.get("__ctx__", {})}, context)
            extra_cost.append(out)
            return out["text"], None
        r = _llm(executor_cfg, executor_cfg.get("system_prompt") or (
            "You are carrying out ONE step of a larger plan. Use the completed steps as context and respond with the result of "
            "this step only."), prompt, default_max_tokens=2048)
        llm_results.append(r)
        return r["content"], None
    except PolicyViolation:
        raise
    except Exception as e:  # noqa: BLE001
        if retry_on_failure:
            raise
        return "", f"{type(e).__name__}: {e}"


def _plan_task_retry_policy(step: dict):
    """dg.RetryPolicy for a plan step's own per-task slot ops, or None -- same 'fixed' -> no backoff kwarg
    convention already fixed elsewhere in this repo (e.g. eclinicalworks_ingestion), since no Backoff enum member
    maps to 'fixed' and passing it directly raises a real KeyError."""
    max_retries = step.get("task_retry_policy_max_retries")
    if max_retries is None:
        return None
    import dagster as dg
    backoff_name = (step.get("task_retry_policy_backoff") or "fixed").lower()
    backoff = None if backoff_name == "fixed" else dg.Backoff[backoff_name.upper()]
    return dg.RetryPolicy(max_retries=max_retries, delay=step.get("task_retry_policy_delay_seconds") or 1, backoff=backoff)


def _sanitize_mapping_key(raw: str, *, seen: set) -> str:
    """Dagster DynamicOutput mapping keys must match ^[A-Za-z0-9_]+$ -- a planner-generated task id (free-text
    JSON from an LLM) isn't guaranteed to already fit that (e.g. 'fetch data', 'step-1'). Replaces every run of
    disallowed characters with a single '_', then disambiguates against `seen` (mutated in place) if sanitizing
    two different ids collapses them to the same key."""
    key = re.sub(r"[^A-Za-z0-9_]+", "_", raw) or "task"
    if key[0].isdigit():
        key = f"_{key}"
    base, n = key, 2
    while key in seen:
        key = f"{base}_{n}"
        n += 1
    seen.add(key)
    return key


def _plan_round_batch(queue: List[Dict[str, Any]], done: List[Dict[str, Any]], budget: int) -> List[Dict[str, Any]]:
    """The longest PREFIX of `queue` this round can run concurrently: every task in it has its `inputs.<port>.from`
    references already satisfied by `done` alone (never by another task in the SAME batch -- `_validate_plan_inputs`
    already guarantees every reference is to an earlier-in-queue-or-already-done id, so the first task whose deps
    aren't yet in `done` is where this round's batch stops; later tasks wait for a later round, once this round's
    results land in `done`). Capped by `budget` (`max_steps - len(done)`, so a plan can never execute more than
    `max_steps` tasks total across every round combined).

    A task with NO declared `inputs` at all is never batched alongside a sibling that hasn't completed yet --
    it always runs alone, in a round by itself, after everything currently in `done`. This preserves
    `_build_task_context_v2`'s documented contract byte-for-byte: no `inputs` means the task gets the FULL
    done-list dump (today's `_do_plan`-style blanket context), which only makes sense if everything else the
    planner listed before it has actually finished by the time it runs -- parallelism here is strictly opt-in,
    earned by a task declaring the specific `inputs` it actually needs. A plan that never uses `inputs` at all
    is therefore fully sequential, one task per round, byte-identical in behavior to the flat per-task chain
    this design replaces."""
    known = {d["id"] for d in done}
    batch: List[Dict[str, Any]] = []
    for t in queue:
        raw_inputs = t.get("inputs") or {}
        if not raw_inputs:
            if not batch:
                batch.append(t)
            break
        deps = {spec["from"] for spec in raw_inputs.values() if "from" in spec}
        if not deps <= known:
            break
        batch.append(t)
        if len(batch) >= budget:
            break
    if not batch and queue:
        # Defensive only -- `_validate_plan_inputs` already guarantees the FIRST queued task's deps (if any) are
        # satisfiable by `done` alone, since nothing earlier in a fresh queue can be a same-batch reference. Should
        # never trigger; a single-task batch here just falls back to the flat-chain version's own granularity.
        batch = queue[:1]
    return batch[:budget] if budget else []


def _make_plan_round_ops(step: dict, *, prefix: str, fo_op_guard, required_resource_keys: set, llm_resource_key: Optional[str] = None,
                         fallback_models: Optional[List[str]] = None):
    """Builds the fixed chain of up to `max_steps` ROUND graphs for a `plan` step (per_step_ops=True only) -- see
    the module comment above `_PLAN_JSON_HINT_V2` for the full design rationale. Returns a list of graph-composed
    callables, each taking/returning the whole pipeline `state` dict exactly like `_make_step_op`'s plain ops do,
    so the caller's `for step_op in step_ops: state = step_op(state)` loop needs no change at all -- confirmed
    live that a `@dg.graph` callable composes into a plain sequential chain exactly like an `@dg.op` does."""
    step_id = step["id"]
    max_steps = max(int(step.get("max_steps", 8)), 1)
    max_replans = int(step.get("max_replans", 2))
    retry_policy = _plan_task_retry_policy(step)

    def _sign_in(context) -> None:
        """These ops call the model outside _run_step, which is what signs in for the other steps."""
        _MODEL_LOGIN.set(_model_login(context, llm_resource_key) if llm_resource_key else None)
        _BACKUPS.set(fallback_models)

    def _make_round(round_index: int):
        round_label = f"{step_id}__round_{round_index}"

        @dg.op(name=f"{prefix}_{round_label}_plan", out={"round_meta": dg.Out(), "tasks": dg.DynamicOut()},
               required_resource_keys=required_resource_keys)
        @fo_op_guard(f"{round_label}_plan")
        def _round_planner_op(context: dg.OpExecutionContext, state: Dict[str, Any]):
            _sign_in(context)
            new_state = dict(state)
            if new_state.get("__parked__"):
                context.log.info(f"[{round_label}] not run: the pipeline is parked at approve step {new_state['__parked__']['step']!r}")
                yield dg.Output({"skip": True, "state": new_state}, output_name="round_meta")
                return
            if new_state.get("__resume__") and step_id in new_state:
                context.log.info(f"[{round_label}] already done by the parked run; skipped")
                yield dg.Output({"skip": True, "state": new_state}, output_name="round_meta")
                return

            plan_progress = dict(new_state.get("__plan__") or {})
            p = plan_progress.get(step_id)
            if p is None:
                materialized_at = _now_iso()
                source_id = step.get("source", _ROOT_SOURCE_ID)
                src_text = _get_source_text(new_state, source_id) if source_id else ""
                step_inputs = _resolve_inputs(step, new_state)
                goal = _substitute_ports(step.get("goal_template", "{text}").replace("{text}", src_text), step_inputs)
                planner_cfg = _base_llm_cfg(step, step.get("planner"))
                executor_cfg = _base_llm_cfg(step, step.get("executor"))
                llm_results: List[Dict[str, Any]] = []
                tasks = _plan_tasks_v2(goal=goal, planner_cfg=planner_cfg, max_steps=max_steps, done=[], failure=None,
                                       context=context, step_id=step_id, llm_results=llm_results)
                err = _validate_plan_inputs(tasks, [])
                if err:
                    context.log.warning(f"[plan:{step_id}] planner's first plan failed input validation ({err}); re-prompting once")
                    tasks = _plan_tasks_v2(goal=goal, planner_cfg=planner_cfg, max_steps=max_steps, done=[],
                                           failure={"task": "(plan validation)", "output": "", "reason": err},
                                           context=context, step_id=step_id, llm_results=llm_results)
                    err2 = _validate_plan_inputs(tasks, [])
                    if err2:
                        context.log.warning(
                            f"[plan:{step_id}] planner still invalid after one re-prompt ({err2}); dropping all `inputs` for this "
                            "plan and falling back to full-context mode"
                        )
                        for t in tasks:
                            t["inputs"] = {}
                p = {
                    "goal": goal, "planner_cfg": planner_cfg, "executor_cfg": executor_cfg,
                    "initial_tasks": [{"id": t["id"], "task": t["task"]} for t in tasks],
                    "queue": tasks, "done": [], "n_replans": 0, "status": "completed",
                    "llm_results": llm_results, "materialized_at": materialized_at,
                }
            else:
                p = dict(p)

            budget = max_steps - len(p["done"])
            batch = _plan_round_batch(p["queue"], p["done"], budget) if p["queue"] and budget > 0 else []
            # "max_steps" means there was still real work queued but the budget ran out -- NOT "the queue happens
            # to be empty at the same moment len(done) reached max_steps", which is just a plan that completed
            # exactly on budget and should stay "completed".
            if not batch and budget <= 0 and p["queue"] and p["status"] == "completed":
                p["status"] = "max_steps"

            seen_keys: set = set()
            for t in batch:
                yield dg.DynamicOutput(
                    {"task": t, "goal": p["goal"], "executor_cfg": p["executor_cfg"],
                     "done_snapshot": list(p["done"]), "ctx": new_state.get("__ctx__", {})},
                    mapping_key=_sanitize_mapping_key(t["id"], seen=seen_keys), output_name="tasks",
                )
            yield dg.Output({"skip": False, "p": p, "batch_ids": [t["id"] for t in batch], "state": new_state}, output_name="round_meta")

        @dg.op(name=f"{prefix}_{round_label}_task", required_resource_keys=required_resource_keys, retry_policy=retry_policy)
        @fo_op_guard(f"{round_label}_task")
        def _round_task_op(context: dg.OpExecutionContext, task_bundle: Dict[str, Any]) -> Dict[str, Any]:
            _sign_in(context)
            task = task_bundle["task"]
            llm_results: List[Dict[str, Any]] = []
            extra_cost: List[Dict[str, Any]] = []
            state_for_executor = {"__ctx__": task_bundle["ctx"]}
            out, err_ = _execute_task_v2(task, task_bundle["done_snapshot"], task_bundle["goal"], task_bundle["executor_cfg"],
                                         step, state_for_executor, context, llm_results, extra_cost,
                                         retry_on_failure=retry_policy is not None)
            ok, reason = err_ is None, err_
            verifier = step.get("verifier")
            if ok and verifier:
                v = _run_verifier(verifier, out, f"{task_bundle['goal']}\n\nSTEP: {task['task']}", step)
                llm_results.extend(v["llm_results"])
                ok, reason = v["passed"], v["reason"]
            return {"id": task["id"], "task": task["task"], "output": out, "ok": ok, "reason": reason,
                    "llm_results": llm_results, "extra_cost": extra_cost}

        @dg.op(name=f"{prefix}_{round_label}_collect", required_resource_keys=required_resource_keys)
        @fo_op_guard(f"{round_label}_collect")
        def _round_collect_op(context: dg.OpExecutionContext, round_meta: Dict[str, Any], results: List[Dict[str, Any]]) -> Dict[str, Any]:
            _sign_in(context)
            if round_meta["skip"]:
                return round_meta["state"]

            new_state = dict(round_meta["state"])
            p = round_meta["p"]
            executed_ids = set(round_meta["batch_ids"])
            p["queue"] = [t for t in p["queue"] if t["id"] not in executed_ids]

            llm_results = list(p["llm_results"])
            any_failed = False
            first_failure = None
            for r in results:
                llm_results.extend(r.pop("llm_results"))
                extra_cost_for_r = r.pop("extra_cost")
                p.setdefault("extra_cost", []).extend(extra_cost_for_r)
                p["done"].append(r)
                if not r["ok"]:
                    any_failed = True
                    first_failure = first_failure or r
                    context.log.info(f"[{round_label}] task {r['id']!r} failed ({r['reason']})")

            if any_failed:
                if p["n_replans"] >= max_replans:
                    p["status"] = "failed"
                    p["queue"] = []
                else:
                    p["n_replans"] += 1
                    new_tasks = _plan_tasks_v2(goal=p["goal"], planner_cfg=p["planner_cfg"], max_steps=max_steps,
                                               done=p["done"], failure=first_failure, context=context, step_id=step_id,
                                               llm_results=llm_results)
                    err3 = _validate_plan_inputs(new_tasks, p["done"])
                    if err3:
                        context.log.warning(f"[plan:{step_id}] replanned tasks failed input validation ({err3}); dropping their `inputs`")
                        for t in new_tasks:
                            t["inputs"] = {}
                    p["queue"] = new_tasks
                    context.log.info(f"[{round_label}] {sum(1 for r in results if not r['ok'])} task(s) failed; replanned -> {len(p['queue'])} step(s)")
            p["llm_results"] = llm_results
            plan_progress = dict(new_state.get("__plan__") or {})

            # A blocking failure (replans exhausted, on_fail: fail) halts the pipeline RIGHT HERE -- this
            # round's own collector op raises before any LATER round even runs, instead of letting every
            # remaining round execute as a silent no-op (empty queue -> empty batch -> nothing to do) until
            # the last one finally notices and raises. That used to be this function's actual behavior:
            # on_fail: fail only ever raised at round_index == max_steps, which wasted up to
            # (max_steps - round_index) real Dagster op executions on rounds that could do nothing, and --
            # the real bug -- deferred the failure signal for all of them instead of surfacing it at the
            # exact round whose task output failed.
            #
            # There is no Dagster AssetCheckResult to query here instead: a per_step_ops pipeline's declared
            # assets are ALL emitted together by ONE terminal `_extract_op`, after every round has finished --
            # nothing in this chain materializes mid-run, so there is no asset yet for a blocking asset check
            # (Dagster's own blocking-check feature included) to evaluate against before that point. The real,
            # available "stop the next round" mechanism is op-failure propagation: this op raising means the
            # round graphs chained after it (`state = step_op(state)` in _build_per_step_ops_defs) never get
            # an input and never run, and `_extract_op` never runs either -- a genuine mid-run halt, just not
            # via the asset-check API. `verifier:` (run per task, just above) is this component's real
            # per-task "blocking check"; pair it with `on_fail: fail` for exactly that gate.
            if p["status"] == "failed" and step.get("on_fail", "continue") == "fail":
                raise RuntimeError(f"[plan:{step_id}] failed after {p['n_replans']} replan(s); last: {p['done'][-1]['reason']}")

            if round_index == max_steps:
                # Mirrors the planner op's own "max_steps" check (same meaning: real work still queued, budget
                # exhausted) for the one case that check can't catch -- THIS round's own execution being what
                # exhausts the budget, with no further round left to notice it.
                if p["queue"] and p["status"] == "completed":
                    p["status"] = "max_steps"
                good = [d for d in p["done"] if d["ok"]]
                if step.get("synthesize", True) and good:
                    r = _llm(p["planner_cfg"], "Compose the final answer to the GOAL from the step results. Be complete and do not "
                             "invent facts that the results do not support.",
                             f"GOAL:\n{p['goal']}\n\nRESULTS:\n" + "\n\n".join(f"{d['id']} - {d['task']}:\n{_clip(d['output'], 2500)}" for d in good),
                             default_max_tokens=2048)
                    llm_results.append(r)
                    text = r["content"]
                else:
                    text = good[-1]["output"] if good else ""
                agg = _agg(llm_results)
                for o in p.get("extra_cost", []):
                    agg["cost_usd"] = round((agg["cost_usd"] or 0) + (o.get("cost_usd") or 0), 6) or None
                    agg["latency_ms"] += o.get("latency_ms") or 0
                    agg["tokens_total"] = (agg["tokens_total"] or 0) + (o.get("tokens_total") or 0) or None
                    agg["n_llm_calls"] += o.get("n_llm_calls") or 0
                new_state[step_id] = {
                    "text": text, "op": "plan", "status": p["status"], "n_replans": p["n_replans"],
                    "n_steps_executed": len(p["done"]), "plan": p["initial_tasks"],
                    "steps": [{**d, "output": _clip(d["output"], 800)} for d in p["done"]],
                    "model": p["planner_cfg"].get("model"), "model_fingerprint": f"{p['planner_cfg'].get('model')}@plan",
                    "materialized_at": p["materialized_at"], **agg,
                }
                plan_progress.pop(step_id, None)  # scratch state no longer needed once the step has a real result
            else:
                plan_progress[step_id] = p
            new_state["__plan__"] = plan_progress
            return new_state

        @dg.graph(name=f"{prefix}_{round_label}")
        def _round_graph(state):
            round_meta, fanned = _round_planner_op(state)
            mapped = fanned.map(_round_task_op)
            return _round_collect_op(round_meta, mapped.collect())

        return _round_graph

    return [_make_round(i) for i in range(1, max_steps + 1)]


# ── decide ───────────────────────────────────────────────────────────────────

def _do_decide(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """A decision record: choose ONE of a fixed set of named outcomes, with rationale and the evidence it rests on.

    Config: outcomes: {name: "when to choose it"}, evidence_source: step id | [ids] (their text is shown to the model and the model
    cites quotes), default_outcome (used when the model's answer is not one of the outcomes; omit to fail), model.
    Result keys (usable by `when:` and downstream steps): outcome, reason, confidence, evidence."""
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    outcomes = step.get("outcomes") or {}
    if len(outcomes) < 2:
        raise ValueError("decide needs `outcomes:` with at least two named outcomes: {name: 'when to choose it'}")
    ev_ids = step.get("evidence_source") or []
    ev_ids = [ev_ids] if isinstance(ev_ids, str) else list(ev_ids)
    evidence_txt = "\n\n".join(f"[{i}]\n{_clip(_get_source_text(state, i), 4000)}" for i in ev_ids)
    cfg = _base_llm_cfg(step)
    if _is_decision_model(cfg.get("model")):
        shown = _clip(src_text, 6000) + (f"\n\nEVIDENCE:\n{evidence_txt}" if evidence_txt else "")
        outcome, conf, r = _pick(cfg, shown, step.get("system_prompt") or "Which of these is the right decision?", {str(k): str(v or "") for k, v in outcomes.items()})
        fell_back = outcome not in outcomes
        if fell_back:
            outcome = step.get("default_outcome")
            if outcome not in outcomes:
                raise RuntimeError(f"[decide:{step.get('id')}] {cfg['model']} gave no decision")
        return {"text": outcome, "op": "decide", "outcome": outcome, "reason": "", "confidence": conf, "evidence": [], "used_default_outcome": fell_back,
                "model": cfg["model"], "model_fingerprint": f"{cfg['model']}@decide", "materialized_at": materialized_at, **_agg([r])}
    menu = "\n".join(f"- {name}: {desc}" for name, desc in outcomes.items())
    system = _own_words(step,
        "You make a single decision. ", "Choose EXACTLY ONE outcome from the list and justify it from the evidence. Return ONLY JSON: "
        '{"outcome": "<one of the names>", "reason": "<why>", "confidence": <0 to 1>, '
        '"evidence": [{"source": "<evidence id or input>", "quote": "<short exact quote>"}]}\n\nOutcomes:\n' + menu
    )
    user = f"INPUT:\n{_clip(src_text, 6000)}" + (f"\n\nEVIDENCE:\n{evidence_txt}" if evidence_txt else "")
    r = _llm(cfg, system, user, default_max_tokens=700)
    obj = _parse_json_loose(r["content"]) or {}
    outcome = obj.get("outcome")
    fell_back = False
    if outcome not in outcomes:
        if step.get("default_outcome") in outcomes:
            outcome, fell_back = step["default_outcome"], True
        else:
            raise RuntimeError(f"[decide:{step.get('id')}] model chose {obj.get('outcome')!r}, not one of {sorted(outcomes)}")
    try:
        conf = max(0.0, min(1.0, float(obj.get("confidence"))))
    except (TypeError, ValueError):
        conf = None
    return {
        "text": f"{outcome}: {obj.get('reason', '')}".strip(": "), "op": "decide", "outcome": outcome, "reason": str(obj.get("reason") or ""),
        "confidence": conf, "evidence": obj.get("evidence") or [], "used_default_outcome": fell_back,
        "model": cfg["model"], "model_fingerprint": f"{cfg['model']}@decide", "materialized_at": materialized_at,
        "usage": r.get("usage"), **_agg([r]),
    }


# ── approve ──────────────────────────────────────────────────────────────────

# BEGIN bucket login (inlined per component; keep copies identical, see tests/test_bucket_connections.py)
import contextvars  # noqa: E402

_BUCKET_LOGIN = contextvars.ContextVar("bucket_login", default=None)


def _bucket_login(connection) -> dict:
    """How to open the buckets of a connection: {"protocols": the URLs it is for, "options": what fsspec's driver takes}."""
    import json
    import os

    def get(name):
        """A setting of the connection, or the variable its `<name>_env_var` names."""
        value = getattr(connection, name, None)
        variable = None if value else getattr(connection, f"{name}_env_var", None)
        if variable:
            value = os.environ.get(variable)
            if not value:
                raise ValueError(f"The bucket connection reads {name} from {variable!r}, which is not set.")
        return value or None

    def filled(**options):
        return {k: v for k, v in options.items() if v not in (None, "", {})}

    has = lambda *names: any(hasattr(connection, n) for n in names)  # noqa: E731
    if has("storage_options"):  # a connection of one's own
        own = connection.storage_options
        return {"protocols": None, "options": dict((own() if callable(own) else own) or {})}
    # The address of a store goes into client_kwargs: s3fs before 2023.9 takes it nowhere else.
    if has("access_key") and has("endpoint"):  # MinIO
        address = connection.endpoint if "://" in connection.endpoint else f"{'https' if connection.secure else 'http'}://{connection.endpoint}"
        return {"protocols": ("s3", "s3a"), "options": filled(
            key=get("access_key"), secret=get("secret_key"), client_kwargs={"endpoint_url": address}, config_kwargs={"s3": {"addressing_style": "path"}})}
    if has("aws_access_key_id", "aws_access_key_id_env_var"):
        style = getattr(connection, "addressing_style", None)
        client = filled(endpoint_url=get("endpoint_url"), region_name=get("region_name"), verify=getattr(connection, "verify", None))
        return {"protocols": ("s3", "s3a"), "options": filled(
            key=get("aws_access_key_id"), secret=get("aws_secret_access_key"), token=get("aws_session_token"), profile=get("profile_name"),
            client_kwargs=client, anon=getattr(connection, "use_unsigned_session", None) or None,
            use_ssl=False if getattr(connection, "use_ssl", True) is False else None,
            config_kwargs={"s3": {"addressing_style": style}} if style and style != "auto" else None)}
    if has("storage_account_name", "storage_account"):  # Azure: the first way that is filled in, as the connection itself does
        account = get("storage_account_name") or getattr(connection, "storage_account", None)
        if get("connection_string"):
            options = {"connection_string": get("connection_string")}
        elif get("account_key"):
            options = {"account_name": account, "account_key": get("account_key")}
        elif get("sas_token"):
            options = {"account_name": account, "sas_token": get("sas_token")}
        elif get("tenant_id") and get("client_id") and get("client_secret"):
            options = {"account_name": account, "tenant_id": get("tenant_id"), "client_id": get("client_id"), "client_secret": get("client_secret")}
        else:
            options = {"account_name": account, "anon": False}  # this machine's own sign-in
        return {"protocols": ("abfs", "abfss", "az", "adl"), "options": options}
    if has("gcp_credentials", "credentials_env_var", "project"):  # a key's JSON, or the path of its file
        key = getattr(connection, "gcp_credentials", None) or get("credentials")
        return {"protocols": ("gs", "gcs"), "options": filled(
            project=get("project"), token=json.loads(key) if key and key.lstrip().startswith("{") else key)}
    raise TypeError(f"bucket_resource_key: {type(connection).__name__} is not a connection to a bucket. Choose one for S3, MinIO, Google Cloud "
                    "Storage or Azure, or give yours a storage_options() that returns what fsspec's driver takes.")


def _sign_in_to_buckets(context, resource_key) -> None:
    """Whatever opens a bucket starts with this, so it never keeps the sign-in of another component."""
    login = None
    if resource_key:
        # An op gets the client of some connections (dagster-aws, dagster-gcp) in their place: the connection itself is kept beside it.
        kept = getattr(context.resources, "original_resource_dict", None) or {}
        login = _bucket_login(kept.get(resource_key) or getattr(context.resources, resource_key))
    _BUCKET_LOGIN.set(login)


def _bucket_options(url: str) -> dict:
    login = _BUCKET_LOGIN.get()
    return login["options"] if login and (login["protocols"] is None or url.split("://", 1)[0] in login["protocols"]) else {}


def _open_bucket(url: str):
    """fsspec's (filesystem, path) of a bucket URL. Drivers remember listings, and other machines write here too."""
    import fsspec

    fs, path = fsspec.core.url_to_fs(url, **_bucket_options(url))
    fs.invalidate_cache()
    return fs, path
# END bucket login


class _ApprovalStore:
    """Read/write approval tokens + review-queue records on a local directory OR any fsspec URI (s3://, gs://, abfs://,
    memory://). Remote storage is what makes approvals usable where the worker filesystem is ephemeral (Dagster+ Serverless,
    containers): the reviewer writes the token to a bucket, the next run reads it. Install the driver you need (s3fs/gcsfs/adlfs)."""

    def __init__(self, root: str):
        self.is_uri = "://" in root
        if self.is_uri:
            self.fs, self.root = _open_bucket(root)
            self.root = self.root.rstrip("/")
        else:
            self.fs, self.root = None, os.path.abspath(os.path.expanduser(root))
        self.display = root.rstrip("/")

    def path(self, *parts: str) -> str:
        return "/".join([self.root, *parts]) if self.is_uri else os.path.join(self.root, *parts)

    def shown(self, *parts: str) -> str:
        """The path/URI a person would actually write to."""
        return "/".join([self.display, *parts]) if self.is_uri else self.path(*parts)

    def exists(self, p: str) -> bool:
        if self.is_uri:
            self.fs.invalidate_cache()
        return self.fs.exists(p) if self.is_uri else os.path.exists(p)

    def read_text(self, p: str) -> str:
        if self.is_uri:
            with self.fs.open(p, "r", encoding="utf-8") as f:
                return f.read()
        with open(p, encoding="utf-8") as f:
            return f.read()

    def write_text(self, p: str, text: str) -> None:
        parent = p.rsplit("/", 1)[0] if self.is_uri else os.path.dirname(p)
        if self.is_uri:
            self.fs.makedirs(parent, exist_ok=True)
            with self.fs.open(p, "w", encoding="utf-8") as f:
                f.write(text)
        else:
            os.makedirs(parent, exist_ok=True)
            with open(p, "w", encoding="utf-8") as f:
                f.write(text)

    def modified(self, p: str) -> Optional[datetime]:
        """Last-modified time of a file (fallback age for tokens without `approved_at`); None when the store can't say."""
        try:
            if self.is_uri:
                m = self.fs.modified(p)
                return m if m.tzinfo else m.replace(tzinfo=timezone.utc)
            return datetime.fromtimestamp(os.path.getmtime(p), tz=timezone.utc)
        except (OSError, NotImplementedError, AttributeError, ValueError):
            return None

    def remove(self, p: str) -> None:
        try:
            self.fs.rm(p) if self.is_uri else os.remove(p)
        except (OSError, FileNotFoundError):
            pass

    def list_names(self, *parts: str) -> List[str]:
        """File names directly inside a directory (empty when it does not exist)."""
        d = self.path(*parts)
        try:
            if self.is_uri:
                self.fs.invalidate_cache()
                return sorted(x.rstrip("/").rsplit("/", 1)[-1] for x in self.fs.ls(d, detail=False))
            return sorted(os.listdir(d))
        except (OSError, FileNotFoundError):
            return []

    def write_atomic(self, p: str, text: str) -> None:
        """All-or-nothing write: a reader sees the old file or the new one, never half. Local: temp file + fsync + rename.
        fsspec: one `pipe_file` (a single object PUT on s3/gcs/abfs)."""
        if self.is_uri:
            self.fs.makedirs(p.rsplit("/", 1)[0], exist_ok=True)
            self.fs.pipe_file(p, text.encode("utf-8"))
            return
        os.makedirs(os.path.dirname(p), exist_ok=True)
        tmp = f"{p}.{uuid.uuid4().hex}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, p)

    def create_exclusive(self, p: str, text: str) -> bool:
        """Create the file only if it does not exist (True), else False. The primitive two concurrent resumes race on: exactly one
        wins. Atomic on a local filesystem and on fsspec backends that honour exclusive-create (`xb`)."""
        if self.is_uri:
            self.fs.makedirs(p.rsplit("/", 1)[0], exist_ok=True)
            try:
                with self.fs.open(p, "xb") as f:
                    f.write(text.encode("utf-8"))
                return True
            except FileExistsError:
                return False
        os.makedirs(os.path.dirname(p), exist_ok=True)
        tmp = f"{p}.{uuid.uuid4().hex}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:  # content first, then an atomic exclusive publish: nobody ever sees an empty claim
            f.write(text)
        try:
            os.link(tmp, p)
            return True
        except FileExistsError:
            return False
        finally:
            os.remove(tmp)


def _approval_key(raw: Any) -> str:
    """Filename-safe approval key. Sanitizing alone is lossy ("a/b" and "a_b" would both become "a_b" and so share one
    approval token), so a key that had to be changed carries a short hash of the original; an already-safe key is unchanged."""
    raw = str(raw)
    safe = re.sub(r"[^A-Za-z0-9._-]+", "_", raw)
    if safe != raw:
        import hashlib
        safe = f"{safe}-{hashlib.sha1(raw.encode('utf-8')).hexdigest()[:8]}"
    return safe


def _run_tags_of(context) -> Dict[str, str]:
    try:
        return dict(context.run.tags or {})
    except Exception:  # noqa: BLE001 -- a context without a run
        return {}


def _approval_key_of(step: Dict[str, Any], state: Dict[str, Any], context) -> str:
    """`key`, else the partition key, else the step id. A run that answers a chat message adds the message: two people asking at the
    same time are two requests, not one that replaces the other. A resumed run keeps the key it was parked under."""
    resume = state.get("__resume__") or {}
    if resume.get("step") == step["id"] and (resume.get("checkpoint") or {}).get("key"):
        return resume["checkpoint"]["key"]
    tags = _run_tags_of(context)
    raw = _substitute_run_tags(step.get("key"), tags) or _ctx_of(state).get("partition_key")
    message = tags.get("slack/message_ts") or tags.get("teams/message_id")
    return _approval_key(raw or (f"{step['id']}-{message}" if message else step["id"]))


_APPROVE_REUSE = ("once", "until_changed", "always")
_APPROVE_MODES = ("wait", "park")
_APPROVE_ON_TIMEOUT = ("reject", "approve", "pending", "fail")
_PARK_ONLY_FIELDS = ("checkpoint_dir", "park_expires_hours", "max_resumes", "on_config_change")
_ON_CONFIG_CHANGE = ("fail", "continue")


def _validate_approve_options(steps: List[Dict[str, Any]]) -> None:
    for st in steps:
        if st.get("op") != "approve":
            continue
        where = f"approve step {st.get('id')!r}"
        if st.get("reuse", "until_changed") not in _APPROVE_REUSE:
            raise ValueError(f"{where}: reuse must be one of {' | '.join(_APPROVE_REUSE)}, got {st.get('reuse')!r}")
        bt = st.get("bind_to", ["text", "summary"])
        if not isinstance(bt, list) or not bt or any(b not in ("text", "summary") for b in bt):
            raise ValueError(f"{where}: bind_to must be a non-empty list drawn from [text, summary], got {bt!r}")
        age = st.get("max_age_hours")
        if age is not None:
            try:
                ok = float(age) > 0
            except (TypeError, ValueError):
                ok = False
            if not ok:
                raise ValueError(f"{where}: max_age_hours must be a number > 0 (omit it for no expiry), got {age!r}")
        mode = st.get("mode", "wait")
        if mode not in _APPROVE_MODES:
            raise ValueError(f"{where}: mode must be one of {' | '.join(_APPROVE_MODES)}, got {mode!r}")
        if st.get("on_timeout", "reject") not in _APPROVE_ON_TIMEOUT:
            raise ValueError(f"{where}: on_timeout must be {' | '.join(_APPROVE_ON_TIMEOUT)}, got {st.get('on_timeout')!r}")
        if mode == "wait":
            used = [f for f in _PARK_ONLY_FIELDS if st.get(f) is not None]
            if used:
                raise ValueError(f"{where}: {', '.join(used)} only apply to mode: park (this step is mode: wait)")
        else:
            if float(st.get("wait_seconds", 0) or 0) > 0:
                raise ValueError(f"{where}: wait_seconds holds a worker and is for mode: wait; mode: park ends the run instead "
                                 "(use park_expires_hours for how long the approval may take)")
            ph = st.get("park_expires_hours")
            if ph is not None:
                try:
                    ok = float(ph) > 0
                except (TypeError, ValueError):
                    ok = False
                if not ok:
                    raise ValueError(f"{where}: park_expires_hours must be a number > 0 (omit it to park with no expiry), got {ph!r}")
            mr = st.get("max_resumes")
            if mr is not None and (isinstance(mr, bool) or not isinstance(mr, int) or mr < 1):
                raise ValueError(f"{where}: max_resumes must be an integer >= 1, got {mr!r}")
            if st.get("on_config_change", "fail") not in _ON_CONFIG_CHANGE:
                raise ValueError(f"{where}: on_config_change must be {' | '.join(_ON_CONFIG_CHANGE)}, got {st.get('on_config_change')!r}")
            if not st.get("approval_dir"):
                raise ValueError(f"{where}: mode: park needs approval_dir (the sensor reads tokens from it)")


def _approval_fingerprint(step_id: str, text: str, summary: str, bind_to: Optional[List[str]] = None) -> str:
    """What an approval is bound to: the step plus what the reviewer was shown (by default the full input text and the summary;
    `bind_to` narrows it, e.g. [summary] when the text is regenerated by a model on every run)."""
    import hashlib
    bind_to = bind_to or ["text", "summary"]
    blob = json.dumps({"step": step_id, **({"text": text} if "text" in bind_to else {}),
                       **({"summary": summary} if "summary" in bind_to else {})}, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:32]


def _approval_token_state(tok: Optional[Dict[str, Any]], fingerprint: str, reuse: str, max_age_hours: Optional[float],
                          modified: Optional[datetime], now: Optional[datetime] = None) -> "tuple[str, Optional[str]]":
    """Is this token a valid decision for the CURRENT request? -> (state, reason). state: valid | none | consumed | expired | stale.
    The reason is what the run log, the pending record and the review queue show."""
    if tok is None:
        return "none", None
    if tok.get("consumed_at"):
        return "consumed", f"consumed: this approval was already used by a run at {tok['consumed_at']}; a fresh one is needed"
    if max_age_hours is not None:
        at = None
        try:
            at = datetime.fromisoformat(str(tok["approved_at"]).replace("Z", "+00:00")) if tok.get("approved_at") else None
            at = at.replace(tzinfo=timezone.utc) if at is not None and at.tzinfo is None else at
        except ValueError:
            at = None
        at = at or modified
        if at is None:
            return "expired", "approval expired: its age cannot be determined (no approved_at, no modification time)"
        age_h = ((now or datetime.now(timezone.utc)) - at).total_seconds() / 3600.0
        if age_h > float(max_age_hours):
            return "expired", f"approval expired: given {age_h:.1f}h ago, max_age_hours={max_age_hours:g}"
    if reuse != "always":
        fp = tok.get("fingerprint")
        if not fp:
            return "stale", "token carries no fingerprint, so it is not bound to what was reviewed (write the token from the pending record)"
        if fp != fingerprint:
            return "stale", "input changed since approval"
    return "valid", None


def _read_approval_token(store: "_ApprovalStore", token_path: str) -> Optional[Dict[str, Any]]:
    """The decision token at `token_path`, or None when absent / half-written / not a decision. Shared by the approve op and the
    park resume sensor so both read a token the same way."""
    if not store.exists(token_path):
        return None
    try:
        tok = json.loads(store.read_text(token_path))
        return tok if isinstance(tok, dict) and "approved" in tok else None
    except (OSError, json.JSONDecodeError):
        return None  # half-written token: treat as not there yet


def approve_pending(approval_dir: str, key: str, *, approved: bool = True, approver: str = "<you>", reason: str = "") -> Dict[str, Any]:
    """Approve (or reject) the pending record AS WRITTEN: copies its fingerprint into the token, so the decision is bound to
    exactly what was shown. Reviewer tooling (CLI/API/Slack bot) does the same by writing the token from the record's
    `approve_by_writing.json`. Raises FileNotFoundError when nothing is pending for the key."""
    store = _ApprovalStore(approval_dir)
    key = _approval_key(key)
    pend = json.loads(store.read_text(store.path("pending", f"{key}.json")))
    tok = {**(pend.get("approve_by_writing") or {}).get("json", {}), "approved": bool(approved), "approver": approver,
           "reason": reason, "fingerprint": pend["fingerprint"], "approved_at": _now_iso()}
    store.write_text(store.path(f"{key}.json"), json.dumps(tok, indent=2))
    return tok


def _do_approve(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Human gate inside the pipeline. A token `<approval_dir>/<key>.json` = {"approved": true|false, "approver": "...",
    "reason": "...", "fingerprint": "...", "approved_at": "<iso>"} -- written by anything (Slack bot, Retool, a CLI, another asset).

    An approval is bound to WHAT was approved: the pending record carries a `fingerprint` (hash of the step id + the input text +
    the summary the reviewer was shown) and its `approve_by_writing.json` is the token to write (`approve_pending()` does it). A
    token is honoured only while its fingerprint matches the current request, so re-running a partition whose input changed asks
    again instead of reusing an old yes. `bind_to` (default [text, summary]) picks what is fingerprinted; use [summary] when the
    source text is regenerated by a model on every run (otherwise each re-run would differ and need a new approval).

    Config: approval_dir, key (default: partition key or step id), summary (shown to the reviewer; default: a preview of the source),
    reuse: until_changed (default: honoured while the fingerprint matches) | once (consumed when a run passes the gate; every run
    needs a fresh approval) | always (any token approves every later run of the key, fingerprint ignored), max_age_hours (older
    token = expired; default no expiry), wait_seconds (default 0 = don't block), poll_seconds (5), on_timeout: reject | approve |
    pending (default reject -- the safe default), on_reject: stop | continue (default stop: raise, so nothing downstream runs).

    A token that exists but cannot be honoured (input changed / expired / consumed) is logged with the exact reason, the reason is
    written to the pending record (`state` + `reason`, shown by agent_review_queue), and approval is requested again. With
    on_timeout=reject (no person answered) the pending record stays in the queue marked `outcome: timeout_default_reject`, so it can
    still be approved as written for the next run."""
    materialized_at = _now_iso()
    source_id = step.get("source", _ROOT_SOURCE_ID)
    text = _get_source_text(state, source_id) if source_id else ""
    approval_dir = step.get("approval_dir")
    if not approval_dir:
        raise ValueError("approve needs `approval_dir:` (where approval tokens + the pending review queue live)")
    _validate_approve_options([step])
    reuse = step.get("reuse", "until_changed")
    max_age = float(step["max_age_hours"]) if step.get("max_age_hours") is not None else None
    key = _approval_key_of(step, state, context)
    store = _ApprovalStore(approval_dir)
    token_path = store.path(f"{key}.json")
    pending_path = store.path("pending", f"{key}.json")
    wait_seconds = float(step.get("wait_seconds", 0))
    poll = max(float(step.get("poll_seconds", 5)), 0.05)
    on_timeout = step.get("on_timeout", "reject")
    if on_timeout not in _APPROVE_ON_TIMEOUT:
        raise ValueError(f"approve on_timeout must be {' | '.join(_APPROVE_ON_TIMEOUT)}")
    mode = step.get("mode", "wait")
    resume = state.get("__resume__")
    resuming = mode == "park" and bool(resume) and resume.get("step") == step["id"]
    if store.is_uri:
        _pol_url(approval_dir)  # remote approvals are governed by policy.network.allow_hosts (the bucket name is the host)
    else:
        _pol_path(approval_dir, "read")
        _pol_path(pending_path, "write")
    summary = step.get("summary") or _clip(text, 600)
    fingerprint = _approval_fingerprint(step["id"], text, summary, step.get("bind_to"))

    def read_token() -> Optional[Dict[str, Any]]:
        return _read_approval_token(store, token_path)

    def judge() -> "tuple[Optional[Dict[str, Any]], str, Optional[str]]":
        tok = read_token()
        st, why = _approval_token_state(tok, fingerprint, reuse, max_age, store.modified(token_path) if tok else None, now=_park_now())
        return tok, st, why

    tok, tstate, why = judge()
    waited = 0.0
    honoured = tok if tstate == "valid" else None
    if honoured is None and mode == "park":
        if tok is not None:
            context.log.warning(f"[approve:{step['id']}] existing token for {key!r} not honoured -- {why}; requesting approval again")
        if not resuming:
            return _park_request(step, state, context, store=store, key=key, text=text, summary=summary, fingerprint=fingerprint,
                                 reuse=reuse, max_age=max_age, on_timeout=on_timeout, tstate=tstate if tok is not None else "new", why=why)
        # A resumed run only exists because the sensor saw a decision OR the park expired; neither holds -> do not guess.
        exp = _parse_iso(resume.get("expires_at"))
        if exp is None or _park_now() < exp:
            raise RuntimeError(f"[approve:{step['id']}] resumed, but there is no honourable approval for {key!r} ({why or 'no token'}) and the park has "
                               "not expired; the checkpoint stays resumable")
        context.log.warning(f"[approve:{step['id']}] parked approval expired at {exp.isoformat()}: applying on_timeout={on_timeout}")
    elif honoured is None:
        if tok is not None:
            context.log.warning(f"[approve:{step['id']}] existing token for {key!r} not honoured -- {why}; requesting approval again")
        expires = time.time() + wait_seconds
        store.write_text(pending_path, json.dumps({
            "step": step["id"], "key": key, "requested_at": materialized_at, "fingerprint": fingerprint,
            "state": tstate if tok is not None else "new", "reason": why,
            "reuse": reuse, "max_age_hours": max_age,
            "expires_at": datetime.fromtimestamp(expires, tz=timezone.utc).isoformat() if wait_seconds else None,
            "on_timeout": on_timeout, "summary": summary, "preview": _clip(text, 2000),
            "approve_by_writing": {"path": store.shown(f"{key}.json"),
                                   "json": {"approved": True, "approver": "<you>", "reason": "<why>",
                                            "fingerprint": fingerprint, "approved_at": "<iso timestamp>"}},
        }, indent=2))
        context.log.info(f"[approve:{step['id']}] pending -> {store.shown('pending', key + '.json')}; waiting up to {wait_seconds:g}s")
        t0 = time.time()
        while honoured is None and time.time() - t0 < wait_seconds:
            time.sleep(min(poll, max(wait_seconds - (time.time() - t0), 0.01)))
            tok, tstate, why = judge()
            honoured = tok if tstate == "valid" else None
        waited = round(time.time() - t0, 2)
    tok = honoured
    status, approved = None, None
    if tok is not None:
        approved = bool(tok.get("approved"))
        status = "approved" if approved else "rejected"
    elif on_timeout == "approve":
        approved, status = True, "timeout_default_approve"
    elif on_timeout == "reject":
        approved, status = False, "timeout_default_reject"
    elif on_timeout == "fail":
        approved, status = False, "timeout_fail"
    else:
        approved, status = None, "pending"
    if tok is not None or on_timeout == "approve":
        store.remove(pending_path)  # decided: leaves the review queue (the token stays as the audit record)
    elif on_timeout in ("reject", "fail"):
        # Defaulted to "do not proceed", not decided by a person: the request STAYS in the queue (marked) so a reviewer can still
        # approve it as written and the next run goes through -- removing it would leave nothing to approve.
        try:
            rec = json.loads(store.read_text(pending_path))
            store.write_text(pending_path, json.dumps({**rec, "outcome": "timeout_default_reject" if on_timeout == "reject" else "timeout_fail",
                                                       "decided_at": _now_iso()}, indent=2))
        except (OSError, json.JSONDecodeError):
            pass
    if tok is not None and reuse == "once":
        # Consume exactly the decision we honoured: re-read first so a fresh token a reviewer wrote meanwhile is never marked used.
        cur = read_token()
        if cur is not None and cur.get("fingerprint") == tok.get("fingerprint") and cur.get("approved_at") == tok.get("approved_at") \
                and not cur.get("consumed_at"):
            store.write_text(token_path, json.dumps({**cur, "consumed_at": _now_iso(), "consumed_by_step": step["id"]}, indent=2))
    _auto_signal(state, context, step, "approve", status=status)
    if approved is False and (step.get("on_reject", "stop") == "stop" or status == "timeout_fail"):
        detail = (tok or {}).get("reason") or (why if tok is None and why else None) or "not approved"
        if resuming:
            _resume_archive(state, context, status)  # a rejection is a FINAL decision: the checkpoint is done, not "resumable"
        try:
            context.instance.add_run_tags(context.run_id, {_NOT_APPROVED_TAG: status})
        except Exception:  # noqa: BLE001 -- only changes how the reply words it
            pass
        raise ApprovalRejected(f"[approve:{step['id']}] {status}: {detail} -- stopping the pipeline here")
    return {
        "text": text if approved else "", "op": "approve", "approved": approved, "status": status,
        "approver": (tok or {}).get("approver"), "approval_reason": (tok or {}).get("reason"), "waited_seconds": waited,
        "approval_key": key, "approval_fingerprint": fingerprint, "approval_not_honoured_reason": None if tok is not None else why,
        "materialized_at": materialized_at, "n_llm_calls": 0, "mode": mode, "resumed": resuming,
    }


# ── park: approvals that do not hold a worker ────────────────────────────────
#
# `approve.mode: park` ends the run at the gate instead of polling for it. The run checkpoints the pipeline state (JSON) next to
# the approval record and finishes successfully; a component-generated sensor (`<asset>_approval_resume_sensor`) watches the
# checkpoints, and when the approval store holds a decision the SAME binding rules honour (fingerprint / reuse / max_age_hours,
# `_approval_token_state`), it requests a NEW run that loads the checkpoint, skips the steps already done and continues. Dagster has
# no pause/resume of a run (RunStatus has no PAUSED), so "resume" is always a second run.

_PARK_VERSION = 1
_PARK_TAG_CHECKPOINT = "agentic/resume_checkpoint"
_NOT_APPROVED_TAG = "agentic/not_approved"  # slack_reply and teams_reply read it: a no is an answer, not an error
_CHAT_THREAD_TAGS = ("slack/channel", "slack/thread_ts", "teams/team_id", "teams/channel_id", "teams/thread_id")
_RUN_TAGS_KEPT = ("dagster/isolation", "dagster/priority", "dagster/concurrency_key", "dagster/max_runtime")
_PARK_TAG_OF_RUN = "agentic/resume_of_run"
_PARK_TAG_REASON = "agentic/resume_reason"
# state entries that are rebuilt from the component's own config on every run (never checkpointed) vs. the ones that carry the run
_PARK_CARRIED_KEYS = ("source", "__ctx__", "__experiment__", "__receipts__", "__policy_usage__", "__emitted__")
_PARK_CLAIM_LEASE_S = 2 * 3600  # a claim whose run cannot be looked up is considered dead after this long


def _park_now() -> datetime:
    """UTC 'now' for park expiry and token age (a module-level seam so tests can move the clock)."""
    return datetime.now(timezone.utc)


def _parse_iso(value: Any) -> Optional[datetime]:
    if not value:
        return None
    try:
        t = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def _park_ckpt_id(prefix: str, step_id: str, key: str, fingerprint: str) -> str:
    return _approval_key(f"{prefix}.{step_id}.{key}.{fingerprint[:12]}")


def _park_ckpt_dir(step: dict) -> str:
    return step.get("checkpoint_dir") or step["approval_dir"].rstrip("/") + "/checkpoints"


def _park_dirs(steps: List[Dict[str, Any]]) -> List[str]:
    """Distinct checkpoint directories of the pipeline's park gates (in step order)."""
    out: List[str] = []
    for st in steps:
        if isinstance(st, dict) and st.get("op") == "approve" and st.get("mode") == "park":
            d = _park_ckpt_dir(st)
            if d not in out:
                out.append(d)
    return out


class _NotCheckpointable(TypeError):
    pass


def _to_jsonable(obj: Any, path: str) -> Any:
    """Strict JSON conversion for a checkpoint: dict (str keys) / list / tuple (becomes a list) / str / int / float / bool / None.
    Anything else raises (no `default=str`, no pickle: a silently stringified value would resume as a different value, and a pickle
    read back from a shared bucket is code execution for whoever can write there)."""
    if obj is None or isinstance(obj, (str, bool, int, float)):
        return obj
    if isinstance(obj, (list, tuple)):
        return [_to_jsonable(v, f"{path}[{i}]") for i, v in enumerate(obj)]
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            if not isinstance(k, str):
                raise _NotCheckpointable(f"{path}: dict key {k!r} is a {type(k).__name__}, not a string")
            out[k] = _to_jsonable(v, f"{path}.{k}")
        return out
    raise _NotCheckpointable(f"{path} is a {type(obj).__module__}.{type(obj).__name__}")


def _park_request(step: dict, state: Dict[str, Any], context, *, store: "_ApprovalStore", key: str, text: str, summary: str,
                  fingerprint: str, reuse: str, max_age: Optional[float], on_timeout: str, tstate: str, why: Optional[str]) -> Dict[str, Any]:
    """The gate in park mode: record the request and mark the run as parked. Nothing waits. The pipeline body writes the checkpoint
    right after this step returns (it owns the rest of the state)."""
    now = _park_now()
    ph = step.get("park_expires_hours")
    expires = now + timedelta(hours=float(ph)) if ph else None
    prefix = (state.get("__pipeline__") or {}).get("prefix", "pipeline")
    ckpt_dir = _park_ckpt_dir(step)
    ckpt_store = _ApprovalStore(ckpt_dir)
    if ckpt_store.is_uri:
        _pol_url(ckpt_dir)
    else:
        _pol_path(ckpt_dir, "write")
    ckpt_id = _park_ckpt_id(prefix, step["id"], key, fingerprint)
    pending_path = store.path("pending", f"{key}.json")
    store.write_text(pending_path, json.dumps({
        "step": step["id"], "key": key, "requested_at": now.isoformat(), "fingerprint": fingerprint,
        "state": tstate, "reason": why, "reuse": reuse, "max_age_hours": max_age,
        "expires_at": expires.isoformat() if expires else None, "on_timeout": on_timeout,
        "summary": summary, "preview": _clip(text, 2000),
        "asked_in": {k: v for k, v in _run_tags_of(context).items() if k in _CHAT_THREAD_TAGS},
        "parked": True, "checkpoint_id": ckpt_id, "checkpoint_dir": ckpt_store.display,
        "approve_by_writing": {"path": store.shown(f"{key}.json"),
                               "json": {"approved": True, "approver": "<you>", "reason": "<why>",
                                        "fingerprint": fingerprint, "approved_at": "<iso timestamp>"}},
    }, indent=2))
    context.log.info(f"[approve:{step['id']}] PARKED (no worker held) -> {store.shown('pending', key + '.json')}; "
                     f"checkpoint {ckpt_id}; a sensor resumes the pipeline when the approval is written")
    state["__parked__"] = {
        "step": step["id"], "key": key, "fingerprint": fingerprint, "checkpoint_id": ckpt_id, "checkpoint_dir": ckpt_dir,
        "approval_dir": step["approval_dir"], "reuse": reuse, "max_age_hours": max_age, "on_timeout": on_timeout,
        "on_reject": step.get("on_reject", "stop"), "expires_at": expires.isoformat() if expires else None,
        "max_resumes": int(step.get("max_resumes") or 3), "parked_at": now.isoformat(),
    }
    return {"text": "", "op": "approve", "approved": None, "status": "parked", "approval_key": key, "approval_fingerprint": fingerprint,
            "materialized_at": now.isoformat(), "n_llm_calls": 0, "mode": "park", "resumed": False}


def _emit_plan(state: Dict[str, Any], asset_ids: List[str]) -> List[str]:
    """The declared assets THIS run materializes: those not already materialized by an earlier run of the same logical pipeline
    (a resumed run does not re-materialize what the parked run already did), and -- while parked -- only steps that actually ran."""
    done = set(state.get("__emitted__") or [])
    ids = [a for a in asset_ids if a not in done]
    if state.get("__parked__"):
        ids = [a for a in ids if a in state]
    return ids


def _park_metadata(state: Dict[str, Any]) -> Dict[str, Any]:
    md: Dict[str, Any] = {}
    pk, rs = state.get("__parked__"), state.get("__resume__")
    if pk:
        md["agentic_parked"] = dg.MetadataValue.bool(True)
        md["agentic_parked_at_step"] = dg.MetadataValue.text(pk["step"])
        md["agentic_checkpoint_id"] = dg.MetadataValue.text(pk["checkpoint_id"])
        md["agentic_approval_key"] = dg.MetadataValue.text(pk["key"])
        md["agentic_parked_runs"] = dg.MetadataValue.int(int(pk.get("pending_count", 1)))
    if rs:
        md["agentic_resumed_from_run"] = dg.MetadataValue.text(str(rs.get("of_run")))
        md["agentic_checkpoint_id"] = dg.MetadataValue.text(rs["checkpoint_id"])
        md["agentic_resume_count"] = dg.MetadataValue.int(int(rs["count"]))
    return md


def _park_write_checkpoint(state: Dict[str, Any], context, *, asset_ids: List[str], selected_outputs: Optional[List[str]],
                           pipeline_version: str, pv: Dict[str, Dict[str, str]], step_versions: Optional[Dict[str, str]] = None) -> None:
    """Called by the pipeline body when `state['__parked__']` is set: pops the gate's placeholder, works out which assets this run
    emits, writes the checkpoint atomically, and tags the run. Raises (naming the step) when the state is not JSON."""
    pk = state["__parked__"]
    gate = pk["step"]
    state.pop(gate, None)
    plan = _emit_plan(state, asset_ids)
    prior = list(state.get("__emitted__") or [])
    state["__emit_now__"] = plan
    state["__emitted__"] = prior + plan
    carried: Dict[str, Any] = {k: state[k] for k in _PARK_CARRIED_KEYS if k in state}
    for k, v in state.items():
        if not str(k).startswith("__") and k != "source":
            carried[k] = v
    prefix = (state.get("__pipeline__") or {}).get("prefix", "pipeline")
    ckpt_store = _ApprovalStore(pk["checkpoint_dir"])
    path = ckpt_store.path(f"{pk['checkpoint_id']}.json")
    prev_resume = state.get("__resume__") or {}
    try:
        body = {k: _to_jsonable(v, f"state[{k!r}]") for k, v in carried.items()}
    except _NotCheckpointable as exc:
        try:  # do not leave a pending request whose checkpoint cannot exist
            _ApprovalStore(pk["approval_dir"]).remove(_ApprovalStore(pk["approval_dir"]).path("pending", f"{pk['key']}.json"))
        except Exception:
            pass
        raise RuntimeError(f"approve step {gate!r} is mode: park, but the pipeline state before it cannot be checkpointed as JSON: {exc} "
                           "(state['<step id>'] names the step that produced it). Use mode: wait for this gate, or move the gate "
                           "before that step.") from exc
    ctx = state.get("__ctx__") or {}
    existing = None
    if ckpt_store.exists(path):
        try:
            existing = json.loads(ckpt_store.read_text(path))
        except (OSError, ValueError):
            existing = None
    if existing is not None and prev_resume.get("checkpoint_id") != pk["checkpoint_id"]:
        cl = _park_live_claim(ckpt_store, pk["checkpoint_id"], int(existing.get("resume_count", 0)), getattr(context, "instance", None))
        if cl is not None:
            raise RuntimeError(f"a resume of checkpoint {pk['checkpoint_id']} is in progress (run {cl.get('run_id')}); not overwriting it")
    ck = {
        "version": _PARK_VERSION, "id": pk["checkpoint_id"], "prefix": prefix, "asset": (state.get("__pipeline__") or {}).get("asset"),
        "step": gate, "key": pk["key"], "fingerprint": pk["fingerprint"], "partition_key": ctx.get("partition_key"),
        "run_id": getattr(context, "run_id", None), "created_at": pk["parked_at"], "expires_at": pk["expires_at"],
        "resume_count": 0, "max_resumes": pk["max_resumes"], "approval_dir": pk["approval_dir"], "reuse": pk["reuse"],
        "max_age_hours": pk["max_age_hours"], "on_timeout": pk["on_timeout"], "on_reject": pk["on_reject"],
        "selected_outputs": selected_outputs, "pipeline_version": pipeline_version,
        "prompt_versions": {k: v["version"] for k, v in pv.items()}, "step_versions": step_versions or {},
        "experiment_variant": (state.get("__experiment__") or {}).get("variant"),
        "receipt_id": (state.get("__receipts__") or {}).get("receipt_id"),
        "spend_so_far": state.get("__spend__") or {}, "state": body,
    }
    ckpt_store.write_atomic(path, json.dumps(_to_jsonable(ck, "checkpoint"), indent=2))
    # an older request for the same key (input changed since) can never be honoured by a token for the new fingerprint: retire it
    for name in ckpt_store.list_names():
        if not name.endswith(".json") or name == f"{pk['checkpoint_id']}.json":
            continue
        try:
            old = json.loads(ckpt_store.read_text(ckpt_store.path(name)))
        except (OSError, ValueError):
            continue
        if old.get("prefix") == prefix and old.get("step") == gate and old.get("key") == pk["key"] and old.get("partition_key") == ctx.get("partition_key"):
            _park_archive(ckpt_store, old, "superseded", by_run=getattr(context, "run_id", None))
    if prev_resume.get("checkpoint_id") and prev_resume["checkpoint_id"] != pk["checkpoint_id"]:
        _resume_archive(state, context, "parked_again")
    pk["pending_count"] = max(1, len(_park_pending([pk["checkpoint_dir"]], prefix)))  # incl. this one: the pipeline's parked runs
    try:
        context.instance.add_run_tags(context.run_id, {"agentic/parked": pk["checkpoint_id"]})
    except Exception:
        pass
    context.log.info(f"[approve:{gate}] checkpoint written ({len(body)} state entries, emitting {plan}) -> {ckpt_store.shown(pk['checkpoint_id'] + '.json')}; "
                     "this run ends here and holds no worker")


def _park_step_versions(steps: List[Dict[str, Any]], personas: Any, policy: Any) -> Dict[str, str]:
    """`{step id: effective version}` of every top-level step: the step as written with ITS persona resolved plus the non-budget
    policy (`_step_code_version`). An approve gate's own `on_config_change` is left out, so flipping the escape hatch is not itself a change."""
    out: Dict[str, str] = {}
    policy = _policy_for_version(policy) or None  # `{}` (budget-only policy) and no policy are the same inputs
    for st in steps:
        if not isinstance(st, dict) or not st.get("id"):
            continue
        if st.get("op") == "approve" and "on_config_change" in st:
            st = {k: v for k, v in st.items() if k != "on_config_change"}
        out[str(st["id"])] = _step_code_version(st, personas, policy)
    return out


def _park_config_drift(ck: Dict[str, Any], steps: List[Dict[str, Any]], personas: Any, policy: Any,
                       exp_state: Optional[Dict[str, Any]]) -> Optional[List[Dict[str, Any]]]:
    """Which steps that STILL HAVE TO RUN (not in the checkpoint's state; the gate itself is one of them) changed since the
    checkpoint was written: `[{step, old, new, old_prompt_version, new_prompt_version}]`, [] when none. None when the checkpoint predates
    `step_versions` (nothing to compare). Steps already done and everything outside the steps (source, outputs, budget) never count."""
    old = ck.get("step_versions")
    if not isinstance(old, dict):
        return None
    eff = _effective_steps(steps, exp_state)
    cur = _park_step_versions(eff, personas, policy)
    new_pv = {k: v["version"] for k, v in prompt_versions({"steps": eff, "personas": personas}).items()}
    done = {k for k in (ck.get("state") or {}) if not str(k).startswith("__")}
    old_pv = ck.get("prompt_versions") or {}
    out: List[Dict[str, Any]] = []
    for sid in [*cur, *[k for k in old if k not in cur]]:
        if sid in done or old.get(sid) == cur.get(sid):
            continue
        out.append({"step": sid, "old": old.get(sid, "(absent)"), "new": cur.get(sid, "(removed)"),
                    "old_prompt_version": old_pv.get(sid), "new_prompt_version": new_pv.get(sid)})
    return out


def _park_drift_message(ck: Dict[str, Any], drift: List[Dict[str, Any]], gate: str) -> str:
    def shown(d: Dict[str, Any]) -> str:
        pv = f", prompt version {d['old_prompt_version']} -> {d['new_prompt_version']}" if d.get("old_prompt_version") != d.get("new_prompt_version") else ""
        return f"{d['step']!r} ({d['old']} -> {d['new']}{pv})"
    return (f"checkpoint {ck.get('id')!r} was parked with a different configuration for step(s) that still have to run: "
            f"{', '.join(shown(d) for d in drift)}. The checkpoint is untouched and stays resumable: revert that change, or set "
            f"`on_config_change: continue` on approve step {gate!r} to resume with the NEW configuration, or ask for a fresh approval "
            "(a changed input supersedes this checkpoint).")


def _park_pending(dirs: List[str], prefix: str) -> List[Dict[str, Any]]:
    """Checkpoints of this pipeline that have not finished (not archived): the runs that are parked or waiting to resume."""
    out: List[Dict[str, Any]] = []
    for d in dirs:
        cs = _ApprovalStore(d)
        for name in cs.list_names():
            if not name.endswith(".json"):
                continue
            try:
                ck = json.loads(cs.read_text(cs.path(name)))
            except (OSError, ValueError):
                continue
            if isinstance(ck, dict) and ck.get("prefix") == prefix and ck.get("id") and not cs.exists(cs.path("archive", f"{ck['id']}.json")):
                out.append(ck)
    return out


def _build_pending_approvals_check(asset_key: "dg.AssetKey", prefix: str, dirs: List[str], warn_after_hours: float,
                                   bucket_resource_key: Optional[str] = None):
    """WARN check `pending_approvals` on the pipeline's first asset (only built when an approve step is `mode: park`). A run whose steps all
    park ends SUCCESS with assets partly materialized; this is what says work is pending. In a partitioned run it judges that partition."""
    @dg.asset_check(asset=asset_key, name="pending_approvals", required_resource_keys={bucket_resource_key} if bucket_resource_key else None,
                    description="Pipeline runs parked at an approve gate (mode: park), waiting for a decision. WARN while any is parked "
                                "(or longer than park_warn_after_hours); metadata: count, oldest age, partitions, waiting step(s).")
    def pending_approvals(context):
        _sign_in_to_buckets(context, bucket_resource_key)
        now = _park_now()
        try:
            my_part = (context.run.tags or {}).get("dagster/partition")
        except Exception:
            my_part = None
        allp = _park_pending(dirs, prefix)
        mine = [c for c in allp if my_part is None or c.get("partition_key") == my_part]
        ages = []
        for c in mine:
            t = _parse_iso(c.get("created_at"))
            ages.append(max(0.0, (now - t).total_seconds() / 3600.0) if t else 0.0)
        waiting: Dict[str, int] = {}
        for c in mine:
            waiting[str(c.get("step"))] = waiting.get(str(c.get("step")), 0) + 1
        late = [a for a in ages if a >= float(warn_after_hours)]
        md: Dict[str, Any] = {
            "pending_count": dg.MetadataValue.int(len(mine)),
            "oldest_age_hours": dg.MetadataValue.float(round(max(ages), 4) if ages else 0.0),
            "partitions": dg.MetadataValue.json(sorted({str(c["partition_key"]) for c in mine if c.get("partition_key") is not None})),
            "waiting_approve_steps": dg.MetadataValue.json(waiting),
            "checkpoint_ids": dg.MetadataValue.json(sorted(str(c["id"]) for c in mine)),
            "warn_after_hours": dg.MetadataValue.float(float(warn_after_hours)),
            "pending_count_all_partitions": dg.MetadataValue.int(len(allp)),
        }
        return dg.AssetCheckResult(passed=not late, severity=dg.AssetCheckSeverity.WARN, metadata=md)

    return pending_approvals


# BEGIN resume runs (inlined per component; keep copies identical, see tests/test_resume_runs.py)
# An approved agent continues in a new run. That run can die: before it picks up the work, or in the middle of it. Dagster never launches
# the same run_key twice, and a run whose process is gone can stay STARTING / STARTED / CANCELING forever, so neither tells by itself
# that the work was dropped. A run that picked up the work therefore writes a sign of life next to its claim.
_RESUME_LOST_S = 10 * 60  # no sign of life for this long (or not begun, or not done cancelling): the run is gone
_RESUME_ASK_AGAIN_S = 60  # an approval written this long after a run last moved asks for another one straight away
_RESUME_BEAT_S = 30
_RESUME_QUIET_S = 90  # seen silent twice, this far apart: a computer that just woke up gets to write its sign of life first
_RESUME_BEATS: Dict[Any, Any] = {}


def _resume_time(value: Any) -> Optional[datetime]:
    try:
        t = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def _resume_beat(files, claim: str, run_id: str, instance) -> None:
    """Keep writing a sign of life for the run that holds `claim`, until it ends. `files` has get(path) -> dict | None and put(path, dict)."""
    import os
    import threading

    key, stop = (os.getpid(), claim, run_id), threading.Event()
    if _RESUME_BEATS.setdefault(key, stop) is not stop:
        return

    def write():
        files.put(claim + ".beat", {"run_id": run_id, "at": datetime.now(timezone.utc).isoformat()})

    def go():
        n = 0
        while not stop.wait(_RESUME_BEAT_S):
            n += 1
            try:
                if files.get(claim) is None:
                    break
                run = instance.get_run_by_id(run_id) if instance is not None and n % 10 == 0 else None
                if run is not None and run.is_finished:
                    break
                write()
            except Exception:
                pass  # the next one may work
        _RESUME_BEATS.pop(key, None)

    try:
        write()
    except Exception:
        pass
    threading.Thread(target=go, daemon=True, name="resume-beat").start()


def _resume_beat_stop(claim: str) -> None:
    for key, stop in list(_RESUME_BEATS.items()):
        if key[1] == claim:
            stop.set()


def _resume_silent(files, claim: str, held: Dict[str, Any], now: datetime) -> bool:
    """Has the run that holds this claim stopped giving signs of life? (A claim of an older version never gave any.)"""
    if not held.get("beats"):
        return False
    last = _resume_time((files.get(claim + ".beat") or {}).get("at")) or _resume_time(held.get("claimed_at"))
    if last is None or (now - last).total_seconds() < _RESUME_LOST_S:
        return False
    seen = _resume_time((files.get(claim + ".quiet") or {}).get("at"))
    if seen is None or seen <= last:
        files.put(claim + ".quiet", {"at": now.isoformat()})
        return False
    return (now - seen).total_seconds() >= _RESUME_QUIET_S


def _resume_run_going(run, instance, now: datetime) -> bool:
    """Not finished, and not asked to stop long ago without ever confirming it."""
    if run.is_finished:
        return False
    if run.status != dg.DagsterRunStatus.CANCELING:
        return True
    try:
        return (now - instance.get_run_record_by_id(run.run_id).update_timestamp).total_seconds() < _RESUME_LOST_S
    except Exception:
        return True


def _resume_runs(instance, tags: Dict[str, str], run_key: str, approved_at: Optional[datetime], now: datetime) -> "tuple[bool, int, int, List[Any]]":
    """The runs requested so far for work that nobody holds a live claim on: (is one still on its way?, how many with this run_key are
    gone, how many of those since the approval, the ones Dagster still shows as going). Being wrong about one is harmless: the claim
    lets exactly one run continue."""
    try:
        recs = instance.get_run_records(filters=dg.RunsFilter(tags=tags))
    except Exception:
        return False, 0, 0, []
    gone, recent, lost = 0, 0, []
    for rec in recs:
        run = rec.dagster_run
        if not run.is_finished:
            moved = rec.update_timestamp
            asked_again = approved_at is not None and (approved_at - moved).total_seconds() >= _RESUME_ASK_AGAIN_S
            if run.status == dg.DagsterRunStatus.QUEUED or not (asked_again or (now - moved).total_seconds() >= _RESUME_LOST_S):
                return True, 0, 0, []
            lost.append(run)
        used = (run.tags or {}).get("dagster/run_key") or ""
        if used == run_key or used.startswith(run_key + ":r"):
            gone += 1
            recent += approved_at is None or rec.create_timestamp >= approved_at
    return False, gone, recent, lost


def _resume_close(instance, runs: List[Any]) -> None:
    """Dagster shows a run whose process is gone as going forever. Say what happened instead."""
    for run in runs:
        try:
            why = "This run stopped giving signs of life (Dagster or the computer was restarted). The approved work continues in a new run."
            (instance.report_run_canceled if run.status == dg.DagsterRunStatus.CANCELING else instance.report_run_failed)(run, why)
        except Exception:
            pass
# END resume runs


class _ParkFiles:
    """What the resume helpers need of an approval store."""

    def __init__(self, store: "_ApprovalStore"):
        self.store = store

    def get(self, p: str) -> Optional[Dict[str, Any]]:
        try:
            found = json.loads(self.store.read_text(p)) if self.store.exists(p) else None
        except (OSError, ValueError):
            return None
        return found if isinstance(found, dict) else None

    def put(self, p: str, data: Dict[str, Any]) -> None:
        self.store.write_atomic(p, json.dumps(data))


def _park_claim_path(store: "_ApprovalStore", ckpt_id: str, k: int) -> str:
    return store.path(f"{ckpt_id}.claim.{k}")


def _park_claim_live(claim: Optional[Dict[str, Any]], instance, store: "_ApprovalStore", path: str) -> bool:
    """Is the run that holds this claim still going? Looked up on the instance when possible (and by its signs of life: a run whose
    process is gone stays STARTED); else the claim's age against the lease."""
    if not claim:
        return False
    rid = claim.get("run_id")
    if instance is not None and rid:
        try:
            run = instance.get_run_by_id(rid)
        except Exception:
            run = None
        if run is not None:
            return _resume_run_going(run, instance, _park_now()) and not _resume_silent(_ParkFiles(store), path, claim, _park_now())
        return False  # the instance has never heard of that run: it cannot be executing
    t = _parse_iso(claim.get("claimed_at"))
    return t is not None and (_park_now() - t).total_seconds() < _PARK_CLAIM_LEASE_S


def _park_live_claim(store: "_ApprovalStore", ckpt_id: str, count: int, instance) -> Optional[Dict[str, Any]]:
    """The live claim on a checkpoint at `count` / `count + 1` resume attempts, if any."""
    for k in (count, count + 1):
        if k < 1:
            continue
        p = _park_claim_path(store, ckpt_id, k)
        if store.exists(p):
            try:
                cl = json.loads(store.read_text(p))
            except (OSError, ValueError):
                cl = {"run_id": None, "claimed_at": _park_now().isoformat()}
            if _park_claim_live(cl, instance, store, p):
                return cl
    return None


def _park_archive(store: "_ApprovalStore", ck: Dict[str, Any], outcome: str, by_run: Optional[str]) -> None:
    """Retire a checkpoint: write it under `archive/` (audit) FIRST, then remove it and its claims, so a crash in between leaves
    the archive copy that the sensor treats as 'already done'."""
    store.write_atomic(store.path("archive", f"{ck['id']}.json"),
                       json.dumps({**ck, "outcome": outcome, "completed_at": _park_now().isoformat(), "completed_by_run": by_run}, indent=2))
    store.remove(store.path(f"{ck['id']}.json"))
    for name in store.list_names():
        if name.startswith(f"{ck['id']}.claim."):
            store.remove(store.path(name))


def _resume_archive(state: Dict[str, Any], context, outcome: str) -> None:
    rs = state.get("__resume__")
    if not rs:
        return
    store = _ApprovalStore(rs["checkpoint_dir"])
    ck = rs["checkpoint"]
    _resume_beat_stop(_park_claim_path(store, ck["id"], int(rs["count"])))
    _park_archive(store, {**ck, "resume_count": rs["count"]}, outcome, by_run=getattr(context, "run_id", None))
    state.pop("__resume__", None)
    context.log.info(f"[park] checkpoint {ck['id']} archived ({outcome})")


def _resume_still_mine(state: Dict[str, Any], context) -> None:
    """Before each step of a resumed run: another run may have taken over while this one gave no sign of life (a computer that slept)."""
    rs = state.get("__resume__")
    if not rs:
        return
    store, run_id = _ApprovalStore(rs["checkpoint_dir"]), getattr(context, "run_id", None) or "local"
    newer = _ParkFiles(store).get(_park_claim_path(store, rs["checkpoint_id"], int(rs["count"]) + 1))
    if newer and newer.get("run_id") != run_id:
        raise RuntimeError(f"resume: run {newer.get('run_id')} took over checkpoint {rs['checkpoint_id']!r} while this one gave no sign of life; "
                           "stopping here so nothing is done twice")
    _resume_beat(_ParkFiles(store), _park_claim_path(store, rs["checkpoint_id"], int(rs["count"])), run_id, getattr(context, "instance", None))


def _resume_save_progress(state: Dict[str, Any], context) -> None:
    """After each step of a resumed run: keep its result in the checkpoint, so that the next attempt doesn't do it again if this run dies."""
    rs = state.get("__resume__")
    if not rs or state.get("__parked__"):
        return
    store = _ApprovalStore(rs["checkpoint_dir"])
    path = store.path(f"{rs['checkpoint_id']}.json")
    try:
        ck = json.loads(store.read_text(path))
        if ck.get("last_resume_run_id") != (getattr(context, "run_id", None) or "local"):
            return
        new = {k: _to_jsonable(v, f"state[{k!r}]") for k, v in state.items()
               if k == "__policy_usage__" or (not str(k).startswith("__") and k not in ck["state"])}
        ck["state"].update(new)
        ck["passed"] = bool(ck.get("passed")) or rs["step"] in new  # the decision was read: it need not still be valid for a retry
        store.write_atomic(path, json.dumps(ck, indent=2))
    except (_NotCheckpointable, OSError, ValueError, KeyError) as exc:
        context.log.warning(f"[park] this step's result can't be kept for a retry ({exc}); if this run dies, the step is done again")


def _resume_tag(context) -> Optional[str]:
    try:
        return (context.run.tags or {}).get(_PARK_TAG_CHECKPOINT)
    except Exception:
        return None


def _load_resumed_state(context, *, dirs: List[str], ckpt_id: str, base_state: Dict[str, Any], partition_key: Optional[str],
                        pipeline_version: str, steps: Optional[List[Dict[str, Any]]] = None, personas: Any = None,
                        policy: Any = None) -> Dict[str, Any]:
    """The state of a resumed run: claim the checkpoint (exactly one run may resume it), load it, and rebuild what the config provides."""
    run_id = getattr(context, "run_id", None) or "local"
    found: Optional["_ApprovalStore"] = None
    for d in dirs:
        st = _ApprovalStore(d)
        if st.exists(st.path(f"{ckpt_id}.json")):
            found = st
            break
    if found is None:
        raise RuntimeError(f"resume: checkpoint {ckpt_id!r} not found in {dirs} (already completed, superseded or deleted?)")
    store = found
    ck = json.loads(store.read_text(store.path(f"{ckpt_id}.json")))
    if ck.get("version") != _PARK_VERSION:
        raise RuntimeError(f"resume: checkpoint {ckpt_id!r} has version {ck.get('version')!r}; this component reads version {_PARK_VERSION}")
    if ck.get("partition_key") != partition_key:
        raise RuntimeError(f"resume: checkpoint {ckpt_id!r} is for partition {ck.get('partition_key')!r}, but this run is for {partition_key!r}")
    # Config changed while parked: judged on the steps that still have to run ONLY, BEFORE the claim (a refusal consumes no attempt).
    drift = _park_config_drift(ck, steps, personas, policy, (ck.get("state") or {}).get("__experiment__")) if steps is not None else None
    if drift:
        gate = next((x for x in steps if isinstance(x, dict) and x.get("id") == ck.get("step")), None)
        mode = (gate or {}).get("on_config_change", "fail")
        msg = _park_drift_message(ck, drift, str(ck.get("step")))
        if mode != "continue":
            try:  # a new run_key for the sensor once the config is reverted (the refused run's key is spent)
                store.write_atomic(store.path(f"{ckpt_id}.json"), json.dumps({**ck, "config_blocks": int(ck.get("config_blocks", 0)) + 1}, indent=2))
            except Exception:
                pass
            raise RuntimeError(f"resume refused (on_config_change: fail): {msg}")
        context.log.warning(f"[park] on_config_change: continue -- {msg} Continuing with the NEW configuration.")
    n = int(ck.get("resume_count", 0))
    instance = getattr(context, "instance", None)
    # The attempt that is already counted may be a run that is going right now: it raised the count after claiming, before this one read it.
    counted = _park_claim_path(store, ckpt_id, n)
    if n >= 1 and store.exists(counted):
        held = _ParkFiles(store).get(counted) or {"run_id": None, "claimed_at": _park_now().isoformat()}  # can't be read right now: not free
        if held.get("run_id") != run_id and _park_claim_live(held, instance, store, counted):
            raise RuntimeError(f"resume: checkpoint {ckpt_id!r} is already being resumed by run {held.get('run_id')}")
    k = n + 1
    while True:
        if k > int(ck.get("max_resumes", 3)):
            raise RuntimeError(f"resume: checkpoint {ckpt_id!r} already used its {ck.get('max_resumes')} resume attempts (max_resumes)")
        cp = _park_claim_path(store, ckpt_id, k)
        if store.create_exclusive(cp, json.dumps({"run_id": run_id, "claimed_at": _park_now().isoformat(), "beats": True})):
            break
        try:
            other = json.loads(store.read_text(cp))
        except (OSError, ValueError):
            other = {"run_id": None, "claimed_at": _park_now().isoformat()}  # being written right now: that is a live claim
        if _park_claim_live(other, instance, store, cp):
            raise RuntimeError(f"resume: checkpoint {ckpt_id!r} is already being resumed by run {(other or {}).get('run_id')}")
        k += 1  # that attempt's run is dead (it failed or was killed): this one is the next attempt
    # Between reading the checkpoint and claiming it, another run may have finished (the checkpoint and its claims are gone, so the claim
    # was free again) or died after saving more progress. Only what is there now, with the claim held, counts.
    now_there = _ParkFiles(store).get(store.path(f"{ckpt_id}.json"))
    if now_there is None or any(now_there.get(x) != ck.get(x) for x in ("run_id", "created_at")):
        store.remove(cp)
        raise RuntimeError(f"resume: checkpoint {ckpt_id!r} was finished or replaced by another run while this one was starting")
    ck = now_there
    ck["resume_count"] = k
    ck["last_resume_run_id"] = run_id
    for x in ("stalled_at", "stalled_reason"):
        ck.pop(x, None)
    asked = _ApprovalStore(ck["approval_dir"])  # the approve step removes the request once it is answered: keep it, to ask again
    request = _ParkFiles(asked).get(asked.path("pending", f"{ck['key']}.json"))
    if request and request.get("fingerprint") == ck["fingerprint"]:
        ck["request"] = request
        if ck.get("passed"):  # the approve step doesn't run a second time
            asked.remove(asked.path("pending", f"{ck['key']}.json"))
    store.write_atomic(store.path(f"{ckpt_id}.json"), json.dumps(ck, indent=2))
    state = {**base_state, **ck["state"]}
    usage = state.setdefault("__policy_usage__", {})
    # Per-run caps (calls/tokens/cost) are CUMULATIVE across the parked pipeline's runs: one logical execution, one cap. The wall
    # clock restarts (time spent parked is not compute), the new run owns its ledger entries (keyed by its own run id, today's day).
    usage.update(started_at=time.time(), run_id=run_id, ledger_slots={})
    state["__spend__"] = {}
    state.pop("__backups__", None)
    state["__t0__"] = time.time()
    state.pop("__parked__", None)
    state["__resume__"] = {"step": ck["step"], "checkpoint_id": ckpt_id, "checkpoint_dir": store.display, "expires_at": ck.get("expires_at"),
                           "count": k, "of_run": ck.get("run_id"), "checkpoint": {x: ck[x] for x in ck if x != "state"}}
    if drift is None and ck.get("pipeline_version") != pipeline_version:  # legacy checkpoint: no per-step versions to compare
        context.log.warning(f"[park] the pipeline's configuration changed since it was parked ({ck.get('pipeline_version')} -> {pipeline_version}); "
                            "the remaining steps run with the NEW configuration")
    elif drift == [] and ck.get("pipeline_version") != pipeline_version:
        context.log.info("[park] the configuration changed since it was parked, but not for any step that still has to run; resuming")
    _resume_beat(_ParkFiles(store), _park_claim_path(store, ckpt_id, k), run_id, instance)
    context.log.info(f"[park] resuming checkpoint {ckpt_id} (attempt {k}/{ck.get('max_resumes')}, parked by run {ck.get('run_id')}); "
                     f"steps already done: {[x for x in ck['state'] if not str(x).startswith('__') and x != 'source']}")
    return state


def _validate_park_steps(steps: List[Dict[str, Any]]) -> None:
    """Load-time guards for `approve: {mode: park}`: a pipeline that cannot be checkpointed and resumed is rejected here, naming the step,
    instead of failing (or worse, silently skipping the gate) at 3am."""
    def nested_park(node: Any) -> bool:
        if isinstance(node, dict):
            if node.get("op") == "approve" and node.get("mode") == "park":
                return True
            return any(nested_park(v) for v in node.values())
        if isinstance(node, list):
            return any(nested_park(v) for v in node)
        return False
    # A step before a park gate whose output isn't JSON-safe used to be rejected here by name (invoke_component
    # specifically) -- no longer needed: invoke_component's own `items` is coerced JSON-safe at the source
    # (_json_safe_record, in _do_invoke_component), so any step type may now precede a park gate.
    for st in steps:
        if not isinstance(st, dict):
            continue
        if st.get("op") != "approve" and nested_park(st):
            raise ValueError(f"step {st.get('id')!r} (op {st.get('op')!r}) contains an approve with mode: park; a gate inside a sub_pipeline/map "
                             "cannot be checkpointed and resumed. Put the park gate in the top-level steps (mode: wait works nested).")


# ── resume sensor ────────────────────────────────────────────────────────────

def _parked_run(instance, ck: Dict[str, Any]) -> "tuple[Dict[str, str], List[str]]":
    """What the run that continues takes over from the one that stopped at the gate: its tags (which chat message it answers, its size),
    and the assets it was going to make after this pipeline (the reply, a table, an email), which it could not without the answer."""
    try:
        run = instance.get_run_by_id(ck["run_id"]) if ck.get("run_id") else None
        if run is None:
            return {}, []
        tags = {k: v for k, v in (run.tags or {}).items()
                if k in _RUN_TAGS_KEPT or not k.startswith(("dagster/", ".dagster/", "dagster-cloud/", "dagster_cloud/", "agentic/"))}
        of = {t: {e.dagster_event.asset_key.to_user_string() for e in instance.all_logs(run.run_id, of_type=t) if e.dagster_event and e.dagster_event.asset_key}
              for t in (dg.DagsterEventType.ASSET_MATERIALIZATION_PLANNED, dg.DagsterEventType.ASSET_MATERIALIZATION)}
        planned, made = of.values()
        return tags, sorted(planned - made)
    except Exception:  # noqa: BLE001 -- a run that was deleted: continue without
        return {}, []


class _AndAfter(dg.AssetSelection):
    """This pipeline's assets and what reads them. Only what has the same partitions and can run by itself: anything else in one job
    would keep the whole project from loading."""

    def __init__(self, keys: List[str]):
        object.__setattr__(self, "keys", tuple(keys))

    def resolve_inner(self, asset_graph, allow_missing):
        own = {k for k in (dg.AssetKey([key]) for key in self.keys) if asset_graph.has(k)}
        if not own:
            return own
        parts = [asset_graph.get(k).partitions_def for k in own]
        found = own | {k for k in dg.AssetSelection.assets(*own).downstream().resolve(asset_graph)
                       if asset_graph.get(k).is_materializable and asset_graph.get(k).partitions_def in parts}
        while True:
            whole = {k for k in found if k in own or all(o in found for o in asset_graph.get(k).execution_set_asset_keys)}
            if whole == found:
                return found
            found = whole

    def to_serializable_asset_selection(self, asset_graph):
        return dg.AssetSelection.assets(*self.resolve(asset_graph))

    def __str__(self):
        return " or ".join(f'key:"{k}"' for k in self.keys)


def _park_scan(dirs: List[str], prefix: str, instance, *, partitions_def=None, steps: Optional[List[Dict[str, Any]]] = None,
               personas: Any = None, policy: Any = None) -> "tuple[List[Dict[str, Any]], List[str]]":
    """What the sensor should request: ([{checkpoint, reason, run_key, tags, partition_key, asset_selection}], [skip notes]).
    The decision is `_approval_token_state` -- the same function the approve op uses -- on the checkpoint's own fingerprint,
    reuse and max_age_hours; an expired park (no honourable decision by `expires_at`) requests the resume that applies on_timeout."""
    reqs: List[Dict[str, Any]] = []
    notes: List[str] = []
    now = _park_now()
    for d in dirs:
        cs = _ApprovalStore(d)
        for name in cs.list_names():
            if not name.endswith(".json"):
                continue
            try:
                ck = json.loads(cs.read_text(cs.path(name)))
            except (OSError, ValueError):
                notes.append(f"{name}: unreadable checkpoint")
                continue
            if ck.get("prefix") != prefix or not ck.get("id"):
                continue
            cid = ck["id"]
            if cs.exists(cs.path("archive", f"{cid}.json")):
                continue  # finished (the run archived it; only the cleanup was interrupted)
            n = int(ck.get("resume_count", 0))
            if _park_live_claim(cs, cid, n, instance) is not None:
                notes.append(f"{cid}: a resume run is in flight")
                continue
            drift = _park_config_drift(ck, steps, personas, policy, (ck.get("state") or {}).get("__experiment__")) if steps is not None else None
            if drift:
                gate = next((x for x in steps if isinstance(x, dict) and x.get("id") == ck.get("step")), None)
                if (gate or {}).get("on_config_change", "fail") != "continue":
                    notes.append(f"{cid}: not resumed -- {_park_drift_message(ck, drift, str(ck.get('step')))}")
                    continue
            ast = _ApprovalStore(ck["approval_dir"])
            token_path = ast.path(f"{ck['key']}.json")
            tok = _read_approval_token(ast, token_path)
            tstate, why = _approval_token_state(tok, ck["fingerprint"], ck.get("reuse", "until_changed"), ck.get("max_age_hours"),
                                                ast.modified(token_path) if tok else None, now=now)
            approved_at = _parse_iso(tok.get("approved_at")) if tstate == "valid" else None

            def stalled(why: str) -> None:
                """Out of attempts: say so in the checkpoint, where a review screen can ask the person again."""
                notes.append(f"{cid}: {why}; see what went wrong, then approve it again to retry")
                if since is None or (approved_at is not None and approved_at > since):
                    cs.write_atomic(cs.path(name), json.dumps({**ck, "stalled_at": now.isoformat(), "stalled_reason": why}, indent=2))
                    pending = ast.path("pending", f"{ck['key']}.json")
                    if ck.get("request") and not ast.exists(pending):
                        ast.write_atomic(pending, json.dumps({**ck["request"], "requested_at": now.isoformat()}, indent=2))

            since = _parse_iso(ck.get("stalled_at"))
            if ck.get("passed") and since is not None and approved_at is not None and approved_at > since and not tok.get("approved"):
                _park_archive(cs, ck, "rejected", by_run=None)  # asked again whether to retry, and the answer was no
                ast.remove(ast.path("pending", f"{ck['key']}.json"))
                notes.append(f"{cid}: not retried, somebody said no")
                continue

            if n >= int(ck.get("max_resumes", 3)):
                if since is None or approved_at is None or approved_at <= since:
                    stalled(f"exhausted its {ck.get('max_resumes')} resume attempts")
                    continue
                each = int(ck.get("max_resumes_each") or ck.get("max_resumes", 3))
                ck = {k: v for k, v in ck.items() if k not in ("stalled_at", "stalled_reason")} | {"max_resumes_each": each, "max_resumes": n + each}
                cs.write_atomic(cs.path(name), json.dumps(ck, indent=2))
            reason = None
            if tstate == "valid" or ck.get("passed"):
                reason = "decision"
            else:
                exp = _parse_iso(ck.get("expires_at"))
                if exp is not None and now >= exp and ck.get("on_timeout") in ("approve", "reject", "fail"):
                    reason = "timeout"
                else:
                    notes.append(f"{cid}: waiting ({why or 'no token yet'})")
                    continue
            pk = ck.get("partition_key")
            if pk is not None and partitions_def is not None:
                try:
                    if not partitions_def.has_partition_key(pk, dynamic_partitions_store=instance):
                        notes.append(f"{cid}: partition {pk!r} no longer exists")
                        continue
                except Exception:
                    pass
            run_key = f"{cid}:{ck['fingerprint']}:{n}" + (f":c{ck['config_blocks']}" if ck.get("config_blocks") else "")
            on_its_way, gone, recent, lost = _resume_runs(instance, {_PARK_TAG_CHECKPOINT: cid}, run_key, approved_at, now)
            if on_its_way:
                notes.append(f"{cid}: a resume run is starting")
                continue
            _resume_close(instance, lost)
            if recent >= int(ck.get("max_resumes_each") or ck.get("max_resumes", 3)):
                stalled(f"{recent} resume runs ended before they could continue")
                continue
            kept, left = _parked_run(instance, ck)
            reqs.append({
                "checkpoint": ck, "reason": reason, "partition_key": pk, "run_key": run_key + (f":r{gone}" if gone else ""), "left": left,
                "tags": {**kept, _PARK_TAG_CHECKPOINT: cid, _PARK_TAG_OF_RUN: str(ck.get("run_id")), _PARK_TAG_REASON: reason},
                "selected_outputs": ck.get("selected_outputs"),
            })
    return reqs, notes


# ── `when:` guard + per-step policy narrowing ────────────────────────────────

def _when_ok(when: Dict[str, Any], state: Dict[str, Any]) -> "tuple[bool, str]":
    """Evaluate a step's `when:` guard. {source: <step id>, field: <result key, default: its text>, <predicate>, not: bool}
    predicates: equals | contains | regex | in: [..] | gt | gte | lt | lte | truthy | falsy. Returns (run?, why)."""
    if not isinstance(when, dict) or "source" not in when:
        raise ValueError("`when:` needs `source: <step id>` plus one predicate (equals/contains/regex/in/gt/gte/lt/lte/truthy/falsy)")
    sid = when["source"]
    if sid not in state:
        raise ValueError(f"when.source {sid!r} is not a prior step; known: {[k for k in state if not str(k).startswith('__')]}")
    entry = state[sid]
    field = when.get("field")
    val = (entry.get(field) if isinstance(entry, dict) else None) if field else (entry.get("text", "") if isinstance(entry, dict) else entry)
    sval = "" if val is None else str(val)
    if "equals" in when:
        hit = sval.strip().lower() == str(when["equals"]).strip().lower()
    elif "in" in when:
        hit = sval.strip().lower() in [str(x).strip().lower() for x in when["in"]]
    elif "contains" in when:
        hit = str(when["contains"]).lower() in sval.lower()
    elif "regex" in when:
        hit = re.search(when["regex"], sval, re.I) is not None
    elif "truthy" in when:
        hit = bool(val) is bool(when["truthy"])
    elif "falsy" in when:
        hit = (not val) is bool(when["falsy"])
    elif any(k in when for k in ("gt", "gte", "lt", "lte")):
        try:
            x = float(val)
        except (TypeError, ValueError):
            hit = False
        else:
            hit = all([("gt" not in when or x > float(when["gt"])), ("gte" not in when or x >= float(when["gte"])),
                       ("lt" not in when or x < float(when["lt"])), ("lte" not in when or x <= float(when["lte"]))])
    else:
        raise ValueError("`when:` needs a predicate: equals, in, contains, regex, truthy, falsy, gt/gte/lt/lte")
    if when.get("not"):
        hit = not hit
    return hit, f"when {sid}{('.' + field) if field else ''} -> {sval[:80]!r}"


# ── claude_code: the person's own Claude Code does the step ───────────

_CLAUDE_KEYS = ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN")
# What a session leaves in the environment of the programs it starts; a new one must not think it is inside it.
_CLAUDE_SESSION_ENV = ("CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CLAUDE_CODE_SSE_PORT", "CLAUDE_CODE_SESSION_ID", "CLAUDE_CODE_CHILD_SESSION")


def _find_claude(command: Optional[str]) -> str:
    """Claude Code's program. A worker started by a desktop app or a service often lacks the folder it installs itself in."""
    import shutil

    found = shutil.which(command or "claude")
    if found:
        return found
    if not command:
        home = os.path.expanduser("~")
        for folder in ((".local", "bin"), (".claude", "local"), (".npm-global", "bin"), (".bun", "bin")):
            for name in ("claude", "claude.exe", "claude.cmd"):
                path = os.path.join(home, *folder, name)
                if os.path.isfile(path):
                    return path
    raise RuntimeError(
        f"claude_code: {command or 'claude'!r} was not found on this machine. Install Claude Code (https://claude.com/claude-code) "
        "where this pipeline runs and sign in with `claude auth login`, or set `claude_command` to its full path."
    )


def _claude_code_servers(step: dict, context, op: str = "claude_code") -> Dict[str, Dict[str, Any]]:
    """The step's own `mcp_servers`, as Claude Code's --mcp-config wants them. The opencode step reads its own from here too."""
    out: Dict[str, Dict[str, Any]] = {}
    desk = step.get("_pull_requests")
    if desk:
        out[desk.name] = {"type": "http", "url": desk.url, "headers": {}}
    for entry in step.get("mcp_servers") or []:
        cfg = _resolve_mcp_server_cfg(entry, context, where=f"{op}:{step.get('id', '?')}")
        name = re.sub(r"[^A-Za-z0-9_-]", "_", str(cfg.get("name") or entry.get("server_resource_key")))
        if name in out:
            raise ValueError(f"{op}: two tool servers are called {name!r}. Give each its own name.")
        kind = cfg.get("type") or "stdio"
        if kind == "stdio":
            command = cfg.get("command")
            if not command or isinstance(command, str):
                raise ValueError(f"{op}: tool server {name!r} needs `command` as a list, such as [npx, -y, some-server].")
            out[name] = {"type": "stdio", "command": command[0], "args": [str(a) for a in command[1:]],
                         "env": {str(k): str(v) for k, v in (cfg.get("env") or {}).items()}}
            continue
        url = cfg.get("url")
        if not url:
            raise ValueError(f"{op}: tool server {name!r} needs a `url`.")
        _pol_url(url)
        headers = _resolve_mcp_headers(cfg, name)
        if cfg.get("bearer_env"):
            headers["Authorization"] = f"Bearer {_require_env(cfg['bearer_env'])}"
        sse = kind == "sse" or (kind == "fastmcp" and url.split("?", 1)[0].rstrip("/").endswith("/sse"))
        out[name] = {"type": "sse" if sse else "http", "url": url, "headers": headers}
    return out


def _claude_code_command(step: dict, claude: str, allowed: List[str], denied: List[str], own: Tuple[str, ...] = ()) -> List[str]:
    """The command line. Only the tools in `allowed` exist for it: some built-in ones (such as the one that starts and deletes
    scheduled tasks) never ask for permission, so leaving them out of --allowedTools would not be enough."""
    built_in = []
    for rule in allowed:
        name = rule.split("(", 1)[0].strip()
        if name and not name.startswith("mcp__") and name not in built_in:
            built_in.append(name)
    servers = {r[len("mcp__"):].split("__", 1)[0] for r in allowed if r.startswith("mcp__")}
    uses_connectors = bool(servers - set(own))
    if servers:
        built_in.append("ToolSearch")  # their tools are looked up through it
    cmd = [claude, "-p", "--output-format", "stream-json", "--verbose",
           "--setting-sources", "project" if step.get("use_project_settings") else "", "--tools", ",".join(built_in)]
    if allowed:
        cmd += ["--allowedTools", ",".join(allowed)]
    if denied:
        cmd += ["--disallowedTools", ",".join(denied)]
    if not uses_connectors:  # else every tool of every connector is described to it on each call, which can fill a small model on its own
        cmd.append("--strict-mcp-config")
    for flag, key in (("--model", "model"), ("--effort", "effort"), ("--max-turns", "max_turns"), ("--max-budget-usd", "max_budget_usd")):
        if step.get(key):
            cmd += [flag, str(step[key])]
    return cmd


def _connector_problem(servers: List[Any], allowed: List[str], own: Tuple[str, ...] = ()) -> Optional[str]:
    """Which connector it needs but doesn't have, from what Claude Code reports when it starts."""
    slug = lambda name: re.sub(r"[^A-Za-z0-9_-]", "_", str(name))
    ready = {slug(m.get("name")) for m in servers if isinstance(m, dict) and m.get("status") == "connected"}
    needed = {r[len("mcp__"):].split("__", 1)[0] for r in allowed if r.startswith("mcp__")}
    missing = sorted(n for n in needed if n not in ready and not any(c in n for c in "*?["))
    if not missing:
        return None
    if set(missing) & set(own):
        return (f"claude_code: no connection to the tool server(s) {', '.join(n for n in missing if n in own)}. Check the address or command, "
                "and that its sign-in still works.")
    names = ", ".join(n[len("claude_ai_"):].replace("_", " ") if n.startswith("claude_ai_") else n for n in missing)
    return (f"claude_code: not connected: {names}. Connect it in Claude (Settings, Connectors) with the account this machine is signed in to; "
            "`claude mcp list` shows what it has. Connectors are not available with an API key or a token.")


# ── a GitHub repository for claude_code, opencode, codex and vibe ───────

# What a program needs to start and to find its own sign-in. Everything else is a choice, once `env_vars` is set.
_AGENT_ENV = {
    *_SAFE_SUBPROCESS_ENV, "USERPROFILE", "USERNAME", "HOMEDRIVE", "HOMEPATH", "APPDATA", "LOCALAPPDATA", "PROGRAMDATA", "PROGRAMFILES", "PROGRAMFILES(X86)",
    "PROGRAMW6432", "SYSTEMDRIVE", "WINDIR", "OS", "PROCESSOR_ARCHITECTURE", "NUMBER_OF_PROCESSORS", "PSMODULEPATH", "LC_CTYPE", "LANGUAGE", "TZ",
    "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME", "XDG_STATE_HOME", "XDG_RUNTIME_DIR", "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "ALL_PROXY",
    "SSL_CERT_FILE", "SSL_CERT_DIR", "REQUESTS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS", "CLAUDE_CONFIG_DIR", "CLAUDE_CODE_GIT_BASH_PATH", "CODEX_HOME", "VIBE_HOME", "HERMES_HOME",
}


def _agent_env(step: dict) -> Dict[str, str]:
    """The variables an agent's program starts with: all of the run's, or only the ones in `env_vars` and what any program needs."""
    env, names = _mcp_subprocess_env(), step.get("env_vars")
    if names is None:
        return env
    policy = _pol()
    for name in names if policy is not None else []:
        policy.check_env(name)
    missing = [n for n in names if not os.environ.get(n)]
    if missing:
        raise ValueError(f"{step['op']}: {', '.join(missing)} {'is' if len(missing) == 1 else 'are'} in `env_vars` and not set. Save the value, or take the name off the list.")
    return {k: v for k, v in env.items() if k.upper() in _AGENT_ENV or k in names}


def _shell_for(command: str) -> List[str]:
    """How to run a command the way people write it: with bash, also on Windows when Git is there."""
    import shutil

    if os.name != "nt":
        return [shutil.which("bash") or "/bin/sh", "-e", "-c", command]
    git = shutil.which("git")  # its own bash: the one on the PATH may be the one of WSL
    from pathlib import Path
    above = [str(p) for p in Path(git).resolve().parents] if git else []  # it is in cmd, bin or mingw64/bin
    places = [os.environ.get("CLAUDE_CODE_GIT_BASH_PATH"), *(os.path.join(p, "bin", "bash.exe") for p in above),
              *(os.path.join(os.environ[v], *rest, "bin", "bash.exe") for v, rest in (("ProgramFiles", ["Git"]), ("LOCALAPPDATA", ["Programs", "Git"])) if os.environ.get(v))]
    bash = next((p for p in places if p and os.path.isfile(p)), None)
    if not bash:
        raise RuntimeError("`setup_command` is run with bash, and Git for Windows, which has it, was not found on this machine.")
    return [bash, "-e", "-c", command]


_NO_WALL = re.compile(r"sandbox couldn't start|apply-seccomp:|^(?:Exit code \d+\s+)?bwrap: |sandbox required but unavailable|Sandbox is required", re.I | re.M)


def _no_wall(said: str) -> None:
    """Stops the step when this machine can't keep commands to `allowed_domains`: then none of them ran."""
    if _NO_WALL.search(said):
        raise RuntimeError(
            "claude_code: this machine can't keep the agent's commands to `allowed_domains`, so none of them ran. On Linux that takes bubblewrap and "
            "socat, and permission to make user namespaces, which Ubuntu and most containers withhold: "
            "https://code.claude.com/docs/en/sandbox-troubleshooting. Set that up, limit websites with the network rules of your cluster instead "
            f"and leave out `allowed_domains`, or give it no Bash. It said: {said.strip()[:300]}")


def _prepare(step: dict, folder: str, context) -> None:
    """Runs `setup_command` in the folder the agent is about to work in."""
    import subprocess
    import tempfile

    command = (step.get("setup_command") or "").strip()
    if not command:
        return
    label, limit, t0 = f"{step['op']}:{step.get('id', '?')}", float(step.get("timeout_seconds") or 1800), time.time()
    context.log.info(f"[{label}] getting ready: {command.splitlines()[0][:120]}")
    with tempfile.TemporaryFile() as said:  # not a pipe: something it leaves running would keep that open
        try:
            code = subprocess.run(_shell_for(command), cwd=folder, env=_agent_env(step), stdin=subprocess.DEVNULL, stdout=said, stderr=subprocess.STDOUT, timeout=limit,
                                  creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)).returncode
        except subprocess.TimeoutExpired:
            raise RuntimeError(f"{step['op']}: `setup_command` wasn't done after {limit:g} seconds (`timeout_seconds`), so the agent wasn't started.") from None
        said.seek(0)
        text = said.read().decode("utf-8", "replace").strip()
    if code:
        for name in step.get("env_vars") or []:
            text = text.replace(os.environ.get(name) or "\0", "…")
        raise RuntimeError(f"{step['op']}: `setup_command` didn't work (it ended with {code}), so the agent wasn't started. {text[-800:]}")
    if step.get("_made_ready"):
        step["_made_ready"]()
    context.log.info(f"[{label}] ready after {time.time() - t0:.0f} s")


def _claude_code_limits(step: dict, allowed: List[str]) -> Tuple[List[str], Optional[Dict[str, Any]]]:
    """`allowed_domains` in Claude Code's own terms: what WebFetch may open, and what the commands it runs can reach."""
    domains = step.get("allowed_domains")
    if domains is None:
        return allowed, None
    domains = [re.sub(r"^https?://|[/:].*$", "", str(d).strip()).lower() for d in domains]
    wrong = [str(d) for d, clean in zip(step["allowed_domains"], domains) if not re.fullmatch(r"(\*\.)?[a-z0-9-]+(\.[a-z0-9-]+)*", clean)]
    if wrong:
        raise ValueError(f"claude_code: `allowed_domains` takes names like example.com or *.example.com, and not {wrong}.")
    kept = [t for t in allowed if t != "WebFetch"]
    if "WebFetch" in allowed:
        kept += [f"WebFetch(domain:{d})" for d in domains]
    if not any(t.split("(", 1)[0] == "Bash" for t in allowed):
        return kept, None
    if os.name == "nt":
        raise ValueError("claude_code: on Windows nothing can keep the commands it runs to `allowed_domains`. Run this pipeline on Linux or a Mac, take the commands away, or take the list away.")
    write = [p for p in (step.get("_origin"), *(os.path.expanduser(p) for p in ("~/.cache", "~/.npm"))) if p and os.path.isdir(p)]
    # Without these, a command that is stopped is simply run again without the limits, or the limits are silently left out where they can't be set up.
    return kept, {"sandbox": {"enabled": True, "failIfUnavailable": True, "allowUnsandboxedCommands": False,
                              "network": {"allowedDomains": domains, "strictAllowlist": True}, "filesystem": {"allowWrite": write}}}


class _GitHubCopy:
    """A fresh copy of a repository for one step. The step's `origin` is a second copy on this machine, so it can commit and push
    without ever having the token. What it committed goes to GitHub at the end, and only when the step worked."""

    def __init__(self, step: dict, context):
        import shutil
        import tempfile
        from urllib.parse import urlsplit

        self.op, self.context, self.label = step["op"], context, f"{step['op']}:{step.get('id', '?')}"
        if step.get("working_directory"):
            raise ValueError(f"{self.op}: set `repository` or `working_directory`, not both.")
        key, var = step.get("github_resource_key"), step.get("github_token_env_var")
        if key and var:
            raise ValueError(f"{self.op}: set `github_resource_key` or `github_token_env_var`, not both.")
        connection = getattr(context.resources, key) if key else None
        token = _require_env(var, "the GitHub repository") if var else getattr(connection, "token", None)
        if key and not token:
            raise ValueError(f"{self.op}: the GitHub connection {key!r} has no token, and git needs one.")
        api = urlsplit(str(getattr(connection, "api_base_url", None) or "https://api.github.com"))
        self.site = "https://github.com" if api.netloc == "api.github.com" else f"{api.scheme}://{api.netloc}"
        repo = step["repository"].strip()
        repo = re.sub(r"\.git$|/$", "", repo[len(self.site) + 1:] if repo.startswith(self.site + "/") else re.sub(r"^(https?://)?github\.com/", "", repo))
        if not re.fullmatch(r"[\w.-]+/[\w.-]+", repo):
            raise ValueError(f"{self.op}: `repository` is owner/name; got {step['repository']!r}.")
        self.repo, self.url = repo, self._address(repo)
        _pol_url(self.url)
        self.git = shutil.which("git")
        if not self.git:
            raise RuntimeError(f"{self.op}: git was not found on this machine, and `repository` needs it.")
        # Never a window or a question: nobody is there to answer. Without a token, git's own sign-in on this machine is used.
        self.plain = {**os.environ, "GIT_TERMINAL_PROMPT": "0", "GCM_INTERACTIVE": "never"}
        self.signed_in = dict(self.plain)
        if token:  # by the environment, so that it is in no file and on no command line
            basic = base64.b64encode(f"x-access-token:{token}".encode("utf-8")).decode("ascii")
            self.signed_in.update({"GIT_CONFIG_COUNT": "2", "GIT_CONFIG_KEY_0": f"http.{self.site}/.extraheader", "GIT_CONFIG_VALUE_0": f"Authorization: Basic {basic}",
                             "GIT_CONFIG_KEY_1": "credential.helper", "GIT_CONFIG_VALUE_1": ""})
        self.token = bool(token)
        self.may, self.pull, self.api = step.get("repository_pull_requests"), None, str(getattr(connection, "api_base_url", None) or "https://api.github.com").rstrip("/")
        if self.may:
            if not token:
                raise ValueError(f"{self.op}: `repository_pull_requests` needs `github_resource_key` or `github_token_env_var`: git's own sign-in on this machine can't open pull requests.")
            _pol_url(self.api)
            self._api_headers = {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "dagster-agentic-pipeline"}
        self.saved: Dict[str, str] = {}  # what is on GitHub already, from while the step was working
        self._temp = tempfile.TemporaryDirectory(prefix="agent_repo_", ignore_cleanup_errors=True)
        try:
            self._get(step.get("repository_branch"))
        except BaseException:
            self._temp.cleanup()
            raise

    def _address(self, repo: str) -> str:
        return f"{self.site}/{repo}.git"

    def _run(self, *args: str, cwd: Optional[str] = None, check: bool = True, online: bool = False):
        """`online` only in folders the step can't have touched: what is set up in a repository can start programs, and they'd see the token."""
        import subprocess

        done = subprocess.run([self.git, "-c", f"core.hooksPath={os.path.join(self._temp.name, 'no-hooks')}", "-c", "core.fsmonitor=false", *args],
                              cwd=cwd or self._temp.name, env=self.signed_in if online else self.plain, capture_output=True, text=True, encoding="utf-8",
                              errors="replace", stdin=subprocess.DEVNULL, timeout=900, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        if check and done.returncode:
            raise RuntimeError(f"{self.op}: git {args[0]} didn't work for {self.repo}. {done.stderr.strip()[-500:]}")
        return done

    def _heads(self) -> Dict[str, str]:
        rows = self._run("for-each-ref", "--format=%(refname:short) %(objectname)", "refs/heads", cwd=self.hub).stdout.split("\n")
        return dict(r.rsplit(" ", 1) for r in rows if r.strip())

    def _get(self, branch: Optional[str]) -> None:
        self.hub, self.folder = os.path.join(self._temp.name, "origin.git"), os.path.join(self._temp.name, self.repo.split("/")[1])
        got = self._run("clone", "--quiet", "--bare", self.url, self.hub, check=False, online=True)
        if got.returncode:
            how = "the token may read and change its contents" if self.token else "it is public, or give a GitHub connection or token"
            raise RuntimeError(f"{self.op}: {self.repo} couldn't be opened on GitHub. Check the name, and that {how}. {got.stderr.strip()[-300:]}")
        self.before = self._heads()
        self._run("clone", "--quiet", self.hub, self.folder)
        # Its own origin is this machine's copy; the address of the real one would only invite it to try.
        if branch and branch in self.before:
            self._run("checkout", "--quiet", branch, cwd=self.folder)
        elif branch:
            self._run("checkout", "--quiet", "--no-track", "-b", branch, cwd=self.folder)
            self.context.log.info(f"[{self.label}] {self.repo} has no branch {branch!r} yet: it is made when there is something to save.")
        self.branch = self._run("branch", "--show-current", cwd=self.folder).stdout.strip()
        self.main = self._run("symbolic-ref", "--short", "HEAD", cwd=self.hub).stdout.strip()
        self.chosen, self.start = branch, self._run("rev-parse", "HEAD", cwd=self.folder).stdout.strip() if branch else None
        self._run("config", "push.autoSetupRemote", "true", cwd=self.folder)
        if self.may:  # git may be signed in on this machine: in this folder that isn't a way around the two tools
            self._run("config", "credential.helper", "", cwd=self.folder)
        for name, value in (("user.name", "Dagster"), ("user.email", "dagster@users.noreply.github.com")):
            if not self._run("config", name, cwd=self.folder, check=False).stdout.strip():
                self._run("config", name, value, cwd=self.folder)
        with open(os.path.join(self.folder, ".git", "config"), "rb") as f:
            self._settings = f.read()

    def made_ready(self) -> None:
        """What `setup_command` put next to the files, such as installed packages, isn't work to save."""
        new = self._run("ls-files", "-z", "--others", "--exclude-standard", "--directory", cwd=self.folder).stdout.split("\0")
        with open(os.path.join(self.folder, ".git", "info", "exclude"), "a", encoding="utf-8", newline="\n") as f:
            f.writelines("\n/" + re.sub(r"([\\*?\[\]!# ])", r"\\\1", name) for name in new if name)

    def save(self, text: str) -> Dict[str, Any]:
        """Puts what it changed on GitHub. Files it didn't commit itself are committed here."""
        with open(os.path.join(self.folder, ".git", "config"), "wb") as f:
            f.write(self._settings)  # as it was, whatever the step did to it
        if self._run("status", "--porcelain", cwd=self.folder).stdout.strip():
            title = next((re.sub(r"[#*`_]", "", line).strip() for line in text.split("\n") if re.search(r"\w", line)), "") or self.label
            self._run("add", "--all", cwd=self.folder)
            self._run("commit", "--quiet", "-m", title[:72], cwd=self.folder)
        here = self._run("branch", "--show-current", cwd=self.folder).stdout.strip()
        if here:  # committed and not pushed is what people mean by saved, too
            self._to_the_hub(here)
        if self.chosen:
            self._onto_the_chosen()
        changed = {b: sha for b, sha in self._heads().items() if self.before.get(b) != sha and sha not in self.before.values()}
        others = sorted(b for b in changed if self.chosen and b != self.chosen)
        if others and self.chosen not in changed and self.chosen not in self.saved:
            raise RuntimeError(f"{self.op}: it was to work on branch {self.chosen!r} of {self.repo}, but its work is on {', '.join(others)}. Nothing was saved there. "
                               "Say in its instructions to stay on its branch, or leave `repository_branch` empty.")
        if others:
            self.context.log.warning(f"[{self.label}] not saved to {self.repo}, because only branch {self.chosen} was chosen: what it did on {', '.join(others)}")
            changed = {b: sha for b, sha in changed.items() if b == self.chosen}
        for branch, sha in changed.items():
            changed[branch] = self._push(branch, sha)
        changed = {**self.saved, **changed}
        pull = {"pull_request_url": self.pull["url"], "pull_request_state": self.pull["state"]} if self.pull else {}
        if not changed:
            self.context.log.info(f"[{self.label}] nothing to save in {self.repo}")
            return {"result_commit": None, **pull}
        branch = self.branch if self.branch in changed else next(iter(changed))
        return {"result_branch": branch, "result_commit": changed[branch], "result_url": f"{self.site}/{self.repo}/commit/{changed[branch]}",
                "result_branches": sorted(changed), **pull}

    def _to_the_hub(self, here: str) -> None:
        """The branch it ended on, also when that moved on because a pull request was merged."""
        ref = f"refs/heads/{here}"
        if not self._run("push", "--quiet", "origin", f"HEAD:{ref}", cwd=self.folder, check=False).returncode:
            return
        self._run("fetch", "--quiet", "origin", ref, cwd=self.folder)
        if not self._run("merge-base", "--is-ancestor", "HEAD", "FETCH_HEAD", cwd=self.folder, check=False).returncode:
            return
        if self._run("rebase", "FETCH_HEAD", cwd=self.folder, check=False).returncode:
            raise RuntimeError(f"{self.op}: its last commits on {here} don't fit on what is there in {self.repo} by now, so they weren't saved. "
                               "After a merge it has to pull before it goes on.")
        self._run("push", "--quiet", "origin", f"HEAD:{ref}", cwd=self.folder)

    def _onto_the_chosen(self) -> None:
        """Work for the chosen branch that isn't there yet: committed and not pushed, or made on a branch of its own that started from it."""
        ref = f"refs/heads/{self.chosen}"
        self._run("push", "--quiet", "origin", f"{ref}:{ref}", cwd=self.folder, check=False)  # the step may have removed its own copy of it
        head = self._run("rev-parse", "HEAD", cwd=self.folder).stdout.strip()
        ahead = head != self.start and not self._run("merge-base", "--is-ancestor", self.start, head, cwd=self.folder, check=False).returncode
        if ahead and self._heads().get(self.chosen, self.start) == self.start:
            self._run("push", "--quiet", "origin", f"HEAD:{ref}", cwd=self.folder)

    def _bench(self) -> str:
        """A folder of our own to put commits on top of others in: the step may still be at work in its own."""
        bench = os.path.join(self._temp.name, "bench")
        if not os.path.isdir(bench):
            self._run("clone", "--quiet", "--no-checkout", self.hub, bench)
            for name in ("user.name", "user.email"):
                self._run("config", name, self._run("config", name, cwd=self.folder).stdout.strip(), cwd=bench)
        return bench

    def _push(self, branch: str, sha: str) -> str:
        ref, out = f"refs/heads/{branch}", os.path.join(self._temp.name, "out.git")
        if not os.path.isdir(out):
            self._run("init", "--quiet", "--bare", out)
        for _ in range(3):
            self._run("fetch", "--quiet", self.hub, f"+{ref}:{ref}", cwd=out)
            sent = self._run("push", "--quiet", self.url, f"{sha}:{ref}", cwd=out, check=False, online=True)
            if not sent.returncode:
                self.context.log.info(f"[{self.label}] saved to {self.repo}, branch {branch}: {self.site}/{self.repo}/commit/{sha}")
                return sha
            if not re.search(r"fetch first|non-fast-forward|cannot lock ref", sent.stderr):
                raise RuntimeError(f"{self.op}: it did its work, but {self.repo} didn't take it (branch {branch}). Check that the sign-in may change the "
                                   f"contents of the repository. {sent.stderr.strip()[-400:]}")
            # Somebody else saved in the meantime: put these changes on top of theirs.
            bench = self._bench()
            self._run("fetch", "--quiet", self.url, f"+{ref}:refs/heads/theirs", cwd=out, online=True)
            self._run("fetch", "--quiet", self.hub, ref, cwd=bench)
            self._run("checkout", "--quiet", "--force", "--detach", sha, cwd=bench)
            self._run("fetch", "--quiet", out, "refs/heads/theirs", cwd=bench)
            if self._run("rebase", "FETCH_HEAD", cwd=bench, check=False).returncode:
                self._run("rebase", "--abort", cwd=bench, check=False)
                raise RuntimeError(f"{self.op}: it did its work, but somebody changed the same lines of {self.repo} (branch {branch}) in the meantime. Nothing was saved there; run it again.")
            sha = self._run("rev-parse", "HEAD", cwd=bench).stdout.strip()
            self._run("push", "--quiet", "--force", "origin", f"HEAD:{ref}", cwd=bench)
        raise RuntimeError(f"{self.op}: {self.repo} keeps changing (branch {branch}), so the work couldn't be saved. Run it again.")

    # ── pull requests, while the step is working ──

    def _save_now(self, branch: str) -> None:
        sha = self._heads()[branch]
        if self.before.get(branch) != sha:
            self.before[branch] = self.saved[branch] = self._push(branch, sha)

    def _ask(self, method: str, path: str, body: Optional[Dict[str, Any]] = None) -> Tuple[int, Any]:
        from urllib.error import HTTPError
        from urllib.request import Request, urlopen

        data = json.dumps(body).encode("utf-8") if body is not None else None
        try:
            with urlopen(Request(f"{self.api}/repos/{self.repo}{path}", data=data, method=method, headers={**self._api_headers, "Content-Type": "application/json"}), timeout=60) as answer:
                return answer.status, json.loads(answer.read() or b"null")
        except HTTPError as e:
            try:
                said = json.loads(e.read())
            except ValueError:
                said = {}
            return e.code, said if isinstance(said, dict) else {}

    def _refused(self, what: str, code: int, said: Any) -> RuntimeError:
        why = "; ".join(str(x) for x in (said.get("message"), *(x.get("message") for x in said.get("errors") or [] if isinstance(x, dict))) if x)
        hint = " The token has to be allowed to read and write pull requests of this repository." if code in (401, 403, 404) else ""
        return RuntimeError(f"GitHub didn't {what} ({code}). {why}{hint}")

    def open_pull_request(self, title: str, body: str = "", branch: Optional[str] = None) -> str:
        from urllib.parse import quote

        branch = branch or self.chosen or self._run("branch", "--show-current", cwd=self.folder).stdout.strip()
        if self.chosen and branch != self.chosen:
            raise ValueError(f"Only branch {self.chosen} may be saved.")
        if not branch or branch == self.main:
            raise ValueError(f"Commit on a branch of its own first, not on {self.main}.")
        if branch not in self._heads():
            raise ValueError(f"There is no pushed branch {branch!r}. Commit, then: git push origin {branch}")
        self._save_now(branch)
        found = f"/pulls?state=open&base={quote(self.main, safe='')}&head={quote(self.repo.split('/')[0] + ':' + branch, safe='')}"
        code, there = self._ask("GET", found)
        if code != 200:
            raise self._refused("show its pull requests", code, there)
        if there:
            code, got = self._ask("PATCH", f"/pulls/{int(there[0]['number'])}", {"title": title, "body": body})
        else:
            code, got = self._ask("POST", "/pulls", {"title": title, "body": body, "head": branch, "base": self.main})
        if code not in (200, 201):
            raise self._refused("open the pull request", code, got)
        self.pull = {"number": int(got["number"]), "url": got["html_url"], "state": "open", "branch": branch}
        self.context.log.info(f"[{self.label}] pull request {'changed' if there else 'opened'}: {got['html_url']}")
        return f"Pull request {got['number']} is open: {got['html_url']}"

    def merge_pull_request(self) -> str:
        if not self.pull:
            raise ValueError("Open the pull request first, with open_pull_request.")
        pull = self.pull
        if pull["state"] == "merged":
            return f"It is merged already: {pull['url']}"
        if not self.chosen and self.main in self._heads():
            self._save_now(self.main)  # pushed before, so it goes first
        self._save_now(pull["branch"])
        method, code, said = "squash", 0, {}
        for wait in (2, 4, 8, 0):
            code, said = self._ask("PUT", f"/pulls/{pull['number']}/merge", {"merge_method": method, "sha": self.before[pull["branch"]]})
            why = str(said.get("message") or "")
            if code == 200 or code not in (405, 409):
                break
            if "not allowed" in why.lower() and method != "rebase":
                method = "merge" if method == "squash" else "rebase"
            elif wait:
                time.sleep(wait)  # GitHub is still working out whether it fits
        if code != 200:
            raise self._refused("merge it, so it is still open", code, said)
        pull["state"] = "merged"
        self.context.log.info(f"[{self.label}] pull request merged: {pull['url']}")
        ref = f"refs/heads/{self.main}"
        self._run("fetch", "--quiet", self.url, f"+{ref}:{ref}", cwd=self.hub, online=True)
        self.before[self.main] = self._heads()[self.main]
        return f"Merged into {self.main}: {pull['url']}. To go on working there: git checkout {self.main} && git pull"

    def close(self) -> None:
        self._temp.cleanup()


_PULL_TOOLS = {
    "open_pull_request": {
        "description": "Save a pushed branch on GitHub and open a pull request for it against the main branch. Call it again to change the title or the text.",
        "inputSchema": {"type": "object", "required": ["title", "body"], "properties": {
            "title": {"type": "string"}, "body": {"type": "string", "description": "Markdown"},
            "branch": {"type": "string", "description": "The branch, pushed with git before. Default: the one checked out now."}}}},
    "merge_pull_request": {
        "description": "Merge the pull request opened with open_pull_request into the main branch, as one commit.",
        "inputSchema": {"type": "object", "properties": {}}},
}


class _PullRequestTools:
    """The two tools above, on this machine, for as long as the step works. The token stays in this process."""

    name = "github_pull_requests"

    def __init__(self, copy: _GitHubCopy):
        import secrets
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

        names, path, busy = ["open_pull_request"] + (["merge_pull_request"] if copy.may == "merge" else []), "/" + secrets.token_urlsafe(32), threading.Lock()

        def call(name: str, given: Dict[str, Any]) -> Dict[str, Any]:
            try:
                if name not in names:
                    raise ValueError(f"There is no tool {name!r}.")
                known = {k: str(v) for k, v in given.items() if k in _PULL_TOOLS[name]["inputSchema"]["properties"] and v is not None}
                if name == "open_pull_request" and not known.get("title", "").strip():
                    raise ValueError("It needs a title.")
                with busy:
                    text, wrong = getattr(copy, name)(**known), False
            except Exception as e:
                text, wrong = str(e), True
                copy.context.log.warning(f"[{copy.label}] {name}: {text}")
            return {"content": [{"type": "text", "text": text}], "isError": wrong}

        def answer(asked: Dict[str, Any]) -> Optional[Dict[str, Any]]:
            what, given = asked.get("method"), asked.get("params") or {}
            if "id" not in asked:
                return None
            if what == "initialize":
                got: Dict[str, Any] = {"protocolVersion": given.get("protocolVersion") or "2025-06-18", "capabilities": {"tools": {}}, "serverInfo": {"name": self.name, "version": "1"}}
            elif what == "tools/list":
                got = {"tools": [{"name": n, **_PULL_TOOLS[n]} for n in names]}
            elif what == "tools/call":
                got = call(str(given.get("name")), given.get("arguments") or {})
            elif what == "ping":
                got = {}
            else:
                return {"jsonrpc": "2.0", "id": asked["id"], "error": {"code": -32601, "message": f"No method {what}"}}
            return {"jsonrpc": "2.0", "id": asked["id"], "result": got}

        class Desk(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def _say(self, code: int, body: bytes = b"") -> None:
                self.send_response(code)
                if body:
                    self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self) -> None:
                sent = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                if not secrets.compare_digest(self.path, path):
                    return self._say(404)
                try:
                    asked = json.loads(sent)
                except ValueError:
                    return self._say(400)
                got = answer(asked) if isinstance(asked, dict) else None
                self._say(200, json.dumps(got).encode("utf-8")) if got else self._say(202)

            def do_GET(self) -> None:
                self._say(405)

            do_DELETE = do_GET

            def log_message(self, *_: Any) -> None:
                pass

        class Server(ThreadingHTTPServer):
            daemon_threads = True

            def handle_error(self, *_: Any) -> None:
                """The agent ended and hung up: nothing to report."""

        self._server = Server(("127.0.0.1", 0), Desk)
        self.url = f"http://127.0.0.1:{self._server.server_address[1]}{path}"
        threading.Thread(target=self._server.serve_forever, daemon=True).start()
        merging = " Merge it with merge_pull_request when it is ready." if copy.may == "merge" else " You can't merge it: a person does that."
        self.note = (f"How GitHub works here: this folder is a fresh copy of {copy.repo}. Commit and `git push` as usual; what you pushed is saved on GitHub when you are done. "
                     "`gh` and GitHub's API aren't signed in here. For a pull request, push your branch and use the tool open_pull_request of the server "
                     f"{self.name}, which saves the branch right away and answers with the address.{merging}")

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()


def _in_repository(do):
    """Lets a step that works in a folder work in a GitHub repository."""
    @functools.wraps(do)
    def run(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
        if not step.get("repository"):
            if step.get("repository_pull_requests"):
                raise ValueError(f"{step['op']}: `repository_pull_requests` needs a `repository`.")
            return do(step, state, context)
        copy, desk = _GitHubCopy(step, context), None
        try:
            step = {**step, "working_directory": copy.folder, "_origin": copy.hub, "_made_ready": copy.made_ready}
            if copy.may:
                desk = _PullRequestTools(copy)
                step.update(_pull_requests=desk, system_prompt="\n\n".join(p for p in (step.get("system_prompt"), desk.note) if p))
            result = do(step, state, context)
            return {**result, "repository": copy.repo, **copy.save(str(result.get("text") or ""))}
        finally:
            if desk:
                desk.close()
            copy.close()
    return run


class _ConnectorsLate(RuntimeError):
    """A connector that is signed in but wasn't there when Claude Code started."""


def _may_come(servers: List[Any], allowed: List[str]) -> bool:
    """Whether starting again can help: now and then a connector that is signed in isn't ready in time."""
    slug = lambda name: re.sub(r"[^A-Za-z0-9_-]", "_", str(name))
    needed = {r[len("mcp__"):].split("__", 1)[0] for r in allowed if r.startswith("mcp__")}
    missing = [m for m in servers if isinstance(m, dict) and m.get("status") != "connected" and slug(m.get("name")) in needed]
    return bool(missing) and all(m.get("status") != "needs-auth" for m in missing)


def _command_of(pid: int) -> str:
    """The command line of a running program, empty when there is none with that number."""
    import subprocess

    try:
        if os.name == "nt":
            cmd = ["powershell", "-NoProfile", "-NonInteractive", "-Command", f"(Get-CimInstance Win32_Process -Filter 'ProcessId={int(pid)}').CommandLine"]
        elif os.path.isdir("/proc/self"):
            with open(f"/proc/{int(pid)}/cmdline", "rb") as f:
                return f.read().replace(b"\0", b" ").decode("utf-8", "replace")
        else:
            cmd = ["ps", "-ww", "-o", "command=", "-p", str(int(pid))]
        return subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", stdin=subprocess.DEVNULL, timeout=60,
                              creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)).stdout
    except (OSError, subprocess.SubprocessError):
        return ""


def _stop_left_behind(pid: int, session: str) -> bool:
    """Stops the Claude Code of an attempt whose own process died: it works on without it. Its number may be somebody else's by now,
    so only a program that was started with this session is touched."""
    import signal
    import subprocess

    if session not in _command_of(pid):
        return False
    for how in ("TERM", "KILL"):  # asked first, it also ends the commands it is running
        try:
            if os.name == "nt":
                subprocess.run(["taskkill", "/PID", str(pid), "/T", "/F"], capture_output=True, stdin=subprocess.DEVNULL, timeout=60,
                               creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            else:
                os.kill(pid, getattr(signal, f"SIG{how}"))
        except ProcessLookupError:
            return True
        until = time.time() + 8
        while time.time() < until:
            if session not in _command_of(pid):
                return True
            time.sleep(0.2)
    raise RuntimeError(f"claude_code: an earlier attempt of this step is still working (process {pid}) and can't be stopped. Stop it, then try again.")


class _ClaudeSession:
    """The conversation of a claude_code step, kept until the run is done: an attempt that is cut off is continued by the next one.
    Claude Code saves it as it goes; a copy goes where finished calls are kept, for when the next attempt is on another machine.
    The calls are noted here as well, because a continued conversation doesn't mention the one it was cut off in."""

    def __init__(self, step: Dict[str, Any], state: Dict[str, Any], context, label: str, asked: Any, config: str):
        self.kept = _FinishedCalls(step, state, context, asked, say=False)
        self.log, self.label, self.config = context.log, label, config
        self.continues = "_origin" not in step  # what it did in a copy of a repository went with that copy
        was = self.kept.get("session") or {}
        self.last, self.sessions, self.calls, self.paid = was, list(was.get("sessions") or []), list(was.get("calls") or []), float(was.get("paid") or 0)
        self.text: Optional[str] = None
        self.earlier: List[Dict[str, Any]] = []
        self._pid, self._size, self._next = None, -1, 0.0

    @property
    def on(self) -> bool:
        return self.kept.store is not None

    def answer(self) -> Optional[Dict[str, Any]]:
        """What the step ended with, when it was a later step that failed."""
        kept = self.kept.get("answer") if self.continues else None
        if kept is None:
            return None
        self.log.info(f"[{self.label}] done by an earlier attempt")
        result = kept["result"]
        if self.kept.mine(kept):
            return result
        return {**result, "remembered_llm_calls": result.get("n_llm_calls"), "remembered_tool_calls": result.get("n_tool_calls"), "remembered_cost_usd": result.get("cost_usd"),
                "n_llm_calls": 0, "n_tool_calls": 0, "cost_usd": 0.0, "price_without_plan_usd": 0.0, "tokens_in": None, "tokens_out": None, "tokens_total": None}

    def _files(self, session: str) -> List[str]:
        import glob

        return glob.glob(os.path.join(glob.escape(self.config), "projects", "*", f"{session}.jsonl"))

    def _read(self, session: str) -> Optional[str]:
        for path in self._files(session):
            try:
                with open(path, encoding="utf-8", errors="replace") as f:
                    return f.read()
            except OSError:
                pass
        return None

    def pick_up(self) -> None:
        """Where the attempt before this one was: `text` is its conversation."""
        import socket

        if not self.sessions:
            return
        if self.last.get("pid") and self.last.get("host") == socket.gethostname() and _stop_left_behind(int(self.last["pid"]), self.sessions[-1]):
            self.log.info(f"[{self.label}] stopped the Claude Code an earlier attempt left behind")
        if not self.continues:
            self.calls = []
            return
        copy = self.kept.get("transcript") or {}
        self.text = self._read(self.sessions[-1]) or copy.get("text") or None
        self._look_through(self.text or "")
        self.earlier = [c for c in self.calls if c.get("done")]
        if self.text or self.calls:
            self.log.info(f"[{self.label}] continues an earlier attempt, after {len(self.earlier)} finished tool call(s)")

    def _look_through(self, text: str) -> None:
        """Calls it made after nobody was listening any more. How a conversation is saved is Claude Code's own business, so what isn't understood is skipped."""
        known = {c["id"]: c for c in self.calls}
        for line in text.split("\n"):
            try:
                event = json.loads(line)
                blocks = event["message"]["content"] if not event.get("isSidechain") else []
            except (ValueError, KeyError, TypeError, AttributeError):
                continue
            for b in blocks if isinstance(blocks, list) else []:
                if not isinstance(b, dict):
                    continue
                if b.get("type") == "tool_use" and b.get("id") and b["id"] not in known:
                    self.began(b["id"], b.get("name"), b.get("input"))
                    known[b["id"]] = self.calls[-1]
                elif b.get("type") == "tool_result" and b.get("tool_use_id") in known:
                    known[b["tool_use_id"]].update(done=True, error=bool(b.get("is_error")), in_text=True)

    def began(self, call: str, name: Any, args: Any, inner: bool = False) -> None:
        self.calls.append({"id": call, "name": str(name), "args": json.dumps(args, ensure_ascii=False, default=str)[:600], **({"inner": True} if inner else {})})

    def ended(self, call: str, said: str, error: bool) -> None:
        for c in self.calls:
            if c["id"] == call:
                c.update(done=True, error=error, said=said[:600])

    def message(self, task: str, own_folder: bool) -> str:
        """What this attempt is told: the task, or where the last one stopped."""
        if not (self.text or self.calls):
            return task
        said, lines = self.text or "", []
        show = lambda c: f"- {c['name']} {c['args']}"
        cut = [c for c in self.calls if not c.get("done") and not c.get("inner") and f"(cut off: {c['id']})" not in said]
        lost = [c for c in self.earlier if not c.get("inner") and not c.get("in_text")]
        if said:
            lines.append("You were cut off in the middle of this task, and this is the next attempt. Go on where you stopped and don't repeat what is done. "
                         "If you were done already, give your complete final answer again.")
        else:
            lines.append(f"{task}\n\nAn earlier attempt at this task was cut off. Don't repeat what it did.")
        if cut:
            lines.append("These calls were cut off before their result arrived. They may or may not have gone through. Check that before you do them again. "
                         "If you can't check, say so in your answer.\n" + "\n".join(f"{show(c)} (cut off: {c['id']})" for c in cut))
        if lost:
            lines.append("These calls were finished:\n" + "\n".join(f"{show(c)}\n  It {'failed' if c.get('error') else 'answered'}: {c.get('said', '')}" for c in lost))
        if not own_folder:
            lines.append("The folder you work in is a new, empty one: files you made there before are gone.")
        return "\n\n".join(lines)

    def flags(self, private: str) -> List[str]:
        """For one start of Claude Code. Each has a session of its own, so nothing else writes to it."""
        session = str(uuid.uuid4())
        if not self.on:
            return ["--no-session-persistence"]
        self.sessions.append(session)
        self._size = -1
        if not self.continues:
            return ["--no-session-persistence", "--session-id", session]
        if not self.text:
            return ["--session-id", session]
        path = os.path.join(private, "before.jsonl")
        with open(path, "w", encoding="utf-8", newline="\n") as f:
            f.write(self.text)
        return ["--resume", path, "--fork-session", "--session-id", session]

    def started(self, pid: int) -> None:
        self._pid = pid
        self.save()

    def save(self, last: bool = False) -> None:
        import socket

        if not self.on:
            return
        self.kept.keep("session", pid=self._pid, host=socket.gethostname(), sessions=self.sessions, calls=self.calls, paid=self.paid)
        if not self.continues or not (last or time.time() >= self._next):
            return
        t0, files = time.time(), self._files(self.sessions[-1])
        try:
            size = os.path.getsize(files[0]) if files else -1
        except OSError:
            size = -1
        if size > 0 and size != self._size:
            text = self._read(self.sessions[-1])
            if text:
                self.kept.keep("transcript", text=text)
                self._size = size
        self._next = time.time() + 10 * (time.time() - t0)  # a long conversation or a slow bucket: less often

    def price(self, total: float, version: Any) -> float:
        """What this attempt cost. From 2.1.277 on, the total of a continued conversation includes what was paid before."""
        found = re.match(r"(\d+)\.(\d+)\.(\d+)", str(version or ""))
        whole = bool(self.text and found and tuple(int(x) for x in found.groups()) >= (2, 1, 277))
        now = max(0.0, total - self.paid) if whole else total
        self.paid = max(self.paid, total) if whole else self.paid + total
        return now

    def finished(self, result: Dict[str, Any]) -> None:
        if self.on and self.continues:
            self.kept.keep("answer", result=result)
        self._remove()

    def drop(self) -> None:
        """It came to its end and that end is no good: the next attempt has to do it differently."""
        self.kept.drop()
        self._remove()

    def _remove(self) -> None:
        """Claude Code's own copies, with what it put next to them."""
        for session in self.sessions if self.on else []:
            for path in self._files(session):
                shutil.rmtree(path[: -len(".jsonl")], ignore_errors=True)
                try:
                    os.remove(path)
                except OSError:
                    pass


@_in_repository
def _do_claude_code(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """One step done by the Claude Code installed on this machine, with the person's own Claude sign-in and connectors."""
    import subprocess
    import tempfile
    import threading

    materialized_at = _now_iso()
    label = f"claude_code:{step.get('id', '?')}"
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    inputs = _resolve_inputs(step, state)
    prompt = _substitute_ports(step.get("prompt_template", "{text}").replace("{text}", src_text), inputs)
    instructions = _substitute_ports(step.get("system_prompt") or "", inputs)
    message = "\n\n".join(p for p in (instructions.strip(), prompt.strip(), _CHANGE.get()) if p)
    if not message:
        raise ValueError("claude_code requires something to do: `system_prompt`, `prompt_template` or a source with text.")

    allowed = [str(t) for t in (step["allowed_tools"] if step.get("allowed_tools") is not None else ["WebSearch", "WebFetch"])]
    own = _claude_code_servers(step, context)
    allowed += [f"mcp__{n}" for n in own if not any(t == f"mcp__{n}" or t.startswith(f"mcp__{n}__") for t in allowed)]
    denied = [str(t) for t in step.get("disallowed_tools") or []]
    policy = _pol()
    if policy is not None:
        policy.before_llm_call()
        refused = [t for t in allowed if not policy.tool_visible(t.split("(", 1)[0])]
        if refused:
            context.log.warning(f"[{label}] not given, the policy doesn't allow them: {refused}")
        allowed = [t for t in allowed if t not in refused]
        p = policy
        while p is not None:  # a whole connector may be allowed while one of its tools is denied
            denied += [t for t in p._sec("tools").get("deny") or [] if str(t).startswith("mcp__") or str(t).isalpha()]
            p = p.parent

    if step.get("use_project_settings") and "Skill" not in allowed and (policy is None or policy.tool_visible("Skill")):
        allowed.append("Skill")  # the folder's skills are part of its settings
    allowed, limits = _claude_code_limits(step, allowed)
    env = {k: v for k, v in _agent_env(step).items() if k.upper() not in _CLAUDE_KEYS + _CLAUDE_SESSION_ENV}
    key_var = step.get("api_key_env_var")
    if key_var:
        if not os.environ.get(key_var):
            raise ValueError(f"claude_code: environment variable {key_var} is not set.")
        env["ANTHROPIC_API_KEY"] = os.environ[key_var]
    token_var = step.get("claude_token_env_var")
    if token_var:
        if key_var:
            raise ValueError("claude_code: set `api_key_env_var` or `claude_token_env_var`, not both.")
        if not os.environ.get(token_var):
            raise ValueError(f"claude_code: environment variable {token_var} is not set. Make a token with `claude setup-token` and save it there.")
        env["CLAUDE_CODE_OAUTH_TOKEN"] = os.environ[token_var]
    account = step.get("claude_account_folder")
    if account:
        if key_var or token_var:
            raise ValueError("claude_code: `claude_account_folder` is a sign-in of its own. Leave out `api_key_env_var` and `claude_token_env_var`.")
        account = os.path.abspath(os.path.expanduser(account))
        if not os.path.isdir(account):
            raise ValueError(f"claude_code: no Claude account is kept in {account!r} on this machine. Sign in with CLAUDE_CONFIG_DIR set to that folder: `claude auth login`.")
        env["CLAUDE_CONFIG_DIR"] = account
    # Without this it starts before its connectors are there, and answers that it has none.
    env["MCP_CONNECTION_NONBLOCKING"] = "0"
    env.setdefault("MCP_TIMEOUT", "120000")  # a tool server written in Python can take longer than the usual 30 seconds on a busy machine

    folder = step.get("working_directory")
    if folder and not os.path.isdir(folder):
        raise ValueError(f"claude_code: working_directory {folder!r} doesn't exist on this machine.")
    if folder and not step.get("repository"):
        _pol_path(folder, "read")
    cmd = _claude_code_command(step, _find_claude(step.get("claude_command")), allowed, denied, tuple(own))
    if limits:
        cmd += ["--settings", json.dumps(limits)]
    timeout = float(step.get("timeout_seconds") or 1800)

    _resume_still_mine(state, context)
    # Not the caps (`max_turns`, `max_budget_usd`, `timeout_seconds`): raising one and going on is the point.
    session = _ClaudeSession(step, state, context, label, [
        message, sorted(allowed), sorted(denied), sorted(own), account, None if step.get("repository") else folder,
        *(step.get(k) for k in ("model", "effort", "allowed_domains", "use_project_settings", "repository", "repository_branch"))],
        env.get("CLAUDE_CONFIG_DIR") or os.path.join(os.path.expanduser("~"), ".claude"))
    done = session.answer()
    if done is not None:
        return done
    session.pick_up()
    if session.on and session.continues:
        env["CLAUDE_CODE_FORCE_SESSION_PERSISTENCE"] = "1"  # also when Dagster itself was started by a Claude Code that keeps nothing

    trajectory: List[Dict[str, Any]] = []
    waiting: Dict[str, Dict[str, Any]] = {}
    answer: Optional[Dict[str, Any]] = None
    model, on_plan, n_llm_calls, message_ids, version = step.get("model"), not key_var, 0, set(), None
    late = threading.Event()
    t0 = time.time()
    with tempfile.TemporaryDirectory(prefix="claude_code_") as empty, tempfile.TemporaryDirectory(prefix="claude_code_") as private, tempfile.TemporaryFile() as errors:
        if own:  # in a file only this user can read: sign-ins don't belong on a command line
            settings = os.path.join(private, "servers.json")
            with open(settings, "w", encoding="utf-8") as f:
                json.dump({"mcpServers": own}, f)
            cmd += ["--mcp-config", settings]
        _prepare(step, folder or empty, context)
        for starts_left in (2, 1, 0):
            proc = subprocess.Popen(cmd + session.flags(private), cwd=folder or empty, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors,
                                    creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))

            def _stop():
                late.set()
                proc.kill()

            timer = threading.Timer(timeout, _stop)
            timer.daemon = True
            timer.start()
            try:
                session.started(proc.pid)  # before it is told what to do
                try:
                    proc.stdin.write(session.message(message, bool(folder)).encode("utf-8"))
                    proc.stdin.close()
                except OSError:  # it stopped early; its own error is reported below
                    pass
                for raw in proc.stdout:
                    try:
                        event = json.loads(raw)
                    except ValueError:
                        continue
                    if not isinstance(event, dict):
                        continue
                    kind = event.get("type")
                    if kind == "system" and event.get("subtype") == "init":
                        version = event.get("claude_code_version")
                        model = event.get("model") or model
                        on_plan = event.get("apiKeySource") in (None, "none")
                        problem = _connector_problem(event.get("mcp_servers") or [], allowed, tuple(own))
                        if problem:
                            raise (_ConnectorsLate if _may_come(event.get("mcp_servers") or [], allowed) else RuntimeError)(problem)
                    elif kind in ("assistant", "user"):
                        body = event.get("message") or {}
                        if kind == "assistant" and body.get("id") not in message_ids:
                            message_ids.add(body.get("id"))
                            n_llm_calls += 1
                        for block in body.get("content") if isinstance(body.get("content"), list) else []:
                            if not isinstance(block, dict):
                                continue
                            if block.get("type") == "tool_use":
                                entry = {"iteration": n_llm_calls, "phase": "tool_call", "tool_name": block.get("name"), "tool_args": block.get("input")}
                                waiting[block.get("id")] = entry
                                trajectory.append(entry)
                                session.began(block.get("id"), block.get("name"), block.get("input"), inner=bool(event.get("parent_tool_use_id")))
                                session.save()
                                _note_tool_call()
                                context.log.info(f"[{label}] {block.get('name')}")
                            elif block.get("type") == "tool_result" and block.get("tool_use_id") in waiting:
                                entry, content = waiting.pop(block["tool_use_id"]), block.get("content")
                                text = content if isinstance(content, str) else "\n".join(c.get("text", "") for c in content or [] if isinstance(c, dict))
                                if block.get("is_error"):
                                    entry.update(phase="tool_call_error", error=text[:600])
                                else:
                                    entry.update(tool_result_preview=text[:600], tool_result_chars=len(text))
                                session.ended(block["tool_use_id"], text, bool(block.get("is_error")))
                                session.save()
                    elif kind == "result":
                        answer = event
                proc.wait()
                if session.text and starts_left and not n_llm_calls and not late.is_set() and (answer is None or answer.get("subtype") == "error_during_execution"):
                    # It couldn't open the conversation (an older version, or one saved by a newer one), so it did nothing yet.
                    context.log.warning(f"[{label}] the earlier attempt's conversation can't be continued: {(answer or {}).get('errors') or 'no reason given'}. It starts over, and is told what was done.")
                    session.text, answer = None, None
                    for c in session.calls:
                        c.pop("in_text", None)
                    continue
                break
            except _ConnectorsLate as e:  # it has done nothing yet, so it can start again
                if not starts_left:
                    raise
                context.log.info(f"[{label}] {str(e).split('.')[0]}. Starting it again.")
            finally:
                timer.cancel()
                if proc.poll() is None:
                    proc.kill()
                proc.wait()
                proc.stdout.close()
                session.save(last=True)
        errors.seek(0)
        stderr = errors.read().decode("utf-8", "replace").strip()

    usage = (answer or {}).get("usage") or {}
    tokens_in = sum(int(usage.get(k) or 0) for k in ("input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens"))
    tokens_out = int(usage.get("output_tokens") or 0)
    list_price = session.price(float((answer or {}).get("total_cost_usd") or 0.0), version)
    session.save(last=True)
    # On a Claude plan nothing is billed for this run; what it would have cost with a key is kept next to it.
    cost = 0.0 if on_plan else list_price
    if answer is not None:
        _note_spend(cost, tokens_in + tokens_out)
        if policy is not None:
            policy.after_llm_call(cost, tokens_in + tokens_out, model)

    if late.is_set() and answer is None:
        raise RuntimeError(f"claude_code: stopped after {timeout:g} seconds without an answer (`timeout_seconds`). It had used {len(trajectory)} tool(s).")
    if answer is None:
        if limits:
            _no_wall(stderr)
        raise RuntimeError(f"claude_code: Claude Code stopped without an answer (exit code {proc.returncode}). {stderr[-600:]}".strip())
    text = str(answer.get("result") or "") or "; ".join(str(e) for e in answer.get("errors") or [])
    if limits:
        _no_wall("\n".join([str(t.get("error") or t.get("tool_result_preview") or "") for t in trajectory if t.get("tool_name") == "Bash"] + ([text] if answer.get("is_error") else [])))
    if answer.get("is_error") or answer.get("subtype") != "success":
        why = {"error_max_turns": "it reached `max_turns`", "error_max_budget_usd": "it reached `max_budget_usd`"}.get(answer.get("subtype"))
        where = f", with CLAUDE_CONFIG_DIR set to {account}" if account else ""
        hint = f" Sign in on this machine with `claude auth login`{where}." if "login" in text.lower() else ""
        raise RuntimeError(f"claude_code: {why or text or answer.get('subtype')}.{hint}")
    refused = sorted({str(d.get("tool_name")) for d in answer.get("permission_denials") or [] if isinstance(d, dict)})
    if refused:
        context.log.warning(f"[{label}] it asked for tools it wasn't given: {refused}. Add them to `allowed_tools` if it needs them.")

    result = {
        "text": text,
        "op": "claude_code",
        "model": model,
        "n_llm_calls": n_llm_calls,
        "n_tool_calls": len(trajectory),
        "stop_reason": answer.get("stop_reason") or "end_turn",
        "cost_usd": round(cost, 6),
        "on_claude_plan": on_plan,
        "price_without_plan_usd": round(list_price, 6),
        "latency_ms": int((time.time() - t0) * 1000),
        "tokens_in": tokens_in or None,
        "tokens_out": tokens_out or None,
        "tokens_total": (tokens_in + tokens_out) or None,
        "tool_call_trace": trajectory,
        "tools_refused": refused,
        "materialized_at": materialized_at,
    }
    if session.earlier:
        result["remembered_tool_calls"] = len(session.earlier)
    required = step.get("required_tool_calls")
    if required:
        # A tool that failed or was refused didn't do its job.
        names = [str(t["tool_name"]) for t in trajectory if t["phase"] == "tool_call"] + [c["name"] for c in session.earlier if not c.get("error")]
        missing = _missing_required_tool_groups([(n.split("__")[-1], n) for n in names], required)
        result["required_tools_missing"] = missing
        if missing:
            session.drop()
            raise RuntimeError(f"claude_code: it finished without using {'; '.join(' or '.join(m) if isinstance(m, list) else m for m in missing)}. Its answer: {text[:400]}")
    session.finished(result)
    return result


# ── claude_cloud_task: start a task that runs in Claude's own cloud ─────

_CLAUDE_ROUTINES = "https://api.anthropic.com/v1/claude_code/routines"


class _GitHubFiles:
    """What changed in a repository since this object was made. Branch heads are compared, so no clock is involved."""

    def __init__(self, repo: str, branch: Optional[str], token: Optional[str], connection=None):
        import requests

        self.repo, self.own_session = repo, connection is None
        self.base = str(getattr(connection, "api_base_url", None) or "https://api.github.com").rstrip("/")
        self.session = requests.Session() if connection is None else connection.get_client()
        self.session.headers["Accept"] = "application/vnd.github+json"
        if connection is None and token:
            self.session.headers["Authorization"] = f"Bearer {token}"
        try:
            default = self._get("").json()["default_branch"]
            self.branch = branch or default
            self.before = self.looked = self.heads()
            if not self.before and not re.search(r"[*?\[]", self.branch):
                raise ValueError(f"claude_cloud_task: {repo} has no branch {self.branch!r} (`result_branch`).")
            self.start = self.before.get(default) or self._get(f"/commits/{_url_quote(default)}").json()["sha"]
        except Exception:
            self.close()
            raise

    def close(self) -> None:
        self.session.close()

    def _get(self, path: str, **kwargs):
        url = f"{self.base}/repos/{self.repo}{path}"
        _pol_url(url)
        resp = self.session.get(url, timeout=30, **kwargs)
        if resp.status_code in (401, 403, 404) and resp.headers.get("x-ratelimit-remaining") != "0":
            raise PermissionError(f"claude_cloud_task: GitHub answered {resp.status_code} for {self.repo}. Check `result_repo`, and that the "
                                  "GitHub token may read the contents of that repository.")
        resp.raise_for_status()
        return resp

    def heads(self) -> Dict[str, str]:
        """The newest commit of each branch that is watched."""
        start, found, page = re.split(r"[*?\[]", self.branch)[0], {}, 1
        while True:
            rows = self._get(f"/git/matching-refs/heads/{_url_quote(start)}", params={"per_page": 100, "page": page}).json()
            for row in rows:
                name = row["ref"][len("refs/heads/"):]
                if fnmatch.fnmatchcase(name, self.branch):
                    found[name] = row["object"]["sha"]
            if len(rows) < 100 or page >= 20:
                return found
            page += 1

    def new(self, pattern: str) -> Optional[Dict[str, Any]]:
        """The files that match and were added or changed since the start, from the first branch that has any."""
        now = self.heads()
        for branch, head in now.items():
            if self.looked.get(branch) == head:
                continue
            changes = self._get(f"/compare/{self.before.get(branch) or self.start}...{head}").json()
            names = [f["filename"] for f in changes.get("files") or [] if f.get("status") != "removed" and fnmatch.fnmatchcase(f["filename"], pattern)]
            if names:
                texts = {n: self._get(f"/contents/{_url_quote(n)}", params={"ref": head}, headers={"Accept": "application/vnd.github.raw+json"}).content.decode("utf-8", "replace") for n in sorted(names)[:20]}
                return {"branch": branch, "commit": head, "commit_url": f"https://github.com/{self.repo}/commit/{head}" if self.base == "https://api.github.com" else None, "texts": texts}
        self.looked = now
        return None


def _url_quote(text: str) -> str:
    from urllib.parse import quote

    return quote(text, safe="/")


def _start_claude_task(task_id: str, token: str, text: str, context, label: str) -> Dict[str, Any]:
    """Starts it once. Every accepted request is a run of its own, so only a request that was certainly refused is sent again."""
    import requests

    url = f"{_CLAUDE_ROUTINES}/{task_id}/fire"
    _pol_url(url)
    for tries_left in (2, 1, 0):
        try:
            resp = requests.post(url, json={"text": text} if text else {}, timeout=60, allow_redirects=False, headers={
                "Authorization": f"Bearer {token}", "anthropic-version": "2023-06-01", "anthropic-beta": "experimental-cc-routine-2026-04-01"})
        except requests.exceptions.RequestException as e:
            raise dg.Failure(description=f"claude_cloud_task: no answer from Claude ({type(e).__name__}). The task may have started: look in Claude before you run this again.",
                             allow_retries=False) from None
        if resp.status_code != 429 or not tries_left:
            break
        try:
            wait = float(resp.headers.get("retry-after") or 60)
        except ValueError:
            wait = 60.0
        if wait > 300:
            break
        context.log.info(f"[{label}] Claude asks to wait {wait:g} seconds.")
        time.sleep(wait)
    try:
        body = resp.json()
    except ValueError:
        body = {}
    if resp.status_code == 200 and isinstance(body, dict):
        return body
    said = str(((body.get("error") or {}) if isinstance(body, dict) else {}).get("message") or resp.reason or "")[:400]
    hint = {
        400: " A task that is switched off in Claude can't be started: leave it on, and take only its schedule away.",
        401: " The token belongs to one task: make a new one on that task's page in Claude (API trigger).",
        403: " This Claude account may not start tasks from outside.",
        404: " Check `task_id`: it starts with trig_ and is in the address of the task's page.",
        429: " The limit is 30 starts an hour for a task.",
    }.get(resp.status_code, "")
    if resp.status_code >= 500:
        raise dg.Failure(description=f"claude_cloud_task: Claude answered {resp.status_code}: {said}. The task may have started: look in Claude before you run this again.", allow_retries=False)
    raise RuntimeError(f"claude_cloud_task: Claude didn't start it ({resp.status_code}): {said}.{hint}")


def _do_claude_cloud_task(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Starts a scheduled task that lives in Claude's cloud, and waits for the file it saves in GitHub. Claude tells the
    outside world only that a task started, so that file is how this knows it finished, and what it found."""
    import requests

    materialized_at, t0 = _now_iso(), time.time()
    label = f"claude_cloud_task:{step.get('id', '?')}"
    found = re.search(r"trig_[A-Za-z0-9_-]+", str(step.get("task_id") or ""))
    if not found:
        raise ValueError("claude_cloud_task: `task_id` is the task's id, trig_..., or the address its API trigger shows.")
    source_id = step.get("source", _ROOT_SOURCE_ID)
    inputs = _resolve_inputs(step, state)
    text = _substitute_ports(step.get("prompt_template", "{text}").replace("{text}", _get_source_text(state, source_id) if source_id else ""), inputs).strip()
    if len(text) > 65536:
        raise ValueError(f"claude_cloud_task: Claude takes at most 65,536 characters with a start; this is {len(text):,}.")
    token = _require_env(step["token_env_var"], "the task's API trigger in Claude")
    repo, pattern = step.get("result_repo"), step.get("result_path")
    if bool(repo) != bool(pattern):
        raise ValueError("claude_cloud_task: `result_repo` and `result_path` go together: where the task saves its result, and as what.")
    if repo:
        repo = re.sub(r"^(https?://)?github\.com/|\.git$|/$", "", repo.strip())
        if not re.fullmatch(r"[\w.-]+/[\w.-]+", repo):
            raise ValueError(f"claude_cloud_task: `result_repo` is owner/name; got {step['result_repo']!r}.")
    if _pol() is not None:
        _pol().before_llm_call()

    files = None
    if repo:  # looked at before the task starts, so nothing starts when the result couldn't be read anyway
        key, var = step.get("github_resource_key"), step.get("github_token_env_var")
        github_token = _require_env(var, "reading the result from GitHub") if var and not key else None
        files = _GitHubFiles(repo, step.get("result_branch"), github_token, getattr(context.resources, key) if key else None)
        # Without a token GitHub allows 60 requests an hour.
        every = max(float(step.get("poll_seconds") or 60), 5.0 if key or github_token else 120.0)
    try:
        begun = _start_claude_task(found.group(0), token, text, context, label)
        run_url = begun.get("claude_code_session_url")
        context.log.info(f"[{label}] started in Claude: {run_url}")
        result = {"op": "claude_cloud_task", "claude_run_url": run_url, "claude_run_id": begun.get("claude_code_session_id"), "n_llm_calls": 0,
                  "cost_usd": None, "on_claude_plan": True, "materialized_at": materialized_at}
        if files is None:
            context.log.warning(f"[{label}] Claude doesn't tell when it finishes or what it found. Set `result_repo` and `result_path` to wait for the file it saves.")
            return {**result, "text": f"Started in Claude: {run_url}", "finished": None, "latency_ms": int((time.time() - t0) * 1000)}
        limit = float(step.get("timeout_seconds") or 3600)
        # From here on a failure isn't tried again by itself: that would start the task a second time.
        while True:
            try:
                got = files.new(pattern)
            except PermissionError as e:
                raise dg.Failure(description=f"{e} The task did start: {run_url}", allow_retries=False) from None
            except requests.exceptions.RequestException as e:  # GitHub is away for a moment
                got = None
                context.log.warning(f"[{label}] GitHub couldn't be read, trying again: {type(e).__name__}")
            if got:
                break
            if time.time() - t0 + every > limit:
                missing = f"no new file {pattern!r} in {repo} ({files.branch}) after {limit / 60:g} minutes. See what it did: {run_url}"
                if step.get("on_no_result") == "continue":
                    context.log.warning(f"[{label}] {missing}")
                    return {**result, "text": "", "finished": False, "result_files": [], "latency_ms": int((time.time() - t0) * 1000)}
                raise dg.Failure(description=f"claude_cloud_task: {missing}", allow_retries=False)
            time.sleep(every)
    finally:
        if files is not None:
            files.close()
    texts = got["texts"]
    answer = next(iter(texts.values())) if len(texts) == 1 else "\n\n".join(f"# {name}\n\n{body}" for name, body in texts.items())
    return {**result, "text": answer, "finished": True, "result_files": list(texts), "result_branch": got["branch"], "result_commit": got["commit"],
            "result_url": got["commit_url"], "latency_ms": int((time.time() - t0) * 1000)}


# ── opencode: the OpenCode installed on this machine does the step ─────

_OPENCODE_AGENT = "dagster_step"
# Settings of the person or of a session around it that would change what the step does.
_OPENCODE_ENV = ("OPENCODE_CONFIG", "OPENCODE_CONFIG_CONTENT", "OPENCODE_CONFIG_DIR", "OPENCODE_CONFIG_PROJECT_DISABLE", "OPENCODE_DISABLE_PROJECT_CONFIG",
                 "OPENCODE_DISABLE_CLAUDE_CODE", "OPENCODE_PASSWORD", "OPENCODE_SERVER_PASSWORD", "OPENCODE_SESSION_ID", "OPENCODE_SIMULATE")
# What people call a tool, and the name OpenCode's permissions have for it.
_OPENCODE_TOOLS = {"write": "edit", "patch": "edit", "bash": "shell"}


def _find_opencode(command: Optional[str]) -> str:
    """OpenCode's program, version 2 or later. An older one doesn't know the permissions this step sets, and would allow everything."""
    import shutil
    import subprocess

    found = shutil.which(command or "opencode")
    if not found and not command:
        home = os.path.expanduser("~")
        for folder in ((".opencode", "bin"), (".local", "bin"), (".npm-global", "bin"), (".bun", "bin")):
            for name in ("opencode", "opencode.exe", "opencode.cmd"):
                path = os.path.join(home, *folder, name)
                if not found and os.path.isfile(path):
                    found = path
    if not found:
        raise RuntimeError(
            f"opencode: {command or 'opencode'!r} was not found on this machine. Install OpenCode where this pipeline runs "
            "(`npm install -g @opencode/cli`, https://opencode.ai/docs), or set `opencode_command` to its full path."
        )
    said = subprocess.run([found, "--version"], capture_output=True, encoding="utf-8", errors="replace", timeout=60, stdin=subprocess.DEVNULL,
                          creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)).stdout
    version = re.search(r"(\d+)\.\d+\.\d+", said or "")
    if not version or int(version.group(1)) < 2:
        raise RuntimeError(f"opencode: this step needs OpenCode 2 or later, and {found} is {version.group(0) if version else 'another program'}. "
                           "Install it with `npm install -g @opencode/cli` (the package `opencode-ai` is the old version).")
    return found


def _opencode_rules(allowed: List[str], denied: List[str]) -> List[Dict[str, str]]:
    """OpenCode's permission rules. The last one that fits counts, so it starts with nothing allowed. Nothing is left to ask:
    nobody is there to answer."""
    def rule(tool: str, effect: str) -> Dict[str, str]:
        name, _, rest = tool.partition("(")
        name = name.strip()
        return {"action": _OPENCODE_TOOLS.get(name, name), "resource": rest.rstrip()[:-1].strip() if rest.rstrip().endswith(")") else "*", "effect": effect}

    rules = [rule("*", "deny")]
    for tool in allowed:
        rules.append(rule(tool, "allow"))
        if rules[-1]["action"] == "read" and rules[-1]["resource"] == "*":  # files with passwords only when they are named
            rules += [{"action": "read", "resource": "*.env", "effect": "deny"}, {"action": "read", "resource": "*.env.*", "effect": "deny"},
                      {"action": "read", "resource": "*.env.example", "effect": "allow"}]
    return rules + [rule(tool, "deny") for tool in denied]


def _opencode_config(step: dict, allowed: List[str], denied: List[str], servers: Dict[str, Dict[str, Any]], login: Dict[str, Any]) -> Dict[str, Any]:
    """The settings of this run. They come after the person's and the folder's own, so those can't allow more."""
    agent: Dict[str, Any] = {"mode": "primary", "description": "Does one step of a pipeline.", "permissions": _opencode_rules(allowed, denied)}
    if step.get("max_turns"):
        agent["steps"] = int(step["max_turns"])
    config: Dict[str, Any] = {"share": "disabled", "update": "disable", "snapshots": False, "agents": {_OPENCODE_AGENT: agent}}
    if login:
        provider, _, name = step["model"].partition("/")
        settings = {theirs: login[ours] for ours, theirs in (("api_key", "apiKey"), ("api_base", "baseURL")) if login.get(ours)}
        config["providers"] = {provider: {"settings": settings}}
        if login.get("api_base"):  # an address of one's own: OpenCode can't know which models it has
            config["providers"][provider]["models"] = {name.split("#", 1)[0]: {}}
            if provider not in ("anthropic", "openai", "google"):  # those keep their own format
                config["providers"][provider]["package"] = "@opencode/ai/providers/openai-compatible"
    if servers:
        config["mcp"] = {"servers": {}}
        for name, cfg in servers.items():
            if cfg["type"] == "stdio":
                entry = {"type": "local", "command": [cfg["command"], *cfg["args"]], "environment": cfg["env"]}
            elif cfg["type"] == "sse":
                raise ValueError(f"opencode: tool server {name!r} has an /sse address, which OpenCode can't use. Give its streamable HTTP address (often /mcp).")
            else:
                entry = {"type": "remote", "url": cfg["url"], "headers": cfg["headers"], "oauth": False}
            config["mcp"]["servers"][name] = {**entry, "codemode": False}  # its tools by name, so each can be allowed
    return config


def _folder_files(folder: str) -> Dict[str, Tuple[int, int]]:
    """Size and time of each file, to see afterwards what changed. Not what tools keep for themselves."""
    skip, out = {".git", "node_modules", ".venv", "venv", "__pycache__", ".dagster"}, {}
    for where, folders, names in os.walk(folder):
        folders[:] = [d for d in folders if d not in skip]
        for name in names:
            path = os.path.join(where, name)
            try:
                info = os.stat(path)
            except OSError:
                continue
            out[os.path.relpath(path, folder).replace(os.sep, "/")] = (info.st_size, info.st_mtime_ns)
    return out


def _stop_opencode(proc) -> None:
    """Stop it and what it started. On Windows `opencode` can be a small script that starts the real program."""
    import subprocess

    if proc.poll() is not None:
        return
    if os.name == "nt":
        subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"], capture_output=True, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    else:
        proc.terminate()  # it then stops its own commands
        try:
            proc.wait(5)
        except subprocess.TimeoutExpired:
            pass
    if proc.poll() is None:
        proc.kill()


@_in_repository
def _do_opencode(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """One step done by the OpenCode installed on this machine, with the model the step names."""
    import subprocess
    import tempfile
    import threading

    materialized_at = _now_iso()
    label = f"opencode:{step.get('id', '?')}"
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    inputs = _resolve_inputs(step, state)
    prompt = _substitute_ports(step.get("prompt_template", "{text}").replace("{text}", src_text), inputs)
    instructions = _substitute_ports(step.get("system_prompt") or "", inputs)
    message = "\n\n".join(p for p in (instructions.strip(), prompt.strip(), _CHANGE.get()) if p)
    if not message:
        raise ValueError("opencode requires something to do: `system_prompt`, `prompt_template` or a source with text.")
    model = step["model"]
    if not all(model.partition("/")[::2]):
        raise ValueError(f"opencode: model {model!r} needs its provider in front, such as anthropic/claude-sonnet-5-5 or ollama/qwen3.")

    allowed = [str(t) for t in (step["allowed_tools"] if step.get("allowed_tools") is not None else ["read", "glob", "grep"])]
    servers = _claude_code_servers(step, context, "opencode")
    allowed += [f"{n}_*" for n in servers if not any(t.startswith(f"{n}_") for t in allowed)]
    denied = [str(t) for t in step.get("disallowed_tools") or []]
    policy = _pol()
    if policy is not None:
        policy.before_llm_call()
        refused = [t for t in allowed if not policy.tool_visible(t.split("(", 1)[0])]
        if refused:
            context.log.warning(f"[{label}] not given, the policy doesn't allow them: {refused}")
        allowed = [t for t in allowed if t not in refused]
        p = policy
        while p is not None:  # a whole tool server may be allowed while one of its tools is denied
            denied += [str(t) for t in p._sec("tools").get("deny") or []]
            p = p.parent

    key_var, base_var = step.get("api_key_env_var"), step.get("api_base_env_var")
    login = dict(_MODEL_LOGIN.get() or {}) if not (key_var or base_var) else {}
    if key_var:
        login["api_key"] = _require_env(key_var)
    if base_var:
        login["api_base"] = _require_env(base_var)
    if login.get("api_base"):
        _pol_url(login["api_base"])

    folder = step.get("working_directory")
    if folder and not os.path.isdir(folder):
        raise ValueError(f"opencode: working_directory {folder!r} doesn't exist on this machine.")
    can_change = any(r["effect"] == "allow" and r["action"] not in ("read", "glob", "grep", "webfetch", "websearch") for r in _opencode_rules(allowed, []))
    if folder and not step.get("repository"):
        _pol_path(folder, "read")
        if can_change:
            _pol_path(folder, "write")
    before = _folder_files(folder) if folder and can_change else None

    env = {k: v for k, v in _agent_env(step).items() if k.upper() not in _OPENCODE_ENV}
    env["OPENCODE_CONFIG_CONTENT"] = json.dumps(_opencode_config(step, allowed, denied, servers, login))
    if not step.get("use_project_settings"):
        env["OPENCODE_DISABLE_PROJECT_CONFIG"] = env["OPENCODE_DISABLE_CLAUDE_CODE"] = "1"
    cmd = [_find_opencode(step.get("opencode_command")), "run", "--standalone", "--format", "json", "--archived", "--agent", _OPENCODE_AGENT,
           "--model", model, "--title", f"Dagster: {step.get('id', 'step')}"]
    timeout, budget = float(step.get("timeout_seconds") or 1800), step.get("max_budget_usd")

    trajectory: List[Dict[str, Any]] = []
    texts: Dict[str, str] = {}
    last_message, problem, stop_reason = None, None, None
    cost, tokens_in, tokens_out, n_llm_calls = 0.0, 0, 0, 0
    late, over_budget = threading.Event(), False
    t0 = time.time()
    with tempfile.TemporaryDirectory(prefix="opencode_", ignore_cleanup_errors=True) as empty, \
            tempfile.TemporaryDirectory(prefix="opencode_", ignore_cleanup_errors=True) as private, tempfile.TemporaryFile() as errors:
        if not step.get("use_own_settings"):
            env["OPENCODE_CONFIG_DIR"] = private  # the person's sign-ins are kept elsewhere, and still count
        _prepare(step, folder or empty, context)
        if before is not None and step.get("setup_command"):
            before = _folder_files(folder)
        proc = subprocess.Popen(cmd, cwd=folder or empty, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors,
                                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))

        def _stop():
            late.set()
            _stop_opencode(proc)

        timer = threading.Timer(timeout, _stop)
        timer.daemon = True
        timer.start()
        try:
            try:
                proc.stdin.write(message.encode("utf-8"))
                proc.stdin.close()
            except OSError:  # it stopped early; its own error is reported below
                pass
            for raw in proc.stdout:
                try:
                    event = json.loads(raw)
                except ValueError:
                    continue
                if not isinstance(event, dict):
                    continue
                kind, part = event.get("type"), event.get("part") or {}
                if kind == "step_start":
                    n_llm_calls += 1
                    last_message = part.get("messageID")
                elif kind == "text":
                    last_message = part.get("messageID")
                    texts[last_message] = texts.get(last_message, "") + str(part.get("text") or "")
                elif kind == "tool_use":
                    did = part.get("state") or {}
                    entry = {"iteration": n_llm_calls, "phase": "tool_call", "tool_name": part.get("tool"), "tool_args": did.get("input")}
                    if did.get("status") == "error":
                        entry.update(phase="tool_call_error", error=str(did.get("error"))[:600])
                    else:
                        entry.update(tool_result_preview=str(did.get("output") or "")[:600], tool_result_chars=len(str(did.get("output") or "")))
                    trajectory.append(entry)
                    _note_tool_call()
                    context.log.info(f"[{label}] {part.get('tool')}")
                elif kind == "step_finish":
                    used = part.get("tokens") or {}
                    cache = used.get("cache") or {}
                    tokens_in += sum(int(n or 0) for n in (used.get("input"), cache.get("read"), cache.get("write")))
                    tokens_out += sum(int(n or 0) for n in (used.get("output"), used.get("reasoning")))
                    cost += float(part.get("cost") or 0)
                    stop_reason = part.get("reason")
                    if budget and cost > float(budget):
                        over_budget = True
                        break
                elif kind == "error":
                    problem = str((event.get("error") or {}).get("message") or event.get("error"))
            if not over_budget:
                proc.wait()
        finally:
            timer.cancel()
            _stop_opencode(proc)
            proc.wait()
            proc.stdout.close()
        errors.seek(0)
        stderr = errors.read().decode("utf-8", "replace").strip()

    if n_llm_calls:
        _note_spend(cost, tokens_in + tokens_out)
        if policy is not None:
            policy.after_llm_call(cost, tokens_in + tokens_out, model)
    if over_budget:
        raise RuntimeError(f"opencode: it reached `max_budget_usd`: ${cost:.4f} so far.")
    if late.is_set():
        raise RuntimeError(f"opencode: stopped after {timeout:g} seconds without an answer (`timeout_seconds`). It had used {len(trajectory)} tool(s).")
    if problem or proc.returncode:
        raise RuntimeError(f"opencode: {problem or f'it stopped with exit code {proc.returncode}. {stderr[-600:]}'.strip()}")
    text = texts.get(last_message, "").strip()
    if not text:
        raise RuntimeError(f"opencode: it finished without an answer. {stderr[-600:]}".strip())
    refused = sorted({str(t["tool_name"]) for t in trajectory if t["phase"] == "tool_call_error"
                      and re.match(r"Permission denied|No tool named|This non-interactive run cannot ask", t["error"])})
    if refused:
        context.log.warning(f"[{label}] it asked for something it wasn't given: {refused}. Add it to `allowed_tools` if it needs it.")
    for name in servers:  # OpenCode goes on without a server that doesn't start, and doesn't say so
        if not any(str(t["tool_name"]).startswith(f"{name}_") for t in trajectory):
            context.log.warning(f"[{label}] it used no tool of the tool server {name!r}. If it should have, check that the server starts, "
                                "and name the tool in `required_tool_calls` so that the step fails without it.")

    result = {
        "text": text,
        "op": "opencode",
        "model": model,
        "n_llm_calls": n_llm_calls,
        "n_tool_calls": len(trajectory),
        "stop_reason": stop_reason,
        "cost_usd": round(cost, 6),
        "latency_ms": int((time.time() - t0) * 1000),
        "tokens_in": tokens_in or None,
        "tokens_out": tokens_out or None,
        "tokens_total": (tokens_in + tokens_out) or None,
        "tool_call_trace": trajectory,
        "tools_refused": refused,
        "materialized_at": materialized_at,
    }
    if before is not None:
        after = _folder_files(folder)
        changed = sorted(f for f in before.keys() | after.keys() if before.get(f) != after.get(f))
        result["n_files_changed"] = len(changed)
        result["files_changed"] = [{"file": f, "change": "added" if f not in before else "removed" if f not in after else "changed"} for f in changed[:200]]
    required = step.get("required_tool_calls")
    if required:
        # A tool that failed or was refused didn't do its job.
        called = [(str(t["tool_name"]), str(t["tool_name"])) for t in trajectory if t["phase"] == "tool_call"]
        for name in servers:  # a server's tool also by its own name
            called += [(c[len(name) + 1:], c) for c, _ in list(called) if c.startswith(f"{name}_")]
        missing = _missing_required_tool_groups(called, required)
        result["required_tools_missing"] = missing
        if missing:
            raise RuntimeError(f"opencode: it finished without using {'; '.join(' or '.join(m) if isinstance(m, list) else m for m in missing)}. Its answer: {text[:400]}")
    return result


# ── codex and vibe: OpenAI's Codex or Mistral's Vibe on this machine does the step ─────

# Settings of the person or of a session around it that would change what the step does.
_VIBE_ENV = ("VIBE_ENABLED_TOOLS", "VIBE_DISABLED_TOOLS", "VIBE_DEFAULT_AGENT", "VIBE_DEFAULT_APPROVAL_POLICY", "VIBE_CWD", "VIBE_SESSION")
_CODEX_SANDBOX = {"read": "read-only", "change": "workspace-write"}
_CODEX_WORK = {"command_execution": "shell", "file_change": "edit", "web_search": "web_search"}


def _find_codex(command: Optional[str]) -> List[str]:
    """How Codex is started here: the program, or Node with its script. npm's codex.cmd garbles quotes on Windows, so it is passed over."""
    import shutil

    found = shutil.which(command or "codex")
    if found and found.lower().endswith((".cmd", ".bat", ".ps1")):
        script, node = os.path.join(os.path.dirname(found), "node_modules", "@openai", "codex", "bin", "codex.js"), shutil.which("node")
        if node and os.path.isfile(script):
            return [node, script]
    if not found and not command:
        try:
            from codex_cli_bin import bundled_codex_path  # pip install openai-codex-cli-bin
            found = str(bundled_codex_path())
        except ImportError:
            pass
    if not found:
        raise RuntimeError(f"codex: {command or 'codex'!r} was not found on this machine. Install Codex where this pipeline runs "
                           "(`pip install openai-codex-cli-bin` or `npm install -g @openai/codex`), or set `codex_command` to its full path.")
    return [found]


def _find_vibe(command: Optional[str]) -> List[str]:
    import shutil

    found = shutil.which(command or "vibe") or (None if command else shutil.which("vibe", path=os.path.join(os.path.expanduser("~"), ".local", "bin")))
    if not found:
        raise RuntimeError(f"vibe: {command or 'vibe'!r} was not found on this machine. Install Mistral Vibe where this pipeline runs "
                           "(`uv tool install mistral-vibe`), or set `vibe_command` to its full path.")
    return [found]


def _codex_servers(servers: Dict[str, Dict[str, Any]], env: Dict[str, str], allowed: List[str]) -> List[str]:
    """This project's tool servers as Codex settings. Other programs can read a command line, so secrets go by the name of a variable."""
    out: List[str] = []
    text = lambda v: json.dumps(v, ensure_ascii=False)  # also how TOML writes strings and lists of them
    given: Dict[str, str] = {}
    for name, cfg in servers.items():
        parts = {"required": "true", "default_tools_approval_mode": text("approve")}
        named = [t.split("__", 1)[1] for t in allowed if t.startswith(f"{name}__")]
        if named and "*" not in named:
            parts["enabled_tools"] = text(named)
        if cfg["type"] == "stdio":
            for k, v in cfg["env"].items():
                if given.setdefault(k, v) != v:
                    raise ValueError(f"codex: two tool servers want a different {k}. Codex can only give them the same one.")
                env[k] = v
            parts.update(command=text(cfg["command"]), args=text(cfg["args"]), env_vars=text(sorted(cfg["env"])))
        elif cfg["type"] == "sse":
            raise ValueError(f"codex: tool server {name!r} has an /sse address, which Codex can't use. Give its streamable HTTP address (often /mcp).")
        else:
            headers = []
            for n, (header, value) in enumerate(cfg["headers"].items()):
                variable = f"STEP_{re.sub(r'[^A-Za-z0-9]', '_', name).upper()}_TOKEN_{n}"
                env[variable] = value
                headers.append(f"{text(header)}={text(variable)}")
            parts.update(url=text(cfg["url"]), env_http_headers="{" + ",".join(headers) + "}")
        out += ["-c", f"mcp_servers.{name}={{" + ",".join(f"{k}={v}" for k, v in parts.items()) + "}"]
    return out


def _codex_event(event: Dict[str, Any], seen: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Take in one line of `codex exec --json`. Gives back the tool it tells about, if any."""
    kind, item = event.get("type"), event.get("item") or {}
    if kind == "turn.completed":
        used = event.get("usage") or {}
        seen["tokens_in"] += int(used.get("input_tokens") or 0)
        seen["tokens_out"] += int(used.get("output_tokens") or 0)
        seen["ended"] = True
    elif kind == "turn.failed":
        seen["problem"] = str((event.get("error") or {}).get("message") or event.get("error"))
    elif kind == "error":  # also said of a hiccup it gets over by itself
        seen["last_error"] = str(event.get("message"))
    elif kind == "item.completed" and item.get("type") == "agent_message":
        seen["text"] = str(item.get("text") or "")
    elif kind == "item.completed" and item.get("type") == "mcp_tool_call":
        result = "\n".join(str(c.get("text") or "") for c in (item.get("result") or {}).get("content") or [] if isinstance(c, dict))
        error = (item.get("error") or {}).get("message") if item.get("error") else (result or "failed") if item.get("status") == "failed" else None
        return {"tool_name": f"{item.get('server')}_{item.get('tool')}", "tool_args": item.get("arguments"), "result": result, "error": error}
    elif kind == "item.completed" and item.get("type") in _CODEX_WORK:
        failed = item.get("status") in ("failed", "declined") or item.get("exit_code") not in (None, 0)
        said = str(item.get("aggregated_output") or "")
        return {"tool_name": _CODEX_WORK[item["type"]], "tool_args": {k: item[k] for k in ("command", "changes", "query") if item.get(k)}, "result": said,
                "error": (said or f"{item.get('status')}, exit code {item.get('exit_code')}") if failed else None}
    return None


def _vibe_event(event: Dict[str, Any], seen: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Take in one line of `vibe -p --output streaming`. Gives back the tool it tells about, if any."""
    if event.get("type") == "message" and event.get("role") == "assistant" and (event.get("outcome") or {}).get("type") != "discarded":
        text = "\n\n".join(str(c.get("text") or "") for c in event.get("content") or [] if isinstance(c, dict) and c.get("type") == "text")
        if text.strip():
            seen["text"] = text
    elif event.get("type") == "effect":
        detail, did = event.get("detail") or {}, event.get("state") or {}
        name = str(detail.get("toolName") or event.get("title") or "")
        if name == "run_typescript":
            return None  # how it calls its other tools: those are told by themselves
        # Named the way `allowed_tools` names them: read_file, shop_orders.
        name = name[len("file_system."):] if name.startswith("file_system.") else re.sub(r"^mcp_", "", name).replace(".", "_")
        error = (did.get("error") or {}).get("message") if did.get("status") != "completed" else None
        return {"tool_name": name, "tool_args": detail.get("input"), "result": str(did.get("outputText") or ""), "refused": (did.get("error") or {}).get("code") == "tool_denied",
                "error": error or (None if did.get("status") == "completed" else str(did.get("status")))}
    return None


@_in_repository
def _do_codex(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """One step done by OpenAI's Codex on this machine: on a ChatGPT plan when it is signed in, or with an API key."""
    policy = _pol()
    if policy is not None:
        p = policy
        while p is not None:
            if p._sec("tools").get("allow") is not None or p._sec("tools").get("deny"):
                raise ValueError("codex: this pipeline's policy limits tools, and Codex can't be held to that. Use claude_code, opencode or vibe for this step.")
            p = p.parent
    access = step.get("file_access") or "read"
    if os.name == "nt" and access == "change" and not step.get("use_own_settings"):
        # Seen with Codex 0.180: its first command never ends, and the step would wait until its time is up.
        raise ValueError("codex: `file_access: change` doesn't work on Windows without setup. Set up Codex's own protection there and set `use_own_settings: true`, "
                         "run this pipeline on Linux or a Mac, or use claude_code, opencode or vibe for this step.")
    env = _agent_env(step)
    if step.get("api_key_env_var"):
        env["CODEX_API_KEY"] = _require_env(step["api_key_env_var"])
    servers = _claude_code_servers(step, context, "codex")
    cmd = [*_find_codex(step.get("codex_command")), "exec", "--json", "--ephemeral", "--skip-git-repo-check", "--color", "never", "--sandbox", _CODEX_SANDBOX[access],
           "--web-search", "live" if step.get("web_search") else "disabled", "-c", 'approval_policy="never"']
    if not step.get("use_own_settings"):
        cmd += ["--ignore-user-config", "--ignore-rules"]
    if os.name == "nt" and not step.get("use_own_settings"):
        cmd += ["-c", 'windows.sandbox="unelevated"']  # the other kind waits for an administrator
    if access == "change" and step.get("network_access"):
        cmd += ["-c", "sandbox_workspace_write.network_access=true"]
    if step.get("model"):
        cmd += ["--model", str(step["model"])]
    if step.get("effort"):
        cmd += ["-c", f"model_reasoning_effort={json.dumps(step['effort'])}"]
    allowed = [str(t) for t in step.get("allowed_tools") or []]
    unknown = [t for t in allowed if t.split("__", 1)[0] not in servers or "*" in t.split("__", 1)[-1].rstrip("*")]
    if unknown:
        raise ValueError(f"codex: `allowed_tools` takes tools of its tool servers, as <server>__<tool>, and not {unknown}. What else Codex may do is in `file_access` and `web_search`.")
    cmd += _codex_servers(servers, env, allowed)
    return _run_agent_program("codex", step, state, context, cmd=[*cmd, "-"], env=env, on_event=_codex_event, servers=servers, can_change=access != "read")


@_in_repository
def _do_vibe(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """One step done by Mistral's Vibe on this machine, on the plan it is signed in to or with an API key."""
    import tempfile

    # Vibe calls a server's tool shop_orders; the other steps write shop__orders.
    ours = lambda tools: [str(t) if str(t).startswith("re:") else str(t).replace("__", "_", 1) for t in tools]
    allowed = ours(step["allowed_tools"] if step.get("allowed_tools") is not None else ["read_file"])
    servers = _claude_code_servers(step, context, "vibe")
    allowed += [f"{n}_*" for n in servers if not any(t.startswith(f"{n}_") for t in allowed)]
    denied = ours(step.get("disallowed_tools") or [])
    p = policy = _pol()
    if policy is not None:
        refused = [t for t in allowed if not policy.tool_visible(t)]
        if refused:
            context.log.warning(f"[vibe:{step.get('id', '?')}] not given, the policy doesn't allow them: {refused}")
        allowed = [t for t in allowed if t not in refused]
        while p is not None:  # a whole tool server may be allowed while one of its tools is denied
            denied += [str(t) for t in p._sec("tools").get("deny") or []]
            p = p.parent
    env = {k: v for k, v in _agent_env(step).items() if k.upper() not in _VIBE_ENV}
    if step.get("api_key_env_var"):
        env["MISTRAL_API_KEY"] = _require_env(step["api_key_env_var"])
    env["VIBE_MCP_SERVERS"] = json.dumps([
        {"name": n, "transport": "stdio", "command": c["command"], "args": c["args"], "env": c["env"]} if c["type"] == "stdio"
        else {"name": n, "transport": "streamable-http", "url": c["url"], "auth": {"type": "static", "headers": c["headers"]}} for n, c in servers.items()])
    if any(c["type"] == "sse" for c in servers.values()):
        raise ValueError("vibe: a tool server has an /sse address, which Vibe can't use. Give its streamable HTTP address (often /mcp).")
    with tempfile.TemporaryDirectory(prefix="vibe_", ignore_cleanup_errors=True) as report:
        # Everything that is allowed is allowed beforehand, as nobody is there to ask. The rest is refused all the same.
        cmd = [*_find_vibe(step.get("vibe_command")), "-p", "--output", "streaming", "--output-dir", report, "--auto-approve"]
        for tool in allowed or ["nothing_at_all"]:  # without a name every tool would be allowed
            cmd += ["--enabled-tools", tool]
        for tool in denied:
            cmd += ["--disabled-tools", tool]
        for flag, key in (("--model", "model"), ("--thinking", "effort"), ("--max-turns", "max_turns"), ("--max-price", "max_budget_usd")):
            if step.get(key):
                cmd += [flag, str(step[key])]
        if step.get("use_project_settings"):
            cmd.append("--trust")

        def finish(seen):
            try:
                with open(os.path.join(report, "export.json"), encoding="utf-8") as f:
                    said = json.load(f)
            except (OSError, ValueError):
                return
            used = said.get("usage") or {}
            seen.update(tokens_in=int(used.get("input_tokens") or 0), tokens_out=int(used.get("output_tokens") or 0), cost=said.get("cost_usd"), ended=True, stop_reason=said.get("outcome"))
            if said.get("outcome") != "finished":
                seen["problem"] = (said.get("error") or {}).get("message") or {
                    "price_limit": "it reached `max_budget_usd`.", "turn_limit": "it reached `max_turns`."}.get(said.get("outcome"), f"it stopped early: {said.get('outcome')}.")

        can_change = any(fnmatch.fnmatchcase(tool, t) or t.startswith("re:") for t in allowed for tool in ("write_file", "edit", "bash"))
        return _run_agent_program("vibe", step, state, context, cmd=cmd, env=env, on_event=_vibe_event, servers=servers, can_change=can_change, finish=finish)


# ── hermes: Nous Research's Hermes Agent does the step, on this machine or on a server of its own ─────

# The variable each provider's key is looked for in, by Hermes' name for the provider.
_HERMES_KEYS = {"anthropic": "ANTHROPIC_API_KEY", "openai-api": "OPENAI_API_KEY", "openrouter": "OPENROUTER_API_KEY", "gemini": "GEMINI_API_KEY",
                "xai": "XAI_API_KEY", "deepseek": "DEEPSEEK_API_KEY"}
_HERMES_ON_SERVER = ("allowed_tools", "mcp_servers", "working_directory", "repository", "setup_command", "env_vars", "max_turns", "use_own_settings",
                     "api_key_env_var", "api_base_env_var", "hermes_command")
_HERMES_ENDED = ("completed", "failed", "cancelled", "interrupted")


def _find_hermes(command: Optional[str]) -> List[str]:
    found = shutil.which(command or "hermes") or (None if command else shutil.which("hermes", path=os.path.join(os.path.expanduser("~"), ".local", "bin")))
    if not found:
        raise RuntimeError(f"hermes: {command or 'hermes'!r} was not found on this machine. Install Hermes Agent where this pipeline runs, set `hermes_command` "
                           "to its full path, or name the address of a Hermes server in `server_url_env_var`.")
    return [found]


def _hermes_tool(name: Any) -> str:
    """Named as in the vibe step: mcp__shop__orders is shop_orders."""
    name = str(name or "")
    return name[len("mcp__"):].replace("__", "_", 1) if name.startswith("mcp__") else name


def _hermes_refused(said: str) -> bool:
    return bool(re.match(r'\s*(\{\s*"error"\s*:\s*")?BLOCKED\b', said))


def _hermes_event(event: Dict[str, Any], seen: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Take in one line of `hermes chat --format stream-json`. Gives back the tool it tells about, if any."""
    kind = event.get("type")
    if kind == "tool_use":
        seen.setdefault("asked", {})[event.get("tool_call_id") or event.get("name")] = event.get("input")
    elif kind == "tool_result":
        said = str(event.get("output") or "")
        return {"tool_name": _hermes_tool(event.get("name")), "tool_args": seen.get("asked", {}).get(event.get("tool_call_id") or event.get("name")), "result": said,
                "refused": _hermes_refused(said), "error": (said or "it failed") if event.get("is_error") or _hermes_refused(said) else None}
    elif kind == "result":
        used = event.get("tokens") or {}
        seen.update(text=str(event.get("text") or ""), tokens_in=int(used.get("input") or 0), tokens_out=int(used.get("output") or 0), ended=True)
        if event.get("exit_code"):
            error = str(event.get("error") or "")
            seen["problem"] = ("it doesn't know one of the tools in `allowed_tools`. `hermes tools list` shows what it has." if error == "invalid_params" else
                               "it has no AI to work with, or can't sign in to it. Run `hermes model` on this machine once, or give this step a key: `api_key_env_var`, `provider` and `model`."
                               if error == "credentials or agent init failed" else error
                               or ("it reached `max_turns`." if "iteration limit" in seen["text"] else f"it stopped before it was done. {seen['text'][:400]}".strip()))
    return None


def _hermes_settings(step: dict, servers: Dict[str, Dict[str, Any]], env: Dict[str, str], allowed: List[str]) -> Dict[str, Any]:
    """The settings of a Hermes that is only for this step. Secrets go by variable, not in the file."""
    provider, count = step.get("provider"), 0

    def secret(value: Any) -> str:
        nonlocal count
        count += 1
        env[f"STEP_SECRET_{count}"] = str(value)
        return f"${{STEP_SECRET_{count}}}"

    if not step.get("model"):
        raise ValueError("hermes: with `api_key_env_var` or `api_base_env_var`, name the `model` too.")
    model: Dict[str, Any] = {"default": str(step["model"])}
    if step.get("api_base_env_var"):
        base = _require_env(step["api_base_env_var"])
        _pol_url(base)
        model.update(provider="custom", base_url=base, api_key=secret(_require_env(step["api_key_env_var"]) if step.get("api_key_env_var") else "none"))
    elif provider not in _HERMES_KEYS:
        raise ValueError(f"hermes: with `api_key_env_var`, `provider` has to be one of {', '.join(_HERMES_KEYS)}. For another one, put its address in `api_base_env_var`.")
    else:
        model["provider"] = provider
        env[_HERMES_KEYS[provider]] = _require_env(step["api_key_env_var"])
    out: Dict[str, Any] = {}
    for name, c in servers.items():
        only = [t.split("__", 1)[1] for t in allowed if t.startswith(f"{name}__")]
        tools: Dict[str, Any] = {"resources": False, "prompts": False}
        if only and "*" not in only:
            if any("*" in t for t in only):
                raise ValueError(f"hermes: name the tools of {name!r} in full in `allowed_tools`, or all of them as {name}__*.")
            tools["include"] = only
        out[name] = {"tools": tools, **({"command": c["command"], "args": c["args"], "env": {k: secret(v) for k, v in c["env"].items()}} if c["type"] == "stdio" else
                                        {"url": c["url"], "headers": {k: secret(v) for k, v in c["headers"].items()}, **({"transport": "sse"} if c["type"] == "sse" else {})})}
    # Nobody is there to ask: what would need a yes is refused. Its tools are given by name, not behind a search.
    return {"model": model, "mcp_servers": out, "approvals": {"mode": "manual", "single_query_mode": "deny"}, "tools": {"tool_search": {"enabled": "off"}}}


@_in_repository
def _do_hermes(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """One step done by Hermes Agent: the one signed in on this machine, one with a key of its own, or one on a server."""
    import subprocess
    import tempfile

    p = _pol()
    while p is not None:
        if p._sec("tools").get("allow") is not None or p._sec("tools").get("deny"):
            raise ValueError("hermes: this pipeline's policy limits tools, and Hermes can't be held to that. Use claude_code, opencode or vibe for this step.")
        p = p.parent
    if step.get("server_url_env_var"):
        return _ask_hermes_server(step, state, context)
    own = bool(step.get("api_key_env_var") or step.get("api_base_env_var"))
    if not own and (step.get("mcp_servers") or step.get("_pull_requests")):
        raise ValueError("hermes: tool servers of this project and pull requests need a Hermes with a key of its own: set `api_key_env_var`, `provider` and `model`. "
                         "The Hermes signed in on this machine uses the tool servers added to it: name those in `allowed_tools`.")
    if not own and step.get("env_vars") is not None:
        # It works in a program of its own that may be running already, with that program's variables.
        raise ValueError("hermes: `env_vars` needs a Hermes with a key of its own: set `api_key_env_var`, `provider` and `model`.")
    if own and step.get("use_own_settings"):
        raise ValueError("hermes: `use_own_settings` is for the Hermes signed in on this machine, so leave out `api_key_env_var` and `api_base_env_var`.")
    servers = _claude_code_servers(step, context, "hermes")
    allowed = [str(t) for t in (step["allowed_tools"] if step.get("allowed_tools") is not None else ["web"])]
    groups = list(dict.fromkeys([t for t in allowed if "__" not in t] + list(servers)))
    unknown = [t for t in allowed if "__" in t and t.split("__", 1)[0] not in servers]
    if unknown or any("," in t for t in allowed):
        raise ValueError(f"hermes: {unknown or allowed} in `allowed_tools` is not one of its groups of tools, such as web, file or terminal, nor <server>__<tool> of a server in `mcp_servers`.")
    # Settings of a session around it, such as one that approves everything, are not for this step.
    env = {k: v for k, v in _agent_env(step).items() if not k.upper().startswith("HERMES_") or (k.upper() == "HERMES_HOME" and not own)}
    cmd = [*_find_hermes(step.get("hermes_command")), "chat", "--query-file", "-", "--oneshot", "--format", "stream-json", "--source", "tool",
           "--toolsets", ",".join(groups or ["todo"])]  # with none named it would get all of them; this one only keeps a list
    if not step.get("use_own_settings"):
        cmd.append("--ignore-rules")
    for flag, key in (("--reasoning", "effort"), ("--max-turns", "max_turns"), *(() if own else (("--model", "model"), ("--provider", "provider")))):
        if step.get(key):
            cmd += [flag, str(step[key])]
    can_change = any(t in groups for t in ("file", "terminal", "code_execution"))
    go = lambda: _run_agent_program("hermes", step, state, context, cmd=cmd, env=env, on_event=_hermes_event, servers=servers, can_change=can_change)
    if not own:
        goes_on = "The Hermes signed in on this machine goes on with it by itself, and can't be told from here to stop. `hermes gateway stop --yes` on that machine ends all it is doing."
        try:
            return go()
        except RuntimeError as e:
            if ": stopped after " in str(e):
                raise RuntimeError(f"{e} {goes_on}") from e
            raise
        except BaseException as e:
            if not isinstance(e, Exception):  # the run was stopped
                context.log.warning(f"[hermes:{step.get('id', '?')}] {goes_on}")
            raise
    with tempfile.TemporaryDirectory(prefix="hermes_", ignore_cleanup_errors=True) as home:
        env.update(HERMES_HOME=home, HERMES_WRITE_SAFE_ROOT="")  # the folder it works in, once that is there
        with open(os.path.join(home, "config.yaml"), "w", encoding="utf-8") as f:
            json.dump(_hermes_settings(step, servers, env, allowed), f)
        try:
            return go()
        finally:  # it leaves a helper running, which would go on with work that was cut short
            try:
                subprocess.run([cmd[0], "gateway", "stop", "--yes"], env=env, stdin=subprocess.DEVNULL, capture_output=True, timeout=30, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            except (OSError, subprocess.TimeoutExpired) as e:
                context.log.warning(f"[hermes:{step.get('id', '?')}] its helper program may still be running for a few minutes: {type(e).__name__}")


def _ask_hermes_server(step: dict, state: Dict[str, Any], context) -> Dict[str, Any]:
    """Give the step's work to a Hermes server and follow it until it is done. Which tools it has is set there."""
    from urllib.error import HTTPError, URLError
    from urllib.request import HTTPRedirectHandler, Request, build_opener

    set_there = [k for k in _HERMES_ON_SERVER if step.get(k)]
    if set_there:
        raise ValueError(f"hermes: {', '.join(set_there)} can't be set for a Hermes server. It works with the tools, folder and settings it has there.")
    if step.get("provider") and not step.get("model"):
        raise ValueError("hermes: `provider` needs a `model`.")
    materialized_at, label = _now_iso(), f"hermes:{step.get('id', '?')}"
    base = _require_env(step["server_url_env_var"]).strip().rstrip("/")
    base = base[:-len("/v1")] if base.endswith("/v1") else base
    if not re.match(r"https?://", base):
        raise ValueError(f"hermes: {step['server_url_env_var']} has to hold a web address, such as http://my-server:8642.")
    _pol_url(base)
    headers = {"Content-Type": "application/json", "Authorization": f"Bearer {_require_env(step.get('server_key_env_var') or 'HERMES_SERVER_KEY')}"}
    body: Dict[str, Any] = {"input": _agent_message("hermes", step, state)}
    body.update({k: str(step[k]) for k in ("model", "provider") if step.get(k)})
    if step.get("effort"):
        body["model_options"] = {"reasoning_effort": str(step["effort"])}
    policy = _pol()
    if policy is not None:
        policy.before_llm_call()

    class Stay(HTTPRedirectHandler):  # the key is for this address only
        def redirect_request(self, *a, **k):
            return None

    opener, t0 = build_opener(Stay), time.time()
    timeout = float(step.get("timeout_seconds") or 1800)

    def ask(path: str, data: Any = None, extra: Optional[Dict[str, str]] = None, wait: float = 30):
        return opener.open(Request(f"{base}/v1/runs{path}", data=None if data is None else json.dumps(data).encode("utf-8"), headers={**headers, **(extra or {})}), timeout=wait)

    def told(e: HTTPError) -> str:
        try:
            said = json.loads(e.read().decode("utf-8", "replace"))
            said = (said.get("error") or {}).get("message") if isinstance(said.get("error"), dict) else said.get("error")
        except (ValueError, OSError, AttributeError):
            said = None
        if e.code in (401, 403):
            return "the Hermes server didn't accept the key. It is what API_SERVER_KEY is set to there."
        if e.code == 404:
            return f"there is no Hermes server at the address in {step['server_url_env_var']}."
        return f"the Hermes server answered {e.code}. {str(said or '')[:400]}".strip()

    once, run = {"Idempotency-Key": uuid.uuid4().hex}, None  # asking again after a lost answer doesn't start it twice
    for attempt in range(4):
        try:
            with ask("", body, once) as answer:
                run = str(json.loads(answer.read())["run_id"])
            break
        except HTTPError as e:
            why, again = told(e), e.code in (429, 502, 503, 504)
        except (URLError, OSError) as e:
            why, again = f"no answer from the Hermes server at the address in {step['server_url_env_var']}: {getattr(e, 'reason', e)}", True
        except (ValueError, KeyError, TypeError):
            why, again = f"what is at the address in {step['server_url_env_var']} is not a Hermes server.", False
        if not again or attempt == 3 or time.time() - t0 > timeout:
            raise RuntimeError(f"hermes: {why}")
        time.sleep(2 ** attempt)

    seen: Dict[str, Any] = {"text": "", "last_error": None, "cost": None, "stop_reason": None}
    trajectory: List[Dict[str, Any]] = []
    refused, had, short, lost, last = set(), set(), False, 0, {}

    def late() -> None:
        if time.time() - t0 > timeout:
            raise RuntimeError(f"hermes: stopped after {timeout:g} seconds without an answer (`timeout_seconds`). It had used {len(trajectory)} tool(s).")

    try:
        while True:
            late()
            try:
                with ask(f"/{run}/events", wait=45) as events:  # a sign of life comes every ten seconds
                    for raw in events:
                        late()
                        if not raw.startswith(b"data:"):
                            continue
                        try:
                            event = json.loads(raw[5:])
                        except ValueError:
                            continue
                        if not isinstance(event, dict) or event.get("seq") in had:
                            continue
                        if event.get("seq") is not None:
                            had.add(event["seq"])
                        short = short or bool(event.get("partial"))
                        if event.get("event") != "tool.completed":
                            continue
                        name, said = _hermes_tool(event.get("tool")), str(event.get("preview") or "")
                        entry = {"iteration": 1, "phase": "tool_call", "tool_name": name, "tool_args": None}
                        if event.get("error") or _hermes_refused(said):
                            entry.update(phase="tool_call_error", error=(said or "it failed")[:600])
                        else:
                            entry.update(tool_result_preview=said[:600], tool_result_chars=len(said))
                        if _hermes_refused(said):
                            refused.add(name)
                        trajectory.append(entry)
                        _note_tool_call()
                        context.log.info(f"[{label}] {name}")
            except (HTTPError, URLError, OSError):
                pass  # how it stands is asked below
            try:
                with ask(f"/{run}") as answer:
                    last = json.loads(answer.read())
                lost = 0
            except (HTTPError, URLError, OSError, ValueError) as e:
                lost += 1
                if lost > 5 or (isinstance(e, HTTPError) and e.code in (401, 403, 404)):
                    raise RuntimeError(f"hermes: the connection to the Hermes server was lost while it worked: {getattr(e, 'reason', e)}")
            status = last.get("status")
            if status in _HERMES_ENDED:
                break
            if status == "unknown":
                raise RuntimeError("hermes: the Hermes server restarted while it worked, so nobody knows how far it got. Check what it did before running this again.")
            if status == "waiting_for_approval":
                raise RuntimeError("hermes: it wants to do something that needs somebody's yes on the Hermes server, and nobody is there. Allow it in its settings, or ask for less.")
            time.sleep(2)
    except BaseException:  # also when the run is stopped in Dagster
        try:
            ask(f"/{run}/stop", {}, wait=10).close()
        except Exception:  # noqa: BLE001 -- it may be done by now
            context.log.warning(f"[{label}] the Hermes server couldn't be told to stop. It may still be working on {run}.")
        raise
    used, served = last.get("usage") or {}, (last.get("runtime") or {}).get("model") or None
    seen.update(text=str(last.get("output") or ""), tokens_in=int(used.get("input_tokens") or 0), tokens_out=int(used.get("output_tokens") or 0), stop_reason=last["status"])
    _note_spend(0.0, seen["tokens_in"] + seen["tokens_out"])
    if policy is not None:
        policy.after_llm_call(0.0, seen["tokens_in"] + seen["tokens_out"], served or step.get("model") or "hermes")
    if last["status"] != "completed" or short:
        error = last.get("error")
        why = (error.get("message") if isinstance(error, dict) else error) or ("it reached the most turns it may take there." if short else f"it was {last['status']} on the Hermes server.")
        raise RuntimeError(f"hermes: {why}")
    result = _agent_result("hermes", step, context, seen, trajectory, refused, {}, t0, materialized_at)
    return {**result, "model": served or result["model"], "hermes_run_id": run}


def _agent_message(op: str, step: dict, state: Dict[str, Any]) -> str:
    """What an agent's program is asked: the step's instructions, then what it works on."""
    source_id = step.get("source", _ROOT_SOURCE_ID)
    src_text = _get_source_text(state, source_id) if source_id else ""
    inputs = _resolve_inputs(step, state)
    prompt = _substitute_ports(step.get("prompt_template", "{text}").replace("{text}", src_text), inputs)
    message = "\n\n".join(p for p in (_substitute_ports(step.get("system_prompt") or "", inputs).strip(), prompt.strip(), _CHANGE.get()) if p)
    if not message:
        raise ValueError(f"{op} requires something to do: `system_prompt`, `prompt_template` or a source with text.")
    return message


def _run_agent_program(op: str, step: dict, state: Dict[str, Any], context, *, cmd: List[str], env: Dict[str, str], on_event, servers: Dict[str, Any],
                       can_change: bool, finish=None) -> Dict[str, Any]:
    """Start an agent's program with the step's work, follow what it prints, and make the step's result of it."""
    import subprocess
    import tempfile
    import threading

    materialized_at, label = _now_iso(), f"{op}:{step.get('id', '?')}"
    message = _agent_message(op, step, state)
    policy = _pol()
    if policy is not None:
        policy.before_llm_call()
    folder = step.get("working_directory")
    if folder and not os.path.isdir(folder):
        raise ValueError(f"{op}: working_directory {folder!r} doesn't exist on this machine.")
    if folder and not step.get("repository"):
        _pol_path(folder, "read")
        if can_change:
            _pol_path(folder, "write")
    before = _folder_files(folder) if folder and can_change else None
    timeout = float(step.get("timeout_seconds") or 1800)
    seen: Dict[str, Any] = {"text": "", "problem": None, "last_error": None, "tokens_in": 0, "tokens_out": 0, "cost": None, "ended": False, "stop_reason": None}
    trajectory: List[Dict[str, Any]] = []
    refused = set()
    late = threading.Event()
    t0 = time.time()
    with tempfile.TemporaryDirectory(prefix=f"{op}_", ignore_cleanup_errors=True) as empty, tempfile.TemporaryFile() as errors:
        _prepare(step, folder or empty, context)
        if before is not None and step.get("setup_command"):
            before = _folder_files(folder)
        if "HERMES_WRITE_SAFE_ROOT" in env:
            env = {**env, "HERMES_WRITE_SAFE_ROOT": os.path.realpath(folder or empty)}
        proc = subprocess.Popen(cmd, cwd=folder or empty, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors,
                                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))

        def _stop():
            late.set()
            _stop_opencode(proc)

        timer = threading.Timer(timeout, _stop)
        timer.daemon = True
        timer.start()
        try:
            try:
                proc.stdin.write(message.encode("utf-8"))
                proc.stdin.close()
            except OSError:  # it stopped early; its own error is reported below
                pass
            for raw in proc.stdout:
                try:
                    event = json.loads(raw)
                except ValueError:
                    continue
                did = on_event(event, seen) if isinstance(event, dict) else None
                if not did:
                    continue
                entry = {"iteration": 1, "phase": "tool_call", "tool_name": did["tool_name"], "tool_args": did["tool_args"]}
                if did["error"]:
                    entry.update(phase="tool_call_error", error=str(did["error"])[:600])
                else:
                    entry.update(tool_result_preview=did["result"][:600], tool_result_chars=len(did["result"]))
                if did.get("refused"):
                    refused.add(did["tool_name"])
                trajectory.append(entry)
                _note_tool_call()
                context.log.info(f"[{label}] {did['tool_name']}")
            proc.wait()
        finally:
            timer.cancel()
            _stop_opencode(proc)
            proc.wait()
            proc.stdout.close()
        errors.seek(0)
        stderr = errors.read().decode("utf-8", "replace").strip()
    if finish:
        finish(seen)

    tokens = seen["tokens_in"] + seen["tokens_out"]
    if seen["ended"]:
        _note_spend(seen["cost"] or 0.0, tokens)
        if policy is not None:
            policy.after_llm_call(seen["cost"] or 0.0, tokens, step.get("model") or op)
    if late.is_set():
        raise RuntimeError(f"{op}: stopped after {timeout:g} seconds without an answer (`timeout_seconds`). It had used {len(trajectory)} tool(s).")
    if seen["problem"] or proc.returncode:
        why = seen["problem"] or seen["last_error"] or f"it stopped with exit code {proc.returncode}. {stderr[-600:]}".strip()
        raise RuntimeError(f"{op}: {why}")
    result = _agent_result(op, step, context, seen, trajectory, refused, servers, t0, materialized_at, stderr)
    if before is not None:
        after = _folder_files(folder)
        changed = sorted(f for f in before.keys() | after.keys() if before.get(f) != after.get(f))
        result["n_files_changed"] = len(changed)
        result["files_changed"] = [{"file": f, "change": "added" if f not in before else "removed" if f not in after else "changed"} for f in changed[:200]]
    return result


def _agent_result(op: str, step: dict, context, seen: Dict[str, Any], trajectory: List[Dict[str, Any]], refused: set, servers: Dict[str, Any],
                  t0: float, materialized_at: str, stderr: str = "") -> Dict[str, Any]:
    """The step's result, from what an agent's program answered and used. Fails when it didn't answer or skipped a tool it had to use."""
    label, tokens = f"{op}:{step.get('id', '?')}", seen["tokens_in"] + seen["tokens_out"]
    text = seen["text"].strip()
    if not text:
        raise RuntimeError(f"{op}: it finished without an answer. {seen['last_error'] or stderr[-600:]}".strip())
    if refused:
        context.log.warning(f"[{label}] it asked for something it wasn't given: {sorted(refused)}. Add it to `allowed_tools` if it needs it.")
    for name in servers:
        if not any(str(t["tool_name"]).startswith(f"{name}_") for t in trajectory):
            context.log.warning(f"[{label}] it used no tool of the tool server {name!r}. If it should have, name the tool in `required_tool_calls` so that the step fails without it.")
    result = {
        "text": text, "op": op, "model": step.get("model"), "n_tool_calls": len(trajectory), "stop_reason": seen["stop_reason"], "cost_usd": seen["cost"],
        "latency_ms": int((time.time() - t0) * 1000), "tokens_in": seen["tokens_in"] or None, "tokens_out": seen["tokens_out"] or None, "tokens_total": tokens or None,
        "tool_call_trace": trajectory, "tools_refused": sorted(refused), "materialized_at": materialized_at,
    }
    if step.get("required_tool_calls"):
        # A tool that failed or was refused didn't do its job.
        called = [(str(t["tool_name"]), str(t["tool_name"])) for t in trajectory if t["phase"] == "tool_call"]
        for name in servers:  # a server's tool also by its own name
            called += [(c[len(name) + 1:], c) for c, _ in list(called) if c.startswith(f"{name}_")]
        missing = _missing_required_tool_groups(called, step["required_tool_calls"])
        result["required_tools_missing"] = missing
        if missing:
            raise RuntimeError(f"{op}: it finished without using {'; '.join(' or '.join(m) if isinstance(m, list) else m for m in missing)}. Its answer: {text[:400]}")
    return result


_OPS = {
    "llm_call": _do_llm_call,
    "route": _do_route,
    "conditional_route": _do_conditional_route,
    "debate": _do_debate,
    "critique_loop": _do_critique_loop,
    "synthesize": _do_synthesize,
    "mcp_call": _do_mcp_call,
    "tool_use_loop": _do_tool_use_loop,
    "claude_code": _do_claude_code,
    "claude_cloud_task": _do_claude_cloud_task,
    "opencode": _do_opencode,
    "codex": _do_codex,
    "vibe": _do_vibe,
    "hermes": _do_hermes,
    "handoff": _do_handoff,
    "map": _do_map,
    "extract": _do_extract,
    "classify": _do_classify,
    "reduce": _do_reduce,
    "self_reflect": _do_self_reflect,
    "sub_pipeline": _do_sub_pipeline,
    "filter": _do_filter,
    "group": _do_group,
    "agent_call": _do_agent_call,
    "delegate": _do_delegate,
    "invoke_component": _do_invoke_component,
    "verify": _do_verify,
    "eval": _do_eval,
    "best_of_n": _do_best_of_n,
    "cascade": _do_cascade,
    "plan": _do_plan,
    "decide": _do_decide,
    "approve": _do_approve,
}


def _build_step_metadata(
    aid: str, entry: Any, partition_key: Optional[str]
) -> Dict[str, Any]:
    """Shared metadata builder for both the single-op multi_asset path
    and the per-step-ops graph_multi_asset path — same fields, same
    Insights-friendly shape, same op-specific rich blobs. Keys are
    prefixed with `{aid}__` so a multi-asset materialization event
    surfaces per-asset fields without collision."""
    import dagster as dg  # local import so this helper is safe to call
    md: Dict[str, Any] = {}
    if not isinstance(entry, dict):
        return md
    text = entry.get("text", "")
    md[f"{aid}__text"] = dg.MetadataValue.md(text[:2000] if text else "_(empty)_")
    if entry.get("cost_usd") is not None:
        md[f"{aid}__cost_usd"] = dg.MetadataValue.float(float(entry["cost_usd"]))
    if entry.get("latency_ms") is not None:
        md[f"{aid}__latency_ms"] = dg.MetadataValue.int(int(entry["latency_ms"]))
    if entry.get("tokens_total") is not None:
        md[f"{aid}__tokens_total"] = dg.MetadataValue.int(int(entry["tokens_total"]))
    if entry.get("n_llm_calls") is not None:
        md[f"{aid}__n_llm_calls"] = dg.MetadataValue.int(int(entry["n_llm_calls"]))
    if entry.get("skill_load_count") is not None:
        md[f"{aid}__skill_load_count"] = dg.MetadataValue.int(int(entry["skill_load_count"]))
    if entry.get("model_fingerprint"):
        md[f"{aid}__model_fingerprint"] = dg.MetadataValue.text(str(entry["model_fingerprint"]))
    if entry.get("materialized_at"):
        try:
            md[f"{aid}__materialized_at"] = dg.MetadataValue.timestamp(
                datetime.fromisoformat(entry["materialized_at"])
            )
        except (TypeError, ValueError):
            md[f"{aid}__materialized_at"] = dg.MetadataValue.text(str(entry["materialized_at"]))
    if entry.get("op"):
        md[f"{aid}__op"] = dg.MetadataValue.text(str(entry["op"]))
    if partition_key is not None:
        md[f"{aid}__partition_key"] = dg.MetadataValue.text(str(partition_key))
    for k, v in entry.items():
        if k in ("text", "cost_usd", "latency_ms", "tokens_total",
                 "n_llm_calls", "skill_load_count", "model_fingerprint", "materialized_at", "op"):
            continue
        if k == "usage" and v is not None:
            md[f"{aid}__usage"] = dg.MetadataValue.json(v)
        elif k == "all_proposals" and v is not None:
            md[f"{aid}__proposals"] = dg.MetadataValue.json(v)
        elif k == "history" and v is not None:
            md[f"{aid}__history"] = dg.MetadataValue.json(v)
        elif k == "reasoning" and v:
            md[f"{aid}__reasoning"] = dg.MetadataValue.md(
                "\n\n---\n\n".join(f"**{r['model']}**\n\n{r['text']}" for r in v)[:20000]
            )
        elif k in ("policy_usage", "policy_violation_detail") and v:
            md[f"{aid}__{k}"] = dg.MetadataValue.json(v)
        elif k in _JSON_META_KEYS and v:
            md[f"{aid}__{k}"] = dg.MetadataValue.json(v)
        elif k == "tool_call_trace" and v is not None:
            md[f"{aid}__tool_call_trace"] = dg.MetadataValue.json(v)
        elif isinstance(v, (str, int, float, bool)):
            md[f"{aid}__{k}"] = dg.MetadataValue.text(str(v))
    return md


def _default_router_prompt(specialists: List[dict]) -> str:
    lines = [
        "You are a router. Read the user's input and call exactly ONE of the tools below — the one whose description best matches the input.",
        "",
        "Available specialists:",
    ]
    for s in specialists:
        lines.append(f"  - {s['name']}: {s['description']}")
    lines.append("")
    lines.append("Call the chosen specialist's tool. Do not answer the user's question yourself.")
    return "\n".join(lines)


def _substitute_system_prompt_ports(step: dict, state: Dict[str, Any]) -> dict:
    """Substitute the step's resolved `inputs:` ports into every nested `system_prompt` string. Leaves the step
    unchanged when it has no inputs, or when they don't resolve (the op itself reports that)."""
    if not step.get("inputs"):
        return step
    try:
        ports = _resolve_inputs(step, state)
    except ValueError:
        return step
    if not ports:
        return step

    def walk(obj: Any) -> Any:
        if isinstance(obj, list):
            return [walk(x) for x in obj]
        if isinstance(obj, dict):
            return {k: (_substitute_ports(v, ports) if k == "system_prompt" and isinstance(v, str) else walk(v))
                    for k, v in obj.items()}
        return obj

    return walk(step)


def _deep_apply_ctx_substitutions(
    obj: Any, partition_key: Optional[str], partition_fields: Optional[Dict[str, str]], run_input: Optional[str] = None
) -> Any:
    """Recursively substitute `{partition_key}` + `{partition.<name>}` + `{input}` in every
    string leaf of a step dict / list / scalar. Non-strings pass through
    unchanged. Port substitution (`{port_name}`) is NOT done here — it
    happens per-op after inputs are resolved."""
    if isinstance(obj, str):
        return _apply_ctx_substitutions(obj, partition_key, partition_fields, run_input)
    if isinstance(obj, list):
        return [_deep_apply_ctx_substitutions(x, partition_key, partition_fields, run_input) for x in obj]
    if isinstance(obj, dict):
        return {k: _deep_apply_ctx_substitutions(v, partition_key, partition_fields, run_input) for k, v in obj.items()}
    return obj


# ── Personas resolution ──────────────────────────────────────────────
#
# `personas:` is a top-level named-reusable-config block. Steps and
# sub-configs reference a persona by name (`persona: <name>`); the
# persona's fields are merged in at dispatch time. Inline fields on the
# step always win over persona-provided fields — the persona is a
# defaults-provider, not an override.
#
# Persona reference sites (recursive traversal):
#   step level: llm_call / classify / extract / reduce / self_reflect /
#               map / tool_use_loop
#   sub-config: route.router, route.specialists[*],
#               conditional_route.specialists[*],
#               debate.proposers[*], debate.arbitrator,
#               critique_loop.drafter, critique_loop.critic
#
# The bundle fields (all optional): model, api_key_env_var,
# api_base_env_var, system_prompt, temperature, max_tokens,
# reasoning_effort, thinking_budget, prompt_caching.

_PERSONA_FIELDS = (
    "model", "api_key_env_var", "api_base_env_var",
    "system_prompt", "temperature", "max_tokens",
    "reasoning_effort", "thinking_budget", "prompt_caching",
)


def _merge_persona(target: dict, persona: dict) -> dict:
    """Merge persona fields into `target`. Explicit inline fields on
    `target` win — persona is a defaults-provider. Non-persona fields on
    the persona bundle (e.g. accidentally-declared tools) are silently
    ignored so users can't stuff arbitrary things into a persona and
    have them leak into unrelated sub-configs."""
    merged = dict(target)
    for k in _PERSONA_FIELDS:
        if k in persona and merged.get(k) is None:
            merged[k] = persona[k]
    merged.pop("persona", None)  # consumed
    return merged


def _resolve_persona(node: Any, personas: Optional[Dict[str, Dict[str, Any]]]) -> Any:
    """Recursively walk a step dict, expanding `persona: <name>` references.
    Dicts and lists are traversed; scalars pass through."""
    if not personas:
        return node
    if isinstance(node, list):
        return [_resolve_persona(item, personas) for item in node]
    if not isinstance(node, dict):
        return node
    # Recurse first so nested `persona:` refs are handled at every level.
    walked = {k: _resolve_persona(v, personas) for k, v in node.items()}
    persona_name = walked.get("persona")
    if isinstance(persona_name, str):
        persona = personas.get(persona_name)
        if persona is None:
            raise ValueError(
                f"persona {persona_name!r} referenced but not declared in top-level "
                f"`personas:` block. Available: {sorted(personas.keys())}"
            )
        return _merge_persona(walked, persona)
    return walked


def _run_step(step: dict, state: Dict[str, Any], context) -> None:
    op = step.get("op")
    step_id = step.get("id")
    if not step_id:
        raise ValueError(f"every step must have an `id`; got {step!r}")
    if op not in _OPS:
        raise ValueError(f"unknown op: {op!r}. valid: {sorted(_OPS.keys())}")

    change = step.get("__change__")
    if change:
        step = {k: v for k, v in step.items() if k != "__change__"}  # kept apart, so that no {word} in it is filled in

    # A/B experiment: the run's assigned variant overrides the experimented steps ONLY (control = the step as configured).
    _exp = state.get("__experiment__")
    if _exp and step_id in (_exp.get("overrides") or {}):
        step = _apply_overrides(step, _exp["overrides"][step_id])

    # Expand `persona: <name>` references — step-level AND every sub-config.
    # Personas live in the reserved `__personas__` state entry, put there by
    # the compute fn before it starts running steps. Done BEFORE the run-context
    # substitutions below, so a persona's system_prompt gets them too.
    personas = state.get("__personas__")
    if personas:
        step = _resolve_persona(step, personas)

    # Apply run-context substitutions ({partition_key}, {partition.<name>}, {input}) to
    # every string in the step dict before dispatch. Port substitution
    # (`{port_name}`) still happens per-op since it needs resolved inputs.
    _ctx = _ctx_of(state)
    step = _deep_apply_ctx_substitutions(step, _ctx.get("partition_key"), _ctx.get("partition_fields"), _ctx.get("run_input"))

    when = step.get("when")
    if when:
        run_it, why = _when_ok(when, state)
        if not run_it:
            # A skip must never be mistaken for a real answer downstream (the bug this guards against: a
            # skipped step used to forward its upstream source's text UNCHANGED, as if it had actually run --
            # invisible both to a downstream step reading `.text` and to anyone reading the output). `on_skip`
            # (default 'marker') controls the shape; 'skipped'/'skip_reason' are always set either way so a
            # `when:` on THIS step's result can branch on the skip itself, regardless of which shape `text` took.
            on_skip = when.get("on_skip", "marker")
            if on_skip == "passthrough":
                try:
                    text = _get_source_text(state, step.get("source", _ROOT_SOURCE_ID))
                except ValueError:
                    text = ""
            elif on_skip == "empty":
                text = ""
            elif on_skip == "marker":
                text = json.dumps({"_skipped": True, "step_id": step_id, "reason": why})
            else:
                raise ValueError(f"when.on_skip must be 'marker' | 'empty' | 'passthrough'; got {on_skip!r}")
            context.log.info(f"[step {step_id!r}] op={op!r} SKIPPED ({why})")
            state[step_id] = {"text": text, "op": op, "skipped": True, "_skipped": True, "skip_reason": why,
                              "step_id": step_id, "n_llm_calls": 0, "materialized_at": _now_iso()}
            return

    # `{port_name}` in every system_prompt of the step (its own and its sub-configs': router, specialists,
    # proposers, arbitrator, drafter, critic, executor...), the same ports its prompt_template gets. Most ops
    # already substitute their own top-level system_prompt; this covers the rest (verify, sub-configs, personas).
    step = _substitute_system_prompt_ports(step, state)

    context.log.info(f"[step {step_id!r}] op={op!r}")

    # Spend accounting (always on, policy or not): this step's own counters; nested steps roll up into their parent.
    _parent_spend = _STEP_SPEND.get()
    _spend = _new_spend()
    _sp_token = _STEP_SPEND.set(_spend)
    _st_token = _STEP_STACK.set(_STEP_STACK.get() + (str(step_id),))

    # Agent policy (optional): installed for the duration of this step. Usage counters live in `state` (plain
    # dict) so budgets accumulate across steps -- including per-step ops, where state is passed between ops.
    policy_cfg = state.get("__policy__")
    step_policy_cfg = step.get("policy")
    p_token = None
    n_before = 0
    if policy_cfg or step_policy_cfg:
        _active = _pol()  # an enclosing scope (ingest/sinks body) already owns the run's counters: share them
        usage = state.setdefault("__policy_usage__", _active.usage if _active is not None else {})
        usage.setdefault("run_id", getattr(context, "run_id", None) or "local")
        usage.setdefault("partition_key", _ctx.get("partition_key"))
        policy = _Policy(policy_cfg, usage) if policy_cfg else None
        if step_policy_cfg:
            # A step can only be MORE restricted than the pipeline: every check passes the pipeline policy first.
            policy = _Policy(_validate_policy(step_policy_cfg, root=False), usage, parent=policy, scoped=True)
        n_before = len(usage["violations"])
        p_token = _ACTIVE_POLICY.set(policy)
    r_token = _REASONING_TRACE.set([])
    _notes = state.get("__context_notes__")
    cn_token = _CONTEXT_NOTES.set(_notes) if _notes else None
    ch_token = _CHANGE.set(change) if change else None
    fc_token = _CALLS_SETTING.set(_ctx["finished_calls"]) if _ctx.get("finished_calls") else None
    _connection = state.get("__llm_resource_key__")
    ml_token = None
    if _connection or _parent_spend is None:  # a nested step keeps what its pipeline set
        ml_token = _MODEL_LOGIN.set(_model_login(context, _connection) if _connection else None)
    _backups = state.get("__fallback_models__")
    bu_token = _BACKUPS.set(_backups) if _backups or _parent_spend is None else None
    try:
        result = _OPS[op](step, state, context)
        trace = _REASONING_TRACE.get()
    finally:
        _REASONING_TRACE.reset(r_token)
        if ch_token is not None:
            _CHANGE.reset(ch_token)
        if fc_token is not None:
            _CALLS_SETTING.reset(fc_token)
        if cn_token is not None:
            _CONTEXT_NOTES.reset(cn_token)
        if ml_token is not None:
            _MODEL_LOGIN.reset(ml_token)
        if bu_token is not None:
            _BACKUPS.reset(bu_token)
        if p_token is not None:
            _ACTIVE_POLICY.reset(p_token)
        _STEP_SPEND.reset(_sp_token)
        _STEP_STACK.reset(_st_token)
        # roll up even when the step failed: money spent by a failed attempt is still spent
        _tot = _spend_total(_spend)
        if _parent_spend is not None:
            with _SPEND_LOCK:
                for _k, _v in _tot.items():
                    _parent_spend["children"][_k] += _v
                _parent_spend["backups"] += _spend["backups"]
        else:
            if _spend["backups"]:
                state.setdefault("__backups__", {})[str(step_id)] = _spend["backups"]
            state.setdefault("__spend__", {})[str(step_id)] = _tot
    if isinstance(result, dict):
        result["agentic_spend"] = _tot
        if trace:
            result["reasoning"] = trace
            result["reasoning_chars"] = sum(len(r["text"]) for r in trace)
        if _notes:
            result["context_notes"] = _notes
        if policy_cfg or step_policy_cfg:
            u = state["__policy_usage__"]
            result["policy_violations"] = len(u["violations"]) - n_before
            result["policy_usage"] = {k: (round(u[k], 6) if k == "cost_usd" else u[k]) for k in ("llm_calls", "tool_calls", "tokens", "cost_usd")}
            if len(u["violations"]) > n_before:
                result["policy_violation_detail"] = u["violations"][n_before:]
    state[step_id] = result


# ── A/B experiments + generation receipts (optional `experiments:` / `receipts:`) ─────────────────────────────
#
# `receipts:` records ONE generation receipt per pipeline run (per partition) in a ContextReceiptStore resource: a synthetic item
# {item_id: "<asset>:<partition or run id>", source_asset_key: <first output asset>, source_code_version: <prompt version>}, so the
# store's `outcomes_by_code_version(asset)` separates prompt/model variants by real outcomes. `experiments:` splits traffic between
# the base config (control) and a candidate that overrides a few steps; the assignment is a pure function of (seed, unit key).

_RECEIPT_KEYS = {"resource_key", "caller_id", "policy_version", "fail_on_error", "outcome_signals"}
_EXPERIMENT_KEYS = {"name", "steps", "variants", "fraction", "seed", "unit", "min_outcomes", "margin", "window_days",
                    "resamples", "confidence", "bootstrap_seed", "promote_when", "max_samples"}
# What a variant may change on a step. `system` is accepted as an alias of `system_prompt`. api_key_env_var / api_base_env_var are
# allowed because a candidate on another provider needs its own credentials.
_OVERRIDE_KEYS = ("model", "prompt_template", "system_prompt", "temperature", "persona", "version", "max_tokens",
                  "api_key_env_var", "api_base_env_var")
_SIGNAL_DEFAULTS = {"approve": {"approved": 0.5, "rejected": -0.7, "timeout": None},
                    "verify": {"pass": 0.5, "fail": -0.7},
                    "eval": {"min": None, "max": None}}


def _is_num(v: Any) -> bool:
    return not isinstance(v, bool) and isinstance(v, (int, float))


def _norm_overrides(ov: Any, where: str) -> Dict[str, Any]:
    if not isinstance(ov, dict) or not ov:
        raise ValueError(f"{where}: must be a non-empty mapping of overrides ({', '.join(_OVERRIDE_KEYS)})")
    out: Dict[str, Any] = {}
    for k, v in ov.items():
        key = "system_prompt" if k == "system" else k
        if key not in _OVERRIDE_KEYS:
            raise ValueError(f"{where}: cannot override {k!r}; allowed: {', '.join(_OVERRIDE_KEYS)} (and `system` for system_prompt)")
        if key in out:
            raise ValueError(f"{where}: `system` and `system_prompt` are the same override; set one")
        if key == "temperature":
            if not _is_num(v) or v < 0:
                raise ValueError(f"{where}.temperature must be a number >= 0")
        elif key == "max_tokens":
            if isinstance(v, bool) or not isinstance(v, int) or v < 1:
                raise ValueError(f"{where}.max_tokens must be an integer >= 1")
        elif key == "version":
            if v is None or isinstance(v, (dict, list)) or not str(v).strip():
                raise ValueError(f"{where}.version must be a non-empty string")
        elif not isinstance(v, str) or not v.strip():
            raise ValueError(f"{where}.{key} must be a non-empty string")
        out[key] = v
    return out


def _apply_overrides(step: dict, overrides: Optional[Dict[str, Any]]) -> dict:
    """The step with a variant's overrides on top (a copy; the configured step is never mutated)."""
    return {**step, **overrides} if overrides else step


def _effective_steps(steps: List[Dict[str, Any]], exp_state: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The steps as THIS run executes them: the assigned variant's overrides applied to the experimented steps only."""
    ov = (exp_state or {}).get("overrides") or {}
    return [_apply_overrides(s, ov.get(s.get("id"))) if isinstance(s, dict) else s for s in steps]


def _experiment_assigned_candidate(exp: Dict[str, Any], unit_key: str) -> bool:
    """Pure function of (seed, experiment name, unit key): the same unit always lands on the same side. `fraction` of units
    get the candidate. (sha256 -> uniform [0, 1).)"""
    import hashlib
    u = int(hashlib.sha256(f"{exp.get('seed', 0)}|{exp['name']}|{unit_key}".encode("utf-8")).hexdigest()[:15], 16) / 16 ** 15
    return u < float(exp["fraction"])


def _combined_version(pv: Dict[str, Dict[str, str]], step_ids: List[str]) -> str:
    """One code version for several steps' prompt versions: the version itself for one step, else `id=version+id=version`."""
    if len(step_ids) == 1:
        return pv[step_ids[0]]["version"]
    return "+".join(f"{sid}={pv[sid]['version']}" for sid in step_ids)


def _pipeline_prompt_hash(pv: Dict[str, Dict[str, str]]) -> str:
    """Version of the WHOLE pipeline's prompts (every LLM step's version): the receipt code version when no experiment is active."""
    return "pp-" + _code_version({sid: v["version"] for sid, v in sorted(pv.items())})[:8]


def _variant_code_versions(steps: List[Dict[str, Any]], personas: Any, exp: Dict[str, Any]) -> Dict[str, str]:
    """{'control': cv, 'candidate': cv}: the combined prompt version of the experimented steps under each variant."""
    ids = list(exp["steps"])
    base = prompt_versions({"steps": steps, "personas": personas})
    cand_steps = _effective_steps(steps, {"overrides": exp["overrides"]})
    cand = prompt_versions({"steps": cand_steps, "personas": personas})
    return {"control": _combined_version(base, ids), "candidate": _combined_version(cand, ids)}


def _validate_experiments(experiments: Any, steps: List[Dict[str, Any]], personas: Any, partitioned: bool,
                          receipts: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Fail at build_defs on a malformed `experiments:` list. Returns the one normalized experiment (None = no experiment):
    the config plus `label` (the candidate variant's name), `overrides` ({step id: normalized overrides}) and `code_versions`."""
    if experiments is None or experiments == []:
        return None
    if not isinstance(experiments, list):
        raise ValueError("experiments must be a list (one experiment at a time is supported)")
    if len(experiments) > 1:
        raise ValueError("experiments: only one experiment at a time is supported (concurrent experiments would confound each other's outcomes)")
    exp = experiments[0]
    if not isinstance(exp, dict):
        raise ValueError("experiments[0] must be a mapping")
    where = "experiments[0]"
    unknown = set(exp) - _EXPERIMENT_KEYS
    if unknown:
        raise ValueError(f"{where}: unknown key(s) {sorted(unknown)}; valid keys: {sorted(_EXPERIMENT_KEYS)}")
    name = exp.get("name")
    if not isinstance(name, str) or not name.strip() or ":" in name:
        raise ValueError(f"{where}.name is required: a non-empty string without ':' (it is part of the receipt purpose 'experiment:<name>:<variant>')")
    where = f"experiment {name!r}"
    ids = exp.get("steps")
    if not isinstance(ids, list) or not ids or not all(isinstance(i, str) for i in ids) or len(set(ids)) != len(ids):
        raise ValueError(f"{where}.steps is required: a list of distinct step ids the variant may change")
    by_id = {s.get("id"): s for s in steps if isinstance(s, dict) and s.get("id")}
    base_pv = prompt_versions({"steps": steps, "personas": personas})
    for sid in ids:
        if sid not in by_id:
            raise ValueError(f"{where}.steps: unknown step id {sid!r}; steps: {sorted(by_id)}")
        if sid not in base_pv:
            raise ValueError(f"{where}.steps: step {sid!r} (op {by_id[sid].get('op')!r}) makes no LLM call, so there is no prompt or model to vary")
        if not _resolve_persona(by_id[sid], personas or {}).get("model"):
            raise ValueError(f"{where}.steps: step {sid!r} sets its model in a nested config (route/debate/...), not at the step's top level; "
                             "an override of the step's model/prompt would not change what is asked. Experiment on a single-model step "
                             "(llm_call, classify, extract, reduce, self_reflect, map, verify, eval, ...)")
    variants = exp.get("variants")
    if not isinstance(variants, dict) or len(variants) != 1:
        raise ValueError(f"{where}.variants must have exactly one candidate: {{<label>: {{<step id>: {{overrides}}}}}} (control is the base config)")
    label, per_step = next(iter(variants.items()))
    if not isinstance(label, str) or not label.strip() or ":" in label or label == "control":
        raise ValueError(f"{where}.variants: the candidate label must be a non-empty string without ':' and not 'control'")
    if not isinstance(per_step, dict) or not per_step:
        raise ValueError(f"{where}.variants.{label} must map step ids to overrides")
    overrides: Dict[str, Dict[str, Any]] = {}
    for sid, ov in per_step.items():
        if sid not in ids:
            raise ValueError(f"{where}.variants.{label}: step {sid!r} is not listed in `steps` {ids}; overrides apply ONLY to the named steps")
        overrides[sid] = _norm_overrides(ov, f"{where}.variants.{label}.{sid}")
        p = overrides[sid].get("persona")
        if p is not None and p not in (personas or {}):
            raise ValueError(f"{where}.variants.{label}.{sid}.persona {p!r} is not declared in `personas`; available: {sorted(personas or {})}")
    fr = exp.get("fraction")
    if not _is_num(fr) or not 0 < float(fr) <= 1:
        raise ValueError(f"{where}.fraction is required and must be a number in (0, 1]")
    for k in ("seed", "bootstrap_seed"):
        if exp.get(k) is not None and (isinstance(exp[k], bool) or not isinstance(exp[k], (int, str))):
            raise ValueError(f"{where}.{k} must be an int or a string")
    unit = exp.get("unit")
    if unit is not None and unit not in ("partition", "run"):
        raise ValueError(f"{where}.unit must be 'partition' or 'run'")
    if unit == "partition" and not partitioned:
        raise ValueError(f"{where}.unit is 'partition' but the pipeline is not partitioned; use unit: run")
    for k in ("min_outcomes", "window_days"):
        if exp.get(k) is not None and (not _is_num(exp[k]) or exp[k] <= 0):
            raise ValueError(f"{where}.{k} must be a positive number")
    for k in ("resamples", "max_samples"):
        if exp.get(k) is not None and (isinstance(exp[k], bool) or not isinstance(exp[k], int) or exp[k] < 100):
            raise ValueError(f"{where}.{k} must be an integer >= 100")
    if exp.get("confidence") is not None and (not _is_num(exp["confidence"]) or not 0 < float(exp["confidence"]) < 1):
        raise ValueError(f"{where}.confidence must be a number strictly between 0 and 1")
    if exp.get("margin") is not None and (not _is_num(exp["margin"]) or exp["margin"] < 0):
        raise ValueError(f"{where}.margin must be a number >= 0")
    pw = exp.get("promote_when")
    if pw is not None:
        if not isinstance(pw, dict) or set(pw) - {"confidence", "min_outcomes"}:
            raise ValueError(f"{where}.promote_when must be a mapping with only confidence / min_outcomes")
        if pw.get("confidence") is not None and (not _is_num(pw["confidence"]) or not 0 < float(pw["confidence"]) < 1):
            raise ValueError(f"{where}.promote_when.confidence must be a number strictly between 0 and 1")
        if pw.get("min_outcomes") is not None and (not _is_num(pw["min_outcomes"]) or pw["min_outcomes"] <= 0):
            raise ValueError(f"{where}.promote_when.min_outcomes must be a positive number")
    norm = {**exp, "label": label, "overrides": overrides, "unit": unit or ("partition" if partitioned else "run")}
    cvs = _variant_code_versions(steps, personas, norm)
    if cvs["control"] == cvs["candidate"]:
        raise ValueError(f"{where}.variants.{label} does not change the prompt version of {ids}: its overrides equal the base config, "
                         "so control and candidate would be the same recipe (set a different value, or a `version`)")
    norm["code_versions"] = cvs
    sig = (receipts or {}).get("outcome_signals")
    if sig:
        judged = {"verify": "verify", "eval": "eval"}
        for sid in ids:
            kind = judged.get(by_id[sid].get("op"))
            if kind and _norm_signals(sig).get(kind) is not None:
                raise ValueError(f"{where}.steps: step {sid!r} is a {kind} step whose result is an automatic outcome signal "
                                 f"(receipts.outcome_signals.{kind}); varying the judge would make the comparison circular")
    return norm


def _norm_signals(cfg: Any) -> Dict[str, Dict[str, Any]]:
    """`receipts.outcome_signals` -> {kind: mapping with defaults filled} for the enabled kinds. Raises on a malformed block."""
    if cfg is None or cfg is False:
        return {}
    where = "receipts.outcome_signals"
    if cfg is True:
        cfg = {k: True for k in _SIGNAL_DEFAULTS}
    if not isinstance(cfg, dict):
        raise ValueError(f"{where} must be true or a mapping with any of {sorted(_SIGNAL_DEFAULTS)}")
    unknown = set(cfg) - set(_SIGNAL_DEFAULTS)
    if unknown:
        raise ValueError(f"{where}: unknown key(s) {sorted(unknown)}; valid keys: {sorted(_SIGNAL_DEFAULTS)}")
    out: Dict[str, Dict[str, Any]] = {}
    for kind, sub in cfg.items():
        if sub is None or sub is False:
            continue
        if sub is True:
            sub = {}
        if not isinstance(sub, dict):
            raise ValueError(f"{where}.{kind} must be true or a mapping")
        bad = set(sub) - set(_SIGNAL_DEFAULTS[kind])
        if bad:
            raise ValueError(f"{where}.{kind}: unknown key(s) {sorted(bad)}; valid keys: {sorted(_SIGNAL_DEFAULTS[kind])}")
        merged = {**_SIGNAL_DEFAULTS[kind], **sub}
        for k, v in merged.items():
            if v is None:
                continue
            if not _is_num(v):
                raise ValueError(f"{where}.{kind}.{k} must be a number")
            if kind != "eval" and not -1 <= float(v) <= 1:
                raise ValueError(f"{where}.{kind}.{k} must be in [-1, 1] (a store outcome value)")
        if kind == "eval" and merged["min"] is not None and merged["max"] is not None and not merged["min"] < merged["max"]:
            raise ValueError(f"{where}.eval: min must be below max")
        out[kind] = merged
    return out


def _validate_receipts(cfg: Any, asset_name: str) -> Optional[Dict[str, Any]]:
    """Fail at build_defs on a malformed `receipts:` block (None = feature off). Returns the normalized config."""
    if cfg is None:
        return None
    where = f"AgenticPipelineComponent {asset_name!r}: receipts"
    if not isinstance(cfg, dict):
        raise ValueError(f"{where}: must be a mapping, got {type(cfg).__name__}")
    unknown = set(cfg) - _RECEIPT_KEYS
    if unknown:
        raise ValueError(f"{where}: unknown key(s) {sorted(unknown)}; valid keys: {sorted(_RECEIPT_KEYS)}")
    rk = cfg.get("resource_key")
    if not isinstance(rk, str) or not rk.strip():
        raise ValueError(f"{where}.resource_key is required (the key of a registered ContextReceiptStoreComponent resource)")
    for k in ("caller_id", "policy_version"):
        if cfg.get(k) is not None and (not isinstance(cfg[k], str) or not cfg[k].strip()):
            raise ValueError(f"{where}.{k} must be a non-empty string")
    if not isinstance(cfg.get("fail_on_error", False), bool):
        raise ValueError(f"{where}.fail_on_error must be a boolean")
    _norm_signals(cfg.get("outcome_signals"))
    return cfg


def _receipt_failed(state: Dict[str, Any], context, what: str, exc: Exception) -> None:
    if (state.get("__receipts__") or {}).get("fail_on_error"):
        raise exc
    context.log.warning(f"receipts: {what} failed ({type(exc).__name__}: {exc}); continuing without it")


def _init_experiment_and_receipt(state: Dict[str, Any], context, *, experiment: Optional[Dict[str, Any]],
                                 receipts: Optional[Dict[str, Any]], steps: List[Dict[str, Any]], personas: Any,
                                 asset_key: str, partition_key: Optional[str]) -> None:
    """Run start: assign the variant (a pure function of seed + unit key), then record the generation receipt. Puts two plain
    (picklable) dicts in `state`: `__experiment__` and `__receipts__`. A failed record never fails the run unless
    `receipts.fail_on_error`."""
    run_id = getattr(context, "run_id", None)
    pv = prompt_versions({"steps": steps, "personas": personas})
    exp_state: Optional[Dict[str, Any]] = None
    if experiment is not None:
        unit_key = str(partition_key) if experiment["unit"] == "partition" and partition_key is not None else str(run_id)
        cand = _experiment_assigned_candidate(experiment, unit_key)
        cvs = experiment["code_versions"]
        exp_state = {"name": experiment["name"], "variant": experiment["label"] if cand else "control", "is_candidate": cand,
                     "unit": experiment["unit"], "unit_key": unit_key, "overrides": experiment["overrides"] if cand else {},
                     "code_version": cvs["candidate" if cand else "control"]}
        state["__experiment__"] = exp_state
        context.log.info(f"[experiment {exp_state['name']!r}] {experiment['unit']} {unit_key!r} -> {exp_state['variant']}")
    if receipts is None:
        return
    code_version = exp_state["code_version"] if exp_state else _pipeline_prompt_hash(pv)
    rec: Dict[str, Any] = {"resource_key": receipts["resource_key"], "receipt_id": None, "code_version": code_version,
                           "fail_on_error": bool(receipts.get("fail_on_error", False)), "signals": _norm_signals(receipts.get("outcome_signals"))}
    state["__receipts__"] = rec
    unit = str(partition_key) if partition_key is not None else str(run_id)
    purpose = f"experiment:{exp_state['name']}:{exp_state['variant']}" if exp_state else "generation"
    try:
        store = getattr(context.resources, receipts["resource_key"])
        rec["receipt_id"] = store.record_retrieval(
            context_name=asset_key,
            items=[{"item_id": f"{asset_key}:{unit}", "source_asset_key": asset_key, "source_partition": partition_key,
                    "source_code_version": code_version, "rank": 1, "selection": "ranked"}],
            policy_version=receipts.get("policy_version"), caller_id=receipts.get("caller_id"), purpose=purpose,
            dagster_asset_key=asset_key, dagster_run_id=run_id, dagster_partition_key=partition_key)
    except Exception as exc:
        _receipt_failed(state, context, "recording the generation receipt", exc)


def _auto_signal(state: Dict[str, Any], context, step: dict, kind: str, **info: Any) -> None:
    """Map a pipeline event to an outcome on this run's generation receipt (opt-in `receipts.outcome_signals`). The outcome_ref is
    `auto:<step id>:<kind>`, so the same step recording twice (an op retry, a re-run from the failed op) supersedes instead of
    double counting. Never fails the run unless `receipts.fail_on_error`."""
    rec = state.get("__receipts__")
    if not rec or not rec.get("receipt_id"):
        return
    cfg = (rec.get("signals") or {}).get(kind)
    if cfg is None:
        return
    if kind == "approve":
        status = info["status"]
        if status == "approved":
            signal, value = "accepted", cfg["approved"]
        elif status == "rejected":
            signal, value = "escalated", cfg["rejected"]
        elif status in ("timeout_default_reject", "timeout_default_approve", "timeout_fail"):
            signal, value = "approval_timeout", cfg["timeout"]
        else:
            return  # still pending: nothing has been decided
    elif kind == "verify":
        signal, value = ("verify_passed", cfg["pass"]) if info["passed"] else ("verify_failed", cfg["fail"])
    else:
        lo = float(cfg["min"]) if cfg["min"] is not None else 1.0  # eval scores are 1..scale, never 0
        hi = float(cfg["max"]) if cfg["max"] is not None else float(info["scale"])
        signal, value = "eval_score", max(-1.0, min(1.0, 2.0 * (float(info["overall"]) - lo) / (hi - lo) - 1.0))
    if value is None:
        return
    try:
        getattr(context.resources, rec["resource_key"]).record_outcome(
            rec["receipt_id"], signal=signal, value=float(value), source=f"agentic_pipeline:{kind}",
            outcome_ref=f"auto:{step.get('id')}:{kind}")
    except Exception as exc:
        _receipt_failed(state, context, f"recording the {kind} outcome", exc)


def _experiment_metadata(state: Dict[str, Any]) -> Dict[str, Any]:
    md: Dict[str, Any] = {}
    exp, rec = state.get("__experiment__"), state.get("__receipts__")
    if exp:
        md["agentic_experiment"] = dg.MetadataValue.text(exp["name"])
        md["agentic_experiment_variant"] = dg.MetadataValue.text(exp["variant"])
        md["agentic_experiment_unit"] = dg.MetadataValue.text(f"{exp['unit']}:{exp['unit_key']}")
    if rec:
        md["agentic_receipt_code_version"] = dg.MetadataValue.text(rec["code_version"])
        md["receipt_id"] = dg.MetadataValue.text(rec["receipt_id"] or "unrecorded")
    return md


def _sink_path(path: str, state: Dict[str, Any], partition_key: Optional[str], partition_fields: Optional[Dict[str, Any]]) -> str:
    """Sink path with `{partition_key}` / `{partition.<name>}` / `{input}` and, when receipts are on, `{receipt_id}` (so downstream
    feedback can carry the id back to receipt_outcome_ingestion). A receipt that could not be recorded renders as 'unrecorded'."""
    out = _apply_ctx_substitutions(path, partition_key, partition_fields, _ctx_of(state).get("run_input"))
    rec = state.get("__receipts__")
    if rec is not None and isinstance(out, str) and "{receipt_id}" in out:
        out = out.replace("{receipt_id}", rec["receipt_id"] or "unrecorded")
    return out


def _sink_entry(entry: Any, state: Dict[str, Any]) -> Any:
    """What a json sink writes: the step's dict, plus `receipt_id` (and the experiment variant) when receipts are on."""
    rec, exp = state.get("__receipts__"), state.get("__experiment__")
    if isinstance(entry, dict) and (rec is not None or exp):
        extra: Dict[str, Any] = {}
        if rec is not None:
            extra["receipt_id"] = rec["receipt_id"]
        if exp:
            extra["experiment"] = exp["name"]
            extra["experiment_variant"] = exp["variant"]
        return {**entry, **extra}
    return entry


# BEGIN compare-recipes (inlined from assets/ai/rag_pipeline; keep identical -- see tests/test_experiments.py drift test)
def _bootstrap_diffs(live: List[float], cand: List[float], resamples: int, seed: Any) -> List[float]:
    """Sorted bootstrap distribution of mean(candidate) - mean(live): each side resampled independently with replacement."""
    import random
    rng = random.Random(seed)
    nl, nc = len(live), len(cand)
    diffs = [sum(rng.choices(cand, k=nc)) / nc - sum(rng.choices(live, k=nl)) / nl for _ in range(resamples)]
    diffs.sort()
    return diffs


def _subsample(values: List[float], max_samples: int, seed: Any, side: str) -> List[float]:
    """Deterministic (seeded, without replacement) subsample of at most ``max_samples`` values; unchanged when already small."""
    if len(values) <= max_samples:
        return values
    import random
    return random.Random(f"{seed}|subsample|{side}").sample(values, max_samples)


def _percentile_ci(diffs: List[float], confidence: float) -> Tuple[float, float]:
    """Two-sided percentile interval of an already sorted bootstrap distribution."""
    import math
    n = len(diffs)
    tail = (1.0 - confidence) / 2.0
    lo = min(n - 1, max(0, int(math.floor(tail * n))))
    hi = min(n - 1, max(0, int(math.ceil((1.0 - tail) * n)) - 1))
    return diffs[lo], diffs[hi]


def compare_recipes(samples: Optional[Dict[str, List[float]]], live: str, candidate: str,
                    min_outcomes: int = 10, margin: float = 0.05, *, resamples: int = 2000, confidence: float = 0.95,
                    seed: Any = 0, promote_when: Optional[Dict[str, Any]] = None, max_samples: int = 20000) -> Dict[str, Any]:
    """Judge a candidate recipe against the live one from `store.outcome_samples_by_code_version(...)`.

    `samples` maps code version -> one effective outcome per answered receipt. Fewer than `min_outcomes` on either side
    is `insufficient_evidence`. Otherwise a percentile bootstrap (`resamples` draws, each side resampled independently,
    RNG seeded by `seed` so the result is reproducible) gives a `confidence` interval [ci_low, ci_high] for
    diff = mean(candidate) - mean(live), and:

    - `candidate_better`: the interval excludes zero on the positive side (ci_low > 0) AND diff > margin.
    - `live_better`:      ci_high < 0 AND diff < -margin.
    - `inconclusive`:     anything else (a noisy gap, or a significant gap smaller than the margin).

    So `margin` is the smallest difference worth acting on and the interval says whether the difference is distinguishable
    from noise; both must hold. Zero-variance samples give a degenerate interval [diff, diff] (take that as "no observed
    noise", not proof). The bootstrap costs `resamples * (n_live + n_candidate)` pure-python draws, so a side with more than
    `max_samples` outcomes is first subsampled (seeded, without replacement) to `max_samples` for the interval only: `diff`, the means
    and `n_live` / `n_candidate` stay exact, and `subsampled` / `n_live_used` / `n_candidate_used` say what the interval used.
    `p_candidate_better` is the share of resamples where the candidate mean exceeds the live mean.
    `ready_to_promote` is only reported (never acted on): with `promote_when={confidence, min_outcomes}` it is true when,
    at that confidence and per-side count, the rule above gives `candidate_better`; without it, None."""
    def clean(cv):
        return [float(x) for x in ((samples or {}).get(cv) or []) if x is not None]
    lv, cd = clean(live), clean(candidate)
    out: Dict[str, Any] = {
        "verdict": "insufficient_evidence", "live_mean": sum(lv) / len(lv) if lv else None,
        "candidate_mean": sum(cd) / len(cd) if cd else None, "n_live": len(lv), "n_candidate": len(cd),
        "diff": None, "ci_low": None, "ci_high": None, "p_candidate_better": None,
        "confidence": float(confidence), "resamples": int(resamples), "ready_to_promote": None if not promote_when else False,
        "subsampled": False, "max_samples": int(max_samples), "n_live_used": len(lv), "n_candidate_used": len(cd)}
    if samples is None or len(lv) < min_outcomes or len(cd) < min_outcomes or not lv or not cd:
        return out
    lv_b, cd_b = _subsample(lv, int(max_samples), seed, "live"), _subsample(cd, int(max_samples), seed, "candidate")
    out.update(subsampled=len(lv_b) < len(lv) or len(cd_b) < len(cd), n_live_used=len(lv_b), n_candidate_used=len(cd_b))
    diffs = _bootstrap_diffs(lv_b, cd_b, int(resamples), seed)
    diff = round(out["candidate_mean"] - out["live_mean"], 9)

    def rule(conf: float) -> Tuple[str, float, float]:
        lo, hi = _percentile_ci(diffs, conf)
        v = "candidate_better" if lo > 0 and diff > margin else "live_better" if hi < 0 and diff < -margin else "inconclusive"
        return v, lo, hi
    verdict, lo, hi = rule(float(confidence))
    out.update(verdict=verdict, diff=diff, ci_low=round(lo, 9), ci_high=round(hi, 9),
               p_candidate_better=sum(1 for d in diffs if d > 0) / len(diffs))
    if promote_when:
        pc = float(promote_when.get("confidence", confidence))
        pm = int(promote_when.get("min_outcomes", min_outcomes))
        out["ready_to_promote"] = bool(len(lv) >= pm and len(cd) >= pm and rule(pc)[0] == "candidate_better")
    return out
# END compare-recipes


def _variant_costs(context, asset_key: str, since_ts: float) -> Dict[str, Dict[str, Any]]:
    """Mean `agentic_cost_usd` per variant, read from the asset's recent materialization metadata (the pipeline totals live on the first
    emitted asset, which carries `agentic_experiment_variant`). {} when the instance cannot be read; never raises."""
    try:
        recs = context.instance.get_event_records(
            dg.EventRecordsFilter(event_type=dg.DagsterEventType.ASSET_MATERIALIZATION, asset_key=dg.AssetKey.from_user_string(asset_key),
                                  after_timestamp=since_ts), limit=20000, ascending=False)
        sums: Dict[str, List[float]] = {}
        for r in recs:
            m = r.asset_materialization.metadata if r.asset_materialization else {}
            if "agentic_experiment_variant" in m and "agentic_cost_usd" in m:
                sums.setdefault(str(m["agentic_experiment_variant"].value), []).append(float(m["agentic_cost_usd"].value))
        return {v: {"n": len(c), "mean": sum(c) / len(c)} for v, c in sums.items()}
    except Exception:
        return {}


def _build_experiment_check(experiment: Optional[Dict[str, Any]], receipts: Optional[Dict[str, Any]], asset_key: dg.AssetKey):
    """WARN check `experiment_verdict` (only when an experiment AND receipts are configured): candidate vs control by the real outcomes
    recorded on their generation receipts. Reports only; never promotes."""
    if experiment is None or receipts is None:
        return None
    rk = receipts["resource_key"]
    cvs = experiment["code_versions"]
    ak = asset_key.to_user_string()

    @dg.asset_check(asset=asset_key, name="experiment_verdict", required_resource_keys={rk},
                    description="A/B experiment: candidate vs control by the real outcomes on their generation receipts (bootstrap confidence "
                                "interval on the difference of mean outcomes per prompt version). Reports only; never promotes.")
    def experiment_verdict(context):
        from datetime import timedelta
        now = datetime.now(timezone.utc)
        since = (now - timedelta(days=float(experiment.get("window_days", 30)))).isoformat()
        store = getattr(context.resources, rk)
        md: Dict[str, Any] = {"experiment": dg.MetadataValue.text(experiment["name"]),
                              "control_code_version": dg.MetadataValue.text(cvs["control"]),
                              "candidate_code_version": dg.MetadataValue.text(cvs["candidate"]),
                              "candidate_label": dg.MetadataValue.text(experiment["label"])}
        if not hasattr(store, "outcome_samples_by_code_version"):
            md["verdict"] = dg.MetadataValue.text("insufficient_evidence")
            md["reason"] = dg.MetadataValue.text(
                f"the {rk!r} store has no outcome_samples_by_code_version (needed for the bootstrap interval); "
                "upgrade resources/context_receipt_store -- no verdict was computed")
            return dg.AssetCheckResult(passed=True, severity=dg.AssetCheckSeverity.WARN, metadata=md)
        samples = store.outcome_samples_by_code_version(ak, since)
        r = compare_recipes(samples, cvs["control"], cvs["candidate"],
                            min_outcomes=int(experiment.get("min_outcomes", 10)), margin=float(experiment.get("margin", 0.05)),
                            resamples=int(experiment.get("resamples", 2000)), confidence=float(experiment.get("confidence", 0.95)),
                            seed=experiment.get("bootstrap_seed", 0), promote_when=experiment.get("promote_when"),
                            max_samples=int(experiment.get("max_samples", 20000)))
        for k, v in r.items():
            k = k.replace("live_", "control_").replace("n_live", "n_control")
            md[k] = (dg.MetadataValue.bool(v) if isinstance(v, bool) else dg.MetadataValue.text(v) if isinstance(v, str)
                     else dg.MetadataValue.float(float(v)) if isinstance(v, float)
                     else dg.MetadataValue.int(v) if isinstance(v, int) else dg.MetadataValue.text("n/a"))
        costs = _variant_costs(context, ak, (now - timedelta(days=float(experiment.get("window_days", 30)))).timestamp())
        for side, label in (("control", "control"), ("candidate", experiment["label"])):
            if label in costs:
                md[f"{side}_cost_usd_mean"] = dg.MetadataValue.float(costs[label]["mean"])
                md[f"{side}_cost_usd_runs"] = dg.MetadataValue.int(costs[label]["n"])
        return dg.AssetCheckResult(passed=r["verdict"] != "live_better", severity=dg.AssetCheckSeverity.WARN, metadata=md)

    return experiment_verdict


# ── Component class ──────────────────────────────────────────────────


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


# ── Step models: a real discriminated union on `op` ──────────────────────────────────────────────────────────────────
#
# `steps` used to be `List[Dict[str, Any]]` -- free-form, so neither `dg`, the UI, nor an
# agent could know what any given `op` accepts without reading the README tables by hand.
# This makes `steps` a real `Annotated[Union[...], Field(discriminator="op")]` of 26 typed
# models (one per op, including the 7 real-but-previously-undocumented "reasoning &
# governance" ops: verify/eval/best_of_n/cascade/plan/decide/approve, and `filter`, a
# deterministic row filter so "label, keep the matching ones, ask a person" doesn't need
# invoke_component just to filter rows), so schema.json carries every op's
# fields/types/required/defaults/descriptions for free.
#
# Two things verified directly against the installed dagster version before writing this
# (not assumed): (1) these per-op models must be PLAIN `pydantic.BaseModel`, not `dg.Model`
# -- `dg.Model`'s generated YAML-resolution schema forces `additionalProperties: false`
# regardless of a subclass's own `ConfigDict(extra="allow")` override (confirmed via direct
# schema introspection), which would reject any step key this pass didn't anticipate and
# break existing YAML. A plain `BaseModel` with `extra="allow"` correctly produces
# `additionalProperties: true`. (2) A genuinely recursive discriminated union (a step whose
# own field is `List[StepUnion]`, needed for `sub_pipeline`) crashes Dagster's schema
# generation (`RecursionError` / `ResolutionException`) even though plain pydantic
# construction handles it fine -- so `sub_pipeline.steps` stays `List[Dict[str, Any]]`
# (same recursive step schema, just not strictly validated at that one nesting level).
#
# Validated strictly here, then immediately converted back to a plain dict in build_defs
# via `.model_dump(exclude_unset=True, by_alias=True)` -- every existing runtime helper in
# this file (_run_step, _OPS, the park/experiment/validation helpers, ...) keeps reading
# steps as plain dicts, completely unchanged. `exclude_unset=True` means a key never set in
# the YAML is never fabricated into the dict with its schema default -- an exact behavioral
# match for what a free-form dict already held.
from typing import Annotated  # noqa: E402
from pydantic import BaseModel, ConfigDict  # noqa: E402


class _InputPort(BaseModel):
    """One typed named input port: `{port_name: {from: step_id} | {literal: value}}`."""
    model_config = ConfigDict(extra="allow", populate_by_name=True)
    from_: Optional[str] = Field(default=None, alias="from", description="Upstream step id to read this port from.")
    literal: Optional[Any] = Field(default=None, description="A fixed literal value instead of reading from a step.")


class _WhenGuard(BaseModel):
    """Per-step skip condition: `{source: <step id>, field?: <result key>, <predicate>, not?: bool}`."""
    model_config = ConfigDict(extra="allow", populate_by_name=True)
    source: str = Field(description="Prior step id whose result this predicate inspects.")
    field: Optional[str] = Field(default=None, description="Result key to inspect (default: the step's text).")
    equals: Optional[str] = Field(default=None, description="Predicate: exact match (case-insensitive, stripped).")
    contains: Optional[str] = Field(default=None, description="Predicate: substring match (case-insensitive).")
    regex: Optional[str] = Field(default=None, description="Predicate: `re.search`, case-insensitive.")
    in_: Optional[List[Any]] = Field(default=None, alias="in", description="Predicate: value is one of this list.")
    truthy: Optional[bool] = Field(default=None, description="Predicate: value's truthiness equals this.")
    falsy: Optional[bool] = Field(default=None, description="Predicate: value's falsiness equals this.")
    gt: Optional[float] = Field(default=None, description="Predicate: numeric greater-than.")
    gte: Optional[float] = Field(default=None, description="Predicate: numeric greater-than-or-equal.")
    lt: Optional[float] = Field(default=None, description="Predicate: numeric less-than.")
    lte: Optional[float] = Field(default=None, description="Predicate: numeric less-than-or-equal.")
    not_: Optional[bool] = Field(default=None, alias="not", description="Negate the predicate's result.")
    on_skip: Literal["marker", "empty", "passthrough"] = Field(
        default="marker",
        description=(
            "Shape of a SKIPPED step's own `text` (and downstream of it, anything that reads this step's "
            "text as its own source). 'marker' (default): a structured JSON marker "
            "`{_skipped: true, step_id, reason}` -- detectable by a downstream `when:` or by code reading "
            "`.text`, instead of being indistinguishable from a real answer. 'empty': `text` is \"\" -- use "
            "when nothing downstream should read a skipped step's output at all. 'passthrough': the pre-"
            "0.10.209 behavior -- the upstream source's text forwarded unchanged, as if this step had "
            "actually run on it; opt into this only for a pipeline that already depends on that shape. "
            "Every shape still sets `skipped: true` and `skip_reason` on the step's own result either way."
        ),
    )


class _PolicyConfig(BaseModel):
    """Security/governance policy -- pipeline-level (`AgenticPipelineComponent.policy`) or a
    per-step override (which can only be MORE restrictive than the pipeline-level one).
    Section sub-shapes are intentionally loose (Dict/List) -- this models the real section
    names so an agent/UI can discover them, not every nested validation rule
    (`policy.budget.ledger`/`breaker`/`tools.arg_rules` stay unexpanded for now)."""
    model_config = ConfigDict(extra="allow")
    on_violation: Optional[Literal["fail", "warn"]] = Field(default=None, description="Hard-fail the step, or warn and continue, when a policy check fails.")
    env: Optional[Dict[str, List[str]]] = Field(default=None, description="{'allow': [env var names]} -- restricts which env vars a step's MCP/tool calls may read.")
    filesystem: Optional[Dict[str, List[str]]] = Field(default=None, description="{'read'/'write': [path prefixes]} -- restricts filesystem access.")
    network: Optional[Dict[str, List[str]]] = Field(default=None, description="{'allow_hosts': [hostnames]} -- restricts which hosts a step's network calls may reach.")
    tools: Optional[Dict[str, Any]] = Field(default=None, description="{'allow'/'deny': [tool names], 'max_calls_per_run': int, 'arg_rules': [{arg, ...}]} -- restricts tool-call names and argument shapes.")
    components: Optional[Dict[str, List[str]]] = Field(default=None, description="{'allow': [component type paths]} -- restricts invoke_component's allowed component_type values.")
    budget: Optional[Dict[str, Any]] = Field(default=None, description="Cost/usage caps: max_cost_usd, max_tokens, max_llm_calls, max_seconds, per-day/month/partition caps (need 'ledger'), 'breaker', 'on_unknown_cost'.")


class _LLMSubConfig(BaseModel):
    """Shared LLM sub-config shape for a NESTED LLM call (router, specialists[], proposers[],
    arbitrator, drafter, critic, picker, planner/executor/verifier) -- as opposed to an op
    whose own step fields ARE the LLM config (llm_call, synthesize, map, ...), which declare
    these same field names directly rather than nesting this model. `temperature`/`max_tokens`
    are left unset here (each nesting context applies its own effective default at runtime,
    e.g. debate's arbitrator defaults to max_tokens=512) rather than the model asserting one
    fixed default that wouldn't be accurate everywhere this shape is reused."""
    model_config = ConfigDict(extra="allow")
    model: Optional[str] = Field(default=None, description="LiteLLM model string (gpt-4o, claude-haiku-4-5-20251001, gemini/gemini-3.8-flash, ollama/llama3.2, claude-code/claude-opus-5-6 for the Claude Code on this machine with its own sign-in and no key, bedrock/…, groq/…, …). Optional if `persona:` on the step resolves it.")
    api_key_env_var: Optional[str] = Field(default=None, description="Env var holding the provider's API key (default: the provider's conventional env var name).", json_schema_extra={"ui:widget": "env_var"})
    api_base_env_var: Optional[str] = Field(default=None, description="Env var holding a custom base URL (self-hosted, proxies, Azure OpenAI).", json_schema_extra={"ui:widget": "env_var"})
    system_prompt: Optional[str] = Field(default=None, description="System prompt for this LLM's persona.")
    temperature: Optional[float] = Field(default=None, description="Sampling temperature. Context-specific default if unset.")
    max_tokens: Optional[int] = Field(default=None, description="Max completion tokens. Context-specific default if unset.")
    reasoning_effort: Optional[Literal["low", "medium", "high"]] = Field(default=None, description="Reasoning-model effort level, forwarded to OpenAI o1/o3 models via LiteLLM. Silently dropped by models that don't accept it.")
    thinking_budget: Optional[int] = Field(default=None, description="Max tokens the model may spend on reasoning traces, forwarded to Gemini 2.5+/Anthropic thinking models. Silently dropped by models that don't accept it.")
    prompt_caching: bool = Field(default=False, description="Anthropic models only: wraps the system prompt with cache_control: ephemeral (only has a confirmed effect inside tool_use_loop).")


class _MCPServerSpec(BaseModel):
    """MCP server spec, shared by `mcp_call.server`, `tool_use_loop.mcp_servers[]`,
    `plan.executor.mcp_servers`, and `route`/`conditional_route`'s `specialists[].mcp_servers`.
    Exactly one of (`name` + transport fields) or `server_resource_key` is required --
    enforced at runtime (_resolve_mcp_server_cfg), not by this schema, since a discriminated
    sub-union here would need its own tag field this spec doesn't have."""
    model_config = ConfigDict(extra="allow")
    name: Optional[str] = Field(default=None, description="Label for logs/errors. Required unless server_resource_key is set.")
    type: Literal["stdio", "http", "streamable_http", "streamable-http", "sse", "fastmcp"] = Field(default="stdio", description="Transport.")
    command: Optional[List[str]] = Field(default=None, description="stdio only: [executable, *args].")
    env: Optional[Dict[str, str]] = Field(default=None, description="stdio only: literal env vars merged with the inherited parent env (or restricted via policy.env.allow).")
    url: Optional[str] = Field(default=None, description="http/sse/fastmcp: endpoint URL.")
    headers: Optional[Dict[str, str]] = Field(default=None, description="http/sse/fastmcp: literal HTTP headers.")
    headers_env: Optional[Dict[str, str]] = Field(default=None, description="{header_name: env_var_name} -- deferred header value lookup.")
    config: Optional[Dict[str, Any]] = Field(default=None, description="fastmcp only: inline mcp.json-style {mcpServers: {...}} dict.")
    bearer_env: Optional[str] = Field(default=None, description="fastmcp only: env var -> Authorization: Bearer <value> header.")
    timeout_seconds: int = Field(default=300, description="Bounds connect + handshake + the call (fastmcp: the only timeout that applies).")
    startup_timeout_seconds: int = Field(default=60, description="Bounds the MCP initialize handshake only (stdio/http/sse).")
    server_resource_key: Optional[str] = Field(default=None, description="Shares a registered MCPServerResource instead of an inline name+transport spec. Exactly one of this or `name` is required.")


class _SpecialistConfig(_LLMSubConfig):
    """One specialist in `route`/`conditional_route`'s `specialists:` list."""
    name: str = Field(description="Valid identifier -- used as the router's tool-call name (route) or the `then:`/`default:` target (conditional_route).")
    description: Optional[str] = Field(default=None, description="Seeds the router's routing decision (route only; unused by conditional_route's deterministic pick).")
    mcp_servers: Optional[List[_MCPServerSpec]] = Field(
        default=None,
        description=(
            "Makes this specialist a tool-using agent instead of a plain completion -- same shape as "
            "`tool_use_loop.mcp_servers`, and run through the SAME tool-use-loop machinery (tool discovery, "
            "the synthetic finalize tool, required_tool_calls enforcement, policy) rather than a second, "
            "separate implementation. Unset (the default): this specialist is a plain LLM call with no tools, "
            "as before. A router/conditional_route pick that needs to actually DO something (look something "
            "up, file something) rather than just answer from its own prompt should set this."
        ),
    )
    max_iterations: int = Field(default=10, description="mcp_servers only: hard cap on this specialist's tool-use loop iterations.")
    allowed_tools: Optional[List[str]] = Field(default=None, description="mcp_servers only: same allowlist shape as tool_use_loop.allowed_tools (bare or namespaced names, fnmatch globs).")
    on_allowed_tools_unmatched: Literal["fail", "warn"] = Field(default="fail", description="mcp_servers only: same meaning as tool_use_loop.on_allowed_tools_unmatched.")
    required_tool_calls: Optional[List[Union[str, List[str]]]] = Field(default=None, description="mcp_servers only: same meaning as tool_use_loop.required_tool_calls.")
    on_required_tool_calls_missing: Literal["fail", "warn"] = Field(default="fail", description="mcp_servers only: same meaning as tool_use_loop.on_required_tool_calls_missing.")
    finalize_tool_name: str = Field(default="finalize", description="mcp_servers only: same meaning as tool_use_loop.finalize_tool_name.")


class _VerifierConfig(_LLMSubConfig):
    """Shared verifier/acceptance config: `best_of_n.verifier`, `cascade.accept`, `plan.verifier`."""
    kind: Optional[Literal["llm", "regex", "json", "contains"]] = Field(default=None, description="Verification method. Default: 'llm' if a model is resolvable, else 'regex'.")
    pattern: Optional[str] = Field(default=None, description="regex only: Python regex, re.search case-insensitive+dotall.")
    contains: Optional[Union[str, List[str]]] = Field(default=None, description="contains only: substring(s) to check for.")
    all: Optional[bool] = Field(default=True, description="contains only: require ALL substrings (True) vs. ANY (False).")
    required_keys: Optional[List[str]] = Field(default=None, description="json only: keys that must be present in the parsed JSON.")
    rubric: Optional[str] = Field(default=None, description="llm only: scoring rubric text.")
    min_score: Optional[float] = Field(default=0.7, description="llm only: pass threshold (0-1).")


class _ConditionSpec(BaseModel):
    """One entry in `conditional_route.conditions`: `{when: {...}, then: <specialist_name>}`."""
    model_config = ConfigDict(extra="allow")
    when: Dict[str, Any] = Field(description="One of {regex: str} | {contains: str} | {equals: str} | {jsonpath: str} (combine jsonpath with value_equals/value_contains for exact/substring comparison on the resolved node).")
    then: str = Field(description="Specialist name to run when this condition matches. First match wins.")


class _StepBase(BaseModel):
    """Fields every op shares, read generically before op-specific dispatch."""
    model_config = ConfigDict(extra="allow")
    id: str = Field(description="Step identifier, referenced by other steps' source/sources/inputs.")
    source: Optional[str] = Field(default=None, description="Upstream step id to read from. Defaults to the reserved id 'source' (the pipeline's initial input) when omitted.")
    inputs: Optional[Dict[str, _InputPort]] = Field(default=None, description="Typed named input ports: {port_name: {from: step_id} | {literal: value}}, substituted as {port_name} in templates.")
    when: Optional[_WhenGuard] = Field(default=None, description="Skip condition -- step only runs if this predicate against a prior step's result holds; otherwise a passthrough {skipped: true} result.")
    policy: Optional[_PolicyConfig] = Field(default=None, description="Per-step policy override -- can only be MORE restrictive than the pipeline-level policy:.")
    persona: Optional[str] = Field(default=None, description="Name resolved against the top-level personas: block; expands into this step's LLM sub-config(s).")
    version: Optional[str] = Field(default=None, description="Human-readable prompt version name, surfaced in agentic_prompt_version metadata. Falls back to the persona's own version if the step omits it.")
    description: Optional[str] = Field(default=None, description="This step's own asset description, shown in the Dagster UI's catalog/asset-graph pages. Falls back to the pipeline-level `description:` field when omitted (today's default -- every step reads the same description). Set per step to tell a pipeline's assets apart in the UI.")


class LlmCallStep(_StepBase):
    """Single completion. LLM sub-config lives inline on the step."""
    op: Literal["llm_call"]
    model: Optional[str] = Field(default=None, description="LiteLLM model string. Optional if `persona:` on the step resolves it.")
    api_key_env_var: Optional[str] = Field(default=None, description="Env var holding API key.", json_schema_extra={"ui:widget": "env_var"})
    api_base_env_var: Optional[str] = Field(default=None, description="Custom base URL env var.", json_schema_extra={"ui:widget": "env_var"})
    system_prompt: Optional[str] = Field(default=None, description="System prompt.")
    prompt_template: str = Field(default="{text}", description="Template around the source's text.")
    temperature: float = Field(default=0.0, description="Sampling temperature.")
    max_tokens: int = Field(default=2048, description="Max completion tokens.")
    reasoning_effort: Optional[Literal["low", "medium", "high"]] = Field(default=None, description="Reasoning-model effort level.")
    thinking_budget: Optional[int] = Field(default=None, description="Max reasoning-trace tokens (Gemini 2.5+/Anthropic thinking models).")
    prompt_caching: bool = Field(default=False, description="Anthropic models only: cache_control: ephemeral on the system prompt.")


class RouteStep(_StepBase):
    """Router LLM picks a specialist by name via tool-call; specialist LLM answers.

    Batch-level by default: one router call picks ONE specialist for the entire source text. Set
    `per_item: true` to route a list source (a batch of support tickets, say) one item at a
    time instead -- a fresh router decision + specialist answer per item. Without it, a list
    source still gets routed as a single unit (the router picks one specialist and it answers
    for every item in the batch); `validate_pipeline` flags a route/conditional_route step whose
    source is a list and `per_item` is not set."""
    op: Literal["route"]
    router: _LLMSubConfig = Field(description="LLM sub-config for the router.")
    specialists: List[_SpecialistConfig] = Field(description="List of specialist LLMs (2+).")
    fallback: Optional[str] = Field(default=None, description="Specialist name to fall back to if the router can't pick. Unset: an invalid pick raises (per_item: names the item).")
    include_reasoning: bool = Field(default=True, description="If true, surfaces the router's free-text reasoning as router_reasoning metadata.")
    per_item: bool = Field(default=False, description="Route a list source one item at a time (a fresh router decision + specialist answer per item) instead of once for the whole batch. Source is parsed the same way map/invoke_component parse a list (JSON array, a dict with a data/items/results/values list, or (if none of those match) a dict with exactly one list-valued key under any name, else non-empty lines).")
    max_concurrent: int = Field(default=1, description="per_item only: thread-pool workers for the per-item router+specialist calls. 1 = sequential.")
    output_join: Literal["newlines", "jsonl", "none", "records"] = Field(default="newlines", description="per_item only: how to join per-item results into `text` -- same meaning as map's output_join. 'records' merges {item, selected_specialist, router_reasoning, routing_source, text} per item into one JSON array, directly consumable by a downstream synthesize/map/reduce.")


class ConditionalRouteStep(_StepBase):
    """Deterministic picker -- regex/contains/equals/JSON-path against upstream text -- routes to the matching specialist. No LLM call for the pick itself.

    Batch-level by default -- same `per_item` option as `route`: set it to match/route a list
    source once per item (by that item's own field value, for a jsonpath condition) instead of
    matching the whole batch as one unit."""
    op: Literal["conditional_route"]
    conditions: List[_ConditionSpec] = Field(description="First match wins.")
    default: str = Field(description="Specialist that runs when no condition matches.")
    specialists: List[_SpecialistConfig] = Field(description="Same shape as route's specialists.")
    per_item: bool = Field(default=False, description="Match/route a list source one item at a time instead of once for the whole batch. Source is parsed the same way map/invoke_component parse a list.")
    max_concurrent: int = Field(default=1, description="per_item only: thread-pool workers for the per-item specialist calls. 1 = sequential.")
    output_join: Literal["newlines", "jsonl", "none", "records"] = Field(default="newlines", description="per_item only: how to join per-item results into `text` -- same meaning as map's output_join.")


class DebateStep(_StepBase):
    """Proposers each write a proposal; arbitrator judges + picks a winner."""
    op: Literal["debate"]
    proposers: List[_LLMSubConfig] = Field(description="2+ proposer LLM sub-configs. Each sees the source text + its own system_prompt (seed its persona/argument there).")
    arbitrator: _LLMSubConfig = Field(description="LLM sub-config for the judge. Sees the source + all proposals, picks winner_index, surfaces arbitrator_reasoning.")


class CritiqueLoopStep(_StepBase):
    """Drafter writes; critic reviews; drafter revises; repeat."""
    op: Literal["critique_loop"]
    drafter: _LLMSubConfig = Field(description="LLM sub-config for the drafter.")
    critic: _LLMSubConfig = Field(description="LLM sub-config for the critic.")
    iterations: int = Field(default=2, description="Number of drafter -> critic -> drafter cycles. Total LLM calls = 2*iterations+1 (unless until_score_gte stops it early).")
    until_score_gte: Optional[float] = Field(default=None, description="Early-stop: appends a scoring instruction to the critic's system prompt (SCORE: N/100); once the score clears this threshold (0-100), skips the final revise. iterations still bounds it as a hard cap.")


class SynthesizeStep(_StepBase):
    """One LLM merges the outputs of N prior steps into a single response -- the fan-in shape. Two input modes: inputs: (named join, preferred) or sources: (positional legacy)."""
    op: Literal["synthesize"]
    sources: Optional[List[str]] = Field(default=None, description="Positional legacy fan-in: [<step_ids>]. Each source's text is labeled and concatenated; template uses {combined}+{n_sources}.")
    model: Optional[str] = Field(default=None, description="LiteLLM model string. Optional if `persona:` on the step resolves it.")
    api_key_env_var: Optional[str] = Field(default=None, description="Env var holding API key.", json_schema_extra={"ui:widget": "env_var"})
    api_base_env_var: Optional[str] = Field(default=None, description="Custom base URL env var.", json_schema_extra={"ui:widget": "env_var"})
    system_prompt: Optional[str] = Field(default=None, description="System prompt. {port_name} placeholders substitute when inputs: is used.")
    prompt_template: Optional[str] = Field(default=None, description="Default: inputs -> labeled per-port sections; sources -> {combined} fan-in.")
    temperature: float = Field(default=0.0, description="Sampling temperature.")
    max_tokens: int = Field(default=4096, description="Max completion tokens.")
    prompt_caching: bool = Field(default=False, description="Anthropic models only: cache_control: ephemeral on the system prompt.")


class McpCallStep(_StepBase):
    """Direct MCP tool call -- no LLM, deterministic step.

    Batch-level by default: one call for the whole source. Set `per_item: true` to parse a
    list source (same rule map/route/invoke_component use) and call the tool once per item
    instead -- the tool a pipeline files N findings/tickets through, one call each, rather
    than one call that has to somehow represent all of them at once."""
    op: Literal["mcp_call"]
    server: _MCPServerSpec = Field(description="MCP server spec.")
    mcp_tool_name: str = Field(description="Tool name as the MCP server exposes it.")
    tool_args: Optional[Dict[str, Any]] = Field(default=None, description="{arg_name: value}. String values support {text}+{port_name} substitution (+ {item} / {item.field} / {item.nested.field} when per_item is set -- {item} is the whole item, stringified as JSON if it's not already a string; {item.field} looks up a key when the item is a JSON object, raising a clear per-item error (isolated the same way a failed tool call is) if that field is missing).")
    parse_as: Literal["auto", "json", "text"] = Field(default="auto", description="auto tries JSON, falls back to text.")
    per_item: bool = Field(default=False, description="Call the tool once per item in a list source instead of once for the whole batch. Source is parsed the same way map/route/invoke_component parse a list (JSON array, a dict with a data/items/results/values list, or (if none of those match) a dict with exactly one list-valued key under any name, else non-empty lines). One item's call failing doesn't abort the others -- that item's entry carries is_error: true + error instead; an empty list makes zero calls and says so in the result rather than raising.")
    max_concurrent: int = Field(default=1, description="per_item only: thread-pool workers for the per-item tool calls. 1 = sequential.")
    output_join: Literal["newlines", "jsonl", "none", "records"] = Field(default="newlines", description="per_item only: how to join per-item results into `text` -- same meaning as map's/route's output_join.")


class ToolUseLoopStep(_StepBase):
    """Open-ended agent tool-use loop, bounded by max_iterations OR the LLM calling the synthetic finalize tool. One Dagster asset materializes with the full tool-call trajectory in metadata."""
    op: Literal["tool_use_loop"]
    model: Optional[str] = Field(default=None, description="LLM the agent runs on. Optional if `persona:` on the step resolves it.")
    api_key_env_var: Optional[str] = Field(default=None, description="Env var holding the model provider's key.", json_schema_extra={"ui:widget": "env_var"})
    api_base_env_var: Optional[str] = Field(default=None, description="Custom base URL env var.", json_schema_extra={"ui:widget": "env_var"})
    mcp_servers: List[_MCPServerSpec] = Field(description="Tools auto-discovered and namespaced <server name>__<tool name>.")
    skill_keys: Optional[List[str]] = Field(default=None, description="resource_keys of shared SkillResources -- adds load_skill/read_skill_file tools, progressive disclosure.")
    max_iterations: int = Field(default=10, description="Hard cap. Loop stops here regardless of finalize state.")
    system_prompt: Optional[str] = Field(default=None, description="Agent instructions. Should include 'call finalize when done.'")
    prompt_template: str = Field(default="{text}", description="Initial user turn.")
    allowed_tools: Optional[List[str]] = Field(default=None, description="Optional allowlist. Default: all discovered. Each entry may be the bare tool name (read_file) or the server-namespaced name the model actually sees and required_tool_calls already matches against (repo_tools_gh__read_file); fnmatch '*' globs work on either form.")
    on_allowed_tools_unmatched: Literal["fail", "warn"] = Field(
        default="fail",
        description="What happens when an allowed_tools entry matches zero discovered tools (by bare or namespaced name) -- a typo'd or wrong-form entry would otherwise silently shrink the effective tool list instead of erroring. 'fail' (default): raise, naming the unmatched entry/entries and every discovered tool name. 'warn': log and continue with whatever did match.",
    )
    finalize_tool_name: str = Field(default="finalize", description="Name of the synthetic finalize tool the LLM calls to end the loop.")
    tool_result_max_chars: int = Field(default=20000, description="Characters of one tool result shown to the model (0 = no cap).")
    temperature: float = Field(default=0.0, description="Sampling temperature.")
    max_tokens: int = Field(default=2048, description="Per-call max completion tokens.")
    reasoning_effort: Optional[Literal["low", "medium", "high"]] = Field(default=None, description="Reasoning-model effort level.")
    thinking_budget: Optional[int] = Field(default=None, description="Max reasoning-trace tokens.")
    prompt_caching: bool = Field(default=False, description="Anthropic models only: cache_control: ephemeral on the system message.")
    required_tool_calls: Optional[List[Union[str, List[str]]]] = Field(
        default=None,
        description=(
            "Tool name(s)/fnmatch patterns the model MUST call at least once before the loop is allowed to "
            "finish (by finalize or by stopping without a tool call) -- a model that drafts a finding and then "
            "says 'filed' without having actually called the filing tool is a real, repeatedly observed "
            "failure mode prompt wording alone doesn't reliably prevent. Each entry is either a single pattern "
            "(that exact tool required) or a list of patterns (an 'any of' group -- satisfied by calling any "
            "one of them). When the model tries to stop without having called every required entry, it gets "
            "ONE reminder (consuming one of max_iterations' own rounds, not extra budget) and a chance to call "
            "them before finishing; whether a call itself succeeded or errored doesn't matter, only whether it "
            "was attempted. See on_required_tool_calls_missing for what happens if it still hasn't after that."
        ),
    )
    on_required_tool_calls_missing: Literal["fail", "warn"] = Field(
        default="fail",
        description=(
            "What happens when required_tool_calls is set and still unsatisfied after the one reminder. 'fail' "
            "(default) raises, so the run fails and the reason is in the run's own failure message. 'warn' "
            "never raises; the result (and the asset's own metadata) instead carries required_tools_missing, "
            "the list of entries that were never satisfied (empty list when everything required was called)."
        ),
    )
    required_tool_calls_unless_empty: bool = Field(
        default=False,
        description=(
            "With required_tool_calls set: skip enforcement entirely (no reminder, no fail/warn) when this "
            "step's own source resolves to an empty list (the same empty-list rule mcp_call/map/route's "
            "per_item use: a JSON array, a dict with a data/items/results/values list, or (if none of those match) a dict with exactly one list-valued key under any name, else non-empty "
            "lines -- empty means none of those produced anything). For the common 'driven by an upstream "
            "per-item step's 0-item findings list' shape: when there's nothing to call a tool ABOUT, there's "
            "nothing to require a tool call over either. The result carries "
            "required_tool_calls_skipped_empty_source (true/false) so this is never silent."
        ),
    )


class HandoffStep(_StepBase):
    """Framework-composition op. Invoke a user-provided callable -- bring your own LangGraph/AutoGen/CrewAI/DSPy code as ONE step."""
    op: Literal["handoff"]
    entry_module: str = Field(description="Python module path, e.g. my_project.reasoners.")
    entry_callable: str = Field(description="Function name in that module. Signature: def fn(**initial_state) -> dict.")
    initial_state: Dict[str, Any] = Field(default_factory=dict, description="Kwargs passed to the callable. String values get {text}+{port_name}+{partition.<name>} substitution.")
    output_text_key: str = Field(default="final_answer", description="Key in the returned dict whose value is the downstream text.")
    framework: Optional[str] = Field(default=None, description="Metadata-only label (langgraph/autogen/crewai/dspy/...).")


class MapStep(_StepBase):
    """Apply an LLM call to each item in a list source. Aggregates per-item results into ONE Dagster asset -- fan-out inside a single step."""
    op: Literal["map"]
    model: Optional[str] = Field(default=None, description="LLM per item. Optional if `persona:` on the step resolves it.")
    api_key_env_var: Optional[str] = Field(default=None, description="Env var for the model provider.", json_schema_extra={"ui:widget": "env_var"})
    api_base_env_var: Optional[str] = Field(default=None, description="Custom base URL env var.", json_schema_extra={"ui:widget": "env_var"})
    prompt_template: str = Field(default="{item}", description="Per-item prompt. Placeholders: {item}, {index}, {n}, {text} (raw source), {port_name}.")
    system_prompt: Optional[str] = Field(default=None, description="Applied to every per-item call.")
    max_concurrent: int = Field(default=1, description="Thread-pool workers. 1 = sequential.")
    output_join: Literal["newlines", "jsonl", "none", "records"] = Field(default="newlines", description="How to join per-item texts: newlines (double-newline separator) / jsonl / none (downstream reads items[]) / records (requires output_schema -- merges {**item, **extracted} per item into a JSON array).")
    temperature: float = Field(default=0.0, description="Sampling temperature.")
    max_tokens: int = Field(default=1024, description="Per-call max completion tokens.")
    reasoning_effort: Optional[Literal["low", "medium", "high"]] = Field(default=None, description="Reasoning-model effort level.")
    thinking_budget: Optional[int] = Field(default=None, description="Max reasoning-trace tokens.")
    prompt_caching: bool = Field(default=False, description="Anthropic models only.")
    output_schema: Optional[Dict[str, Any]] = Field(default=None, description="JSON Schema object -- forces per-item structured output via tool_choice=required (same mechanism as extract), required for output_join='records'.")
    strict: bool = Field(default=True, description="With output_schema set: missing required fields raise (false: return the extracted dict as-is). Superseded by on_missing_field when that's set.")
    on_missing_field: Optional[Literal["fail", "default", "retry_once", "skip"]] = Field(default=None, description="With output_schema + strict (the default): what to do about one item missing a required field, instead of failing the whole step over it. 'fail' (default when unset): raise, naming the item. 'retry_once': re-issue that item's call once more; raise (naming the item) if still missing. 'default': fill the field with its JSON Schema `default:` or a type-based fallback, keep the item. 'skip': drop that one item entirely (n_skipped counts it); everything else still runs.")


class ExtractStep(_StepBase):
    """Structured JSON extraction -- text -> dict matching an output_schema, forced via tool_choice=required."""
    op: Literal["extract"]
    model: Optional[str] = Field(default=None, description="LiteLLM model string. Optional if `persona:` on the step resolves it.")
    api_key_env_var: Optional[str] = Field(default=None, description="Env var holding API key.", json_schema_extra={"ui:widget": "env_var"})
    api_base_env_var: Optional[str] = Field(default=None, description="Custom base URL env var.", json_schema_extra={"ui:widget": "env_var"})
    output_schema: Dict[str, Any] = Field(description="JSON Schema object: {type: object, properties: {...}, required: [...]}.")
    strict: bool = Field(default=True, description="Missing required fields raise (false: return the extracted dict as-is).")
    system_prompt: Optional[str] = Field(default=None, description="Override for domain-specific extraction instructions.")
    prompt_template: str = Field(default="{text}", description="User prompt template.")
    temperature: float = Field(default=0.0, description="Sampling temperature.")
    max_tokens: int = Field(default=1024, description="Max completion tokens.")
    reasoning_effort: Optional[Literal["low", "medium", "high"]] = Field(default=None, description="Reasoning-model effort level.")
    thinking_budget: Optional[int] = Field(default=None, description="Max reasoning-trace tokens.")
    prompt_caching: bool = Field(default=False, description="Anthropic models only.")


class ClassifyStep(_StepBase):
    """Text -> label from a fixed set, forced via tool_choice=required with a single-field enum parameter."""
    op: Literal["classify"]
    model: Optional[str] = Field(default=None, description="Small model is fine (gpt-5.4-mini etc.). typesafe/jev-latest labels for very little and says how sure it is, without a reason. Optional if `persona:` on the step resolves it.")
    api_key_env_var: Optional[str] = Field(default=None, description="Env var holding API key.", json_schema_extra={"ui:widget": "env_var"})
    api_base_env_var: Optional[str] = Field(default=None, description="Custom base URL env var.", json_schema_extra={"ui:widget": "env_var"})
    labels: List[str] = Field(description="Non-empty list of label strings -- the enum.")
    include_rationale: bool = Field(default=True, description="Include a one-sentence explanation (false: cheaper).")
    system_prompt: Optional[str] = Field(default=None, description="Override for domain-specific instructions.")
    prompt_template: str = Field(default="{text}", description="User prompt template.")
    temperature: float = Field(default=0.0, description="Sampling temperature.")
    max_tokens: int = Field(default=256, description="Max completion tokens.")
    reasoning_effort: Optional[Literal["low", "medium", "high"]] = Field(default=None, description="Reasoning-model effort level.")
    thinking_budget: Optional[int] = Field(default=None, description="Max reasoning-trace tokens.")
    prompt_caching: bool = Field(default=False, description="Anthropic models only.")


class ReduceStep(_StepBase):
    """Fold an LLM over chunks of a list, sequentially: prior summary + next chunk -> updated summary."""
    op: Literal["reduce"]
    model: Optional[str] = Field(default=None, description="LiteLLM model string. Optional if `persona:` on the step resolves it.")
    api_key_env_var: Optional[str] = Field(default=None, description="Env var holding API key.", json_schema_extra={"ui:widget": "env_var"})
    api_base_env_var: Optional[str] = Field(default=None, description="Custom base URL env var.", json_schema_extra={"ui:widget": "env_var"})
    chunk_size: int = Field(default=10, description="Items per fold call.")
    initial_prompt_template: Optional[str] = Field(default=None, description="First-chunk prompt. Placeholders: {items}, {n}.")
    fold_prompt_template: Optional[str] = Field(default=None, description="Subsequent-chunk prompt. Placeholders: {prior}, {items}, {n}, {chunk_index}, {n_chunks}.")
    system_prompt: Optional[str] = Field(default=None, description="Applied to every fold call.")
    temperature: float = Field(default=0.0, description="Sampling temperature.")
    max_tokens: int = Field(default=2048, description="Per-call max completion tokens (for the growing summary).")
    reasoning_effort: Optional[Literal["low", "medium", "high"]] = Field(default=None, description="Reasoning-model effort level.")
    thinking_budget: Optional[int] = Field(default=None, description="Max reasoning-trace tokens.")
    prompt_caching: bool = Field(default=False, description="Anthropic models only.")


class SelfReflectStep(_StepBase):
    """ONE LLM call that produces draft + self-critique + revised -- cheaper alternative to critique_loop."""
    op: Literal["self_reflect"]
    model: Optional[str] = Field(default=None, description="LiteLLM model string. Optional if `persona:` on the step resolves it.")
    api_key_env_var: Optional[str] = Field(default=None, description="Env var holding API key.", json_schema_extra={"ui:widget": "env_var"})
    api_base_env_var: Optional[str] = Field(default=None, description="Custom base URL env var.", json_schema_extra={"ui:widget": "env_var"})
    system_prompt: Optional[str] = Field(default=None, description="Override to force domain-specific critique dimensions.")
    prompt_template: str = Field(default="{text}", description="User prompt template.")
    temperature: float = Field(default=0.0, description="Sampling temperature.")
    max_tokens: int = Field(default=4096, description="Needs room for all three (DRAFT/CRITIQUE/REVISED) sections.")
    reasoning_effort: Optional[Literal["low", "medium", "high"]] = Field(default=None, description="Reasoning-model effort level.")
    thinking_budget: Optional[int] = Field(default=None, description="Max reasoning-trace tokens.")
    prompt_caching: bool = Field(default=False, description="Anthropic models only.")


class SubPipelineStep(_StepBase):
    """Invoke an inline sub-pipeline (a steps: list) as ONE step of the outer pipeline."""
    op: Literal["sub_pipeline"]
    steps: List[Dict[str, Any]] = Field(description="Nested sub-pipeline steps -- same step schema as the outer pipeline, recursively. Kept as a loose dict here (not the strict discriminated union) -- a genuinely recursive discriminated union crashes Dagster's own schema generation; validated instead at the same runtime dispatch (_OPS) every step already goes through.")
    output_step_id: Optional[str] = Field(default=None, description="Defaults to the last sub-step.")
    sub_source: Optional[Dict[str, Any]] = Field(default=None, description="Optional {kind: literal|file|url|database, ...} source override for the sub-pipeline.")


class AgentCallStep(_StepBase):
    """Call a pre-built agent by name, declared once in the top-level agents: block."""
    op: Literal["agent_call"]
    agent: str = Field(description="Name in the top-level agents: block.")
    prompt_template: str = Field(default="{text}", description="Template for the prompt sent to the agent.")
    system_prompt: Optional[str] = Field(default=None, description="System prompt; forwarded to remote_agent payloads / handoff callable kwargs where supported.")
    extra_context: Optional[Dict[str, Any]] = Field(default=None, description="{extra.<key>} placeholders available to the agent's own templates.")


class DelegateStep(_StepBase):
    """Dynamic sibling of route/agent_call: the candidate pool is discovered (AgentCardComponent siblings and/or an external manifest) and a picker LLM matches task: against each candidate before invoking the pick over MCP or HTTP."""
    op: Literal["delegate"]
    task: str = Field(description="Free-text description of what this step needs done; also passed to the invoked agent as its instruction.")
    required_tags: Optional[List[str]] = Field(default=None, description="Pre-filter candidates by skill tag before the picker LLM ever sees them.")
    required_capabilities: Optional[List[str]] = Field(default=None, description="Pre-filter candidates by capabilities (a verb taxonomy specific to this project) before the picker LLM ever sees them.")
    input_mode: str = Field(default="text/plain", description="MIME type of what this step is sending.")
    registry: Optional[Dict[str, Any]] = Field(default=None, description="{discover_siblings: true, manifest_url/manifest_path, max_candidates: 20}.")
    picker: _LLMSubConfig = Field(description="LLM sub-config making the pick.")
    fallback: Optional[str] = Field(default=None, description="agent_id to use if the picker fails to pick validly.")
    validate_mcp_schema: bool = Field(default=True, description="For an MCP-backed pick: validates tool_args against the picked tool's real inputSchema before calling.")


class InvokeComponentStep(_StepBase):
    """Reuse a deterministic transform already in this repo's component catalog mid-pipeline, without it appearing as a new asset-graph node."""
    op: Literal["invoke_component"]
    component_type: str = Field(description="Dotted path, e.g. dagster_community_components.FilterComponent.")
    attributes: Dict[str, Any] = Field(description="Dict passed to the target component's constructor -- same shape as its own YAML attributes: block.")
    input_kwarg: Optional[str] = Field(default=None, description="Which of the target asset's input names receives this step's data. Auto-detected when the target declares exactly one input.")
    asset_name: Optional[str] = Field(default=None, description="If the target's build_defs() returns more than one asset, which one to invoke.")
    resources: Optional[Dict[str, Any]] = Field(default=None, description="Forwarded to build_asset_context(resources=...), for a target that needs a real Dagster resource.")
    partition_key: Optional[str] = Field(default=None, description="Forwarded to build_asset_context(partition_key=...).")


class ClaudeCodeStep(_StepBase):
    """One step done by the Claude Code installed on the machine that runs it, with that person's Claude sign-in and connectors (Gmail, Google Calendar, Google Drive, ...). No API key. Only runs where Claude Code is installed and signed in."""
    op: Literal["claude_code"]
    system_prompt: Optional[str] = Field(default=None, description="What it should do, such as the prompt of a scheduled Claude task. Sent first, followed by prompt_template.", json_schema_extra={"ui:widget": "textarea"})
    prompt_template: str = Field(default="{text}", description="What it works on this run. {text} is the source.")
    allowed_tools: Optional[List[str]] = Field(default=None, description="The only tools it has. Built-in: WebSearch, WebFetch, Read, Write, Edit, Glob, Grep, or Bash(git *) for some commands. A connector: mcp__claude_ai_Google_Calendar for all of it, mcp__claude_ai_Gmail__create_draft for one tool. Default: WebSearch and WebFetch.")
    mcp_servers: Optional[List[_MCPServerSpec]] = Field(default=None, description="Tool servers of this project it can use as well, the same shape as tool_use_loop.mcp_servers: inline, or {server_resource_key: <key>} for a registered one, such as a hosted_mcp_server whose sign-in is kept in Dagster's storage. They work without the account's connectors, so also with a token or an API key. All of a server's tools are allowed, unless allowed_tools names some of them (mcp__<server>__<tool>).")
    disallowed_tools: Optional[List[str]] = Field(default=None, description="Taken away again, such as one tool of a connector that is otherwise allowed.")
    required_tool_calls: Optional[List[Union[str, List[str]]]] = Field(default=None, description="Tools it must have used successfully, or the step fails. Names or patterns; a list inside the list means any one of them.")
    working_directory: Optional[str] = Field(default=None, description="Folder it works in, such as a cloned repository. Default: an empty temporary folder.")
    repository: Optional[str] = Field(default=None, description="GitHub repository it works in, owner/name, in place of working_directory. Every run gets a fresh copy. What it changes is saved to GitHub when the step has worked; the step itself never gets the token. What it may do with the files is set as usual.")
    repository_branch: Optional[str] = Field(default=None, description="Branch it works on, made when it doesn't exist. Only this branch is saved then. Default: the repository's main branch, and any other branch it pushes to.")
    repository_pull_requests: Optional[Literal["open", "merge"]] = Field(default=None, description="Lets it open a pull request for its branch: open, or merge to also let it merge that one. Needs a GitHub connection or token that may write pull requests. Default: neither.")
    github_resource_key: Optional[str] = Field(default=None, description="GitHub connection of this project (its resource_key) that may read and change the repository.")
    github_token_env_var: Optional[str] = Field(default=None, description="Or the name of the variable that holds such a GitHub token. With neither, the git sign-in of the machine is used.", json_schema_extra={"ui:widget": "env_var"})
    use_project_settings: bool = Field(default=False, description="Also load the folder's own Claude settings: CLAUDE.md, .claude/settings.json and .mcp.json. Those can give it more tools and run commands, so only for a folder you trust.")
    model: Optional[str] = Field(default=None, description="opus, sonnet, haiku or a full model name. Default: Claude Code's own.")
    effort: Optional[Literal["low", "medium", "high", "xhigh", "max"]] = Field(default=None, description="How long it thinks.")
    max_turns: Optional[int] = Field(default=None, description="Stop, and fail, after this many turns.")
    max_budget_usd: Optional[float] = Field(default=None, description="Stop, and fail, when the run would have cost this much at API prices. Also counts on a Claude plan.")
    env_vars: Optional[List[str]] = Field(default=None, description="Names of the variables it may see, such as DAGSTER_CLOUD_API_TOKEN, next to what any program needs to start. It and the commands it runs can read their values. Default: all variables of the run, so set this for an agent that runs commands; [] gives it none.")
    setup_command: Optional[str] = Field(default=None, description="Run with bash in the folder it works in, before it starts, such as uv sync. Gets the same variables. When it fails, the agent isn't started. New files it makes aren't saved to the repository.", json_schema_extra={"ui:widget": "textarea"})
    allowed_domains: Optional[List[str]] = Field(default=None, description="The only websites it can reach, such as pypi.org or *.dagster.cloud: with WebFetch, and with the commands it runs. For commands this uses Claude Code's own sandbox: macOS, or Linux with bubblewrap and socat installed. Where that isn't there, the step fails. WebSearch and tool servers aren't limited by it. Default: any website.")
    timeout_seconds: int = Field(default=1800, description="Stop, and fail, after this long.")
    api_key_env_var: Optional[str] = Field(default=None, description="Pay with this Anthropic API key and not the Claude sign-in. Connectors are not available then.", json_schema_extra={"ui:widget": "env_var"})
    claude_token_env_var: Optional[str] = Field(default=None, description="Name of the variable that holds a token made with `claude setup-token`, for a machine nobody signs in on, such as Dagster+ with a Docker image that has Claude Code. Runs on that person's Claude plan. Connectors are not available then.", json_schema_extra={"ui:widget": "env_var"})
    claude_account_folder: Optional[str] = Field(default=None, description="Use another Claude account than the one this machine is signed in to, such as the one from work, with the connectors of that account. The folder its sign-in is kept in: sign in once with CLAUDE_CONFIG_DIR set to it (`claude auth login`). ~ is the home folder. Default: the machine's own sign-in.")
    claude_command: Optional[str] = Field(default=None, description="Full path of the claude program, when it isn't found by itself.")


class ClaudeCloudTaskStep(_StepBase):
    """Starts a scheduled task that runs in Claude's own cloud, on that person's Claude plan and with that account's connectors. Works from anywhere, also Dagster+, and needs no Claude Code on the machine. Claude doesn't report back, so the step waits for the file the task saves in GitHub."""
    op: Literal["claude_cloud_task"]
    task_id: str = Field(description="The task to start: its id (trig_...), or the address its API trigger shows. On the task's page in Claude: Edit, add an API trigger. The task has to stay switched on; take only its schedule away, or it also runs by itself.")
    token_env_var: str = Field(description="Name of the variable that holds the token of that API trigger. Claude shows it once, and it starts this one task only.", json_schema_extra={"ui:widget": "env_var"})
    prompt_template: str = Field(default="{text}", description="Sent along with the start, at most 65,536 characters. {text} is the source. The task's own instructions stay as they are in Claude, and have to say what to do with what is sent.")
    result_repo: Optional[str] = Field(default=None, description="GitHub repository the task saves its result in, owner/name. The step then waits for that file, and its content is the answer. Without it the step is done as soon as the task has started, and nobody here knows how it ended.")
    result_path: Optional[str] = Field(default=None, description="The file it saves, such as briefs/*.md or briefs/{partition_key}.md. A file that was added or changed after the start counts.")
    result_branch: Optional[str] = Field(default=None, description="Branch it saves on. Claude's cloud pushes to branches that start with claude/, unless the task may push anywhere: claude/* watches all of those. Default: the repository's main branch.")
    github_token_env_var: Optional[str] = Field(default=None, description="Name of the variable that holds a GitHub token that may read that repository. Needed for a private one.", json_schema_extra={"ui:widget": "env_var"})
    github_resource_key: Optional[str] = Field(default=None, description="Use a GitHub connection of this project (its resource_key) instead of a token.")
    on_no_result: Literal["fail", "continue"] = Field(default="fail", description="When there is no new file in time. continue: go on with an empty answer, for a task that now and then has nothing to do.")
    poll_seconds: int = Field(default=60, description="How often to look for the file. At least 5, and at least 120 without a GitHub token.")
    timeout_seconds: int = Field(default=3600, description="How long to wait for the file.")


class OpenCodeStep(_StepBase):
    """One step done by the OpenCode installed on the machine that runs it: an open source coding agent that works with the model you choose, also one on your own machine (Ollama, LM Studio, vLLM). It can read a folder, and change files or run commands only when you allow it."""
    op: Literal["opencode"]
    model: str = Field(description="Provider and model, such as anthropic/claude-sonnet-5-5, openai/gpt-5.5 or ollama/qwen3. How long it thinks can follow after #, such as #high. `opencode models` lists what this machine has.")
    system_prompt: Optional[str] = Field(default=None, description="What it should do. Sent first, followed by prompt_template.", json_schema_extra={"ui:widget": "textarea"})
    prompt_template: str = Field(default="{text}", description="What it works on this run. {text} is the source.")
    allowed_tools: Optional[List[str]] = Field(default=None, description="The only tools it has: read, glob, grep, edit (also new files), webfetch, websearch, subagent, skill, or shell. Part of a tool goes in brackets: shell(git *), edit(docs/*). A tool of a tool server: <server>_<tool>. Default: read, glob and grep, so it changes nothing.")
    mcp_servers: Optional[List[_MCPServerSpec]] = Field(default=None, description="Tool servers of this project it can use as well, the same shape as tool_use_loop.mcp_servers: inline, or {server_resource_key: <key>} for a registered one. All of a server's tools are allowed, unless allowed_tools names some of them.")
    disallowed_tools: Optional[List[str]] = Field(default=None, description="Taken away again, such as shell(git push *) when shell(git *) is allowed.")
    required_tool_calls: Optional[List[Union[str, List[str]]]] = Field(default=None, description="Tools it must have used successfully, or the step fails. Names or patterns; a list inside the list means any one of them.")
    working_directory: Optional[str] = Field(default=None, description="Folder it works in, such as a cloned repository. Files outside it are off limits, unless it may run commands. Default: an empty temporary folder.")
    repository: Optional[str] = Field(default=None, description="GitHub repository it works in, owner/name, in place of working_directory. Every run gets a fresh copy. What it changes is saved to GitHub when the step has worked; the step itself never gets the token. What it may do with the files is set as usual.")
    repository_branch: Optional[str] = Field(default=None, description="Branch it works on, made when it doesn't exist. Only this branch is saved then. Default: the repository's main branch, and any other branch it pushes to.")
    repository_pull_requests: Optional[Literal["open", "merge"]] = Field(default=None, description="Lets it open a pull request for its branch: open, or merge to also let it merge that one. Needs a GitHub connection or token that may write pull requests. Default: neither.")
    github_resource_key: Optional[str] = Field(default=None, description="GitHub connection of this project (its resource_key) that may read and change the repository.")
    github_token_env_var: Optional[str] = Field(default=None, description="Or the name of the variable that holds such a GitHub token. With neither, the git sign-in of the machine is used.", json_schema_extra={"ui:widget": "env_var"})
    use_project_settings: bool = Field(default=False, description="Also load the folder's own settings: AGENTS.md or CLAUDE.md, opencode.json and .opencode. Those can add plugins, which run code, so only for a folder you trust.")
    use_own_settings: bool = Field(default=False, description="Also load the OpenCode settings of the person who is signed in on this machine, such as providers they added and plugins.")
    max_turns: Optional[int] = Field(default=None, description="After this many turns it has to answer with what it has.")
    max_budget_usd: Optional[float] = Field(default=None, description="Stop, and fail, when the run has cost more than this. Only for models OpenCode knows the price of.")
    env_vars: Optional[List[str]] = Field(default=None, description="Names of the variables it may see, such as DAGSTER_CLOUD_API_TOKEN, next to what any program needs to start. It and the commands it runs can read their values. Default: all variables of the run, so set this for an agent that runs commands; [] gives it none.")
    setup_command: Optional[str] = Field(default=None, description="Run with bash in the folder it works in, before it starts, such as uv sync. Gets the same variables. When it fails, the agent isn't started. New files it makes aren't saved to the repository.", json_schema_extra={"ui:widget": "textarea"})
    timeout_seconds: int = Field(default=1800, description="Stop, and fail, after this long.")
    api_key_env_var: Optional[str] = Field(default=None, description="Name of the variable that holds the provider's API key. Default: the pipeline's llm_resource_key, or else what OpenCode finds by itself: a sign-in on this machine or the provider's usual variable, such as ANTHROPIC_API_KEY.", json_schema_extra={"ui:widget": "env_var"})
    api_base_env_var: Optional[str] = Field(default=None, description="Name of the variable that holds the address of a model server of your own, in the format of OpenAI, such as http://my-server:8000/v1.", json_schema_extra={"ui:widget": "env_var"})
    opencode_command: Optional[str] = Field(default=None, description="Full path of the opencode program, when it isn't found by itself. Version 2 or later.")


class CodexStep(_StepBase):
    """One step done by OpenAI's Codex on the machine that runs it: on a ChatGPT plan when Codex is signed in there, or with an API key. Also the way to run a scheduled task from ChatGPT here. By default it can read, and change nothing."""
    op: Literal["codex"]
    model: Optional[str] = Field(default=None, description="Model, by OpenAI's name. Default: the one Codex picks.")
    effort: Optional[str] = Field(default=None, description="How long it thinks, such as low, medium or high. Default: the model's own.")
    system_prompt: Optional[str] = Field(default=None, description="What it should do. Sent first, followed by prompt_template.", json_schema_extra={"ui:widget": "textarea"})
    prompt_template: str = Field(default="{text}", description="What it works on this run. {text} is the source.")
    web_search: bool = Field(default=False, description="It may search the web.")
    mcp_servers: Optional[List[_MCPServerSpec]] = Field(default=None, description="Tool servers of this project it can use as well, the same shape as tool_use_loop.mcp_servers: inline, or {server_resource_key: <key>} for a registered one. All of their tools are allowed, unless allowed_tools names some of them.")
    allowed_tools: Optional[List[str]] = Field(default=None, description="The only tools it may use of its tool servers, as <server>__<tool>. A server that isn't named here gives all of its tools. Default: all of them.")
    required_tool_calls: Optional[List[Union[str, List[str]]]] = Field(default=None, description="Tools it must have used successfully, or the step fails: shell, edit, web_search or <server>_<tool>. Names or patterns; a list inside the list means any one of them.")
    working_directory: Optional[str] = Field(default=None, description="Folder it works in, such as a cloned repository. Default: an empty temporary folder.")
    repository: Optional[str] = Field(default=None, description="GitHub repository it works in, owner/name, in place of working_directory. Every run gets a fresh copy. What it changes is saved to GitHub when the step has worked; the step itself never gets the token. What it may do with the files is set as usual.")
    repository_branch: Optional[str] = Field(default=None, description="Branch it works on, made when it doesn't exist. Only this branch is saved then. Default: the repository's main branch, and any other branch it pushes to.")
    repository_pull_requests: Optional[Literal["open", "merge"]] = Field(default=None, description="Lets it open a pull request for its branch: open, or merge to also let it merge that one. Needs a GitHub connection or token that may write pull requests. Default: neither.")
    github_resource_key: Optional[str] = Field(default=None, description="GitHub connection of this project (its resource_key) that may read and change the repository.")
    github_token_env_var: Optional[str] = Field(default=None, description="Or the name of the variable that holds such a GitHub token. With neither, the git sign-in of the machine is used.", json_schema_extra={"ui:widget": "env_var"})
    file_access: Literal["read", "change"] = Field(default="read", description="read: it can run commands that read files, and change nothing. change: it can also change files in working_directory (on Windows only with use_own_settings).")
    network_access: bool = Field(default=False, description="With file_access change: its commands may use the network, such as git push.")
    use_own_settings: bool = Field(default=False, description="Also load the Codex settings of the person who is signed in on this machine, such as their tool servers.")
    env_vars: Optional[List[str]] = Field(default=None, description="Names of the variables it may see, such as DAGSTER_CLOUD_API_TOKEN, next to what any program needs to start. It and the commands it runs can read their values. Default: all variables of the run, so set this for an agent that runs commands; [] gives it none.")
    setup_command: Optional[str] = Field(default=None, description="Run with bash in the folder it works in, before it starts, such as uv sync. Gets the same variables. When it fails, the agent isn't started. New files it makes aren't saved to the repository.", json_schema_extra={"ui:widget": "textarea"})
    timeout_seconds: int = Field(default=1800, description="Stop, and fail, after this long.")
    api_key_env_var: Optional[str] = Field(default=None, description="Name of the variable that holds an OpenAI API key. Default: the ChatGPT account Codex is signed in to on this machine (`codex login`).", json_schema_extra={"ui:widget": "env_var"})
    codex_command: Optional[str] = Field(default=None, description="Full path of the codex program, when it isn't found by itself.")


class VibeStep(_StepBase):
    """One step done by Mistral's Vibe on the machine that runs it: on the plan it is signed in to there, or with a Mistral API key. Also the way to run a scheduled task from Vibe here. By default it can only read files."""
    op: Literal["vibe"]
    model: Optional[str] = Field(default=None, description="Model, by the name Vibe's settings have for it. Default: the one Vibe picks.")
    effort: Optional[str] = Field(default=None, description="How long it thinks: off, low, medium, high, xhigh or max. Default: the model's own.")
    system_prompt: Optional[str] = Field(default=None, description="What it should do. Sent first, followed by prompt_template.", json_schema_extra={"ui:widget": "textarea"})
    prompt_template: str = Field(default="{text}", description="What it works on this run. {text} is the source.")
    allowed_tools: Optional[List[str]] = Field(default=None, description="The only tools it may use: read_file, write_file, edit, bash, web_search, web_fetch, or <server>_<tool> for one of a tool server. A * stands for anything. Default: read_file, so it changes nothing.")
    mcp_servers: Optional[List[_MCPServerSpec]] = Field(default=None, description="Tool servers of this project it can use as well, the same shape as tool_use_loop.mcp_servers: inline, or {server_resource_key: <key>} for a registered one. All of a server's tools are allowed, unless allowed_tools names some of them.")
    disallowed_tools: Optional[List[str]] = Field(default=None, description="Taken away again, such as shop_delete_order when shop_* is allowed.")
    required_tool_calls: Optional[List[Union[str, List[str]]]] = Field(default=None, description="Tools it must have used successfully, or the step fails. Names or patterns; a list inside the list means any one of them.")
    working_directory: Optional[str] = Field(default=None, description="Folder it works in, such as a cloned repository. Default: an empty temporary folder.")
    repository: Optional[str] = Field(default=None, description="GitHub repository it works in, owner/name, in place of working_directory. Every run gets a fresh copy. What it changes is saved to GitHub when the step has worked; the step itself never gets the token. What it may do with the files is set as usual.")
    repository_branch: Optional[str] = Field(default=None, description="Branch it works on, made when it doesn't exist. Only this branch is saved then. Default: the repository's main branch, and any other branch it pushes to.")
    repository_pull_requests: Optional[Literal["open", "merge"]] = Field(default=None, description="Lets it open a pull request for its branch: open, or merge to also let it merge that one. Needs a GitHub connection or token that may write pull requests. Default: neither.")
    github_resource_key: Optional[str] = Field(default=None, description="GitHub connection of this project (its resource_key) that may read and change the repository.")
    github_token_env_var: Optional[str] = Field(default=None, description="Or the name of the variable that holds such a GitHub token. With neither, the git sign-in of the machine is used.", json_schema_extra={"ui:widget": "env_var"})
    use_project_settings: bool = Field(default=False, description="Trust the folder: also load its own Vibe settings and AGENTS.md. Those can start programs, so only for a folder you trust.")
    max_turns: Optional[int] = Field(default=None, description="Stop, and fail, after this many turns.")
    max_budget_usd: Optional[float] = Field(default=None, description="Stop, and fail, when the run has cost more than this. Only for models Vibe knows the price of.")
    env_vars: Optional[List[str]] = Field(default=None, description="Names of the variables it may see, such as DAGSTER_CLOUD_API_TOKEN, next to what any program needs to start. It and the commands it runs can read their values. Default: all variables of the run, so set this for an agent that runs commands; [] gives it none.")
    setup_command: Optional[str] = Field(default=None, description="Run with bash in the folder it works in, before it starts, such as uv sync. Gets the same variables. When it fails, the agent isn't started. New files it makes aren't saved to the repository.", json_schema_extra={"ui:widget": "textarea"})
    timeout_seconds: int = Field(default=1800, description="Stop, and fail, after this long.")
    api_key_env_var: Optional[str] = Field(default=None, description="Name of the variable that holds a Mistral API key. Default: MISTRAL_API_KEY, or else the account Vibe is signed in to on this machine.", json_schema_extra={"ui:widget": "env_var"})
    vibe_command: Optional[str] = Field(default=None, description="Full path of the vibe program, when it isn't found by itself.")


class HermesStep(_StepBase):
    """One step done by Nous Research's Hermes Agent: the one signed in on the machine that runs it, one with an API key of its own, or one on a server, which also works from Dagster+. By default it can search and read the web."""
    op: Literal["hermes"]
    model: Optional[str] = Field(default=None, description="Model, by its provider's name. Default: the one Hermes is set to.")
    provider: Optional[str] = Field(default=None, description="Who runs the model, by Hermes' name: anthropic, openai-api, openrouter, gemini, xai, deepseek. Default: the one Hermes is set to. Needed with api_key_env_var, where it is one of these.")
    effort: Optional[str] = Field(default=None, description="How long it thinks: none, minimal, low, medium, high, xhigh, max or ultra. Default: the one Hermes is set to.")
    system_prompt: Optional[str] = Field(default=None, description="What it should do. Sent first, followed by prompt_template.", json_schema_extra={"ui:widget": "textarea"})
    prompt_template: str = Field(default="{text}", description="What it works on this run. {text} is the source.")
    allowed_tools: Optional[List[str]] = Field(default=None, description="The only tools it may use, by Hermes' groups: web, file, terminal, browser, code_execution, vision, skills, memory and more (`hermes tools list`), the name of a tool server added to that Hermes, or <server>__<tool> for one of mcp_servers. file can also write; terminal runs commands as the user this pipeline runs as. Default: web.")
    mcp_servers: Optional[List[_MCPServerSpec]] = Field(default=None, description="Tool servers of this project it can use as well, the same shape as tool_use_loop.mcp_servers: inline, or {server_resource_key: <key>} for a registered one. All of a server's tools are allowed, unless allowed_tools names some of them. Needs api_key_env_var or api_base_env_var.")
    required_tool_calls: Optional[List[Union[str, List[str]]]] = Field(default=None, description="Tools it must have used successfully, or the step fails. Names or patterns; a list inside the list means any one of them.")
    working_directory: Optional[str] = Field(default=None, description="Folder it works in, such as a cloned repository. Default: an empty temporary folder.")
    repository: Optional[str] = Field(default=None, description="GitHub repository it works in, owner/name, in place of working_directory. Every run gets a fresh copy. What it changes is saved to GitHub when the step has worked; the step itself never gets the token. What it may do with the files is set as usual.")
    repository_branch: Optional[str] = Field(default=None, description="Branch it works on, made when it doesn't exist. Only this branch is saved then. Default: the repository's main branch, and any other branch it pushes to.")
    repository_pull_requests: Optional[Literal["open", "merge"]] = Field(default=None, description="Lets it open a pull request for its branch: open, or merge to also let it merge that one. Needs a GitHub connection or token that may write pull requests. Default: neither.")
    github_resource_key: Optional[str] = Field(default=None, description="GitHub connection of this project (its resource_key) that may read and change the repository.")
    github_token_env_var: Optional[str] = Field(default=None, description="Or the name of the variable that holds such a GitHub token. With neither, the git sign-in of the machine is used.", json_schema_extra={"ui:widget": "env_var"})
    use_own_settings: bool = Field(default=False, description="Also use what the Hermes signed in on this machine remembers: its memory, its character, its skills and the folder's AGENTS.md.")
    max_turns: Optional[int] = Field(default=None, description="Stop, and fail, after this many turns.")
    env_vars: Optional[List[str]] = Field(default=None, description="Names of the variables it may see, such as DAGSTER_CLOUD_API_TOKEN, next to what any program needs to start. It and the commands it runs can read their values. Default: all variables of the run; [] gives it none. Needs api_key_env_var or api_base_env_var.")
    setup_command: Optional[str] = Field(default=None, description="Run with bash in the folder it works in, before it starts, such as uv sync. Gets the same variables. When it fails, the agent isn't started. New files it makes aren't saved to the repository.", json_schema_extra={"ui:widget": "textarea"})
    timeout_seconds: int = Field(default=1800, description="Stop, and fail, after this long.")
    api_key_env_var: Optional[str] = Field(default=None, description="Name of the variable that holds an API key of `provider`. The step then gets a Hermes of its own that knows nothing of the one on this machine, may only write in its folder, and is gone afterwards. Default: the Hermes signed in on this machine (`hermes model`).", json_schema_extra={"ui:widget": "env_var"})
    api_base_env_var: Optional[str] = Field(default=None, description="Name of the variable that holds the address of a model server, in the format of OpenAI, such as http://my-server:8000/v1. In place of provider; also a Hermes of its own.", json_schema_extra={"ui:widget": "env_var"})
    server_url_env_var: Optional[str] = Field(default=None, description="Name of the variable that holds the address of a Hermes server, such as http://my-server:8642. The work is done there, with the tools and settings it has there, so nothing has to be installed where this runs.", json_schema_extra={"ui:widget": "env_var"})
    server_key_env_var: Optional[str] = Field(default=None, description="Name of the variable that holds that server's key: what API_SERVER_KEY is set to there. Default: HERMES_SERVER_KEY.", json_schema_extra={"ui:widget": "env_var"})
    hermes_command: Optional[str] = Field(default=None, description="Full path of the hermes program, when it isn't found by itself.")


class FilterStep(_StepBase):
    """Deterministic row filter over the upstream step's list of records -- no LLM, no asset/lineage node. Same `condition` syntax as the standalone FilterComponent."""
    op: Literal["filter"]
    condition: str = Field(description="Pandas query expression, e.g. 'amount > 10 and status == \"urgent\"'. Evaluated over the upstream records (parsed the same way map/invoke_component parse a list: JSON array, dict -> data|items|results|values (or, if none of those match, a dict with exactly one list-valued key under any name), else non-empty newlines).")
    negate: bool = Field(default=False, description="Invert the match: keep rows that do NOT satisfy condition.")


class GroupStep(_StepBase):
    """Deterministic grouping over the upstream step's list of records -- no LLM, no asset/lineage node. Groups by one field's value into {key, records: [...]} shapes, one per distinct value -- unlike a groupby+list-aggregation, each group's records stay as a list of whole items, not parallel same-length lists."""
    op: Literal["group"]
    key: str = Field(description="Field name to group records by. Records missing this field are dropped (n_missing_key), not put in their own null group.")
    sort: Literal["none", "key"] = Field(default="none", description="'none' (default): groups appear in first-seen order. 'key': sorted ascending by key value.")


class VerifyStep(_StepBase):
    """Checks an answer against evidence -- a grounding/hallucination check."""
    op: Literal["verify"]
    evidence_source: Optional[Union[str, List[str]]] = Field(default=None, description="Step id(s) holding the evidence. Required unless inputs: {evidence: ...} is given.")
    model: Optional[str] = Field(default=None, description="LLM making the verdict. typesafe/jev-latest checks each sentence by itself, for very little. Optional if `persona:` on the step resolves it.")
    api_key_env_var: Optional[str] = Field(default=None, description="Env var holding API key.", json_schema_extra={"ui:widget": "env_var"})
    system_prompt: Optional[str] = Field(default=None, description="Override.")
    min_score: float = Field(default=0.7, description="Pass threshold (0-1).")
    on_fail: Literal["continue", "fail"] = Field(default="continue", description="What happens when the verdict doesn't clear min_score.")


class EvalStep(_StepBase):
    """LLM-as-judge rubric scoring."""
    op: Literal["eval"]
    criteria: List[Union[str, Dict[str, Any]]] = Field(default_factory=lambda: ["overall quality"], description="List of criterion names, or {name, description, weight} dicts.")
    scale: int = Field(default=5, description="Score scale (e.g. 1-5).")
    reference_source: Optional[str] = Field(default=None, description="Optional step id holding the expected/reference answer.")
    fail_below: Optional[float] = Field(default=None, description="Hard gate on the weighted mean score. Omit for no gate.")
    model: Optional[str] = Field(default=None, description="LLM judge. Optional if `persona:` on the step resolves it.")
    system_prompt: Optional[str] = Field(default=None, description="Override.")


class BestOfNStep(_StepBase):
    """N candidates, pick the best one."""
    op: Literal["best_of_n"]
    prompt_template: str = Field(default="{text}", description="Per-candidate prompt.")
    system_prompt: Optional[str] = Field(default=None, description="Applied to every candidate.")
    n: int = Field(default=3, description="Number of candidates to generate (>=1).")
    models: Optional[List[str]] = Field(default=None, description="Cycles across candidates for an ensemble. Falls back to [model] if unset.")
    model: Optional[str] = Field(default=None, description="Single-model fallback when models: is unset.")
    temperature: float = Field(default=0.8, description="Sampling temperature.")
    select: Optional[Literal["verifier", "vote", "first_valid"]] = Field(default=None, description="Selection strategy. Default: 'verifier' if verifier: is set, else 'vote'.")
    verifier: Optional[_VerifierConfig] = Field(default=None, description="Required if select='verifier'.")
    parallel: bool = Field(default=True, description="Generate candidates concurrently.")
    max_workers: int = Field(default=4, description="Thread-pool size when parallel=true.")
    on_none_pass: Literal["best", "fail"] = Field(default="best", description="What happens when no candidate passes the verifier.")


class CascadeStep(_StepBase):
    """Cheapest-first model escalation: try the cheapest model, escalate to a stronger one only if the answer doesn't pass acceptance."""
    op: Literal["cascade"]
    prompt_template: str = Field(default="{text}", description="Prompt sent to each model in turn.")
    system_prompt: Optional[str] = Field(default=None, description="Applied to every attempt.")
    models: List[str] = Field(description="Ordered cheapest -> strongest (1+).")
    accept: Optional[_VerifierConfig] = Field(default=None, description="Acceptance check. Omit to accept any non-empty answer.")
    on_exhausted: Literal["last", "fail"] = Field(default="last", description="What happens if even the strongest model doesn't pass.")


class PlanStep(_StepBase):
    """Plan -> execute -> verify -> replan -> synthesize. The open-ended multi-step reasoning op."""
    op: Literal["plan"]
    goal_template: str = Field(default="{text}", description="The goal given to the planner.")
    model: Optional[str] = Field(default=None, description="Default model for planner/executor/verifier roles unless each overrides it.")
    planner: Optional[_LLMSubConfig] = Field(default=None, description="Override for the planning LLM.")
    executor: Optional[Dict[str, Any]] = Field(default=None, description="Override for the executing LLM. Set mcp_servers here to run each executed task as an inline tool_use_loop instead of a plain completion.")
    verifier: Optional[_VerifierConfig] = Field(default=None, description="Gates each executed task.")
    max_steps: int = Field(default=8, description="Hard cap on planned tasks.")
    max_replans: int = Field(default=2, description="Hard cap on replanning cycles.")
    synthesize: bool = Field(default=True, description="Whether to synthesize a final answer from the executed steps.")
    on_fail: Literal["continue", "fail"] = Field(default="continue", description="What happens when the plan can't complete.")
    task_retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description=(
            "per_step_ops=True only (bundled mode ignores this -- see the plan step's README section for why). "
            "Max retries on a single planned TASK's own execution, applied to that task's own real Dagster op "
            "(not the planner or synthesis calls). Unset: no RetryPolicy at all, same as every other step kind "
            "in this component today."
        ),
    )
    task_retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between a task's own retries (default 1).")
    task_retry_policy_backoff: str = Field(
        default="fixed",
        description="Backoff strategy for a task's own retries: 'fixed' (default -- no backoff kwarg at all, same delay every retry), 'linear', or 'exponential'.",
    )


class DecideStep(_StepBase):
    """Named-outcome decision record -- the model picks one of a fixed, named set of outcomes."""
    op: Literal["decide"]
    outcomes: Dict[str, str] = Field(description="{outcome_name: 'when to choose it'} -- 2+ entries.")
    evidence_source: Optional[Union[str, List[str]]] = Field(default=None, description="Step id(s) holding supporting evidence.")
    default_outcome: Optional[str] = Field(default=None, description="Used when the model's pick isn't a valid outcomes key. Omit to make an invalid pick a hard error.")
    model: Optional[str] = Field(default=None, description="LLM making the decision. typesafe/jev-latest decides for very little and says how sure it is, without a reason. Optional if `persona:` on the step resolves it.")
    system_prompt: Optional[str] = Field(default=None, description="Override.")


class ApproveStep(_StepBase):
    """Human-in-the-loop gate. An approval token (written by anything -- a Slack bot, Retool, a CLI) is checked against a fingerprint bound to what was approved."""
    op: Literal["approve"]
    approval_dir: str = Field(description="Local path or fsspec URI where approval tokens + the pending review queue live.")
    key: Optional[str] = Field(default=None, description="Defaults to the partition key, else the step id.")
    summary: Optional[str] = Field(default=None, description="Shown to the reviewer. Defaults to a 600-char clip of the source text.")
    reuse: Literal["once", "until_changed", "always"] = Field(default="until_changed", description="until_changed: honoured while the fingerprint matches. once: consumed after one pass. always: any token approves every later run, fingerprint ignored.")
    bind_to: Optional[List[Literal["text", "summary"]]] = Field(default=None, description="What the approval fingerprint is bound to. Default: both.")
    max_age_hours: Optional[float] = Field(default=None, description="Older token = expired. Default: no expiry.")
    mode: Literal["wait", "park"] = Field(default="wait", description="wait: hold a worker, polling. park: end the run at the gate; a generated sensor resumes it later.")
    on_timeout: Literal["reject", "approve", "pending", "fail"] = Field(default="reject", description="What happens if nobody answers in time.")
    on_reject: Literal["stop", "continue"] = Field(default="stop", description="stop: raise, nothing downstream runs.")
    wait_seconds: Optional[float] = Field(default=None, description="mode=wait only. Default 0 = don't block.")
    poll_seconds: Optional[float] = Field(default=None, description="mode=wait only. Default 5 (minimum enforced: 0.05).")
    checkpoint_dir: Optional[str] = Field(default=None, description="mode=park only. Defaults to <approval_dir>/checkpoints.")
    park_expires_hours: Optional[float] = Field(default=None, description="mode=park only. Optional expiry for the parked checkpoint.")
    max_resumes: Optional[int] = Field(default=None, description="mode=park only. Optional cap on resume attempts.")
    on_config_change: Literal["fail", "continue"] = Field(default="fail", description="mode=park only. What happens if the pipeline's config changed since it was parked.")


_STEP_MODELS: Dict[str, type] = {
    "llm_call": LlmCallStep, "route": RouteStep, "conditional_route": ConditionalRouteStep,
    "debate": DebateStep, "critique_loop": CritiqueLoopStep, "synthesize": SynthesizeStep,
    "mcp_call": McpCallStep, "tool_use_loop": ToolUseLoopStep, "claude_code": ClaudeCodeStep, "claude_cloud_task": ClaudeCloudTaskStep, "opencode": OpenCodeStep, "codex": CodexStep, "vibe": VibeStep, "hermes": HermesStep, "handoff": HandoffStep,
    "map": MapStep, "extract": ExtractStep, "classify": ClassifyStep, "reduce": ReduceStep,
    "self_reflect": SelfReflectStep, "sub_pipeline": SubPipelineStep, "agent_call": AgentCallStep,
    "delegate": DelegateStep, "invoke_component": InvokeComponentStep, "filter": FilterStep, "group": GroupStep,
    "verify": VerifyStep, "eval": EvalStep, "best_of_n": BestOfNStep, "cascade": CascadeStep, "plan": PlanStep,
    "decide": DecideStep, "approve": ApproveStep,
}
assert set(_STEP_MODELS) == set(_OPS), f"_STEP_MODELS is missing/has extra ops vs _OPS: {set(_OPS) ^ set(_STEP_MODELS)}"

StepUnion = Annotated[
    Union[tuple(_STEP_MODELS.values())],  # type: ignore[arg-type]
    Field(discriminator="op"),
]
# ── END step models ───────────────────────────────────────────────────────────────────────────────────────────────


def _build_outcome_asset_defs(*, prefix: str, asset_ids: List[str], partitions_def, group_name: str,
                              outcome_ledger_path: Optional[str], decisions_marker: str) -> dg.Definitions:
    """The `<prefix>_outcome` companion asset (see AgenticPipelineComponent.emit_outcome_asset) -- same
    read-the-ledger-and-summarize shape as litellm_agent's own `_agent_outcome_asset`, depending on the
    pipeline's LAST declared output (outputs.assets[-1] -- the pipeline's natural final step, the same
    convention `_last_step_id` already uses for sub_pipeline's default return value)."""
    last_aid = asset_ids[-1]
    upstream_key = dg.AssetKey([f"{prefix}_{last_aid}"])

    @dg.asset(
        key=dg.AssetKey([f"{prefix}_outcome"]),
        partitions_def=partitions_def,
        group_name=group_name,
        ins={"pipeline_result": dg.AssetIn(key=upstream_key)},
        description=(
            f"Structured outcome for {prefix} -- status, filed, would_file, refused, decisions_for_you -- "
            "from its outcome ledger, matched by this run's own run_id."
        ),
    )
    def _pipeline_outcome_asset(context: dg.AssetExecutionContext, pipeline_result: Dict[str, Any]) -> Dict[str, Any]:
        entries = read_outcome_ledger_entries(outcome_ledger_path, context.run_id)
        final_text = pipeline_result.get("text", "") if isinstance(pipeline_result, dict) else ""
        outcome = summarize_outcome_ledger(entries, final_text, decisions_marker)
        outcome["text"] = final_text
        if isinstance(pipeline_result, dict) and "required_tools_missing" in pipeline_result:
            outcome["required_tools_missing"] = pipeline_result["required_tools_missing"]
        md = {
            "status": dg.MetadataValue.text(outcome["status"]),
            "filed_count": dg.MetadataValue.int(len(outcome["filed"])),
            "would_file_count": dg.MetadataValue.int(len(outcome["would_file"])),
            "refused_count": dg.MetadataValue.int(len(outcome["refused"])),
            "decisions_for_you_count": dg.MetadataValue.int(len(outcome["decisions_for_you"])),
            "summary": dg.MetadataValue.md(outcome["summary"]),
            "drafts": dg.MetadataValue.md(_drafts_markdown(outcome["filed"], outcome["would_file"])),
        }
        if "required_tools_missing" in outcome:
            md["required_tools_missing"] = dg.MetadataValue.json(outcome["required_tools_missing"])
        context.add_output_metadata(md)
        return outcome

    return dg.Definitions(assets=[_pipeline_outcome_asset])


# BEGIN model login (inlined per component; keep copies identical, see tests/test_model_connections.py)
def _model_login(context, resource_key, api_key_env_var=None, api_base_env_var=None, sdk=False, required=False) -> dict:
    """How to sign in to the model: its api_key and api_base, as far as they are known.

    They come from the connection chosen in resource_key, or else from the environment variables. sdk=True names them the
    way the clients of OpenAI and Anthropic do (base_url); without it they are what LiteLLM takes."""
    import os

    if resource_key:
        connection = getattr(context.resources, resource_key)
        login = connection.login() if hasattr(connection, "login") else {
            "api_key": connection.api_key, "api_base": getattr(connection, "base_url", None)}
    else:
        login = {"api_key": os.environ.get(api_key_env_var or ""), "api_base": os.environ.get(api_base_env_var or "")}
        if required and not login["api_key"]:
            raise ValueError(f"Environment variable {api_key_env_var!r} is not set. Set it, or choose a connection.")
    if sdk:
        login = {"api_key": login.get("api_key"), "base_url": login.get("api_base")}
    return {name: value for name, value in login.items() if value}
# END model login


def _run_input_schema(run_input_tag: Optional[str]):
    """Run config of the pipeline: an optional `input`."""
    if not run_input_tag:
        return None
    return {"input": dg.Field(
        str, is_required=False, description=f"This run's input: replaces {{input}} in the prompts. Wins over the {run_input_tag} run tag.")}


def _run_input(context, run_input_tag: Optional[str]) -> Optional[str]:
    """This run's `{input}`: the `input` run config, else the run tag. A blank config value doesn't hide the tag."""
    if not run_input_tag:
        return None
    config = context.op_execution_context.op_config
    typed = config.get("input") if isinstance(config, dict) else None
    return typed or (context.run.tags or {}).get(run_input_tag, typed)


def _pipeline_config_schema(run_input_tag: Optional[str]) -> Dict[str, Any]:
    """Run config of the asset pipeline: `input`, and `change` to have an earlier answer changed instead of made again."""
    return {**(_run_input_schema(run_input_tag) or {}), "change": dg.Field({
        "step": dg.Field(str, description="The step whose answer has to change."),
        "words": dg.Field(str, description="What has to change, in plain words."),
        "answers": dg.Field(dict, description="Step id -> its answer in the earlier run, as text. The step's own is what it changes; steps before it "
                                              "that are listed here aren't run again."),
    }, is_required=False, description="Changes an earlier answer. Steps after the changed one run as usual.")}


_CHANGE_TOLD = """You did this before. Your last answer is at the end of this message. Don't start over: change what is asked for here, keep the rest, and look things up again only when the change needs it. What you made then, such as a file, is still where you left it: change that one, and save it the way your instructions say. Then give the whole answer again, not only what changed.

What to change:
{words}

Your last answer:
{answer}"""


def _changed_steps(steps: List[Dict[str, Any]], change: Optional[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], Dict[str, str]]:
    """The steps for a run that changes an earlier answer, and the answers it can take over. Without `change`: the steps as they are."""
    if not change:
        return steps, {}
    ids = [s.get("id") for s in steps]
    name, answers = change["step"], {str(k): str(v) for k, v in (change.get("answers") or {}).items()}
    if name not in ids:
        raise ValueError(f"change: there is no step {name!r}. Its steps: {', '.join(str(i) for i in ids if i)}.")
    if not change["words"].strip():
        raise ValueError("change: say what has to change, in `words`.")
    if not answers.get(name):
        raise ValueError(f"change: `answers` needs the earlier answer of {name!r}.")
    at = ids.index(name)
    fields = _STEP_MODELS[steps[at]["op"]].model_fields if steps[at].get("op") in _STEP_MODELS else {}
    if "system_prompt" not in fields:
        raise ValueError(f"change: {name!r} is a {steps[at].get('op')} step, which has no instructions to follow. Pick a step that writes an answer.")
    told = _CHANGE_TOLD.replace("{words}", change["words"].strip()).replace("{answer}", answers[name])
    step = {**steps[at], "__change__": told}
    return steps[:at] + [step] + steps[at + 1:], {i: answers[i] for i in ids[:at] if i in answers}


class AgenticPipelineComponent(dg.Component, dg.Model, dg.Resolvable):
    """Standardized agentic pipeline — one YAML, one asset (with named outputs).

    Same "single component, `steps:` list, multiple outputs" shape as the
    other pipeline components (polars_pipeline, warehouse_pipeline,
    pyspark_pipeline, snowpark_pipeline, ml_pipeline).

    9 ops:
      - llm_call:          single LLM call over source text
      - route:             router picks best specialist; specialist answers
      - conditional_route: deterministic branching (regex/contains/equals/
                           jsonpath) picks specialist; no router LLM
      - debate:            N proposers → arbitrator picks winner
      - critique_loop:     drafter → critic → drafter, N iterations;
                           optional `until_score_gte:` stops early on score
      - synthesize:        merge multiple upstream step texts into one
      - mcp_call:          direct MCP tool call (stdio/http/sse/fastmcp),
                           no LLM; `{text}` + `{port_name}` +
                           `{partition.<name>}` substitution in tool_args
      - tool_use_loop:     open-ended LLM+MCP tool loop, bounded by
                           max_iterations, one asset with full trajectory
      - handoff:           hand off to user-provided callable (LangGraph /
                           AutoGen / CrewAI / DSPy)
      - delegate:          dynamic sibling of route/agent_call -- an LLM
                           picks the best-matching agent from a DISCOVERED
                           pool (sibling AgentCardComponent instances +
                           optional external manifest) instead of a fixed
                           inline list, then invokes it over MCP or HTTP

    (Also implemented, not yet listed above: map, extract, classify, reduce,
    self_reflect, sub_pipeline, agent_call -- see the `_OPS` dispatch table
    for the authoritative, current op list.)

    Ops share YAML idioms with the other pipeline components:
      - `id:` names the step output for downstream reference
      - `source: <step_id>` picks upstream text (default = the pipeline's
        original input, not "whatever step ran last" -- see `_ROOT_SOURCE_ID`)
      - `outputs.assets: [step_ids]` picks which step outputs become assets
      - `outputs.text_sinks: [{from, path}]` writes text side files
      - `outputs.json_sinks: [{from, path}]` dumps full step output as JSON
    """

    asset_name_prefix: str = Field(
        description="Prefix for emitted asset names. Each step in outputs.assets becomes '{prefix}_{step_id}'.",
    )
    source: Dict[str, Any] = Field(
        description=(
            "Data source. Shapes: "
            "{kind: literal, text: '...'} | "
            "{kind: file, path: '...'} | "
            "{kind: url, url: '...'} | "
            "{kind: database, query: 'SELECT ...', database_url: '...' or database_url_env_var: '...', row_limit: 500} "
            "(query result rendered as a markdown table) | "
            "{kind: upstream_asset, upstream_asset_key: '...'} | "
            "{kind: jsonl_lookup, path: '...', key: '{tag.webhook/event_id}', match_field: 'body.id', "
            "hash_field: 'body', select: 'body'} (one record of a JSONL file found by id -- e.g. the event a "
            "webhook_inbox_sensor run was started for). "
            "All string fields are {partition_key}-templated."
        ),
    )
    steps: List[StepUnion] = Field(
        description=(
            "Ordered pipeline steps. Each step: {id, op, ...op-specific args} -- `op` "
            "picks which of the 28 typed step shapes below applies (each with its own "
            "required/optional fields, types, defaults, and descriptions -- see "
            "schema.json or `describe_op`/the op's own model for the full, authoritative "
            "field list per op; this field only covers what's common to every op).\n\n"
            "Two wiring modes (choose per step, they compose):\n"
            "  1. **Legacy single-source**: `source: <step_id>` reads that step's "
            "text into `{text}` in the prompt (default, when omitted: the pipeline's "
            "original input -- NOT whatever step ran last. Dependency structure is "
            "always declared, never implied by list position, so omitting `source:` "
            "on several steps makes them independent siblings off the same root, not "
            "an implicit chain). Reserved id `source` = initial pipeline source, "
            "explicit or implicit.\n"
            "  2. **Typed named inputs** (recommended for joins): "
            "`inputs: {<port_name>: {from: <step_id>} | {literal: <value>}}`. "
            "Each port becomes a `{<port_name>}` placeholder in `prompt_template` "
            "AND `system_prompt` (and, for `mcp_call`, in string `tool_args`). "
            "Any step can join from any number of prior steps by port name — the "
            "shape common in agentic-orchestration graphs (fan-out → typed-join).\n\n"
            "32 ops: llm_call, route, conditional_route, debate, critique_loop, "
            "synthesize, mcp_call, tool_use_loop, claude_code, claude_cloud_task, opencode, codex, vibe, hermes, handoff, map, extract, classify, "
            "reduce, self_reflect, sub_pipeline, agent_call, delegate, invoke_component, "
            "filter, group, verify, eval, best_of_n, cascade, plan, decide, approve."
        ),
    )
    outputs: Dict[str, Any] = Field(
        description=(
            "Output declaration. Shape: "
            "{assets: [<step_ids>], text_sinks: [{from, path}], json_sinks: [{from, path}]}. "
            "`assets:` step outputs become first-class Dagster assets; "
            "`text_sinks:` writes step text to disk; `json_sinks:` writes full step dict."
        ),
    )
    policy: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Guardrails on what this pipeline will do on the agent's behalf; omitted = no restrictions. Sections "
            "(all optional): `on_violation: fail|warn` (default fail); `env.allow: [NAME, 'PREFIX_*']` (env vars the "
            "pipeline may read, and the ONLY ones -- plus a minimal PATH/HOME baseline -- handed to MCP stdio "
            "subprocesses); `filesystem.read` / `filesystem.write: [paths]` (allowed roots for file sources and "
            "text/json sinks); `network.allow_hosts: [host, '*.corp.com']` (sources, MCP http/sse servers, remote "
            "agents, LLM api_base); `tools.allow` / `tools.deny: [patterns]` (the model is only shown permitted "
            "tools), `tools.max_calls_per_run: N`, `tools.arg_rules: [{tool, arg, under|hosts|allow_regex|deny_regex}]` "
            "(refuse calls whose arguments leave the sandbox: e.g. a path outside ./data); `components.allow: "
            "[ClassName]` (invoke_component targets); `budget.max_cost_usd|max_tokens|max_llm_calls|max_seconds` (per run) and, with `budget.ledger: {dir, compact_after_days}`, cross-run caps `max_cost_usd_per_day|max_tokens_per_day|max_cost_usd_per_partition|max_cost_usd_per_month`, `budget.breaker: {trip_after_violations, cool_down_minutes, window_minutes}`, `budget.on_unknown_cost: warn|fail`. "
            "Denied tool calls are returned to the model as an error so it can adapt; other violations raise "
            "PolicyViolation (or just log under on_violation: warn). Violations and usage are recorded as step "
            "metadata. NOTE: this is enforcement at the component boundary, not an OS sandbox -- an MCP stdio "
            "server still runs with the worker's OS permissions."
        ),
    )
    receipts: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Optional closed-loop generation receipts. `{resource_key (required: a registered ContextReceiptStoreComponent resource), "
            "caller_id, policy_version, fail_on_error (default false), outcome_signals}`. Records ONE receipt per pipeline run (per "
            "partition): a synthetic item whose source_code_version is the pipeline's prompt version (the experimented steps' version "
            "while an experiment is active), purpose 'generation' or 'experiment:<name>:<variant>'. The id is emitted as asset metadata "
            "`receipt_id` and is available as `{receipt_id}` in text_sinks / json_sinks paths (json sinks also get a `receipt_id` field), so "
            "downstream feedback (receipt_outcome_ingestion mapping.receipt_id) can attach real outcomes. `outcome_signals` (opt-in; "
            "true or {approve: {approved: 0.5, rejected: -0.7, timeout: null}, verify: {pass: 0.5, fail: -0.7}, eval: {min, max}}) records "
            "approve / verify / eval results as outcomes on that receipt (outcome_ref `auto:<step>:<kind>`; eval is scaled from "
            "min..max, default 1..scale, to [-1, 1]). A failed write never fails the run unless fail_on_error. Omit for unchanged behaviour."
        ),
    )
    experiments: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Optional A/B experiment (one at a time): `[{name, steps: [step ids], variants: {<label>: {<step id>: {model | prompt_template | "
            "system_prompt (or system) | temperature | persona | version | max_tokens | api_key_env_var | api_base_env_var}}}, fraction (0,1], "
            "seed (default 0), unit: partition|run (default partition when partitioned), min_outcomes, margin, window_days, resamples, "
            "confidence, bootstrap_seed, promote_when: {confidence, min_outcomes}, max_samples}]`. Control = the base config. Each unit "
            "(partition or run) is assigned to control or the candidate by a pure function of (seed, name, unit key), so a partition "
            "always gets the same variant; the candidate's overrides apply only to the named steps. With `receipts:` the receipt "
            "records the variant's effective prompt version and the WARN check `experiment_verdict` compares the two by real outcomes "
            "(bootstrap interval; reports ready_to_promote, never promotes). Asset code_version is unchanged by an experiment."
        ),
    )
    personas: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Named reusable LLM sub-configs. Each persona bundles "
            "`{model, api_key_env_var, api_base_env_var, system_prompt, "
            "temperature, max_tokens, reasoning_effort, thinking_budget}`. "
            "Reference from any step / sub-config via `persona: <name>`; "
            "declared fields on the persona are merged into the step's "
            "sub-config (explicit inline fields win). Applies to: step-level "
            "(llm_call, classify, extract, reduce, self_reflect, map, "
            "tool_use_loop) and sub-configs (route.router, "
            "route.specialists[*], debate.proposers[*], debate.arbitrator, "
            "critique_loop.drafter, critique_loop.critic, conditional_route."
            "specialists[*])."
        ),
    )
    agents: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Named pre-built agents. Each entry declares `kind:` plus "
            "kind-specific connection config. Reference from a step via "
            "`op: agent_call, agent: <name>`. Supported kinds: "
            "`openai_assistant` (assistant_id + api_key_env_var — creates "
            "thread + message + run + polls), `remote_agent` (arbitrary "
            "HTTP endpoint — bearer / headers auth, POST / GET, sync or "
            "async polling, JSON-path response extraction), `handoff` "
            "(user-provided Python callable — same shape as the `handoff` "
            "op). Use to unify tier-3 pre-built agents behind a stable "
            "step-level interface: swap where an agent lives (OpenAI → "
            "self-hosted → Vercel) by editing the `agents:` block; every "
            "step referencing that agent keeps working."
        ),
    )
    group_name: Optional[str] = Field(default="agents", description="Group name for emitted assets.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds. Default: ['llm', 'agent', 'pipeline'].")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional tags on emitted assets.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    description: Optional[str] = Field(default=None, description="Description on emitted assets.")

    # ── Per-step ops (opt-in; changes the shape of the emitted job) ────
    #
    # When True, the pipeline is emitted as a `@dg.graph_multi_asset` with
    # one @op per step (plus an ingest op and an extract op) instead of a
    # single @multi_asset with one op. Trade-offs:
    #
    #   default (False, single @multi_asset):
    #     - One op per RUN in the Runs page → coarse-grained retry
    #       (if step 6 fails, the whole partition restarts)
    #     - Zero IO-manager overhead between steps (in-memory state dict)
    #     - REAL asset-to-asset lineage: internal_asset_deps (computed from
    #       each step's own source:/sources:/inputs:) is a real @dg.multi_asset
    #       parameter, so the Lineage tab shows the true chain (e.g.
    #       classify -> filter -> digest), staleness propagates correctly,
    #       "materialize downstream" and automation conditions targeting
    #       "everything after filter" all work off that real graph. This is
    #       exactly the pattern dagster-dbt's own `@dbt_assets` uses --
    #       it is ALSO one op (its own docs call it "the op", singular)
    #       whose per-model lineage comes from the dbt manifest the same
    #       way this one comes from internal_asset_deps.
    #
    #   per_step_ops=True (@dg.graph_multi_asset):
    #     - One op PER STEP visible in the Runs page → finer-grained retry
    #       (Dagster's native re-execution can restart from any failed op)
    #     - Each step's state dict passes through the IO manager (default
    #       pickle to filesystem). ~50-200KB per hop for text-heavy
    #       pipelines. Real but not painful.
    #     - Lineage is flat, not a chain: every declared asset shows the
    #       SAME parents (the upstream asset, or none) regardless of which
    #       step actually reads from which -- confirmed directly against
    #       Dagster 1.13.29 that `@dg.graph_multi_asset` has no
    #       internal_asset_deps-equivalent override and does not derive
    #       differentiated per-output lineage from the op graph's own
    #       topology, so there is no way to fix this short of not using
    #       graph_multi_asset at all. If you need real lineage / staleness /
    #       "materialize downstream" / automation conditions targeting a
    #       subset, use the default (per_step_ops: false) -- it already has
    #       all of that; you trade away only the separate per-step boxes in
    #       the Runs page's Flat view (which dagster-dbt's own run page
    #       doesn't have either, for the same underlying reason).
    #
    # can_subset is NOT specific to per_step_ops -- both shapes support it
    # (is_required=False per declared asset either way); per_step_ops only
    # changes whether that subset runs as one op or several.
    per_step_ops: bool = Field(
        default=False,
        description=(
            "When True, emit as a `@dg.graph_multi_asset` with one @op per "
            "step (visible in the Runs page + finer-grained retry). State "
            "dict flows through the IO manager between ops. Lineage is flat "
            "in this mode -- every declared asset shows the same parents "
            "regardless of which step actually reads from which (a real "
            "Dagster API limitation: graph_multi_asset has no "
            "internal_asset_deps-equivalent override). Default False keeps "
            "the single-op @multi_asset shape (coarse retry, no IO overhead) "
            "and has REAL asset-to-asset lineage via internal_asset_deps, so "
            "staleness, 'materialize downstream', and automation conditions "
            "targeting a subset all work correctly. Prefer per_step_ops: "
            "true only when per-step visibility in the Runs page matters "
            "more than real lineage for this particular pipeline."
        ),
    )

    # ── Partitioning (first-class fields, matching sibling components) ──
    # All emitted assets share a partitions_def built from these fields.
    # Use `{partition_key}` in source text / URL / file path / sink paths
    # to substitute per partition at compute time.
    partition_type: Optional[str] = Field(
        default=None,
        description=(
            "Partition type: 'daily' | 'weekly' | 'monthly' | 'hourly' | 'cron' | "
            "'static' | 'dynamic' | 'multi' | None (unpartitioned). 'multi' here means "
            "setting partition_dimensions (two or more axes) rather than a single flat "
            "type -- it isn't one of partition_type's own literal values; "
            "partition_dimensions is set INSTEAD of partition_type (setting both is "
            "rejected at load). 'cron' requires partition_cron_schedule; its "
            "partition_start format follows partition_cron_fmt (default plain "
            "'YYYY-MM-DD', same as daily/weekly/monthly -- only change it for a "
            "sub-daily cron schedule)."
        ),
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
        description=(
            "Start of the time-based partition set. daily/weekly/monthly/multi: a plain "
            "ISO date, 'YYYY-MM-DD' (e.g. '2026-01-01'). hourly is different -- passed "
            "straight through to Dagster's own HourlyPartitionsDefinition(start_date=...) "
            "with no reformatting, which expects 'YYYY-MM-DD-HH:MM' (confirmed directly "
            "against the installed dagster version), e.g. '2026-01-01-00:00' for "
            "midnight. A bare date like '2026-01-01' for partition_type='hourly' fails "
            "with a confusing dagster-internal ValueError (\"time data '...' does not "
            "match format '%Y-%m-%d-%H:%M%z'\"), not a clear error from this component."
        ),
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description=(
            "Comma-separated string OR list — the fixed partition keys "
            "for static/multi partitioning. e.g. ['NVDA', 'TSLA', 'META'] "
            "or 'NVDA,TSLA,META'."
        ),
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition when partition_type='dynamic'.",
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Multi-axis partition spec: list of {name, type, start, values, "
            "dynamic_partition_name}. Set instead of partition_type for "
            "multi-dimensional partitioning."
        ),
    )
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned pipeline. 'multi_run' launches one run per partition (the only "
            "shape this pipeline supports: each run resolves {partition_key}, sink paths and approval keys for exactly one "
            "partition). 'single_run' is REJECTED at load time because one run covering a partition range has no single "
            "partition_key. Leave unset for Dagster's default (one run per partition). Ignored when no partitioning is set."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only. Must be unset or 1: a run with several partitions has no single partition_key.",
    )
    park_warn_after_hours: float = Field(
        default=0.0,
        description="The `pending_approvals` WARN asset check (generated when an approve step has `mode: park`) fails once a parked run has waited "
                    "this many hours. 0 (default) = any parked run warns.",
    )
    park_sensor_interval_seconds: int = Field(
        default=30,
        description="How often the generated `<asset>_approval_resume_sensor` looks for approvals of parked pipelines "
                    "(only generated when an approve step has `mode: park`).",
    )
    retry_policy_max_retries: Optional[int] = Field(
        default=None, ge=0,
        description="How many times Dagster tries again when the agent fails, for example because a model provider is busy. A rejected approval "
                    "and a run stopped by its `policy` are final and never tried again. Tool-using steps go on where they were cut off (see "
                    "remember_finished_calls); every other step is done again, so leave this unset when such a step sends or changes something. "
                    "`policy.budget` counts per try.",
    )
    retry_policy_delay_seconds: Optional[int] = Field(default=None, ge=0, description="Seconds between retries (default 1).")
    retry_policy_backoff: Literal["fixed", "linear", "exponential"] = Field(
        default="fixed", description="How the wait grows: 'fixed' (the same every time), 'linear' or 'exponential'.")
    remember_finished_calls: bool = Field(
        default=True,
        description="Tool-using steps keep every finished model call and tool call until the run is done, so a retry or a re-execution from "
                    "failure goes on where the step was cut off instead of paying for and doing them again. A new run always starts fresh.",
    )
    bucket_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. Everything this pipeline keeps in a bucket of that kind uses it: finished calls, approvals, parked runs and the spending ledger. Default: the machine's own sign-in.")
    finished_calls_dir: Optional[str] = Field(
        default=None,
        description="Where they are kept: a folder or a bucket (`s3://`, `gs://`, `abfs://`). Default: Dagster's own storage folder. Set a bucket "
                    "when a retry can land on another machine (Dagster+ Serverless re-executions, Kubernetes).",
    )
    partition_key_parser: Optional[str] = Field(
        default=None,
        description=(
            "Format template for parsing composite partition keys into named "
            "fields — e.g. '{owner}/{repo}#{issue_number}' means partition key "
            "'dagster-io/dagster#30000' → {owner: 'dagster-io', repo: 'dagster', "
            "issue_number: '30000'}. Each parsed field is then available as "
            "`{partition.<name>}` in tool_args, prompt_template, and "
            "system_prompt (in addition to the raw `{partition_key}`). "
            "Pair with PartitionedAssetLauncherJobComponent for the "
            "config-driven-partition pattern."
        ),
    )
    run_input_tag: Optional[str] = Field(
        default="agentic/input",
        description=(
            "Run tag name carrying a per-run input value for this pipeline's prompts -- a `{input}` "
            "placeholder (usable anywhere {partition_key} is: prompt_template, system_prompt, tool_args, "
            "source.text/path/url, sink paths, ...) substitutes with `context.run.tags[run_input_tag]` when "
            "that tag is set on the run, else `{input}` is left unsubstituted. This is the first-class way "
            "to give an agent a different question each run WITHOUT the dynamic-partition-per-question "
            "workaround (no partition-key sanitization of commas/brackets, no ~200-char cap, no id suffix "
            "to avoid collisions on a repeated question) -- launch the run with this tag set (Launchpad "
            "tags, `dg launch --tags`, or a sensor/job that sets it) instead of creating a partition. "
            "Or type it as run config when launching: ops.<asset_name_prefix>_pipeline.config.input (wins over the tag). "
            "`{partition_key}` keeps working exactly as it does today; the two are independent and may "
            "both be used in the same pipeline. Set to null to disable (frees `{input}` to mean nothing "
            "special, e.g. for a pipeline that gets real per-run data some other way)."
        ),
    )
    llm_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Used by every step, and part of a step, that has no api_key_env_var or api_base_env_var of its own.")
    fallback_models: Optional[List[str]] = Field(default=None, description="Backup models, in this order, for every step whose model can't answer: no credits left, a refused key, its limit reached, or the provider can't be reached. Each signs in with its provider's usual environment variable, such as OPENAI_API_KEY. The metadata of the pipeline's assets says when one answered.")
    context_notes: Optional[str] = Field(
        default=None,
        description=(
            "Free text appended to the system prompt of every LLM-calling step in this pipeline "
            "(llm_call, route, conditional_route, debate, critique_loop, synthesize, map, classify, "
            "extract, reduce, self_reflect, best_of_n, cascade, plan, decide, delegate's picker, "
            "tool_use_loop) under its own heading, naming what's deliberate in the repo/environment "
            "this pipeline reviews -- a demo's artificial flakiness, a test fixture that's supposed "
            "to fail, a known limitation that isn't a bug. Without this, an advisor pipeline has "
            "filed 'fix' findings against exactly the things a repo was built to demonstrate. Not a "
            "substitute for reading the repo's own README/CONTRIBUTING first (put that instruction "
            "in a step's own prompt instead) -- this is for the handful of things worth saying "
            "explicitly even after that, or when no such doc exists. Also surfaced on every emitted "
            "step's own asset metadata (as context_notes) so a person reading one step's output can "
            "see why it was told. mcp_call and verify never call an LLM, so this never reaches them."
        ),
    )
    outcome_ledger_path: Optional[str] = Field(
        default=None,
        description=(
            "Directory a ledger-aware tool server (github_pr_tools/linear_ticket_tools, its own "
            "ledger_path field pointed at this SAME directory) writes this run's consequential "
            "actions into, keyed by run_id -- read by the companion outcome asset (see "
            "emit_outcome_asset). A deterministic mcp_call step that files via such a server works "
            "the same way a litellm_agent/tool_use_loop step would. Unset: the outcome asset still "
            "emits (when enabled), just with empty filed/would_file/refused/decisions_for_you."
        ),
    )
    decisions_marker: str = Field(
        default="decisions for you",
        description=(
            "Heading (case-insensitive) that starts the pipeline's final step's 'decisions for a person' "
            "section at the end of its text. The lines under it fill the outcome asset's decisions_for_you "
            "(\"none\" gives nothing), and the text before it becomes the outcome's `summary` metadata (700 "
            "chars). Empty disables both."
        ),
    )
    emit_outcome_asset: bool = Field(
        default=False,
        description=(
            "Build a companion '{asset_name_prefix}_outcome' asset (same partitions_def as this pipeline) "
            "that collapses this run's outcome-ledger entries (see outcome_ledger_path) plus the pipeline's "
            "own LAST declared output (outputs.assets[-1])'s text into {status, filed, would_file, refused, "
            "decisions_for_you, text} -- matched by run_id, not a wall-clock time window (which mixes "
            "concurrent runs together). Shaped to feed agent_fixture_check directly, same as litellm_agent's "
            "own emit_outcome_asset. A tool_use_loop step's required_tools_missing (see ToolUseLoopStep."
            "required_tool_calls) is passed through when the last declared output is a tool_use_loop step."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners', 'fallback_models'), csv=(), tags=('tags',))

    @staticmethod
    def tools_of_server(server: Dict[str, Any], context) -> List[str]:
        """The names of the tools an entry of a step's `mcp_servers` offers, asked from the server itself. agent_eval limits a test with them."""
        import asyncio

        cfg = _resolve_mcp_server_cfg(server, context, where="tools_of_server")
        cfg = {**cfg, "timeout_seconds": cfg.get("timeout_seconds") or 120}  # one written in Python can start slowly on a busy machine
        return [t["name"] for t in asyncio.run(_discover_mcp_tools_async(context.log, [cfg]))]

    @classmethod
    def get_form_config(cls):
        """Register as an App Managed Component so the Dagster / Dagster+
        UI can create + edit instances of this pipeline via a
        schema-driven form. Requires `dagster>=1.13.8` and the
        `flagComponentInstanceUI` feature flag."""
        from dagster.components.resolved.form_config import ComponentFormConfig

        return ComponentFormConfig(label="Agentic Pipeline", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _validate_policy(self.policy)  # typos in a security config must fail loudly, not silently allow everything
        prefix = self.asset_name_prefix
        # self.steps is the real discriminated union (StepUnion) for schema/validation
        # purposes -- converted back to plain dicts here, immediately, so every runtime
        # helper below (_run_step, _OPS, park/experiment/validation helpers, ...) keeps
        # reading steps exactly as it always has. exclude_unset=True + by_alias=True
        # faithfully replicates the original free-form dict (only keys actually present in
        # the YAML, "from"/"not"/"in" restored from their Python-safe aliases) -- no schema
        # default gets fabricated into a key that was never set.
        steps = [s.model_dump(exclude_unset=True, by_alias=True) for s in self.steps]
        _finished_calls = {"on": self.remember_finished_calls, "dir": self.finished_calls_dir}
        source_config = dict(self.source)
        if source_config.get("kind") == "upstream_asset" and not source_config.get("upstream_asset_key"):
            # `asset_key` is the name other components use; accept it rather than fail with a bare KeyError.
            alias = source_config.pop("asset_key", None)
            if not alias:
                raise ValueError("source kind 'upstream_asset' needs upstream_asset_key (the asset whose value feeds the pipeline)")
            source_config["upstream_asset_key"] = alias
        if source_config.get("kind") == "jsonl_lookup" and not source_config.get("path"):
            raise ValueError("source kind 'jsonl_lookup' needs path (the JSONL file, e.g. webhook_inbox_receiver's inbox)")
        outputs = dict(self.outputs)
        static_problems = _static_pipeline_checks(steps, source_config)
        if static_problems:
            raise ValueError("; ".join(static_problems))
        asset_ids: List[str] = list(outputs.get("assets", []))
        text_sinks: List[Dict[str, Any]] = list(outputs.get("text_sinks", []) or [])
        json_sinks: List[Dict[str, Any]] = list(outputs.get("json_sinks", []) or [])
        partition_key_parser = self.partition_key_parser
        run_input_tag = self.run_input_tag

        # `delegate` steps need AgentCardComponent siblings discovered once,
        # here, at build time -- context.build_defs() only exists on this
        # ComponentLoadContext, not on the runtime AssetExecutionContext the
        # pipeline actually executes with. Only pay for the scan if a
        # delegate step actually wants it (same laziness as
        # EnhancedDataQualityChecks, which only scans siblings when its own
        # `selections` config is set).
        discovered_sibling_cards: List[Dict[str, Any]] = []
        if any(
            s.get("op") == "delegate" and (s.get("registry") or {}).get("discover_siblings", True)
            for s in steps
        ):
            discovered_sibling_cards = _discover_sibling_agent_cards(context)

        if not asset_ids:
            raise ValueError("outputs.assets must list at least one step id.")

        group_name = self.group_name or "agents"
        base_kinds = list(self.kinds or ["llm", "agent"])
        base_tags = dict(self.tags or {})
        _skill_keys_in_use = _collect_skill_resource_keys(steps)
        if _skill_keys_in_use:
            base_tags.setdefault("dagster-community/skill", _safe_tag_value(",".join(sorted(_skill_keys_in_use))))

        # Map step id → op so we can add the op name to that asset's kinds.
        # Router → kinds: [..., 'router'] etc. Lets users filter the asset
        # catalog by "show me every debate step" or "every route step".
        op_by_id = {s.get("id"): s.get("op") for s in steps if s.get("id") and s.get("op")}

        # Resolved partition type for definition metadata -- a single human-readable
        # label regardless of which partitioning shape this pipeline actually uses
        # (flat partition_type, or the multi-axis partition_dimensions shape).
        _resolved_partition_type = self.partition_type or ("multi" if self.partition_dimensions else "none")

        outs = {}
        for aid in asset_ids:
            per_asset_tags = dict(base_tags)
            for k in base_kinds:
                per_asset_tags[f"dagster/kind/{k}"] = ""
            op = op_by_id.get(aid)
            if op:
                per_asset_tags[f"dagster/kind/{op}"] = ""
            # Catalog visibility for a pipeline no one has run yet (0.10.141 only
            # tagged dagster/kind/<op> -- nothing distinguished a never-materialized
            # pipeline's step assets from any other asset at all): a tag naming
            # this pipeline, plus definition metadata identifying which pipeline,
            # which step, which op, what it reads, and the partition shape.
            per_asset_tags["dagster-community/agentic-pipeline"] = _safe_tag_value(prefix)
            _step = next((st for st in steps if st.get("id") == aid), None) or {}
            _reads_refs: List[str] = []
            _src = _step.get("source")
            if isinstance(_src, str):
                _reads_refs.append(_src)
            for _sid in (_step.get("sources") or []):
                if isinstance(_sid, str):
                    _reads_refs.append(_sid)
            for _spec in (_step.get("inputs") or {}).values():
                if isinstance(_spec, dict) and isinstance(_spec.get("from"), str):
                    _reads_refs.append(_spec["from"])
            _reads = ",".join(_reads_refs) if _reads_refs else "source"
            outs[f"{prefix}_{aid}"] = dg.AssetOut(
                code_version=_step_code_version(_step, self.personas, self.policy),
                group_name=group_name,
                description=_step.get("description") or self.description,
                owners=self.owners or None,
                tags=per_asset_tags,
                metadata={
                    "pipeline": dg.MetadataValue.text(prefix),
                    "step": dg.MetadataValue.text(aid),
                    "op": dg.MetadataValue.text(op or ""),
                    "reads": dg.MetadataValue.text(_reads),
                    "partition_type": dg.MetadataValue.text(_resolved_partition_type),
                    # Once per agent, on the first asset it saves.
                    **({"agent_outline": dg.MetadataValue.json(_agent_outline(steps, source_config))} if aid == asset_ids[0] else {}),
                },
                # is_required=False lets can_subset=True omit outputs when
                # the caller materializes a strict subset. When ALL outputs
                # are selected (the default UX), every emission still fires
                # and Dagster verifies completeness — same as before.
                is_required=False,
            )

        ins: Dict[str, dg.AssetIn] = {}
        if source_config.get("kind") == "upstream_asset":
            ins["source"] = dg.AssetIn(
                key=dg.AssetKey.from_user_string(source_config["upstream_asset_key"])
            )

        # ── Internal asset deps — the lineage inside the multi_asset ──
        # The compute function reads step-to-step data via the pipeline's
        # in-memory state dict. But Dagster's asset graph won't SHOW the
        # dependencies between the emitted assets unless we declare
        # `internal_asset_deps` explicitly — otherwise every emitted
        # asset renders as an orphan node.
        #
        # For each emitted step, collect:
        # 1. Every upstream STEP id (from `source:` / `sources:` / typed
        #    `inputs:` `{from: <id>}` refs) that is also in `outputs.assets`.
        # 2. If the step reads from the reserved id `source` (or omits
        #    source and thus defaults to the initial pipeline source)
        #    AND the pipeline source is `upstream_asset`, include the
        #    upstream_asset_key as a parent — otherwise the emitted asset
        #    would show as disconnected from the pipeline's real input.
        emitted_set = set(asset_ids)
        step_by_id = {s.get("id"): s for s in steps if s.get("id")}
        # Reserved id `source` refers to the initial pipeline source.
        # When the source is `upstream_asset`, treat that reserved id as
        # a stand-in for the real upstream asset key.
        _source_upstream_key = (
            source_config["upstream_asset_key"]
            if source_config.get("kind") == "upstream_asset"
            else None
        )
        def _upstream_refs_for_step(step: dict) -> List[str]:
            """Return list of upstream refs (step ids OR the reserved 'source').

            Only includes explicit refs — the omitted-source fallback is
            handled by callers so they can decide how to resolve it.
            """
            ups: List[str] = []
            src = step.get("source")
            if isinstance(src, str):
                ups.append(src)
            for sid in (step.get("sources") or []):
                if isinstance(sid, str):
                    ups.append(sid)
            for _spec in (step.get("inputs") or {}).values():
                if isinstance(_spec, dict) and "from" in _spec:
                    _f = _spec["from"]
                    if isinstance(_f, str):
                        ups.append(_f)
            return ups

        def _also_needs(step: dict) -> List[str]:
            """Earlier steps this one needs besides its input: the step its `when:` rule reads, and what it checks against."""
            evidence = step.get("evidence_source") or []
            return [r for r in ((step.get("when") or {}).get("source"), step.get("reference_source"),
                                *([evidence] if isinstance(evidence, str) else evidence)) if isinstance(r, str)]

        def _resolve_step_parents(step_id: str, seen: Optional[set] = None) -> set:
            """Return the set of AssetKeys that are true asset-graph parents
            of the given emitted step. Walks upstream, skipping over any
            non-emitted intermediate step so lineage stays coherent.
            """
            if seen is None:
                seen = set()
            if step_id in seen:
                return set()
            seen.add(step_id)
            step = step_by_id.get(step_id) or {}
            parents: set = set()
            refs = _upstream_refs_for_step(step)
            # If the step has typed `inputs:` OR `sources:` OR an explicit
            # `source:`, those are authoritative. Otherwise it defaults to
            # the pipeline's root input (_ROOT_SOURCE_ID) — dependency
            # structure is never implied by list position, so a step with
            # no explicit ref is an independent branch off the root, not an
            # implicit continuation of whatever step precedes it.
            if not refs:
                refs = [_ROOT_SOURCE_ID]
            for ref in refs + _also_needs(step):
                if ref == _ROOT_SOURCE_ID:
                    if _source_upstream_key:
                        parents.add(dg.AssetKey.from_user_string(_source_upstream_key))
                elif ref in emitted_set:
                    parents.add(dg.AssetKey([f"{prefix}_{ref}"]))
                elif ref in step_by_id:
                    # Non-emitted intermediate step — inherit its parents.
                    parents.update(_resolve_step_parents(ref, seen))
                # else: unknown ref — ignore silently (compute will error)
            return parents

        internal_asset_deps: Dict[str, set] = {}
        for aid in asset_ids:
            _parents = _resolve_step_parents(aid)
            if _parents:
                internal_asset_deps[f"{prefix}_{aid}"] = _parents

        # ── Partitions_def from first-class fields ──
        # Mirrors HumanApprovalGateComponent's shape. All emitted assets
        # share one partitions_def (they come from ONE multi_asset).
        _partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            self.dynamic_partition_name,
            self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        _backfill_policy = _build_backfill_policy(
            _partitions_def, self.backfill_policy, self.backfill_policy_max_partitions_per_run)
        _validate_approve_partitioning(steps, _partitions_def is not None)
        _validate_approve_options(steps)
        _validate_park_steps(steps)
        _validate_source_partitioning(source_config, steps, _partitions_def)

        # ── Optional receipts + A/B experiment (validated here, at load, so a typo never reaches a run) ──
        _receipts_cfg = _validate_receipts(self.receipts, prefix)
        _experiment = _validate_experiments(self.experiments, steps, self.personas, _partitions_def is not None, _receipts_cfg)
        if _receipts_cfg is None and any("{receipt_id}" in str(sk.get("path", "")) for sk in text_sinks + json_sinks):
            raise ValueError("a sink path uses {receipt_id} but `receipts:` is not configured")
        _receipt_asset = f"{prefix}_{asset_ids[0]}"   # the pipeline's identity in the store: its first declared output
        _exp_check = _build_experiment_check(_experiment, _receipts_cfg, dg.AssetKey([_receipt_asset]))
        _asset_checks = [_exp_check] if _exp_check is not None else []
        if _park_dirs(steps):  # a run whose steps all park ends SUCCESS: this is what says work is pending (both build paths take _asset_checks)
            _asset_checks.append(_build_pending_approvals_check(dg.AssetKey([_receipt_asset]), prefix, _park_dirs(steps), float(self.park_warn_after_hours),
                                                               self.bucket_resource_key))
        _required_keys = {_receipts_cfg["resource_key"]} if _receipts_cfg else set()
        _required_keys |= _collect_mcp_server_resource_keys(steps)
        _required_keys |= {k for c in discovered_sibling_cards if (k := (((c.get("invocation") or {}).get("mcp_server")) or {}).get("server_resource_key"))}
        _required_keys |= _collect_skill_resource_keys(steps)
        _required_keys |= {self.llm_resource_key} if self.llm_resource_key else set()
        _required_keys |= {self.bucket_resource_key} if self.bucket_resource_key else set()

        # ── Branch: per_step_ops selects the emitted shape ────────────
        # (True → graph_multi_asset with N+2 ops; False → single multi_asset)
        if self.per_step_ops:
            return self._with_park(self._build_per_step_ops_defs(
                prefix=prefix, steps=steps, source_config=source_config,
                asset_ids=asset_ids, text_sinks=text_sinks, json_sinks=json_sinks,
                outs=outs, ins=ins, internal_asset_deps=internal_asset_deps,
                partitions_def=_partitions_def,
                partition_key_parser=partition_key_parser,
                discovered_sibling_cards=discovered_sibling_cards,
                backfill_policy=_backfill_policy,
                receipts_cfg=_receipts_cfg, experiment=_experiment, receipt_asset=_receipt_asset,
                asset_checks=_asset_checks, required_keys=_required_keys,
            ), steps=steps, prefix=prefix, asset_ids=asset_ids, partitions_def=_partitions_def)

        # ── Step-dep DAG for can_subset resume ──
        # For any step_id, resolve the transitive-upstream set of OTHER step
        # ids that must have run before it. Used at runtime when the caller
        # subset-materializes a subset of outputs — we run only the needed
        # steps, not the whole pipeline.
        def _direct_step_deps(step: dict) -> List[str]:
            """Step ids this step needs before it can run (excluding 'source').
            A step with no explicit source/sources/inputs has no step-level
            dependency — it reads the root input, same as `_resolve_step_parents`."""
            refs = _upstream_refs_for_step(step) + _also_needs(step)
            return [r for r in refs if r != _ROOT_SOURCE_ID and r in step_by_id]

        _step_direct_deps: Dict[str, List[str]] = {
            s["id"]: _direct_step_deps(s) for s in steps if s.get("id")
        }

        def _closure(target_ids: List[str]) -> List[str]:
            """Return step ids to run, in original `steps:` order, so that
            every target_id has its upstream deps materialized first."""
            need: set = set()
            stack: List[str] = list(target_ids)
            while stack:
                sid = stack.pop()
                if sid in need:
                    continue
                need.add(sid)
                for u in _step_direct_deps.get(sid, []):
                    if u not in need:
                        stack.append(u)
            # Preserve original declared order — steps are already
            # topologically ordered because `_run_step` requires upstreams
            # to be in `state` before dispatch.
            return [s["id"] for s in steps if s.get("id") in need]

        def _pipeline_impl(context: dg.AssetExecutionContext, **kwargs):
            _fs = kwargs.pop("_fo_fs")  # {"step": id}: names the failing step on the failure observation
            _fs["step"] = "ingest"
            _t0 = time.time()
            _require_one_partition(context, _partitions_def is not None)
            partition_key = context.partition_key if context.has_partition_key else None
            if partition_key:
                context.log.info(f"partition-aware materialization: partition_key={partition_key!r}")
            run_input = _run_input(context, run_input_tag)
            if run_input:
                context.log.info(f"run_input set ({len(run_input)} chars)")

            # can_subset: figure out which asset outputs were requested. When
            # the caller selects a strict subset, we run only the steps
            # transitively needed for those outputs — dbt-style per-step
            # resume without splitting into N @asset decorators.
            selected_output_names = set(context.selected_output_names)
            all_output_names = set(outs.keys())
            is_subset = 0 < len(selected_output_names) < len(all_output_names)
            selected_step_ids = (
                [aid for aid in asset_ids if f"{prefix}_{aid}" in selected_output_names]
                if is_subset else list(asset_ids)
            )
            steps_to_run_ids = _closure(selected_step_ids) if is_subset else [s["id"] for s in steps if s.get("id")]
            if is_subset:
                context.log.info(
                    f"can_subset ACTIVE: selected {len(selected_step_ids)}/{len(asset_ids)} asset(s) "
                    f"({sorted(selected_step_ids)}); running {len(steps_to_run_ids)}/{len(steps)} step(s) "
                    f"({steps_to_run_ids}) — skipping the rest"
                )

            # Parse the composite partition_key into named fields BEFORE ingest
            # so source.text / source.path / source.url can reference
            # {partition.<name>} placeholders too.
            partition_fields = _parse_partition_key(partition_key, partition_key_parser)
            if partition_fields:
                context.log.info(
                    f"partition_key_parser matched: {partition_fields}"
                )

            resume_id = _resume_tag(context) if _park_dirs(steps) else None
            _base_state: Dict[str, Any] = {
                "__personas__": self.personas or {}, "__policy__": self.policy or {}, "__agents__": self.agents or {},
                "__sibling_agent_cards__": discovered_sibling_cards, "__pipeline__": {"prefix": prefix, "asset": _receipt_asset},
                "__context_notes__": self.context_notes, "__llm_resource_key__": self.llm_resource_key, "__fallback_models__": self.fallback_models,
            }
            _pver = _code_version({"steps": steps, "source": source_config, "outputs": outputs, "personas": self.personas,
                                   "agents": self.agents, "policy": _policy_for_version(self.policy)})
            state: Dict[str, Any]
            if resume_id:
                # A resumed run does NOT re-ingest or re-run anything: it continues from the checkpoint the parked run wrote.
                state = _load_resumed_state(context, dirs=_park_dirs(steps), ckpt_id=resume_id, base_state=_base_state,
                                            partition_key=partition_key, pipeline_version=_pver,
                                            steps=steps, personas=self.personas, policy=self.policy)
            # Ingest.
            elif source_config.get("kind") == "upstream_asset":
                upstream = kwargs["source"]
                initial_text = _upstream_asset_text(upstream)
                initial_entry = {"text": initial_text, "source_kind": "upstream_asset"}
                context.log.info(f"ingested {len(initial_text)} chars from upstream asset")
            else:
                initial_entry = _ingest(
                    source_config, context,
                    partition_key=partition_key,
                    partition_fields=partition_fields,
                    partitions_def=_partitions_def,
                    run_input=run_input,
                )
                context.log.info(
                    f"ingested {len(initial_entry.get('text', ''))} chars via {source_config.get('kind', 'literal')}"
                )

            if not resume_id:
                # Stash run-context so every op can reach it via _ctx_of(state).
                # Reserved keys `__ctx__` / `__personas__` — never collide with
                # user step ids (`_last_step_id` skips `__`-prefixed keys).
                state = {
                    "source": initial_entry,
                    "__ctx__": {
                        "partition_key": partition_key,
                        "partition_fields": partition_fields,
                        "run_input": run_input,
                        "finished_calls": _finished_calls,
                    },
                    **_base_state,
                    "__t0__": _t0,
                }
                _init_experiment_and_receipt(
                    state, context, experiment=_experiment, receipts=_receipts_cfg, steps=steps, personas=self.personas,
                    asset_key=_receipt_asset, partition_key=partition_key)

            steps_to_run_set = set(steps_to_run_ids)
            run_steps, taken_over = steps, {}
            change = (context.op_execution_context.op_config or {}).get("change")
            if change:
                run_steps, taken_over = _changed_steps(steps, change)
                if change["step"] not in steps_to_run_set:
                    raise ValueError(f"change: {change['step']!r} isn't part of this run. Run {prefix}_{change['step']} too.")
                context.log.info(f"[step {change['step']!r}] changes its earlier answer. Taken over from that run: {sorted(taken_over) or 'nothing'}")
            for step in run_steps:
                if step.get("id") in steps_to_run_set:
                    if step.get("id") in taken_over:
                        state[step["id"]] = {"text": taken_over[step["id"]], "op": step.get("op"), "taken_over": True, "step_id": step["id"], "n_llm_calls": 0}
                        continue
                    if resume_id and step.get("id") in state:
                        continue  # done by the parked run: its result came back with the checkpoint
                    _fs["step"] = step.get("id")
                    _resume_still_mine(state, context)
                    _run_step(step, state, context)
                    _resume_save_progress(state, context)
                    if state.get("__parked__"):
                        break  # a park gate ended this run's work; the rest runs in the resumed run

            _fs["step"] = "sinks_and_emit"
            # Text sinks (partition-aware paths). Creates parent dirs so
            # {partition_key}-templated subdirs Just Work — matters both
            # locally and for Serverless container filesystems.
            # When can_subset is active, only emit sinks whose upstream
            # step is in the selected/needed set.
            _gate_now = (state.get("__parked__") or {}).get("step")
            for sink in text_sinks:
                if sink["from"] not in state or sink["from"] == _gate_now:
                    continue  # subset skipped this step (or the park gate has no result yet); skip its sink too
                from_id = sink["from"]
                path = _sink_path(sink["path"], state, partition_key, partition_fields)
                if from_id not in state:
                    raise ValueError(f"text_sinks: unknown step id {from_id!r}")
                text = state[from_id].get("text", "") if isinstance(state[from_id], dict) else str(state[from_id])
                parent = os.path.dirname(path)
                if parent:
                    os.makedirs(parent, exist_ok=True)
                _pol_path(path, "write")
                with open(path, "w", encoding="utf-8") as f:
                    f.write(text)
                context.log.info(f"text_sink {from_id!r} → {path}")

            # JSON sinks (full step dict, partition-aware paths).
            for sink in json_sinks:
                import json
                from_id = sink["from"]
                if from_id not in state or from_id == _gate_now:
                    continue  # subset skipped this step (or the park gate has no result yet); skip its sink too
                path = _sink_path(sink["path"], state, partition_key, partition_fields)
                parent = os.path.dirname(path)
                if parent:
                    os.makedirs(parent, exist_ok=True)
                _pol_path(path, "write")
                with open(path, "w", encoding="utf-8") as f:
                    json.dump(_sink_entry(state[from_id], state), f, indent=2, default=str)
                context.log.info(f"json_sink {from_id!r} → {path}")

            # Emit assets in declared order — subset only emits SELECTED
            # step_ids (never the upstream-closure ones we had to run to
            # produce them; those would be "unselected outputs" and Dagster
            # rejects yielding those).
            asset_ids_to_emit = (
                [aid for aid in asset_ids if aid in set(selected_step_ids)]
                if is_subset else list(asset_ids)
            )
            if state.get("__parked__"):
                _unknown = [a for a in asset_ids_to_emit if a not in step_by_id]
                if _unknown:
                    raise ValueError(f"outputs.assets references unknown step ids: {_unknown}")
                _pv0 = prompt_versions({"steps": _effective_steps(steps, state.get("__experiment__")), "personas": self.personas})
                _park_write_checkpoint(state, context, asset_ids=asset_ids_to_emit,
                                       selected_outputs=sorted(selected_output_names) if is_subset else None,
                                       pipeline_version=_pver, pv=_pv0,
                                       step_versions=_park_step_versions(_effective_steps(steps, state.get("__experiment__")), self.personas, self.policy))
                asset_ids_to_emit = list(state["__emit_now__"])
            else:
                asset_ids_to_emit = _emit_plan(state, asset_ids_to_emit)
                state["__emitted__"] = list(state.get("__emitted__") or []) + asset_ids_to_emit
            missing = [aid for aid in asset_ids_to_emit if aid not in state]
            if missing:
                raise ValueError(f"outputs.assets references unknown step ids: {missing}")

            # Add materialization metadata for each asset output.
            #
            # Every step surfaces a common core of metadata (text, cost_usd,
            # latency_ms, model_fingerprint, materialized_at, n_llm_calls, op,
            # partition_key) — this is what makes Dagster's asset history the
            # thing you browse instead of job logs. Op-specific fields
            # (router_reasoning, all_proposals, history) come after.
            # can_subset requires yielding Output per selected asset — a
            # positional tuple return would need to line up with declared
            # outs order, which subset mode breaks. Yielding is the modern
            # multi_asset pattern anyway.
            _pv = prompt_versions({"steps": _effective_steps(steps, state.get("__experiment__")), "personas": self.personas})
            _snap = _ledger_snapshot(self.policy, state)
            for aid in asset_ids_to_emit:
                entry = state[aid]
                md: Dict[str, Any] = {}
                if isinstance(entry, dict):
                    text = entry.get("text", "")
                    md[f"{aid}__text"] = dg.MetadataValue.md(text[:2000] if text else "_(empty)_")

                    # Typed core fields — these show up prominently in the UI
                    # and are filterable across the asset's materialization history.
                    # Numeric fields — Dagster+ Insights turns these into
                    # dashboardable time-series with per-metric alerts.
                    if entry.get("cost_usd") is not None:
                        md[f"{aid}__cost_usd"] = dg.MetadataValue.float(float(entry["cost_usd"]))
                    if entry.get("latency_ms") is not None:
                        md[f"{aid}__latency_ms"] = dg.MetadataValue.int(int(entry["latency_ms"]))
                    if entry.get("tokens_total") is not None:
                        md[f"{aid}__tokens_total"] = dg.MetadataValue.int(int(entry["tokens_total"]))
                    if entry.get("n_llm_calls") is not None:
                        md[f"{aid}__n_llm_calls"] = dg.MetadataValue.int(int(entry["n_llm_calls"]))
                    if entry.get("skill_load_count") is not None:
                        md[f"{aid}__skill_load_count"] = dg.MetadataValue.int(int(entry["skill_load_count"]))
                    if entry.get("model_fingerprint"):
                        md[f"{aid}__model_fingerprint"] = dg.MetadataValue.text(str(entry["model_fingerprint"]))
                    if entry.get("materialized_at"):
                        try:
                            md[f"{aid}__materialized_at"] = dg.MetadataValue.timestamp(
                                datetime.fromisoformat(entry["materialized_at"])
                            )
                        except (TypeError, ValueError):
                            md[f"{aid}__materialized_at"] = dg.MetadataValue.text(str(entry["materialized_at"]))
                    if entry.get("op"):
                        md[f"{aid}__op"] = dg.MetadataValue.text(str(entry["op"]))
                    if partition_key is not None:
                        md[f"{aid}__partition_key"] = dg.MetadataValue.text(str(partition_key))
                    if is_subset:
                        md[f"{aid}__subset_mode"] = dg.MetadataValue.text(
                            f"selected={sorted(selected_step_ids)}; ran={steps_to_run_ids}"
                        )

                    # Op-specific rich fields (JSON blobs the UI renders inline).
                    for k, v in entry.items():
                        if k in ("text", "cost_usd", "latency_ms", "tokens_total",
                                 "n_llm_calls", "skill_load_count", "model_fingerprint",
                                 "materialized_at", "op"):
                            continue
                        if k == "usage" and v is not None:
                            md[f"{aid}__usage"] = dg.MetadataValue.json(v)
                        elif k == "all_proposals" and v is not None:
                            md[f"{aid}__proposals"] = dg.MetadataValue.json(v)
                        elif k == "history" and v is not None:
                            md[f"{aid}__history"] = dg.MetadataValue.json(v)
                        elif k == "reasoning" and v:
                            md[f"{aid}__reasoning"] = dg.MetadataValue.md(
                                "\n\n---\n\n".join(f"**{r['model']}**\n\n{r['text']}" for r in v)[:20000]
                            )
                        elif k in ("policy_usage", "policy_violation_detail") and v:
                            md[f"{aid}__{k}"] = dg.MetadataValue.json(v)
                        elif k in _JSON_META_KEYS and v:
                            md[f"{aid}__{k}"] = dg.MetadataValue.json(v)
                        elif k == "tool_call_trace" and v is not None:
                            md[f"{aid}__tool_call_trace"] = dg.MetadataValue.json(v)
                        elif isinstance(v, (str, int, float, bool)):
                            md[f"{aid}__{k}"] = dg.MetadataValue.text(str(v))
                md[f"{aid}__pipeline_version"] = dg.MetadataValue.text(_code_version({
                    "steps": steps, "source": source_config, "outputs": outputs, "personas": self.personas,
                    "agents": self.agents, "policy": _policy_for_version(self.policy)}))
                md.update(_agentic_metadata(aid, entry, state, first=(aid == asset_ids_to_emit[0]), pv=_pv, snapshot=_snap))
                if aid == asset_ids_to_emit[0]:
                    md.update(_park_metadata(state))
                yield dg.Output(value=entry, output_name=f"{prefix}_{aid}", metadata=md)
            if state.get("__parked__"):
                # Pipeline-level fact, as an OBSERVATION on the gate's asset (when it is a declared asset): the asset is not
                # materialized (its value, the decision, does not exist yet), and the Dagster UI shows why.
                _gate = state["__parked__"]["step"]
                if _gate in asset_ids and f"{prefix}_{_gate}" in selected_output_names:
                    yield dg.AssetObservation(asset_key=dg.AssetKey([f"{prefix}_{_gate}"]), metadata=_park_metadata(state))
            elif state.get("__resume__"):
                _resume_archive(state, context, "completed")
            _calls_forget(context, _finished_calls)

        @dg.multi_asset(
            outs=outs,
            name=f"{prefix}_pipeline",
            ins=ins or None,
            internal_asset_deps=internal_asset_deps or None,
            partitions_def=_partitions_def,
            backfill_policy=_backfill_policy,
            can_subset=True,
            required_resource_keys=_required_keys or None,
            retry_policy=_retry_policy_of(self),
            config_schema=_pipeline_config_schema(run_input_tag),
        )
        def _pipeline(context: dg.AssetExecutionContext, **kwargs):
            # File/URL/database ingest and the text/json sinks run in here, outside any step, so the policy
            # must be active for the whole body (steps re-activate it with the same shared usage counters).
            usage: Dict[str, Any] = {}
            _fs: Dict[str, str] = {"step": "ingest"}
            _sign_in_to_buckets(context, self.bucket_resource_key)
            # A failure logs a failure observation for every selected asset that was not yielded yet, then re-raises the original
            # exception. A park gate is NOT a failure: it ends the run successfully without raising.
            with _policy_scope(self.policy, usage):
                yield from _fo_gen(context, _final_gen(context, _pipeline_impl(context, _fo_fs=_fs, **kwargs)), counter=_FO_COUNTER,
                                   asset_keys=lambda: context.selected_asset_keys, output_key=lambda n: dg.AssetKey([n]),
                                   failed_step=_fs)

        return self._with_park(dg.Definitions(assets=[_pipeline], asset_checks=_asset_checks),
                               steps=steps, prefix=prefix, asset_ids=asset_ids, partitions_def=_partitions_def)

    def _with_park(self, defs: dg.Definitions, *, steps: List[Dict[str, Any]], prefix: str, asset_ids: List[str], partitions_def) -> dg.Definitions:
        """Add `<prefix>_approval_resume_job` + `<prefix>_approval_resume_sensor` when any approve step is `mode: park`.
        The job is defined from THIS component's own assets (a sensor may only request runs of jobs it targets, and
        `AssetSelection.all()` fails when assets carry different partitions). Also folds in the companion
        `<prefix>_outcome` asset (see emit_outcome_asset) -- done here, the one spot both the single-op and
        per_step_ops build paths funnel through on their way out, rather than duplicated in each."""
        if self.emit_outcome_asset:
            defs = dg.Definitions.merge(defs, _build_outcome_asset_defs(
                prefix=prefix, asset_ids=asset_ids, partitions_def=partitions_def,
                group_name=self.group_name or "agents",
                outcome_ledger_path=self.outcome_ledger_path,
                decisions_marker=self.decisions_marker,
            ))
        dirs = _park_dirs(steps)
        if not dirs:
            return defs
        keys = [dg.AssetKey([f"{prefix}_{a}"]) for a in asset_ids]
        sel = dg.AssetSelection.assets(*keys)
        check_sel = dg.AssetSelection.checks_for_assets(*keys)
        own = {k.to_user_string() for k in keys}
        job = dg.define_asset_job(name=f"{prefix}_approval_resume_job", selection=_AndAfter([f"{prefix}_{a}" for a in asset_ids]) | check_sel)
        interval = int(self.park_sensor_interval_seconds)

        bucket_keys = {self.bucket_resource_key} if self.bucket_resource_key else None

        @dg.sensor(name=f"{prefix}_approval_resume_sensor", job=job, minimum_interval_seconds=interval, required_resource_keys=bucket_keys,
                   default_status=dg.DefaultSensorStatus.RUNNING,
                   description="Resumes pipelines parked at an approve step (mode: park) once their approval is written.")
        def _resume_sensor(context: dg.SensorEvaluationContext):
            _sign_in_to_buckets(context, self.bucket_resource_key)
            reqs, notes = _park_scan(dirs, prefix, context.instance, partitions_def=partitions_def,
                                     steps=steps, personas=self.personas, policy=self.policy)
            out, runnable = [], own
            if any(set(r["left"]) - own for r in reqs):
                try:
                    in_job = context.repository_def.get_job(f"{prefix}_approval_resume_job").asset_layer.executable_asset_keys
                    runnable = own | {k.to_user_string() for k in in_job}
                except Exception as exc:  # noqa: BLE001 -- the approved work itself still continues
                    context.log.warning(f"could not see what comes after {prefix}: {exc}")
            for r in reqs:
                after = [a for a in r["left"] if a in runnable and a not in own]
                missed = [a for a in r["left"] if a not in runnable]
                if missed:
                    context.log.warning(f"{r['checkpoint']['id']}: not part of the run that continues, so run them yourself: {missed}")
                sel_out = [*(r.get("selected_outputs") or sorted(own)), *after]
                out.append(dg.RunRequest(
                    run_key=r["run_key"], tags=r["tags"], partition_key=r["partition_key"],
                    asset_selection=[dg.AssetKey.from_user_string(o) for o in sel_out]))
                context.log.info(f"resuming {r['checkpoint']['id']} ({r['reason']})")
            for n in notes:
                context.log.info(n)
            if not out:
                return dg.SkipReason("; ".join(notes) or "no parked pipelines")
            return dg.SensorResult(run_requests=out)

        # The `pending_approvals` check is attached to the pipeline's FIRST asset, and a check only runs when its asset is materialized in
        # the run. A RESUMED run does not re-materialize that asset (the parked run did), so the WARN would stay stale after the resume.
        # This second sensor re-evaluates the check (a checks-only job) whenever the set of pending checkpoints, or which of them are
        # past park_warn_after_hours, changes -- so the WARN appears when a run parks and clears when the last one finishes.
        first_key = dg.AssetKey([f"{prefix}_{asset_ids[0]}"])
        check_job = dg.define_asset_job(name=f"{prefix}_pending_approvals_job", selection=dg.AssetSelection.checks_for_assets(first_key))
        warn_after = float(self.park_warn_after_hours)

        @dg.sensor(name=f"{prefix}_pending_approvals_sensor", job=check_job, minimum_interval_seconds=interval, required_resource_keys=bucket_keys,
                   default_status=dg.DefaultSensorStatus.RUNNING,
                   description="Re-evaluates the pending_approvals asset check when the pipeline's parked runs change (a run parks, a resume finishes, "
                               "a parked run passes park_warn_after_hours).")
        def _pending_sensor(context: dg.SensorEvaluationContext):
            _sign_in_to_buckets(context, self.bucket_resource_key)
            now = _park_now()
            rows = []
            for c in _park_pending(dirs, prefix):
                t = _parse_iso(c.get("created_at"))
                late = t is not None and (now - t).total_seconds() / 3600.0 >= warn_after
                rows.append(f"{c['id']}:{int(late)}")
            digest = "|".join(sorted(rows))
            if digest == (context.cursor or ""):
                return dg.SkipReason("pending approvals unchanged")
            first = context.cursor is None and not digest  # nothing has ever been parked: just start tracking
            context.update_cursor(digest)
            if first:
                return dg.SkipReason("no parked pipelines")
            import hashlib
            return dg.RunRequest(run_key=f"pa:{hashlib.sha1((digest + '#' + now.isoformat()).encode()).hexdigest()[:16]}")

        return dg.Definitions.merge(defs, dg.Definitions(jobs=[job, check_job], sensors=[_resume_sensor, _pending_sensor]))

    # ── Per-step-ops build path ──────────────────────────────────────
    #
    # Same runtime semantics as the single-op path — same _run_step,
    # same op executors, same state dict shape. But each step becomes
    # its OWN Dagster @op, so the Runs page shows N ops instead of 1
    # and Dagster's built-in per-op retry can restart from any failed
    # step. State dict passes through the IO manager between ops.

    def _build_per_step_ops_defs(
        self,
        *,
        prefix: str,
        steps: List[Dict[str, Any]],
        source_config: Dict[str, Any],
        asset_ids: List[str],
        text_sinks: List[Dict[str, Any]],
        json_sinks: List[Dict[str, Any]],
        outs: Dict[str, Any],
        ins: Dict[str, Any],
        internal_asset_deps: Dict[str, set],
        partitions_def,
        partition_key_parser: Optional[str],
        discovered_sibling_cards: Optional[List[Dict[str, Any]]] = None,
        backfill_policy=None,
        receipts_cfg: Optional[Dict[str, Any]] = None,
        experiment: Optional[Dict[str, Any]] = None,
        receipt_asset: Optional[str] = None,
        asset_checks: Optional[List[Any]] = None,
        required_keys: Optional[set] = None,
    ) -> dg.Definitions:
        _self = self  # captured for closure use in ops
        _finished_calls = {"on": self.remember_finished_calls, "dir": self.finished_calls_dir}
        required_keys = required_keys or set()
        discovered_sibling_cards = discovered_sibling_cards or []
        _park_cfg_dirs = _park_dirs(steps)
        _pver = _code_version({"steps": steps, "source": source_config, "outputs": dict(self.outputs), "personas": self.personas,
                               "agents": self.agents, "policy": _policy_for_version(self.policy)})

        def _base_state() -> Dict[str, Any]:
            return {"__personas__": _self.personas or {}, "__policy__": _self.policy or {}, "__agents__": _self.agents or {},
                    "__sibling_agent_cards__": discovered_sibling_cards, "__pipeline__": {"prefix": prefix, "asset": receipt_asset},
                    "__context_notes__": _self.context_notes, "__llm_resource_key__": _self.llm_resource_key,
                    "__fallback_models__": _self.fallback_models}

        def _fo_op_guard(step_label: str):
            """Per-step op wrapper: when the op raises, log the failure observation for every selected asset (in per-step mode all
            assets are emitted by the terminal extract op, so none of them completed), then re-raise the original exception."""
            def deco(fn):
                import functools

                @functools.wraps(fn)
                def wrapper(context, *a, **kw):
                    try:
                        _sign_in_to_buckets(context, _self.bucket_resource_key)
                        return fn(context, *a, **kw)
                    except Exception as exc:
                        final = _final_failure(context, exc)
                        _fo_emit(context, final or exc, counter=_FO_COUNTER, asset_keys=lambda: context.selected_asset_keys, failed_step=step_label)
                        if final:
                            raise final from exc
                        raise
                return wrapper
            return deco

        def _maybe_resume(context, partition_key):
            """The resumed run's state (claimed + loaded from the checkpoint) when this run carries the resume tag, else None."""
            rid = _resume_tag(context) if _park_cfg_dirs else None
            if not rid:
                return None
            return _load_resumed_state(context, dirs=_park_cfg_dirs, ckpt_id=rid, base_state=_base_state(),
                                       partition_key=partition_key, pipeline_version=_pver,
                                       steps=steps, personas=_self.personas, policy=_self.policy)

        # --- ingest op ---
        # Same behavior as the multi_asset's inline ingest: read source
        # config (literal / file / url / upstream_asset), build initial
        # state dict with `source` + `__ctx__`.
        source_kind = source_config.get("kind", "literal")
        upstream_asset_source = source_kind == "upstream_asset"

        if upstream_asset_source:
            # Special-case: ingest op has an asset input (the upstream).
            upstream_key = source_config["upstream_asset_key"]

            @dg.op(name=f"{prefix}_ingest", ins={"source": dg.In(dagster_type=Any)}, required_resource_keys=required_keys, retry_policy=_retry_policy_of(_self),
                   config_schema=_run_input_schema(self.run_input_tag))
            @_fo_op_guard(f"{prefix}_ingest")
            def _ingest_op(context: dg.OpExecutionContext, source):
                _require_one_partition(context, partitions_def is not None)
                partition_key = context.partition_key if context.has_partition_key else None
                partition_fields = _parse_partition_key(partition_key, partition_key_parser)
                run_input = _run_input(context, _self.run_input_tag)
                _resumed = _maybe_resume(context, partition_key)
                if _resumed is not None:
                    return _resumed
                initial_text = _upstream_asset_text(source)
                initial_entry = {"text": initial_text, "source_kind": "upstream_asset"}
                context.log.info(
                    f"[{prefix}_ingest] {len(initial_text)} chars from upstream asset "
                    f"partition_key={partition_key!r}"
                )
                _st = {
                    "source": initial_entry,
                    "__ctx__": {
                        "partition_key": partition_key,
                        "partition_fields": partition_fields,
                        "run_input": run_input,
                        "finished_calls": _finished_calls,
                    },
                    **_base_state(),
                    "__t0__": time.time(),
                }
                _init_experiment_and_receipt(
                    _st, context, experiment=experiment, receipts=receipts_cfg, steps=steps, personas=_self.personas,
                    asset_key=receipt_asset, partition_key=partition_key)
                return _st
        else:
            @dg.op(name=f"{prefix}_ingest", required_resource_keys=required_keys, retry_policy=_retry_policy_of(_self), config_schema=_run_input_schema(self.run_input_tag))
            @_fo_op_guard(f"{prefix}_ingest")
            def _ingest_op(context: dg.OpExecutionContext):
                _require_one_partition(context, partitions_def is not None)
                partition_key = context.partition_key if context.has_partition_key else None
                partition_fields = _parse_partition_key(partition_key, partition_key_parser)
                run_input = _run_input(context, _self.run_input_tag)
                _resumed = _maybe_resume(context, partition_key)
                if _resumed is not None:
                    return _resumed
                _usage: Dict[str, Any] = {}
                with _policy_scope(_self.policy, _usage):
                    initial_entry = _ingest(
                        source_config, context,
                        partition_key=partition_key, partition_fields=partition_fields,
                        partitions_def=partitions_def, run_input=run_input,
                    )
                context.log.info(
                    f"[{prefix}_ingest] {len(initial_entry.get('text', ''))} chars "
                    f"via {source_kind} partition_key={partition_key!r}"
                )
                _st = {
                    "source": initial_entry,
                    "__ctx__": {
                        "partition_key": partition_key,
                        "partition_fields": partition_fields,
                        "run_input": run_input,
                        "finished_calls": _finished_calls,
                    },
                    **_base_state(),
                    "__policy_usage__": _usage,
                    "__t0__": time.time(),
                }
                _init_experiment_and_receipt(
                    _st, context, experiment=experiment, receipts=receipts_cfg, steps=steps, personas=_self.personas,
                    asset_key=receipt_asset, partition_key=partition_key)
                return _st

        # --- step ops (one per step) ---
        # Each takes prior state, runs its step, returns updated state.
        # Names are namespaced with the prefix so multiple pipelines in
        # the same project don't collide.

        def _make_step_op(step: Dict[str, Any]):
            step_id = step["id"]
            op_name = f"{prefix}_{step_id}"

            @dg.op(name=op_name, required_resource_keys=required_keys, retry_policy=_retry_policy_of(_self))
            @_fo_op_guard(step_id)
            def _step_op(context: dg.OpExecutionContext, state: Dict[str, Any]) -> Dict[str, Any]:
                # State comes in from the IO manager (a fresh dict each hop
                # is what we want anyway). _run_step mutates in place.
                new_state = dict(state)
                if new_state.get("__parked__"):
                    context.log.info(f"[{step_id}] not run: the pipeline is parked at approve step {new_state['__parked__']['step']!r}")
                    return new_state
                if new_state.get("__resume__") and step_id in new_state:
                    context.log.info(f"[{step_id}] already done by the parked run; skipped")
                    return new_state
                _resume_still_mine(new_state, context)
                _run_step(step, new_state, context)
                _resume_save_progress(new_state, context)
                if new_state.get("__parked__"):
                    _park_write_checkpoint(new_state, context, asset_ids=asset_ids, selected_outputs=None, pipeline_version=_pver,
                                           pv=prompt_versions({"steps": _effective_steps(steps, new_state.get("__experiment__")),
                                                               "personas": _self.personas}),
                                           step_versions=_park_step_versions(_effective_steps(steps, new_state.get("__experiment__")),
                                                                             _self.personas, _self.policy))
                return new_state

            return _step_op

        step_ops: List[Any] = []
        for step in steps:
            if step.get("op") == "plan":
                # Expanded into a fixed chain of round graphs, each fanning out that
                # round's mutually-independent tasks as real concurrent ops -- see the
                # module comment above `_PLAN_JSON_HINT_V2` for why. The surrounding
                # `for step_op in step_ops: state = step_op(state)` composition below
                # needs no change: a @dg.graph callable composes exactly like a plain op.
                step_ops.extend(_make_plan_round_ops(step, prefix=prefix, fo_op_guard=_fo_op_guard, required_resource_keys=required_keys,
                                                     llm_resource_key=_self.llm_resource_key, fallback_models=_self.fallback_models))
            else:
                step_ops.append(_make_step_op(step))

        # --- extract op (yields all declared asset outputs) ---
        # Also handles text_sinks + json_sinks (same as the single-op path).
        # Yields one Output per declared asset, with full metadata.
        extract_outs = {f"{prefix}_{aid}": dg.Out(is_required=False) for aid in asset_ids}

        @dg.op(name=f"{prefix}_extract", out=extract_outs, required_resource_keys=required_keys, retry_policy=_retry_policy_of(_self))
        def _extract_op(context: dg.OpExecutionContext, state: Dict[str, Any]):
            _sign_in_to_buckets(context, _self.bucket_resource_key)
            yield from _fo_gen(context, _extract_body(context, state), counter=_FO_COUNTER,
                               asset_keys=lambda: context.selected_asset_keys, output_key=lambda n: dg.AssetKey([n]),
                               failed_step=f"{prefix}_extract")

        def _extract_body(context: dg.OpExecutionContext, state: Dict[str, Any]):
            partition_key = context.partition_key if context.has_partition_key else None
            partition_fields = _parse_partition_key(partition_key, partition_key_parser)

            with _policy_scope(_self.policy, state.setdefault("__policy_usage__", {})):
                # Sinks (same code as single-op path).
                _parked = bool(state.get("__parked__"))
                for sink in text_sinks:
                    from_id = sink["from"]
                    if _parked and from_id not in state:
                        continue  # parked before this step: its sink is written by the resumed run
                    path = _sink_path(sink["path"], state, partition_key, partition_fields)
                    if from_id not in state:
                        raise ValueError(f"text_sinks: unknown step id {from_id!r}")
                    text = state[from_id].get("text", "") if isinstance(state[from_id], dict) else str(state[from_id])
                    parent = os.path.dirname(path)
                    if parent:
                        os.makedirs(parent, exist_ok=True)
                    _pol_path(path, "write")
                    with open(path, "w", encoding="utf-8") as f:
                        f.write(text)
                    context.log.info(f"text_sink {from_id!r} → {path}")

                for sink in json_sinks:
                    import json as _json
                    from_id = sink["from"]
                    if _parked and from_id not in state:
                        continue
                    path = _sink_path(sink["path"], state, partition_key, partition_fields)
                    if from_id not in state:
                        raise ValueError(f"json_sinks: unknown step id {from_id!r}")
                    parent = os.path.dirname(path)
                    if parent:
                        os.makedirs(parent, exist_ok=True)
                    _pol_path(path, "write")
                    with open(path, "w", encoding="utf-8") as f:
                        _json.dump(_sink_entry(state[from_id], state), f, indent=2, default=str)
                    context.log.info(f"json_sink {from_id!r} → {path}")

            # Emit each declared asset as its own Output with metadata.
            if _parked:
                to_emit = list(state["__emit_now__"])  # decided (and checkpointed) by the step op that parked
            else:
                to_emit = _emit_plan(state, asset_ids)
            missing = [aid for aid in to_emit if aid not in state]
            if missing:
                raise ValueError(f"outputs.assets references unknown step ids: {missing}")

            _pv = prompt_versions({"steps": _effective_steps(steps, state.get("__experiment__")), "personas": _self.personas})
            _snap = _ledger_snapshot(_self.policy, state)
            for aid in to_emit:
                entry = state[aid]
                md = _build_step_metadata(aid, entry, partition_key)
                md[f"{aid}__pipeline_version"] = dg.MetadataValue.text(_code_version({
                    "steps": steps, "source": source_config, "outputs": dict(_self.outputs), "personas": _self.personas,
                    "agents": _self.agents, "policy": _policy_for_version(_self.policy)}))
                md.update(_agentic_metadata(aid, entry, state, first=(aid == to_emit[0]), pv=_pv, snapshot=_snap))
                if aid == to_emit[0]:
                    md.update(_park_metadata(state))
                yield dg.Output(
                    entry, output_name=f"{prefix}_{aid}", metadata=md,
                )
            if _parked:
                _gate = state["__parked__"]["step"]
                if _gate in asset_ids:
                    yield dg.AssetObservation(asset_key=dg.AssetKey([f"{prefix}_{_gate}"]), metadata=_park_metadata(state))
            elif state.get("__resume__"):
                _resume_archive(state, context, "completed")
            _calls_forget(context, _finished_calls)

        # --- wire the graph ---
        # graph_multi_asset derives asset-to-asset deps from the graph
        # topology automatically — no `internal_asset_deps` needed here.
        # can_subset works natively because each asset comes from the
        # same terminal `_extract_op` yielding is_required=False Outputs.
        @dg.graph_multi_asset(
            outs=outs,
            name=f"{prefix}_pipeline",
            ins=ins or None,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            can_subset=True,
            # `input` sits at the same place in the run config as without per_step_ops; the ingest op is the one that reads it
            config=dg.ConfigMapping(
                config_schema=_run_input_schema(self.run_input_tag),
                config_fn=lambda cfg: {f"{prefix}_ingest": {"config": {"input": cfg["input"]}}} if "input" in cfg else {},
            ) if self.run_input_tag else None,
        )
        def _pipeline_graph(**kwargs):
            # Ingest → chain step ops → extract.
            if upstream_asset_source:
                state = _ingest_op(source=kwargs["source"])
            else:
                state = _ingest_op()
            for step_op in step_ops:
                state = step_op(state)
            # Extract op yields multiple named outputs; graph_multi_asset
            # picks them up by asset name.
            return _extract_op(state)

        return dg.Definitions(assets=[_pipeline_graph], asset_checks=asset_checks or [])


# BEGIN failure-observation contract (inlined per component; keep copies identical -- see tests/test_failure_observation_contract.py)
# Open-source Dagster never emits ASSET_FAILED_TO_MATERIALIZE when an asset step fails, so a failed asset is visible only as a failed
# RUN. This contract logs an AssetObservation per asset the failing step was producing (metadata: failure_status, failure_reason,
# error_class, error_message [redacted, <=500 chars], will_retry, failed_step, run_id, plus the component's numeric `<prefix>_failures`)
# BEFORE the original exception is re-raised untouched. Emission can never mask the failure: it has its own try/except.
import re as _fo_re

_FO_REASONS = ("FAILED_TO_MATERIALIZE", "POLICY_VIOLATION", "BUDGET_EXCEEDED", "APPROVAL_REJECTED", "UPSTREAM_ERROR", "UNKNOWN")
_FO_URL_CRED = _fo_re.compile(r"([A-Za-z][A-Za-z0-9+.\-]*://)[^/\s:@]+:[^/\s@]+@")
_FO_AUTH = _fo_re.compile(r"(?i)(authorization[\"']?\s*[:=]\s*[\"']?)(?:(bearer|basic|token)\s+)?[^\s\"',;]+")
_FO_BEARER = _fo_re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=\-]{8,}")
_FO_KV = _fo_re.compile(
    r"(?i)\b([\w.\-]*(?:password|passwd|pwd|secret|token|api[_\-]?key|apikey|access[_\-]?key|private[_\-]?key|credential|auth[_\-]?key)[\w.\-]*"
    r"[\"']?\s*[:=]\s*[\"']?)[^\s\"',;&]+")
_FO_TOKENS = _fo_re.compile(
    r"\b(?:sk-[A-Za-z0-9_\-]{16,}|gh[pousr]_[A-Za-z0-9]{20,}|xox[abprs]-[A-Za-z0-9\-]{10,}|AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z_\-]{30,}"
    r"|eyJ[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]*)")
_FO_BLOB = _fo_re.compile(r"[A-Za-z0-9+/_=\-]{40,}")


def _fo_blob(m) -> str:
    s = m.group(0)
    # a long unbroken run with a digit and a letter, and not mostly path separators, is a key / base64 / hash, not prose or a path
    if any(c.isdigit() for c in s) and any(c.isalpha() for c in s) and s.count("/") / len(s) < 0.05:
        return "[REDACTED]"
    return s


def _fo_redact(text: Any, limit: int = 500) -> str:
    """Strip credentials from an error message, THEN truncate (so a secret cut in half can never survive)."""
    s = str(text)[:5000]
    s = _FO_URL_CRED.sub(r"\1[REDACTED]@", s)
    s = _FO_AUTH.sub(lambda m: m.group(1) + ((m.group(2) + " ") if m.group(2) else "") + "[REDACTED]", s)
    s = _FO_BEARER.sub(lambda m: m.group(1) + " [REDACTED]", s)
    s = _FO_KV.sub(lambda m: m.group(1) + "[REDACTED]", s)
    s = _FO_TOKENS.sub("[REDACTED]", s)
    s = _FO_BLOB.sub(_fo_blob, s)
    return s[:limit]


def _fo_reason(exc: BaseException) -> str:
    """Map an exception to a Dagster-AssetMaterializationFailureReason-style name."""
    try:
        import dagster as dg
        if isinstance(exc, dg.Failure):
            for k, v in (exc.metadata or {}).items():
                if k == "failure_reason" and str(getattr(v, "value", v)) in _FO_REASONS:
                    return str(getattr(v, "value", v))
        names = {c.__name__ for c in type(exc).__mro__}
        if "ApprovalRejected" in names:
            return "APPROVAL_REJECTED"
        if "PolicyViolation" in names:
            return "BUDGET_EXCEEDED" if _fo_re.match(r"\s*\[policy:(budget|breaker)\]", str(exc)) else "POLICY_VIOLATION"
        if "BudgetExceeded" in names:
            return "BUDGET_EXCEEDED"
        if "UpstreamError" in names:
            return "UPSTREAM_ERROR"
        return "FAILED_TO_MATERIALIZE"
    except Exception:
        return "UNKNOWN"


def _fo_will_retry(context: Any, exc: BaseException) -> Optional[str]:
    """'true'/'false' when the run's retry policy makes it knowable (op RetryPolicy, else run-retry tags), else None."""
    try:
        import dagster as dg
        if isinstance(exc, dg.Failure) and exc.allow_retries is False:
            return "false"
        oc = getattr(context, "op_execution_context", context)
        pol = oc.op_def.retry_policy
        if pol is not None:
            return "true" if oc.retry_number < pol.max_retries else "false"
        tags = oc.run.tags or {}
        if tags.get("dagster/max_retries") is not None:
            return "true" if int(tags.get("dagster/retry_number", 0)) < int(tags["dagster/max_retries"]) else "false"
    except Exception:
        pass
    return None


def _fo_partitions(context: Any) -> list:
    try:
        if context.has_partition_key:
            return [context.partition_key]
        if context.has_partition_key_range:
            ks = list(context.partition_keys)
            return ks if 0 < len(ks) <= 100 else [None]
    except Exception:
        pass
    return [None]


def _fo_emit(context: Any, exc: BaseException, *, counter: Dict[str, Any], asset_keys: Any, failed_step: Any = None,
             reason: Optional[str] = None, skip: Any = ()) -> None:
    """Log the failure AssetObservation(s). NEVER raises: a problem here is a warning, the caller re-raises the original.
    `asset_keys`: list or callable; `failed_step`: str, {"step": id} or callable; `skip`: asset keys already materialized
    (the marker "*" = all of them)."""
    try:
        import dagster as dg
        if isinstance(exc, dg.RetryRequested):
            return  # a requested retry is not a failure
        if "*" in skip:
            return
        keys = [k for k in (asset_keys() if callable(asset_keys) else asset_keys) if k not in skip]
        failed_step = failed_step() if callable(failed_step) else (failed_step.get("step") if isinstance(failed_step, dict) else failed_step)
        msg = getattr(exc, "description", None) if isinstance(exc, dg.Failure) else None
        md: Dict[str, Any] = {
            "failure_status": dg.MetadataValue.text("failed"),
            "failure_reason": dg.MetadataValue.text(reason or _fo_reason(exc)),
            "error_class": dg.MetadataValue.text(type(exc).__name__),
            "error_message": dg.MetadataValue.text(_fo_redact(msg or str(exc) or type(exc).__name__)),
        }
        wr = _fo_will_retry(context, exc)
        if wr is not None:
            md["will_retry"] = dg.MetadataValue.text(wr)
        if failed_step:
            md["failed_step"] = dg.MetadataValue.text(str(failed_step))
        try:
            md["run_id"] = dg.MetadataValue.text(str(context.run.run_id))
        except Exception:
            pass
        md.update(counter)
        parts = _fo_partitions(context)
        for key in keys:
            for p in parts:
                try:
                    context.log_event(dg.AssetObservation(asset_key=key, partition=p, metadata=md))
                except Exception as e:  # noqa: BLE001
                    context.log.warning(f"failure observation for {key} could not be logged: {e!r}")
    except Exception as e:  # noqa: BLE001
        try:
            context.log.warning(f"failure observation could not be emitted: {e!r}")
        except Exception:
            pass


def _fo_gen(context: Any, gen: Any, *, counter: Dict[str, Any], asset_keys: Any, output_key: Any = None, failed_step: Any = None):
    """Pass a generator asset body's events through; on an exception log the failure observation for every asset that had not
    been yielded yet, then re-raise the ORIGINAL exception (bare `raise`). `output_key(name)` maps a yielded Output's name to its
    asset key (default: any Output/MaterializeResult marks every key done); `failed_step` is a dict {"step": id} or a callable."""
    done: set = set()
    try:
        for ev in gen:
            name = getattr(ev, "output_name", None)
            if name is not None or type(ev).__name__ == "MaterializeResult":
                k = getattr(ev, "asset_key", None) or (output_key(name) if output_key else None)
                done.add(k if k is not None else "*")
            yield ev
    except Exception as exc:
        _fo_emit(context, exc, counter=counter, asset_keys=asset_keys, failed_step=failed_step, skip=done)
        raise
# END failure-observation contract


def _retry_policy_of(comp: Any) -> Optional[dg.RetryPolicy]:
    if not comp.retry_policy_max_retries:
        return None
    grows = None if comp.retry_policy_backoff == "fixed" else dg.Backoff[comp.retry_policy_backoff.upper()]
    delay = comp.retry_policy_delay_seconds
    return dg.RetryPolicy(max_retries=comp.retry_policy_max_retries, delay=1 if delay is None else delay, backoff=grows)


def _final_failure(context: Any, exc: BaseException) -> Optional[dg.Failure]:
    """The failure Dagster won't try again: a person said no, or the run reached a limit. None for any other, and without a retry policy."""
    if isinstance(exc, dg.Failure) or getattr(context, "op_execution_context", context).op_def.retry_policy is None:
        return None
    reason = _fo_reason(exc)
    if reason not in ("APPROVAL_REJECTED", "BUDGET_EXCEEDED", "POLICY_VIOLATION"):
        return None
    return dg.Failure(description=str(exc), metadata={"failure_reason": dg.MetadataValue.text(reason)}, allow_retries=False)


def _final_gen(context: Any, gen: Any):
    try:
        yield from gen
    except Exception as exc:
        final = _final_failure(context, exc)
        if final:
            raise final from exc
        raise


# Insights counter for this component (a numeric MetadataValue, so Insights can chart failures).
_FO_COUNTER = {"agentic_failures": dg.MetadataValue.int(1)}


# BEGIN backup models (inlined per component; keep copies identical, see tests/test_backup_models.py)
_NOT_NOW: dict = {}  # (model, key) -> (until when it isn't asked again, why)


def _cant_answer(model, error):
    """Why this model can't answer anything at the moment. None when it is about this one request: another model would only hide that."""
    kind, said, code = type(error).__name__.lower(), str(error).lower(), getattr(error, "status_code", None)
    if str(model).startswith("claude-code/") and isinstance(error, RuntimeError):
        return f"can't answer ({str(error)[:200]})"
    if code == 402 or any(s in said for s in ("credit balance is too low", "credits are depleted", "insufficient_quota", "insufficient credits", "insufficient balance")):
        return "is out of credits"
    if code in (401, 403) or "authentication" in kind or "permissiondenied" in kind:
        return "doesn't accept the key"
    if code == 429 or "ratelimit" in kind:
        return "is at its limit"
    if (isinstance(code, int) and code >= 500) or any(s in kind for s in ("timeout", "connection", "serviceunavailable", "internalserver")):
        return "can't be reached"
    return None


def _ask_or_backup(ask, call, backups, stepped_in):
    """`ask(call)`. When its model can't answer, the first of the backup models that can does, and `stepped_in` gets a line that says so.

    A backup signs in with its provider's usual environment variable, or as the model does when it is of the same provider."""
    import time

    model, me = call.get("model"), (call.get("model"), call.get("api_key"))
    until, why = _NOT_NOW.get(me, (0, None))
    first = None
    if not backups or time.time() >= until:
        try:
            return ask(call)
        except Exception as e:  # noqa: BLE001 - which class it is differs per provider
            why, first = _cant_answer(model, e), e
            if not backups or not why:
                raise
            if why in ("is out of credits", "doesn't accept the key"):  # that takes a person: don't lose time on it for every row
                _NOT_NOW[me] = (time.time() + 600, why)

    def provider(name):
        try:
            import litellm
            return litellm.get_llm_provider(name)[1]
        except Exception:  # noqa: BLE001
            return str(name).split("/")[0]

    said = [f"{model} {why}"]
    for other in backups:
        other = f"gemini/{other}" if str(other).startswith("gemini-") else other  # without it LiteLLM asks Vertex AI
        if other == model:
            continue
        theirs = ("thinking", "thinking_budget", "reasoning_effort") + (() if provider(other) == provider(model) else ("api_key", "api_base", "api_version"))
        try:
            answer = ask({**{k: v for k, v in call.items() if k not in theirs}, "model": other, "drop_params": True})
        except Exception as e:  # noqa: BLE001
            said.append(f"{other} {_cant_answer(other, e) or f'failed: {type(e).__name__}: {str(e)[:300]}'}")
            continue
        stepped_in.append(f"{'; '.join(said)}; so {other} answered")
        return answer
    raise RuntimeError(f"No model could answer: {'; '.join(said)}.") from first


def _backup_metadata(stepped_in) -> dict:
    """How often a backup model answered, and why. For the check backup_not_needed of agent_health_checks."""
    from collections import Counter
    from dagster import MetadataValue

    times = Counter(stepped_in)
    return {"backup_model/answers": MetadataValue.int(sum(times.values())),
            **({"backup_model/why": MetadataValue.text("\n".join(f"{line} ({n}x)." for line, n in times.items()))} if times else {})}
# END backup models


# BEGIN claude code as a model (inlined per component; keep copies identical, see tests/test_claude_code_model.py)
def _by_claude_code(model) -> bool:
    """Whether the model is claude-code/<model>: the Claude Code installed on this machine answers, with its own sign-in and no key."""
    return str(model or "").lower().startswith("claude-code/")


def _ask_model(complete, **call):
    """LiteLLM's `complete(**call)`, unless the model is claude-code/<model>."""
    return _ask_claude_code(**call) if _by_claude_code(call.get("model")) else complete(**call)


def _ask_claude_code(model, messages, tools=None, tool_choice=None, reasoning_effort=None, timeout=None, **_not_for_it):
    """One answer from Claude Code, in the shape LiteLLM gives. It gets no tools, files, connectors or settings: it only answers.

    A key in the environment isn't used, so it runs on the plan this machine is signed in to. When a tool has to be called,
    the answer is that call."""
    import json
    import os
    import re
    import shutil
    import subprocess
    import tempfile
    from types import SimpleNamespace

    home = os.path.expanduser("~")
    places = [os.path.join(home, *f) for f in ((".local", "bin"), (".claude", "local"), (".npm-global", "bin"), (".bun", "bin"))]
    claude = shutil.which("claude") or next((found for found in (shutil.which("claude", path=p) for p in places) if found), None)
    if not claude:
        raise RuntimeError(f"{model}: Claude Code was not found on this machine. Install it (https://claude.com/claude-code) where this runs "
                           "and sign in with `claude auth login`, or choose a model with a key.")

    system, content = [], []
    for message in messages:
        parts = message["content"] if isinstance(message["content"], list) else [{"type": "text", "text": str(message["content"])}]
        if message["role"] == "system":
            system += [p["text"] for p in parts]
            continue
        if message["role"] == "assistant":
            content.append({"type": "text", "text": "Your answer to that was:"})
        for part in parts:
            if part.get("type") != "image_url":
                content.append({"type": "text", "text": part["text"]})
                continue
            url = part["image_url"]["url"] if isinstance(part["image_url"], dict) else part["image_url"]
            inline = re.match(r"data:([^;,]+);base64,(.*)$", url, re.S)
            content.append({"type": "image", "source": {"type": "base64", "media_type": inline[1].replace("image/jpg", "image/jpeg"), "data": inline[2]} if inline else {"type": "url", "url": url}})

    schema, functions = None, [t["function"] for t in tools or []]
    if functions and tool_choice in (None, "auto", "none"):
        raise ValueError(f"{model} only answers, so it can't use tools here. Use a claude_code step, or a model with a key.")
    if len(functions) == 1:
        schema = functions[0].get("parameters") or {"type": "object"}
    elif functions:
        schema = {"type": "object", "required": ["tool", "input"], "properties": {
            "tool": {"type": "string", "enum": [f["name"] for f in functions]}, "input": {"type": "object"}}}
        system.append("Choose exactly one of these tools. Give its name as `tool`, and what it takes as `input`:\n" + json.dumps(functions, ensure_ascii=False))
    # npm's claude.cmd on Windows garbles quotes, and a command line has a limit: then it is asked in words.
    given = json.dumps(schema) if schema else ""
    as_setting = bool(schema) and not claude.lower().endswith((".cmd", ".bat")) and len(given) < 8000
    if schema and not as_setting:
        system.append("Answer with only a JSON object that fits this JSON Schema, and nothing around it:\n" + given)

    env = {k: v for k, v in os.environ.items() if k.upper() not in (
        "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CLAUDE_CODE_SSE_PORT", "CLAUDE_CODE_SESSION_ID", "CLAUDE_CODE_CHILD_SESSION")}
    seconds = float(timeout or 900)
    with tempfile.TemporaryDirectory(prefix="claude_code_", ignore_cleanup_errors=True) as folder:
        told = os.path.join(folder, "system.txt")
        with open(told, "w", encoding="utf-8") as f:
            f.write("\n\n".join(system) or "Do what the message asks. Answer with only that.")
        cmd = [claude, "-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose", "--model", str(model).split("/", 1)[1],
               "--system-prompt-file", told, "--setting-sources", "", "--tools", "", "--strict-mcp-config", "--no-session-persistence"]
        if as_setting:
            cmd += ["--json-schema", given]
        if reasoning_effort in ("low", "medium", "high", "xhigh", "max"):
            cmd += ["--effort", reasoning_effort]
        try:
            ran = subprocess.run(cmd, input=json.dumps({"type": "user", "message": {"role": "user", "content": content}}) + "\n", cwd=folder, env=env, capture_output=True,
                                 encoding="utf-8", errors="replace", timeout=seconds, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        except subprocess.TimeoutExpired:
            raise RuntimeError(f"{model}: no answer from Claude Code after {seconds:g} seconds.") from None

    answer = {}
    for line in ran.stdout.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if isinstance(event, dict) and event.get("type") == "result":
            answer = event
    text = str(answer.get("result") or "")
    if not answer or answer.get("is_error") or answer.get("subtype") != "success":
        why = text or "; ".join(str(e) for e in answer.get("errors") or []) or answer.get("subtype") or f"it stopped with exit code {ran.returncode}. {ran.stderr.strip()[-600:]}"
        hint = " Sign in on this machine with `claude auth login`." if "login" in why.lower() else ""
        raise RuntimeError(f"{model}: {why}{hint}")

    calls = None
    if schema:
        said = answer.get("structured_output")
        if not isinstance(said, dict):
            try:
                said = json.loads(text[text.find("{"):text.rfind("}") + 1])
            except ValueError:
                said = None
        if isinstance(said, dict):
            name, given = (functions[0]["name"], said) if len(functions) == 1 else (said.get("tool"), said.get("input") or {})
            calls = [SimpleNamespace(id="call_1", type="function", function=SimpleNamespace(name=name, arguments=json.dumps(given, ensure_ascii=False)))]
    used = answer.get("usage") or {}
    tokens_in = sum(int(used.get(k) or 0) for k in ("input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens"))
    tokens_out = int(used.get("output_tokens") or 0)
    return SimpleNamespace(
        model=model, usage={"prompt_tokens": tokens_in, "completion_tokens": tokens_out, "total_tokens": tokens_in + tokens_out},
        choices=[SimpleNamespace(finish_reason="tool_calls" if calls else "length" if answer.get("stop_reason") == "max_tokens" else "stop",
                                 message=SimpleNamespace(role="assistant", content="" if calls else text, tool_calls=calls))])
# END claude code as a model
