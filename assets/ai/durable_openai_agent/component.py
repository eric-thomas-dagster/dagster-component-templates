"""Durable OpenAI Agent Component.

Runs a real `openai-agents` SDK agent (`agents.Agent` / `agents.Runner` — the actual
Agents SDK, NOT the raw `openai` client `openai_agent`/`litellm_agent` use) wrapped in a
retry-safe replay journal, so a Dagster `retry_policy` retry after a mid-run crash does
not re-bill LLM calls (or re-fire hosted tool side effects) that already completed.

This ports the mechanism OpenAI's own docs describe for running the Agents SDK durably on
Airflow (`apache-airflow-providers-common-ai`'s `run_durably_sync`): a replay journal keyed
by a fingerprint of each LLM call. On a retry, any call whose fingerprint is already
journaled is served from the journal instead of hitting the API again; only the first
genuinely new call (and everything after it) actually runs. That mechanism is generic, not
Airflow-specific — here it's built on the SDK's own public `agents.models.interface.Model`
extension point (wrap `get_response`) plus Dagster's own `retry_policy`, with the journal
stored as a plain JSON file.

Scope (v1, deliberate, not an oversight):
  - Hosted tools (web_search, code_interpreter, file_search) are fully covered by the
    model-response journal above with zero extra code — their execution happens
    server-side and the result arrives embedded in the same `ModelResponse` the journal
    already caches.
  - Local function tools (`tools`, dotted `module:function` paths) get their OWN journal
    layer (fingerprinted by tool name + args), since their side effects run locally, not
    inside the model response.
  - MCP servers and guardrails are NOT supported here. MCP tool dispatch in this SDK runs
    through separate local orchestration that isn't captured by either journal above — it
    would need its own layer to be durable, which is scoped out to keep this component
    correct and bounded rather than silently non-durable for that case. Need MCP tools?
    Use `openai_agent` (hand-rolled loop, full MCP support, no replay journal) instead.
  - `journal_dir` must be a path visible to EVERY attempt of a retried step. Confirmed live
    on Dagster+ Serverless (2026-12-01): a retry of the same run keeps the same local disk,
    so the plain local-path default works there too, not just for an in-process/
    single-worker executor. A distributed executor that spins a genuinely fresh pod per
    retry attempt (rather than retrying within the same run worker) is still a real case
    this component doesn't handle on its own — use the optional `state_store_resource_key`
    backend (local-or-cloud, see below) or a mounted shared volume in that case.

Human-in-the-loop tool approval (`tools_requiring_approval` + `approval_dir`): the SDK's own
`needs_approval` mechanism pauses the run on a gated local function tool; since Dagster has no
run-pause (`RunStatus` has no PAUSED — same reason `agentic_pipeline`'s `approve: {mode: park}`
step always resumes via a second run), this parks the same way: the RunState is checkpointed,
a pending-approval record is written in agentic_pipeline's OWN field shape, and a generated
`{asset_name}_approval_resume_sensor` resumes it once a decision is written. This means an
EXISTING, unmodified `slack_approval_gate`/`teams_approval_gate` (`target: agentic_pipeline`,
pointed at this component's `approval_dir`) approves these tool calls with zero code changes
to either gate — proven by a real end-to-end test in each gate's own test suite, not assumed.
See the README's "Human-in-the-loop" section for the worked example.

`state_store_resource_key` (optional): backs the replay journal AND the HITL RunState checkpoint
with a shared `state_store_resource` (`StateStoreResource.get/set/clear`) instead of
`journal_dir`/`approval_dir`'s own local-or-fsspec files. `approval_dir` is STILL required
whenever `tools_requiring_approval` is set either way -- the pending-approval record itself
always stays a real file there, since slack_approval_gate/teams_approval_gate read/write it as a
file and are not being changed; only the checkpoint blob (nothing outside this component reads it
directly) moves into the resource. See the README's "Optional: backing the journal and checkpoint
with `state_store_resource_key`" section for the worked example.

Use `durable_openai_agent` instead of `openai_agent` when: the agent's tool calls are
hosted tools only (or local function tools you list in `tools`), you're on `retry_policy`
and want retries to not re-bill completed turns, and you don't need MCP servers. Use
`openai_agent` when you need MCP tool servers, skills, or the outcome-ledger/hosted-
code-execution-files machinery — none of that is replicated here.
"""
import asyncio
import functools
import hashlib
import importlib
import json
import os
import re
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
from dagster import (
    AssetExecutionContext,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    Failure,
    MetadataValue,
    Model,
    Resolvable,
    SensorEvaluationContext,
    SensorResult,
    asset,
    sensor,
)
from pydantic import ConfigDict, Field, model_validator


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


def _resolve(callable_path: str, field_name: str):
    """Resolve a `module.path:function_name` reference to the actual callable. Same
    convention as langgraph_agent/dynamic_fanout_asset/warm_scheduled_job's `_resolve` —
    colon-separated, not dotted, so a dotted module path is unambiguous from the function
    name."""
    if ":" not in callable_path:
        raise ValueError(
            f"durable_openai_agent: {field_name}={callable_path!r} must be "
            f"'module.path:function_name' (colon-separated), e.g. "
            f"'myproject.tools:search_db'."
        )
    module_path, fn_name = callable_path.split(":", 1)
    try:
        mod = importlib.import_module(module_path)
    except ImportError as e:
        raise ImportError(f"durable_openai_agent: {field_name}: cannot import module {module_path!r}: {e}") from e
    try:
        return getattr(mod, fn_name)
    except AttributeError as e:
        raise AttributeError(f"durable_openai_agent: {field_name}: module {module_path!r} has no attribute {fn_name!r}") from e


class _Journal:
    """Plain-JSON-file replay journal at `<journal_dir>/<run_id>/<asset_name>.json`.

    Holds both LLM-call entries (keyed `model:<fingerprint>`) and local function-tool call
    entries (keyed `tool:<name>:<fingerprint>`) in one file — same lifecycle either way:
    read once at construction, appended to in memory + rewritten on every miss, deleted on
    a fully successful run."""

    def __init__(self, journal_dir: str, run_id: str, asset_name: str, logger=None, state_resource=None):
        """`state_resource`, when given (a `StateStoreResource` from `state_store_resource_key`),
        replaces the local/fsspec JSON file entirely -- every entry becomes its own
        `state_resource.get/set(f"{run_id}:{asset_name}:{key}", ...)` call and `clear()` becomes
        `state_resource.clear(prefix=f"{run_id}:{asset_name}:")`. `journal_dir` is still accepted
        (and ignored) in that mode so callers don't need an `if` at the construction site."""
        self._resource = state_resource
        self._resource_prefix = f"{run_id}:{asset_name}:"
        self._path = os.path.join(os.path.expanduser(journal_dir), run_id, f"{asset_name}.json")
        self._logger = logger or (lambda msg: None)
        self.model_calls = 0
        self.model_replays = 0
        self.tool_calls = 0
        self.tool_replays = 0
        if state_resource is None:
            if os.path.isfile(self._path):
                try:
                    with open(self._path, "r", encoding="utf-8") as f:
                        self._entries: Dict[str, str] = json.load(f)
                except (OSError, ValueError):
                    self._entries = {}
            else:
                self._entries = {}

    def get(self, key: str) -> Optional[str]:
        if self._resource is not None:
            return self._resource.get(self._resource_prefix + key)
        return self._entries.get(key)

    def put(self, key: str, value_json: str) -> None:
        if self._resource is not None:
            self._resource.set(self._resource_prefix + key, value_json)
            return
        self._entries[key] = value_json
        os.makedirs(os.path.dirname(self._path), exist_ok=True)
        tmp_path = self._path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(self._entries, f)
        os.replace(tmp_path, self._path)

    def clear(self) -> None:
        if self._resource is not None:
            self._resource.clear(prefix=self._resource_prefix)
            return
        try:
            if os.path.isfile(self._path):
                os.remove(self._path)
        except OSError:
            pass


def _fingerprint(*parts: Any) -> str:
    payload = json.dumps(parts, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _build_journaled_model(inner, journal: "_Journal"):
    """Wrap a real `agents.models.interface.Model` so `get_response` replays a cached
    `ModelResponse` for a fingerprint already in the journal instead of calling the
    provider again. `stream_response` is a plain passthrough (not journaled) — this
    component only ever calls `Runner.run_sync`, which doesn't stream."""
    from agents import ModelResponse
    from agents.models.interface import Model as _AgentsModelABC
    from pydantic import TypeAdapter

    _adapter = TypeAdapter(ModelResponse)

    class _JournaledModel(_AgentsModelABC):
        # Must actually subclass agents.models.interface.Model, not just duck-type it --
        # agents.Agent.__post_init__ does `isinstance(self.model, (str, Model, type(None)))`
        # and raises TypeError otherwise (confirmed: a bare class failed this check for real).
        def __init__(self):
            self._inner = inner

        async def get_response(self, system_instructions, input, model_settings, tools,
                                output_schema, handoffs, tracing, *, previous_response_id,
                                conversation_id, prompt):
            tool_fp_parts = [(t.name, getattr(t, "params_json_schema", None)) for t in (tools or [])]
            key = "model:" + _fingerprint(
                system_instructions, input,
                model_settings.__dict__ if hasattr(model_settings, "__dict__") else str(model_settings),
                tool_fp_parts, repr(output_schema), [h.name for h in (handoffs or [])],
                previous_response_id, conversation_id, prompt,
            )
            journal.model_calls += 1
            cached = journal.get(key)
            if cached is not None:
                journal.model_replays += 1
                journal._logger(f"durable_openai_agent: replaying journaled LLM turn ({key[:16]}...)")
                return _adapter.validate_json(cached)
            response = await self._inner.get_response(
                system_instructions, input, model_settings, tools, output_schema, handoffs,
                tracing, previous_response_id=previous_response_id,
                conversation_id=conversation_id, prompt=prompt,
            )
            # exclude_unset=True -- confirmed by reproducing this live: a FRESH ModelResponse's
            # output items (e.g. a function_call) have never-set fields like async_/caller/
            # namespace, so the SDK's own later "build next turn's input" step naturally omits
            # them. A plain dump_json (exclude_unset=False, the default) serializes those as
            # explicit `null`s; validate_json on replay then marks them "set", so that SAME
            # later step includes them -- producing a real `openai.BadRequestError: Unknown
            # parameter 'input[N].async_'` on the next real API call after a replayed turn.
            # exclude_unset keeps the round-trip indistinguishable from a fresh response.
            journal.put(key, _adapter.dump_json(response, exclude_unset=True).decode("utf-8"))
            return response

        def stream_response(self, *args, **kwargs):
            return self._inner.stream_response(*args, **kwargs)

    return _JournaledModel()


def _wrap_tool_callable(func, tool_name: str, journal: "_Journal"):
    """Wrap a plain Python callable so repeated calls with the same args replay a cached
    JSON-serializable result instead of re-invoking it — the local-function-tool analog of
    `_build_journaled_model`, for tool side effects that happen outside the model
    response. `functools.wraps` preserves the real signature so `agents.function_tool`'s
    own introspection (parameter schema, docstring) still sees the original function, not
    this wrapper's `*args, **kwargs`."""

    @functools.wraps(func)
    def _wrapped(*args, **kwargs):
        key = "tool:" + tool_name + ":" + _fingerprint(args, kwargs)
        journal.tool_calls += 1
        cached = journal.get(key)
        if cached is not None:
            journal.tool_replays += 1
            journal._logger(f"durable_openai_agent: replaying journaled tool call {tool_name!r}")
            return json.loads(cached)
        result = func(*args, **kwargs)
        journal.put(key, json.dumps(result, default=str))
        return result

    return _wrapped


# ── HITL park/resume: a pending tool-approval ends the run and a sensor resumes it ──
#
# Dagster has no run-pause (`RunStatus` has no PAUSED -- confirmed in `agentic_pipeline`'s own
# `approve: {mode: park}` code), so "resume" is always a second run, same as that component's
# pattern: checkpoint state as JSON, end the run successfully, let a sensor fire a new RunRequest
# once a human decides. Here the checkpoint IS the SDK's own `agents.RunState.to_json()` instead of
# a hand-rolled pipeline-state dict.
#
# The pending-record shape below deliberately matches agentic_pipeline's own `approve` step (mode:
# park) field-for-field on the subset `slack_approval_gate`/`teams_approval_gate`'s existing,
# UNMODIFIED `target: agentic_pipeline` code actually reads (`key`, `fingerprint`, `summary`/
# `preview`, `approve_by_writing: {path, json: {approved, approver, reason, fingerprint,
# approved_at}}` -- confirmed by reading both gates' source directly). This means an existing
# slack_approval_gate/teams_approval_gate instance (`target: agentic_pipeline`, `approval_dir`
# pointed at this component's `approval_dir`) can approve/reject THIS component's pending tool
# calls with zero code changes to either gate -- see the cross-component test in
# `assets/ai/slack_approval_gate/tests/test_durable_openai_agent_target.py` (and the teams_
# approval_gate equivalent), which runs the real, unmodified gate code against a real pending
# record this component writes.

# ── Inline fs helper: local + cloud (s3://, gs://, abfs://) via fsspec. Byte-for-byte the same
# class as slack_approval_gate's/teams_approval_gate's own `_ApprovalFS` -- inlined per this
# repo's self-contained-component convention rather than imported. ──
class _ApprovalFS:
    """Uniform read/write over `approval_dir`. Plain paths use pathlib
    (no fsspec dep); URIs (`s3://`, `gs://`, `abfs://`) route through
    fsspec + the appropriate driver (`s3fs` / `gcsfs` / `adlfs` —
    install what you need)."""
    def __init__(self, root: str):
        if "://" in root:
            import fsspec
            fs, rt = fsspec.core.url_to_fs(root)
            self.fs, self.root, self.is_uri = fs, rt.rstrip("/"), True
        else:
            self.fs, self.root, self.is_uri = None, str(Path(root).expanduser().resolve()), False
    def path(self, *parts: str) -> str:
        pieces = [self.root, *[p.strip("/") for p in parts if p]]
        return "/".join(pieces) if self.is_uri else str(Path(*pieces))
    def exists(self, p: str) -> bool:
        return bool(self.fs.exists(p)) if self.is_uri else Path(p).exists()
    def mkdir(self, subdir: str = "") -> None:
        target = self.path(subdir) if subdir else self.root
        if self.is_uri:
            try: self.fs.makedirs(target, exist_ok=True)
            except Exception: pass
        else:
            Path(target).mkdir(parents=True, exist_ok=True)
    def read_json(self, p: str) -> Any:
        if self.is_uri:
            with self.fs.open(p, "r", encoding="utf-8") as f: return json.loads(f.read())
        return json.loads(Path(p).read_text(encoding="utf-8"))
    def write_json(self, p: str, obj: Any) -> None:
        body = json.dumps(obj, indent=2, default=str)
        if self.is_uri:
            try: self.fs.makedirs("/".join(p.split("/")[:-1]), exist_ok=True)
            except Exception: pass
            with self.fs.open(p, "w", encoding="utf-8") as f: f.write(body)
        else:
            Path(p).parent.mkdir(parents=True, exist_ok=True)
            Path(p).write_text(body, encoding="utf-8")
    def glob(self, pattern: str) -> List[str]:
        if self.is_uri:
            proto = self.fs.protocol if isinstance(self.fs.protocol, str) else self.fs.protocol[0]
            return [f"{proto}://{m}" for m in self.fs.glob(self.path(pattern))]
        return [str(p) for p in Path(self.root).glob(pattern)]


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


class _ResumeFiles:
    """The small records of `approval_dir`: claims, signs of life, pending requests."""

    def __init__(self, approval_dir: str):
        self.fs = _ApprovalFS(approval_dir)

    def pending(self, key: str) -> str:
        return self.fs.path("pending", f"{key}.json")

    def claim(self, key: str, k: int) -> str:
        return self.fs.path("checkpoints", f"{key}.claim.{k}")

    def get(self, p: str) -> Optional[Dict[str, Any]]:
        try:
            found = self.fs.read_json(p) if self.fs.exists(p) else None
        except (OSError, ValueError):
            return None
        return found if isinstance(found, dict) else None

    def put(self, p: str, data: Dict[str, Any]) -> None:
        if self.fs.is_uri:
            return self.fs.write_json(p, data)
        self.fs.write_json(f"{p}.{os.getpid()}.tmp", data)
        os.replace(f"{p}.{os.getpid()}.tmp", p)

    def create(self, p: str, data: Dict[str, Any]) -> bool:
        """Only if it isn't there yet: of two runs that want the same claim, exactly one gets it."""
        try:
            if self.fs.is_uri:
                with self.fs.fs.open(p, "xb") as f:
                    f.write(json.dumps(data).encode("utf-8"))
                return True
            Path(p).parent.mkdir(parents=True, exist_ok=True)
            with open(p, "x", encoding="utf-8") as f:
                f.write(json.dumps(data))
            return True
        except FileExistsError:
            return False

    def remove(self, p: str) -> None:
        try:
            self.fs.fs.rm(p) if self.fs.is_uri else os.remove(p)
        except OSError:
            pass  # gone already, or left behind: a claim of a finished run stops nobody


_MAX_STARTS = 3  # resume runs that died without failing, before somebody has to approve again


def _held(files: _ResumeFiles, key: str, k: int, instance, now: datetime) -> "tuple[Optional[Dict[str, Any]], bool]":
    """Claim number k of a request, and whether its run is still going."""
    claim = files.get(files.claim(key, k)) if k >= 1 else None
    if claim is None:
        return None, False
    try:
        run = instance.get_run_by_id(claim.get("run_id"))
    except Exception:
        run = None
    return claim, run is not None and _resume_run_going(run, instance, now) and not _resume_silent(files, files.claim(key, k), claim, now)


def _claim_resume(files: _ResumeFiles, key: str, run_id: str, instance) -> str:
    """Exactly one run continues an approved request. Returns the claim it holds; refuses when another run has it or it is done."""
    pend = files.get(files.pending(key))
    if pend is None or pend.get("outcome"):
        raise RuntimeError(f"resume: request {key!r} was already continued to the end")
    k = int(pend.get("starts") or 0)
    while True:
        claim, going = _held(files, key, k, instance, datetime.now(timezone.utc))
        if claim and claim.get("run_id") == run_id:
            break  # a Dagster retry of the same run
        if going:
            raise RuntimeError(f"resume: request {key!r} is already being continued by run {claim.get('run_id')}")
        k += 1
        if files.create(files.claim(key, k), {"run_id": run_id, "claimed_at": datetime.now(timezone.utc).isoformat(), "beats": True}):
            # Another run may have finished between reading the request and claiming it. Only what it says now, with the claim held, counts.
            pend = files.get(files.pending(key))
            if pend is None or pend.get("outcome"):
                files.remove(files.claim(key, k))
                raise RuntimeError(f"resume: request {key!r} was finished by another run while this one was starting, or its record is gone")
            files.put(files.pending(key), {**pend, "starts": k})
            break
    _resume_beat(files, files.claim(key, k), run_id, instance)
    return files.claim(key, k)


def _clip(s: Any, n: int = 2000) -> str:
    s = "" if s is None else str(s)
    return s if len(s) <= n else s[:n] + f"… [+{len(s) - n} chars]"


def _approval_key(raw: Any) -> str:
    """Filename-safe approval key (same convention as agentic_pipeline's own `_approval_key`):
    sanitizing alone is lossy, so a key that had to change carries a short hash of the original."""
    raw = str(raw)
    safe = re.sub(r"[^A-Za-z0-9._-]+", "_", raw)
    if safe != raw:
        safe = f"{safe}.{hashlib.sha256(raw.encode('utf-8')).hexdigest()[:8]}"
    return safe


def _interruption_args(item: Any) -> Any:
    raw = item.raw_item
    if isinstance(raw, dict):
        return raw.get("arguments") or raw.get("input") or raw
    return getattr(raw, "arguments", None) or getattr(raw, "input", None) or str(raw)


def _describe_interruptions(interruptions: List[Any]) -> str:
    lines = [f"- {item.tool_name}({_interruption_args(item)})" for item in interruptions]
    return "Waiting for approval to run:\n" + "\n".join(lines)


def _park(
    *, approval_dir: str, asset_name: str, state_json: Any, interruptions: List[Any],
    park_expires_hours: Optional[float], on_approval_timeout: str, max_resumes: int,
    resume_count: int, of_run: str, state_resource=None, asked_by: str = "",
) -> Dict[str, str]:
    """Writes the RunState checkpoint + the agentic_pipeline-shaped pending record a
    slack_approval_gate/teams_approval_gate `target: agentic_pipeline` instance can already
    approve/reject unchanged. Returns {"key": ..., "checkpoint_id": ...}.

    The pending record itself ALWAYS stays a real file under `approval_dir` -- the gates read
    it as a file via their own inlined `_ApprovalFS` and are not being changed. Only the
    checkpoint blob (nothing outside this component ever reads it directly) moves into
    `state_resource` when one is configured; `checkpoint_path` in the pending record then holds
    a state-store key instead of a filesystem path -- `checkpoint_backend` says which."""
    fs = _ApprovalFS(approval_dir)
    # `asked_by` makes each request its own: the same call asked for on another day needs its own yes, and isn't taken for the old one.
    fingerprint = _fingerprint([(item.tool_name, _interruption_args(item)) for item in interruptions], asked_by)
    key = _approval_key(f"{asset_name}.{fingerprint[:12]}")
    checkpoint_id = key

    if state_resource is not None:
        checkpoint_path = f"{asset_name}:checkpoint:{checkpoint_id}"
        state_resource.set(checkpoint_path, json.dumps(state_json, default=str))
        checkpoint_backend = "resource"
    else:
        fs.mkdir("checkpoints")
        checkpoint_path = fs.path("checkpoints", f"{checkpoint_id}.json")
        fs.write_json(checkpoint_path, state_json)
        checkpoint_backend = "file"

    summary = _describe_interruptions(interruptions)
    now = datetime.now(timezone.utc)
    expires = (now + timedelta(hours=float(park_expires_hours))) if park_expires_hours else None
    token_path = fs.path(f"{key}.json")

    fs.mkdir("pending")
    fs.write_json(fs.path("pending", f"{key}.json"), {
        # Fields slack_approval_gate's/teams_approval_gate's existing `target: agentic_pipeline`
        # code reads: key, fingerprint, summary/preview, approve_by_writing. Everything else
        # below is this component's OWN resume bookkeeping -- the gates ignore unknown fields.
        "key": key, "fingerprint": fingerprint, "summary": summary, "preview": _clip(summary, 2000),
        "approve_by_writing": {
            "path": token_path,
            "json": {"approved": True, "approver": "<you>", "reason": "<why>",
                      "fingerprint": fingerprint, "approved_at": "<iso timestamp>"},
        },
        "component": "durable_openai_agent", "asset_name": asset_name,
        "requested_at": now.isoformat(), "of_run": of_run,
        "checkpoint_id": checkpoint_id, "checkpoint_path": checkpoint_path,
        "checkpoint_backend": checkpoint_backend,
        "expires_at": expires.isoformat() if expires else None, "on_timeout": on_approval_timeout,
        "resume_count": resume_count, "max_resumes": max_resumes, "tracked": True,
    })
    return {"key": key, "checkpoint_id": checkpoint_id}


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


class DurableOpenAIAgentComponent(Component, Model, Resolvable):
    """Single-shot `openai-agents` SDK agent with a retry-safe replay journal.

    Example:
        ```yaml
        type: dagster_community_components.DurableOpenAIAgentComponent
        attributes:
          asset_name: support_triage_agent
          prompt: "Triage the latest support ticket and recommend a next action."
          instructions: "You are a support triage assistant. Be concise."
          model: gpt-5.4-mini
          api_key_env_var: OPENAI_API_KEY
          enable_web_search: true
          retry_policy_max_retries: 3
          retry_policy_delay_seconds: 30
        ```
    """

    model_config = ConfigDict(populate_by_name=True)

    asset_name: str = Field(description="Output Dagster asset name.")
    prompt: str = Field(description="User prompt sent to the agent.")
    instructions: Optional[str] = Field(default=None, description="Agent instructions (system prompt).")
    model_id: str = Field(alias="model", default="gpt-5.4-mini", description="OpenAI model id (e.g. gpt-4o, gpt-5.4-mini).")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a OpenAI connection in this project (a openai_resource component). It fills in whichever of these are left empty: api_key_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_key_env_var: str = Field(default="OPENAI_API_KEY", description="Env var holding the OpenAI API key.", json_schema_extra={"ui:widget": "env_var"})
    max_turns: int = Field(default=10, ge=1, le=100, description="Max agent-loop turns before `agents.MaxTurnsExceeded` is raised.")

    journal_dir: str = Field(
        default="/tmp/dagster_durable_openai_agent_journal",
        description=(
            "Directory the replay journal is written under (one subfolder per run_id). Must be "
            "visible to EVERY attempt of a retried step -- confirmed working as-is on Dagster+ "
            "Serverless (a retry of the same run keeps the same local disk). A distributed "
            "executor that spins a genuinely fresh pod per retry attempt still needs a mounted "
            "shared volume or the optional state_store_resource_key backend instead. Cleared "
            "automatically after a fully successful run."
        ),
    )
    tools: Optional[List[str]] = Field(
        default=None,
        description=(
            "Local function tools, as 'module.path:function_name' references (colon-separated). "
            "Each resolved callable is wrapped with `agents.function_tool` AND its own replay "
            "journal entry (fingerprinted by name + args), so a retry doesn't re-fire an "
            "already-succeeded tool call's side effects."
        ),
    )
    enable_web_search: bool = Field(default=False, description="Enable OpenAI's hosted web_search tool.")
    enable_code_interpreter: bool = Field(default=False, description="Enable OpenAI's hosted code_interpreter tool (auto-provisioned container).")
    enable_file_search: bool = Field(default=False, description="Enable OpenAI's hosted file_search tool. Requires file_search_vector_store_ids.")
    file_search_vector_store_ids: Optional[List[str]] = Field(default=None, description="Vector store ids to search. Required when enable_file_search is true.")

    tools_requiring_approval: Optional[List[str]] = Field(
        default=None,
        description=(
            "Subset of `tools` (same 'module.path:function_name' strings) that pause the run "
            "for human approval instead of invoking immediately -- the real openai-agents SDK's "
            "`needs_approval` mechanism (`agents.function_tool(..., needs_approval=True)`). When "
            "the agent calls one of these, the run ends successfully (not a failure) with a "
            "pending-approval record written to `approval_dir`; a generated "
            "`{asset_name}_approval_resume_sensor` resumes it once a decision is written. "
            "Requires `approval_dir`. Only applies to local function `tools` -- hosted tools "
            "(web_search/code_interpreter/file_search) cannot be approval-gated."
        ),
    )
    approval_dir: Optional[str] = Field(
        default=None,
        description=(
            "Directory for HITL pending-approval records and RunState checkpoints (local path, "
            "or 's3://'/'gs://'/'abfs://' via fsspec). Required when `tools_requiring_approval` "
            "is set. Pending records are written in the SAME shape agentic_pipeline's own "
            "`approve: {mode: park}` step uses, so an EXISTING slack_approval_gate/"
            "teams_approval_gate instance (target: agentic_pipeline, approval_dir pointed at "
            "this same directory) can approve or reject them with no changes to those "
            "components -- no new gate, no new 'target' mode needed."
        ),
    )
    park_expires_hours: Optional[float] = Field(
        default=None,
        description="Hours a parked approval may wait before `on_approval_timeout` applies. Omit for no expiry.",
    )
    on_approval_timeout: Literal["reject", "fail"] = Field(
        default="reject",
        description=(
            "What the resume sensor does when `park_expires_hours` elapses with no decision "
            "written: 'reject' (default) resumes the run treating every pending tool call as "
            "rejected; 'fail' stops polling that approval and leaves it parked for a person to "
            "find (logged as an error on the sensor tick, not silently retried forever)."
        ),
    )
    max_resumes: int = Field(
        default=3, ge=1,
        description=(
            "Safety bound on repeated park cycles for one logical run -- if the agent keeps "
            "requesting new approval-gated calls past this many resumes, the run fails loudly "
            "instead of parking forever."
        ),
    )
    approval_poll_interval_seconds: int = Field(
        default=30,
        description="How often the generated `{asset_name}_approval_resume_sensor` checks `approval_dir` for a decision. Only relevant when `approval_dir` is set.",
    )
    state_store_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional StateStoreResource resource_key (from StateStoreResourceComponent) to "
            "persist the replay journal and HITL RunState checkpoints in, instead of "
            "journal_dir / approval_dir's checkpoints/ subfolder. Ignored when unset (falls "
            "back to the plain local/fsspec paths). `approval_dir` is STILL required whenever "
            "`tools_requiring_approval` is set, resource or not -- the pending-approval record "
            "itself always stays a real file there, since slack_approval_gate/teams_approval_gate "
            "read and write it as a file; only the RunState checkpoint blob (nothing outside "
            "this component ever reads it) moves into the resource."
        ),
        json_schema_extra={"x-dagster-resource-type": ["StateStoreResource"]},
    )

    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Extra asset tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the Dagster catalog. Defaults to ['llm', 'agent', 'openai'].")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (no data passed at runtime).")
    automation_condition: Optional[Any] = Field(
        default=None,
        description=(
            "AutomationCondition for this asset. In YAML, write as a Jinja template against the "
            "dg namespace, e.g. '{{ dg.AutomationCondition.eager() }}' — Dagster's component "
            "loader resolves it to the actual AutomationCondition object."
        ),
    )

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on failure. Defines a RetryPolicy — this is what the replay journal protects.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description="Backoff strategy: 'fixed' (default — same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(
            data, lists=('tools', 'owners', 'kinds', 'deps', 'tools_requiring_approval'), tags=('asset_tags',)
        )

    @model_validator(mode="after")
    def _validate_file_search(self):
        if self.enable_file_search and not self.file_search_vector_store_ids:
            raise ValueError(
                "durable_openai_agent: enable_file_search=true requires file_search_vector_store_ids."
            )
        return self

    @model_validator(mode="after")
    def _validate_approval_fields(self):
        if self.tools_requiring_approval:
            if not self.approval_dir:
                raise ValueError(
                    "durable_openai_agent: tools_requiring_approval requires approval_dir "
                    "(where pending-approval records and RunState checkpoints are written)."
                )
            unknown = set(self.tools_requiring_approval) - set(self.tools or [])
            if unknown:
                raise ValueError(
                    f"durable_openai_agent: tools_requiring_approval entries {sorted(unknown)!r} "
                    "are not in `tools` -- list the SAME 'module.path:function_name' string used "
                    "there, not a bare tool name."
                )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Durable OpenAI Agent', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"api_key_env_var": "api_key_env_var"})
        try:
            import agents  # noqa: F401
        except ImportError:
            import warnings
            warnings.warn(
                f"durable_openai_agent '{self.asset_name}': the openai-agents SDK is not "
                "installed (pip install 'openai-agents>=0.26.0') -- dg check/defs-load "
                "succeeds, but every materialization will fail at run time with this exact "
                "error. Install it now instead of waiting for the first real run to find out.",
                stacklevel=2,
            )

        asset_name = self.asset_name
        prompt = self.prompt
        instructions = self.instructions
        model_name = self.model_id
        api_key_env_var = self.api_key_env_var
        max_turns = self.max_turns
        journal_dir = self.journal_dir
        tool_paths = self.tools or []
        enable_web_search = self.enable_web_search
        enable_code_interpreter = self.enable_code_interpreter
        enable_file_search = self.enable_file_search
        file_search_vector_store_ids = self.file_search_vector_store_ids
        tools_requiring_approval = self.tools_requiring_approval or []
        approval_dir = self.approval_dir
        park_expires_hours = self.park_expires_hours
        on_approval_timeout = self.on_approval_timeout
        max_resumes = self.max_resumes
        state_store_resource_key = self.state_store_resource_key
        required_resource_keys = {state_store_resource_key} if state_store_resource_key else set()
        group_name = self.group_name
        description = self.description
        owners = self.owners or []
        deps_keys = [AssetKey.from_user_string(k) for k in (self.deps or [])]

        _inferred_kinds = list(self.kinds or ["llm", "agent", "openai"])
        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Backoff has no FIXED member -- passing
            # "fixed" straight to Backoff[...] raises KeyError (confirmed, fixed elsewhere
            # in this repo, e.g. shell_command_asset).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        @asset(
            key=AssetKey.from_user_string(asset_name),
            group_name=group_name,
            description=description,
            owners=owners,
            tags=_all_tags,
            retry_policy=_retry_policy,
            deps=deps_keys,
            automation_condition=self.automation_condition,
            required_resource_keys=required_resource_keys,
        )
        def _durable_agent_asset(context: AssetExecutionContext) -> Dict[str, Any]:
            run_tags = context.run.tags
            resume_checkpoint_path = run_tags.get("durable_openai_agent/resume_checkpoint")
            resume_decision = run_tags.get("durable_openai_agent/decision")
            resume_rejection_message = run_tags.get("durable_openai_agent/rejection_message") or None
            resume_count = int(run_tags.get("durable_openai_agent/resume_count") or 0)
            resume_of_run = run_tags.get("durable_openai_agent/of_run") or None
            state_resource = (
                getattr(context.resources, state_store_resource_key, None)
                if state_store_resource_key else None
            )

            resume_key = run_tags.get("durable_openai_agent/resume_key") or None
            claim, files = None, _ResumeFiles(approval_dir) if resume_key else None

            def _settled():
                """This request is answered and used: nothing is left to continue."""
                if resume_key:
                    pend = files.get(files.pending(resume_key)) or {}
                    files.put(files.pending(resume_key), {**pend, "outcome": "done", "completed_by_run": context.run.run_id})

            def _still_mine():
                newer = files.get(files.fs.path("checkpoints", f"{resume_key}.claim.{int(claim.rsplit('.', 1)[1]) + 1}")) if claim else None
                if newer and newer.get("run_id") != context.run.run_id:
                    raise RuntimeError(f"run {newer.get('run_id')} took over while this one gave no sign of life; stopping here so nothing is done twice")

            try:
                if resume_key:
                    claim = _claim_resume(files, resume_key, context.run.run_id, context.instance)
                result = _run_durable_agent(
                    settled=_settled,
                    still_mine=_still_mine,
                    log=context.log,
                    # The memory of finished calls belongs to the request, not to one run: the next run doesn't do them again.
                    run_id=f"resume.{resume_key}" if resume_key else context.run.run_id,
                    asset_name=asset_name,
                    prompt=prompt,
                    instructions=instructions,
                    model_name=model_name,
                    api_key_env_var=api_key_env_var,
                    max_turns=max_turns,
                    journal_dir=journal_dir,
                    tool_paths=tool_paths,
                    enable_web_search=enable_web_search,
                    enable_code_interpreter=enable_code_interpreter,
                    enable_file_search=enable_file_search,
                    file_search_vector_store_ids=file_search_vector_store_ids,
                    tools_requiring_approval=tools_requiring_approval,
                    approval_dir=approval_dir,
                    park_expires_hours=park_expires_hours,
                    on_approval_timeout=on_approval_timeout,
                    max_resumes=max_resumes,
                    resume_checkpoint_path=resume_checkpoint_path,
                    resume_decision=resume_decision,
                    resume_rejection_message=resume_rejection_message,
                    resume_count=resume_count,
                    resume_of_run=resume_of_run,
                    state_resource=state_resource,
                )
            except Exception as e:  # noqa: BLE001
                if claim:  # it failed, it wasn't cut off: a person decides whether to try again
                    files.put(claim, {**(files.get(claim) or {}), "failed_at": datetime.now(timezone.utc).isoformat()})
                raise Failure(
                    description=f"durable_openai_agent '{asset_name}' failed: {type(e).__name__}: {e}",
                    metadata={"error_class": MetadataValue.text(type(e).__name__)},
                ) from e
            finally:
                if claim:
                    _resume_beat_stop(claim)

            final_output = result["final_output"]
            if result["status"] == "pending_approval":
                final_output_md = f"_(pending approval — see `{result['pending_approval_key']}`)_"
            else:
                final_output_md = str(final_output) if final_output else "_(empty)_"

            context.add_output_metadata({
                "status": MetadataValue.text(result["status"]),
                "final_output": MetadataValue.md(final_output_md),
                "turns_run": MetadataValue.int(result["turns_run"]),
                "model": MetadataValue.text(model_name),
                "input_tokens": MetadataValue.int(result["input_tokens"]),
                "output_tokens": MetadataValue.int(result["output_tokens"]),
                "total_tokens": MetadataValue.int(result["total_tokens"]),
                "journal_model_replays": MetadataValue.int(result["journal_model_replays"]),
                "journal_tool_replays": MetadataValue.int(result["journal_tool_replays"]),
                "pending_approval_key": MetadataValue.text(result.get("pending_approval_key") or ""),
            })
            return result

        sensors = []
        if approval_dir:
            sensors.append(_build_approval_resume_sensor(
                asset_name=asset_name, approval_dir=approval_dir,
                agent_asset_key=AssetKey.from_user_string(asset_name),
                poll_interval_seconds=self.approval_poll_interval_seconds,
            ))

        return Definitions(assets=[_durable_agent_asset], sensors=sensors)


def _build_approval_resume_sensor(*, asset_name: str, approval_dir: str, agent_asset_key: AssetKey, poll_interval_seconds: int):
    """`{asset_name}_approval_resume_sensor`: polls `<approval_dir>/pending/*.json` for THIS
    component's own pending records (filtered by `component`/`asset_name`) and, once a decision
    token exists (written by a human directly, or by an UNMODIFIED slack_approval_gate/
    teams_approval_gate `target: agentic_pipeline` instance pointed at the same `approval_dir`),
    fires a RunRequest tagged with the checkpoint + decision so the asset's own compute function
    resumes the parked `agents.RunState` instead of starting fresh. Mirrors agentic_pipeline's own
    `<prefix>_approval_resume_sensor` cursor shape (a capped list of already-resolved keys)."""
    sensor_name = f"{asset_name}_approval_resume_sensor"

    @sensor(name=sensor_name, minimum_interval_seconds=poll_interval_seconds, default_status=dg.DefaultSensorStatus.RUNNING)
    def _resume_sensor(context: SensorEvaluationContext):
        fs = _ApprovalFS(approval_dir)
        if not fs.is_uri and not Path(fs.root).exists():
            return SensorResult(skip_reason=f"approval_dir does not exist yet: {fs.root}")

        files = _ResumeFiles(approval_dir)
        cursor_data = json.loads(context.cursor) if context.cursor else {}
        resolved = set(cursor_data.get("resolved", []))

        pending_paths = fs.glob("pending/*.json")
        run_requests: List[dg.RunRequest] = []
        newly_resolved: List[str] = []
        actions: List[str] = []

        for pending_path in pending_paths:
            try:
                pend = fs.read_json(pending_path)
            except Exception as e:  # noqa: BLE001
                context.log.warning(f"skipping malformed pending record {pending_path}: {e}")
                continue

            if pend.get("component") != "durable_openai_agent" or pend.get("asset_name") != asset_name:
                continue  # another component's (or another instance's) pending record in the same dir
            key = pend.get("key")
            token_path = fs.path(f"{key}.json")
            tracked = bool(pend.get("tracked"))  # requests of an older version were only ever continued once
            if not key or pend.get("outcome") or (key in resolved and not (tracked and fs.exists(token_path))):
                continue

            decision, approved_at = None, None  # (approved: bool, reason: str)
            if fs.exists(token_path):
                try:
                    tok = fs.read_json(token_path)
                except Exception as e:  # noqa: BLE001
                    context.log.warning(f"could not read decision token for {key!r}: {e}")
                    continue
                if tok.get("fingerprint") != pend.get("fingerprint"):
                    context.log.warning(
                        f"decision token for {key!r} has a mismatched fingerprint -- ignoring "
                        "(stale or replayed token, not the decision for what was actually shown)."
                    )
                    continue
                decision = (bool(tok.get("approved")), tok.get("reason") or "")
                approved_at = _resume_time(tok.get("approved_at"))
            else:
                expires_at = pend.get("expires_at")
                if expires_at and datetime.now(timezone.utc) > datetime.fromisoformat(expires_at):
                    if pend.get("on_timeout") == "fail":
                        context.log.error(
                            f"{key!r}: approval expired with on_timeout='fail' -- left parked; "
                            "a person must write the decision token or clean up the pending record."
                        )
                        newly_resolved.append(key)  # stop polling a record that will never auto-resolve
                        actions.append(f"{key}: expired, on_timeout=fail -- no longer polled")
                        continue
                    decision = (False, f"approval expired after {pend.get('on_timeout')!r} with no decision; auto-rejected.")

            if decision is None:
                continue

            approved, reason = decision
            checkpoint_id = pend.get("checkpoint_id")
            run_key, extra = f"{asset_name}:resume:{checkpoint_id}", {}
            if tracked:
                now, n = datetime.now(timezone.utc), int(pend.get("starts") or 0)
                after, going = _held(files, key, n + 1, context.instance, now)  # claimed, but the count was never written
                last, going_too = (after, going) if after else _held(files, key, n, context.instance, now)
                if going or going_too:
                    actions.append(f"{key}: a resume run is in flight")
                    continue
                failed_at = _resume_time((last or {}).get("failed_at"))
                if failed_at and not (approved_at and approved_at > failed_at):
                    actions.append(f"{key}: the resumed run failed; see why, then approve it again to retry")
                    continue
                run_key, extra = f"{run_key}:{n}", {"durable_openai_agent/resume_key": key}
                on_its_way, gone, recent, lost = _resume_runs(context.instance, extra, run_key, approved_at, now)
                if on_its_way:
                    actions.append(f"{key}: a resume run is starting")
                    continue
                _resume_close(context.instance, lost)
                claims = [files.get(files.claim(key, k)) or {} for k in range(1, n + 1)]
                cut_off = [c for c in claims if not c.get("failed_at") and (approved_at is None or (_resume_time(c.get("claimed_at")) or now) >= approved_at)]
                if recent + len(cut_off) >= _MAX_STARTS:
                    actions.append(f"{key}: {recent + len(cut_off)} resume runs died before they were done; see why, then approve it again to retry")
                    continue
                run_key += f":r{gone}" if gone else ""
            run_requests.append(dg.RunRequest(
                run_key=run_key,
                asset_selection=[agent_asset_key],
                tags={
                    "durable_openai_agent/resume_checkpoint": pend.get("checkpoint_path"),
                    "durable_openai_agent/decision": "approved" if approved else "rejected",
                    "durable_openai_agent/rejection_message": reason,
                    "durable_openai_agent/resume_count": str(int(pend.get("resume_count", 0)) + 1),
                    "durable_openai_agent/of_run": pend.get("of_run") or "",
                    **extra,
                },
            ))
            if not tracked:
                newly_resolved.append(key)
            actions.append(f"{key}: requested resume ({'approved' if approved else 'rejected'})")

        new_cursor = json.dumps({"resolved": sorted(resolved | set(newly_resolved))[-500:]})
        if run_requests:
            return SensorResult(run_requests=run_requests, cursor=new_cursor)
        if not actions:
            return SensorResult(skip_reason=f"polled {len(pending_paths)} pending approval(s); nothing to resume", cursor=new_cursor)
        return SensorResult(skip_reason="; ".join(actions), cursor=new_cursor)

    return _resume_sensor


def _checked_first(func, check):
    """`func`, but only after `check` agrees: a tool may act on the outside world."""
    if asyncio.iscoroutinefunction(func):
        @functools.wraps(func)
        async def _acheck(*a, **k):
            check()
            return await func(*a, **k)
        return _acheck

    @functools.wraps(func)
    def _check(*a, **k):
        check()
        return func(*a, **k)
    return _check


def _run_durable_agent(
    log,
    run_id: str,
    asset_name: str,
    prompt: str,
    instructions: Optional[str],
    model_name: str,
    api_key_env_var: str,
    max_turns: int,
    journal_dir: str,
    tool_paths: List[str],
    enable_web_search: bool,
    enable_code_interpreter: bool,
    enable_file_search: bool,
    file_search_vector_store_ids: Optional[List[str]],
    tools_requiring_approval: List[str],
    approval_dir: Optional[str],
    park_expires_hours: Optional[float],
    on_approval_timeout: str,
    max_resumes: int,
    resume_checkpoint_path: Optional[str],
    resume_decision: Optional[str],
    resume_rejection_message: Optional[str],
    resume_count: int,
    resume_of_run: Optional[str],
    state_resource=None,
    settled=lambda: None,
    still_mine=lambda: None,
) -> Dict[str, Any]:
    import agents
    from openai import AsyncOpenAI

    api_key = os.environ.get(api_key_env_var)
    if not api_key:
        raise RuntimeError(f"durable_openai_agent: env var {api_key_env_var!r} is not set.")

    journal = _Journal(journal_dir, run_id, asset_name, logger=log.info if log else None, state_resource=state_resource)

    client = AsyncOpenAI(api_key=api_key)
    inner_model = agents.OpenAIResponsesModel(model=model_name, openai_client=client)
    journaled_model = _build_journaled_model(inner_model, journal)

    approval_set = set(tools_requiring_approval or [])
    built_tools = []
    for path in tool_paths:
        func = _resolve(path, "tools")
        name = getattr(func, "__name__", path)
        wrapped = _wrap_tool_callable(_checked_first(func, still_mine), name, journal)
        # failure_error_function=None (confirmed real SDK default behavior otherwise: a raised
        # exception is caught and turned into an in-band "An error occurred while running the
        # tool." message sent back to the model -- the run keeps going in the SAME process,
        # never reaching Dagster, so retry_policy never engages and the journal never gets a
        # chance to prove its value). This component's whole premise is that a tool failure can
        # propagate to a REAL Dagster step failure + retry -- so the real exception must
        # propagate out of Runner.run_sync, not be swallowed here.
        built_tools.append(agents.function_tool(
            wrapped, name_override=name, needs_approval=(path in approval_set),
            failure_error_function=None,
        ))
    if enable_web_search:
        built_tools.append(agents.WebSearchTool())
    if enable_code_interpreter:
        built_tools.append(agents.CodeInterpreterTool(tool_config={"type": "code_interpreter", "container": {"type": "auto"}}))
    if enable_file_search:
        built_tools.append(agents.FileSearchTool(vector_store_ids=file_search_vector_store_ids))

    agent = agents.Agent(
        name=asset_name,
        instructions=instructions,
        model=journaled_model,
        tools=built_tools,
    )

    run_config = agents.RunConfig(workflow_name=asset_name, tracing_disabled=True)

    # Runner.run_sync manages its own event loop internally and explicitly refuses to run
    # inside an already-running one -- it must be called directly here, NOT wrapped in
    # asyncio.run() (this compute function runs synchronously, with no event loop of its
    # own, so that's exactly what run_sync expects).
    attempt_count = resume_count if resume_checkpoint_path else 0
    if resume_checkpoint_path:
        if state_resource is not None:
            raw = state_resource.get(resume_checkpoint_path)
            if raw is None:
                raise RuntimeError(
                    f"durable_openai_agent: no checkpoint found in the state store for key "
                    f"{resume_checkpoint_path!r} -- it may have been cleared, or this run was "
                    "tagged to resume against a different state_store_resource_key than the one "
                    "configured now."
                )
            state_json = json.loads(raw)
        else:
            fs = _ApprovalFS(approval_dir)
            state_json = fs.read_json(resume_checkpoint_path)
        # RunState.from_json is async (confirmed: unlike to_json/get_interruptions/approve/
        # reject, which are plain sync methods) -- run it in its own, self-contained event loop
        # that closes before Runner.run_sync below creates its own (run_sync refuses to run
        # inside one that's still open).
        state = asyncio.run(agents.RunState.from_json(agent, state_json))
        for item in state.get_interruptions():
            if resume_decision == "approved":
                state.approve(item)
            else:
                state.reject(item, rejection_message=resume_rejection_message)
        result = agents.Runner.run_sync(agent, state, max_turns=max_turns, run_config=run_config)
    else:
        result = agents.Runner.run_sync(agent, prompt, max_turns=max_turns, run_config=run_config)

    input_tokens = sum(r.usage.input_tokens for r in result.raw_responses)
    output_tokens = sum(r.usage.output_tokens for r in result.raw_responses)
    total_tokens = sum(r.usage.total_tokens for r in result.raw_responses)

    if result.interruptions:
        if not approval_dir:
            # Unreachable in practice -- tools_requiring_approval (the only way to get here)
            # is validated at config time to require approval_dir. Fail loudly rather than
            # silently discard the pending approval if that invariant is ever broken.
            raise RuntimeError(
                "durable_openai_agent: the agent requested tool approval but no approval_dir "
                "is configured; this should be impossible (validated at config load)."
            )
        if attempt_count >= max_resumes:
            raise RuntimeError(
                f"durable_openai_agent '{asset_name}': exceeded max_resumes={max_resumes} resume "
                "cycles without reaching a final answer -- the agent keeps requesting new "
                "approval-gated tool calls. Failing instead of parking forever; raise max_resumes "
                "if this is expected, or investigate why the agent won't converge."
            )
        state = result.to_state()
        park_info = _park(
            approval_dir=approval_dir, asset_name=asset_name, state_json=state.to_json(),
            interruptions=result.interruptions, park_expires_hours=park_expires_hours,
            on_approval_timeout=on_approval_timeout, max_resumes=max_resumes,
            resume_count=attempt_count, of_run=resume_of_run or run_id,
            state_resource=state_resource, asked_by=run_id,
        )
        settled()
        # The RunState (not the per-call journal) carries everything needed to resume -- its
        # job ends at the park boundary, same as on a normal success.
        journal.clear()
        return {
            "status": "pending_approval",
            "pending_approval_key": park_info["key"],
            "checkpoint_id": park_info["checkpoint_id"],
            "final_output": None,
            "turns_run": len(result.raw_responses),
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "total_tokens": total_tokens,
            "journal_model_replays": journal.model_replays,
            "journal_tool_replays": journal.tool_replays,
        }

    settled()
    # Only clear the journal once the whole run succeeded -- a later unrelated run must
    # never read stale cached turns, but a retry of THIS run still needs it.
    journal.clear()

    return {
        "status": "completed",
        "pending_approval_key": None,
        "final_output": result.final_output,
        "turns_run": len(result.raw_responses),
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "total_tokens": total_tokens,
        "journal_model_replays": journal.model_replays,
        "journal_tool_replays": journal.tool_replays,
    }
