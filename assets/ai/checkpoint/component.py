"""CheckpointComponent -- the "answer artifact" gate for a data-answering agent.

Ports a customer's hand-rolled checkpoint system: before an agent's data-backed answer can be
treated as accepted, it must submit an "answer artifact" (question/answer/metric/definition/numbers
cited/context commit) through a `submit_artifact` MCP tool, which is re-verified by a fixed set of
deterministic checks (plus any pluggable LLM-judge checks configured). A Dagster asset pair makes
every artifact and its acceptance state visible and re-checked on every re-materialization; a sensor
turns each new ledger entry into a partition + run; a blocking asset check on the agent's own asset
refuses to call a data-backed answer "accepted" unless an artifact for THAT run actually passed.

Same dual-mode shape as `github_pr_tools`/`agentic_pipeline_authoring_tools`:
  1. A Dagster component (`CheckpointComponent`) building the artifact/accepted assets, the sensor
     that turns ledger entries into partitions+runs, and the blocking gate check.
  2. A self-contained stdio MCP server (`python -m <dotted.path.to.this.module>`) exposing exactly
     one tool, `submit_artifact`, that an agent calls to submit an artifact.
`mcp_server_resource_key`, if set, ALSO registers a stdio MCP-server-shaped resource so any
mcp_servers-aware component (e.g. `litellm_agent`) can reference this server via
`server_resource_key` -- the agent's own run_id reaches `submit_artifact` out-of-band, via MCP's
request `_meta` (`session.call_tool(name, args, meta={"dagster_run_id": run_id})`, confirmed against
`litellm_agent`'s own call site), never as a tool argument a prompt could spoof.

## Store

`ledger` is any fsspec URL (`s3://bucket/prefix`, a local path, `memory://...`); `ledger_options` are
extra fsspec storage_options (endpoint_url, key/secret, nested `client_kwargs` -- e.g. a MinIO-style
S3-compatible override; a bare `region_name` is mapped into `client_kwargs.region_name`, since s3fs
itself ignores a top-level `region_name`). One JSON file per artifact at `{root}/{artifact_id}.json`:

    {"artifact_id": "...", "run_id": "...", "attempt": 1, "submitted_at": "...",
     "artifact": {...the submitted fields...}, "verdict": {<verifier name>: {"passed", "detail"}, ...}}

## Verifiers

Five deterministic, always-on:
  - uses_a_defined_metric       -- `metric` was set, OR `no_definition_reason` explicitly justifies
                                    not using one.
  - definition_file_matches     -- when `metric_definitions` is configured, `definition_from` must
                                    equal the registered definition for `metric`; otherwise this only
                                    checks that `definition_from` was supplied at all.
  - numbers_reproduce           -- when `reproduction_source` is configured, every number in
                                    `numbers_cited` must reproduce (within `abs(n - h) <= 0.01`)
                                    against a FRESH re-query -- never the submission-time snapshot.
  - answer_states_the_numbers   -- every cited number must actually appear, in some plausible
                                    textual form (.2f / .1f / .0f / plain str()), in `answer`.
  - context_is_current          -- `context_commit[:7] == <live current context sha>[:7]`, resolved
                                    FRESH every time (`context_sha_source`), not trusted from the
                                    submission snapshot -- this is what makes a later re-materialization
                                    show drift if the underlying context changed since submission.

Plus any number of pluggable `judge_verifiers`: a free-text `criterion` + `minimum_score`, scored by
any litellm-supported model (this repo's standard model/api_key_env_var shape). Genuinely new design
surface vs. the hand-rolled reference, which has none of these.

`reproduction_source` / `context_sha_source` deliberately take NO Dagster resource_key -- the same
verify() logic runs both inside a Dagster asset (materialization-time re-check) and inside the bare
stdio MCP server subprocess (submission-time check), which has no `context.resources` at all.
`reproduction_source: {database_url_env_var, sql}` opens its own SQLAlchemy engine from an env var
(same fallback shape `rag_grounding_check` already uses); `context_sha_source` reads a file (fsspec
URL, optionally one JSON key), an env var, a shell command's stdout, or (kind: github) the GitHub
REST API's current commit sha for a repo/ref -- whichever already carries your pipeline's current
context identifier.

## Three-part structure, one ledger

  1. `{asset_name}_artifact` -- `DynamicPartitionsDefinition` (one partition per submitted artifact_id),
     `deps=upstream_asset_key(s)` (the corpus/upstream asset(s) this answer is gated on), one blocking
     `AssetCheckSpec` per verifier. Loads the ledger entry for its partition key and RE-VERIFIES
     against the LIVE current context every time it materializes.
  2. `{asset_name}_accepted` -- same partitions, `deps=[{asset_name}_artifact]`, no checks of its own:
     Dagster's own blocking-check semantics (an `AssetCheckSpec(blocking=True)` failing with
     `AssetCheckSeverity.ERROR` halts downstream steps in the same run) are what keep this asset from
     ever materializing a rejected artifact, not logic written here.
  3. A sensor, `default_status=RUNNING` (the ask's explicit instruction -- the hand-rolled reference
     defaulted to STOPPED): diffs every ledger artifact_id against
     `instance.get_dynamic_partitions(...)`, and for each new id issues BOTH an
     `AddDynamicPartitionsRequest` and a `RunRequest(partition_key=i)` in the same `SensorResult`.

## Blocking gate on the agent's own asset(s)

`gated_asset_keys` names the agent asset(s) (e.g. a `litellm_agent` asset) this gate protects -- ONE
shared ledger/metric registry can gate several assets at once (e.g. two front ends to the same
answering agent, such as an analyst UI and a Slack router, no longer need two separate
`CheckpointComponent` instances; the legacy singular `gated_asset_key: <str>` spelling is still
accepted). One `AssetCheckSpec` is built per gated asset. Each asset's own gate mode (default
`"tool_calls"`, overridable per-asset via `gate_mode_overrides`) decides how it's checked:

  - `"tool_calls"` (default): reads that asset's LATEST materialization's `tool_calls` metadata --
    confirmed live against `assets/ai/litellm_agent/component.py`
    (`MetadataValue.json(result["tool_call_details"])`, each entry `{"iteration", "tool", "args",
    "result_preview", "is_error"}`, `"tool"` namespaced `{server}__{tool}` with a DOUBLE UNDERSCORE).
    `gated_tool_patterns` are matched via `.endswith(...)` so a namespaced name like
    `context_analyst_sql_tools__run_query` matches a configured `"run_query"`. If any matching call
    happened, the check fails unless the ledger holds an artifact for that SAME run_id whose live
    re-verification (right now, not at submission time) has every verifier passing.
  - `"always_require_artifact"`: for a gated asset with no `tool_calls` metadata at all (e.g. a
    pipeline step's asset) -- always requires an accepted artifact for that asset's latest
    materialization's run, with no metadata inspection.

## Reproducing numbers from the context repo's own metric registry

`reproduction_source`'s `kind: context_sql_tool_server` spawns the SAME `context_sql_tool_server`
module as its own standalone stdio MCP server and calls its real `run_metric` tool, instead of
copying a metric's SQL into checkpoint's own YAML (which would drift from the canonical definition).
`metric_definitions_source` similarly derives `metric_definitions` straight from the context repo's
`metrics/*.yaml` files so a new metric added upstream doesn't also need a separate change here --
the static `metric_definitions` map, when also set, takes priority over a derived entry for the
same metric name (an override for a metric the derivation gets wrong), with the derived entry only
filling in metrics the static map doesn't cover. Both are re-fetched/re-run fresh on every verify,
never cached from submission time -- same live-not-snapshot philosophy as `context_sha_source` and
`numbers_reproduce`'s own SQL path.

## Judge evidence, gate performance, and honest non-answers

The judge verifier's prompt also carries the cited metric's own name and the CONTENTS of its
registered definition file (when resolvable), not just the reproduction query's result columns --
a correct answer that names the metric/definition rather than quoting a raw SQL column had nothing
else in the prompt to confirm it against. Every judge verdict's `detail` also states what evidence
it actually had (metric/definition-file/columns), so a rejection never forwards only the judge's own
raw free-text reasoning as if it were ground truth.

`{asset_name}_checkpoint_gate` re-verifies only the LATEST ledger entry for a run, not every prior
(including already-superseded/rejected) attempt -- an agent resubmitting after a rejection supersedes
its earlier attempt, it never supplements it, so re-verifying every one was pure wasted
judge/reproduction calls. `allow_unverified_when_honest` (default False) lets the gate pass a run
whose latest artifact honestly reports it could not verify (`no_definition_reason` set, no
`numbers_cited`) even when that artifact's own verdict is otherwise 'failure' -- an artifact that
stated any number is never covered by this and is still held to full verification.
"""
import hashlib
import json
import os
import re
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Literal, Optional, Tuple, Union

import dagster as dg
from pydantic import ConfigDict, Field, model_validator


# BEGIN llm usage metadata (inlined per component; keep copies identical -- see tests/test_llm_usage_metadata_drift.py)
import threading as _threading_u  # noqa: E402
from typing import Any as _AnyU, Dict as _DictU, Optional as _OptU, Tuple as _TupleU  # noqa: E402,F401


def _llm_usage_field(obj: _AnyU, *names: str) -> _AnyU:
    """First non-None of `names` read from a litellm object (attribute access) or a plain dict."""
    for n in names:
        v = obj.get(n) if isinstance(obj, dict) else getattr(obj, n, None)
        if v is not None:
            return v
    return None


def llm_response_usage(response: _AnyU) -> "_TupleU[_OptU[int], _OptU[int], _OptU[float]]":
    """(input_tokens, output_tokens, cost_usd) of one litellm completion response. Each part is None when it
    can't be read (no `usage` block, a provider/model litellm has no price for, ...). Never raises: usage and cost
    are observability, and must never fail the run that produced them."""
    in_tok = out_tok = cost = None
    try:
        usage = _llm_usage_field(response, "usage")
        if usage is not None:
            v = _llm_usage_field(usage, "prompt_tokens", "input_tokens")
            in_tok = int(v) if isinstance(v, (int, float)) else None
            v = _llm_usage_field(usage, "completion_tokens", "output_tokens")
            out_tok = int(v) if isinstance(v, (int, float)) else None
    except Exception:  # noqa: BLE001
        pass
    try:
        hidden = getattr(response, "_hidden_params", None)
        v = hidden.get("response_cost") if isinstance(hidden, dict) else None
        if not isinstance(v, (int, float)):
            import litellm as _litellm_u
            v = _litellm_u.completion_cost(completion_response=response)
        cost = float(v) if isinstance(v, (int, float)) else None
    except Exception:  # noqa: BLE001 -- unknown model price, mocked/partial response, litellm missing: omit cost
        cost = None
    return in_tok, out_tok, cost


class LlmUsageTally:
    """Thread-safe running total of one LLM step's calls, rendered as the standard `llm/*` materialization
    metadata: llm/model, llm/prompt_version (when set), llm/input_tokens, llm/output_tokens, llm/cost_usd,
    llm/calls_made (+ llm/cache_hits when the step has a cache). A token/cost key is omitted when no call reported
    it -- unless no call was made at all (everything cached / nothing to do), where 0 is the true spend."""

    def __init__(self, model: str, prompt_version: _OptU[str] = None):
        self.model, self.prompt_version = model, prompt_version
        self.calls_made = 0
        self.cache_hits = 0
        self._sums: _DictU[str, float] = {"input_tokens": 0, "output_tokens": 0, "cost_usd": 0.0}
        self._known: _DictU[str, bool] = {k: False for k in self._sums}
        self._lock = _threading_u.Lock()

    def add_response(self, response: _AnyU) -> None:
        in_tok, out_tok, cost = llm_response_usage(response)
        with self._lock:
            self.calls_made += 1
            for k, v in (("input_tokens", in_tok), ("output_tokens", out_tok), ("cost_usd", cost)):
                if v is not None:
                    self._sums[k] += v
                    self._known[k] = True

    def add_cache_hit(self) -> None:
        with self._lock:
            self.cache_hits += 1

    def as_dict(self, include_cache_hits: bool = False) -> _DictU[str, _AnyU]:
        """Plain-python `llm/*` values (JSON-serializable; safe to store in a ledger/result dict)."""
        with self._lock:
            out: _DictU[str, _AnyU] = {"llm/model": str(self.model)}
            if self.prompt_version:
                out["llm/prompt_version"] = str(self.prompt_version)
            for k in ("input_tokens", "output_tokens", "cost_usd"):
                if self._known[k] or self.calls_made == 0:
                    out[f"llm/{k}"] = float(self._sums[k]) if k == "cost_usd" else int(self._sums[k])
            out["llm/calls_made"] = int(self.calls_made)
            if include_cache_hits:
                out["llm/cache_hits"] = int(self.cache_hits)
            return out

    def metadata(self, include_cache_hits: bool = False) -> _DictU[str, _AnyU]:
        """`as_dict` rendered as Dagster MetadataValues, ready for add_output_metadata / AssetCheckResult."""
        return llm_usage_metadata_values(self.as_dict(include_cache_hits))


def llm_usage_metadata_values(usage: _OptU[_DictU[str, _AnyU]]) -> _DictU[str, _AnyU]:
    """Render a plain `llm/*` dict (from `LlmUsageTally.as_dict`) as Dagster MetadataValues."""
    from dagster import MetadataValue as _MV_u

    out: _DictU[str, _AnyU] = {}
    for k, v in (usage or {}).items():
        if v is None:
            continue
        if isinstance(v, bool) or isinstance(v, str):
            out[k] = _MV_u.text(str(v))
        elif isinstance(v, int):
            out[k] = _MV_u.int(v)
        elif isinstance(v, float):
            out[k] = _MV_u.float(v)
    return out
# END llm usage metadata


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


def _fsspec_storage_options(ledger_options: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """`ledger_options` is `Dict[str, Any]` (widened from `Dict[str, str]`) so a nested dict like
    `client_kwargs: {region_name: ...}` validates at all. Separately: a bare top-level `region_name`
    was previously forwarded as-is to `fsspec.core.url_to_fs(**options)` -> `S3FileSystem(...)`,
    which silently accepts and discards it (s3fs has no top-level `region_name` constructor kwarg --
    it only honors one nested inside `client_kwargs`, which is what botocore's S3 client itself
    takes) -- a real dead field, not just a type-strictness issue. This maps a bare `region_name`
    into `client_kwargs.region_name` so it actually reaches the S3 client, without overwriting an
    explicitly-provided `client_kwargs.region_name`."""
    options = dict(ledger_options or {})
    region_name = options.pop("region_name", None)
    if region_name is not None:
        client_kwargs = dict(options.get("client_kwargs") or {})
        client_kwargs.setdefault("region_name", region_name)
        options["client_kwargs"] = client_kwargs
    return options


# ── fsspec-backed artifact ledger ────────────────────────────────────────────────────────────────
class _CheckpointLedger:
    """One JSON file per artifact at `{root}/{artifact_id}.json`, over any fsspec URL (confirmed
    against the hand-rolled reference: `fsspec.core.url_to_fs(ledger_url, **ledger_options)`)."""

    def __init__(self, ledger: str, ledger_options: Optional[Dict[str, Any]] = None):
        import fsspec
        self.fs, self.root = fsspec.core.url_to_fs(ledger, **_fsspec_storage_options(ledger_options))
        self.root = self.root.rstrip("/") or "/"

    def _path(self, artifact_id: str) -> str:
        return f"{self.root}/{artifact_id}.json"

    def _ensure_root(self) -> None:
        try:
            self.fs.makedirs(self.root, exist_ok=True)
        except Exception:  # noqa: BLE001 -- some fsspec filesystems (memory://) don't need/support this
            pass

    def list_ids(self) -> List[str]:
        self._ensure_root()
        if not self.fs.exists(self.root):
            return []
        return sorted(Path(p).stem for p in self.fs.glob(f"{self.root}/*.json"))

    def get(self, artifact_id: str) -> Dict[str, Any]:
        with self.fs.open(self._path(artifact_id), "r", encoding="utf-8") as f:
            return json.loads(f.read())

    def _count_for_run(self, run_id: str) -> int:
        count = 0
        for rid in self.list_ids():
            try:
                entry = self.get(rid)
            except Exception:  # noqa: BLE001 -- a malformed/partially-written entry never blocks counting
                continue
            if entry.get("run_id") == run_id:
                count += 1
        return count

    def _cache_path(self, cache_key: str) -> str:
        return f"{self.root}/.judge_cache/{cache_key}.json"

    def cache_get(self, cache_key: str) -> Optional[Dict[str, Any]]:
        """Best-effort: a cache miss/unreadable entry/unreachable store is never a crash, just a
        cache miss -- the judge is simply invoked for real."""
        try:
            path = self._cache_path(cache_key)
            if not self.fs.exists(path):
                return None
            with self.fs.open(path, "r", encoding="utf-8") as f:
                return json.loads(f.read())
        except Exception:  # noqa: BLE001
            return None

    def cache_set(self, cache_key: str, data: Dict[str, Any]) -> None:
        """Best-effort: a failure to write the cache never fails the verifier that just ran."""
        try:
            try:
                self.fs.makedirs(f"{self.root}/.judge_cache", exist_ok=True)
            except Exception:  # noqa: BLE001 -- some fsspec filesystems don't need/support this
                pass
            with self.fs.open(self._cache_path(cache_key), "w", encoding="utf-8") as f:
                f.write(json.dumps(data, default=str))
        except Exception:  # noqa: BLE001
            pass

    def submit(self, artifact: Dict[str, Any], run_id: str, verdict: Dict[str, Dict[str, Any]], flavor: str = "success") -> Dict[str, Any]:
        artifact_id = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%f')}-{uuid.uuid4().hex[:8]}"
        entry = {
            "artifact_id": artifact_id,
            "run_id": run_id,
            "attempt": 1 + self._count_for_run(run_id),
            "submitted_at": datetime.now(timezone.utc).isoformat(),
            "artifact": dict(artifact),
            "verdict": verdict,
            "flavor": flavor,
        }
        self._ensure_root()
        with self.fs.open(self._path(artifact_id), "w", encoding="utf-8") as f:
            f.write(json.dumps(entry, indent=2, default=str))
        return entry


# ── SQL-backed artifact ledger (optional) ────────────────────────────────────────────────────────
_SQL_URL_RE = re.compile(r"^(postgres(ql)?|mysql|mariadb|sqlite|mssql|oracle|snowflake|duckdb|redshift)(\+[\w]+)?://", re.I)
_SQL_ENGINES: Dict[str, Any] = {}


def _is_sql_ledger(ledger: str) -> bool:
    return bool(_SQL_URL_RE.match(str(ledger or "")))


class _SqlCheckpointLedger:
    """Same interface as _CheckpointLedger, over a SQLAlchemy URL (e.g. postgresql://...): one row per
    artifact in `{table_prefix}_artifacts` (the entry JSON as text) and judge-cache rows in
    `{table_prefix}_judge_cache`. Tables are created on first use. ledger_options: `table_prefix`
    (default 'checkpoint'), `schema`, and `engine_kwargs` (passed to sqlalchemy.create_engine)."""

    def __init__(self, url: str, ledger_options: Optional[Dict[str, Any]] = None):
        import sqlalchemy as sa

        opts = dict(ledger_options or {})
        if url.lower().startswith("postgres://"):
            url = "postgresql://" + url[len("postgres://"):]
        self.sa = sa
        engine = _SQL_ENGINES.get(url)
        if engine is None:
            engine = _SQL_ENGINES[url] = sa.create_engine(url, **(opts.get("engine_kwargs") or {}))
        self.engine = engine
        prefix = str(opts.get("table_prefix") or "checkpoint")
        md = sa.MetaData(schema=opts.get("schema"))
        self.artifacts = sa.Table(
            f"{prefix}_artifacts", md,
            sa.Column("artifact_id", sa.String(64), primary_key=True),
            sa.Column("run_id", sa.String(255), index=True),
            sa.Column("submitted_at", sa.String(64)),
            sa.Column("entry", sa.Text, nullable=False),
        )
        self.cache = sa.Table(
            f"{prefix}_judge_cache", md,
            sa.Column("cache_key", sa.String(128), primary_key=True),
            sa.Column("data", sa.Text, nullable=False),
        )
        md.create_all(self.engine, checkfirst=True)

    def list_ids(self) -> List[str]:
        with self.engine.connect() as c:
            return [r[0] for r in c.execute(self.sa.select(self.artifacts.c.artifact_id).order_by(self.artifacts.c.artifact_id))]

    def get(self, artifact_id: str) -> Dict[str, Any]:
        with self.engine.connect() as c:
            row = c.execute(self.sa.select(self.artifacts.c.entry).where(self.artifacts.c.artifact_id == artifact_id)).first()
        if row is None:
            raise FileNotFoundError(f"checkpoint ledger has no artifact {artifact_id!r}")
        return json.loads(row[0])

    def _count_for_run(self, run_id: str) -> int:
        with self.engine.connect() as c:
            return int(c.execute(self.sa.select(self.sa.func.count()).select_from(self.artifacts)
                                 .where(self.artifacts.c.run_id == run_id)).scalar() or 0)

    def cache_get(self, cache_key: str) -> Optional[Dict[str, Any]]:
        try:
            with self.engine.connect() as c:
                row = c.execute(self.sa.select(self.cache.c.data).where(self.cache.c.cache_key == cache_key)).first()
            return json.loads(row[0]) if row else None
        except Exception:  # noqa: BLE001 -- a cache miss, never a crash
            return None

    def cache_set(self, cache_key: str, data: Dict[str, Any]) -> None:
        try:
            body = json.dumps(data, default=str)
            with self.engine.begin() as c:
                if c.execute(self.cache.update().where(self.cache.c.cache_key == cache_key).values(data=body)).rowcount == 0:
                    c.execute(self.cache.insert().values(cache_key=cache_key, data=body))
        except Exception:  # noqa: BLE001 -- best-effort, like the fsspec cache
            pass

    def submit(self, artifact: Dict[str, Any], run_id: str, verdict: Dict[str, Dict[str, Any]], flavor: str = "success") -> Dict[str, Any]:
        artifact_id = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%f')}-{uuid.uuid4().hex[:8]}"
        entry = {
            "artifact_id": artifact_id,
            "run_id": run_id,
            "attempt": 1 + self._count_for_run(run_id),
            "submitted_at": datetime.now(timezone.utc).isoformat(),
            "artifact": dict(artifact),
            "verdict": verdict,
            "flavor": flavor,
        }
        with self.engine.begin() as c:
            c.execute(self.artifacts.insert().values(artifact_id=artifact_id, run_id=run_id,
                                                     submitted_at=entry["submitted_at"],
                                                     entry=json.dumps(entry, indent=2, default=str)))
        return entry


def _open_ledger(ledger: str, ledger_options: Optional[Dict[str, Any]] = None):
    """The ledger for a location: a SQLAlchemy URL (postgresql://..., sqlite:///...) opens the SQL ledger,
    anything else the fsspec one."""
    if ledger in _SQL_ENGINES or _is_sql_ledger(ledger):
        return _SqlCheckpointLedger(ledger, ledger_options)
    return _CheckpointLedger(ledger, ledger_options)


def _resolve_ledger_location(ledger: Optional[str], ledger_url_env_var: Optional[str]) -> str:
    """`ledger` as configured, else the value of the env var `ledger_url_env_var` names (read at run time, so a
    database URL with a password never sits in the component's YAML)."""
    if ledger:
        return ledger
    if ledger_url_env_var:
        value = os.environ.get(ledger_url_env_var)
        if not value:
            raise RuntimeError(f"CheckpointComponent: env var {ledger_url_env_var!r} (ledger_url_env_var) is not set.")
        return value
    raise RuntimeError("CheckpointComponent: set ledger or ledger_url_env_var.")


def _connected_ledger(connection) -> str:
    """The database address of a connection. Its engine is kept, so anything its address leaves out still applies."""
    if hasattr(connection, "get_engine"):
        engine = connection.get_engine()
        url = engine.url.render_as_string(hide_password=False)
        _SQL_ENGINES.setdefault(url, engine)
        return url
    if isinstance(getattr(connection, "connection_string", None), str):
        return connection.connection_string
    raise TypeError(f"A {type(connection).__name__} connection can't hold the ledger.")


# ── Verifiers (inlined; shared by the MCP submit tool AND the Dagster assets/gate check -- the
# same function must run identically inside a bare stdio subprocess with no Dagster context at all,
# and inside a Dagster asset at materialization time, which is why neither reproduction_source nor
# context_sha_source ever reach for a Dagster resource_key) ───────────────────────────────────────
_NUMBER_FORMATS = (".2f", ".1f", ".0f")


def _format_variants(n: float) -> List[str]:
    variants = set()
    for fmt in _NUMBER_FORMATS:
        try:
            variants.add(f"{n:{fmt}}")
        except (ValueError, TypeError):
            pass
    variants.add(str(n))
    try:
        if float(n).is_integer():
            variants.add(str(int(n)))
    except (ValueError, OverflowError):
        pass
    return sorted(variants, key=len, reverse=True)


def _verify_uses_a_defined_metric(artifact: Dict[str, Any]) -> Dict[str, Any]:
    metric, reason = artifact.get("metric"), artifact.get("no_definition_reason")
    if metric:
        return {"passed": True, "detail": f"uses metric {metric!r}"}
    if reason:
        return {"passed": True, "detail": f"no metric used; justified: {reason}"}
    return {"passed": False, "detail": "no metric set and no no_definition_reason given"}


def _verify_definition_file_matches(artifact: Dict[str, Any], metric_definitions: Dict[str, str]) -> Dict[str, Any]:
    metric, definition_from = artifact.get("metric"), artifact.get("definition_from")
    if not metric:
        return {"passed": True, "detail": "no metric used; nothing to match"}
    if not metric_definitions:
        if definition_from:
            return {"passed": True, "detail": "metric_definitions not configured; only checked definition_from was supplied"}
        return {"passed": False, "detail": "metric_definitions not configured and definition_from is missing"}
    expected = metric_definitions.get(metric)
    if expected is None:
        return {"passed": False, "detail": f"metric {metric!r} is not in metric_definitions"}
    passed = definition_from == expected
    return {"passed": passed, "detail": f"definition_from={definition_from!r}, expected={expected!r}"}


def _fetch_metric_definition_content(
    metric: Optional[str], definition_path: Optional[str], metric_definitions_source: Optional[Dict[str, Any]],
) -> Optional[str]:
    """Best-effort fetch of the metric's own definition FILE CONTENT (item 13) -- the judge prompt
    previously saw only the reproduction query's result columns, so a correct answer that simply
    named the metric and its definition file had nothing in the prompt to confirm it against, and
    scored 0.00 ("not present in the available columns"). Mirrors
    `_fetch_context_repo_metric_definitions`'s two lookup modes (context_local_dir / context_repo)
    but targets exactly the ONE file at `definition_path`, not a directory walk. Never raises -- a
    fetch failure just means the judge gets no definition-file evidence this time, same as before
    this fix existed."""
    if not metric or not definition_path:
        return None
    try:
        cfg = metric_definitions_source or {}
        context_local_dir = cfg.get("context_local_dir")
        if context_local_dir:
            full = os.path.join(context_local_dir, definition_path)
            with open(full, "r", encoding="utf-8") as f:
                return f.read()
        context_repo = cfg.get("context_repo")
        if context_repo:
            import requests
            context_path = (cfg.get("context_path") or "context").strip("/")
            token_env_var = cfg.get("context_github_token_env_var")
            token = os.environ.get(token_env_var) if token_env_var else None
            headers = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
            if token:
                headers["Authorization"] = f"Bearer {token}"
            ref = cfg.get("context_ref", "main")
            full_path = f"{context_path}/{definition_path}" if context_path else definition_path
            import base64
            resp = requests.get(
                f"https://api.github.com/repos/{context_repo}/contents/{full_path}",
                headers=headers, params={"ref": ref}, timeout=30,
            )
            resp.raise_for_status()
            return base64.b64decode(resp.json()["content"]).decode("utf-8")
        # No metric_definitions_source configured -- definition_path (from the static
        # metric_definitions map) might just be a real local file/fsspec URL on its own.
        import fsspec
        fs, p = fsspec.core.url_to_fs(definition_path)
        with fs.open(p, "r", encoding="utf-8") as f:
            return f.read()
    except Exception:  # noqa: BLE001 -- best-effort; absent evidence just means a plainer judge prompt
        return None


def _fetch_context_repo_metric_definitions(cfg: Dict[str, Any]) -> Dict[str, str]:
    """metric_definitions_source (item 5): derive {metric_name: source_path} straight from the
    context repo's own metrics/*.yaml files -- the SAME source ContextSqlToolServerComponent reads
    (confirmed: its `_ctx_classify_doc` records `data["_source"]` = each metric's own relative file
    path) -- instead of a static map hand-written into checkpoint's own YAML that drifts the moment
    a metric is added/renamed upstream. cfg: {context_repo, context_ref?, context_path?,
    context_github_token_env_var?} (GitHub) OR {context_local_dir, context_path?} (dev-mode local
    dir, same shape context_sql_tool_server itself accepts). Best-effort: ANY fetch/parse problem
    (bad token, repo renamed, network down, malformed YAML) returns {} rather than raising, so the
    component's own static `metric_definitions` fallback still applies -- this is a drift-reduction
    convenience, not a hard dependency a transient GitHub hiccup should be allowed to break."""
    import yaml
    context_path = (cfg.get("context_path") or "context").strip("/")
    out: Dict[str, str] = {}
    try:
        context_local_dir = cfg.get("context_local_dir")
        if context_local_dir:
            # context_path is NOT applied for local-dir mode -- confirmed against
            # ContextSqlToolServerComponent's own _load_local, which ignores context_path entirely
            # and walks context_local_dir directly (it's documented as already being AT the context
            # root, unlike context_repo's own context_path prefix).
            metrics_dir = os.path.join(context_local_dir, "metrics")
            if not os.path.isdir(metrics_dir):
                return {}
            for fn in sorted(os.listdir(metrics_dir)):
                if not fn.endswith((".yaml", ".yml")):
                    continue
                full = os.path.join(metrics_dir, fn)
                rel = os.path.relpath(full, context_local_dir).replace(os.sep, "/")
                try:
                    with open(full, "r", encoding="utf-8") as f:
                        data = yaml.safe_load(f.read())
                except Exception:  # noqa: BLE001 -- one malformed file never drops every other metric
                    continue
                if isinstance(data, dict) and data.get("name"):
                    out[data["name"]] = rel
            return out

        repo = cfg.get("context_repo")
        if not repo:
            return {}
        import base64
        import requests
        token_env_var = cfg.get("context_github_token_env_var")
        token = os.environ.get(token_env_var) if token_env_var else None
        headers = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        ref = cfg.get("context_ref", "main")
        sha_resp = requests.get(f"https://api.github.com/repos/{repo}/commits/{ref}", headers=headers, timeout=30)
        sha_resp.raise_for_status()
        sha = sha_resp.json()["sha"]
        tree_resp = requests.get(
            f"https://api.github.com/repos/{repo}/git/trees/{sha}", headers=headers,
            params={"recursive": "1"}, timeout=30,
        )
        tree_resp.raise_for_status()
        prefix = f"{context_path}/metrics/" if context_path else "metrics/"
        for entry in tree_resp.json().get("tree") or []:
            path = entry.get("path", "")
            if entry.get("type") != "blob" or not path.startswith(prefix) or not path.endswith((".yaml", ".yml")):
                continue
            try:
                file_resp = requests.get(
                    f"https://api.github.com/repos/{repo}/contents/{path}", headers=headers,
                    params={"ref": sha}, timeout=30,
                )
                file_resp.raise_for_status()
                text = base64.b64decode(file_resp.json()["content"]).decode("utf-8")
                data = yaml.safe_load(text)
            except Exception:  # noqa: BLE001 -- one bad/unreachable metric file never drops every other one
                continue
            if isinstance(data, dict) and data.get("name"):
                # Store relative to context_path (stripping the same prefix used to find it above),
                # NOT the raw repo-tree path -- ContextSqlToolServerComponent's own run_metric
                # reports definition_from relative to context_path too (confirmed against
                # `_ctx_classify_doc`'s own `data["_source"]`), so an artifact's definition_from
                # must be compared against the SAME relative form or definition_file_matches can
                # never pass for a real, correct submission.
                rel = path[len(context_path) + 1:] if context_path and path.startswith(context_path + "/") else path
                out[data["name"]] = rel
        return out
    except Exception:  # noqa: BLE001 -- best-effort; the static metric_definitions fallback still applies
        return {}


_SQL_SAFE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$")
_SQL_SAFE_NUMBER = re.compile(r"^-?\d+(\.\d+)?([eE][-+]?\d+)?$")
# SQLAlchemy text()'s own bind-param pattern -- a literal ':name' in the template's fixed text must
# be backslash-escaped so it isn't mistaken for a bind parameter.
_SQLA_BIND_PATTERN = re.compile(r"(?<![:\w\\]):(?=\w)")


def _bind_reproduction_sql(template: str, fmt_args: Dict[str, Any]) -> Tuple[str, Dict[str, Any]]:
    """Turn a reproduction_source `sql` template (str.format()-style `{name}` placeholders, filled
    from the artifact's metric/context_commit/question/group_by_filters -- all agent-submitted) into
    (SQLAlchemy text() SQL, bind params) WITHOUT ever splicing an agent-controlled string into SQL:

      - a placeholder wrapped in single quotes (`'{metric}'`) -- a SQL string literal -- becomes a
        real bind parameter, quotes included (`= '{metric}'` -> `= :cp_0`);
      - any other placeholder is inlined only if its formatted value is a plain number or a strict
        dotted identifier ([A-Za-z_][A-Za-z0-9_]*, no quotes/spaces/punctuation) -- what an
        identifier/number position in a template can legitimately hold; anything else raises
        ValueError (numbers_reproduce then fails closed) instead of being injected.

    Existing templates keep working: a quoted value is compared exactly as before (as the same
    formatted string), and identifier/number placeholders render the same text as `.format()` did."""
    import string

    formatter = string.Formatter()
    parts = list(formatter.parse(template))
    sql_chunks: List[str] = []
    params: Dict[str, Any] = {}
    pending_literal: List[str] = [p[0] for p in parts]
    for i, (literal, field_name, spec, conversion) in enumerate(parts):
        literal = pending_literal[i]
        if field_name is None:
            sql_chunks.append(_SQLA_BIND_PATTERN.sub(r"\\:", literal))
            continue
        value, _ = formatter.get_field(field_name, (), fmt_args)
        rendered = formatter.format_field(formatter.convert_field(value, conversion), spec or "")
        next_literal = pending_literal[i + 1] if i + 1 < len(parts) else ""
        if literal.endswith("'") and next_literal.startswith("'"):
            name = f"cp_{len(params)}"
            params[name] = rendered
            sql_chunks.append(_SQLA_BIND_PATTERN.sub(r"\\:", literal[:-1]))
            sql_chunks.append(f":{name}")
            if i + 1 < len(parts):
                pending_literal[i + 1] = next_literal[1:]
            continue
        sql_chunks.append(_SQLA_BIND_PATTERN.sub(r"\\:", literal))
        if _SQL_SAFE_NUMBER.match(rendered) or _SQL_SAFE_IDENTIFIER.match(rendered):
            sql_chunks.append(rendered)
            continue
        raise ValueError(
            f"reproduction_source.sql placeholder {{{field_name}}} got {rendered!r}, which is neither a number "
            "nor a plain identifier -- refusing to splice it into SQL. Wrap the placeholder in single quotes "
            f"('{{{field_name}}}') to bind it as a string value."
        )
    return "".join(sql_chunks), params


def _run_reproduction_query(source_cfg: Dict[str, Any], artifact: Dict[str, Any]) -> Tuple[List[float], List[str]]:
    """kind='sql' (the default, for back-compat with every existing {database_url_env_var, sql}
    config that has no `kind` key at all). Returns (numeric cell values, the result set's own
    column names). The column names are a byproduct the judge verifier reuses (see
    `_verify_judge`/item 2): when `reproduction_source` is configured, this is the SAME query
    already run for `numbers_reproduce`, not a second query -- its result set's actual columns are
    real evidence of what fields the underlying data has."""
    import pandas as pd
    from sqlalchemy import create_engine, text
    env_var = source_cfg["database_url_env_var"]
    url = os.environ.get(env_var, "")
    if not url:
        raise ValueError(f"reproduction_source.database_url_env_var {env_var!r} is unset")
    fmt_args = {"metric": artifact.get("metric"), "context_commit": artifact.get("context_commit"), "question": artifact.get("question")}
    fmt_args.update(artifact.get("group_by_filters") or {})
    # Never str.format() agent-submitted values into SQL (injection): quoted placeholders become
    # bind params, unquoted ones must be a plain number/identifier -- see _bind_reproduction_sql.
    sql, params = _bind_reproduction_sql(source_cfg["sql"], fmt_args)
    df = pd.read_sql(text(sql), create_engine(url), params=params)
    numbers: List[float] = []
    for col in df.columns:
        for v in df[col]:
            try:
                numbers.append(float(v))
            except (TypeError, ValueError):
                continue
    return numbers, list(df.columns)


def _default_context_sql_tool_server_command() -> List[str]:
    # The real installed dotted path (confirmed against pyproject.toml's wheel force-include:
    # "assets" -> "dagster_community_components/assets") -- same module context_sql_tool_server's
    # own mcp_server_resource_key spawns via `python -m <dotted.path.to.this.module>`.
    return [sys.executable, "-m", "dagster_community_components.assets.ai.context_sql_tool_server.component"]


#: context_sql_tool_server's own `warehouse` backends and the prefix of each one's per-warehouse
#: fields (snowflake_account_env_var, postgresql_database, ...) -- the same names that component
#: accepts, forwarded unchanged as its CONTEXT_SQL_TOOL_SERVER_WAREHOUSE_CFG_JSON.
_CONTEXT_SQL_WAREHOUSES = ("snowflake", "bigquery", "athena", "redshift", "databricks", "postgresql", "trino", "motherduck")


def _context_sql_tool_server_env(source_cfg: Dict[str, Any]) -> Dict[str, str]:
    """The env for the spawned context_sql_tool_server subprocess: inherited process env plus its
    CONTEXT_SQL_TOOL_SERVER_* settings. Backend: exactly one of `duckdb_path` or `warehouse` (+ that
    warehouse's own fields, same names/semantics as context_sql_tool_server's -- credential fields are
    env var NAMES, resolved from the environment by the subprocess at connect time)."""
    duckdb_path = source_cfg.get("duckdb_path")
    warehouse = source_cfg.get("warehouse")
    if bool(duckdb_path) == bool(warehouse):
        raise ValueError(
            "reproduction_source: set exactly one of duckdb_path or warehouse for "
            "kind='context_sql_tool_server' -- a standalone subprocess has no Dagster resource system "
            "to resolve a sql_resource_key against (same restriction as context_sql_tool_server's own "
            "mcp_server_resource_key)."
        )
    if warehouse and warehouse not in _CONTEXT_SQL_WAREHOUSES:
        raise ValueError(f"reproduction_source.warehouse {warehouse!r} must be one of {list(_CONTEXT_SQL_WAREHOUSES)}")
    context_repo = source_cfg.get("context_repo")
    context_local_dir = source_cfg.get("context_local_dir")
    if bool(context_repo) == bool(context_local_dir):
        raise ValueError(
            "reproduction_source: set exactly one of context_repo or context_local_dir for "
            "kind='context_sql_tool_server'."
        )

    env = dict(os.environ)
    # Clear any backend inherited from the parent env so exactly one reaches the subprocess.
    for k in ("CONTEXT_SQL_TOOL_SERVER_DUCKDB_PATH", "CONTEXT_SQL_TOOL_SERVER_WAREHOUSE", "CONTEXT_SQL_TOOL_SERVER_WAREHOUSE_CFG_JSON"):
        env.pop(k, None)
    if duckdb_path:
        env["CONTEXT_SQL_TOOL_SERVER_DUCKDB_PATH"] = duckdb_path
    else:
        warehouse_cfg: Dict[str, Any] = {"warehouse": warehouse}
        prefix = f"{warehouse}_"
        for k, v in source_cfg.items():
            if k.startswith(prefix) and v is not None:
                warehouse_cfg[k] = v
        env["CONTEXT_SQL_TOOL_SERVER_WAREHOUSE"] = warehouse
        env["CONTEXT_SQL_TOOL_SERVER_WAREHOUSE_CFG_JSON"] = json.dumps(warehouse_cfg)
    env["CONTEXT_SQL_TOOL_SERVER_CONTEXT_REF"] = source_cfg.get("context_ref", "main")
    env["CONTEXT_SQL_TOOL_SERVER_CONTEXT_PATH"] = source_cfg.get("context_path", "context")
    if context_repo:
        env["CONTEXT_SQL_TOOL_SERVER_CONTEXT_REPO"] = context_repo
    if context_local_dir:
        env["CONTEXT_SQL_TOOL_SERVER_CONTEXT_LOCAL_DIR"] = context_local_dir
    token_env_var = source_cfg.get("context_github_token_env_var")
    if token_env_var:
        env["CONTEXT_SQL_TOOL_SERVER_CONTEXT_GITHUB_TOKEN_ENV_VAR"] = token_env_var
    env["CONTEXT_SQL_TOOL_SERVER_ALLOW"] = "run_metric"
    return env


def _run_context_sql_tool_server_metric(source_cfg: Dict[str, Any]) -> Tuple[List[float], List[str]]:
    """kind='context_sql_tool_server' (item 3): instead of copying a metric's SQL into checkpoint's
    own YAML (which drifts from the canonical definition the moment the context repo changes),
    spawn the SAME context_sql_tool_server module (same repo, same commit sha this process is
    running) as its own standalone stdio MCP server and call its real `run_metric` tool -- the
    identical guardrail/execution code path context_sql_tool_server's own asset/resource uses,
    zero duplicated SQL.

    Deliberately still takes NO Dagster resource_key, same as reproduction_source's 'sql' kind and
    context_sha_source already do -- this is a plain subprocess spawn (stdio MCP client), so
    verify() keeps working identically whether it runs inside a Dagster asset at materialization
    time or inside checkpoint's own bare stdio MCP subprocess at submission time, neither of which
    can rely on `context.resources` existing. The ONLY requirement this inherits from
    context_sql_tool_server is a duckdb_path or warehouse backend (not sql_resource_key) -- the
    exact same restriction its own mcp_server_resource_key already documents, since a standalone
    subprocess has no Dagster resource system to resolve a sql_resource_key against."""
    import asyncio
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    metric = source_cfg.get("metric")
    if not metric:
        # The metric to reproduce comes from the SUBMITTED ARTIFACT (_run_reproduction injects it
        # from artifact["metric"] before calling here), never from static reproduction_source YAML
        # -- a metric name genuinely absent at this point means the artifact itself carried no
        # metric (e.g. it set no_definition_reason instead), which is a "nothing to reproduce"
        # case, not a misconfiguration -- _run_reproduction raises _ReproductionSkip for it instead
        # of ever reaching this function with no metric.
        raise ValueError("reproduction_source.metric is required for kind='context_sql_tool_server'")
    env = _context_sql_tool_server_env(source_cfg)

    command = list(source_cfg.get("command") or _default_context_sql_tool_server_command())
    # group_by/filters must be OMITTED entirely rather than passed as an explicit null -- the MCP
    # SDK's generated tool-call schema for run_metric's own `list = None` parameters rejects a
    # literal None (confirmed live: "Input should be a valid list [type=list_type,
    # input_value=None]"), unlike a Python-level default which tolerates it fine.
    tool_args: Dict[str, Any] = {"metric": metric, "limit": source_cfg.get("limit", 50)}
    if source_cfg.get("group_by") is not None:
        tool_args["group_by"] = source_cfg["group_by"]
    if source_cfg.get("filters") is not None:
        tool_args["filters"] = source_cfg["filters"]

    async def _go():
        params = StdioServerParameters(command=command[0], args=list(command[1:]), env=env)
        async with stdio_client(params) as (r, w):
            async with ClientSession(r, w) as s:
                await s.initialize()
                return await s.call_tool("run_metric", tool_args)

    result = asyncio.run(asyncio.wait_for(_go(), float(source_cfg.get("timeout_seconds", 60))))
    is_error = getattr(result, "is_error", None) or getattr(result, "isError", None)
    if is_error:
        text = result.content[0].text if getattr(result, "content", None) else "unknown error"
        raise RuntimeError(f"context_sql_tool_server run_metric failed: {text}")
    payload = json.loads(result.content[0].text)
    columns = list(payload.get("columns") or [])
    numbers: List[float] = []
    for row in payload.get("rows") or []:
        for v in row:
            try:
                numbers.append(float(v))
            except (TypeError, ValueError):
                continue
    return numbers, columns


class _ReproductionSkip(Exception):
    """Raised when reproduction genuinely doesn't apply to this submission (e.g. the artifact
    carries no metric to reproduce at all), as distinct from a real failure -- caught in
    `_verify_numbers_reproduce` and reported as a passing 'skipped' verdict, not a failing one."""


def _run_reproduction(source_cfg: Dict[str, Any], artifact: Dict[str, Any]) -> Tuple[List[float], List[str]]:
    """Dispatches on reproduction_source['kind'] -- 'sql' (default, back-compat) or
    'context_sql_tool_server' (item 3).

    For kind='context_sql_tool_server': the metric to run comes from the SUBMITTED ARTIFACT, never
    from static reproduction_source YAML (the whole point is reproducing whatever metric the agent
    actually cited) -- injected here as {**source_cfg, "metric": artifact["metric"]} rather than
    read inside _run_context_sql_tool_server_metric itself. group_by_filters (a flat
    {column: value} dict, same shape the 'sql' kind's own SQL-template substitution already uses --
    see _run_reproduction_query) becomes run_metric's `filters` -- a list of {"column", "op": "=",
    "value"} conditions that narrows the metric down to the exact dimension values the artifact's
    cited numbers refer to. It's deliberately NOT also passed as `group_by` (grouping BY those same
    columns would aggregate the matched rows instead of filtering down to one, defeating the
    point of reproducing a specific cited number). When the artifact has no metric at all (e.g. it
    set no_definition_reason instead), there is nothing to reproduce -- raises _ReproductionSkip
    rather than ever calling into context_sql_tool_server with a missing metric."""
    kind = source_cfg.get("kind", "sql")
    if kind == "sql":
        return _run_reproduction_query(source_cfg, artifact)
    if kind == "context_sql_tool_server":
        metric = artifact.get("metric")
        if not metric:
            raise _ReproductionSkip("artifact carries no metric to reproduce")
        call_cfg = dict(source_cfg)
        call_cfg["metric"] = metric
        group_by_filters = artifact.get("group_by_filters")
        if isinstance(group_by_filters, dict) and group_by_filters:
            call_cfg["filters"] = [
                {"column": k, "op": "=", "value": v} for k, v in group_by_filters.items()
            ]
        return _run_context_sql_tool_server_metric(call_cfg)
    raise ValueError(f"unknown reproduction_source kind: {kind!r}; must be 'sql' or 'context_sql_tool_server'")


def _verify_numbers_reproduce(
    artifact: Dict[str, Any], reproduction_source: Optional[Dict[str, Any]], log=None,
) -> Tuple[Dict[str, Any], Optional[List[str]]]:
    """Returns (verdict, the reproduction query's result-set columns or None) -- the columns are
    reused by the judge verifier (see `_verify_all`) so it can check a claim against the data's
    REAL fields instead of judging in a vacuum."""
    cited_raw = artifact.get("numbers_cited") or []
    try:
        cited = [float(n) for n in cited_raw]
    except (TypeError, ValueError):
        return {"passed": False, "detail": f"numbers_cited contains a non-numeric value: {cited_raw!r}"}, None
    if not reproduction_source:
        return {"passed": True, "detail": "reproduction_source not configured; skipped"}, None
    try:
        reproduced, columns = _run_reproduction(reproduction_source, artifact)
    except _ReproductionSkip as e:
        return {"passed": True, "detail": f"skipped: {e}"}, None
    except Exception as e:  # noqa: BLE001 -- surfaced as a failing check, not a crash
        if log:
            log(f"checkpoint: reproduction_source query failed: {e}")
        return {"passed": False, "detail": f"reproduction_source query failed: {e}"}, None
    remaining, unmatched = list(reproduced), []
    for n in cited:
        hit = next((h for h in remaining if abs(n - h) <= 0.01), None)
        if hit is None:
            unmatched.append(n)
        else:
            remaining.remove(hit)
    if unmatched:
        return {"passed": False, "detail": f"could not reproduce (tolerance 0.01): {unmatched}"}, columns
    return {"passed": True, "detail": "every cited number reproduced within tolerance"}, columns


def _normalize_answer_for_number_match(answer: str) -> str:
    """Strip thousands-separator commas and a currency '$' prefix so a plain-digit number variant
    (e.g. '25050.50', from `_format_variants`) can match an answer that writes the same number with
    human formatting (e.g. '$25,050.50') -- agents routinely write commas/currency symbols even
    though `_format_variants` only ever generates plain digits. Conservative: a comma is stripped
    only when it sits between two digits (so an ordinary sentence comma is untouched), and '$' is
    stripped only immediately before a digit."""
    import re
    text = re.sub(r"(?<=\d),(?=\d)", "", answer)
    text = re.sub(r"\$(?=\d)", "", text)
    return text


def _verify_answer_states_the_numbers(artifact: Dict[str, Any]) -> Dict[str, Any]:
    answer = str(artifact.get("answer") or "")
    normalized_answer = _normalize_answer_for_number_match(answer)
    missing = []
    for raw in (artifact.get("numbers_cited") or []):
        try:
            n = float(raw)
        except (TypeError, ValueError):
            missing.append(raw)
            continue
        if not any(v in normalized_answer for v in _format_variants(n)):
            missing.append(raw)
    if missing:
        return {"passed": False, "detail": f"answer text does not state: {missing}"}
    return {"passed": True, "detail": "answer states every cited number"}


def _resolve_context_sha(source_cfg: Dict[str, Any]) -> Optional[str]:
    kind = source_cfg.get("kind", "file")
    if kind == "env":
        return os.environ.get(source_cfg["env_var"])
    if kind == "file":
        import fsspec
        fs, p = fsspec.core.url_to_fs(source_cfg["path"])
        with fs.open(p, "r", encoding="utf-8") as f:
            text = f.read().strip()
        json_key = source_cfg.get("json_key")
        return json.loads(text).get(json_key) if json_key else text
    if kind == "command":
        import subprocess
        command = source_cfg["command"]
        out = subprocess.run(
            command, shell=isinstance(command, str), cwd=source_cfg.get("cwd"),
            capture_output=True, text=True, timeout=30, encoding="utf-8",
        )
        return out.stdout.strip() if out.returncode == 0 else None
    if kind == "github":
        # GitHub's "Get a commit" endpoint (GET /repos/{owner}/{repo}/commits/{ref}) resolves `ref`
        # -- a branch name, tag, or SHA -- to that commit's own full `sha`, which is exactly "the
        # branch head sha" when `ref` names a branch. Chosen over the git-refs endpoint
        # (GET /repos/{owner}/{repo}/git/ref/heads/{ref}) because it also accepts a tag or SHA as
        # `ref`, not only a branch name. stdlib `urllib` only -- no new dependency for one GET.
        import urllib.request
        repo = source_cfg["repo"]
        ref = source_cfg.get("ref", "HEAD")
        token_env_var = source_cfg.get("token_env_var")
        token = os.environ.get(token_env_var) if token_env_var else None
        url = f"https://api.github.com/repos/{repo}/commits/{ref}"
        headers = {"Accept": "application/vnd.github+json", "User-Agent": "dagster-community-components-checkpoint"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        sha = data.get("sha")
        if not sha:
            raise ValueError(f"GitHub commits API response for {repo}@{ref} has no 'sha' field")
        return sha
    raise ValueError(f"unknown context_sha_source kind: {kind!r}")


def _verify_context_is_current(artifact: Dict[str, Any], context_sha_source: Optional[Dict[str, Any]], log=None) -> Tuple[Dict[str, Any], Optional[str]]:
    if not context_sha_source:
        return {"passed": True, "detail": "context_sha_source not configured; skipped"}, None
    commit = artifact.get("context_commit")
    try:
        current_sha = _resolve_context_sha(context_sha_source)
    except Exception as e:  # noqa: BLE001
        if log:
            log(f"checkpoint: context_sha_source resolution failed: {e}")
        return {"passed": False, "detail": f"context_sha_source resolution failed: {e}"}, None
    if not commit:
        return {"passed": False, "detail": "no context_commit on the artifact"}, current_sha
    if not current_sha:
        return {"passed": False, "detail": "could not resolve the current context sha"}, current_sha
    passed = str(commit)[:7] == str(current_sha)[:7]
    return {"passed": passed, "detail": f"artifact={str(commit)[:7]} current={str(current_sha)[:7]}"}, current_sha


# Strict, explicit scoring rubric -- the SYSTEM-level anchor every judge verifier shares (item 1).
# A lenient free-text-only prompt let a real overclaim score EXACTLY at the minimum_score threshold
# (a borderline pass for something that should have failed); this rubric gives the model a concrete
# standard instead of judging the free-text `criterion` in a vacuum, and explicitly tells it to
# round DOWN toward failure whenever genuinely unsure. Scale is this component's real 0.0-1.0 scale
# (minimum_score defaults to 0.7) -- not a 0-10 scale.
_JUDGE_SCORING_RUBRIC = (
    "Score strictly on a continuous 0.0-1.0 scale, anchored to this rubric. When genuinely unsure "
    "between two adjacent bands, score the LOWER one -- a false pass is worse than a false fail "
    "here:\n"
    "- 0.9-1.0: every claim in the answer is directly supported by data actually available to it; "
    "nothing unsupported or unverifiable.\n"
    "- 0.7-0.8: satisfies the criterion with only a minor, non-material imprecision -- NOT an "
    "unsupported claim.\n"
    "- 0.4-0.6: partially satisfies the criterion, or contains a claim that is plausible but not "
    "actually verifiable from the question/answer/data as given.\n"
    "- 0.0-0.3: does NOT satisfy the criterion. This includes ANY unsupported, fabricated, or "
    "unverifiable statement -- e.g. a claim about a field, breakdown, or comparison the available "
    "data cannot actually back up -- even if the rest of the answer reads as confident and "
    "correct.\n"
    "A claim that references a column/field/dimension not present in AVAILABLE COLUMNS (when "
    "listed below) is an unsupported statement and must score 0.0-0.3. A claim that correctly "
    "names the METRIC and/or is consistent with the METRIC DEFINITION FILE (when shown below) is "
    "supported evidence too -- the answer does NOT need to literally reference an internal SQL "
    "column name (e.g. 'value') to count as supported; judge the real-world claim against the "
    "metric's definition, not against raw column names."
)


def _build_judge_prompt(
    artifact: Dict[str, Any], criterion: str, columns: Optional[List[str]] = None,
    metric: Optional[str] = None, definition_content: Optional[str] = None,
) -> str:
    """Pure prompt-construction (item 1 + item 2 + item 13), split out from `_verify_judge` so the
    strict rubric and column/metric/definition-wiring can be unit-tested deterministically, with no
    LLM call involved. `metric`/`definition_content` (item 13) give the judge the metric's own name
    and registered definition-file content as evidence, alongside the reproduction query's result
    columns -- without these, a correct answer that named the metric/definition rather than quoting
    raw numeric columns had nothing in the prompt to confirm it against."""
    columns_block = ""
    if columns:
        columns_block = f"\nAVAILABLE COLUMNS (the only fields the underlying data actually has): {list(columns)}\n"
    metric_block = f"\nMETRIC: {metric}\n" if metric else ""
    definition_block = ""
    if definition_content:
        definition_block = f"\nMETRIC DEFINITION FILE CONTENTS:\n{definition_content}\n"
    return (
        "You are judging whether an ANSWER satisfies a specific CRITERION. Be strict -- flag any "
        "claim the criterion requires that the answer doesn't actually make, and any claim the "
        "answer makes that isn't actually supported.\n\n"
        f"{_JUDGE_SCORING_RUBRIC}\n\n"
        f"CRITERION: {criterion}\n\n"
        f"QUESTION: {artifact.get('question', '')}\n"
        f"ANSWER: {artifact.get('answer', '')}\n"
        f"{metric_block}{definition_block}{columns_block}\n"
        'Return only a JSON object: {"score": <0.0-1.0>, "reasoning": "<one sentence>"}.'
    )


def _judge_cache_key(model: str, prompt: str) -> str:
    """Cache key (item 4) = sha256(model id + the EXACT prompt text sent to litellm). The prompt
    itself already fully encodes the criterion, the question, the answer, the strict rubric, and
    the column list when available -- everything that actually determines the judge's output
    deterministically -- so hashing the prompt (rather than re-listing its ingredients) can never
    drift out of sync with what the model actually saw, and a rubric/column-wiring change (like
    this one) naturally invalidates old cache entries instead of silently reusing stale ones.
    `minimum_score` is deliberately NOT part of the key: it only affects the pass/fail cutoff
    applied AFTER a cached (or fresh) score, never the model's score itself."""
    return hashlib.sha256(f"{model}\x00{prompt}".encode("utf-8")).hexdigest()


def _judge_evidence_summary(metric: Optional[str], definition_content: Optional[str], columns: Optional[List[str]]) -> str:
    """Item 13: the rejection feedback an agent sees previously forwarded only the judge model's own
    raw free-text reasoning verbatim -- which, lacking real evidence of what the judge actually saw,
    could itself be misleading (e.g. steering the agent to literally say "the value column ..." in
    its answer). Prefixing a factual summary of what evidence the judge call was actually given lets
    the agent (and a human reading the ledger) tell a genuine judge miss from the judge simply having
    no definition/column evidence to go on."""
    bits = [f"metric={metric or 'none'}", f"definition_file={'yes' if definition_content else 'no'}"]
    bits.append(f"columns={list(columns)}" if columns else "columns=none")
    return ", ".join(bits)


def _verify_judge(
    artifact: Dict[str, Any], spec: Dict[str, Any], *, columns: Optional[List[str]] = None,
    metric: Optional[str] = None, definition_content: Optional[str] = None,
    ledger: Optional[str] = None, ledger_options: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    criterion = spec["criterion"]
    minimum_score = float(spec.get("minimum_score", 0.7))
    model = spec.get("model", "gpt-5.4-mini")
    api_key_env_var = spec.get("api_key_env_var")
    # llm/* usage of this judge call (model, prompt_version, tokens, cost, calls_made, cache_hits) rides along on
    # the verdict under "llm" -- the artifact asset puts it on this verifier's AssetCheckResult metadata.
    tally = LlmUsageTally(model, spec.get("prompt_version"))
    prompt = _build_judge_prompt(artifact, criterion, columns, metric=metric, definition_content=definition_content)
    cache_key = _judge_cache_key(model, prompt)
    evidence = _judge_evidence_summary(metric, definition_content, columns)

    cache = None
    if ledger:
        try:
            cache = _open_ledger(ledger, ledger_options)
        except Exception:  # noqa: BLE001 -- caching is best-effort and never blocks judging itself
            cache = None

    cached = cache.cache_get(cache_key) if cache else None
    if cached is not None:
        score = max(0.0, min(1.0, float(cached.get("score", 0.0))))
        reasoning = str(cached.get("reasoning", ""))
        passed = score >= minimum_score
        tally.add_cache_hit()
        return {
            "passed": passed, "detail": f"score={score:.2f} (min {minimum_score:.2f}, cached) [evidence: {evidence}]: {reasoning}",
            "llm": tally.as_dict(include_cache_hits=True),
        }

    try:
        from litellm import completion
    except ImportError as e:  # item 5: a judge that can't even be invoked FAILS closed, same as an API error.
        return {"passed": False, "detail": f"judge error: litellm is not installed ({e})", "llm": tally.as_dict(include_cache_hits=True)}

    try:
        resp = completion(
            model=model, messages=[{"role": "user", "content": prompt}],
            **(spec.get("login") or {"api_key": os.environ.get(api_key_env_var) if api_key_env_var else None}),
        )
        tally.add_response(resp)
        raw = resp.choices[0].message.content.strip()
        if raw.startswith("```"):
            raw = raw.split("```")[1]
            if raw.startswith("json"):
                raw = raw[4:]
        parsed = json.loads(raw)
        score = max(0.0, min(1.0, float(parsed.get("score", 0.0))))
        reasoning = str(parsed.get("reasoning", ""))
    except Exception as e:  # noqa: BLE001 -- item 5: fail CLOSED -- any judge API/parse error is a
        # FAILED verifier, never a silently-passed or silently-skipped one.
        return {"passed": False, "detail": f"judge error: {e}", "llm": tally.as_dict(include_cache_hits=True)}

    if cache:
        cache.cache_set(cache_key, {"score": score, "reasoning": reasoning})
    passed = score >= minimum_score
    return {
        "passed": passed, "detail": f"score={score:.2f} (min {minimum_score:.2f}) [evidence: {evidence}]: {reasoning}",
        "llm": tally.as_dict(include_cache_hits=True),
    }


def _effective_judge_enabled(configured: bool) -> bool:
    """Item 6 off-switch: the component's `judge_enabled` field (default True) AND the
    `CHECKPOINT_JUDGE_ENABLED` env var (if set in the process environment) must both allow judging.
    The env var is an ops-level OFF switch only -- e.g. flipping it in a deployed container's env
    without touching/redeploying the component's own YAML config. 'false'/'off'/'0'/'no'
    (case-insensitive) disables; anything else (or the var being unset) leaves `configured` as-is,
    so it can never turn judges back ON when YAML set `judge_enabled: false`."""
    if not configured:
        return False
    raw = os.environ.get("CHECKPOINT_JUDGE_ENABLED")
    if raw is None:
        return True
    return raw.strip().lower() not in ("false", "off", "0", "no")


# The 5 deterministic verifiers' names, in the order they're always run. The judge verifiers
# add their own names on top of these (see JudgeVerifierSpec.name).
_BUILT_IN_VERIFIER_NAMES = (
    "uses_a_defined_metric", "definition_file_matches", "numbers_reproduce",
    "answer_states_the_numbers", "context_is_current",
)


def _verify_all(
    artifact: Dict[str, Any], *, metric_definitions: Optional[Dict[str, str]] = None,
    metric_definitions_source: Optional[Dict[str, Any]] = None,
    reproduction_source: Optional[Dict[str, Any]] = None, context_sha_source: Optional[Dict[str, Any]] = None,
    judge_verifiers: Optional[List[Dict[str, Any]]] = None, verifier_severity: Optional[Dict[str, str]] = None,
    judge_enabled: bool = True, ledger: Optional[str] = None, ledger_options: Optional[Dict[str, Any]] = None,
    log=None,
) -> Tuple[Dict[str, Dict[str, Any]], Optional[str]]:
    """Every built-in + configured judge verifier, run fresh against the LIVE current context --
    never cached from submission time (the judge's OWN result can be cache-served -- see
    `_verify_judge` -- but the deterministic verifiers never are). Returns
    ({verifier_name: {passed, detail}}, current_context_sha).

    Item 3: a judge verifier is only actually invoked once every BLOCKING-severity deterministic
    verifier has passed -- not run unconditionally/in parallel. If any has already failed, every
    judge verifier is skipped entirely (no litellm call, no cost) and reported as such.

    metric_definitions_source (new-feedback item 5): when set, fetched FRESH on every call (same
    live-not-snapshot philosophy as context_sha_source/numbers_reproduce) and merged UNDER the
    static `metric_definitions` map -- the static map wins when both define the same metric name,
    so it works as a real override for a metric the context-repo derivation gets wrong (e.g. an
    unusual repo layout); the context-repo-derived entry is only consulted as a fallback for a
    metric the static map doesn't cover."""
    effective_metric_definitions: Dict[str, str] = {}
    if metric_definitions_source:
        effective_metric_definitions.update(_fetch_context_repo_metric_definitions(metric_definitions_source))
    effective_metric_definitions.update(metric_definitions or {})
    results: Dict[str, Dict[str, Any]] = {
        "uses_a_defined_metric": _verify_uses_a_defined_metric(artifact),
        "definition_file_matches": _verify_definition_file_matches(artifact, effective_metric_definitions),
    }
    results["numbers_reproduce"], reproduction_columns = _verify_numbers_reproduce(artifact, reproduction_source, log=log)
    results["answer_states_the_numbers"] = _verify_answer_states_the_numbers(artifact)
    results["context_is_current"], current_sha = _verify_context_is_current(artifact, context_sha_source, log=log)

    judge_enabled = _effective_judge_enabled(judge_enabled)
    severities = _resolve_severities(verifier_severity, judge_verifiers)
    blocking_already_failed = any(
        not v["passed"] for name, v in results.items() if severities.get(name, "blocking") == "blocking"
    )
    # Item 13: fetched lazily, only when a judge might actually run, since a GitHub-mode fetch is a
    # real network call -- never paid for when no judge_verifiers are configured or a blocking
    # deterministic verifier already failed (the judge is skipped in that case anyway, below).
    judge_metric: Optional[str] = None
    judge_definition_content: Optional[str] = None
    if judge_verifiers and judge_enabled and not blocking_already_failed:
        judge_metric = artifact.get("metric")
        definition_path = effective_metric_definitions.get(judge_metric) if judge_metric else None
        judge_definition_content = _fetch_metric_definition_content(judge_metric, definition_path, metric_definitions_source)
    for spec in (judge_verifiers or []):
        name = spec["name"]
        if not judge_enabled:
            results[name] = {"passed": True, "detail": "skipped: judge_verifiers disabled (judge_enabled=False)"}
            continue
        if blocking_already_failed:
            results[name] = {
                "passed": False,
                "detail": "skipped: a blocking-severity deterministic verifier already failed; judge not invoked",
            }
            continue
        results[name] = _verify_judge(
            artifact, spec, columns=reproduction_columns, metric=judge_metric,
            definition_content=judge_definition_content, ledger=ledger, ledger_options=ledger_options,
        )
    return results, current_sha


def _resolve_severities(
    verifier_severity: Optional[Dict[str, str]], judge_verifiers: Optional[List[Dict[str, Any]]],
) -> Dict[str, str]:
    """{verifier_name: 'blocking' | 'warning'} for every built-in + judge verifier. Same mechanism
    Dagster's own AssetCheckSpec(blocking=...) already gives asset checks -- this just lets a
    deployer pick which verifiers use it, per verifier, instead of inventing a parallel concept.
    Every built-in verifier defaults to 'blocking' (today's only behavior) unless overridden by
    `verifier_severity`; a judge verifier's own `severity` field is its default source."""
    severities: Dict[str, str] = {n: "blocking" for n in _BUILT_IN_VERIFIER_NAMES}
    for name, sev in (verifier_severity or {}).items():
        if sev not in ("blocking", "warning"):
            raise ValueError(f"verifier_severity[{name!r}] must be 'blocking' or 'warning', got {sev!r}")
        severities[name] = sev
    for spec in (judge_verifiers or []):
        sev = spec.get("severity", "blocking")
        if sev not in ("blocking", "warning"):
            raise ValueError(f"judge verifier {spec['name']!r} severity must be 'blocking' or 'warning', got {sev!r}")
        severities[spec["name"]] = sev
    return severities


def _compute_flavor(verdicts: Dict[str, Dict[str, Any]], severities: Dict[str, str]) -> str:
    """3-way outcome, built on the SAME blocking/non-blocking split Dagster's own asset checks
    already give: 'failure' if any BLOCKING-severity verifier failed; 'warning' if nothing blocking
    failed but at least one warning-severity verifier did; 'success' otherwise (zero failures at
    all). With no severity ever configured (every verifier defaults to 'blocking'), this collapses
    to exactly today's binary accept/reject -- 'warning' can never fire."""
    failed = [n for n, v in verdicts.items() if not v["passed"]]
    if not failed:
        return "success"
    if any(severities.get(n, "blocking") == "blocking" for n in failed):
        return "failure"
    return "warning"


def _is_honest_unverified(artifact: Dict[str, Any]) -> bool:
    """Item 15's `allow_unverified_when_honest` escape hatch only ever applies to THIS shape: the
    artifact declares it could not verify (`no_definition_reason` set) AND states no number at all
    (`numbers_cited` empty). An artifact that stated ANY number is always held to full verification,
    honest reason or not -- the gate still fails it exactly as before."""
    return bool(artifact.get("no_definition_reason")) and not (artifact.get("numbers_cited") or [])


_FLAVOR_ICONS = {"success": "✅", "warning": "⚠️", "failure": "❌"}


def _render_markdown(artifact: Dict[str, Any], verdicts: Dict[str, Dict[str, Any]], flavor: str) -> str:
    lines = [
        f"## Answer artifact: {artifact.get('question', '')}",
        f"**Outcome:** {_FLAVOR_ICONS.get(flavor, '?')} {flavor}",
        f"**Answer:** {artifact.get('answer', '')}",
        f"**Metric:** {artifact.get('metric') or 'none'}  ·  **Definition:** {artifact.get('definition_from') or 'none'}"
        f"  ·  **Context commit:** {artifact.get('context_commit') or '?'}",
        f"**Numbers cited:** {artifact.get('numbers_cited') or []}",
        "",
        "### Verifiers",
    ]
    for name, v in verdicts.items():
        icon = "✅" if v["passed"] else "❌"
        lines.append(f"- {icon} **{name}**: {v['detail']}")
    return "\n".join(lines)


# ── "question" field: a mixed-chatter-and-data-question hint (separate ask, see module docstring
# section below `build_mcp_server`) ─────────────────────────────────────────────────────────────
_QUESTION_STARTERS = (
    "what", "when", "where", "why", "how", "who", "which", "show", "list", "compare", "calculate",
    "give", "is", "are", "can", "could", "does", "do", "did", "should", "will",
)


def _mixed_question_hint(question: Optional[str]) -> Optional[str]:
    """Best-effort, NON-blocking heuristic: the primary fix for 'question should be only the data
    part of a mixed utterance' is the submit_artifact tool description instructing the calling
    agent to extract just the data-relevant question (see `build_mcp_server` below); this is only
    a soft nudge on top of that, never a verifier -- it never affects `accepted`/`flavor`/checks,
    it only appends an advisory note to `feedback` when `question` looks like it starts with
    conversational chatter ('thanks, and what was...') rather than the data question itself.
    Deliberately conservative: only fires when the text does NOT already start with an
    interrogative/task word AND it finds a later ' and <question-starter> ' clause -- a clear
    sign of exactly the mixed-utterance shape described, not a general grammar check."""
    q = (question or "").strip()
    if not q:
        return None
    first_word = q.split(None, 1)[0].strip(",.!?").lower()
    if first_word in _QUESTION_STARTERS:
        return None
    lowered = q.lower()
    for starter in _QUESTION_STARTERS:
        if f" and {starter} " in lowered or f", and {starter} " in lowered:
            return (
                "note: 'question' looks like it may include non-data chatter before the actual "
                "question -- consider resubmitting with just the data-relevant question (e.g. "
                f"starting at '...{starter} ...')."
            )
    return None


# ── submit_artifact tool: the ONE tool an agent calls to submit an artifact ──────────────────────
class CheckpointTools:
    """`call("submit_artifact", args, run_id=...)` is the one safe entry point. `run_id` must come
    from the MCP server's own `ctx`-derived out-of-band request `_meta` (see `build_mcp_server`
    below) -- never a model-supplied argument, which a prompt could spoof."""

    def __init__(
        self, *, ledger: str, ledger_options: Optional[Dict[str, Any]] = None,
        metric_definitions: Optional[Dict[str, str]] = None,
        metric_definitions_source: Optional[Dict[str, Any]] = None,
        reproduction_source: Optional[Dict[str, Any]] = None,
        context_sha_source: Optional[Dict[str, Any]] = None, judge_verifiers: Optional[List[Dict[str, Any]]] = None,
        verifier_severity: Optional[Dict[str, str]] = None, judge_enabled: bool = True,
    ):
        self.ledger_url = ledger
        self.ledger_options = ledger_options or {}
        self.metric_definitions = metric_definitions or {}
        self.metric_definitions_source = metric_definitions_source
        self.reproduction_source = reproduction_source
        self.context_sha_source = context_sha_source
        self.judge_verifiers = judge_verifiers or []
        self.verifier_severity = verifier_severity or {}
        self.judge_enabled = judge_enabled

    def _store(self):
        return _open_ledger(self.ledger_url, self.ledger_options)

    def verify(self, artifact: Dict[str, Any]) -> Tuple[Dict[str, Dict[str, Any]], Optional[str]]:
        return _verify_all(
            artifact, metric_definitions=self.metric_definitions,
            metric_definitions_source=self.metric_definitions_source,
            reproduction_source=self.reproduction_source,
            context_sha_source=self.context_sha_source, judge_verifiers=self.judge_verifiers,
            verifier_severity=self.verifier_severity, judge_enabled=self.judge_enabled,
            ledger=self.ledger_url, ledger_options=self.ledger_options,
        )

    def submit_artifact(
        self, *, question: str, answer: str, metric: Optional[str] = None, definition_from: Optional[str] = None,
        numbers_cited: Optional[List[Any]] = None, context_commit: Optional[str] = None,
        group_by_filters: Optional[Dict[str, Any]] = None, no_definition_reason: Optional[str] = None,
        run_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """`question` must be ONLY the data-relevant question being answered -- e.g. if the
        calling agent's turn mixed conversational chatter with the question ('thanks, and what
        was Q3 revenue by region?'), submit just 'what was Q3 revenue by region?', not the whole
        mixed utterance. See `build_mcp_server`'s `submit_artifact` tool docstring, which is what
        the calling agent actually reads."""
        if not run_id:
            return {"error": "submit_artifact requires a run_id from the calling run's MCP context (dagster_run_id); none was supplied."}
        artifact = {
            "question": question, "answer": answer, "metric": metric, "definition_from": definition_from,
            "numbers_cited": list(numbers_cited or []), "context_commit": context_commit,
            "group_by_filters": group_by_filters, "no_definition_reason": no_definition_reason,
        }
        verdicts, _ = self.verify(artifact)
        severities = _resolve_severities(self.verifier_severity, self.judge_verifiers)
        flavor = _compute_flavor(verdicts, severities)
        accepted = flavor != "failure"
        entry = self._store().submit(artifact, run_id, verdicts, flavor)
        if accepted:
            feedback = "Accepted."
        else:
            # Each failing check's own `detail` tells the calling agent WHAT to fix (e.g.
            # "numbers_reproduce: expected 25050.5, got 25000.0"), not just which checks failed.
            failed_details = [
                f"{n}: {v.get('detail') or 'failed'}" for n, v in verdicts.items() if not v["passed"]
            ]
            feedback = "Rejected: " + ("; ".join(failed_details) if failed_details else "a blocking verifier failed")
        question_hint = _mixed_question_hint(question)
        if question_hint:
            feedback = f"{feedback} ({question_hint})"
        return {
            "accepted": accepted, "flavor": flavor, "artifact_id": entry["artifact_id"], "attempt": entry["attempt"],
            "checks": {n: v["passed"] for n, v in verdicts.items()}, "feedback": feedback,
        }

    def call(self, tool: str, args: Dict[str, Any], *, run_id: Optional[str] = None) -> Dict[str, Any]:
        if tool != "submit_artifact":
            return {"error": f"unknown tool {tool!r}; available: ['submit_artifact']"}
        try:
            return self.submit_artifact(**args, run_id=run_id)
        except TypeError as e:
            return {"error": f"bad arguments for submit_artifact: {e}"}
        except Exception as e:  # noqa: BLE001 -- surface as data, the agent loop must not crash
            return {"error": f"submit_artifact failed: {type(e).__name__}: {e}"}


def _this_module_name() -> str:
    """The real importable dotted path for `python -m <this>` -- same mechanism
    `github_pr_tools`/`agentic_pipeline_authoring_tools` each carry (duplicated here, not imported,
    per this repo's self-contained-component convention)."""
    if __spec__ is not None:
        return __spec__.name
    raise RuntimeError(
        "checkpoint's mcp_server_resource_key path must be run as `python -m <dotted.path.to.this.module>`, "
        "not `python component.py` directly."
    )


class _McpServerShapeResource(dg.ConfigurableResource):
    """Minimal MCPServerResource-shaped resource (name/type/command/url/env/headers/headers_env) --
    inlined here rather than imported from resources/mcp_server_resource (confirmed not importable
    across components). Same copy `github_pr_tools` carries."""

    name: str
    type: Literal["http", "sse", "stdio"] = "stdio"
    command: Optional[List[str]] = None
    url: Optional[str] = None
    env: Optional[Dict[str, str]] = None
    headers: Optional[Dict[str, str]] = None
    headers_env: Optional[Dict[str, str]] = None


def build_mcp_server(tools: CheckpointTools):
    """MCP server (official `mcp` package) exposing exactly one tool: `submit_artifact`. Works on
    mcp 1.x and 2.x (see github_pr_tools for the exact same renamed-class compatibility shim)."""
    try:  # mcp 2.x renamed FastMCP -> MCPServer
        from mcp.server.mcpserver import MCPServer as _Server, Context as _Context
    except ImportError:  # mcp 1.x
        from mcp.server.fastmcp import FastMCP as _Server, Context as _Context
    try:
        from mcp.server.mcpserver.exceptions import ToolError as _SdkToolError  # mcp 2.x
    except ImportError:
        from mcp.server.fastmcp.exceptions import ToolError as _SdkToolError  # mcp 1.x

    mcp = _Server("checkpoint")

    def _run_id_from(ctx) -> Optional[str]:
        """ctx (MCP's Context, type-annotated so the framework injects it -- never a tool argument
        a prompt supplies) carries this call's out-of-band request _meta; `dagster_run_id` is what
        the calling agent's own run_id threading puts there."""
        if ctx is None:
            return None
        meta = getattr(getattr(ctx, "request_context", None), "meta", None)
        return meta.get("dagster_run_id") if isinstance(meta, dict) else getattr(meta, "dagster_run_id", None)

    @mcp.tool()
    def submit_artifact(
        question: str, answer: str, metric: str = None, definition_from: str = None,
        numbers_cited: list = None, context_commit: str = None, group_by_filters: dict = None,
        no_definition_reason: str = None, ctx: _Context = None,
    ) -> dict:
        """Submit an answer artifact for verification. Accepted only once every configured verifier
        passes (uses_a_defined_metric, definition_file_matches, numbers_reproduce,
        answer_states_the_numbers, context_is_current, plus any configured judge verifiers).

        IMPORTANT -- `question`: if your turn mixed conversational chatter with the actual data
        question (e.g. "thanks, and what was Q3 revenue by region?"), set `question` to ONLY the
        data-relevant part ("what was Q3 revenue by region?"), never the whole mixed utterance.

        IMPORTANT -- `answer`: any configured judge verifier reads `answer` as the thing being
        judged against its criterion -- it needs a full sentence that NAMES the metric and where
        the number came from, not a bare number. BAD: answer="25050.5". GOOD: answer="Weekly
        active users for the week of 2024-01-01 was 25,050.5, from the wau metric." A bare number
        with no metric/source named routinely fails a judge verifier even when every deterministic
        check (numbers_reproduce, etc.) passes on the number itself."""
        result = tools.call(
            "submit_artifact",
            {
                "question": question, "answer": answer, "metric": metric, "definition_from": definition_from,
                "numbers_cited": numbers_cited, "context_commit": context_commit,
                "group_by_filters": group_by_filters, "no_definition_reason": no_definition_reason,
            },
            run_id=_run_id_from(ctx),
        )
        if isinstance(result, dict) and "error" in result:
            raise _SdkToolError(result["error"])
        return result

    return mcp


def main(argv: Optional[List[str]] = None) -> None:
    """Env: CHECKPOINT_LEDGER (required, or CHECKPOINT_LEDGER_ENV_VAR: the name of an env var holding it), CHECKPOINT_LEDGER_OPTIONS / CHECKPOINT_METRIC_DEFINITIONS /
    CHECKPOINT_METRIC_DEFINITIONS_SOURCE / CHECKPOINT_REPRODUCTION_SOURCE / CHECKPOINT_CONTEXT_SHA_SOURCE /
    CHECKPOINT_JUDGE_VERIFIERS / CHECKPOINT_VERIFIER_SEVERITY (each a JSON-encoded blob) /
    CHECKPOINT_JUDGE_ENABLED (item 6 off-switch: 'false'/'off'/'0'/'no' disables judge_verifiers
    entirely; unset or anything else leaves them enabled -- deterministic verifiers always run
    regardless)."""
    import logging
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(message)s")  # stdout is the MCP channel
    ledger = os.environ.get("CHECKPOINT_LEDGER")
    if not ledger and os.environ.get("CHECKPOINT_LEDGER_ENV_VAR"):
        ledger = os.environ.get(os.environ["CHECKPOINT_LEDGER_ENV_VAR"])
    if not ledger:
        raise RuntimeError("CHECKPOINT_LEDGER (or CHECKPOINT_LEDGER_ENV_VAR naming a set env var) must be set.")

    def _json_env(name: str):
        raw = os.environ.get(name)
        return json.loads(raw) if raw else None

    tools = CheckpointTools(
        ledger=ledger, ledger_options=_json_env("CHECKPOINT_LEDGER_OPTIONS"),
        metric_definitions=_json_env("CHECKPOINT_METRIC_DEFINITIONS"),
        metric_definitions_source=_json_env("CHECKPOINT_METRIC_DEFINITIONS_SOURCE"),
        reproduction_source=_json_env("CHECKPOINT_REPRODUCTION_SOURCE"),
        context_sha_source=_json_env("CHECKPOINT_CONTEXT_SHA_SOURCE"),
        judge_verifiers=_json_env("CHECKPOINT_JUDGE_VERIFIERS"),
        verifier_severity=_json_env("CHECKPOINT_VERIFIER_SEVERITY"),
        judge_enabled=_effective_judge_enabled(True),
    )
    build_mcp_server(tools).run(transport="stdio")


if __name__ == "__main__":
    main()


# ── Dagster component: artifact asset + accepted asset + sensor + blocking gate check ───────────
class JudgeVerifierSpec(dg.Model, dg.Resolvable):
    """One pluggable LLM-judge verifier: a free-text criterion scored by any litellm-supported
    model -- the genuinely new verifier type this component adds beyond the hand-rolled reference's
    five deterministic ones."""

    model_config = ConfigDict(populate_by_name=True)

    name: str = Field(description="Verifier name -- becomes its own AssetCheckSpec and a line in the artifact markdown. Must not collide with a built-in verifier name.")
    criterion: str = Field(description="Free-text criterion the judge model scores the answer against, e.g. 'the answer directly addresses the question asked and draws no unsupported conclusions'.")
    minimum_score: float = Field(default=0.7, description="Minimum score (0.0-1.0) for this verifier to pass.")
    # Declared as `model` directly (not `model_id` + alias="model"): Dagster's derived form schema
    # builds ui:order from raw field names but keys properties by alias, so the alias form broke the
    # native add-component form ("uiSchema order list does not contain property 'model'").
    model: str = Field(default="gpt-5.4-mini", description="litellm model string (e.g. gpt-4o, claude-haiku-4-5-20251001).")
    api_key_env_var: Optional[str] = Field(default=None, description="Env var holding the provider API key.", json_schema_extra={"ui:widget": "env_var"})
    prompt_version: Optional[str] = Field(default=None, description="Human-readable version label for this judge's criterion/prompt (e.g. 'v2'). Surfaced as llm/prompt_version on this verifier's check-result metadata, next to llm/model, llm/input_tokens, llm/output_tokens, llm/cost_usd, llm/calls_made and llm/cache_hits.")
    severity: Literal["blocking", "warning"] = Field(
        default="blocking",
        description=(
            "'blocking' (default): this verifier's own AssetCheckSpec has blocking=True, same as "
            "every built-in verifier -- a failure here fails the whole submission (flavor='failure') "
            "and halts the accepted asset. 'warning': blocking=False -- a failure here never "
            "rejects the submission by itself (flavor='warning' instead of 'failure', as long as "
            "every blocking verifier passed); it still runs, still reports its own pass/fail, it "
            "just doesn't gate anything. A judge's score is inherently softer/more subjective than "
            "the 5 deterministic checks -- this is the natural one to mark 'warning'."
        ),
    )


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


class CheckpointComponent(dg.Component, dg.Model, dg.Resolvable):
    """The answer-artifact / checkpoint gate for a data-answering agent. See module docstring for
    the full design (store shape, verifiers, three-part asset structure, blocking gate).

    Example:
        ```yaml
        type: dagster_community_components.CheckpointComponent
        attributes:
          asset_name: metric_answer
          upstream_asset_key: context_analyst_corpus
          gated_asset_keys: [context_analyst_agent, slack_router_agent]
          gate_mode_overrides:
            slack_router_agent: always_require_artifact
          gated_tool_patterns: [run_query, run_metric]
          ledger: s3://my-bucket/checkpoints
          metric_definitions:
            weekly_active_users: metrics/wau.sql
          context_sha_source:
            kind: command
            command: ["git", "rev-parse", "HEAD"]
            cwd: /opt/dagster/context
          mcp_server_resource_key: checkpoint_tools
        ```
    """

    asset_name: str = Field(description="Base name; produces '{asset_name}_artifact' and '{asset_name}_accepted' assets sharing one DynamicPartitionsDefinition, plus a sensor and a blocking check on every gated asset in gated_asset_keys.")
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description=(
            "The corpus/upstream asset(s) this answer is gated on -- lineage-only dep(s) of the artifact "
            "asset. A string, or a list of strings (each becomes its own dep). Slash notation for "
            "multi-part keys. Merged with upstream_asset_keys; at least one key is required across the two."
        ),
    )
    upstream_asset_keys: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Plural spelling of upstream_asset_key: a list of upstream asset keys, each a lineage-only dep of the artifact asset. Merged with upstream_asset_key (duplicates dropped).",
    )
    gated_asset_key: Optional[str] = Field(
        default=None,
        description="Deprecated singular alias for one entry in gated_asset_keys -- still accepted, merged in automatically; prefer gated_asset_keys for new configs.",
    )
    gated_asset_keys: List[str] = Field(
        default_factory=list,
        description=(
            "The agent asset(s) the blocking checkpoint-gate check attaches to -- one shared "
            "ledger/metric registry gates every asset listed here (e.g. two front ends to the same "
            "answering agent, such as an analyst UI and a Slack router, no longer need two separate "
            "CheckpointComponent instances). The legacy singular `gated_asset_key: <str>` spelling is "
            "still accepted and merged in. See gate_mode_overrides for how each asset is actually "
            "checked."
        ),
    )
    gate_mode_overrides: Optional[Dict[str, Literal["tool_calls", "always_require_artifact"]]] = Field(
        default=None,
        description=(
            "{gated asset key: mode}, overriding the default 'tool_calls' mode for that one asset. "
            "'tool_calls' (default for every asset not listed here): the gate only requires an "
            "accepted artifact if that asset's LATEST materialization's 'tool_calls' metadata "
            "(litellm_agent's exact shape) contains a call matching gated_tool_patterns -- today's "
            "original behavior. 'always_require_artifact': the gate ALWAYS requires an accepted "
            "artifact for that asset's latest materialization's run, with no tool_calls inspection at "
            "all -- for a gated asset (e.g. a pipeline step's asset) that has no 'tool_calls' "
            "metadata to inspect in the first place."
        ),
    )
    gated_tool_patterns: List[str] = Field(
        default_factory=lambda: ["run_query", "run_metric"],
        description="'tool_calls'-mode gated assets only. Substrings matched via str.endswith(...) against each tool_calls entry's namespaced 'tool' value (e.g. 'context_analyst_sql_tools__run_query' matches 'run_query'). A match means this run needed an artifact.",
    )
    allow_unverified_when_honest: bool = Field(
        default=False,
        description=(
            "Default False (back-compat): an artifact that failed verification always fails the "
            "gate, period. True: the gate also passes a run whose LATEST artifact honestly reports "
            "it could not verify -- `no_definition_reason` is set AND `numbers_cited` is empty -- "
            "even if that artifact's own verdict is otherwise 'failure' (e.g. missing "
            "context_commit). An artifact that states ANY number is never covered by this escape "
            "hatch and is still held to full verification; this only ever lets an honest "
            "'I could not verify this' reply through, never an unverified NUMBER."
        ),
    )

    ledger_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the database connection to use, set up once in this project. The ledger is kept there, instead of in ledger or ledger_url_env_var.")
    ledger: Optional[str] = Field(default=None, description="Where the artifact ledger lives: an fsspec URL for the ledger root (e.g. 's3://bucket/prefix', or a local path), or a SQLAlchemy database URL (postgresql://..., sqlite:///...) for a SQL ledger (tables created on first use). Required unless ledger_url_env_var is set.")
    ledger_url_env_var: Optional[str] = Field(default=None, description="Name of an env var holding the ledger location (same forms as `ledger`), read at run time: the way to point the ledger at a database (e.g. a Postgres URL with a password) without putting the URL in YAML. Used when `ledger` is unset. The MCP server resource reads the same env var.", json_schema_extra={"ui:widget": "env_var"})
    ledger_options: Optional[Dict[str, Any]] = Field(default=None, description="Extra fsspec storage_options (endpoint_url, key/secret, nested client_kwargs -- e.g. a MinIO-style S3-compatible override). A bare region_name is mapped into client_kwargs.region_name automatically (s3fs itself ignores a top-level region_name). For a SQL ledger: table_prefix (default 'checkpoint'), schema, engine_kwargs.")

    metric_definitions: Optional[Dict[str, str]] = Field(default=None, description="metric name -> the definition_from value an artifact citing that metric must match. Unset: definition_file_matches only checks that definition_from was supplied. Merged with metric_definitions_source (below) when both are set -- THIS static map wins for a metric both define, so it works as an override; the context-repo-derived entry only fills in metrics this map doesn't cover.")
    metric_definitions_source: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Derive metric_definitions straight from the context repo instead of (or alongside) a "
            "static map -- so a new metric added upstream doesn't also need a separate change here. "
            "{context_repo ('owner/name'), context_ref? (default main), context_path? (default "
            "'context'), context_github_token_env_var?} to read a GitHub repo's metrics/*.yaml files, "
            "OR {context_local_dir} for a local dev-mode directory ALREADY at the context root -- "
            "containing metrics/*.yaml directly, context_path is not applied here, same as "
            "context_sql_tool_server's own context_local_dir semantics. Re-fetched fresh on EVERY verify (same "
            "live-not-snapshot philosophy as context_sha_source) -- any fetch/parse failure is "
            "best-effort and falls back to the static metric_definitions map."
        ),
    )
    reproduction_source: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "{kind: sql|context_sql_tool_server, ...}. kind='sql' (default, back-compat -- the "
            "`kind` key can be omitted entirely): {database_url_env_var, sql}. sql's {placeholders} "
            "are filled from the artifact's metric/context_commit/question plus group_by_filters -- "
            "never spliced in as raw text: a placeholder in single quotes ('{metric}') is sent as a "
            "bound parameter, and an unquoted one must be a plain number or identifier or the check "
            "fails. Every numeric cell of the result is compared against numbers_cited (tolerance 0.01). "
            "kind='context_sql_tool_server': {duckdb_path | warehouse (+ that warehouse's own "
            "fields), context_repo|context_local_dir, context_ref?, context_path?, "
            "context_github_token_env_var?, group_by?, filters?, limit?, command? (override), "
            "timeout_seconds? (default 60)} -- spawns the SAME "
            "context_sql_tool_server module as its own standalone stdio MCP server and calls its "
            "real run_metric tool, so the metric's SQL lives in exactly one place (the context "
            "repo) instead of being copied into this YAML and drifting. The metric to run is NOT "
            "set here -- it's taken from the SUBMITTED ARTIFACT's own `metric` field (the whole "
            "point is reproducing whatever the agent actually cited); when the artifact's "
            "`group_by_filters` is a non-empty dict, its entries become run_metric's `filters` "
            "(column=value conditions), overriding any static `filters` set here. When the "
            "artifact carries no metric at all (e.g. it set no_definition_reason instead), this "
            "check is skipped (passes) rather than failing -- there's nothing to reproduce. "
            "Set exactly one backend: duckdb_path, or warehouse (snowflake|bigquery|athena|redshift|"
            "databricks|postgresql|trino|motherduck) plus that warehouse's own fields with the same "
            "names as on context_sql_tool_server (e.g. snowflake_account_env_var, snowflake_database, "
            "postgresql_host_env_var, databricks_http_path) -- the metric's SQL then runs on that "
            "warehouse. sql_resource_key is not supported (same restriction as context_sql_tool_server's "
            "own mcp_server_resource_key -- a standalone subprocess can't resolve a resource). "
            "Unset entirely: numbers_reproduce is skipped (passes)."
        ),
    )
    context_sha_source: Optional[Dict[str, Any]] = Field(
        default=None,
        description="{kind: file|env|command|github, ...}. file: {path (fsspec URL), json_key?}. env: {env_var}. command: {command (list or str), cwd?} -- stdout is the current context sha. github: {repo ('owner/name'), ref? (branch/tag/sha, default HEAD), token_env_var?} -- resolves ref's current commit sha via the GitHub REST API (GET /repos/{repo}/commits/{ref}). Unset: context_is_current is skipped (passes).",
    )
    llm_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. The judges sign in with it instead of with their own api_key_env_var.")
    judge_verifiers: Optional[List[JudgeVerifierSpec]] = Field(default=None, description="Extra pluggable judge verifiers alongside the 5 built-in deterministic ones.")
    judge_enabled: bool = Field(
        default=True,
        description=(
            "Off-switch for ALL judge_verifiers (deterministic verifiers always still run). "
            "false: every judge verifier's own check passes trivially (detail notes it was "
            "disabled) and no litellm call is ever made -- useful for debugging/cost control. "
            "The CHECKPOINT_JUDGE_ENABLED env var ('false'/'off'/'0'/'no' disables) is also "
            "checked at verify-time as an ops-level off switch on top of this field, for quick "
            "disabling without redeploying component config -- judges run only when both allow it "
            "(the env var can't re-enable judges this field turned off). It also reaches the "
            "mcp_server_resource_key submit_artifact server: that server inherits the deployment env, "
            "and this field is only written into its env when false."
        ),
    )
    verifier_severity: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "{built-in verifier name: 'blocking' | 'warning'} -- overrides a built-in verifier's "
            "default severity ('blocking' for all 5 unless listed here; a judge verifier sets its "
            "own `severity` field directly on its own entry in judge_verifiers instead). A "
            "'warning'-severity verifier's own AssetCheckSpec gets blocking=False: it still runs "
            "and reports pass/fail, it just never halts the accepted asset by itself. Every "
            "submission/artifact gets an overall `flavor` ('success' | 'warning' | 'failure'): "
            "'failure' if any blocking verifier failed, 'warning' if only warning-severity "
            "verifiers failed, 'success' otherwise. Leaving this unset (and leaving every judge "
            "verifier's severity at its 'blocking' default) makes flavor exactly today's binary "
            "accept/reject -- 'warning' can never fire."
        ),
    )

    sensor_minimum_interval_seconds: int = Field(default=30, description="Minimum seconds between sensor evaluations.")

    mcp_server_resource_key: Optional[str] = Field(
        default=None,
        description="If set, ALSO registers a stdio MCP-server-shaped resource (python -m this module, with CHECKPOINT_* env vars set from this component's own settings) under this key. Any mcp_servers-aware component (e.g. litellm_agent) can then reference submit_artifact via server_resource_key.",
    )

    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the Dagster catalog. Defaults to ['checkpoint', 'verification'].")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Extra asset tags.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "kinds", "gated_tool_patterns"), tags=("asset_tags",))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        # mode "both": upstream_asset_key / upstream_asset_keys (a str or a list, either spelling)
        # all merge into upstream_asset_keys -- every key becomes a dep of the artifact asset.
        return coerce_upstream_input(data, component=cls.__name__, mode="both", optional=False)

    @model_validator(mode="after")
    def _require_an_upstream_asset(self):
        if not self.upstream_asset_keys:
            raise ValueError("CheckpointComponent: upstream_asset_key (or upstream_asset_keys) needs at least one asset.")
        return self

    @model_validator(mode="before")
    @classmethod
    def _coerce_gated_asset_keys(cls, data):
        """Accepts the legacy singular `gated_asset_key: <str>` spelling and/or the new plural
        `gated_asset_keys: [...]`, merging both into one clean deduplicated list on the plural
        field -- same normalize_upstream_keys helper already used for upstream_asset_key above."""
        if not isinstance(data, dict):
            return data
        if "gated_asset_key" not in data and "gated_asset_keys" not in data:
            return data
        keys = normalize_upstream_keys(data.get("gated_asset_key"), data.get("gated_asset_keys"))
        out = {k: v for k, v in data.items() if k not in ("gated_asset_key", "gated_asset_keys")}
        out["gated_asset_keys"] = keys
        return out

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Checkpoint", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        asset_name = self.asset_name
        if not (self.ledger or self.ledger_url_env_var or self.ledger_resource_key):
            raise ValueError("CheckpointComponent: ledger (or ledger_url_env_var, or ledger_resource_key) is required.")
        if self.mcp_server_resource_key and not (self.ledger or self.ledger_url_env_var):
            raise ValueError(
                "CheckpointComponent: the tool server that mcp_server_resource_key adds runs as a program of its own, which "
                "can't use a connection. Set ledger_url_env_var to the same database as well."
            )
        if not self.gated_asset_keys:
            raise ValueError("CheckpointComponent: gated_asset_keys (or the legacy gated_asset_key) needs at least one asset.")
        if not self.gated_tool_patterns:
            raise ValueError("CheckpointComponent: gated_tool_patterns needs at least one pattern.")
        gate_mode_overrides = self.gate_mode_overrides or {}
        bad_modes = sorted(set(gate_mode_overrides) - set(self.gated_asset_keys))
        if bad_modes:
            raise ValueError(f"CheckpointComponent: gate_mode_overrides names asset(s) not in gated_asset_keys: {bad_modes}")

        artifact_key = dg.AssetKey.from_user_string(f"{asset_name}_artifact")
        accepted_key = dg.AssetKey.from_user_string(f"{asset_name}_accepted")
        gated_keys = [dg.AssetKey.from_user_string(k) for k in self.gated_asset_keys]
        gated_modes = {k: gate_mode_overrides.get(k, "tool_calls") for k in self.gated_asset_keys}
        upstream_keys = [dg.AssetKey.from_user_string(k) for k in (self.upstream_asset_keys or [])]
        partitions_name = f"{asset_name}_artifacts"
        partitions_def = dg.DynamicPartitionsDefinition(name=partitions_name)

        _ledger_cfg, _ledger_env = self.ledger, self.ledger_url_env_var

        ledger_resource_key, llm_resource_key = self.ledger_resource_key, self.llm_resource_key
        ledger_keys = {ledger_resource_key} if ledger_resource_key else set()
        judge_keys = {llm_resource_key} if llm_resource_key and self.judge_enabled and self.judge_verifiers else set()

        def _ledger_url(context) -> str:
            if ledger_resource_key:
                return _connected_ledger(getattr(context.resources, ledger_resource_key))
            return _resolve_ledger_location(_ledger_cfg, _ledger_env)

        ledger_options = self.ledger_options
        metric_definitions = self.metric_definitions or {}
        metric_definitions_source = self.metric_definitions_source
        reproduction_source = self.reproduction_source
        context_sha_source = self.context_sha_source
        judge_specs = [j.model_dump(by_alias=True) for j in (self.judge_verifiers or [])]
        verifier_severity = self.verifier_severity
        judge_enabled = self.judge_enabled
        gated_tool_patterns = list(self.gated_tool_patterns)
        allow_unverified_when_honest = self.allow_unverified_when_honest
        severities = _resolve_severities(self.verifier_severity, judge_specs)

        def _judges(context) -> List[Dict[str, Any]]:
            if not judge_keys:
                return judge_specs
            return [{**j, "login": _model_login(context, llm_resource_key)} for j in judge_specs]

        verifier_names = list(_BUILT_IN_VERIFIER_NAMES) + [j["name"] for j in judge_specs]

        kinds = self.kinds or ["checkpoint", "verification"]
        tags = dict(self.asset_tags or {})
        for k in kinds:
            tags[f"dagster/kind/{k}"] = ""

        def _tool_requires_artifact(tool_name: str) -> bool:
            return any(str(tool_name).endswith(p) for p in gated_tool_patterns)

        check_specs = [
            dg.AssetCheckSpec(
                name=n, asset=artifact_key, description=f"Checkpoint verifier: {n} (severity: {severities[n]})",
                blocking=(severities[n] == "blocking"),
            )
            for n in verifier_names
        ]

        @dg.asset(
            key=artifact_key, partitions_def=partitions_def, group_name=self.group_name,
            description=self.description or f"Answer artifact for {asset_name} -- re-verified against the live current context on every materialization.",
            owners=self.owners or None, tags=tags, deps=upstream_keys, check_specs=check_specs,
            required_resource_keys={*ledger_keys, *judge_keys},
        )
        def _artifact_asset(context: dg.AssetExecutionContext):
            artifact_id = context.partition_key
            store = _open_ledger(_ledger_url(context), ledger_options)
            entry = store.get(artifact_id)
            artifact = entry["artifact"]
            verdicts, current_sha = _verify_all(
                artifact, metric_definitions=metric_definitions, metric_definitions_source=metric_definitions_source,
                reproduction_source=reproduction_source,
                context_sha_source=context_sha_source,
                judge_verifiers=_judges(context),
                verifier_severity=verifier_severity, judge_enabled=judge_enabled,
                ledger=_ledger_url(context), ledger_options=ledger_options, log=context.log.warning,
            )
            flavor_now = _compute_flavor(verdicts, severities)
            accepted_now = flavor_now != "failure"
            # entry["flavor"] is present for anything submitted through submit_artifact after this
            # feature shipped; an older ledger entry (written before flavor existed) falls back to
            # the all-passed computation flavor itself collapses to when nothing is 'warning'.
            submission_flavor = entry.get("flavor") or (
                "success" if (bool(entry.get("verdict")) and all(v.get("passed") for v in entry["verdict"].values())) else "failure"
            )
            accepted_at_submission = submission_flavor != "failure"
            markdown = _render_markdown(artifact, verdicts, flavor_now)

            md: Dict[str, Any] = {
                "question": dg.MetadataValue.text(artifact.get("question") or ""),
                "artifact": dg.MetadataValue.md(markdown),
                "metric": dg.MetadataValue.text(artifact.get("metric") or ""),
                "definition_from": dg.MetadataValue.text(artifact.get("definition_from") or ""),
                "context_commit_at_submission": dg.MetadataValue.text(artifact.get("context_commit") or ""),
                "context_commit_now": dg.MetadataValue.text(current_sha or ""),
                "numbers_cited": dg.MetadataValue.json(artifact.get("numbers_cited") or []),
                "attempt": dg.MetadataValue.int(entry.get("attempt") or 1),
                "accepted_at_submission": dg.MetadataValue.bool(accepted_at_submission),
                "accepted_now": dg.MetadataValue.bool(accepted_now),
                "agent_run_id": dg.MetadataValue.text(entry.get("run_id") or ""),
                "flavor": dg.MetadataValue.text(flavor_now),
            }
            yield dg.Output(value=entry, metadata=md)
            for name, v in verdicts.items():
                yield dg.AssetCheckResult(
                    check_name=name, passed=v["passed"],
                    severity=dg.AssetCheckSeverity.ERROR if not v["passed"] else dg.AssetCheckSeverity.WARN,
                    description=v["detail"],
                    # judge verifiers: llm/model, llm/prompt_version, llm/input_tokens, llm/output_tokens, llm/cost_usd, ...
                    metadata=llm_usage_metadata_values(v.get("llm")) or None,
                )

        @dg.asset(
            key=accepted_key, partitions_def=partitions_def, group_name=self.group_name,
            description=f"Downstream re-emission of {asset_name}_artifact -- only reached once every blocking verifier on the artifact has passed (Dagster's own blocking-check semantics halt this step otherwise).",
            owners=self.owners or None, tags=tags, deps=[artifact_key],
            required_resource_keys=ledger_keys,
        )
        def _accepted_asset(context: dg.AssetExecutionContext):
            artifact_id = context.partition_key
            store = _open_ledger(_ledger_url(context), ledger_options)
            entry = store.get(artifact_id)
            context.add_output_metadata({
                "artifact_id": dg.MetadataValue.text(artifact_id),
                "agent_run_id": dg.MetadataValue.text(entry.get("run_id") or ""),
            })
            return entry

        @dg.sensor(
            name=f"{asset_name}_checkpoint_sensor",
            minimum_interval_seconds=self.sensor_minimum_interval_seconds,
            default_status=dg.DefaultSensorStatus.RUNNING,
            asset_selection=dg.AssetSelection.assets(artifact_key, accepted_key),
            required_resource_keys=ledger_keys,
        )
        def _checkpoint_sensor(context: dg.SensorEvaluationContext):
            store = _open_ledger(_ledger_url(context), ledger_options)
            all_ids = store.list_ids()
            known = set(context.instance.get_dynamic_partitions(partitions_name))
            new_ids = [i for i in all_ids if i not in known]
            if not new_ids:
                return dg.SensorResult(skip_reason="no new checkpoint artifacts")
            return dg.SensorResult(
                run_requests=[dg.RunRequest(run_key=i, partition_key=i) for i in new_ids],
                dynamic_partitions_requests=[
                    dg.AddDynamicPartitionsRequest(partitions_def_name=partitions_name, partition_keys=new_ids),
                ],
            )

        def _gated_asset_tool_calls(mat) -> List[Dict[str, Any]]:
            """Tool calls recorded on a gated asset's materialization, as [{"tool": name, ...}]: litellm_agent's
            `tool_calls` metadata, plus agentic_pipeline's per-step `<step>__tool_call_trace` (and a bare
            `tool_call_trace`) entries -- each tool call there is {"phase": "tool_call" | "tool_call_error",
            "tool_name": ...}. Without the second source the gate never saw an agentic_pipeline asset's tool
            calls, so it always passed."""
            calls = list(_extract_metadata_value(mat, "tool_calls") or [])
            for key in (mat.metadata or {}) if mat else ():
                if key != "tool_call_trace" and not key.endswith("__tool_call_trace"):
                    continue
                for t in _extract_metadata_value(mat, key) or []:
                    if isinstance(t, dict) and t.get("tool_name") and str(t.get("phase", "tool_call")).startswith("tool_call"):
                        calls.append({"tool": str(t["tool_name"]), "args": t.get("tool_args"), "source": key})
            return calls

        def _extract_metadata_value(mat, key: str):
            if not mat or not mat.metadata or key not in mat.metadata:
                return None
            return getattr(mat.metadata[key], "value", None)

        def _latest_entry_for_run(run_id: str, store):
            """The run's own ledger entries, newest-last by artifact_id -- artifact_id's own
            `{utc timestamp}-{uuid}` prefix sorts chronologically, so a plain string sort finds the
            latest. Item 14: only the LATEST submission for a run matters for the gate's pass/fail
            decision (an agent resubmitting after a rejection supersedes its earlier attempt, it
            never supplements it), so re-verifying every PRIOR attempt too -- the real reported bug,
            a 3-submission run taking 46s in the gate -- was pure wasted judge/reproduction calls on
            entries the gate was never going to use anyway. Returns (artifact_id, entry) or None."""
            candidates = []
            for rid in store.list_ids():
                try:
                    entry = store.get(rid)
                except Exception:  # noqa: BLE001
                    continue
                if entry.get("run_id") == run_id:
                    candidates.append((rid, entry))
            if not candidates:
                return None
            candidates.sort(key=lambda pair: pair[0])
            return candidates[-1]

        def _accepted_artifact_ids_for_run(run_id: str, context) -> Tuple[List[str], bool]:
            """Returns (accepted_artifact_ids, honest_unverified) -- the latter True only when the
            gate passed via `allow_unverified_when_honest`'s honest-but-unverified escape hatch
            (item 15), so the gate's own description can say so plainly instead of claiming full
            verification happened."""
            store = _open_ledger(_ledger_url(context), ledger_options)
            latest = _latest_entry_for_run(run_id, store)
            if latest is None:
                return [], False
            rid, entry = latest
            verdicts, _ = _verify_all(
                entry["artifact"], metric_definitions=metric_definitions, metric_definitions_source=metric_definitions_source,
                reproduction_source=reproduction_source,
                context_sha_source=context_sha_source, judge_verifiers=_judges(context),
                verifier_severity=verifier_severity, judge_enabled=judge_enabled,
                ledger=_ledger_url(context), ledger_options=ledger_options, log=context.log.warning,
            )
            # An artifact counts as accepted for gate purposes the same way it would materialize:
            # flavor != 'failure' -- a warning-severity verifier failing (e.g. the judge) never
            # blocks the gate by itself, only a blocking-severity failure does.
            if _compute_flavor(verdicts, severities) != "failure":
                return [rid], False
            if allow_unverified_when_honest and _is_honest_unverified(entry["artifact"]):
                return [rid], True
            return [], False

        def _make_checkpoint_gate(gated_key: dg.AssetKey, mode: str):
            """One AssetCheckSpec per gated asset -- same shared ledger/metric registry gates every
            asset in gated_asset_keys (new-feedback item 6). 'tool_calls' mode (default) is exactly
            today's original behavior; 'always_require_artifact' mode is for a gated asset (e.g. a
            pipeline step's asset) that has no 'tool_calls' metadata to inspect at all, and so
            always requires an accepted artifact for its latest materialization's run."""

            @dg.asset_check(
                asset=gated_key, name=f"{asset_name}_checkpoint_gate", blocking=True,
                required_resource_keys={*ledger_keys, *judge_keys},
                description=(
                    "Fails unless this run has an accepted checkpoint artifact."
                    if mode == "always_require_artifact"
                    else "Fails unless this run has an accepted checkpoint artifact whenever a gated data tool was used."
                ),
            )
            def _checkpoint_gate(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
                records = context.instance.get_event_records(
                    event_records_filter=dg.EventRecordsFilter(event_type=dg.DagsterEventType.ASSET_MATERIALIZATION, asset_key=gated_key),
                    limit=1, ascending=False,
                )
                if not records:
                    return dg.AssetCheckResult(passed=True, description="no materialization of the gated asset yet")
                rec = records[0]
                run_id = rec.run_id

                if mode == "always_require_artifact":
                    accepted_ids, honest_unverified = _accepted_artifact_ids_for_run(run_id, context)
                    passed = bool(accepted_ids)
                    description = (
                        f"accepted artifact(s) for run {run_id}: {accepted_ids}"
                        + (" (honestly reported unverifiable, no number stated)" if honest_unverified else "")
                        if passed else f"no accepted checkpoint artifact for run {run_id}"
                    )
                    return dg.AssetCheckResult(
                        passed=passed, severity=dg.AssetCheckSeverity.ERROR if not passed else dg.AssetCheckSeverity.WARN,
                        description=description,
                        metadata={"run_id": run_id, "accepted_artifact_ids": dg.MetadataValue.json(accepted_ids)},
                    )

                tool_calls = _gated_asset_tool_calls(rec.asset_materialization)
                matched = [tc for tc in tool_calls if _tool_requires_artifact(tc.get("tool", ""))]
                if not matched:
                    return dg.AssetCheckResult(
                        passed=True, description="no gated tool call in this run; no artifact required",
                        metadata={"run_id": run_id, "gated_calls": 0},
                    )
                accepted_ids, honest_unverified = _accepted_artifact_ids_for_run(run_id, context)
                passed = bool(accepted_ids)
                description = (
                    f"{len(matched)} gated tool call(s) in run {run_id}; "
                    + (
                        f"accepted artifact(s): {accepted_ids}"
                        + (" (honestly reported unverifiable, no number stated)" if honest_unverified else "")
                        if passed else "no accepted checkpoint artifact for this run"
                    )
                )
                return dg.AssetCheckResult(
                    passed=passed, severity=dg.AssetCheckSeverity.ERROR if not passed else dg.AssetCheckSeverity.WARN,
                    description=description,
                    metadata={"run_id": run_id, "gated_calls": len(matched), "accepted_artifact_ids": dg.MetadataValue.json(accepted_ids)},
                )

            return _checkpoint_gate

        checkpoint_gates = [_make_checkpoint_gate(gated_key, gated_modes[asset_str]) for gated_key, asset_str in zip(gated_keys, self.gated_asset_keys)]

        resources: Dict[str, Any] = {}
        if self.mcp_server_resource_key:
            mcp_env = {"CHECKPOINT_LEDGER": _ledger_cfg} if _ledger_cfg else {"CHECKPOINT_LEDGER_ENV_VAR": _ledger_env}
            if ledger_options:
                mcp_env["CHECKPOINT_LEDGER_OPTIONS"] = json.dumps(ledger_options)
            if metric_definitions:
                mcp_env["CHECKPOINT_METRIC_DEFINITIONS"] = json.dumps(metric_definitions)
            if metric_definitions_source:
                mcp_env["CHECKPOINT_METRIC_DEFINITIONS_SOURCE"] = json.dumps(metric_definitions_source)
            if reproduction_source:
                mcp_env["CHECKPOINT_REPRODUCTION_SOURCE"] = json.dumps(reproduction_source)
            if context_sha_source:
                mcp_env["CHECKPOINT_CONTEXT_SHA_SOURCE"] = json.dumps(context_sha_source)
            if judge_specs:
                mcp_env["CHECKPOINT_JUDGE_VERIFIERS"] = json.dumps(judge_specs)
            if self.verifier_severity:
                mcp_env["CHECKPOINT_VERIFIER_SEVERITY"] = json.dumps(self.verifier_severity)
            # Only ever write the OFF value. Writing "true" here (the old behavior) shadowed a
            # deployment-level CHECKPOINT_JUDGE_ENABLED=false in the inherited process env --
            # mcp_servers-aware components let this resource's env override the parent env -- so
            # submit_artifact kept running (and billing) judges the artifact asset reported as
            # disabled. Leaving the key out lets an inherited off switch reach the subprocess.
            if not judge_enabled:
                mcp_env["CHECKPOINT_JUDGE_ENABLED"] = "false"
            resources[self.mcp_server_resource_key] = _McpServerShapeResource(
                name=self.mcp_server_resource_key, type="stdio",
                command=[sys.executable, "-m", _this_module_name()], env=mcp_env,
            )

        return dg.Definitions(
            assets=[_artifact_asset, _accepted_asset], asset_checks=checkpoint_gates,
            sensors=[_checkpoint_sensor], resources=resources or None,
        )
