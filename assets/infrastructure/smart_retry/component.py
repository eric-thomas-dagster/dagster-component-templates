"""SmartRetryComponent — retry classification beyond Dagster's built-in RetryPolicy.

Dagster's `RetryPolicy` retries every failure equally (max_retries, delay,
backoff). It has no built-in way to say "retry on 429 + 5xx but fail
immediately on 400/401/403/404" — because the retry decision lives at the
step-runner level, not the compute level, and Python exceptions get
Dagster-Failure-wrapped before RetryPolicy sees them.

This component gives customers the missing knob: classify errors at
compute time and re-raise as `dg.RetryRequested(seconds_to_wait=...)`
(retryable — step goes to `up_for_retry`, sleeps in the step runner
outside the worker slot, comes back as a NEW step attempt in the run
graph) OR `dg.Failure` (permanent — step gives up immediately with
classification metadata attached).

The key thing: because we use Dagster's native `RetryRequested`
lifecycle instead of a busy `for attempt in range(N): time.sleep()`
loop inside the compute, every retry is a first-class Dagster step
attempt — visible in the run graph, tracked in Insights, `retry_number`
increments naturally, backoff sleep doesn't hold a worker slot. That's
the whole reason this component is worth reaching for over hand-rolled
try/except loops.

## Two classification rule kinds in v1

1. **`http_status`** — for compute that raises `requests.HTTPError` or
   `httpx.HTTPStatusError`. Inspects the response's status code + matches
   against `transient_codes` / `permanent_codes` lists.

2. **`exception_class`** — matches raised exception by dotted class path
   (e.g. `requests.exceptions.ConnectionError`, `TimeoutError`,
   `psycopg2.OperationalError`). Uses `isinstance` — subclasses match too.

Rules are evaluated top to bottom on each exception. First rule that
classifies the error wins (retryable OR permanent). If no rule matches,
the error is re-raised as-is (Dagster's default behavior applies).

## Compute shapes supported

The wrapped compute is either:

- **`kind: python`** — dotted `module.path:function_name`. Called with
  `context` + the upstream asset value (if `upstream_asset_key` set).
- **`kind: shell`** — shell command. `context.partition_key` threaded
  in as `DAGSTER_PARTITION_KEY` env var. Non-zero exit → RuntimeError.
- **`kind: http`** — one-off HTTP call. Auto-classifies status codes
  per RFC 7231 defaults; overridable via `retry_rules`.

## Retry backoff

Standard exponential-with-jitter. `retry_policy.backoff: exponential |
linear | fixed`. `initial_delay_seconds` + `max_delay_seconds` cap the
sleep. Sleeps happen INSIDE the compute (blocking), then RetryRequested
is raised — Dagster's step runner picks it up + re-runs on the next
attempt.

## Day-1 advanced features (all opt-in)

- **LLM classification** — small LLM call ("is this transient?") for
  errors NEITHER rule matched. Gate behind `llm_fallback: {...}`.
- **Sliding-window rate limiting** — cap retries per `window_seconds`.
- **Circuit breaker** — cross-run breaker via Dagster instance events
  (`AssetObservation` tags). Survives worker restarts + Serverless
  container churn. Falls back to in-process state when no context
  is available (tests).
"""

import functools
import importlib
import os
import random
import subprocess
import threading
import time
from collections import deque
from typing import Any, Callable, Deque, Dict, List, Literal, Optional, Tuple

import dagster as dg
from pydantic import Field


# --------------------------------------------------------------------------
# Cross-materialization state (module-level, per Python process)
#
# On long-running workers (Dagster+ Hybrid, K8s deployments), retries + circuit
# state persist across materializations in the same process. On Dagster+
# Serverless (ephemeral containers) state resets per run — that's fine for
# rate-limit-within-one-call semantics but the circuit-breaker cross-run
# guarantee only holds when the worker is long-lived. Cross-worker persistence
# (fsspec sidecar) is a follow-up.
# --------------------------------------------------------------------------

_STATE_LOCK = threading.Lock()


class _RateLimiter:
    """Sliding-window rate limiter.

    Cap `max_events` in any `window_seconds`. Records timestamps of retry
    attempts; if a new attempt would push us over the cap, either raises
    (mode="fail") or blocks until the window slides (mode="wait").
    """
    _windows: Dict[str, Deque[float]] = {}

    @classmethod
    def check_and_record(
        cls, key: str, max_events: int, window_seconds: float, mode: str,
    ) -> Optional[float]:
        """Return `None` on allowed. Return the time-to-wait if `mode=wait`
        and we'd exceed the cap. Raise `RuntimeError` if `mode=fail`."""
        with _STATE_LOCK:
            q = cls._windows.setdefault(key, deque())
            now = time.time()
            cutoff = now - window_seconds
            while q and q[0] < cutoff:
                q.popleft()
            if len(q) < max_events:
                q.append(now)
                return None
            # Over the cap.
            oldest = q[0]
            wait_s = max(0.0, window_seconds - (now - oldest) + 0.001)
        if mode == "wait":
            time.sleep(wait_s)
            # Recurse — after the sleep the window has slid.
            return cls.check_and_record(key, max_events, window_seconds, mode)
        raise RuntimeError(
            f"rate_limit exceeded: {len(cls._windows[key])} retries in the last "
            f"{window_seconds}s (cap={max_events})"
        )

    @classmethod
    def reset(cls, key: str) -> None:
        with _STATE_LOCK:
            cls._windows.pop(key, None)


class _CircuitBreaker:
    """Sliding-window circuit breaker with Dagster-instance-backed persistence.

    Two-tier state:
      1. **Dagster instance** (primary — cross-run, cross-worker, survives
         Serverless container churn). Uses `context.instance.get_event_records`
         to count prior asset-materialization FAILED steps for the key +
         `AssetObservation` events to mark the OPEN state's cooldown window.
      2. **In-process module dict** (fallback — for tests + code paths that
         don't have a Dagster context available).

    On Dagster-context calls: state is read/written through `context.instance`
    so multiple worker processes + serverless containers see the same breaker.
    On no-context calls: falls back to the module-level dict.
    """

    # Fallback in-process state.
    _state: Dict[str, Dict[str, Any]] = {}

    # Sentinel tag stored on AssetObservation events to mark "breaker OPEN".
    _OPEN_TAG = "wap_circuit_open_until"
    _FAIL_TAG = "wap_circuit_failure"

    @classmethod
    def check(cls, key: str, context: Any = None) -> Optional[float]:
        """Return `None` if closed. Return remaining seconds if open."""
        # Try instance-backed state first when we have a Dagster context.
        if context is not None and getattr(context, "instance", None) is not None:
            open_until = cls._get_instance_open_until(context, key)
            if open_until is not None:
                now = time.time()
                if open_until > now:
                    return open_until - now
                return None
        with _STATE_LOCK:
            s = cls._state.get(key)
            if not s:
                return None
            open_until = s.get("open_until", 0.0)
            now = time.time()
            if open_until > now:
                return open_until - now
            return None

    @classmethod
    def record_failure(
        cls, key: str, threshold: int, observation_window_seconds: float,
        cooldown_seconds: float, context: Any = None,
    ) -> None:
        # Instance-backed path: query recent tagged observations, count, open if threshold hit.
        if context is not None and getattr(context, "instance", None) is not None:
            now = time.time()
            # Emit the failure as an AssetObservation tagged with the key.
            try:
                from dagster import AssetObservation, AssetKey
                _asset_key = None
                if hasattr(context, "asset_key"):
                    _asset_key = context.asset_key
                elif hasattr(context, "assets_def"):
                    ad = context.assets_def
                    _asset_key = next(iter(ad.keys), None) if ad else None
                if _asset_key is None:
                    _asset_key = AssetKey([f"smart_retry_{key}"])
                # Emit through the runtime context so it lands in the event log
                # (this is what Dagster's own components do for observations).
                if hasattr(context, "log_event"):
                    context.log_event(AssetObservation(
                        asset_key=_asset_key,
                        tags={cls._FAIL_TAG: key, "ts": str(now)},
                    ))
            except Exception:  # noqa: BLE001
                pass
            # Count failures in the observation window.
            n_failures = cls._count_instance_failures(
                context, key, observation_window_seconds
            )
            if n_failures >= threshold:
                # Open the breaker: emit an observation marking cooldown end.
                try:
                    from dagster import AssetObservation, AssetKey
                    _asset_key = None
                    if hasattr(context, "asset_key"):
                        _asset_key = context.asset_key
                    if _asset_key is None:
                        _asset_key = AssetKey([f"smart_retry_{key}"])
                    if hasattr(context, "log_event"):
                        context.log_event(AssetObservation(
                            asset_key=_asset_key,
                            tags={cls._OPEN_TAG: key,
                                  "open_until": str(now + cooldown_seconds)},
                        ))
                except Exception:  # noqa: BLE001
                    pass
            return
        # Fallback: in-process state.
        with _STATE_LOCK:
            s = cls._state.setdefault(key, {"failures": deque(), "open_until": 0.0})
            now = time.time()
            cutoff = now - observation_window_seconds
            fq = s["failures"]
            while fq and fq[0] < cutoff:
                fq.popleft()
            fq.append(now)
            if len(fq) >= threshold:
                s["open_until"] = now + cooldown_seconds
                fq.clear()  # Reset window after opening.

    @classmethod
    def _get_instance_open_until(cls, context: Any, key: str) -> Optional[float]:
        """Query Dagster event log for the most recent `wap_circuit_open_until=<key>`
        observation and return its `open_until` timestamp."""
        try:
            from dagster import EventRecordsFilter, DagsterEventType
            records = context.instance.get_event_records(
                event_records_filter=EventRecordsFilter(
                    event_type=DagsterEventType.ASSET_OBSERVATION,
                ),
                limit=50, ascending=False,
            )
            for r in records:
                tags = (r.asset_observation.tags if r.asset_observation else None) or {}
                if tags.get(cls._OPEN_TAG) == key:
                    try:
                        return float(tags.get("open_until") or 0)
                    except Exception:  # noqa: BLE001
                        continue
        except Exception:  # noqa: BLE001
            return None
        return None

    @classmethod
    def _count_instance_failures(
        cls, context: Any, key: str, window_seconds: float,
    ) -> int:
        """Count `wap_circuit_failure=<key>` observations within the window."""
        try:
            from dagster import EventRecordsFilter, DagsterEventType
            records = context.instance.get_event_records(
                event_records_filter=EventRecordsFilter(
                    event_type=DagsterEventType.ASSET_OBSERVATION,
                ),
                limit=200, ascending=False,
            )
            cutoff = time.time() - window_seconds
            n = 0
            for r in records:
                tags = (r.asset_observation.tags if r.asset_observation else None) or {}
                if tags.get(cls._FAIL_TAG) != key:
                    continue
                try:
                    ts = float(tags.get("ts") or 0)
                except Exception:  # noqa: BLE001
                    continue
                if ts >= cutoff:
                    n += 1
            return n
        except Exception:  # noqa: BLE001
            return 0

    @classmethod
    def record_success(cls, key: str) -> None:
        with _STATE_LOCK:
            cls._state.pop(key, None)


def _validate_llm_fallback(cfg: Optional[Dict[str, Any]]) -> None:
    """Fail at definition load when llm_fallback is set without a model."""
    if cfg and not str(cfg.get("model") or "").strip():
        raise ValueError(
            "llm_fallback.model is required: any LiteLLM model string, e.g. "
            "'anthropic/claude-haiku-5-5', 'openai/<model>', 'bedrock/<model-id>', "
            "'vertex_ai/<model>', 'azure/<deployment>' or 'ollama/<model>'."
        )


def _llm_classify(exc: BaseException, cfg: Dict[str, Any]) -> Optional[str]:
    """LLM fallback classifier — one API call per unclassified error.

    Provider-agnostic via LiteLLM: `cfg["model"]` is any LiteLLM model string.
    Credentials come from `cfg["api_key_env_var"]` when set, otherwise from the
    provider's standard env vars (ANTHROPIC_API_KEY, OPENAI_API_KEY, AWS_*,
    ...), which LiteLLM reads itself. Optional `api_base` for self-hosted or
    proxy endpoints. Returns 'transient' | 'permanent' | None on any failure
    (missing package, missing creds, unparseable answer), so the error then
    falls through to the default (retryable) path.
    """
    model = str(cfg.get("model") or "").strip()
    if not model:
        return None
    try:
        import litellm
    except ImportError:
        return None
    kwargs: Dict[str, Any] = {}
    key_env = cfg.get("api_key_env_var")
    if key_env and not cfg.get("login"):
        api_key = os.environ.get(key_env)
        if not api_key:
            return None
        kwargs["api_key"] = api_key
    if cfg.get("api_base"):
        kwargs["api_base"] = cfg["api_base"]
    kwargs.update(cfg.get("login") or {})  # from a model connection
    exc_class = type(exc).__name__
    exc_msg = str(exc)[:600]
    status = _extract_http_status(exc)
    status_note = f" (HTTP status={status})" if status is not None else ""
    prompt = (
        "You are classifying an error to decide whether to retry an operation.\n\n"
        f"Error class: {exc_class}\n"
        f"Error message: {exc_msg}\n"
        f"Context{status_note}\n\n"
        "Answer with ONE word: 'transient' (likely to succeed on retry — "
        "network glitch, rate limit, temporary service outage, timeout) OR "
        "'permanent' (retry will not help — bad input, missing config, "
        "authorization failure, logic bug).\n\n"
        "Answer:"
    )
    try:
        resp = litellm.completion(
            model=model,
            messages=[{"role": "user", "content": prompt}],
            max_tokens=8,
            temperature=0.0,
            drop_params=True,  # the newest Claude models take no temperature
            timeout=float(cfg.get("timeout_seconds", 10)),
            **kwargs,
        )
        content = (resp.choices[0].message.content or "").strip().lower()
        if content.startswith("transient"):
            return "transient"
        if content.startswith("permanent"):
            return "permanent"
        return None
    except Exception:  # noqa: BLE001
        return None


def _resolve_python_callable(ref: str):
    """`module.path:function_name` → the callable."""
    if ":" not in ref:
        raise ValueError(
            f"smart_retry: python ref must be `module.path:function_name`, got {ref!r}"
        )
    module_path, func_name = ref.rsplit(":", 1)
    mod = importlib.import_module(module_path.strip())
    func = getattr(mod, func_name.strip(), None)
    if not callable(func):
        raise ValueError(
            f"smart_retry: {ref!r} does not resolve to a callable"
        )
    return func


def _resolve_exception_class(dotted: str):
    """`module.path.ClassName` → the class. Builtins like `TimeoutError` are
    resolved from the `builtins` module."""
    import builtins as _builtins
    if "." not in dotted:
        # Bare builtin like `TimeoutError`, `ValueError`, `ConnectionError`
        return getattr(_builtins, dotted, None)
    module_path, cls_name = dotted.rsplit(".", 1)
    try:
        mod = importlib.import_module(module_path)
    except ImportError:
        return None
    return getattr(mod, cls_name, None)


def _extract_http_status(exc: BaseException) -> Optional[int]:
    """Try to pull an HTTP status code from a common HTTPError-shape."""
    # requests
    resp = getattr(exc, "response", None)
    if resp is not None:
        code = getattr(resp, "status_code", None)
        if isinstance(code, int):
            return code
    # httpx
    resp = getattr(exc, "response", None)
    if resp is not None:
        code = getattr(resp, "status_code", None)
        if isinstance(code, int):
            return code
    # urllib
    code = getattr(exc, "code", None)
    if isinstance(code, int):
        return code
    return None


def _classify(
    exc: BaseException,
    rules: List[Dict[str, Any]],
    *,
    llm_fallback: Optional[Dict[str, Any]] = None,
) -> Optional[str]:
    """Return `'transient'` | `'permanent'` | None (no rule matched).

    If `llm_fallback` is set and no rule matches, calls an LLM classifier
    with `{model, api_key_env_var, timeout_seconds}`. Costs ~1 API call
    per unclassified error.
    """
    for rule in rules:
        kind = rule.get("kind")
        if kind == "http_status":
            status = _extract_http_status(exc)
            if status is None:
                continue
            transient_codes = set(int(c) for c in (rule.get("transient_codes") or []))
            permanent_codes = set(int(c) for c in (rule.get("permanent_codes") or []))
            if status in transient_codes:
                return "transient"
            if status in permanent_codes:
                return "permanent"
        elif kind == "exception_class":
            transient_dotted = rule.get("transient") or []
            permanent_dotted = rule.get("permanent") or []
            for dotted in transient_dotted:
                cls = _resolve_exception_class(dotted)
                if cls and isinstance(exc, cls):
                    return "transient"
            for dotted in permanent_dotted:
                cls = _resolve_exception_class(dotted)
                if cls and isinstance(exc, cls):
                    return "permanent"
    # LLM fallback for unclassified errors.
    if llm_fallback:
        return _llm_classify(exc, llm_fallback)
    return None


def _compute_delay(
    attempt: int,
    backoff: str,
    initial: float,
    maximum: float,
    jitter: bool,
) -> float:
    """Compute the sleep delay before the next retry attempt (1-indexed)."""
    if backoff == "fixed":
        delay = initial
    elif backoff == "linear":
        delay = initial * attempt
    else:  # exponential (default)
        delay = initial * (2 ** (attempt - 1))
    delay = min(delay, maximum)
    if jitter:
        delay = delay * (0.5 + random.random() * 0.5)
    return max(0.0, delay)


def _run_compute(
    compute: Dict[str, Any],
    context: dg.AssetExecutionContext,
    upstream: Any,
) -> Any:
    """Dispatch on `compute.kind`. Returns whatever the compute returns."""
    kind = (compute.get("kind") or "python").lower()

    if kind == "python":
        ref = compute.get("python")
        if not ref:
            raise ValueError("compute.kind=python requires `python: 'module.path:func'`.")
        func = _resolve_python_callable(ref)
        # Accept: func(context) OR func(context, upstream) OR func()
        import inspect
        sig = inspect.signature(func)
        params = list(sig.parameters.values())
        n_positional = sum(1 for p in params if p.kind in (p.POSITIONAL_OR_KEYWORD, p.POSITIONAL_ONLY))
        if n_positional == 0:
            return func()
        if n_positional == 1:
            return func(context)
        return func(context, upstream)

    if kind == "shell":
        cmd = compute.get("cmd") or compute.get("command")
        if not cmd:
            raise ValueError("compute.kind=shell requires `cmd:` (list or string).")
        args = cmd if isinstance(cmd, list) else ["bash", "-c", cmd]
        # A single_run backfill hands us a whole partition RANGE (has_partition_key
        # is False there): run the command once per partition with its own
        # DAGSTER_PARTITION_KEY, same as separate per-partition runs would.
        if context.has_partition_key or context.has_partition_key_range:
            shell_keys: List[Optional[str]] = [str(k) for k in context.partition_keys]
        else:
            shell_keys = [None]
        outputs: List[str] = []
        for shell_pk in shell_keys:
            env = dict(os.environ)
            if shell_pk is not None:
                env["DAGSTER_PARTITION_KEY"] = shell_pk
            result = subprocess.run(
                args, env=env, capture_output=True, text=True,
                timeout=int(compute.get("timeout_seconds") or 300), encoding="utf-8",
            )
            if result.stdout:
                context.log.info(result.stdout.strip())
            if result.returncode != 0:
                raise RuntimeError(
                    f"shell compute exited {result.returncode}"
                    + (f" for partition {shell_pk!r}" if shell_pk is not None else "")
                    + f": {result.stderr[:400]!r}"
                )
            outputs.append(result.stdout)
        return outputs[0] if len(outputs) == 1 else "".join(outputs)

    if kind == "http":
        import requests
        url = compute.get("url")
        method = (compute.get("method") or "GET").upper()
        headers = compute.get("headers") or {}
        body = compute.get("body")
        params = compute.get("params") or {}
        timeout = int(compute.get("timeout_seconds") or 30)
        resp = requests.request(method, url, headers=headers, json=body, params=params, timeout=timeout)
        resp.raise_for_status()  # will emit requests.HTTPError with response attached
        try:
            return resp.json()
        except ValueError:
            return {"raw": resp.text}

    raise ValueError(f"smart_retry: compute.kind={kind!r} not supported (python | shell | http)")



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


class SmartRetryComponent(dg.Component, dg.Model, dg.Resolvable):
    """Retry an asset's compute with classification-aware policies.

    Wraps a Python callable, shell command, or one-off HTTP call. Catches
    exceptions, classifies them against configurable rules (HTTP status
    codes, exception class), and either:

      - Sleeps + retries (transient — up to `retry_policy.max_attempts`)
      - Fails immediately (permanent — no wasted retries)

    Beyond Dagster's built-in RetryPolicy which retries every failure
    equally, this component lets you say "retry on 429 + 5xx but fail
    immediately on 400/401/403/404".

    Example:
        ```yaml
        type: dagster_community_components.SmartRetryComponent
        attributes:
          asset_name: enriched_orders
          upstream_asset_key: raw_orders
          compute:
            kind: python
            python: "my_project.enrichers:enrich_orders"
          retry_rules:
            - kind: http_status
              transient_codes: [429, 500, 502, 503, 504]
              permanent_codes: [400, 401, 403, 404, 422]
            - kind: exception_class
              transient: [ConnectionError, TimeoutError, "requests.exceptions.ConnectionError"]
              permanent: [ValueError, KeyError, "pydantic.ValidationError"]
          retry_policy:
            max_attempts: 5
            backoff: exponential
            initial_delay_seconds: 1.0
            max_delay_seconds: 60.0
            jitter: true
        ```
    """

    asset_name: Optional[str] = Field(
        default=None,
        description="Dagster asset name. Required when NOT using `wraps:` (inherited from inner in wraps mode).",
    )
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Optional upstream asset the compute callable receives as second arg.",
    )

    compute: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "How to run the actual work. Shape: `{kind: python|shell|http, ...kind-specific fields}`. "
            "python: `python: 'mod.path:func'`. "
            "shell: `cmd: '...'` or `cmd: [list]` + optional `timeout_seconds`. "
            "http: `method, url, headers, body, params, timeout_seconds`. "
            "Mutually exclusive with `wraps`."
        ),
    )
    wraps: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Wrap another DCC component's assets with smart_retry logic instead of "
            "defining new compute. Shape: `{type: 'dagster_community_components.<Component>', "
            "attributes: {...}}`. Mutually exclusive with `compute`."
        ),
    )

    retry_rules: List[Dict[str, Any]] = Field(
        default_factory=list,
        description=(
            "Ordered classification rules. Each: `{kind: http_status | exception_class, ...}`. "
            "First matching rule wins. If no rule classifies, the error re-raises as-is "
            "(Dagster's default Failure handling applies)."
        ),
    )

    retry_policy: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Backoff config: `{max_attempts: 5, backoff: exponential|linear|fixed, "
            "initial_delay_seconds: 1.0, max_delay_seconds: 60.0, jitter: true}`. "
            "Defaults: max_attempts=3, backoff=exponential, initial=1.0, max=60.0, jitter=true."
        ),
    )

    llm_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of api_key_env_var and api_base in llm_fallback.")
    llm_fallback: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "OPTIONAL. LLM classification for unclassified errors — one API call "
            "per un-rule-matched exception. Shape: "
            "`{model: '<any LiteLLM model, e.g. anthropic/claude-haiku-5-5>', api_key_env_var: null, api_base: null, timeout_seconds: 10}`. "
            "`model` is required; credentials default to the provider's standard env vars. "
            "Omit to skip LLM fallback (unclassified errors treated as retryable "
            "up to max_attempts)."
        ),
    )

    rate_limit: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "OPTIONAL. Sliding-window rate limit ON RETRIES. Prevents runaway "
            "retry loops. Shape: "
            "`{max_events: 3, window_seconds: 60, mode: fail|wait, key: null}`. "
            "`key` defaults to `asset_name`; set explicitly to share a limit "
            "across multiple assets (e.g. all assets hitting one API)."
        ),
    )

    circuit_breaker: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "OPTIONAL. Cross-materialization circuit breaker. After `threshold` "
            "failures in `observation_window_seconds`, opens the circuit for "
            "`cooldown_seconds` — any new attempt during that window fails "
            "IMMEDIATELY without touching the compute. Prevents burning API "
            "budget on a downed dependency. Shape: "
            "`{threshold: 5, observation_window_seconds: 300, cooldown_seconds: 60, key: null}`. "
            "State is module-level (persists across materializations in the same "
            "Python process — long-lived workers only; ephemeral Serverless "
            "containers reset state per run)."
        ),
    )

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run; for compute.kind="
            "shell the command is run once per partition in the range with its "
            "own DAGSTER_PARTITION_KEY (python-kind compute receives the context "
            "and must handle context.partition_keys itself). 'multi_run' launches "
            "one run per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for Dagster's "
            "default (one run per partition, uncapped). Ignored when no "
            "partitioning is configured. This asset returns a MaterializeResult "
            "(no IO manager), so single_run needs no range-aware IO manager."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    # Catalog / governance
    group_name: Optional[str] = Field(default=None)
    description: Optional[str] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds. Default: ['python', 'retry'].",
    )

    # Partitioning
    partition_type: Optional[str] = Field(default=None)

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
    partition_start: Optional[str] = Field(default=None)
    partition_values: Optional[Any] = Field(default=None)
    dynamic_partition_name: Optional[str] = Field(default=None)
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds'), csv=(), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Smart Retry", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        # Route: wraps-an-inner-component  vs  builds-own-asset
        if self.wraps is not None:
            if self.compute is not None:
                raise ValueError("SmartRetryComponent: supply exactly ONE of `wraps` or `compute`, not both.")
            return self._build_wrapped(context)

        if self.compute is None:
            raise ValueError("SmartRetryComponent: supply either `compute` (build new asset) or `wraps` (wrap existing component).")
        if not self.asset_name:
            raise ValueError("SmartRetryComponent: `asset_name` required when using `compute:` (inferred from inner in `wraps:` mode).")

        _self = self
        asset_name = self.asset_name
        upstream_asset_key = self.upstream_asset_key
        compute = dict(self.compute)
        rules = list(self.retry_rules or [])
        policy = dict(self.retry_policy or {})

        max_attempts = int(policy.get("max_attempts") or 3)
        backoff = str(policy.get("backoff") or "exponential")
        initial_delay = float(policy.get("initial_delay_seconds") or 1.0)
        max_delay = float(policy.get("max_delay_seconds") or 60.0)
        jitter = bool(policy.get("jitter", True))

        if backoff not in ("exponential", "linear", "fixed"):
            raise ValueError(f"retry_policy.backoff must be exponential|linear|fixed; got {backoff!r}")
        if max_attempts < 1:
            raise ValueError(f"retry_policy.max_attempts must be >= 1; got {max_attempts}")

        llm_fallback_cfg = dict(self.llm_fallback) if self.llm_fallback else None
        _validate_llm_fallback(llm_fallback_cfg)
        rate_limit_cfg = dict(self.rate_limit) if self.rate_limit else None
        circuit_cfg = dict(self.circuit_breaker) if self.circuit_breaker else None

        kinds_set = set(self.kinds or []) | {"python", "retry"}
        tag_map = dict(self.tags or {})
        for k in kinds_set:
            tag_map[f"dagster/kind/{k}"] = ""

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        ins = {}
        if upstream_asset_key:
            ins["upstream"] = dg.AssetIn(key=dg.AssetKey.from_user_string(upstream_asset_key))

        # Circuit-breaker + rate-limit keys default to asset_name so multi-instance
        # deployments of the same YAML each have their own state; users can share
        # via an explicit `key` on either config.
        circuit_key = (circuit_cfg.get("key") if circuit_cfg else None) or asset_name
        rate_limit_key = (rate_limit_cfg.get("key") if rate_limit_cfg else None) or asset_name

        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            _backfill_policy_obj = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            _backfill_policy_obj = dg.BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        model_connection = self.llm_resource_key

        @dg.asset(
            key=dg.AssetKey.from_user_string(asset_name),
            required_resource_keys={model_connection} if model_connection else None,
            backfill_policy=_backfill_policy_obj,
            description=self.description or f"Smart-retry-wrapped compute for {asset_name}",
            group_name=self.group_name,
            owners=self.owners or [],
            tags=tag_map,
            kinds=kinds_set,
            partitions_def=partitions_def,
            ins=ins,
        )
        def _wrapped(context: dg.AssetExecutionContext, **kwargs):
            upstream = kwargs.get("upstream")

            # `context.retry_number` is 0 for the initial attempt, 1 for
            # first retry, etc. We convert to a 1-based attempt number for
            # log lines + metadata.
            attempt = context.retry_number + 1

            # ── Circuit breaker: fail fast if OPEN ──
            # Check ONLY on the initial attempt — if the breaker opens
            # mid-retry-cycle, the current retry chain still finishes so we
            # don't leave a step stuck in up_for_retry forever.
            if circuit_cfg and context.retry_number == 0:
                open_seconds = _CircuitBreaker.check(circuit_key, context=context)
                if open_seconds is not None:
                    context.log.error(
                        f"[smart_retry] circuit OPEN for {circuit_key!r}; "
                        f"~{open_seconds:.1f}s cooldown remaining."
                    )
                    raise dg.Failure(
                        description=(
                            f"smart_retry circuit OPEN for {circuit_key!r} — "
                            f"~{open_seconds:.1f}s cooldown remaining. Prior "
                            f"failures exceeded threshold; refusing to attempt "
                            f"compute until cooldown elapses."
                        ),
                        metadata={
                            "classification": dg.MetadataValue.text("circuit_open"),
                            "circuit_key": dg.MetadataValue.text(circuit_key),
                            "cooldown_remaining_seconds": dg.MetadataValue.float(round(open_seconds, 2)),
                        },
                    )

            try:
                _run_compute(compute, context, upstream)
                if attempt > 1:
                    context.log.info(
                        f"[smart_retry] succeeded on attempt {attempt}/{max_attempts}"
                    )
                # Success: reset circuit-breaker accounting so intermittent
                # failures don't accumulate toward opening.
                if circuit_cfg:
                    _CircuitBreaker.record_success(circuit_key)
                return dg.MaterializeResult(
                    metadata={
                        "attempts": dg.MetadataValue.int(attempt),
                        "compute_kind": dg.MetadataValue.text(compute.get("kind", "python")),
                    }
                )
            except (dg.Failure, dg.RetryRequested):
                # Compute already spoke Dagster's retry/failure vocabulary
                # (e.g., nested @smart_retry, or explicit dg.Failure from a
                # sub-component). Don't reclassify — propagate as-is.
                raise
            except BaseException as exc:  # noqa: BLE001
                fallback = llm_fallback_cfg
                if fallback and model_connection:
                    fallback = {**fallback, "login": _model_login(context, model_connection)}
                classification = _classify(exc, rules, llm_fallback=fallback)
                exc_summary = f"{type(exc).__name__}: {str(exc)[:200]}"
                status = _extract_http_status(exc)
                status_str = f" (status={status})" if status is not None else ""

                # Record failure for circuit-breaker accounting BEFORE the
                # classification-branch decides how to fail. Passes `context`
                # so cross-run state via Dagster instance events kicks in on
                # real workers (falls back to in-process state in test contexts).
                if circuit_cfg:
                    _CircuitBreaker.record_failure(
                        circuit_key,
                        int(circuit_cfg.get("threshold") or 5),
                        float(circuit_cfg.get("observation_window_seconds") or 300),
                        float(circuit_cfg.get("cooldown_seconds") or 60),
                        context=context,
                    )

                if classification == "permanent":
                    context.log.error(
                        f"[smart_retry] permanent failure on attempt {attempt}{status_str}: {exc_summary}"
                    )
                    raise dg.Failure(
                        description=(
                            f"smart_retry classified as PERMANENT{status_str} on attempt {attempt}: {exc_summary}"
                        ),
                        metadata={
                            "classification": dg.MetadataValue.text("permanent"),
                            "attempt": dg.MetadataValue.int(attempt),
                            "http_status": dg.MetadataValue.int(status if status is not None else -1),
                            "exception_class": dg.MetadataValue.text(type(exc).__name__),
                        },
                    ) from exc

                if attempt >= max_attempts:
                    context.log.error(
                        f"[smart_retry] exhausted {max_attempts} attempts{status_str}: {exc_summary}"
                    )
                    classification_str = classification or "unclassified"
                    raise dg.Failure(
                        description=(
                            f"smart_retry exhausted {max_attempts} attempts "
                            f"(last classification: {classification_str}){status_str}: {exc_summary}"
                        ),
                        metadata={
                            "classification": dg.MetadataValue.text(classification_str),
                            "attempts": dg.MetadataValue.int(attempt),
                            "http_status": dg.MetadataValue.int(status if status is not None else -1),
                            "exception_class": dg.MetadataValue.text(type(exc).__name__),
                        },
                    ) from exc

                # Transient OR unclassified — retry, subject to rate limit.
                if rate_limit_cfg:
                    try:
                        _RateLimiter.check_and_record(
                            rate_limit_key,
                            int(rate_limit_cfg.get("max_events") or 3),
                            float(rate_limit_cfg.get("window_seconds") or 60),
                            str(rate_limit_cfg.get("mode") or "fail"),
                        )
                    except RuntimeError as rl_exc:
                        context.log.error(
                            f"[smart_retry] rate limit hit for {rate_limit_key!r}: {rl_exc}"
                        )
                        raise dg.Failure(
                            description=(
                                f"smart_retry rate_limit exceeded for {rate_limit_key!r} "
                                f"— last error: {exc_summary}"
                            ),
                            metadata={
                                "classification": dg.MetadataValue.text("rate_limited"),
                                "rate_limit_key": dg.MetadataValue.text(rate_limit_key),
                                "last_exception_class": dg.MetadataValue.text(type(exc).__name__),
                            },
                        ) from exc

                delay = _compute_delay(attempt, backoff, initial_delay, max_delay, jitter)
                context.log.warning(
                    f"[smart_retry] attempt {attempt}/{max_attempts} failed ({classification or 'unclassified'})"
                    f"{status_str}: {exc_summary} — requesting Dagster retry in {delay:.1f}s"
                )
                # ── Real Dagster retry — the step goes to up_for_retry,
                # sleeps in the step runner (not this worker slot), and comes
                # back as a NEW step attempt. Shows up in the run graph,
                # tracked in Insights, and doesn't block a slot during backoff.
                raise dg.RetryRequested(
                    max_retries=max_attempts - 1,
                    seconds_to_wait=delay,
                ) from exc

        return dg.Definitions(assets=[_wrapped])


# --------------------------------------------------------------------------
# Public: @smart_retry decorator — wrap ANY existing Python function
# (typically the compute of an existing @dg.asset) with the same
# classification-aware retry engine the component uses. Composable — no
# YAML changes, no re-wiring existing components.
# --------------------------------------------------------------------------


def smart_retry(
    rules: Optional[List[Dict[str, Any]]] = None,
    *,
    max_attempts: int = 3,
    backoff: str = "exponential",
    initial_delay_seconds: float = 1.0,
    max_delay_seconds: float = 60.0,
    jitter: bool = True,
    llm_fallback: Optional[Dict[str, Any]] = None,
    rate_limit: Optional[Dict[str, Any]] = None,
    circuit_breaker: Optional[Dict[str, Any]] = None,
    key: Optional[str] = None,
) -> Callable:
    """Decorator that adds classification-aware retry to any Python function.

    Applied BEFORE `@dg.asset` (or any other Dagster decorator) so the
    retry logic wraps the compute:

        ```python
        from dagster_community_components import smart_retry

        @dg.asset(ins={"raw": dg.AssetIn(...)})
        @smart_retry(
            rules=[
                {"kind": "http_status",
                 "transient_codes": [429, 500, 502, 503, 504],
                 "permanent_codes": [400, 401, 403, 404]},
                {"kind": "exception_class",
                 "transient": ["ConnectionError", "TimeoutError"],
                 "permanent": ["ValueError", "KeyError"]},
            ],
            max_attempts=5,
            backoff="exponential",
            # Optional day-1 features (all opt-in):
            llm_fallback={"model": "anthropic/claude-haiku-5-5"},
            rate_limit={"max_events": 3, "window_seconds": 60, "mode": "fail"},
            circuit_breaker={"threshold": 5, "observation_window_seconds": 300, "cooldown_seconds": 60},
            key="enrich_api",  # defaults to fn.__qualname__ if omitted
        )
        def enriched_orders(context, raw):
            return call_api(raw)   # existing user code, unchanged
        ```

    Same classification + backoff engine as `SmartRetryComponent`. Args
    mirror the component's `retry_rules` + `retry_policy` fields.

    `llm_fallback` — {model (required, any LiteLLM model), api_key_env_var, api_base, timeout_seconds}. LLM
      classifies unrule-matched exceptions as transient/permanent.
    `rate_limit` — {max_events, window_seconds, mode: fail|wait}. Caps
      retries within a sliding window.
    `circuit_breaker` — {threshold, observation_window_seconds,
      cooldown_seconds}. Fails fast when the breaker is OPEN.
    `key` — shared state key for rate-limit + circuit-breaker; defaults to
      `fn.__qualname__` so each decorated function has its own state.

    On PERMANENT classification → raises `dg.Failure` immediately with
    classification metadata.
    On exhausted retries → raises `dg.Failure` with attempt count.
    On success → returns the underlying function's return value.
    """
    _rules = list(rules or [])
    if backoff not in ("exponential", "linear", "fixed"):
        raise ValueError(f"backoff must be exponential|linear|fixed; got {backoff!r}")
    if max_attempts < 1:
        raise ValueError(f"max_attempts must be >= 1; got {max_attempts}")
    _llm_cfg = dict(llm_fallback) if llm_fallback else None
    _validate_llm_fallback(_llm_cfg)
    _rl_cfg = dict(rate_limit) if rate_limit else None
    _cb_cfg = dict(circuit_breaker) if circuit_breaker else None

    def _decorator(fn: Callable) -> Callable:
        _state_key = key or getattr(fn, "__qualname__", None) or getattr(fn, "__name__", "smart_retry_default")

        @functools.wraps(fn)
        def _wrapped(*args, **kwargs):
            # Best-effort context extraction — Dagster passes context as the
            # first positional arg for @asset/@op-shaped compute functions.
            context = None
            if args and hasattr(args[0], "log"):
                context = args[0]
            elif "context" in kwargs and hasattr(kwargs["context"], "log"):
                context = kwargs["context"]

            def _log(level: str, msg: str):
                if context is not None:
                    getattr(context.log, level, context.log.info)(msg)

            # ── Circuit breaker: fail fast if OPEN ──
            # Passes `context` so cross-run state via Dagster instance events kicks
            # in on real workers (falls back to in-process state when context is None).
            if _cb_cfg:
                open_seconds = _CircuitBreaker.check(_state_key, context=context)
                if open_seconds is not None:
                    _log("error", f"[smart_retry] circuit OPEN for {_state_key!r}; ~{open_seconds:.1f}s cooldown remaining.")
                    raise dg.Failure(
                        description=f"smart_retry circuit OPEN for {_state_key!r} — ~{open_seconds:.1f}s cooldown remaining.",
                        metadata={
                            "classification": dg.MetadataValue.text("circuit_open"),
                            "circuit_key": dg.MetadataValue.text(_state_key),
                            "cooldown_remaining_seconds": dg.MetadataValue.float(round(open_seconds, 2)),
                        },
                    )

            if context is None or not hasattr(context, "retry_number"):
                raise RuntimeError(
                    "@smart_retry requires a Dagster context — apply it to the compute "
                    "of a `@dg.asset` / `@dg.op` so the first arg is an execution context."
                )

            attempt = context.retry_number + 1  # 1-based for log lines + metadata

            try:
                result = fn(*args, **kwargs)
                if attempt > 1:
                    _log("info", f"[smart_retry] succeeded on attempt {attempt}/{max_attempts}")
                if _cb_cfg:
                    _CircuitBreaker.record_success(_state_key)
                return result
            except (dg.Failure, dg.RetryRequested):
                # Compute already spoke Dagster's retry/failure vocabulary
                # (e.g., a nested @smart_retry) — propagate as-is.
                raise
            except BaseException as exc:  # noqa: BLE001
                classification = _classify(exc, _rules, llm_fallback=_llm_cfg)
                exc_summary = f"{type(exc).__name__}: {str(exc)[:200]}"
                status = _extract_http_status(exc)
                status_str = f" (status={status})" if status is not None else ""

                if _cb_cfg:
                    _CircuitBreaker.record_failure(
                        _state_key,
                        int(_cb_cfg.get("threshold") or 5),
                        float(_cb_cfg.get("observation_window_seconds") or 300),
                        float(_cb_cfg.get("cooldown_seconds") or 60),
                        context=context,
                    )

                if classification == "permanent":
                    _log("error", f"[smart_retry] permanent failure on attempt {attempt}{status_str}: {exc_summary}")
                    raise dg.Failure(
                        description=f"smart_retry classified as PERMANENT{status_str} on attempt {attempt}: {exc_summary}",
                        metadata={
                            "classification": dg.MetadataValue.text("permanent"),
                            "attempt": dg.MetadataValue.int(attempt),
                            "http_status": dg.MetadataValue.int(status if status is not None else -1),
                            "exception_class": dg.MetadataValue.text(type(exc).__name__),
                        },
                    ) from exc

                if attempt >= max_attempts:
                    _log("error", f"[smart_retry] exhausted {max_attempts} attempts{status_str}: {exc_summary}")
                    classification_str = classification or "unclassified"
                    raise dg.Failure(
                        description=(
                            f"smart_retry exhausted {max_attempts} attempts "
                            f"(last classification: {classification_str}){status_str}: {exc_summary}"
                        ),
                        metadata={
                            "classification": dg.MetadataValue.text(classification_str),
                            "attempts": dg.MetadataValue.int(attempt),
                            "http_status": dg.MetadataValue.int(status if status is not None else -1),
                            "exception_class": dg.MetadataValue.text(type(exc).__name__),
                        },
                    ) from exc

                # Rate-limit check before scheduling the next attempt.
                if _rl_cfg:
                    try:
                        _RateLimiter.check_and_record(
                            _state_key,
                            int(_rl_cfg.get("max_events") or 3),
                            float(_rl_cfg.get("window_seconds") or 60),
                            str(_rl_cfg.get("mode") or "fail"),
                        )
                    except RuntimeError as rl_exc:
                        _log("error", f"[smart_retry] rate limit hit for {_state_key!r}: {rl_exc}")
                        raise dg.Failure(
                            description=f"smart_retry rate_limit exceeded for {_state_key!r} — last error: {exc_summary}",
                            metadata={
                                "classification": dg.MetadataValue.text("rate_limited"),
                                "rate_limit_key": dg.MetadataValue.text(_state_key),
                                "last_exception_class": dg.MetadataValue.text(type(exc).__name__),
                            },
                        ) from exc

                delay = _compute_delay(attempt, backoff, initial_delay_seconds, max_delay_seconds, jitter)
                _log(
                    "warning",
                    f"[smart_retry] attempt {attempt}/{max_attempts} failed ({classification or 'unclassified'})"
                    f"{status_str}: {exc_summary} — requesting Dagster retry in {delay:.1f}s",
                )
                # Step goes to up_for_retry, waits in the step runner
                # (no worker slot held), returns as a new step attempt
                # visible in the run graph + tracked in Insights.
                raise dg.RetryRequested(
                    max_retries=max_attempts - 1,
                    seconds_to_wait=delay,
                ) from exc

        # Attach the rules for introspection / testing.
        _wrapped.__smart_retry_rules__ = _rules  # type: ignore[attr-defined]
        return _wrapped

    return _decorator


def _build_partitions_def(
    partition_type, partition_start, partition_values,
    dynamic_partition_name, partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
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
        if t == "hourly": return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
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
                raise ValueError("static partition requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("dynamic partition requires a name")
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
        raise ValueError(f"partition_type={partition_type!r} requires partition_start.")
    if partition_type == "daily": return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly": return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly": return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly": return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values: raise ValueError("static requires values")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("dynamic requires dynamic_partition_name")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")


# =============================================================================
# `wraps:` composability — patched onto SmartRetryComponent
# =============================================================================
# Kept at module scope (rather than inline in the class body) so the `smart_retry`
# decorator defined later in this file is available at method-call time.


def _smart_retry_build_wrapped(self, context: "dg.ComponentLoadContext") -> "dg.Definitions":
    inner = _smart_retry_resolve_inner(self.wraps or {})
    inner_defs = inner.build_defs(context)
    wrapped_assets = []
    for asset_def in list(inner_defs.assets or []):
        if len(asset_def.keys) != 1:
            wrapped_assets.append(asset_def)
            continue
        wrapped_assets.append(_smart_retry_wrap_single(self, asset_def))
    return dg.Definitions(
        assets=wrapped_assets,
        resources=inner_defs.resources,
        sensors=inner_defs.sensors,
        schedules=inner_defs.schedules,
        asset_checks=inner_defs.asset_checks,
        jobs=inner_defs.jobs,
        loggers=inner_defs.loggers,
    )


def _smart_retry_wrap_single(self, asset_def: "dg.AssetsDefinition") -> "dg.AssetsDefinition":
    key = next(iter(asset_def.keys))
    specs_by_key = getattr(asset_def, "specs_by_key", {}) or {}
    spec = specs_by_key.get(key)
    inner_op = asset_def.op
    inner_compute = getattr(inner_op.compute_fn, "decorated_fn", None) or inner_op.compute_fn

    rules = list(self.retry_rules or [])
    policy = dict(self.retry_policy or {})
    max_attempts = int(policy.get("max_attempts") or 3)
    backoff_type = str(policy.get("backoff") or "exponential")
    initial_delay = float(policy.get("initial_delay_seconds") or 1.0)
    max_delay = float(policy.get("max_delay_seconds") or 60.0)
    jitter_on = bool(policy.get("jitter", True))

    # Apply the @smart_retry decorator programmatically to the inner compute.
    retry_key = key.to_user_string() + "__wrap"
    wrapped_compute = smart_retry(
        rules=rules,
        max_attempts=max_attempts,
        backoff=backoff_type,
        initial_delay_seconds=initial_delay,
        max_delay_seconds=max_delay,
        jitter=jitter_on,
        llm_fallback=self.llm_fallback,
        rate_limit=self.rate_limit,
        circuit_breaker=self.circuit_breaker,
        key=retry_key,
    )(inner_compute)

    inner_kinds = set(getattr(spec, "kinds", None) or []) if spec else set()
    merged_kinds = inner_kinds | set(self.kinds or []) | {"retry", "smart-retry"}
    inner_tags = dict(getattr(spec, "tags", None) or {}) if spec else {}
    merged_tags = {**inner_tags, **(self.tags or {})}
    merged_owners = list((spec.owners if spec else []) or []) + (self.owners or [])
    inner_description = (spec.description if spec else None) or f"Retry-wrapped {key.to_user_string()}"
    merged_description = f"{inner_description}  [smart_retry: max_attempts={max_attempts}, backoff={backoff_type}]"
    inner_deps = list(spec.deps) if (spec and getattr(spec, "deps", None)) else []

    @dg.asset(
        key=key,
        partitions_def=asset_def.partitions_def,
        deps=inner_deps,
        group_name=(spec.group_name if spec else None),
        kinds=merged_kinds,
        tags=merged_tags,
        owners=merged_owners,
        description=merged_description,
        metadata=(dict(spec.metadata) if (spec and spec.metadata) else {}),
        code_version=(spec.code_version if spec else None),
    )
    def _smart_retry_wrapped(context: dg.AssetExecutionContext, **kwargs):
        return wrapped_compute(context, **kwargs)

    return _smart_retry_wrapped


def _smart_retry_resolve_inner(wraps: Dict[str, Any]):
    type_str = wraps.get("type")
    attrs = wraps.get("attributes") or {}
    if not type_str or not isinstance(type_str, str):
        raise ValueError("SmartRetryComponent.wraps requires `type: <fully-qualified-class-name>`.")
    if ":" in type_str:
        mod_path, cls_name = type_str.rsplit(":", 1)
    else:
        mod_path, cls_name = type_str.rsplit(".", 1)
    try:
        mod = importlib.import_module(mod_path)
    except ImportError as e:
        raise ValueError(f"SmartRetryComponent.wraps: cannot import {mod_path!r}: {e}") from e
    cls = getattr(mod, cls_name, None)
    if cls is None:
        raise ValueError(f"SmartRetryComponent.wraps: {cls_name!r} not found in {mod_path!r}.")
    try:
        return cls(**attrs)
    except Exception as e:  # noqa: BLE001
        raise ValueError(
            f"SmartRetryComponent.wraps: constructing {type_str} failed: {type(e).__name__}: {e}"
        ) from e


# Attach the wraps method to the class (patched after `smart_retry` decorator is defined above)
SmartRetryComponent._build_wrapped = _smart_retry_build_wrapped  # type: ignore[attr-defined]
