"""RagGroundingCheckComponent — verify RAG-generated answers are actually
grounded in their retrieved source chunks, as a first-class checked asset.

This is `rag_eval`'s sibling: `rag_eval` scores *retrieval* quality (did we
fetch the right chunks for a golden set of queries); this component scores
*generation* faithfulness (does the model's answer actually say only what
the retrieved chunks support, for a batch of already-generated
query/answer/sources rows -- e.g. `rag_pipeline`'s own `generate` step
output, which already has `query_column`/`answer_column`/`sources_column`
in exactly the shape this component expects).

Two ways to check groundedness:

- mode='overlap' (default): deterministic, free, no API key -- n-gram
  overlap between the answer and its source chunks, plus a fabricated-
  number check (any number in the answer that doesn't appear anywhere in
  the sources -- a concrete, common hallucination pattern: an invented or
  transposed statistic). This matches dbt's own stated philosophy that
  "grounding tests" should be deterministic/free, not another paid LLM
  call per test.
- mode='llm_judge' (opt-in): any litellm-supported model judges whether
  the answer is fully supported by the sources -- costs money per row,
  but catches paraphrased claims that share no n-grams with their source
  yet are still ungrounded (or vice versa: claims that share n-grams but
  assert something the source didn't actually say).

The attached asset check fails when the mean grounding score drops below
`min_grounding_score_threshold`, OR regresses by more than
`regression_pct_threshold` percentage points against the immediately-prior
materialization, OR the fabrication rate exceeds `max_fabrication_rate` --
mirroring `rag_eval`'s cross-materialization regression-detection design.

Calibrating `per_row_grounded_threshold`: set `review_margin` + `review_output_path`
to sample every row whose `grounding_score` falls within
`[per_row_grounded_threshold - review_margin, per_row_grounded_threshold + review_margin]`
into an append-only JSONL log -- both near-miss `grounded=True` and near-miss
`grounded=False` rows, so a human can label the uncertain band (not just whichever
side the cutoff happened to pick) with `"grounded"`/`"not_grounded"`/`"cant_tell"`.
Feed the labeled copy to the sibling `grounding_calibration_check` component to get
precision/recall/F1 at the threshold actually used, plus a sweep recommending a
better one.
"""
import hashlib
import json
import os
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Union

import pandas as pd

from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    asset,
    asset_check,
)
from pydantic import Field


def _ingest_warehouse_query(source_config: dict, context) -> "pd.DataFrame":
    """Execute SQL via a Dagster resource that exposes .get_engine() (SQLAlchemy)
    OR .get_connection() (DB-API) -- works out of the box with duckdb_resource,
    postgres_resource, snowflake_resource, bigquery_resource, and any custom
    resource implementing the same duck-typed interface. Falls back to a bare
    SQLAlchemy engine via `database_url_env_var` when no Dagster resource is
    registered -- same dual pattern already used by this repo's reverse_etl
    components (e.g. greenhouse_candidate_update)."""
    sql = source_config["sql"]
    resource_key = source_config.get("resource_key")
    if resource_key:
        resource = getattr(context.resources, resource_key)
        if hasattr(resource, "get_engine"):
            return pd.read_sql(sql, resource.get_engine())
        if hasattr(resource, "get_connection"):
            # get_connection() is a @contextmanager (confirmed live against
            # dagster_duckdb.DuckDBResource) -- calling it without `with` hands
            # back a _GeneratorContextManager, not a connection, and pd.read_sql
            # fails with AttributeError. Must be entered via `with`.
            with resource.get_connection() as conn:
                return pd.read_sql(sql, conn)
        if hasattr(resource, "get_client"):
            # "get_client" means something different per vendor -- there's no
            # universal calling convention, so dispatch on the CLIENT's own
            # shape rather than assume one. Verified against the real APIs,
            # not guessed:
            client = resource.get_client()
            if hasattr(client, "query"):
                # BigQuery (google.cloud.bigquery.Client): .query(sql) returns
                # a QueryJob; .to_dataframe() blocks until done and returns a
                # pandas DataFrame directly -- no .result() call needed first.
                job = client.query(sql)
                if hasattr(job, "to_dataframe"):
                    return job.to_dataframe()
            if hasattr(client, "execute_query"):
                # Redshift Data API (dagster_aws RedshiftClient):
                # execute_query(sql, fetch_results=True) returns bare
                # List[Tuple] with NO column names attached -- a
                # RealDictCursor factory is required to get dict rows a
                # DataFrame can use with correct column names.
                try:
                    from psycopg2.extras import RealDictCursor
                    rows = client.execute_query(sql, fetch_results=True, cursor_factory=RealDictCursor)
                except ImportError:
                    rows = client.execute_query(sql, fetch_results=True)
                return pd.DataFrame([dict(r) for r in (rows or [])])
            raise ValueError(
                f"resource {resource_key!r}'s get_client() returned {type(client).__name__}, "
                "which this helper doesn't know how to query (no .query()/.to_dataframe() "
                "or .execute_query() method found). Add a dispatch branch for it."
            )
        raise ValueError(
            f"resource {resource_key!r} must expose .get_engine() (SQLAlchemy), "
            f".get_connection() (DBAPI), or .get_client() (vendor client); got {type(resource).__name__}"
        )
    env_var = source_config.get("database_url_env_var")
    if env_var:
        import os
        from sqlalchemy import create_engine
        url = os.environ.get(env_var, "")
        if not url:
            raise ValueError(f"database_url_env_var {env_var!r} is unset")
        return pd.read_sql(sql, create_engine(url))
    raise ValueError("source requires 'resource_key' OR 'database_url_env_var'")


def _metadata_value(entry: Any) -> Any:
    """The plain value of a MetadataValue (or the value itself)."""
    return getattr(entry, "value", entry)


def _search_result_texts(preview: Any) -> List[str]:
    """The passages in one search tool's result. Knowledge search servers return
    {"chunks": [{"text": ...}]} or {"passages": [...]}; a preview cut short by tool_result_preview_chars
    isn't valid JSON, so fall back to the raw text rather than dropping it."""
    if not isinstance(preview, str) or not preview.strip():
        return []
    try:
        data = json.loads(preview)
    except ValueError:
        # Cut short by tool_result_preview_chars: keep every passage whose text is complete.
        found = []
        for raw in re.findall(r'"text":\s*("(?:[^"\\]|\\.)*")', preview):
            try:
                found.append(json.loads(raw))
            except ValueError:
                continue
        return found or [preview]
    if not isinstance(data, dict):
        return [preview]
    for field in ("chunks", "passages"):
        if isinstance(data.get(field), list):
            # An empty list is a search that found nothing: no sources, not one source of "[]".
            return [str(i.get("text")) for i in data[field] if isinstance(i, dict) and i.get("text")]
    return [preview]


def _ingest_agent_runs(source_config: dict, context) -> "pd.DataFrame":
    """One row per recent run of an agent asset: the task it was given (`task` metadata, else the
    query argument of its first search call), its final answer, and the passages its search tools
    returned (from the `tool_calls` metadata). Runs with no answer or no search results are left out,
    because there is nothing to compare. Reads the event log, so it needs no resource.
    source: {kind: agent_runs, asset_key, max_runs (default 50), source_tools (glob patterns, default
    ["*search*"], which also matches a server-prefixed name like policy_kb_search__search_knowledge)}."""
    from fnmatch import fnmatch
    from dagster import DagsterEventType, EventRecordsFilter

    key = AssetKey.from_user_string(source_config["asset_key"])
    patterns = source_config.get("source_tools") or ["*search*"]
    records = context.instance.get_event_records(
        EventRecordsFilter(event_type=DagsterEventType.ASSET_MATERIALIZATION, asset_key=key),
        limit=int(source_config.get("max_runs", 50)), ascending=False,
    )
    rows = []
    for record in records:
        materialization = record.asset_materialization
        metadata = materialization.metadata if materialization else {}
        answer = _metadata_value(metadata.get("final_answer"))
        if not isinstance(answer, str) or not answer.strip() or answer.strip() == "_(empty)_":
            continue
        calls = _metadata_value(metadata.get("tool_calls")) or []
        query = _metadata_value(metadata.get("task")) or ""
        sources: List[str] = []
        for call in calls if isinstance(calls, list) else []:
            if not isinstance(call, dict) or call.get("is_error") or call.get("error"):
                continue
            if not any(fnmatch(str(call.get("tool", "")), pattern) for pattern in patterns):
                continue
            args = call.get("args") if isinstance(call.get("args"), dict) else {}
            if not query:
                query = next((str(args[k]) for k in ("query", "question", "q") if args.get(k)), "")
            sources.extend(_search_result_texts(call.get("result_preview")))
        if sources:
            rows.append({
                "query": query, "answer": answer, "sources": sources,
                "run_id": record.event_log_entry.run_id, "timestamp": record.event_log_entry.timestamp,
            })
    return pd.DataFrame(rows, columns=["query", "answer", "sources", "run_id", "timestamp"])


def _build_partitions_def(partition_type, partition_start, partition_values, dynamic_partition_name,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, DynamicPartitionsDefinition,
    )
    if not partition_type:
        return None
    _values = [v.strip() for v in (partition_values or "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start (ISO date).")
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
            raise ValueError("partition_type='static' requires partition_values.")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")


def _extract_source_texts(value: Any) -> List[str]:
    """Normalize a `sources_column` cell into a flat list of source texts.
    Handles rag_pipeline's native shape (list of {"text": ..., ...} dicts),
    a plain list of strings, or a single pre-joined string."""
    if value is None:
        return []
    if isinstance(value, str):
        return [value]
    if isinstance(value, (list, tuple)):
        texts = []
        for item in value:
            if isinstance(item, dict):
                texts.append(str(item.get("text", "")))
            else:
                texts.append(str(item))
        return texts
    return [str(value)]


_WORD_RE = re.compile(r"[a-z0-9]+")
_NUMBER_RE = re.compile(r"(?<![A-Za-z])\d[\d,]*\.?\d*%?")


def _tokenize(text: str) -> List[str]:
    return _WORD_RE.findall(text.lower())


def _ngrams(tokens: List[str], n: int):
    if len(tokens) < n:
        return {tuple(tokens)} if tokens else set()
    return {tuple(tokens[i:i + n]) for i in range(len(tokens) - n + 1)}


def _overlap_score(answer_text: str, source_text: str, n: int) -> Optional[float]:
    answer_tokens = _tokenize(answer_text)
    if not answer_tokens:
        return None
    answer_ngrams = _ngrams(answer_tokens, n)
    if not answer_ngrams:
        return None
    source_ngrams = _ngrams(_tokenize(source_text), n)
    return len(answer_ngrams & source_ngrams) / len(answer_ngrams)


def _fabricated_numbers(answer_text: str, source_text: str) -> List[str]:
    """Numbers that appear in the answer but nowhere in the sources -- a
    concrete, common hallucination pattern (an invented or transposed
    statistic). Deterministic, no model required."""
    # The pattern takes a trailing comma or period with the number ("$250,000, the CFO" matches "250,000,"),
    # which would make the same figure look different in the answer and in the source.
    answer_nums = {n.rstrip(",.") for n in _NUMBER_RE.findall(answer_text)}
    if not answer_nums:
        return []
    source_nums = {n.rstrip(",.") for n in _NUMBER_RE.findall(source_text)}
    return sorted(n for n in answer_nums if n not in source_nums)


_REVIEW_ROWS_METADATA_LIMIT = 100


def _review_row_id(query: Any, answer: Any) -> str:
    """Stable id for a reviewed row, so a label survives re-materializing the check."""
    return hashlib.sha1(f"{query}\x1f{answer}".encode("utf-8")).hexdigest()[:16]


def _uncertain_band_records(
    df: pd.DataFrame, answer_column: str, sources_column: str, query_column: str,
    threshold: float, margin: float, mode: str,
) -> List[Dict[str, Any]]:
    """Rows whose grounding_score is within [threshold - margin, threshold + margin], as records."""
    lo, hi = threshold - margin, threshold + margin
    in_band = df[df["grounding_score"].apply(lambda s: s is not None and lo <= s <= hi)]
    out: List[Dict[str, Any]] = []
    for _, row in in_band.iterrows():
        query = row[query_column] if query_column in row.index else None
        out.append({
            "row_id": _review_row_id(query, row[answer_column]),
            "query": query,
            "answer": row[answer_column],
            "sources_preview": "\n".join(_extract_source_texts(row[sources_column]))[:500],
            "grounding_score": float(row["grounding_score"]),
            "grounded": bool(row["grounded"]),
            "mode": mode,
        })
    return out


def _log_uncertain_band_rows(
    df: pd.DataFrame, answer_column: str, sources_column: str, query_column: str,
    threshold: float, margin: float, output_path: str, mode: str, context,
) -> None:
    """Appends one JSON line per row whose grounding_score falls within
    [threshold - margin, threshold + margin] -- regardless of which side of the
    cutoff it landed on -- for later human labeling. No `label` key is written;
    that's left for a human to add (grounded/not_grounded/cant_tell)."""
    lo, hi = threshold - margin, threshold + margin
    in_band = df[df["grounding_score"].apply(lambda s: s is not None and lo <= s <= hi)]
    if in_band.empty:
        return
    run_id = getattr(context, "run_id", None)
    now = datetime.now(timezone.utc).isoformat()
    parent = os.path.dirname(output_path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(output_path, "a", encoding="utf-8") as f:
        for _, row in in_band.iterrows():
            source_texts = _extract_source_texts(row[sources_column])
            preview = "\n".join(source_texts)[:500]
            _q = row[query_column] if query_column in row.index else None
            record = {
                "row_id": _review_row_id(_q, row[answer_column]),
                "query": _q,
                "answer": row[answer_column],
                "sources_preview": preview,
                "grounding_score": float(row["grounding_score"]),
                "grounded": bool(row["grounded"]),
                "mode": mode,
                "run_id": run_id,
                "timestamp": now,
            }
            f.write(json.dumps(record) + "\n")
    context.log.info(f"rag_grounding_check: logged {len(in_band)} uncertain-band row(s) to {output_path}")


def _do_overlap_grounding(df: pd.DataFrame, answer_column: str, sources_column: str, ngram_size: int, context) -> pd.DataFrame:
    out = df.copy()
    scores: List[Optional[float]] = []
    fabricated: List[List[str]] = []
    skipped = 0
    for _, row in out.iterrows():
        answer_text = str(row[answer_column]) if pd.notna(row[answer_column]) else ""
        source_texts = _extract_source_texts(row[sources_column])
        combined_sources = "\n".join(source_texts)
        if not answer_text.strip():
            skipped += 1
            scores.append(None)
            fabricated.append([])
            continue
        scores.append(_overlap_score(answer_text, combined_sources, ngram_size))
        fabricated.append(_fabricated_numbers(answer_text, combined_sources))
    if skipped:
        context.log.warning(f"rag_grounding_check: skipped {skipped} row(s) with empty {answer_column!r}")
    out["grounding_score"] = scores
    out["fabricated_numbers"] = fabricated
    return out


def _do_llm_judge_grounding(df: pd.DataFrame, answer_column: str, sources_column: str, llm_model: str, login: dict, llm_max_retries: int, llm_prompt_prefix: Optional[str], context) -> pd.DataFrame:
    import json
    import os
    try:
        from litellm import completion
    except ImportError:
        raise ImportError("mode='llm_judge' requires litellm: pip install litellm")

    out = df.copy()
    scores: List[Optional[float]] = []
    fabricated: List[List[str]] = []
    reasoning: List[Optional[str]] = []
    for _, row in out.iterrows():
        answer_text = str(row[answer_column]) if pd.notna(row[answer_column]) else ""
        source_texts = _extract_source_texts(row[sources_column])
        combined_sources = "\n\n".join(source_texts)
        fabricated.append(_fabricated_numbers(answer_text, combined_sources))
        if not answer_text.strip():
            scores.append(None)
            reasoning.append(None)
            continue
        prompt_parts = []
        if llm_prompt_prefix:
            prompt_parts.append(llm_prompt_prefix)
        prompt_parts.append(
            "You are auditing a RAG (retrieval-augmented generation) answer for hallucination.\n"
            "Judge whether the ANSWER is fully supported by the SOURCES -- every factual claim in "
            "the answer must be traceable to something stated in the sources. Flag ANY unsupported "
            "claim, invented detail, or number not present in the sources as not grounded.\n\n"
            f"SOURCES:\n{combined_sources}\n\nANSWER:\n{answer_text}\n\n"
            'Return only a JSON object: {"grounded": true|false, "confidence": <0.0-1.0>, "reasoning": "<one sentence>"}.'
        )
        try:
            resp = completion(
                model=llm_model,
                messages=[{"role": "user", "content": "\n\n".join(prompt_parts)}],
                **login,
                num_retries=llm_max_retries,
            )
            raw = resp.choices[0].message.content.strip()
            if raw.startswith("```"):
                raw = raw.split("```")[1]
                if raw.startswith("json"):
                    raw = raw[4:]
            parsed = json.loads(raw)
            grounded = bool(parsed.get("grounded"))
            confidence = float(parsed.get("confidence", 1.0))
            confidence = max(0.0, min(1.0, confidence))
            scores.append(confidence if grounded else (1.0 - confidence))
            reasoning.append(str(parsed.get("reasoning", "")))
        except Exception as e:
            context.log.warning(f"rag_grounding_check (llm_judge): failed for a row: {e}")
            scores.append(None)
            reasoning.append(f"judge error: {e}")
    out["grounding_score"] = scores
    out["fabricated_numbers"] = fabricated
    out["judge_reasoning"] = reasoning
    return out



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


class RagGroundingCheckComponent(Component, Model, Resolvable):
    """Verify RAG-generated answers are grounded in their retrieved source
    chunks -- `rag_eval`'s sibling for generation faithfulness rather than
    retrieval quality. Pairs naturally with `rag_pipeline`'s `generate` step
    output (same query_column/answer_column/sources_column shape)."""

    asset_name: str = Field(description="Output Dagster asset name")
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Upstream asset key providing a DataFrame of query/answer/sources rows (e.g. rag_pipeline's output). Mutually exclusive with `source` -- set exactly one.",
    )
    source: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Pull rows directly via SQL instead of from an upstream asset: "
            "{kind: warehouse_query, resource_key: <registered resource>, sql: <query>}. "
            "resource_key must point at a resource exposing .get_engine() (SQLAlchemy) or "
            ".get_connection() (DB-API); alternatively set `database_url_env_var` to a bare "
            "SQLAlchemy connection string from an environment variable when no Dagster "
            "resource is registered. Or check an agent's own answers: {kind: agent_runs, asset_key: <agent asset>, "
            "max_runs: 50, source_tools: ['*search*']} reads the agent's recent runs from the event log -- its task, "
            "final answer, and what its search tools returned -- so no answers table is needed. (Raise the agent's "
            "tool_result_preview_chars, default 500, so more of each result is kept.) Mutually exclusive with "
            "`upstream_asset_key` -- set exactly one."
        ),
    )
    query_column: Union[str, int] = Field(default="query", description="Column containing the original query.")
    answer_column: Union[str, int] = Field(default="answer", description="Column containing the generated answer to check.")
    sources_column: Union[str, int] = Field(
        default="sources",
        description="Column containing the retrieved source chunks the answer should be grounded in -- a list of {text: ...} dicts (rag_pipeline's native shape), a list of strings, or a single pre-joined string.",
    )

    mode: str = Field(
        default="overlap",
        description=(
            "'overlap' (default): deterministic n-gram overlap + fabricated-number check -- "
            "free, no API key. 'llm_judge': any litellm-supported model judges groundedness -- "
            "costs money per row, catches paraphrased claims overlap scoring can't."
        ),
    )
    ngram_size: int = Field(default=3, ge=1, description="N-gram size for mode='overlap' scoring (default: trigrams).")
    per_row_grounded_threshold: float = Field(
        default=0.3,
        description="Per-row grounding_score at or above this is marked `grounded=True` in the output column.",
    )
    review_margin: Optional[float] = Field(
        default=None,
        description=(
            "When set: every row whose grounding_score falls within [per_row_grounded_threshold - "
            "review_margin, per_row_grounded_threshold + review_margin] is published as the "
            "`review_rows` metadata of the materialization (up to 100, each with a stable row_id) "
            "for human calibration review, and also appended to review_output_path when that is set."
        ),
    )
    review_output_path: Optional[str] = Field(
        default=None,
        description=(
            "Optional JSONL file for review_margin's uncertain-band row log (append mode, parent "
            "dirs created as needed). A human adds a "
            "`label` field (grounded/not_grounded/cant_tell) to a copy of this file and feeds "
            "it to the sibling `grounding_calibration_check` component."
        ),
    )

    llm_model: str = Field(default="gpt-5.4-mini", description="litellm model name for mode='llm_judge'.")
    llm_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of the settings here.")
    llm_api_key_env_var: str = Field(default="OPENAI_API_KEY", description="Environment variable holding the API key for mode='llm_judge'.", json_schema_extra={"ui:widget": "env_var"})
    llm_max_retries: int = Field(default=2, description="Retries on transient LLM failures for mode='llm_judge'.")
    llm_prompt_prefix: Optional[str] = Field(default=None, description="Optional text prepended to every mode='llm_judge' prompt (e.g. domain context).")

    min_grounding_score_threshold: float = Field(
        default=0.5,
        description="Absolute minimum mean grounding_score across the batch. Asset check fails below this.",
    )
    regression_pct_threshold: float = Field(
        default=10.0,
        description="Max allowed drop (percentage points) in mean grounding_score vs the immediately-prior materialization. Mirrors rag_eval's regression check.",
    )
    max_fabrication_rate: Optional[float] = Field(
        default=None,
        description="If set, asset check fails when the fraction of rows with at least one fabricated number exceeds this (0.0-1.0). None (default) skips this check.",
    )

    group_name: Optional[str] = Field(default=None, description="Dagster asset group name")
    description: Optional[str] = Field(default=None, description="Asset description shown in the Dagster catalog.")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (no data passed at runtime).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners — list of team names or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags to apply to the asset.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the Dagster catalog. Auto-inferred if unset.")

    include_preview_metadata: bool = Field(default=False, description="Include a preview of the output data in metadata.")
    preview_rows: int = Field(default=25, ge=1, le=500, description="Rows to include in the preview metadata when include_preview_metadata is True.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'."
        ),
    )

    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy.")

    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily'/'weekly'/'monthly'/'hourly'/'static'/'dynamic'/None.")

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
    partition_start: Optional[str] = Field(default=None, description="Partition start date (ISO), required for time-based types.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for static partitioning.")

    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current date partition (time partitions).",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current static/dynamic partition key (e.g. 'customer_id').",
    )
    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Name of the static axis in a multi-partition, e.g. 'customer' or 'region'.",
    )
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Rag Grounding Check', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        model_connection = self.llm_resource_key
        if self.mode not in ("overlap", "llm_judge"):
            raise ValueError(f"RagGroundingCheckComponent: mode must be 'overlap' or 'llm_judge', got {self.mode!r}.")
        if bool(self.upstream_asset_key) == bool(self.source):
            raise ValueError("RagGroundingCheckComponent: set exactly one of `upstream_asset_key` or `source`.")
        if self.review_output_path and self.review_margin is None:
            raise ValueError(
                "RagGroundingCheckComponent: `review_output_path` needs `review_margin`."
            )

        asset_name = self.asset_name
        query_column = self.query_column
        answer_column = self.answer_column
        sources_column = self.sources_column
        mode = self.mode
        ngram_size = self.ngram_size
        per_row_grounded_threshold = self.per_row_grounded_threshold
        llm_model = self.llm_model
        llm_api_key_env_var = self.llm_api_key_env_var
        llm_max_retries = self.llm_max_retries
        llm_prompt_prefix = self.llm_prompt_prefix
        min_grounding_score_threshold = self.min_grounding_score_threshold
        regression_pct_threshold = self.regression_pct_threshold
        max_fabrication_rate = self.max_fabrication_rate
        review_margin = self.review_margin
        review_output_path = self.review_output_path
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        source_cfg = self.source

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim

        freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy
            freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        _inferred_kinds = self.kinds or ["rag", "eval"]
        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        asset_kwargs: Dict[str, Any] = dict(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"RAG grounding check ({mode} mode) over {answer_column!r} vs {sources_column!r}",
            group_name=self.group_name,
            tags=_all_tags,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        if self.upstream_asset_key:
            asset_kwargs["ins"] = {"upstream": AssetIn(key=AssetKey.from_user_string(self.upstream_asset_key))}
        if source_cfg and source_cfg.get("resource_key"):
            asset_kwargs["required_resource_keys"] = {source_cfg["resource_key"]}

        if model_connection:
            asset_kwargs["required_resource_keys"] = {*asset_kwargs.get("required_resource_keys", ()), model_connection}
        @asset(**asset_kwargs)
        def _grounding_asset(context: AssetExecutionContext, **kwargs) -> Output:
            upstream = kwargs.get("upstream")
            if upstream is None:
                upstream = (
                    _ingest_agent_runs(source_cfg, context)
                    if source_cfg.get("kind") == "agent_runs"
                    else _ingest_warehouse_query(source_cfg, context)
                )
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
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

            if answer_column not in upstream.columns:
                raise ValueError(f"answer_column={answer_column!r} not in upstream: {list(upstream.columns)}")
            if sources_column not in upstream.columns:
                raise ValueError(f"sources_column={sources_column!r} not in upstream: {list(upstream.columns)}")

            if mode == "overlap":
                df = _do_overlap_grounding(upstream, answer_column, sources_column, ngram_size, context)
            else:
                df = _do_llm_judge_grounding(upstream, answer_column, sources_column, llm_model, _model_login(context, model_connection, llm_api_key_env_var), llm_max_retries, llm_prompt_prefix, context)

            df["grounded"] = df["grounding_score"].apply(lambda s: bool(s is not None and s >= per_row_grounded_threshold))
            review_records: List[Dict[str, Any]] = []
            if review_margin is not None:
                review_records = _uncertain_band_records(
                    df, answer_column, sources_column, query_column,
                    per_row_grounded_threshold, review_margin, mode,
                )
                if review_output_path:
                    _log_uncertain_band_rows(
                        df, answer_column, sources_column, query_column,
                        per_row_grounded_threshold, review_margin, review_output_path, mode, context,
                    )
            scored = df["grounding_score"].dropna()
            mean_score = float(scored.mean()) if len(scored) else 0.0
            fabrication_rate = float((df["fabricated_numbers"].apply(len) > 0).mean()) if len(df) else 0.0

            context.log.info(
                f"rag_grounding_check ({mode}): {len(df)} rows, mean_grounding_score={mean_score:.3f}, "
                f"fabrication_rate={fabrication_rate:.3f}"
            )

            metadata: Dict[str, Any] = {
                "dagster/row_count": MetadataValue.int(len(df)),
                "mode": MetadataValue.text(mode),
                "mean_grounding_score": MetadataValue.float(mean_score),
                "fabrication_rate": MetadataValue.float(fabrication_rate),
                "n_scored": MetadataValue.int(len(scored)),
                "min_threshold": MetadataValue.float(min_grounding_score_threshold),
                "regression_pct_threshold": MetadataValue.float(regression_pct_threshold),
            }
            if review_margin is not None:
                metadata["review_rows"] = MetadataValue.json(review_records[:_REVIEW_ROWS_METADATA_LIMIT])
            if include_preview and len(df) > 0:
                try:
                    _prev_cols = [c for c in (query_column, answer_column, "grounding_score", "grounded", "fabricated_numbers") if c in df.columns]
                    _prev = df[_prev_cols]
                    _prev = _prev.sample(min(preview_rows, len(_prev))) if len(_prev) > preview_rows * 10 else _prev.head(preview_rows)
                    metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False) or "")
                except Exception as e:
                    context.log.warning(f"preview emission failed: {e}")
            return Output(value=df, metadata=metadata)

        grounding_asset_key = AssetKey.from_user_string(asset_name)

        @asset_check(
            asset=_grounding_asset,
            name=f"{asset_name}_grounding_quality_check",
            description=(
                "Fails when mean grounding_score drops below the absolute minimum, regresses by "
                "more than the threshold vs the prior materialization, or the fabrication rate "
                "exceeds max_fabrication_rate. Cross-materialization comparison, mirrors rag_eval."
            ),
        )
        def _grounding_quality_check(context: AssetCheckExecutionContext) -> AssetCheckResult:
            from dagster import DagsterEventType, EventRecordsFilter

            records = context.instance.get_event_records(
                event_records_filter=EventRecordsFilter(
                    event_type=DagsterEventType.ASSET_MATERIALIZATION,
                    asset_key=grounding_asset_key,
                ),
                limit=2,
                ascending=False,
            )
            if not records:
                return AssetCheckResult(
                    passed=True,
                    metadata={"note": MetadataValue.text("No materializations found — treating as pass on first run.")},
                )

            def _extract(rec, key) -> Optional[float]:
                try:
                    mat = rec.asset_materialization
                    if not mat:
                        return None
                    md = mat.metadata or {}
                    if key in md:
                        v = getattr(md[key], "value", None)
                        return float(v) if v is not None else None
                except Exception:
                    return None
                return None

            current_score = _extract(records[0], "mean_grounding_score")
            current_fab_rate = _extract(records[0], "fabrication_rate")
            prior_score = _extract(records[1], "mean_grounding_score") if len(records) > 1 else None

            metadata: Dict[str, Any] = {
                "current_score": MetadataValue.float(current_score if current_score is not None else 0.0),
            }
            if current_fab_rate is not None:
                metadata["current_fabrication_rate"] = MetadataValue.float(current_fab_rate)
            if prior_score is not None:
                metadata["prior_score"] = MetadataValue.float(prior_score)
                metadata["delta"] = MetadataValue.float((current_score or 0.0) - prior_score)

            if current_score is None:
                return AssetCheckResult(
                    passed=False,
                    metadata={**metadata, "reason": MetadataValue.text("current materialization missing mean_grounding_score metadata")},
                )

            if current_score < min_grounding_score_threshold:
                return AssetCheckResult(
                    passed=False,
                    severity=AssetCheckSeverity.ERROR,
                    metadata={**metadata, "reason": MetadataValue.text(
                        f"mean grounding_score {current_score:.3f} < absolute floor {min_grounding_score_threshold:.3f}"
                    )},
                )

            if prior_score is not None:
                allowed_floor = prior_score - (regression_pct_threshold / 100.0)
                if current_score < allowed_floor:
                    return AssetCheckResult(
                        passed=False,
                        severity=AssetCheckSeverity.ERROR,
                        metadata={**metadata, "reason": MetadataValue.text(
                            f"regression: current {current_score:.3f} < prior {prior_score:.3f} - "
                            f"{regression_pct_threshold:.1f}pp allowance"
                        )},
                    )

            if max_fabrication_rate is not None and current_fab_rate is not None and current_fab_rate > max_fabrication_rate:
                return AssetCheckResult(
                    passed=False,
                    severity=AssetCheckSeverity.ERROR,
                    metadata={**metadata, "reason": MetadataValue.text(
                        f"fabrication_rate {current_fab_rate:.3f} > max_fabrication_rate {max_fabrication_rate:.3f}"
                    )},
                )

            return AssetCheckResult(passed=True, metadata=metadata)

        return Definitions(assets=[_grounding_asset], asset_checks=[_grounding_quality_check])


# BEGIN freshness-policy compat (inlined per component; keep copies identical, see tests/test_freshness_policy_compat.py)
def _freshness_policy_compat(max_lag_minutes, cron_schedule=None):
    """Build a FreshnessPolicy on the current Dagster API (time_window / cron) and on the older constructor."""
    from datetime import timedelta

    from dagster import FreshnessPolicy

    lag = timedelta(minutes=max_lag_minutes)
    if hasattr(FreshnessPolicy, "time_window"):
        if cron_schedule:
            return FreshnessPolicy.cron(deadline_cron=cron_schedule, lower_bound_delta=lag)
        return FreshnessPolicy.time_window(fail_window=lag)
    return FreshnessPolicy(maximum_lag_minutes=max_lag_minutes, cron_schedule=cron_schedule)
# END freshness-policy compat
