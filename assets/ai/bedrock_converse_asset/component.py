"""BedrockConverseAssetComponent — call AWS Bedrock's Converse API directly
(no litellm passthrough) to extract/generate structured output per row of an
upstream DataFrame, with optional JSON-schema validation of the result.

## Why this exists

No component in this registry called `boto3.client("bedrock-runtime").converse(...)`
directly before this one (confirmed via a dedicated search: Bedrock only ever
appeared as a `bedrock/<model>` model-string option inside litellm-based
components -- `rag_pipeline`, `agentic_pipeline`, `litellm_agent`,
`embeddings_generator`, `context_engineering_pipeline`,
`litellm_inference_asset`). litellm's passthrough works for most models, but
a native Converse-API integration is simpler to reason about, supports
Bedrock's raw-bytes image protocol natively, and matches this registry's
existing direct-SDK AI components (`anthropic_llm`, `anthropic_llm_batch`,
`gemini_llm`) rather than its litellm-based ones.

Field conventions (`upstream_asset_key`/`input_column`/`input_type`,
partition-aware row filtering) match `structured_document_extractor` and
`image_llm_extractor` so swapping between a litellm-based extractor and this
native-Bedrock one is a small config change, not a rewrite.

## Demo mode

`demo_mode: true` (the default) never calls AWS. `_build_bedrock_client` is
swapped for an internal `_DemoBedrockClient` whose `.converse(...)` method
returns a deterministic synthetic response in the exact real response shape
(`output.message.content[0].text`, `usage.*`, `metrics.latencyMs`), seeded
off a stable per-row key (the row's own input value) rather than a
`demo_seed` field -- matching this repo's established determinism
convention. Set `demo_mode: false` for a real Bedrock call.

## Validation notes

Bedrock Converse's image content block takes RAW bytes, not base64 --
verified directly against AWS's own `ImageSource` API reference ("If you use
an AWS SDK, you don't need to encode the image bytes in base64."), not
inferred from an unverified example. `model_id`'s default
(`qwen.qwen3-vl-235b-a22b`) is Bedrock's current vision-capable Qwen3 model
ID, verified against AWS's own Bedrock model-card page.
"""

import hashlib
import json
import random
import time
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

import dagster as dg
import pandas as pd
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


def _build_bedrock_client(region_name: str) -> Any:
    """Isolated client construction -- tests monkeypatch
    `bedrock_converse_asset_component._build_bedrock_client` to return a fake
    client instead of calling the real (paid, AWS-account-specific) API."""
    import boto3

    return boto3.client("bedrock-runtime", region_name=region_name)


# ─── Batch inference (AWS Bedrock's native CreateModelInvocationJob API) ──────────────────────
#
# Real shapes confirmed directly against the installed boto3's own botocore service model for
# `bedrock.create_model_invocation_job`/`get_model_invocation_job` (not guessed, not inferred from
# the single-call Converse API): inputDataConfig/outputDataConfig are S3-manifest-based
# (`{"s3InputDataConfig": {"s3Uri": ...}}` / `{"s3OutputDataConfig": {"s3Uri": ...}}`), status is
# one of Submitted|Validating|Scheduled|InProgress|Stopping (non-terminal) or
# Completed|PartiallyCompleted|Failed|Stopped|Expired (terminal) -- a fundamentally different,
# slower-settling lifecycle than Anthropic's/OpenAI's simple submit-and-poll-by-id batch APIs.
# With modelInvocationType="Converse" (matching this component's own single-call API), each input
# JSONL line is {"recordId": str, "modelInput": {"messages": [...], "inferenceConfig": {...}}}
# (the Converse request body) and each output line is {"recordId", "modelInput", "modelOutput"} or
# {"recordId", "modelInput", "error": {"errorCode", "errorMessage"}} -- confirmed against AWS's own
# "Format and upload your batch inference data" / "View the results of a batch inference job"
# guide pages.

_BEDROCK_BATCH_TERMINAL_STATUSES = {"Completed", "PartiallyCompleted", "Failed", "Stopped", "Expired"}
_BEDROCK_BATCH_SUCCESS_STATUSES = {"Completed", "PartiallyCompleted"}


def _build_bedrock_control_client(region_name: str) -> Any:
    """The `bedrock` (control-plane) client -- distinct from `bedrock-runtime`, which only does
    synchronous Converse/InvokeModel calls and has no batch-job API at all. Isolated for tests
    the same way `_build_bedrock_client` is."""
    import boto3

    return boto3.client("bedrock", region_name=region_name)


def _build_s3_client(region_name: str) -> Any:
    """Isolated client construction for the input/output S3 manifest -- tests monkeypatch this
    the same way as the other client builders."""
    import boto3

    return boto3.client("s3", region_name=region_name)


def _parse_s3_uri(uri: str) -> Tuple[str, str]:
    if not uri.startswith("s3://"):
        raise ValueError(f"expected an s3:// URI, got {uri!r}")
    rest = uri[len("s3://"):].rstrip("/")
    bucket, _, key_prefix = rest.partition("/")
    if not bucket:
        raise ValueError(f"expected an s3://<bucket>/... URI, got {uri!r}")
    return bucket, key_prefix


def _build_batch_pairs(
    df: pd.DataFrame,
    prompt_template: str,
    input_column: str,
    id_column: Optional[Union[str, int]],
) -> List[Tuple[str, str]]:
    """(record_id, prompt_text) per row -- record_id is the row's id_column value (stringified)
    when set, else its positional index, mirroring AnthropicLlmBatchComponent's own custom_id
    convention (Bedrock's recordId has no documented character-pattern restriction, unlike
    Anthropic's custom_id, so no validation beyond stringifying is needed)."""
    columns = list(df.columns)
    id_col_name = (columns[id_column] if isinstance(id_column, int) else id_column) if id_column is not None else None
    pairs: List[Tuple[str, str]] = []
    for idx, row in df.reset_index(drop=True).iterrows():
        row_dict = row.to_dict()
        text = prompt_template.format(input=row_dict.get(input_column)) if "{input}" in prompt_template else prompt_template
        raw_id = row_dict.get(id_col_name, idx) if id_col_name else idx
        pairs.append((str(raw_id), text))
    return pairs


def _compute_batch_hash(pairs: List[Tuple[str, str]]) -> str:
    """sha256 over the sorted (record_id, prompt) pairs -- same idempotency-key convention as
    AnthropicLlmBatchComponent's prompts_hash. A sha256 hexdigest (lowercase a-f0-9) also happens
    to satisfy Bedrock's own clientRequestToken pattern (^[a-zA-Z0-9]{1,256}(-*[a-zA-Z0-9]){0,256}$)
    with no further sanitizing needed."""
    payload = json.dumps([list(p) for p in pairs], sort_keys=True).encode()
    return hashlib.sha256(payload).hexdigest()


def _build_batch_jsonl_bytes(pairs: List[Tuple[str, str]], max_tokens: int, temperature: float) -> bytes:
    lines = []
    for record_id, text in pairs:
        lines.append(json.dumps({
            "recordId": record_id,
            "modelInput": {
                "messages": [{"role": "user", "content": [{"text": text}]}],
                "inferenceConfig": {"maxTokens": max_tokens, "temperature": temperature},
            },
        }))
    return ("\n".join(lines) + "\n").encode("utf-8")


def _list_output_jsonl_keys(s3_client: Any, bucket: str, prefix: str) -> List[str]:
    """Lists (never guesses) the job's own output .jsonl.out file(s) under the output prefix --
    robust to however many input files were split and whatever subfolder AWS nests job output
    under, rather than assuming an exact filename."""
    keys: List[str] = []
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []) or []:
            key = obj["Key"]
            if key.endswith(".jsonl.out"):
                keys.append(key)
    return keys


def _parse_completed_batch_job(s3_client: Any, bucket: str, output_prefix: str) -> pd.DataFrame:
    """Reads every output .jsonl.out file under the job's output prefix into a flat
    {record_id, raw_output, error} DataFrame. An output line's `error` field (when present)
    replaces `modelOutput` entirely -- confirmed against AWS's own results-format guide."""
    rows: List[Dict[str, Any]] = []
    for key in _list_output_jsonl_keys(s3_client, bucket, output_prefix):
        body = s3_client.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
        for line in body.splitlines():
            line = line.strip()
            if not line:
                continue
            obj = json.loads(line)
            record_id = obj.get("recordId")
            err = obj.get("error")
            if err is not None:
                code = err.get("errorCode")
                message = err.get("errorMessage")
                rows.append({"record_id": record_id, "raw_output": None, "error": f"{code}: {message}"})
                continue
            model_output = obj.get("modelOutput") or {}
            try:
                text = model_output["output"]["message"]["content"][0]["text"]
                rows.append({"record_id": record_id, "raw_output": text, "error": None})
            except (KeyError, IndexError, TypeError) as e:
                rows.append({"record_id": record_id, "raw_output": None, "error": f"malformed modelOutput: {e}"})
    return pd.DataFrame(rows, columns=["record_id", "raw_output", "error"])


def _merge_batch_results(
    df: pd.DataFrame,
    id_column: Optional[Union[str, int]],
    results_df: pd.DataFrame,
    output_schema: Optional[Dict[str, Any]],
) -> pd.DataFrame:
    """Joins results back onto the original rows by record_id (output order is NOT guaranteed to
    match input order -- confirmed against AWS's own format guide -- so this must be a real join,
    never a positional concat)."""
    df = df.reset_index(drop=True)
    columns = list(df.columns)
    id_col_name = (columns[id_column] if isinstance(id_column, int) else id_column) if id_column is not None else None
    key = df[id_col_name].astype(str) if id_col_name else pd.Series(df.index.astype(str), index=df.index)

    indexed = results_df.set_index("record_id") if not results_df.empty else pd.DataFrame(columns=["raw_output", "error"])
    raw_outputs = key.map(indexed.get("raw_output", pd.Series(dtype=object)))
    errors = key.map(indexed.get("error", pd.Series(dtype=object)))

    out = df.copy()
    schema_props = list((output_schema or {}).get("properties", {}).keys())
    if schema_props:
        parsed_rows = []
        invalid_flags = []
        for raw, err in zip(raw_outputs, errors):
            if err is not None or raw is None:
                invalid_flags.append(False)
                parsed_rows.append({p: None for p in schema_props})
                continue
            parsed, valid = _parse_and_validate(raw, output_schema)
            invalid_flags.append(not valid)
            parsed_rows.append({p: (parsed or {}).get(p) for p in schema_props})
        parsed_df = pd.DataFrame(parsed_rows, index=out.index)
        out = pd.concat([out, parsed_df], axis=1)
        out["invalid_output"] = invalid_flags
    else:
        out["llm_response"] = raw_outputs.values
    out["error"] = errors.values
    return out


def _latest_batch_materialization_metadata(instance, asset_key) -> Dict[str, Any]:
    """Metadata of the latest materialization of `asset_key` -- same convention
    AnthropicLlmBatchComponent/OpenaiLlmBatchComponent use for their own crash-recovery lookups.
    batch_mode doesn't support partitioning (validated at build_defs time), so this is always the
    overall-latest materialization, never a per-partition one."""
    event = instance.get_latest_materialization_event(asset_key)
    materialization = event.asset_materialization if event else None
    return materialization.metadata if materialization is not None and materialization.metadata else {}


def _build_batch_job_name(asset_name: str, prompts_hash: str) -> str:
    """Bedrock's jobName pattern is ^[a-zA-Z0-9]{1,63}(-*[a-zA-Z0-9+\\-.]){0,63}$ (63 chars max,
    no underscores) -- this repo's asset_name convention (snake_case) never satisfies that
    directly."""
    base = asset_name.replace("_", "-")[:40]
    return f"{base}-{prompts_hash[:16]}"[:63]


def _submit_or_reattach_batch_job(
    context: Any,
    df: pd.DataFrame,
    *,
    asset_name: str,
    asset_key: Any,
    model_id: str,
    prompt_template: str,
    input_column: str,
    id_column: Optional[Union[str, int]],
    max_tokens: int,
    temperature: float,
    batch_role_arn: str,
    batch_s3_input_uri: str,
    batch_s3_output_uri: str,
    batch_timeout_hours: int,
    bedrock_client: Any,
    s3_client: Any,
) -> Tuple[Optional[Dict[str, Any]], List[Tuple[str, str]], str, str, str]:
    """Returns (job (a get_model_invocation_job-shaped dict), pairs, prompts_hash, output_bucket,
    output_prefix). `job` is None when there are zero rows to submit.

    Crash recovery: the submitting asset's own prior materialization metadata (batch_job_arn +
    prompts_hash) is checked first -- same pattern AnthropicLlmBatchComponent/
    OpenaiLlmBatchComponent use. If it matches the current prompts_hash, this run reattaches via
    get_model_invocation_job instead of resubmitting. `clientRequestToken=prompts_hash` is ALSO
    passed on every create call as a second, independent safety net: confirmed directly against
    AWS's own CreateModelInvocationJob API reference ("If this token matches a previous request,
    Amazon Bedrock ignores the request, but does not return an error") -- even if this asset's own
    materialization record were somehow lost, a process-crash retry with the same deterministic
    token cannot create a second, duplicate paid job server-side."""
    pairs = _build_batch_pairs(df, prompt_template, input_column, id_column)
    prompts_hash = _compute_batch_hash(pairs)
    input_bucket, input_prefix = _parse_s3_uri(batch_s3_input_uri)
    output_bucket, output_prefix_base = _parse_s3_uri(batch_s3_output_uri)
    output_prefix = f"{output_prefix_base}/{asset_name}/" if output_prefix_base else f"{asset_name}/"

    if not pairs:
        return None, pairs, prompts_hash, output_bucket, output_prefix

    md = _latest_batch_materialization_metadata(context.instance, asset_key)
    prior_job_arn = md.get("batch_job_arn").text if md.get("batch_job_arn") else None
    prior_hash = md.get("prompts_hash").text if md.get("prompts_hash") else None

    if prior_job_arn and prior_hash == prompts_hash:
        context.log.info(f"Reattaching to existing Bedrock batch inference job {prior_job_arn} (prompts_hash unchanged).")
        job = bedrock_client.get_model_invocation_job(jobIdentifier=prior_job_arn)
        return job, pairs, prompts_hash, output_bucket, output_prefix

    input_key = f"{input_prefix}/{asset_name}/input.jsonl" if input_prefix else f"{asset_name}/input.jsonl"
    jsonl_bytes = _build_batch_jsonl_bytes(pairs, max_tokens, temperature)
    s3_client.put_object(Bucket=input_bucket, Key=input_key, Body=jsonl_bytes)

    response = bedrock_client.create_model_invocation_job(
        jobName=_build_batch_job_name(asset_name, prompts_hash),
        roleArn=batch_role_arn,
        modelId=model_id,
        modelInvocationType="Converse",
        clientRequestToken=prompts_hash,
        inputDataConfig={"s3InputDataConfig": {"s3Uri": f"s3://{input_bucket}/{input_key}"}},
        outputDataConfig={"s3OutputDataConfig": {"s3Uri": f"s3://{output_bucket}/{output_prefix}"}},
        timeoutDurationInHours=batch_timeout_hours,
    )
    job_arn = response["jobArn"]
    context.log.info(f"Submitted new Bedrock batch inference job {job_arn} ({len(pairs)} records).")
    job = bedrock_client.get_model_invocation_job(jobIdentifier=job_arn)
    return job, pairs, prompts_hash, output_bucket, output_prefix


def _percentile(values: List[float], pct: float) -> Optional[float]:
    if not values:
        return None
    s = sorted(values)
    idx = min(len(s) - 1, max(0, round(pct * (len(s) - 1))))
    return s[idx]


class _DemoBedrockClient:
    """Deterministic, zero-cost stand-in for `boto3.client("bedrock-runtime")`.
    Produces a real Converse-shaped response (output/usage/metrics) without
    calling AWS, seeded off a stable per-row key so repeated demo runs are
    reproducible."""

    def converse(self, *, modelId: str, messages: List[Dict[str, Any]], inferenceConfig: Optional[Dict[str, Any]] = None, **_ignored) -> Dict[str, Any]:
        seed_text = json.dumps(messages, sort_keys=True, default=str)
        rng = random.Random(seed_text)
        schema = getattr(self, "_output_schema", None)
        if schema and schema.get("properties"):
            payload = {name: self._fake_value(rng, prop) for name, prop in schema["properties"].items()}
            text = json.dumps(payload)
        else:
            text = f"demo response {rng.randint(1000, 9999)}"
        input_tokens = max(1, len(seed_text) // 4)
        output_tokens = max(1, len(text) // 4)
        return {
            "output": {"message": {"role": "assistant", "content": [{"text": text}]}},
            "usage": {"inputTokens": input_tokens, "outputTokens": output_tokens, "totalTokens": input_tokens + output_tokens},
            "metrics": {"latencyMs": rng.randint(150, 900)},
            "stopReason": "end_turn",
        }

    @staticmethod
    def _fake_value(rng: random.Random, prop: Dict[str, Any]) -> Any:
        t = prop.get("type")
        if t == "integer":
            return rng.randint(0, 1000)
        if t == "number":
            return round(rng.uniform(0, 1000), 2)
        if t == "boolean":
            return rng.choice([True, False])
        if t == "array":
            return []
        return rng.choice(prop.get("enum") or [f"demo_{rng.randint(1, 999)}"])


def _extract_response_text(response: Dict[str, Any]) -> str:
    return response["output"]["message"]["content"][0]["text"]


def _parse_and_validate(raw: str, output_schema: Optional[Dict[str, Any]]):
    """Returns (parsed_dict_or_None, valid: bool). Strips markdown code fences
    the model sometimes wraps JSON in (same tolerance as this repo's other
    JSON-extracting LLM components)."""
    if not output_schema:
        return None, True
    text = raw.strip()
    if text.startswith("```"):
        text = text.split("```")[1]
        if text.startswith("json"):
            text = text[4:]
    try:
        parsed = json.loads(text)
    except (json.JSONDecodeError, ValueError):
        return None, False
    if not isinstance(parsed, dict):
        return None, False
    try:
        import jsonschema

        jsonschema.Draft202012Validator(output_schema).validate(parsed)
        return parsed, True
    except Exception:
        return parsed, False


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


class BedrockConverseAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Call AWS Bedrock's Converse API once per row of an upstream DataFrame
    and attach the result as new column(s).

    Set `output_schema` (a JSON schema with `properties`) to parse the
    model's response as JSON, validate it, and add one output column per
    schema property (missing/invalid fields become None). Leave it unset to
    store the model's raw text response in `output_column`.

    Example:
        ```yaml
        type: dagster_community_components.BedrockConverseAssetComponent
        attributes:
          asset_name: invoice_baseline_extraction
          upstream_asset_key: carrier_invoices
          input_column: file_path
          input_type: image
          aws_region: us-east-2
          prompt_template: "Extract invoice_number, carrier_name, and total_amount as JSON."
          output_schema:
            type: object
            properties:
              invoice_number: {type: string}
              carrier_name: {type: string}
              total_amount: {type: number}
          demo_mode: true
        ```
    """

    asset_name: str = Field(description="Dagster asset key emitted by this component.")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream asset key providing a DataFrame with one row per item to send to Bedrock.")
    input_column: str = Field(default="text", description="Column holding the input -- raw text (input_type='text') or a path to an image file (input_type='image').")
    input_type: Literal["text", "image"] = Field(default="text", description="'text': input_column is sent as the prompt's text content. 'image': input_column is a path to an image file, read and sent as a raw-bytes image content block.")
    image_format: Optional[Literal["png", "jpeg", "gif", "webp"]] = Field(default=None, description="Override the image format Bedrock is told to expect. Unset = inferred from the file extension.")

    model_id: str = Field(
        default="qwen.qwen3-vl-235b-a22b",
        description="Bedrock model ID for the Converse API, e.g. 'qwen.qwen3-vl-235b-a22b' (vision-capable Qwen3) or 'qwen.qwen3-235b-a22b-v1:0' (text-only).",
    )
    aws_region: str = Field(description="AWS region for the bedrock-runtime client.")
    prompt_template: str = Field(
        default="{input}",
        description="Prompt sent to the model. For input_type='text', '{input}' is replaced with the row's input_column value; the literal text is used as-is otherwise (e.g. for input_type='image', where the image itself is the primary content and this is an instruction).",
    )
    output_schema: Optional[Dict[str, Any]] = Field(
        default=None,
        description="JSON schema (with 'properties') the model's JSON response is validated against. One output column is added per property; missing or schema-invalid responses fill those columns with None. Leave unset to store the raw text response in output_column instead.",
    )
    output_column: str = Field(default="llm_response", description="Column name for the raw text response when output_schema is unset. Ignored (schema properties become the output columns instead) when output_schema is set.")
    max_tokens: int = Field(default=1024, description="inferenceConfig.maxTokens for the Converse call.")
    temperature: float = Field(default=0.0, description="inferenceConfig.temperature for the Converse call.")
    min_valid_rate: Optional[float] = Field(
        default=None,
        description="Sync mode (batch_mode=false) only. Only used when output_schema is set: minimum fraction of rows whose response must validate against output_schema. Emits a blocking (ERROR) or non-blocking (WARN) 'output_schema_valid_rate' check per min_valid_rate_severity. Leave unset for no check. Ignored in batch_mode -- not yet wired there.",
    )
    min_valid_rate_severity: Literal["ERROR", "WARN"] = Field(default="WARN", description="Severity of the output_schema_valid_rate check when min_valid_rate is set.")

    # Demo mode.
    demo_mode: bool = Field(
        default=True,
        description="Return deterministic synthetic Converse responses instead of calling AWS Bedrock. Set false for a real account.",
    )

    # AWS credentials (optional if the environment's default credential chain already works).
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of an AWS access key login in this project (a service_login_resource component). It fills in whichever of these are left empty: aws_access_key_id, aws_secret_access_key.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    aws_access_key_id: Optional[str] = Field(default=None)
    aws_secret_access_key: Optional[str] = Field(default=None)
    aws_session_token: Optional[str] = Field(default=None)

    # Catalog / governance.
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Asset tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds. Default: ['bedrock', 'aws', 'llm'].")

    # Partitioning -- same shape as modal_pipes_asset/ecs_pipes_asset, this repo's shared convention.
    partition_type: Optional[str] = Field(default=None)
    partition_cron_schedule: Optional[str] = Field(default=None)
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d")
    partition_end_offset: int = Field(default=0)
    partition_timezone: Optional[str] = Field(default=None)
    partition_start: Optional[str] = Field(default=None)
    partition_values: Optional[Any] = Field(default=None)
    dynamic_partition_name: Optional[str] = Field(default=None)
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None)
    partition_date_column: Optional[str] = Field(default=None, description="Upstream column holding each row's date, used to filter to the current partition's rows when time-partitioned. Unset = no row filtering.")
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(default=None)
    backfill_policy_max_partitions_per_run: Optional[int] = Field(default=None)

    # Batch inference (AWS Bedrock's native CreateModelInvocationJob API, ~50% cheaper than
    # synchronous Converse calls for large bulk runs -- see anthropic_llm_batch/openai_llm_batch
    # for this repo's equivalent integrations on other providers).
    batch_mode: bool = Field(
        default=False,
        description=(
            "If true, submit the whole upstream DataFrame as a single AWS Bedrock batch inference "
            "job (CreateModelInvocationJob) instead of calling Converse once per row. ~50% cheaper "
            "for large bulk runs; settles much slower than a synchronous call (Bedrock's own "
            "minimum job timeout is 24 hours). Requires batch_role_arn, batch_s3_input_uri, and "
            "batch_s3_output_uri. Only input_type='text' is supported in batch mode -- image/video "
            "batch inputs need their files already staged in S3 (a separate, larger scope not "
            "built here; see AWS's own 'Example video input for Amazon Nova' guide if you need "
            "that). Partitioning is not supported in batch mode -- each run submits the entire "
            "upstream DataFrame as one job."
        ),
    )
    batch_role_arn: Optional[str] = Field(
        default=None,
        description="batch_mode only -- IAM role ARN with permission to read batch_s3_input_uri and write batch_s3_output_uri (see AWS's 'Create a service role for batch inference').",
    )
    batch_s3_input_uri: Optional[str] = Field(
        default=None,
        description="batch_mode only -- s3://bucket/prefix the input JSONL manifest is uploaded to (a sub-path per asset_name is appended automatically).",
    )
    batch_s3_output_uri: Optional[str] = Field(
        default=None,
        description="batch_mode only -- s3://bucket/prefix the job's output files are written to (a sub-path per asset_name is appended automatically).",
    )
    batch_timeout_hours: int = Field(
        default=24,
        description="batch_mode only -- hours after which Bedrock force-times-out the job. Bedrock's own valid range is 24-168; this is NOT how long this asset waits (see wait_for_completion/timeout_seconds for that).",
    )
    id_column: Optional[Union[str, int]] = Field(
        default=None,
        description="batch_mode only -- column used as each row's recordId (results are joined back by this, output order is not guaranteed to match input order). Unset = the row's positional index.",
    )
    wait_for_completion: bool = Field(
        default=False,
        description=(
            "batch_mode only. If true, a single asset submits/reattaches, polls synchronously to a "
            "terminal status, and returns the fully joined results DataFrame directly -- blocking, "
            "no sensor created. If false (default), submit/reattach returns immediately as "
            "'{asset_name}__submit', and an auto-created '{asset_name}__batch_status_sensor' "
            "materializes '{asset_name}' once Bedrock finishes the job -- no worker blocks waiting "
            "(same two-mode shape as AnthropicLlmBatchComponent/OpenaiLlmBatchComponent)."
        ),
    )
    poll_interval_seconds: int = Field(default=60, description="batch_mode only -- seconds between polls. Used when wait_for_completion=True (blocking) or by the status sensor's own live-status check.")
    timeout_seconds: int = Field(default=14400, description="batch_mode only -- max seconds to wait for a terminal status before raising. Only used when wait_for_completion=True. Default 4 hours -- batch inference jobs settle far slower than Anthropic's/OpenAI's batch APIs.")
    sensor_minimum_interval_seconds: int = Field(default=300, description="batch_mode only -- minimum seconds between the auto-created status sensor's evaluations. Only used when wait_for_completion=False.")
    sensor_default_status: str = Field(default="running", description="batch_mode only -- 'running' or 'stopped', initial status of the auto-created sensor. Only used when wait_for_completion=False.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "kinds"), csv=(), tags=("tags",))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    def _get_client(self):
        if self.demo_mode:
            client = _DemoBedrockClient()
            client._output_schema = self.output_schema
            return client
        return _build_bedrock_client(self.aws_region)

    def _get_batch_control_client(self):
        return _build_bedrock_control_client(self.aws_region)

    def _get_s3_client(self):
        return _build_s3_client(self.aws_region)

    def _build_content(self, row_value: Any) -> List[Dict[str, Any]]:
        if self.input_type == "image":
            path = str(row_value)
            with open(path, "rb") as f:
                image_bytes = f.read()
            fmt = self.image_format or path.lower().rsplit(".", 1)[-1]
            if fmt == "jpg":
                fmt = "jpeg"
            return [
                {"image": {"format": fmt, "source": {"bytes": image_bytes}}},
                {"text": self.prompt_template},
            ]
        text = self.prompt_template.format(input=row_value) if "{input}" in self.prompt_template else self.prompt_template
        return [{"text": text}]

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Bedrock Converse Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"aws_access_key_id": "$client_id_env_var", "aws_secret_access_key": "$secret_env_var"}, service="AWS access key")
        if self.batch_mode:
            return self._build_batch_defs(context)

        component = self
        asset_key = dg.AssetKey.from_user_string(self.asset_name)
        upstream_key = dg.AssetKey.from_user_string(self.upstream_asset_key)
        kinds_set = set(self.kinds or []) | {"bedrock", "aws", "llm"}
        tag_map = dict(self.tags or {})
        for k in kinds_set:
            tag_map[f"dagster/kind/{k}"] = ""

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
            cron_schedule=self.partition_cron_schedule,
            cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )

        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            _backfill_policy_obj = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            _backfill_policy_obj = dg.BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        check_specs = []
        if self.output_schema and self.min_valid_rate is not None:
            check_specs.append(dg.AssetCheckSpec(
                name="output_schema_valid_rate", asset=asset_key,
                blocking=(self.min_valid_rate_severity == "ERROR"),
            ))

        @dg.asset(
            key=asset_key,
            description=self.description or f"Bedrock Converse ({self.model_id}) output",
            group_name=self.group_name, owners=self.owners or [], tags=tag_map, kinds=kinds_set,
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
            check_specs=check_specs,
            ins={"upstream": dg.AssetIn(key=upstream_key)},
        )
        def _bedrock_converse_asset(context: dg.AssetExecutionContext, upstream: Any):
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
            if isinstance(upstream, dict):
                frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
            df = upstream
            if component.partition_date_column and component.partition_date_column in df.columns and context.has_partition_key:
                dates = pd.to_datetime(df[component.partition_date_column], errors="coerce").dt.strftime("%Y-%m-%d")
                df = df[dates == context.partition_key]

            client = component._get_client()
            schema_props = list((component.output_schema or {}).get("properties", {}).keys())
            rows: List[Dict[str, Any]] = []
            latencies: List[float] = []
            input_tokens_total = 0
            output_tokens_total = 0
            valid_count = 0
            failures = 0

            for value in df[component.input_column]:
                try:
                    content = component._build_content(value)
                    response = client.converse(
                        modelId=component.model_id,
                        messages=[{"role": "user", "content": content}],
                        inferenceConfig={"temperature": component.temperature, "maxTokens": component.max_tokens},
                    )
                    text = _extract_response_text(response)
                    usage = response.get("usage") or {}
                    input_tokens_total += usage.get("inputTokens", 0) or 0
                    output_tokens_total += usage.get("outputTokens", 0) or 0
                    latency = (response.get("metrics") or {}).get("latencyMs")
                    if latency is not None:
                        latencies.append(latency)

                    if schema_props:
                        parsed, valid = _parse_and_validate(text, component.output_schema)
                        if valid:
                            valid_count += 1
                        rows.append({p: (parsed or {}).get(p) for p in schema_props})
                    else:
                        rows.append({component.output_column: text})
                except Exception as e:
                    context.log.warning(f"{component.asset_name}: Bedrock call failed for row: {e}")
                    failures += 1
                    rows.append({p: None for p in schema_props} if schema_props else {component.output_column: None})

            result_df = pd.concat([df.reset_index(drop=True), pd.DataFrame(rows)], axis=1)

            metadata: Dict[str, Any] = {
                "dagster/row_count": dg.MetadataValue.int(len(result_df)),
                "row_count": dg.MetadataValue.int(len(result_df)),
                "failures": dg.MetadataValue.int(failures),
                "model_id": component.model_id,
                "total_input_tokens": dg.MetadataValue.int(input_tokens_total),
                "total_output_tokens": dg.MetadataValue.int(output_tokens_total),
                "latency_p50_ms": dg.MetadataValue.float(float(_percentile(latencies, 0.5) or 0.0)),
                "latency_p95_ms": dg.MetadataValue.float(float(_percentile(latencies, 0.95) or 0.0)),
            }
            schema_valid_rate = None
            if schema_props:
                schema_valid_rate = valid_count / len(rows) if rows else 0.0
                metadata["schema_valid_rate"] = dg.MetadataValue.float(schema_valid_rate)

            yield dg.Output(result_df, metadata=metadata)

            if check_specs:
                passed = schema_valid_rate is not None and schema_valid_rate >= component.min_valid_rate
                yield dg.AssetCheckResult(
                    check_name="output_schema_valid_rate", passed=passed,
                    severity=dg.AssetCheckSeverity.ERROR if component.min_valid_rate_severity == "ERROR" else dg.AssetCheckSeverity.WARN,
                    metadata={"value": schema_valid_rate, "threshold": component.min_valid_rate},
                )

        return dg.Definitions(assets=[_bedrock_converse_asset])

    def _build_batch_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if self.input_type != "text":
            raise ValueError(
                "BedrockConverseAssetComponent: batch_mode only supports input_type='text' -- "
                "image/video batch inputs need their files already staged in S3, a separate, "
                "larger scope not built here (see AWS's own 'Example video input for Amazon Nova' "
                "guide if you need that)."
            )
        if self.partition_type or self.partition_dimensions:
            raise ValueError(
                "BedrockConverseAssetComponent: batch_mode does not support partitioning -- each "
                "run submits the entire upstream DataFrame as one Bedrock batch inference job."
            )
        if not (self.batch_role_arn and self.batch_s3_input_uri and self.batch_s3_output_uri):
            raise ValueError(
                "BedrockConverseAssetComponent: batch_mode requires batch_role_arn, "
                "batch_s3_input_uri, and batch_s3_output_uri."
            )

        component = self
        asset_name = self.asset_name
        upstream_key = dg.AssetKey.from_user_string(self.upstream_asset_key)
        kinds_set = set(self.kinds or []) | {"bedrock", "aws", "llm"}
        tag_map = dict(self.tags or {})
        for k in kinds_set:
            tag_map[f"dagster/kind/{k}"] = ""

        def _coerce_upstream_df(upstream: Any) -> pd.DataFrame:
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
            if isinstance(upstream, dict):
                frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
            return upstream

        def _submit(context: dg.AssetExecutionContext, asset_key: dg.AssetKey, upstream: Any):
            df = _coerce_upstream_df(upstream)
            bedrock_client = component._get_batch_control_client()
            s3_client = component._get_s3_client()
            return _submit_or_reattach_batch_job(
                context, df,
                asset_name=asset_name, asset_key=asset_key, model_id=component.model_id,
                prompt_template=component.prompt_template, input_column=component.input_column,
                id_column=component.id_column, max_tokens=component.max_tokens, temperature=component.temperature,
                batch_role_arn=component.batch_role_arn, batch_s3_input_uri=component.batch_s3_input_uri,
                batch_s3_output_uri=component.batch_s3_output_uri, batch_timeout_hours=component.batch_timeout_hours,
                bedrock_client=bedrock_client, s3_client=s3_client,
            ), df, bedrock_client, s3_client

        if self.wait_for_completion:
            @dg.asset(
                key=dg.AssetKey.from_user_string(asset_name),
                description=self.description or f"Bedrock batch inference job ({self.model_id}) — blocking.",
                group_name=self.group_name, owners=self.owners or [], tags=tag_map, kinds=kinds_set,
                ins={"upstream": dg.AssetIn(key=upstream_key)},
            )
            def _blocking_batch_asset(context: dg.AssetExecutionContext, upstream: Any) -> pd.DataFrame:
                (job, pairs, prompts_hash, output_bucket, output_prefix), df, bedrock_client, s3_client = _submit(
                    context, context.asset_key, upstream,
                )
                if not pairs:
                    context.log.info("BedrockConverseAssetComponent: zero rows, nothing to submit.")
                    context.add_output_metadata({"job_arn": dg.MetadataValue.text(""), "status": dg.MetadataValue.text("skipped_empty"), "record_count": dg.MetadataValue.int(0)})
                    return pd.DataFrame(columns=list(df.columns) + ["llm_response", "error"])

                job_arn = job["jobArn"]
                status = job["status"]
                deadline = time.time() + component.timeout_seconds
                last_status = status
                while status not in _BEDROCK_BATCH_TERMINAL_STATUSES:
                    if time.time() >= deadline:
                        raise Exception(f"Bedrock batch inference job {job_arn} did not reach a terminal status within {component.timeout_seconds}s (last status={status}).")
                    time.sleep(component.poll_interval_seconds)
                    job = bedrock_client.get_model_invocation_job(jobIdentifier=job_arn)
                    status = job["status"]
                    if status != last_status:
                        context.log.info(f"job {job_arn} status: {last_status} -> {status}")
                        last_status = status
                if status not in _BEDROCK_BATCH_SUCCESS_STATUSES:
                    raise Exception(f"Bedrock batch inference job {job_arn} ended with status={status!r}: {job.get('message')}")

                results_df = _parse_completed_batch_job(s3_client, output_bucket, output_prefix)
                merged = _merge_batch_results(df, component.id_column, results_df, component.output_schema)
                context.add_output_metadata({
                    "job_arn": dg.MetadataValue.text(job_arn),
                    "prompts_hash": dg.MetadataValue.text(prompts_hash),
                    "status": dg.MetadataValue.text(status),
                    "record_count": dg.MetadataValue.int(len(pairs)),
                    "dagster/row_count": dg.MetadataValue.int(len(merged)),
                    "row_count": dg.MetadataValue.int(len(merged)),
                })
                return merged

            return dg.Definitions(assets=[_blocking_batch_asset])

        # Deferred mode: submit asset + results asset + auto-wired sensor -- same shape as
        # AnthropicLlmBatchComponent/OpenaiLlmBatchComponent.
        submit_key = dg.AssetKey.from_user_string(f"{asset_name}__submit")
        results_key = dg.AssetKey.from_user_string(asset_name)
        sensor_name = f"{asset_name}__batch_status_sensor"
        results_op_name = results_key.to_python_identifier()

        class _BedrockBatchResultsConfig(dg.Config):
            job_arn: Optional[str] = None

        @dg.asset(
            key=submit_key,
            description=f"Bedrock batch inference job submission manifest ({self.model_id}). See {asset_name} for joined results.",
            group_name=self.group_name, owners=self.owners or [], tags=tag_map, kinds=kinds_set,
            ins={"upstream": dg.AssetIn(key=upstream_key)},
        )
        def _submit_asset(context: dg.AssetExecutionContext, upstream: Any) -> pd.DataFrame:
            (job, pairs, prompts_hash, output_bucket, output_prefix), df, bedrock_client, s3_client = _submit(
                context, submit_key, upstream,
            )
            if not pairs:
                context.log.info("BedrockConverseAssetComponent: zero rows, nothing to submit.")
                context.add_output_metadata({"job_arn": dg.MetadataValue.text(""), "prompts_hash": dg.MetadataValue.text(prompts_hash), "status": dg.MetadataValue.text("skipped_empty"), "record_count": dg.MetadataValue.int(0)})
                return pd.DataFrame([{"job_arn": None, "status": "skipped_empty", "record_count": 0}])
            job_arn = job["jobArn"]
            status = job["status"]
            context.add_output_metadata({
                "job_arn": dg.MetadataValue.text(job_arn),
                "batch_job_arn": dg.MetadataValue.text(job_arn),
                "prompts_hash": dg.MetadataValue.text(prompts_hash),
                "status": dg.MetadataValue.text(status),
                "record_count": dg.MetadataValue.int(len(pairs)),
            })
            return pd.DataFrame([{"job_arn": job_arn, "status": status, "record_count": len(pairs)}])

        @dg.asset(
            key=results_key,
            description=self.description or f"Joined results of a Bedrock batch inference job (see {submit_key.to_user_string()}).",
            group_name=self.group_name, owners=self.owners or [], tags=tag_map, kinds=kinds_set,
            ins={"upstream": dg.AssetIn(key=upstream_key)},
        )
        def _results_asset(context: dg.AssetExecutionContext, config: _BedrockBatchResultsConfig, upstream: Any) -> pd.DataFrame:
            job_arn = config.job_arn
            if not job_arn:
                raise ValueError(
                    f"BedrockConverseAssetComponent results asset: no job_arn in run_config. This "
                    f"asset is meant to be materialized by {sensor_name} once the job completes, "
                    "not run directly without a job_arn."
                )
            df = _coerce_upstream_df(upstream)
            bedrock_client = component._get_batch_control_client()
            s3_client = component._get_s3_client()
            job = bedrock_client.get_model_invocation_job(jobIdentifier=job_arn)
            status = job["status"]
            if status not in _BEDROCK_BATCH_TERMINAL_STATUSES:
                raise Exception(f"Bedrock batch inference job {job_arn} is not terminal (status={status!r}). This asset should only run once {sensor_name} confirms completion.")
            if status not in _BEDROCK_BATCH_SUCCESS_STATUSES:
                raise Exception(f"Bedrock batch inference job {job_arn} ended with status={status!r}: {job.get('message')}")

            output_bucket, output_prefix_base = _parse_s3_uri(component.batch_s3_output_uri)
            output_prefix = f"{output_prefix_base}/{asset_name}/" if output_prefix_base else f"{asset_name}/"
            results_df = _parse_completed_batch_job(s3_client, output_bucket, output_prefix)
            merged = _merge_batch_results(df, component.id_column, results_df, component.output_schema)
            context.add_output_metadata({
                "dagster/row_count": dg.MetadataValue.int(len(merged)),
                "row_count": dg.MetadataValue.int(len(merged)),
                "error_count": dg.MetadataValue.int(int(merged["error"].notna().sum())),
            })
            return merged

        default_status = dg.DefaultSensorStatus.RUNNING if self.sensor_default_status == "running" else dg.DefaultSensorStatus.STOPPED
        poll_interval_seconds = self.poll_interval_seconds

        @dg.sensor(
            name=sensor_name,
            asset_selection=[results_key],
            minimum_interval_seconds=self.sensor_minimum_interval_seconds,
            default_status=default_status,
        )
        def _status_sensor(context: dg.SensorEvaluationContext):
            event = context.instance.get_latest_materialization_event(submit_key)
            if not event or not event.asset_materialization:
                return dg.SensorResult(skip_reason=f"No materialization found for {submit_key.to_user_string()}.")
            md = event.asset_materialization.metadata
            job_arn_mv = md.get("job_arn")
            if not job_arn_mv or not job_arn_mv.text:
                return dg.SensorResult(skip_reason=f"Latest materialization of {submit_key.to_user_string()} has no job_arn.")
            job_arn = job_arn_mv.text

            bedrock_client = component._get_batch_control_client()
            try:
                job = bedrock_client.get_model_invocation_job(jobIdentifier=job_arn)
            except Exception as e:
                return dg.SensorResult(skip_reason=f"get_model_invocation_job({job_arn!r}) failed: {e}")
            status = job["status"]
            if status not in _BEDROCK_BATCH_TERMINAL_STATUSES:
                return dg.SensorResult(skip_reason=f"job {job_arn} status={status!r} (not terminal yet).")

            fingerprint = f"{job_arn}|{status}"
            if fingerprint == (context.cursor or ""):
                return dg.SensorResult(skip_reason=f"Already processed {fingerprint}.")

            return dg.SensorResult(
                run_requests=[dg.RunRequest(
                    run_key=fingerprint, asset_selection=[results_key],
                    run_config={"ops": {results_op_name: {"config": {"job_arn": job_arn}}}},
                )],
                cursor=fingerprint,
            )

        return dg.Definitions(assets=[_submit_asset, _results_asset], sensors=[_status_sensor])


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
