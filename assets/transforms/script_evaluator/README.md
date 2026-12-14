# `ScriptEvaluatorComponent`

Runs a customer-authored transform script against each row (`mode: record`) or the whole
batch at once (`mode: batch`) of an upstream DataFrame — the Dagster analog of StreamSets'
Groovy/JavaScript/Jython Script Evaluator processor.

## Security model — read this before pointing this at untrusted script content

This component executes **arbitrary code a script author wrote**. It is not a security
sandbox against a malicious author:

- **`language: javascript`** runs inside QuickJS (`quickjs-ng`), which has no filesystem,
  network, process, or module-loading bindings by construction — there is nothing for a JS
  script to reach outside its own data. A real, verified `set_time_limit`/`set_memory_limit`
  backstop is enforced (confirmed directly: an infinite `while(true){}` loop is interrupted at
  the configured limit, not just documented-but-unenforced).
- **`language: jython`** runs real CPython in a separate OS subprocess (never in the Dagster
  run's own process), with a hard wall-clock timeout (`timeout_seconds`) enforced by
  terminating the subprocess if it doesn't return in time. This gives process isolation and a
  DoS backstop — it does **not** prevent a script from reading environment variables, the
  filesystem, or network access available to that subprocess's user. Treat script content with
  the same trust level you'd give any other custom code you deploy.

- **`language: groovy`** shells out to a system-installed `groovy` CLI (and JVM) via a small,
  fixed Groovy driver script, one subprocess per materialization, with the same
  `timeout_seconds` wall-clock backstop as jython mode (enforced directly on the `groovy`
  subprocess call, so a timeout can't orphan a hung JVM). **Not pip-installable** — unlike this
  registry's PySpark/Snowpark pipeline components (which bundle their own JVM/driver via a plain
  `pip install`), Groovy needs a system-level JVM *and* a separately-installed Groovy
  distribution. Install it yourself before using this mode (e.g. `brew install groovy` on
  macOS, which also installs a JVM) — `build_defs` raises a clear `ImportError` at
  definition-load time if the `groovy` binary isn't found on `PATH`. Same trust model as jython:
  no sandboxing, treat script content like any other custom code you deploy.

## Jython mode semantics (matched to the real StreamSets engine)

- Record fields that are lists/dicts are exposed as **Java-collection-style objects**:
  `.add(x)` / `.get(i)` / `.size()` (not Python `list.append`/`[]`/`len()`) for list fields,
  `.put(k, v)` / `.get(k)` / `.containsKey(k)` (not Python dict `[]`/`in`) for map fields.
  `list.push(...)` does **not** exist in this semantic and is deliberately not implemented —
  confirmed by a test that asserts it raises.
- Integer division (`/` on two ints) **floors**, matching Jython/Python 2 — implemented via an
  AST rewrite (every `ast.Div` becomes a call to a helper that checks operand types **at
  runtime**, not a static guess at parse time), so it's correct regardless of what types a
  variable actually holds when division runs. Division involving a float still true-divides.

## JavaScript mode semantics

Standard JS: `/` always true-divides (no floor), objects/arrays use normal JS syntax
(`record.c = record.a + record.b`, `list.push(...)`).

## Groovy mode semantics

`record`/`records` are **real `java.util.Map`/`List` objects** (parsed by Groovy's own
`JsonSlurper`), so both dot/bracket syntax (`record.foo`, `record['foo']`) *and* Java
collection methods (`.get()`/`.put()`/`.containsKey()`/`.add()`) work natively — unlike jython
mode, no `JMap`/`JList` emulation shim is needed here. `/` uses Groovy's own real semantics:
Integer/Integer division promotes to a `BigDecimal` (e.g. `7 / 2 == 3.5`), which is **different
from Jython's floor division** — that's genuine Groovy behavior, not something normalized to
match jython mode.

## SnapLogic ScriptHook mode (mode: script_hook)

Runs a SnapLogic Script Snap script unchanged. The script assigns `hook` (an object with `execute()`) and reads rows with `input.hasNext()` / `input.next()`, writes them with `output.write(in_doc, out_doc)`, rejects them with `error.write(in_doc, err_doc)` and logs with `log.info/warn/error/debug` (SLF4J `{}` placeholders work). `from com.snaplogic.scripting.language import ScriptHook` and `from java.util import HashMap, ArrayList` resolve to stand-ins (JavaScript: `importPackage(...)`, `new com.snaplogic.scripting.language.ScriptHook(impl)` and `new java.util.HashMap()` work).

- Languages: `jython` (CPython 3 in the subprocess, so Python 2-only syntax such as `print "x"` must be updated) and `javascript` (QuickJS). Groovy is rejected.
- Rows passed to `output.write` become the asset's rows. `error.write` documents go to the `errors_sample` metadata (with the input row index). Log lines go to the Dagster run log.
- `init_script` / `destroy_script` are not used. `userParams`, `state` and `events` work as in the other modes.

### `run_script_hook`: the same runner, from your own op

```python
from dagster_community_components import ScriptEvaluatorComponent

output_docs, error_docs = ScriptEvaluatorComponent.run_script_hook("python", script, docs, user_params={"env": "prod"}, log=context.log)
```

`run_script_hook(language, script, docs, user_params=None, *, state=None, on_script_error="record_error",
timeout_seconds=60.0, memory_limit_mb=64, log=None) -> (output_docs, error_docs)` runs a ScriptHook script the way
`mode: script_hook` does (one isolated subprocess, hard timeout). `language` is `jython` / `python` or
`javascript`; `docs` is a list of dicts or a DataFrame. `output_docs` are the documents passed to `output.write`;
`error_docs` are the documents passed to `error.write`, plus one `{"error": "<Type>: <message>"}` document when the
script raises (with `on_script_error="fail"` it raises instead). `log` (e.g. `context.log`) receives the script's
log lines.

## Shared primitives (all languages)

- **`userParams`** — a plain dict (JMap in Jython, a plain JS object in JavaScript, a real
  `Map` in Groovy) from the `user_params` config field.
- **`state`** — persisted across **runs** (not just batches) via a small local JSON file at
  `state_path`, the same pattern `s3_monitor` already uses for its dynamic-partition pruning
  state. Leave `state_path` unset and `state` starts empty every run with no persistence.
- **`init_script`** runs once before the first record/batch; **`destroy_script`** runs once
  after the last. Both optional.
- **Events**: a script can call `events.add({...})` (Jython, Groovy) / `events.push({...})`
  (JavaScript) to emit an out-of-band event dict. These surface in this asset's
  `MaterializeResult` metadata (`events_sample`), not as a second physical Dagster output —
  this repo has no existing multi-output-asset precedent for transform components, so rich
  metadata on one asset is the convention followed here.
- **`on_script_error: record_error`** (default) catches a script exception per record (`mode:
  record`) or for the whole batch (`mode: batch`) and records it in metadata (`errors_sample`)
  instead of failing the run. **`on_script_error: fail`** re-raises immediately.

## Example

```yaml
type: dagster_community_components.ScriptEvaluatorComponent
attributes:
  asset_name: enriched_orders
  upstream_asset_key: raw_orders
  language: jython
  mode: record
  script: |
    record.put("total", record.get("price") * record.get("qty"))
    if record.get("total") > 1000:
        record.put("tier", "gold")
    state.put("count", state.get("count", 0) + 1)
  state_path: ./script_evaluator_state.json
  on_script_error: record_error
  timeout_seconds: 60
```

```yaml
type: dagster_community_components.ScriptEvaluatorComponent
attributes:
  asset_name: enriched_orders_js
  upstream_asset_key: raw_orders
  language: javascript
  mode: batch
  script: |
    for (const r of records) {
      r.total = r.price * r.qty;
    }
  timeout_seconds: 30
```

```yaml
type: dagster_community_components.ScriptEvaluatorComponent
attributes:
  asset_name: enriched_orders_groovy
  upstream_asset_key: raw_orders
  language: groovy
  mode: record
  script: |
    record.total = record.price * record.qty
    if (record.total > 1000) {
      record.tier = 'gold'
    }
    state.count = (state.count ?: 0) + 1
  state_path: ./script_evaluator_state.json
  on_script_error: record_error
  timeout_seconds: 60
```

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Output Dagster asset name |
| `language` | `Literal['jython', 'javascript', 'groovy']` | jython: real CPython in a subprocess, with a Java-collection emulation shim and Jython-style integer division. javascript: QuickJS (quickjs-ng) -- no filesystem/network/process access by construction. groovy: shells out… _(full docs in schema.json + component README)_ |
| `script` | `str` | The transform script body. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `timeout_seconds` | `float` | `60.0` | Hard wall-clock timeout for the WHOLE materialization's script execution (not per record) -- the subprocess is terminated if it doesn't finish in time. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group |
| `owners` | `List[str]` | — | Asset owners |
| `tags` | `Dict[str, str]` | — | Asset tags |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `mode` | `Literal['record', 'batch', 'script_hook']` | `"record"` | record: script runs once per row, sees `record` (a dict, or Java-collection-wrapped for Jython). batch: script runs once, sees `records` (a list of all rows this materialization is processing). script_hook: a SnapLogic S… _(full docs in schema.json + component README)_ |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `upstream_asset_key` | `Union[str, List[str]]` | — | Upstream asset providing the input DataFrame |
| `init_script` | `str` | — | Runs once before the first record/batch. |
| `destroy_script` | `str` | — | Runs once after the last record/batch. |
| `user_params` | `Dict[str, Any]` | — | Exposed to the script as `userParams` (a dict/JMap). |
| `state_path` | `str` | — | Where `state` is persisted across RUNS as JSON (same pattern as s3_monitor's dynamic-partition pruning state). Unset: state starts empty every run and isn't persisted. |
| `on_script_error` | `Literal['record_error', 'fail']` | `"record_error"` | record_error: a script exception is caught per record (mode: record) or for the whole batch (mode: batch) and recorded in this asset's metadata; the run continues. fail: the exception propagates and fails the run. |
| `javascript_memory_limit_mb` | `int` | `64` | QuickJS heap limit in MB (javascript mode only) -- a real, enforced backstop, not documentation-only (verified: an infinite loop is interrupted at the configured limit). |

[//]: # (FIELDS:END)
