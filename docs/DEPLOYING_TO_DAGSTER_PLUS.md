# Deploying these components to Dagster+

Notes from deploying projects built from these templates to Dagster+ Serverless. Hybrid deployments run your
own image, so only the Serverless pins below are Serverless-specific; the rest applies to both.

## Serverless: pins the runtime needs

Serverless puts its OpenTelemetry auto-instrumentation folder (`/otel-auto-instrumentation-python`) **first**
on `sys.path`. Packages in that folder shadow your project's copies, which breaks newer libraries that
expect newer versions:

| Pin | Why | Symptom without it |
|---|---|---|
| `protobuf>=6,<7` | the OTel layer loads protobuf 6.x; newer `grpcio-health-checking` is built for 7 | the code server crash-loops on start |
| `anyio>=4.9,<4.15` | the OTel layer's `typing_extensions` is older; anyio 4.15+ imports `typing_extensions.sentinel` | `ImportError: cannot import name 'sentinel' from 'typing_extensions'` at run time, from anything that imports `mcp` (agents with MCP tools, chat sensors) or other anyio users |

The DCC agent's deploy script adds both. Components that use MCP list the anyio pin in their own
`requirements.txt`, so `dagster-component add` puts it in your `pyproject.toml`.

## Secrets and settings

- Every credential is read from an environment variable named in YAML (`*_env_var` fields). Set them in
  Dagster+ under **Deployment > Environment variables**, scoped to the deployment you deploy to. A
  sensor or schedule that runs before they're set fails on every tick.
- Slack sensors need the bot invited to the channel named by `slack_channel_id` (`/invite @your-bot`).

## State and storage

- Serverless containers have no persistent local disk: anything written to a local path (a networkx graph
  JSON, a DuckDB file, `state_path` files) is gone after the run. Point those at object storage or a
  database (`s3://...`, Postgres, MotherDuck) when another run needs to read them.
- Ingestion components default to dlt's in-memory DuckDB when no `destination` is set. That needs
  `dlt[duckdb]` (their requirements include it) and keeps nothing between runs: set `destination` for data
  you want to keep.

## LLM steps

- Current Claude models always think, and the thinking counts against `max_tokens`. Give `agentic_pipeline`
  `op: extract` steps room: about 16000 for a step that writes a dashboard or report document, at least
  4000 for a small one. A smaller budget cuts the answer off mid-tool-call (the error says so).
- A `strict` extract step (the default) refuses a required boolean field at load time; use `strict: false`
  or a string enum.
