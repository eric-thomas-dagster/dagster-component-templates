"""DagsterWorkflowToolsComponent -- "workflow as tool": WRITE-capable tools over a Dagster
instance for agents. An agent can trigger "materialize these assets" / "run this job" as a real,
synchronous Dagster run -- not a read-only query.

Deliberately a SEPARATE component from `dagster_instance_tools` (read-only): that component's
whole safety story is "tools only call read APIs on the instance" -- bolting a write capability
onto it would silently change that guarantee for every existing user of it. This component is
named and documented so its write capability is obvious before anyone wires it into an agent.

How agents consume it (same shape as dagster_instance_tools, verified against agentic_pipeline in
this repo): `tool_use_loop` / `mcp_call` / `agent_call` obtain tools ONLY from MCP servers (stdio /
http / sse / fastmcp). So this file is BOTH
  1. an importable toolset (`DagsterWorkflowTools`, plus the `DagsterWorkflowToolsComponent` that
     registers it as a Dagster resource), and
  2. a self-contained stdio MCP server: `python -m <dotted.path.to.this.module>` (NOT a bare
     `python component.py` -- materialize_assets/run_job need `__spec__.name`, the real
     importable module path, to reconstruct the job in a step's own subprocess; a bare script
     invocation only ever gets `__name__ == "__main__"` either way and leaves `__spec__` None.
     Reads DAGSTER_HOME.)
See README.md for the exact agentic_pipeline YAML.

Tools: materialize_assets, run_job, launch_job. The first two execute a REAL, synchronous
Dagster run via `dagster.execute_job` (dagster's own documented out-of-process execution
entrypoint -- it does NOT need a live code-server/workspace connection the way
`instance.submit_run` does, which is why this works from a bare script the same way
`dagster_instance_tools` already does for reads) and block until the run finishes. `launch_job`
is the non-blocking alternative -- see its own docstring and the "launch_job" README section for
why it needs a different mechanism (the GraphQL `launchRun` mutation) and a stricter,
per-requester authorization check instead of just the static `allow_jobs` list.
`allow_assets`/`allow_jobs` are hard allow-lists (materializing/running anything outside them is
refused, for all three tools); every triggered run is tagged with
`dagster-community/workflow-tool=true` plus any caller-supplied tags, for audit; every call writes
one audit log line (tool + args, never results, same convention as dagster_instance_tools).

Verified (direct introspection of the installed dagster version this session): `dagster.execute_job`
needs a `ReconstructableJob`, built here via `dagster._core.definitions.reconstruct.
build_reconstructable_job(module, function_name, reconstructable_kwargs=...)` pointing at this
file's own `_reconstruct_job` function -- the string-based reconstruction strategy, since the job
to run is only known at call time (not at Python-decoration time, so plain `dagster.reconstructable`
doesn't apply). An ad-hoc asset-selection job MUST be built via `dagster.define_asset_job(name=...,
selection=...).resolve(asset_graph=...)`, not `Definitions.resolve_implicit_job_def_def_for_assets`
-- the latter returns a job literally named `__ASSET_JOB` (dagster's internal reserved name for the
implicit per-repo asset job), which a real run confirmed `DagsterInvalidDefinitionError`s when
wrapped standalone for reconstruction ("Attempted to provide job called __ASSET_JOB ... reserved
name"). Confirmed working end-to-end against a real two-asset Definitions object and a real
DAGSTER_HOME instance (multiprocess executor, real ASSET_MATERIALIZATION events, RUN_SUCCESS).

`materialize_assets`/`run_job`: `execute_job` blocks synchronously for the whole run's duration
(steps run in subprocesses via the multiprocess executor, but the calling MCP tool call itself
waits) -- there's no built-in timeout, so a long-running job will hold the tool call open for
just as long. This is deliberately NOT "fixed" by making those two non-blocking too -- `launch_job`
is a separate tool, not a mode switch, because it needs its own GraphQL endpoint config and its
own stricter per-requester authorization (see `t_launch_job`'s docstring); it doesn't just swap
`execute_job` for `instance.submit_run` under the hood (confirmed via `instance.submit_run`'s own
signature: it needs a live `BaseWorkspaceRequestContext` this bare script doesn't have -- a real
architectural gap, not something this file papers over). See the README's "launch_job" section.
"""

import json
import logging
import os
import re
import sys
from typing import Any, Callable, Dict, List, Literal, Optional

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


_AUDIT = logging.getLogger("dagster_workflow_tools.audit")

# Same redaction convention as dagster_instance_tools (duplicated, not imported -- no shared files
# across components in this repo): tokens/passwords/Authorization headers/well-known key shapes.
_SECRET_KEY_RE = re.compile(r"(?i)^(.*_)?(password|secret|token|api_key|apikey|auth|credential)s?$")
_REDACTED = "[REDACTED]"
_BLOB_RES = [
    re.compile(r"(?i)\b(?:authorization|bearer)\s*[:=]\s*\S+"),
    re.compile(r"(?i)\b(?:password|passwd|secret|token|api[_-]?key)\s*[:=]\s*\S+"),
    re.compile(r"\b[A-Za-z0-9_-]{24,}\.[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\b"),  # jwt-shaped
    re.compile(r"\b[A-Fa-f0-9]{32,}\b"),  # long hex blob
]


def _blob_sub(m: "re.Match[str]") -> str:
    return _REDACTED


def redact_text(text: Any) -> str:
    s = str(text)
    for pat in _BLOB_RES:
        s = pat.sub(_blob_sub, s)
    return s


def redact_obj(obj: Any, _key: Optional[str] = None) -> Any:
    if isinstance(obj, dict):
        return {k: redact_obj(v, str(k)) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [redact_obj(v, _key) for v in obj]
    if isinstance(obj, str):
        return _REDACTED if _key and _SECRET_KEY_RE.match(_key) else redact_text(obj)
    return obj


class ToolError(Exception):
    pass


def _first_line(s: Any, n: int = 300) -> str:
    line = str(s).splitlines()[0] if str(s).splitlines() else str(s)
    return redact_text(line)[:n]


ALL_TOOLS = ("materialize_assets", "run_job", "launch_job", "ask_agent")

# Which agents a run was asked through, on the run of every asked agent. It keeps agents from asking each other in circles.
ASKED_TAG = "dagster-community/asked-agents"
INPUT_TAG = "agentic/input"  # agentic_pipeline's default run_input_tag
_MAX_ASKED = 5
_ANSWER_KEYS = ("final_answer", "answer", "response", "text")


def _agents(given: Any) -> Dict[str, Dict[str, Any]]:
    """`agents` as {name: {asset_keys, description}}."""
    out: Dict[str, Dict[str, Any]] = {}
    for a in given or []:
        name, keys = str((a or {}).get("name") or "").strip(), (a or {}).get("asset_key") or []
        keys = [str(k).strip() for k in (keys if isinstance(keys, list) else [keys]) if str(k).strip()]
        if not name or not keys:
            raise ValueError(f"every entry of `agents` needs a `name` and an `asset_key`, got {a!r}")
        if "," in name or name in out:
            raise ValueError(f"every entry of `agents` needs its own `name`, without a comma; got {name!r}")
        out[name] = {"asset_keys": keys, "description": str(a.get("description") or "").strip()}
    return out


def _allowed(allow: Optional[List[str]], agents: Dict[str, Any]) -> List[str]:
    """The tools that exist. Without `agents`, `ask_agent` is there only when it was asked for by name."""
    unknown = sorted(set(allow or []) - set(ALL_TOOLS))
    if unknown:
        raise ValueError(f"unknown tool(s) in allow: {unknown}; valid: {list(ALL_TOOLS)}")
    return [t for t in ALL_TOOLS if (t in allow if allow is not None else t != "ask_agent" or agents)]


def _answer_in(metadata: Dict[str, Any]) -> str:
    """What an agent reported as its answer, whichever component it is."""
    found = {k: getattr(v, "value", v) for k, v in metadata.items()}
    key = next((k for k in found if k.endswith("__text")), None) or next((k for k in _ANSWER_KEYS if found.get(k)), None)
    text = found.get(key) if key else None
    # agentic_pipeline shows a step that had nothing to do as {"_skipped": true, ...}
    return "" if text in (None, "_(empty)_") or str(text).startswith('{"_skipped": true') else str(text)


def load_definitions(spec: str) -> "dg.Definitions":
    """`pkg.module` or `pkg.module:attr` (default attr `defs`; a callable is called). Same
    convention as dagster_instance_tools' own `load_definitions` (duplicated, not imported)."""
    if not spec:
        raise ValueError("definitions_module is required for DagsterWorkflowTools (unlike the read-only dagster_instance_tools, a write tool must know which Definitions it's allowed to run).")
    import importlib
    mod_name, _, attr = spec.partition(":")
    obj = getattr(importlib.import_module(mod_name), attr or "defs")
    if callable(obj) and not isinstance(obj, dg.Definitions):
        obj = obj()
    if not isinstance(obj, dg.Definitions):
        raise ValueError(f"{spec!r} did not resolve to dagster.Definitions (got {type(obj).__name__})")
    return obj


def _reconstruct_job(definitions_module: str, job_name: Optional[str], asset_keys: Optional[List[str]]) -> "dg.JobDefinition":
    """The reconstruction target for `build_reconstructable_job` -- called fresh in the executing
    process, never directly by this component's own code. Exactly one of job_name/asset_keys is
    set (validated by the caller)."""
    defs = load_definitions(definitions_module)
    if job_name:
        return defs.resolve_job_def(job_name)
    keys = [dg.AssetKey.from_user_string(k) for k in (asset_keys or [])]
    # NOT Definitions.resolve_implicit_job_def_def_for_assets: that returns a job named
    # __ASSET_JOB, dagster's reserved name for the implicit per-repo asset job, which raises
    # DagsterInvalidDefinitionError ("... reserved name") when wrapped standalone like this.
    job_def = dg.define_asset_job(name="dagster_workflow_tools_materialize", selection=dg.AssetSelection.assets(*keys))
    return job_def.resolve(asset_graph=defs.resolve_asset_graph())


class DagsterWorkflowTools:
    """WRITE tools over a DagsterInstance: materialize_assets / run_job, each a real synchronous
    Dagster run. `call(tool, args)` is the one safe entry point (allow-list, audit, run-tag
    attribution, error shaping); the `t_*` methods are the raw implementations."""

    def __init__(
        self,
        instance: "dg.DagsterInstance",
        *,
        definitions_module: str,
        allow: Optional[List[str]] = None,
        allow_assets: Optional[List[str]] = None,
        allow_jobs: Optional[List[str]] = None,
        default_tags: Optional[Dict[str, str]] = None,
        audit: Optional[Callable[[str], None]] = None,
        graphql_url: Optional[str] = None,
        graphql_api_token_env_var: Optional[str] = None,
        repository_location_name: Optional[str] = None,
        repository_name: str = "__repository__",
        job_owners: Optional[Dict[str, List[str]]] = None,
        requester: Optional[str] = None,
        agents: Optional[List[Dict[str, Any]]] = None,
        asked: Optional[List[str]] = None,
    ):
        self.instance = instance
        self.definitions_module = definitions_module
        self.agents = _agents(agents)
        self.asked = [a for a in (asked or []) if a]  # the agents already being asked on the way here
        self.allow = frozenset(_allowed(allow, self.agents))
        self.allow_assets = frozenset(allow_assets) if allow_assets is not None else None
        self.allow_jobs = frozenset(allow_jobs) if allow_jobs is not None else None
        self.default_tags = dict(default_tags or {})
        self._audit = audit or (lambda line: _AUDIT.info(line))
        # launch_job only -- see t_launch_job's own docstring for why each of these exists.
        self.graphql_url = graphql_url
        self.graphql_api_token_env_var = graphql_api_token_env_var
        self.repository_location_name = repository_location_name
        self.repository_name = repository_name
        self.job_owners = {k: list(v) for k, v in (job_owners or {}).items()}
        self.requester = requester

    def tool_names(self) -> List[str]:
        return [t for t in ALL_TOOLS if t in self.allow]

    def call(self, tool: str, args: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        args = dict(args or {})
        try:
            self._audit(f"dagster_workflow_tools call tool={tool} args={redact_text(json.dumps(args, default=str))[:300]}")
        except Exception:  # an audit sink must never break a call
            pass
        if tool not in ALL_TOOLS:
            return {"error": f"unknown tool {tool!r}; available: {self.tool_names()}"}
        if tool not in self.allow:
            return {"error": f"tool {tool!r} is not enabled (allowed: {self.tool_names()})"}
        try:
            result = getattr(self, f"t_{tool}")(**args)
        except ToolError as e:
            return {"error": redact_text(str(e))}
        except TypeError as e:
            return {"error": f"bad arguments for {tool}: {redact_text(str(e))}"}
        except Exception as e:  # noqa: BLE001 -- surface as data, the agent loop must not crash
            return {"error": f"{tool} failed: {type(e).__name__}: {_first_line(e)}"}
        return redact_obj(result)

    def _run_tags(self, extra: Optional[Dict[str, str]]) -> Dict[str, str]:
        tags = {"dagster-community/workflow-tool": "true", **self.default_tags}
        tags.update({str(k): str(v) for k, v in (extra or {}).items()})
        return tags

    def _execute(self, *, job_name: Optional[str], asset_keys: Optional[List[str]], run_config: Optional[dict], tags: Optional[dict], partition_key: Optional[str]) -> Dict[str, Any]:
        from dagster._core.definitions.reconstruct import build_reconstructable_job

        reconstructable_job = build_reconstructable_job(
            _this_module_name(),
            "_reconstruct_job",
            reconstructable_kwargs={
                "definitions_module": self.definitions_module,
                "job_name": job_name,
                "asset_keys": asset_keys,
            },
        )
        kwargs: Dict[str, Any] = {}
        if partition_key:
            kwargs["run_config"] = run_config
            kwargs["tags"] = {**self._run_tags(tags), "dagster/partition": partition_key}
        else:
            kwargs["run_config"] = run_config
            kwargs["tags"] = self._run_tags(tags)
        result = dg.execute_job(reconstructable_job, instance=self.instance, **kwargs)
        self._last = result
        return {
            "success": bool(result.success),
            "run_id": result.run_id,
            "job_name": job_name or "dagster_workflow_tools_materialize",
            "asset_keys": asset_keys,
        }

    def t_materialize_assets(self, asset_keys: List[str], run_config: Optional[dict] = None, tags: Optional[dict] = None, partition_key: Optional[str] = None) -> Dict[str, Any]:
        """Trigger a real, synchronous materialization of the given asset keys. Blocks until the
        run finishes (or fails) and returns {success, run_id, asset_keys}."""
        if not asset_keys:
            raise ToolError("materialize_assets requires a non-empty asset_keys list")
        if self.allow_assets is not None:
            denied = [k for k in asset_keys if k not in self.allow_assets]
            if denied:
                raise ToolError(f"asset_key(s) not in allow_assets: {denied}")
        return self._execute(job_name=None, asset_keys=asset_keys, run_config=run_config, tags=tags, partition_key=partition_key)

    def t_run_job(self, job_name: str, run_config: Optional[dict] = None, tags: Optional[dict] = None, partition_key: Optional[str] = None) -> Dict[str, Any]:
        """Trigger a real, synchronous run of an existing named job from definitions_module.
        Blocks until the run finishes (or fails) and returns {success, run_id, job_name}."""
        if not job_name:
            raise ToolError("run_job requires job_name")
        if self.allow_jobs is not None and job_name not in self.allow_jobs:
            raise ToolError(f"job {job_name!r} is not in allow_jobs")
        return self._execute(job_name=job_name, asset_keys=None, run_config=run_config, tags=tags, partition_key=partition_key)

    def t_ask_agent(self, agent: str, question: str) -> Dict[str, Any]:
        """Ask another agent of this project a question and wait for its answer. The agent runs as
        its own Dagster run. Returns {answer, agent, run_id}."""
        if agent not in self.agents:
            raise ToolError(f"there is no agent {agent!r} to ask; available: {sorted(self.agents) or 'none yet'}")
        if not str(question or "").strip():
            raise ToolError("ask_agent requires a question")
        if agent in self.asked:
            raise ToolError(f"{agent!r} is already being asked ({' -> '.join(self.asked)}), so asking it again would go in circles. Answer with what you have.")
        if len(self.asked) >= _MAX_ASKED:
            raise ToolError(f"{len(self.asked)} agents are already asking each other, which is the most. Answer with what you have.")
        keys = self.agents[agent]["asset_keys"]
        ran = self._execute(job_name=None, asset_keys=keys, run_config=self._ask_run_config, partition_key=None,
                            tags={INPUT_TAG: str(question), ASKED_TAG: ",".join([*self.asked, agent])})
        result = self._last
        if not ran["success"]:
            why = next((e.step_failure_data.error for e in result.get_step_failure_events() if e.step_failure_data.error), None)
            while why is not None and why.cause is not None:
                why = why.cause
            raise ToolError(f"{agent!r} could not answer: {_first_line(why.message) if why else 'its run failed'} (run {ran['run_id']})")
        made = {m.asset_key: _answer_in(m.metadata) for m in (e.step_materialization_data.materialization for e in result.get_asset_materialization_events())}
        # An agent with several ways through answers on one of them: the last asset that has an answer is it.
        for asset_key in map(dg.AssetKey.from_user_string, reversed(keys)):
            if made.get(asset_key):
                return {"answer": self._whole_answer(asset_key, made[asset_key]), "agent": agent, "run_id": ran["run_id"]}
        raise ToolError(f"{agent!r} finished without an answer. It may be waiting for a person to approve something (run {ran['run_id']})")

    _ask_run_config: Optional[dict] = None

    def _whole_answer(self, asset_key: "dg.AssetKey", shown: str) -> str:
        """Metadata keeps only the start of a long answer. The asset's stored value has all of it, and is
        used only if it starts the same: the agent may have answered someone else in the meantime."""
        if 0 < len(shown) < 2000:
            return shown
        try:
            value = load_definitions(self.definitions_module).load_asset_value(asset_key, instance=self.instance)
        except Exception:  # noqa: BLE001 -- not every agent stores its answer
            value = None
        text = value.get("text") if isinstance(value, dict) else value
        text = text if isinstance(text, str) else ""
        return text if text and text.startswith(shown) else shown

    def _job_owners(self, job_name: str) -> Optional[List[str]]:
        """Who's authorized to launch_job(job_name) -- an explicit `job_owners` entry wins if
        set; otherwise, for a real asset job, the union of `owners` across every asset it
        covers (read live from AssetSpec, same field every asset in this repo already
        declares -- not duplicated into this tool's own config). None (not an empty list) means
        NEITHER source applies -- the job isn't found, isn't asset-backed, and has no explicit
        entry -- which the caller must treat as "cannot authorize," not "owned by no one but
        otherwise fine." An empty list IS meaningful (asset-backed, but no asset in it declares
        an owner, or an explicit job_owners entry of [] on purpose) and still fails closed."""
        if job_name in self.job_owners:
            return list(self.job_owners[job_name])
        try:
            defs = load_definitions(self.definitions_module)
            job_def = defs.resolve_job_def(job_name)
        except Exception:
            return None
        if not job_def.is_asset_job:
            return None
        graph = defs.resolve_asset_graph()
        owners: List[str] = []
        for key in job_def.asset_layer.selected_asset_keys:
            if graph.has(key):
                owners.extend(str(o) for o in (graph.get(key).owners or []))
        return owners

    def _run_url(self, run_id: str) -> Optional[str]:
        if not self.graphql_url:
            return None
        base = self.graphql_url.rsplit("/graphql", 1)[0] if self.graphql_url.endswith("/graphql") else self.graphql_url
        return f"{base.rstrip('/')}/runs/{run_id}"

    def _graphql_launch_run(self, *, job_name: str, run_config: Optional[dict], tags: Optional[dict]) -> Dict[str, Any]:
        """The real, confirmed-to-exist `launchRun` GraphQL mutation (dagster-graphql's
        `GrapheneLaunchRunMutation`, same in OSS and Dagster+) -- chosen over
        `instance.submit_run`/`launch_run` because those need a live
        `BaseWorkspaceRequestContext` this bare MCP server process doesn't have (see this
        component's module docstring); GraphQL just needs an HTTP endpoint."""
        import requests

        query = """
        mutation LaunchRun($executionParams: ExecutionParams!) {
          launchRun(executionParams: $executionParams) {
            __typename
            ... on LaunchRunSuccess { run { runId } }
            ... on PipelineNotFoundError { message }
            ... on InvalidStepError { invalidStepKey }
            ... on InvalidOutputError { stepKey invalidOutputName }
            ... on RunConfigValidationInvalid { errors { message } }
            ... on PythonError { message }
          }
        }
        """
        variables = {
            "executionParams": {
                "selector": {
                    "jobName": job_name,
                    "repositoryName": self.repository_name,
                    "repositoryLocationName": self.repository_location_name,
                },
                "runConfigData": run_config or {},
                "executionMetadata": {"tags": [{"key": str(k), "value": str(v)} for k, v in self._run_tags(tags).items()]},
            }
        }
        headers = {"Content-Type": "application/json"}
        if self.graphql_api_token_env_var:
            token = os.environ.get(self.graphql_api_token_env_var)
            if token:
                headers["Dagster-Cloud-Api-Token"] = token
        resp = requests.post(self.graphql_url, json={"query": query, "variables": variables}, headers=headers, timeout=30)
        resp.raise_for_status()
        body = resp.json()
        if body.get("errors"):
            raise ToolError(f"launchRun GraphQL request error: {redact_text(str(body['errors']))[:500]}")
        result = (body.get("data") or {}).get("launchRun") or {}
        if result.get("__typename") != "LaunchRunSuccess":
            raise ToolError(f"launchRun failed ({result.get('__typename')}): {redact_text(str(result))[:500]}")
        run_id = result["run"]["runId"]
        return {"success": True, "run_id": run_id, "job_name": job_name, "url": self._run_url(run_id)}

    def t_launch_job(self, job_name: str, run_config: Optional[dict] = None, tags: Optional[dict] = None) -> Dict[str, Any]:
        """Launch job_name via the GraphQL launchRun mutation and return {success, run_id,
        job_name, url} IMMEDIATELY -- unlike run_job/materialize_assets, this does NOT wait for
        the run to finish (a chat agent must not hold a tool call open for a long job's whole
        duration). Requires graphql_url + repository_location_name to be configured.

        Authorization happens here, in code, never in the prompt: `requester` is set once per
        MCP server process (DAGSTER_WORKFLOW_TOOLS_REQUESTER env var -- normally populated via a
        `{tag.<key>}` placeholder in the calling agent's own mcp_servers[].env, resolved from a
        trusted run tag, NEVER a tool argument the model could set itself). The requester must
        be a listed owner of job_name (see _job_owners) -- there is no implicit "anyone can
        launch this" default; a job with no discoverable owners can never be launched this way.
        `team:`-prefixed owners never authorize (no Azure AD/Slack/etc. group-membership check),
        same rule as slack_run_request_sensor / teams_run_request_sensor."""
        if not job_name:
            raise ToolError("launch_job requires job_name")
        if self.allow_jobs is not None and job_name not in self.allow_jobs:
            raise ToolError(f"job {job_name!r} is not in allow_jobs")
        if not self.graphql_url or not self.repository_location_name:
            raise ToolError("launch_job requires graphql_url and repository_location_name to be configured on DagsterWorkflowToolsComponent")
        if not self.requester:
            raise ToolError(
                "launch_job has no requester identity -- refusing to launch without knowing who "
                "asked. Set DAGSTER_WORKFLOW_TOOLS_REQUESTER (normally via a '{tag.<key>}' "
                "placeholder in the calling agent's mcp_servers[].env, resolved from a trusted "
                "run tag -- see README)."
            )
        owners = self._job_owners(job_name)
        if owners is None:
            raise ToolError(
                f"job {job_name!r} has no owners configured (not an asset job, and no job_owners "
                f"entry) -- refusing to launch with no one authorized to."
            )
        requester_lower = self.requester.strip().lower()
        if not any(requester_lower == o.lower() for o in owners):
            raise ToolError(f"requester {self.requester!r} is not an owner of job {job_name!r} (owners: {sorted(owners)})")
        return self._graphql_launch_run(job_name=job_name, run_config=run_config, tags=tags)


def _this_module_name() -> str:
    """The module name `build_reconstructable_job` needs to re-import this file in the executing
    process. `__name__` alone is unreliable here: it's literally `"__main__"` both for a bare
    `python component.py` invocation AND for `python -m dotted.path` (confirmed directly -- `-m`
    does NOT give the entry module a real `__name__`, contrary to what you might expect). `
    __spec__.name` is the fix: it holds the real dotted path under `-m` invocation, a normal
    import, AND this repo's own test convention (`importlib.util.spec_from_file_location` +
    `module_from_spec` also sets `__spec__.name` to the loader's synthetic name, confirmed
    directly) -- `__spec__` is only `None` for a truly bare `python component.py` run, which is
    the one case the stdio MCP server genuinely cannot support (see README.md: invoke it with
    `-m`, not as a bare script)."""
    if __spec__ is not None:
        return __spec__.name
    raise RuntimeError(
        "dagster_workflow_tools's stdio MCP server must be run as "
        "`python -m <dotted.path.to.this.module>` (e.g. `python -m "
        "dagster_community_components.assets.ai.dagster_workflow_tools.component`), not "
        "`python component.py` directly -- materialize_assets/run_job need a real importable "
        "module name (available via __spec__.name) to reconstruct the job in a step's own "
        "subprocess. See README.md."
    )


class _McpServerShapeResource(dg.ConfigurableResource):
    """Minimal MCPServerResource-shaped resource (name/type/command/url/env/headers/
    headers_env) -- inlined here rather than imported from resources/mcp_server_resource
    (confirmed not importable: `dagster_community_components.resources...` isn't a real
    submodule path -- the package's lazy __init__.py only exposes *Component classes by
    name, not plain resource/helper classes -- so subclassing it isn't actually available;
    this duck-typed copy is the working equivalent every mcp_servers-aware consumer
    already expects, since none of them import MCPServerResource either, they just call
    `.model_dump()`).

    `env`'s DAGSTER_HOME (and any `live_env_passthrough` names) is deliberately NOT baked
    in at construction time (`build_defs` runs once, at code-location load) -- it's read
    fresh from the environment every time `model_dump()` is actually called instead,
    which happens at run time (when a consuming component resolves this resource to make
    the actual MCP connection). This matters because DAGSTER_HOME (and anything else
    listed) can differ between when a code location loads and when a run later executes.

    MCP's stdio client does NOT inherit the rest of the spawning process's environment
    (only a small, Dagster-unaware safe-list) -- so DAGSTER_HOME alone isn't always
    enough: a Dagster+ agent's own instance config commonly also needs
    DAGSTER_CLOUD_AGENT_LABEL (or other DAGSTER_CLOUD_* vars) to resolve its instance
    class, and the spawned server crashes at startup without them. `live_env_passthrough`
    (set from the component's own `mcp_extra_env_vars` field) is how a user adds those."""

    name: str
    type: Literal["http", "sse", "stdio"] = "stdio"
    command: Optional[List[str]] = None
    url: Optional[str] = None
    env: Optional[Dict[str, str]] = None
    headers: Optional[Dict[str, str]] = None
    headers_env: Optional[Dict[str, str]] = None
    live_env_passthrough: Optional[List[str]] = None

    def model_dump(self, *args, **kwargs):
        dumped = super().model_dump(*args, **kwargs)
        passthrough = dumped.pop("live_env_passthrough", None)
        if dumped.get("type") == "stdio" and passthrough:
            env = dict(dumped.get("env") or {})
            for var_name in passthrough:
                value = os.environ.get(var_name)
                if value:
                    env[var_name] = value
            dumped["env"] = env
        return dumped


class _SlowMcpServerShapeResource(_McpServerShapeResource):
    """The same for a server whose tools take long: an asked agent answers in minutes, not seconds."""

    timeout_seconds: float = 300.0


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


# ── Dagster component: registers the toolset as a resource ──────────────────────────────────────────────────────────
class DagsterWorkflowToolsComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers WRITE-capable Dagster-workflow tools as a resource (default key
    `dagster_workflow_tools`): an agent can trigger a real materialize/run-job, not just inspect.

    Use inside assets/ops: `context.resources.dagster_workflow_tools.call("materialize_assets",
    {"asset_keys": ["orders"]})`. For agentic_pipeline (MCP only) run THIS FILE as the stdio MCP
    server -- see README.md."""

    resource_key: str = Field(default="dagster_workflow_tools", description="Resource key the toolset is registered under")
    definitions_module: str = Field(
        description="Required 'pkg.module[:attr]' that yields the Definitions this tool is allowed to materialize/run (attr defaults to `defs`). Unlike dagster_instance_tools (read-only), a write tool must know its own scope -- there is no 'degrade gracefully without it' mode here.",
    )
    allow: Optional[List[str]] = Field(
        default=None,
        description=f"Hard allow-list of tools (default: all; ask_agent only with `agents`, or when named). Valid: {', '.join(ALL_TOOLS)}.",
    )
    allow_assets: Optional[List[str]] = Field(
        default=None,
        description="Hard allow-list of asset keys materialize_assets may target (default: any asset in definitions_module). Recommended in production -- an agent should materialize specific, intended assets, not anything in the repo.",
    )
    allow_jobs: Optional[List[str]] = Field(
        default=None,
        description="Hard allow-list of job names run_job may target (default: any job in definitions_module).",
    )
    default_tags: Optional[Dict[str, str]] = Field(
        default=None,
        description="Tags merged onto every triggered run, alongside dagster-community/workflow-tool=true (e.g. {'triggered_by': 'support-agent'}) -- for run-tag attribution/audit.",
    )
    agents: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "The agents of this project that may be asked with ask_agent, each {name, asset_key, description}. "
            "The asset is run with the question as its `agentic/input` run tag, which agentic_pipeline puts "
            "where its prompts say {input}, and its answer comes back. The names and descriptions are what a model sees "
            "when it chooses who to ask. asset_key can be a list, in order, for an agent with several ways through: the last "
            "one that has an answer counts. ask_agent exists only when this is set, or when `allow` names it."
        ),
    )
    ask_timeout_seconds: float = Field(
        default=900.0,
        description="mcp_server_resource_key only. How long an agent that asks another one waits for the answer. Used only when `agents` is set.",
    )
    mcp_server_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "If set, ALSO registers a stdio MCP-server-shaped resource (same name/type/command/"
            "env shape as MCPServerResource) under this key, built from this component's own "
            "settings -- python -m this module, with the DAGSTER_WORKFLOW_TOOLS_* env vars set "
            "from definitions_module/allow/allow_assets/allow_jobs/default_tags. DAGSTER_HOME (and "
            "anything listed in mcp_extra_env_vars) is read fresh from the environment at run time "
            "(when a consumer actually resolves this resource), not baked in at component load. "
            "Any mcp_servers-aware component (mcp_tool_call, mcp_tool_picker, the agent components, "
            "agentic_pipeline) can then reference it via server_resource_key instead of "
            "hand-writing an inline command+env entry. Leave unset to skip this -- existing "
            "resource_key-only behavior is unchanged."
        ),
    )
    mcp_extra_env_vars: Optional[List[str]] = Field(
        default=None,
        description=(
            "mcp_server_resource_key only. Extra env var NAMES to copy (their current value, read "
            "fresh every time a consumer resolves the resource -- same run-time timing as "
            "DAGSTER_HOME) from this process into the spawned MCP server's env. MCP's stdio client "
            "does not inherit the rest of the environment, so anything your Dagster instance's own "
            "config needs beyond DAGSTER_HOME -- e.g. a Dagster+ agent's DAGSTER_CLOUD_AGENT_LABEL "
            "-- must be listed here, or the spawned server crashes at startup trying to resolve its "
            "instance. Note: a Dagster+ agent's own DAGSTER_HOME is its own agent process's home, "
            "not necessarily where you want triggered runs to land -- DAGSTER_CLOUD_DEPLOYMENT_NAME "
            "is passed through automatically (no need to list it here) and scopes the agent's "
            "multi-deployment instance down to the one deployment this server launches runs "
            "against; without it, a run submitted from inside a Dagster+ agent fails with "
            "'Organization has multiple deployments, but no deployment specified'."
        ),
    )
    inspection_asset_name: Optional[str] = Field(
        default=None,
        description=(
            "If set, ALSO emits a declare-only asset by this name with the allowed tool names + descriptions as "
            "metadata (tool_names, tool_descriptions, tool_count) -- the toolset is fixed Python code, not a "
            "configurable server, so this never materializes; it just makes the tool list catalog-visible without "
            "a UI having to spawn the MCP server to ask. `allowed_tools` (on agentic_pipeline's tool_use_loop, and "
            "the agent components) matches against '<mcp_servers: entry name>__<tool>' -- for the "
            "mcp_server_resource_key path, that name is whatever `mcp_server_resource_key` itself is set to."
        ),
    )
    graphql_url: Optional[str] = Field(
        default=None,
        description=(
            "GraphQL endpoint for launch_job (e.g. 'http://localhost:3000/graphql' for a local "
            "OSS webserver, or your Dagster+ deployment's GraphQL URL). Required to enable "
            "launch_job -- there is no implicit default, since a Dagster+ URL is always "
            "org/deployment-specific. Leave unset to skip launch_job entirely (materialize_assets/"
            "run_job are unaffected)."
        ),
    )
    connection_resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Dagster+ login in this project (a service_login_resource component). It fills in whichever of these are left empty: graphql_api_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    graphql_api_token_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding a Dagster+ user/API token, sent as the 'Dagster-Cloud-Api-Token' header on the launch_job GraphQL request. Leave unset for a local OSS webserver with no auth configured.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    repository_location_name: Optional[str] = Field(
        default=None,
        description="Code location name launch_job's GraphQL selector targets -- required to enable launch_job (the name this code location is loaded under: dagster_cloud.yaml's 'location_name', or the module/package name for a plain OSS workspace.yaml entry).",
    )
    repository_name: str = Field(
        default="__repository__",
        description="Repository name within that code location, for launch_job's GraphQL selector. '__repository__' (the default) is Dagster's own name for the implicit single repository every plain `Definitions` object becomes (verified directly against dagster-webserver's own buildRepoPathForURL) -- only override if you explicitly built a named @repository.",
    )
    job_owners: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description=(
            "{job_name: [owners]} -- launch_job's authorization source for a job with no asset "
            "metadata to check (a non-asset job, or one you want to authorize separately from its "
            "assets' own owners). An asset job's owners are read LIVE from its own assets' "
            "`owners` catalog metadata instead and don't need an entry here. Same email / "
            "'team:<name>' convention as every owners: field in this repo -- team: entries never "
            "authorize a launch_job call (no group-membership check). A job with neither an "
            "asset-owners source nor an entry here can never be launched via launch_job."
        ),
    )
    requester_template: Optional[str] = Field(
        default=None,
        description=(
            "mcp_server_resource_key only. A template string -- typically '{tag.<key>}', e.g. "
            "'{tag.slack/user}' -- passed through VERBATIM as this spawned server's "
            "DAGSTER_WORKFLOW_TOOLS_REQUESTER env value. This component never resolves the "
            "placeholder itself; the CALLING agent component's own generic {tag.*} substitution "
            "(applied to every mcp_servers[].env value at run time) resolves it from a real run "
            "tag right before spawning the subprocess -- so launch_job's requester identity "
            "always comes from a trusted, server-side source, never a model-settable tool "
            "argument. For an inline (non-shared) mcp_servers entry instead, just set "
            "env.DAGSTER_WORKFLOW_TOOLS_REQUESTER directly in the agent's own YAML -- this field "
            "only matters when sharing this component's own mcp_server_resource_key."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("allow", "allow_assets", "allow_jobs", "mcp_extra_env_vars"), csv=(), tags=("default_tags",))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dagster Workflow Tools', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"graphql_api_token_env_var": "secret_env_var"}, service="Dagster+", key="connection_resource_key")
        allow, agents = list(self.allow) if self.allow else None, self.agents
        enabled = _allowed(allow, _agents(agents))
        definitions_module = self.definitions_module
        allow_assets, allow_jobs, default_tags = self.allow_assets, self.allow_jobs, self.default_tags
        graphql_url, graphql_api_token_env_var = self.graphql_url, self.graphql_api_token_env_var
        repository_location_name, repository_name, job_owners = self.repository_location_name, self.repository_name, self.job_owners

        def _init(init_context):
            instance = init_context.instance or dg.DagsterInstance.get()
            return DagsterWorkflowTools(
                instance, definitions_module=definitions_module, allow=allow,
                allow_assets=allow_assets, allow_jobs=allow_jobs, default_tags=default_tags,
                graphql_url=graphql_url, graphql_api_token_env_var=graphql_api_token_env_var,
                repository_location_name=repository_location_name, repository_name=repository_name,
                job_owners=job_owners, agents=agents,
                # No `requester` here -- the in-process resource_key path is for direct Python
                # usage inside ops/assets, not a per-chat-message identity; launch_job via this
                # path will always refuse (no requester) unless a caller constructs its own
                # DagsterWorkflowTools directly with one. See requester_template for the
                # per-run identity this is meant for instead (the mcp_server_resource_key path).
            )

        res = dg.ResourceDefinition(resource_fn=_init, description="WRITE-capable Dagster workflow tools for agents (materialize_assets/run_job).")
        resources: Dict[str, Any] = {self.resource_key: res}

        if self.mcp_server_resource_key:
            # DAGSTER_HOME (and mcp_extra_env_vars) are deliberately NOT read here
            # (component-load time) -- see _McpServerShapeResource.model_dump(), which
            # reads them fresh at run time instead. Everything else here IS this
            # component's own config, legitimately fixed at build time.
            mcp_env = {
                "DAGSTER_WORKFLOW_TOOLS_DEFINITIONS_MODULE": definitions_module,
            }
            if allow:
                mcp_env["DAGSTER_WORKFLOW_TOOLS_ALLOW"] = ",".join(allow)
            if allow_assets:
                mcp_env["DAGSTER_WORKFLOW_TOOLS_ALLOW_ASSETS"] = ",".join(allow_assets)
            if allow_jobs:
                mcp_env["DAGSTER_WORKFLOW_TOOLS_ALLOW_JOBS"] = ",".join(allow_jobs)
            if default_tags:
                mcp_env["DAGSTER_WORKFLOW_TOOLS_DEFAULT_TAGS"] = json.dumps(default_tags)
            if graphql_url:
                mcp_env["DAGSTER_WORKFLOW_TOOLS_GRAPHQL_URL"] = graphql_url
            if graphql_api_token_env_var:
                mcp_env["DAGSTER_WORKFLOW_TOOLS_GRAPHQL_API_TOKEN_ENV_VAR"] = graphql_api_token_env_var
            if repository_location_name:
                mcp_env["DAGSTER_WORKFLOW_TOOLS_REPOSITORY_LOCATION_NAME"] = repository_location_name
            mcp_env["DAGSTER_WORKFLOW_TOOLS_REPOSITORY_NAME"] = repository_name
            if job_owners:
                mcp_env["DAGSTER_WORKFLOW_TOOLS_JOB_OWNERS"] = json.dumps(job_owners)
            if agents:
                mcp_env["DAGSTER_WORKFLOW_TOOLS_AGENTS"] = json.dumps(agents)
                # Filled in by the asking agent from its own run's tags, like requester_template.
                mcp_env["DAGSTER_WORKFLOW_TOOLS_ASKED"] = "{tag." + ASKED_TAG + "}"
            if self.requester_template:
                # Passed through VERBATIM -- the calling agent's own {tag.*} substitution
                # resolves this placeholder at run time, right before spawning the subprocess
                # (see requester_template's own field description for the full chain).
                mcp_env["DAGSTER_WORKFLOW_TOOLS_REQUESTER"] = self.requester_template
            # sys.executable, not a bare "python" -- a bare "python" resolves via PATH at
            # spawn time, which can land on a different interpreter/virtualenv than the
            # one this code location is actually running under (confirmed by a real
            # deployment: "python" resolved to a venv without this package installed).
            resources[self.mcp_server_resource_key] = (_SlowMcpServerShapeResource if agents else _McpServerShapeResource)(
                name=self.mcp_server_resource_key,
                type="stdio",
                command=[sys.executable, "-m", _this_module_name()],
                env=mcp_env,
                # DAGSTER_CLOUD_DEPLOYMENT_NAME: so main() can scope a Dagster+ agent's own
                # (multi-deployment) instance down to the one deployment this server should
                # launch runs through -- see main()'s ref_for_deployment call below.
                # graphql_api_token_env_var: the NAME is baked into mcp_env above, but the
                # subprocess also needs the real token VALUE live at spawn time, same as
                # DAGSTER_HOME -- this component only knows the token's env var name, never
                # the token itself, so it must be read fresh, not captured at component-load.
                live_env_passthrough=[
                    "DAGSTER_HOME", "DAGSTER_CLOUD_DEPLOYMENT_NAME",
                    *([graphql_api_token_env_var] if graphql_api_token_env_var else []),
                    *(self.mcp_extra_env_vars or []),
                ],
                **({"timeout_seconds": self.ask_timeout_seconds} if agents else {}),
            )

        defs = dg.Definitions(resources=resources)
        if self.inspection_asset_name:
            tool_descriptions = {t: " ".join((getattr(DagsterWorkflowTools, f"t_{t}").__doc__ or "").split()) for t in enabled}
            spec = dg.AssetSpec(
                key=dg.AssetKey.from_user_string(self.inspection_asset_name),
                description="Lists the tools dagster_workflow_tools exposes (fixed Python code, not a configurable server).",
                metadata={
                    "server_name": dg.MetadataValue.text("dagster_workflow_tools"),
                    "tool_count": dg.MetadataValue.int(len(enabled)),
                    "tool_names": dg.MetadataValue.json(sorted(enabled)),
                    "tool_descriptions": dg.MetadataValue.json(tool_descriptions),
                    "dagster.observability_type": "external",
                },
            )
            defs = dg.Definitions.merge(defs, dg.Definitions(assets=[spec]))
        return defs


# ── stdio MCP server entrypoint:  python -m <dotted.path.to.this.module>  (reads DAGSTER_HOME) ──────────────────────
# NOT `python component.py` directly -- see _this_module_name's docstring: a step's own tool call
# needs __spec__.name (the real importable module path) to reconstruct its job in a subprocess,
# and a bare script invocation never has that (__spec__ is None either way).
def build_mcp_server(tools: DagsterWorkflowTools):
    """MCP server (official `mcp` package) exposing exactly the allowed tools. Works on mcp 1.x and 2.x
    (same compat shim as dagster_instance_tools' own build_mcp_server)."""
    try:  # mcp 2.x renamed FastMCP -> MCPServer (mcp.server.fastmcp now raises ModuleNotFoundError)
        from mcp.server.mcpserver import MCPServer as _Server
    except ImportError:  # mcp 1.x
        from mcp.server.fastmcp import FastMCP as _Server

    try:  # the SDK's own ToolError, not this module's -- see _mcp_call below for why that distinction matters.
        from mcp.server.mcpserver.exceptions import ToolError as _SdkToolError  # mcp 2.x (confirmed live, 2.3.0)
    except ImportError:
        from mcp.server.fastmcp.exceptions import ToolError as _SdkToolError  # mcp 1.x (stable FastMCP API, not live-verified here)

    mcp = _Server("dagster-workflow-tools")
    allowed = set(tools.tool_names())

    def _tool(fn):
        if fn.__name__ in allowed:
            mcp.tool()(fn)
        return fn

    def _mcp_call(name: str, args: Dict[str, Any]) -> Dict[str, Any]:
        """tools.call() never raises (see DagsterWorkflowTools.call) -- a bad-arguments or dispatch failure
        comes back as a plain {"error": ...} dict, which the MCP transport would otherwise hand back as a
        NORMAL (isError=False) tool result indistinguishable from success. Re-raising here lets the `mcp`
        package's own exception handling (both fastmcp 1.x and mcp.server.mcpserver 2.x catch any exception
        from a registered tool function and turn it into a real isError=True CallToolResult) make the failure
        visible to whatever's counting failed calls in the agent loop. MUST be the SDK's own ToolError
        (_SdkToolError), not this module's ToolError (defined above, raised by the t_* methods): the SDK's
        tool dispatch (mcp/server/mcpserver/tools/base.py `Tool.run`) only keeps a raised exception's own
        message when it recognizes the exception as ITS OWN ToolError/ResourceError -- anything else
        (including this module's same-named ToolError class) is treated as an unexpected crash and replaced
        with a generic 'Error executing tool <name>' before it reaches the client, throwing away the reason
        the agent needs to act on."""
        result = tools.call(name, args)
        if isinstance(result, dict) and "error" in result:
            raise _SdkToolError(result["error"])
        return result

    @_tool
    def materialize_assets(asset_keys: List[str], run_config: Optional[dict] = None, tags: Optional[dict] = None, partition_key: Optional[str] = None) -> dict:
        """Trigger a real, synchronous materialization of the given asset keys (blocks until the run finishes). Returns {success, run_id, asset_keys}."""
        return _mcp_call("materialize_assets", {"asset_keys": asset_keys, "run_config": run_config, "tags": tags, "partition_key": partition_key})

    @_tool
    def run_job(job_name: str, run_config: Optional[dict] = None, tags: Optional[dict] = None, partition_key: Optional[str] = None) -> dict:
        """Trigger a real, synchronous run of an existing named job (blocks until the run finishes). Returns {success, run_id, job_name}."""
        return _mcp_call("run_job", {"job_name": job_name, "run_config": run_config, "tags": tags, "partition_key": partition_key})

    @_tool
    def launch_job(job_name: str, run_config: Optional[dict] = None, tags: Optional[dict] = None) -> dict:
        """Launch a named job and return {success, run_id, job_name, url} IMMEDIATELY -- does NOT wait for the run to finish. Requires the caller be a listed owner of the job (checked in code; see README)."""
        return _mcp_call("launch_job", {"job_name": job_name, "run_config": run_config, "tags": tags})

    if "ask_agent" in allowed:
        who = "\n".join(f"- {name}: {a['description']}" if a["description"] else f"- {name}" for name, a in tools.agents.items())

        def ask_agent(agent: str, question: str) -> dict:
            return _mcp_call("ask_agent", {"agent": agent, "question": question})

        mcp.tool(description="Ask another agent a question and wait for its answer. It sees only the question, so put everything it needs to know in it. "
                             "Returns {answer, agent, run_id}. " + (f"The agents you can ask:\n{who}" if who else "There is no agent to ask yet."))(ask_agent)

    return mcp


def main(argv: Optional[List[str]] = None) -> None:
    """Env: DAGSTER_HOME (required), DAGSTER_WORKFLOW_TOOLS_DEFINITIONS_MODULE (required),
    DAGSTER_WORKFLOW_TOOLS_ALLOW (csv), DAGSTER_WORKFLOW_TOOLS_ALLOW_ASSETS (csv),
    DAGSTER_WORKFLOW_TOOLS_ALLOW_JOBS (csv), DAGSTER_WORKFLOW_TOOLS_DEFAULT_TAGS (JSON object) --
    this last one is what DagsterWorkflowToolsComponent's mcp_server_resource_key path sets so the
    MCP-server entrypoint has the same default_tags the in-process resource_key path gets.
    DAGSTER_CLOUD_DEPLOYMENT_NAME (optional) -- set this on a Dagster+ agent so runs launch
    against the right deployment; see below.

    ask_agent only: DAGSTER_WORKFLOW_TOOLS_AGENTS (JSON [{name, asset_key, description}]) and _ASKED (the
    agents already being asked, comma-separated; filled in from the calling run's own tag).

    launch_job only: DAGSTER_WORKFLOW_TOOLS_GRAPHQL_URL, _GRAPHQL_API_TOKEN_ENV_VAR (the NAME of
    a separate env var holding the real token), _REPOSITORY_LOCATION_NAME, _REPOSITORY_NAME
    (default '__repository__'), _JOB_OWNERS (JSON {job_name: [owners]}), and _REQUESTER -- the
    per-run requester identity, normally set by the CALLING agent's own {tag.<key>} substitution
    (see requester_template), not a static value for this process's whole lifetime in the way the
    other env vars here are."""
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(message)s")  # stdout is the MCP channel
    if not os.environ.get("DAGSTER_HOME"):
        raise SystemExit("DAGSTER_HOME must point at the Dagster instance directory (the one with dagster.yaml)")
    definitions_module = os.environ.get("DAGSTER_WORKFLOW_TOOLS_DEFINITIONS_MODULE")
    if not definitions_module:
        raise SystemExit("DAGSTER_WORKFLOW_TOOLS_DEFINITIONS_MODULE must be set (e.g. 'my_project.defs:defs')")
    allow_env = os.environ.get("DAGSTER_WORKFLOW_TOOLS_ALLOW")
    allow = [t.strip() for t in allow_env.split(",") if t.strip()] if allow_env else None
    allow_assets_env = os.environ.get("DAGSTER_WORKFLOW_TOOLS_ALLOW_ASSETS")
    allow_assets = [t.strip() for t in allow_assets_env.split(",") if t.strip()] if allow_assets_env else None
    allow_jobs_env = os.environ.get("DAGSTER_WORKFLOW_TOOLS_ALLOW_JOBS")
    allow_jobs = [t.strip() for t in allow_jobs_env.split(",") if t.strip()] if allow_jobs_env else None
    default_tags_env = os.environ.get("DAGSTER_WORKFLOW_TOOLS_DEFAULT_TAGS")
    default_tags = json.loads(default_tags_env) if default_tags_env else None
    job_owners_env = os.environ.get("DAGSTER_WORKFLOW_TOOLS_JOB_OWNERS")
    job_owners = json.loads(job_owners_env) if job_owners_env else None

    agents_env = os.environ.get("DAGSTER_WORKFLOW_TOOLS_AGENTS")
    asked = os.environ.get("DAGSTER_WORKFLOW_TOOLS_ASKED") or ""

    instance = dg.DagsterInstance.get()
    deployment_name = os.environ.get("DAGSTER_CLOUD_DEPLOYMENT_NAME")
    if deployment_name and hasattr(instance, "ref_for_deployment"):
        # dg.DagsterInstance.get() inside a Dagster+ agent's own process builds the AGENT's
        # instance -- which serves every deployment the agent manages, not any one of them --
        # so execute_job's run submission fails with "Organization has multiple deployments,
        # but no deployment specified". ref_for_deployment(name) scopes it to the one
        # deployment this server should actually launch runs through.
        instance = dg.DagsterInstance.from_ref(instance.ref_for_deployment(deployment_name))

    tools = DagsterWorkflowTools(
        instance,
        definitions_module=definitions_module,
        allow=allow, allow_assets=allow_assets, allow_jobs=allow_jobs, default_tags=default_tags,
        graphql_url=os.environ.get("DAGSTER_WORKFLOW_TOOLS_GRAPHQL_URL"),
        graphql_api_token_env_var=os.environ.get("DAGSTER_WORKFLOW_TOOLS_GRAPHQL_API_TOKEN_ENV_VAR"),
        repository_location_name=os.environ.get("DAGSTER_WORKFLOW_TOOLS_REPOSITORY_LOCATION_NAME"),
        repository_name=os.environ.get("DAGSTER_WORKFLOW_TOOLS_REPOSITORY_NAME", "__repository__"),
        job_owners=job_owners,
        requester=os.environ.get("DAGSTER_WORKFLOW_TOOLS_REQUESTER") or None,
        agents=json.loads(agents_env) if agents_env else None,
        # Still "{tag....}" when the calling run has no such tag: nobody asked it.
        asked=[] if asked.startswith("{tag.") else asked.split(","),
    )
    build_mcp_server(tools).run(transport="stdio")


if __name__ == "__main__":
    main()
