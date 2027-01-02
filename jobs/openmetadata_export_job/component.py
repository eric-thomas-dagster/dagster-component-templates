"""OpenMetadataExportJobComponent.

Op-shaped job that walks the live asset graph and pushes lineage +
metadata to OpenMetadata's REST API. Self-contained — no shared
helpers; duplicates the asset-graph walk + OpenMetadata push logic
inline so the file works dropped into any Dagster project as-is.

Complements (does not replace) the asset-shaped `lineage_to_openmetadata`
sink. The asset version requires a `lineage_graph_extractor` +
`lineage_graph` + `lineage_to_openmetadata` 3-asset chain, materialized
on its own schedule. This job is a single op that does the whole thing
in one tick — useful for teams that want a job-shaped, schedulable
"export Dagster lineage to my OpenMetadata catalog" without adding
three new assets to their graph.
"""

import hashlib
import json
import os
import time
from typing import Any, Dict, List, Optional, Set

import dagster as dg
from pydantic import Field


# ── asset-graph walk ─────────────────────────────────────────────────────
def _build_payload_from_repo(repo_def) -> Dict[str, Any]:
    """Walk the live asset graph and produce a canonical lineage payload.

    Mirrors lineage_graph_extractor's _build_payload_from_repo so this
    component stays self-contained.
    """
    asset_graph = repo_def.asset_graph
    all_keys = list(asset_graph.toposorted_asset_keys)

    nodes: List[Dict[str, Any]] = []
    edges: List[Dict[str, str]] = []

    for key in all_keys:
        node = asset_graph.get(key)
        key_str = key.to_user_string()

        # JSON-safe metadata (drop dagster-internal namespaces, stringify the rest)
        raw_metadata = node.metadata or {}
        safe_metadata: Dict[str, Any] = {}
        for k, v in raw_metadata.items():
            if k.startswith(("dagster_dbt/", "dagster/")):
                continue
            try:
                json.dumps(v)
                safe_metadata[k] = v
            except Exception:
                safe_metadata[k] = str(v)

        nodes.append({
            "asset_key": key.path,
            "asset_key_string": key_str,
            "group": node.group_name,
            "kinds": sorted(node.kinds) if node.kinds else [],
            "description": (node.description or "")[:500],
            "metadata": safe_metadata,
        })
        for parent_key in node.parent_keys:
            edges.append({
                "upstream": parent_key.to_user_string(),
                "downstream": key_str,
            })

    return {
        "source_system": {
            "dagster_ui_url": os.environ.get("DAGSTER_UI_URL", ""),
            "deployment": os.environ.get("DAGSTER_DEPLOYMENT", ""),
        },
        "sync_metadata": {
            "synced_at": time.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "source": "dagster_asset_graph",
            "total_nodes": len(nodes),
            "total_edges": len(edges),
        },
        "nodes": nodes,
        "edges": edges,
    }


def _hash_structural(payload: Dict[str, Any]) -> str:
    structural = json.dumps(
        {"nodes": payload["nodes"], "edges": payload["edges"]},
        sort_keys=True,
    )
    return hashlib.sha256(structural.encode()).hexdigest()[:16]


# ── OpenMetadata transform + push (mirrors lineage_to_openmetadata sink) ──
def _safe_part(name: str) -> str:
    """OpenMetadata FQN parts must be ASCII-safe."""
    if not name:
        return "default"
    out = []
    for ch in name:
        if ch.isalnum() or ch in "_-":
            out.append(ch)
        else:
            out.append("_")
    return "".join(out) or "default"


def _build_plan(payload: dict, service_name: str, database_name: str) -> dict:
    """Walk the payload and emit a plan of OpenMetadata entities +
    lineage edges to push."""
    ss = payload.get("source_system", {})
    ui_url = ss.get("dagster_ui_url", "")
    deployment = ss.get("deployment", "")

    svc_part = _safe_part(service_name)
    db_part = _safe_part(database_name)
    service_fqn = svc_part
    database_fqn = f"{svc_part}.{db_part}"

    schemas_seen: Set[str] = set()
    schemas: List[dict] = []
    tables: List[dict] = []
    table_fqn_by_key: Dict[str, str] = {}

    for node in payload["nodes"]:
        key_str = node["asset_key_string"]
        group = node.get("group") or "default"
        schema_part = _safe_part(group)
        table_part = _safe_part(key_str)

        schema_fqn = f"{svc_part}.{db_part}.{schema_part}"
        table_fqn = f"{schema_fqn}.{table_part}"
        table_fqn_by_key[key_str] = table_fqn

        if schema_part not in schemas_seen:
            schemas_seen.add(schema_part)
            schemas.append({"name": schema_part, "database_fqn": database_fqn})

        external_url = ""
        if ui_url and node.get("asset_key"):
            external_url = f"{ui_url.rstrip('/')}/assets/{'/'.join(node['asset_key'])}"

        # OpenMetadata Table.columns requires at least one column; emit
        # one synthetic "_value" column when the asset has no schema.
        # Real schema-bearing assets get one column per metadata key.
        raw_metadata = node.get("metadata") or {}
        columns: List[dict] = []
        for k, v in raw_metadata.items():
            columns.append({
                "name": _safe_part(k),
                "dataType": "STRING",
                "description": f"From Dagster metadata: {k}",
            })
        if not columns:
            columns = [{"name": "_value", "dataType": "STRING"}]

        tables.append({
            "name": table_part,
            "schema_fqn": schema_fqn,
            "description": node.get("description") or "",
            "external_url": external_url,
            "columns": columns,
            "tags_props": {
                "dagster_group": group,
                "dagster_kinds": ",".join(node.get("kinds") or []),
                "dagster_deployment": deployment,
                "dagster_asset_key": key_str,
            },
        })

    edges: List[dict] = []
    for edge in payload["edges"]:
        u_fqn = table_fqn_by_key.get(edge["upstream"])
        d_fqn = table_fqn_by_key.get(edge["downstream"])
        if not (u_fqn and d_fqn):
            continue
        edges.append({"from_fqn": u_fqn, "to_fqn": d_fqn})

    return {
        "service": {"name": svc_part, "fqn": service_fqn},
        "database": {"name": db_part, "service_fqn": service_fqn, "fqn": database_fqn},
        "schemas": schemas,
        "tables": tables,
        "edges": edges,
    }


def _push(log, plan: dict, base_url: str, token_env: str, verify_ssl: bool):
    """Push the plan to OpenMetadata. Each PUT is idempotent (upsert).

    Order matters: service → database → schemas → tables → lineage edges.
    """
    import requests

    token = os.environ.get(token_env)
    if not token:
        raise RuntimeError(f"Missing {token_env} environment variable")
    base = base_url.rstrip("/")
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }

    def _put(path: str, body: dict, label: str):
        url = f"{base}/api/v1/{path}"
        resp = requests.put(url, json=body, headers=headers, timeout=30, verify=verify_ssl)
        if not resp.ok:
            raise RuntimeError(
                f"OpenMetadata PUT {path} failed ({resp.status_code}) for {label}: {resp.text[:300]}"
            )

    # 1. Database service. OpenMetadata requires a concrete serviceType;
    # MySQL is a stable choice that renders cleanly in the UI. The
    # displayName makes the Dagster origin obvious.
    _put(
        "services/databaseServices",
        {
            "name": plan["service"]["name"],
            "displayName": "Dagster",
            "serviceType": "Mysql",
            "connection": {"config": {"type": "Mysql"}},
        },
        f"service {plan['service']['name']}",
    )

    # 2. Database.
    _put(
        "databases",
        {
            "name": plan["database"]["name"],
            "service": plan["database"]["service_fqn"],
        },
        f"database {plan['database']['name']}",
    )

    # 3. Schemas.
    for s in plan["schemas"]:
        _put(
            "databaseSchemas",
            {"name": s["name"], "database": s["database_fqn"]},
            f"schema {s['name']}",
        )

    # 4. Tables.
    for t in plan["tables"]:
        body = {
            "name": t["name"],
            "databaseSchema": t["schema_fqn"],
            "description": t["description"],
            "columns": t["columns"],
        }
        if t.get("external_url"):
            body["sourceUrl"] = t["external_url"]
        if t.get("tags_props"):
            body["extension"] = t["tags_props"]
        _put("tables", body, f"table {t['name']}")

    # 5. Lineage edges.
    for e in plan["edges"]:
        _put(
            "lineage",
            {
                "edge": {
                    "fromEntity": {"id": e["from_fqn"], "type": "table"},
                    "toEntity": {"id": e["to_fqn"], "type": "table"},
                }
            },
            f"lineage {e['from_fqn']} -> {e['to_fqn']}",
        )

    log.info(
        f"OpenMetadata: ensured 1 service, 1 db, {len(plan['schemas'])} schemas, "
        f"{len(plan['tables'])} tables, {len(plan['edges'])} lineage edges"
    )


# ── component ────────────────────────────────────────────────────────────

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


class OpenMetadataExportJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Op-shaped job that walks the asset graph and pushes lineage +
    metadata to OpenMetadata.

    On each run, the op:
      1. Walks the live asset graph (current code location).
      2. Builds an OpenMetadata plan (service → database → schemas →
         tables → lineage edges).
      3. PUTs each entity idempotently to `{catalog_url}/api/v1/...`.

    Pair with `schedule:` for a recurring catalog sync, or trigger
    manually when the asset graph changes meaningfully.
    """

    job_name: str = Field(description="Dagster job name")
    schedule: Optional[str] = Field(default=None, description="Cron schedule (None = manual / sensor-triggered).")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Dagster job tags")

    # OpenMetadata destination
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of an OpenMetadata login in this project (a service_login_resource component). It fills in whichever of these are left empty: catalog_url, api_token_env.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    catalog_url: str = Field(
        default="https://openmetadata.example.com",
        description="OpenMetadata host (e.g. https://openmetadata.acme.com). /api/v1/... is appended.",
    )
    api_token_env: str = Field(
        default="OPENMETADATA_API_TOKEN",
        description="Env var holding the JWT bearer token. Generate one in OpenMetadata under Settings → Bots.",
    )
    service_name: str = Field(
        default="dagster",
        description="OpenMetadata DatabaseService name to ensure-exist + parent the asset graph under.",
    )
    database_name: str = Field(
        default="default",
        description="OpenMetadata Database name under the service.",
    )
    verify_ssl: bool = Field(
        default=True,
        description="Verify TLS cert. Set False for self-signed dev OpenMetadata.",
    )

    # Behavior
    only_export_on_change: bool = Field(
        default=True,
        description=(
            "If True, hash the structural payload and skip the push when the hash "
            "matches the previous run's. Stored as job-tag metadata on the run."
        ),
    )
    fail_on_catalog_error: bool = Field(
        default=True,
        description=(
            "If True, an unreachable / errored catalog fails the run. Default True — "
            "OpenMetadata PUTs are idempotent so failure usually indicates a real "
            "config issue worth surfacing rather than silently retrying next tick."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Open Metadata Export Job', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"catalog_url": "base_url", "api_token_env": "secret_env_var"}, service="OpenMetadata")
        _self = self

        @dg.op(name=f"{self.job_name}_op")
        def _walk_and_push(context: dg.OpExecutionContext):
            # Walk the live asset graph from the current code location.
            repo = getattr(context, "repository_def", None)
            if repo is None:
                raise RuntimeError(
                    "context.repository_def is unavailable — this job must run inside "
                    "a loaded code location."
                )
            payload = _build_payload_from_repo(repo)
            payload_hash = _hash_structural(payload)

            # Change-detection: skip when the structural hash matches the
            # previous successful run (stored as a run tag).
            if _self.only_export_on_change:
                last_hash = None
                try:
                    runs = context.instance.get_runs(
                        filters=dg.RunsFilter(
                            job_name=_self.job_name,
                            statuses=[dg.DagsterRunStatus.SUCCESS],
                        ),
                        limit=2,  # current + most recent prior
                    )
                    for r in runs:
                        if r.run_id == context.run_id:
                            continue
                        last_hash = (r.tags or {}).get("openmetadata_export/payload_hash")
                        if last_hash:
                            break
                except Exception as _exc:
                    context.log.warning(f"Could not read the previous payload hash; pushing anyway ({type(_exc).__name__}: {_exc})")

                if last_hash == payload_hash:
                    context.log.info(
                        f"Asset graph unchanged (hash={payload_hash}); skipping push of "
                        f"{payload['sync_metadata']['total_nodes']} nodes / "
                        f"{payload['sync_metadata']['total_edges']} edges."
                    )
                    context.instance.add_run_tags(
                        context.run_id, {"openmetadata_export/payload_hash": payload_hash}
                    )
                    return {
                        "pushed": False,
                        "skipped_unchanged": True,
                        "payload_hash": payload_hash,
                    }

            # Build the OpenMetadata entity plan and push.
            plan = _build_plan(payload, _self.service_name, _self.database_name)
            try:
                _push(context.log, plan, _self.catalog_url, _self.api_token_env, _self.verify_ssl)
            except Exception as exc:
                if _self.fail_on_catalog_error:
                    raise
                context.log.warning(
                    f"OpenMetadata push failed ({type(exc).__name__}: {exc}) — "
                    "continuing because fail_on_catalog_error=false"
                )
                return {
                    "pushed": False,
                    "error": str(exc),
                    "payload_hash": payload_hash,
                }

            try:
                context.instance.add_run_tags(
                    context.run_id, {"openmetadata_export/payload_hash": payload_hash}
                )
            except Exception as _exc:
                context.log.warning(f"Could not persist run tag; the next run cannot dedupe against this one ({type(_exc).__name__}: {_exc})")

            return {
                "pushed": True,
                "service": plan["service"]["name"],
                "schemas_pushed": len(plan["schemas"]),
                "tables_pushed": len(plan["tables"]),
                "edges_pushed": len(plan["edges"]),
                "payload_hash": payload_hash,
                "total_nodes": payload["sync_metadata"]["total_nodes"],
                "total_edges": payload["sync_metadata"]["total_edges"],
            }

        @dg.job(name=self.job_name, tags=self.tags or None)
        def _the_job():
            _walk_and_push()

        defs_kwargs: Dict[str, Any] = {"jobs": [_the_job]}
        if self.schedule:
            sched = dg.ScheduleDefinition(
                name=f"{self.job_name}_schedule",
                cron_schedule=self.schedule,
                job=_the_job,
                default_status=(
                    dg.DefaultScheduleStatus.STOPPED
                    if self.default_status.upper() == "STOPPED"
                    else dg.DefaultScheduleStatus.RUNNING
                ),
            )
            defs_kwargs["schedules"] = [sched]
        return dg.Definitions(**defs_kwargs)
