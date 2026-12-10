"""KnowledgeGraphCaptureServerComponent -- a live, conversational WRITE path into the SAME
knowledge graph store `KnowledgeGraphBuilderComponent` builds in batch. `knowledge_graph_search_server`
is the read-side sibling; this is the write side -- an agent can append a fact mid-conversation
(e.g. "the customer said their region is Austin now") instead of only through a scheduled/
triggered batch run over documents.

One MCP tool: `capture_triple(subject, relation, object, subject_type?, object_type?, confidence?,
evidence?, source?)`. On each call it:

  1. Loads the live graph store fresh (no in-memory cache -- unlike `knowledge_graph_search_server`'s
     networkx mode, which loads once at server start for read performance, a WRITE path must never
     read a stale snapshot: a capture call always re-reads the current file/live query before
     mutating, so concurrent captures and an interleaved batch `write_graph` run are never silently
     clobbered).
  2. Looks up every EXISTING edge for the same `(subject, relation)` pair.
  3. Recomputes conflict status across the WHOLE group -- every existing object for that pair, plus
     this capture -- using the SAME majority/minority decision rule
     `knowledge_graph_builder`'s `detect_conflicts` op uses: the object with the highest total
     `mention_count` wins (`'majority'`); every other distinct object is `'minority'`; a group with
     one distinct object is `'sole'`. **Rewrites `conflict_status`/`competing_objects` on EVERY edge
     in the group**, not just the new one -- a capture can flip who's majority (2-1 becomes 2-2
     becomes 3-2 the other way), and a stale `'majority'` left on the wrong edge would be worse than
     leaving it unlabeled.
  4. Persists the triple: increments `mention_count` if the exact `(subject, relation, object)` edge
     already exists, otherwise creates it with `mention_count=1`. Node `mention_count` is likewise
     incremented per capture, NOT overwritten -- different from `write_graph`'s own batch semantics
     (there, a run's node/edge `mention_count` reflects that run's own row count, since a batch run
     sees its own full snapshot of triples; a capture call sees exactly one new mention at a time, so
     accumulating is the only semantics that makes sense here).
  5. Returns `{written: True, conflict_status, competing_objects, node_count, edge_count}` for the
     JUST-CAPTURED triple (or `{"error": ...}` on failure -- the resource method never raises, same
     contract as `knowledge_graph_search_server`'s own resource methods; the MCP tool wrapper (`_safe`)
     converts that into a real MCP `ToolError` so an agent loop's failed-call accounting sees it).

Two real, documented limitations (not hidden):

- **Exact string match only.** There is no `resolve` step at capture time, so entity matching is
  plain string equality on `subject`/`object` -- no alias/case/punctuation merging, no embedding
  similarity. Find the canonical name first via `knowledge_graph_search_server`'s `search_entities`,
  or a capture creates a brand-new node instead of merging into an existing one.
- **No timestamp-based `'current'`/`'superseded'` status.** `detect_conflicts`'s `timestamp_column`
  path needs a per-object historical timestamp, which batch `write_graph` does not persist onto
  edges today (only `mention_count`). A capture therefore only ever produces
  `'sole'`/`'majority'`/`'minority'`, never `'current'`/`'superseded'` -- that distinction is only
  reachable by re-running the batch pipeline with `detect_conflicts(timestamp_column=...)` over a
  dataset that DOES carry per-row timestamps. A future `write_graph` enhancement that persists a
  per-object `latest_seen_at` onto edges would close this; out of scope here.

Optional `entity_schema` (same declared `{TypeName: {fields: {field: {type, required?, values?}}}}`
shape as `knowledge_graph_builder`'s own `extract.entity_schema`): validates `capture_triple`'s
`subject_fields`/`object_fields` and persists them onto the node (networkx: per-key merge, never
clobbers an already-persisted field; neo4j/falkordb: simpler whole-blob "first write wins", same
simplification `write_graph` uses for that path). Two more real, documented limitations on top of
the two above: this component's `entity_schema` is configured INDEPENDENTLY from
`knowledge_graph_builder`'s own -- there is no shared source of truth between the batch pipeline
and live captures, keep them in sync by hand; and there is no conflict detection for field VALUES
the way `detect_conflicts` handles disagreeing triple objects -- a capture providing a different
value for an already-persisted field key is silently ignored (first write wins), never flagged.

Same dual-mode shape as `knowledge_graph_search_server`:
  1. An importable `KnowledgeGraphCaptureResource` (graph-store I/O duplicated here from
     `knowledge_graph_builder`'s own write_graph helpers -- not imported across components, this
     repo's standalone-component convention) registered under `resource_key`.
  2. A self-contained stdio MCP server: `python -m <dotted.path.to.this.module>`.
`mcp_server_resource_key`, if set, ALSO registers a stdio MCP-server-shaped resource (same
convention as `knowledge_graph_search_server`'s own `mcp_server_resource_key`).

Backends: `provider='networkx'` (a local JSON file, read-modify-written on every call) or `'neo4j'`/
`'falkordb'` (a live `MERGE`/`SET` Cypher write per call). `provider='sql_tables'` is refused at
component-build time -- a live conversational write doesn't fit `knowledge_graph_builder`'s
warehouse-native SQL execution mode the way batch reads do.

Always emits one small inspection asset (`inspection_asset_name`), tagged
`dagster-community/knowledge-graph-capture`, mirroring `knowledge_graph_search_server`'s own
inspection-asset precedent.
"""
import hashlib
import json
import logging
import os
import sys
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple

import dagster as dg
from dagster import AssetExecutionContext, AssetKey, Definitions, MetadataValue, asset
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


# BEGIN knowledge-graph-store core (duplicated from knowledge_graph_builder's own write_graph
# helpers -- this repo's standalone-component convention, not imported across components)
def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _normalize_entity_key(name: str) -> str:
    return "".join(ch for ch in str(name).lower() if ch.isalnum())


def _build_networkx_graph(path: str):
    import networkx as nx
    if not os.path.exists(path):
        return nx.MultiDiGraph()
    with open(path) as f:
        data = json.load(f)
    return nx.node_link_graph(data, directed=True, multigraph=True, edges="edges")


def _save_networkx_graph(g, path: str) -> None:
    import networkx as nx
    data = nx.node_link_data(g, edges="edges")
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(path, "w") as f:
        json.dump(data, f)


def _build_neo4j_driver(uri: str, username: Optional[str], password: Optional[str]):
    from neo4j import GraphDatabase
    auth = (username, password) if username else None
    return GraphDatabase.driver(uri, auth=auth)


def _build_falkordb_graph(host: str, port: int, username: Optional[str], password: Optional[str], graph_name: str):
    from falkordb import FalkorDB
    db = FalkorDB(host=host, port=port, username=username, password=password)
    return db.select_graph(graph_name)


def _run_graph_query(provider: str, cfg: dict, query: str, params: dict) -> List[Dict[str, Any]]:
    """Write-capable (not read-only) -- a capture call needs MERGE/SET, unlike
    knowledge_graph_search_server's own read-only copy of this same helper."""
    if provider == "neo4j":
        uri = cfg.get("uri")
        if not uri:
            raise ValueError("KnowledgeGraphCapture: provider='neo4j' requires `uri`.")
        username = os.environ.get(cfg["username_env_var"]) if cfg.get("username_env_var") else None
        password = os.environ.get(cfg["password_env_var"]) if cfg.get("password_env_var") else None
        driver = _build_neo4j_driver(uri, username, password)
        try:
            with driver.session(database=cfg.get("database", "neo4j")) as session:
                result = session.run(query, params)
                return [dict(r) for r in result]
        finally:
            driver.close()
    if provider == "falkordb":
        host = cfg.get("host", "localhost")
        port = int(cfg.get("port", 6379))
        username = os.environ.get(cfg["username_env_var"]) if cfg.get("username_env_var") else None
        password = os.environ.get(cfg["password_env_var"]) if cfg.get("password_env_var") else None
        g = _build_falkordb_graph(host, port, username, password, cfg.get("graph_name", "knowledge_graph"))
        result = g.query(query, params)
        columns = getattr(result, "header", None)
        if columns:
            col_names = [c[1] if isinstance(c, (list, tuple)) else c for c in columns]
            return [dict(zip(col_names, row)) for row in result.result_set]
        return [dict(zip(params.keys(), row)) for row in result.result_set]
    raise ValueError(f"unsupported provider {provider!r}")


def _check_required_env_var(var_name: Optional[str], *, label: str) -> None:
    if var_name and not os.environ.get(var_name):
        raise ValueError(
            f"KnowledgeGraphCapture: {label} env var {var_name!r} is not set in this process's "
            "environment. If this is a stdio MCP server, confirm it's listed in "
            "live_env_passthrough so its value is copied in from the spawning process at run time."
        )
# END knowledge-graph-store core


# Duplicated from knowledge_graph_builder's own _validate_entity_fields -- this repo's
# standalone-component convention, not imported across components.
# BEGIN entity_schema-validation (keep byte-identical across files -- see tests/test_knowledge_graph_helpers_drift.py)
def _validate_entity_fields(
    entity_type: Optional[str], raw_fields: Optional[dict], entity_schema: Optional[Dict[str, Any]],
) -> Tuple[Dict[str, Any], List[str]]:
    """Validates raw_fields against entity_schema[entity_type]['fields'] (a no-op, ({}, []), when
    entity_type isn't a declared key -- closed_vocabulary handles "undeclared type" separately).
    A declared field missing from raw_fields is a violation only if required=True. A field in
    raw_fields but NOT declared for this type is silently dropped, not a violation -- the schema
    is authoritative for what gets persisted, not a permissive passthrough."""
    if not entity_schema or not entity_type or entity_type not in entity_schema:
        return {}, []
    declared = (entity_schema.get(entity_type) or {}).get("fields") or {}
    raw_fields = raw_fields if isinstance(raw_fields, dict) else {}
    cleaned: Dict[str, Any] = {}
    violations: List[str] = []
    for field_name, spec in declared.items():
        spec = spec or {}
        ftype = spec.get("type", "string")
        if field_name not in raw_fields or raw_fields[field_name] is None:
            if spec.get("required"):
                violations.append(f"{entity_type}.{field_name}: required field missing")
            continue
        value = raw_fields[field_name]
        if ftype == "string":
            if not isinstance(value, str):
                violations.append(f"{entity_type}.{field_name}: expected string, got {type(value).__name__}")
                continue
            cleaned[field_name] = value
        elif ftype == "number":
            if isinstance(value, bool):
                violations.append(f"{entity_type}.{field_name}: expected number, got bool")
                continue
            if isinstance(value, (int, float)):
                cleaned[field_name] = value
            elif isinstance(value, str):
                try:
                    cleaned[field_name] = float(value) if "." in value else int(value)
                except ValueError:
                    violations.append(f"{entity_type}.{field_name}: expected number, got {value!r}")
                    continue
            else:
                violations.append(f"{entity_type}.{field_name}: expected number, got {type(value).__name__}")
                continue
        elif ftype == "boolean":
            if isinstance(value, bool):
                cleaned[field_name] = value
            elif isinstance(value, str) and value.strip().lower() in ("true", "false"):
                cleaned[field_name] = value.strip().lower() == "true"
            else:
                violations.append(f"{entity_type}.{field_name}: expected boolean, got {value!r}")
                continue
        elif ftype == "enum":
            values = spec.get("values") or []
            if value not in values:
                violations.append(f"{entity_type}.{field_name}: {value!r} not in declared enum values {values!r}")
                continue
            cleaned[field_name] = value
        else:
            violations.append(f"{entity_type}.{field_name}: unsupported declared field type {ftype!r} (must be string/number/boolean/enum)")
            continue
    return cleaned, violations
# END entity_schema-validation


def _conflict_statuses(counts: Dict[str, int]) -> Dict[str, str]:
    """Same majority/minority/sole decision rule as knowledge_graph_builder's own
    `_do_detect_conflicts` -- the highest total mention_count wins."""
    if len(counts) <= 1:
        return {o: "sole" for o in counts}
    winner = max(counts, key=lambda o: counts[o])
    return {o: ("majority" if o == winner else "minority") for o in counts}


def _competing_objects(counts: Dict[str, int], statuses: Dict[str, str], for_object: str) -> List[Dict[str, Any]]:
    return [
        {"object": o, "mention_count": c, "status": statuses[o]}
        for o, c in counts.items() if o != for_object
    ]


class KnowledgeGraphCaptureResource(dg.ConfigurableResource):
    """Writes a single triple into a knowledge graph built by KnowledgeGraphBuilderComponent.
    Unlike KnowledgeGraphSearchResource (read-only, caches a networkx graph in memory at first
    use for performance), every `capture_triple` call reloads the graph fresh -- see the module
    docstring's "no in-memory cache" note."""

    provider: Literal["networkx", "neo4j", "falkordb"] = Field(default="networkx", description="Graph store to write into. 'sql_tables' is not supported -- see module docstring.")
    path: Optional[str] = Field(default=None, description="networkx only: local JSON file path (same file KnowledgeGraphBuilderComponent's write_graph step wrote).")
    uri: Optional[str] = Field(default=None, description="neo4j only: bolt/neo4j connection URI.")
    username_env_var: Optional[str] = Field(default=None, description="neo4j/falkordb: env var holding the username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="neo4j/falkordb: env var holding the password.", json_schema_extra={"ui:widget": "env_var"})
    database: str = Field(default="neo4j", description="neo4j only: database name.")
    host: str = Field(default="localhost", description="falkordb only: Redis host.")
    port: int = Field(default=6379, description="falkordb only: Redis port.")
    graph_name: str = Field(default="knowledge_graph", description="neo4j/falkordb: the `graph` tag / FalkorDB graph key the builder wrote under. networkx: only used to name the default file path when `path` is unset.")
    entity_schema: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Declared {TypeName: {fields: {field: {type, required?, values?}}}} schema, same shape "
            "as knowledge_graph_builder's extract.entity_schema -- configured INDEPENDENTLY here, "
            "not shared with the batch pipeline; keep both in sync by hand for consistent "
            "enforcement. Validates subject_fields/object_fields passed to capture_triple."
        ),
    )
    closed_vocabulary: bool = Field(
        default=False,
        description="Requires entity_schema. Rejects (returns {error: ...}, writes nothing) a capture whose subject_type or object_type isn't a declared entity_schema key.",
    )
    on_invalid_field: Literal["drop_field", "drop_entity", "fail"] = Field(
        default="drop_field",
        description=(
            "Governs a subject_fields/object_fields validation failure against entity_schema: "
            "'drop_field' (default, captures the triple, drops just the bad field), 'drop_entity' "
            "or 'fail' (both reject the capture entirely -- returns {error: ...}, writes nothing; "
            "'drop_entity' has no batch-equivalent meaning here since a capture is always exactly "
            "one triple, unlike knowledge_graph_builder's extract where it drops one triple out of "
            "many)."
        ),
    )

    def _cfg(self) -> dict:
        return {
            "path": self.path, "uri": self.uri, "username_env_var": self.username_env_var,
            "password_env_var": self.password_env_var, "database": self.database,
            "host": self.host, "port": self.port, "graph_name": self.graph_name,
        }

    def capture_triple(
        self, subject: str, relation: str, object: str,
        subject_type: Optional[str] = None, object_type: Optional[str] = None,
        confidence: Optional[float] = None, evidence: Optional[str] = None, source: Optional[str] = None,
        subject_fields: Optional[dict] = None, object_fields: Optional[dict] = None,
    ) -> dict:
        if not subject or not relation or not object:
            return {"error": "capture_triple: subject, relation, and object are all required and must be non-empty."}
        cleaned_subject_fields: Optional[Dict[str, Any]] = None
        cleaned_object_fields: Optional[Dict[str, Any]] = None
        if self.entity_schema:
            if self.closed_vocabulary and (subject_type not in self.entity_schema or object_type not in self.entity_schema):
                return {"error": f"capture_triple: closed_vocabulary=True requires both subject_type ({subject_type!r}) and object_type ({object_type!r}) to be declared entity_schema keys."}
            cleaned_s, violations_s = _validate_entity_fields(subject_type, subject_fields, self.entity_schema)
            cleaned_o, violations_o = _validate_entity_fields(object_type, object_fields, self.entity_schema)
            violations = violations_s + violations_o
            if violations:
                if self.on_invalid_field in ("drop_entity", "fail"):
                    return {"error": f"capture_triple: entity_schema violation(s): {violations}"}
                # 'drop_field' (default): keep going -- cleaned_s/cleaned_o already have the bad field(s) stripped
            cleaned_subject_fields = cleaned_s or None
            cleaned_object_fields = cleaned_o or None
        if self.provider == "networkx":
            return self._capture_networkx(subject, relation, object, subject_type, object_type, confidence, evidence, source, cleaned_subject_fields, cleaned_object_fields)
        return self._capture_graph_query(subject, relation, object, subject_type, object_type, confidence, evidence, source, cleaned_subject_fields, cleaned_object_fields)

    def _capture_networkx(self, subject, relation, object_, subject_type, object_type, confidence, evidence, source,
                           subject_fields=None, object_fields=None) -> dict:
        path = self.path or f"./{self.graph_name}.json"
        g = _build_networkx_graph(path)

        existing_edges: Dict[str, Dict[str, Any]] = {}
        if g.has_node(subject):
            for _, v, k, data in g.edges(subject, keys=True, data=True):
                if data.get("relation") == relation:
                    existing_edges[v] = {"key": k, "data": data}

        counts = {o: int(info["data"].get("mention_count") or 0) for o, info in existing_edges.items()}
        counts[object_] = counts.get(object_, 0) + 1
        statuses = _conflict_statuses(counts)
        gid = _sha256(f"{_normalize_entity_key(subject)}\x1f{_normalize_entity_key(relation)}")[:16]
        capture_id = f"capture:{_sha256(f'{subject}' + chr(31) + relation + chr(31) + object_ + chr(31) + str(evidence) + chr(31) + str(source) + chr(31) + datetime.now(timezone.utc).isoformat())[:12]}"

        for name, typ, fields in ((subject, subject_type, subject_fields), (object_, object_type, object_fields)):
            if g.has_node(name):
                nd = g.nodes[name]
                nd["mention_count"] = int(nd.get("mention_count") or 0) + 1
                if typ and not nd.get("type"):
                    nd["type"] = typ
                aliases = set(nd.get("aliases") or [])
                aliases.add(name)
                nd["aliases"] = sorted(aliases)
                # Same first-non-null-wins rule as knowledge_graph_builder's write_graph: never
                # clobber an already-persisted field with this capture's value for the same key.
                existing_fields = dict(nd.get("fields") or {})
                if fields:
                    for fk, fv in fields.items():
                        if fk not in existing_fields and fv is not None:
                            existing_fields[fk] = fv
                nd["fields"] = existing_fields
            else:
                g.add_node(name, type=typ, aliases=[name], mention_count=1, fields=dict(fields or {}))

        # rewrite status on every PRE-EXISTING edge in the group (this capture's own edge is
        # handled separately below, whether it's new or a repeat)
        for o, info in existing_edges.items():
            if o == object_:
                continue
            data = info["data"]
            data["conflict_group_id"] = gid
            data["conflict_status"] = statuses[o]
            data["competing_objects"] = _competing_objects(counts, statuses, o)

        if object_ in existing_edges:
            data = existing_edges[object_]["data"]
            data["mention_count"] = counts[object_]
            if confidence is not None and (data.get("confidence") is None or confidence > data["confidence"]):
                data["confidence"] = confidence
            data.setdefault("chunk_ids", []).append(capture_id)
            data.setdefault("source_ids", []).append(source or capture_id)
            data.setdefault("content_hashes", []).append(capture_id)
            data.setdefault("evidences", []).append(evidence)
            data["conflict_group_id"] = gid
            data["conflict_status"] = statuses[object_]
            data["competing_objects"] = _competing_objects(counts, statuses, object_)
        else:
            g.add_edge(
                subject, object_, relation=relation, confidence=confidence, mention_count=1,
                chunk_ids=[capture_id], source_ids=[source or capture_id],
                content_hashes=[capture_id], evidences=[evidence],
                conflict_group_id=gid, conflict_status=statuses[object_],
                competing_objects=_competing_objects(counts, statuses, object_),
            )

        _save_networkx_graph(g, path)
        return {
            "written": True, "conflict_status": statuses[object_],
            "competing_objects": _competing_objects(counts, statuses, object_),
            "node_count": g.number_of_nodes(), "edge_count": g.number_of_edges(),
        }

    def _capture_graph_query(self, subject, relation, object_, subject_type, object_type, confidence, evidence, source,
                              subject_fields=None, object_fields=None) -> dict:
        cfg = self._cfg()
        graph_name = self.graph_name
        try:
            existing_rows = _run_graph_query(
                self.provider, cfg,
                "MATCH (a:Entity {name: $subject, graph: $graph_name})-[rel:RELATION {relation: $relation, graph: $graph_name}]->(b) "
                "RETURN b.name AS object, rel.mention_count AS mention_count",
                {"subject": subject, "relation": relation, "graph_name": graph_name},
            )
        except Exception as e:  # noqa: BLE001 -- connection/driver errors surface as {"error": ...}, never raise (resource contract)
            return {"error": f"{type(e).__name__}: {e}"}

        counts = {r["object"]: int(r.get("mention_count") or 0) for r in existing_rows}
        is_repeat = object_ in counts
        counts[object_] = counts.get(object_, 0) + 1
        statuses = _conflict_statuses(counts)
        gid = _sha256(f"{_normalize_entity_key(subject)}\x1f{_normalize_entity_key(relation)}")[:16]
        capture_id = f"capture:{_sha256(f'{subject}' + chr(31) + relation + chr(31) + object_ + chr(31) + str(evidence) + chr(31) + str(source) + chr(31) + datetime.now(timezone.utc).isoformat())[:12]}"

        try:
            for name, typ, fields in ((subject, subject_type, subject_fields), (object_, object_type, object_fields)):
                if fields:
                    # Simplified vs. networkx's per-KEY merge above: whole-blob "first write wins"
                    # (coalesce never overwrites an existing n.fields with this capture's) -- same
                    # documented simplification knowledge_graph_builder's write_graph uses for this
                    # provider path. Only sent at all when this capture actually has fields, so a
                    # capture with no entity_schema configured sends the EXACT same query as before.
                    _run_graph_query(
                        self.provider, cfg,
                        "MERGE (n:Entity {name: $name, graph: $graph_name}) "
                        "ON CREATE SET n.type = $type, n.aliases = [$name], n.mention_count = 1, n.fields = $fields "
                        "ON MATCH SET n.type = coalesce($type, n.type), "
                        "n.aliases = CASE WHEN $name IN coalesce(n.aliases, []) THEN n.aliases ELSE coalesce(n.aliases, []) + $name END, "
                        "n.mention_count = coalesce(n.mention_count, 0) + 1, "
                        "n.fields = coalesce(n.fields, $fields)",
                        {"name": name, "graph_name": graph_name, "type": typ, "fields": json.dumps(fields)},
                    )
                else:
                    _run_graph_query(
                        self.provider, cfg,
                        "MERGE (n:Entity {name: $name, graph: $graph_name}) "
                        "ON CREATE SET n.type = $type, n.aliases = [$name], n.mention_count = 1 "
                        "ON MATCH SET n.type = coalesce($type, n.type), "
                        "n.aliases = CASE WHEN $name IN coalesce(n.aliases, []) THEN n.aliases ELSE coalesce(n.aliases, []) + $name END, "
                        "n.mention_count = coalesce(n.mention_count, 0) + 1",
                        {"name": name, "graph_name": graph_name, "type": typ},
                    )

            # rewrite status on every PRE-EXISTING edge in the group other than this capture's own
            for o in counts:
                if o == object_:
                    continue
                _run_graph_query(
                    self.provider, cfg,
                    "MATCH (a:Entity {name: $subject, graph: $graph_name})-[rel:RELATION {relation: $relation, graph: $graph_name}]->(b:Entity {name: $other, graph: $graph_name}) "
                    "SET rel.conflict_group_id = $gid, rel.conflict_status = $status, rel.competing_objects = $competing",
                    {"subject": subject, "relation": relation, "other": o, "graph_name": graph_name,
                     "gid": gid, "status": statuses[o], "competing": json.dumps(_competing_objects(counts, statuses, o))},
                )

            if is_repeat:
                _run_graph_query(
                    self.provider, cfg,
                    "MATCH (a:Entity {name: $subject, graph: $graph_name})-[rel:RELATION {relation: $relation, graph: $graph_name}]->(b:Entity {name: $object, graph: $graph_name}) "
                    "SET rel.mention_count = coalesce(rel.mention_count, 0) + 1, "
                    "rel.confidence = CASE WHEN $confidence IS NOT NULL AND (rel.confidence IS NULL OR $confidence > rel.confidence) THEN $confidence ELSE rel.confidence END, "
                    "rel.chunk_ids = coalesce(rel.chunk_ids, []) + $capture_id, rel.source_ids = coalesce(rel.source_ids, []) + $source_id, "
                    "rel.content_hashes = coalesce(rel.content_hashes, []) + $capture_id, rel.evidences = coalesce(rel.evidences, []) + $evidence, "
                    "rel.conflict_group_id = $gid, rel.conflict_status = $status, rel.competing_objects = $competing",
                    {"subject": subject, "relation": relation, "object": object_, "graph_name": graph_name,
                     "confidence": confidence, "capture_id": capture_id, "source_id": (source or capture_id), "evidence": evidence,
                     "gid": gid, "status": statuses[object_], "competing": json.dumps(_competing_objects(counts, statuses, object_))},
                )
            else:
                _run_graph_query(
                    self.provider, cfg,
                    "MATCH (a:Entity {name: $subject, graph: $graph_name}), (b:Entity {name: $object, graph: $graph_name}) "
                    "MERGE (a)-[rel:RELATION {relation: $relation, graph: $graph_name}]->(b) "
                    "ON CREATE SET rel.mention_count = 1, rel.confidence = $confidence, "
                    "rel.chunk_ids = [$capture_id], rel.source_ids = [$source_id], rel.content_hashes = [$capture_id], rel.evidences = [$evidence], "
                    "rel.conflict_group_id = $gid, rel.conflict_status = $status, rel.competing_objects = $competing",
                    {"subject": subject, "relation": relation, "object": object_, "graph_name": graph_name,
                     "confidence": confidence, "capture_id": capture_id, "source_id": (source or capture_id), "evidence": evidence,
                     "gid": gid, "status": statuses[object_], "competing": json.dumps(_competing_objects(counts, statuses, object_))},
                )

            counts_rows = _run_graph_query(
                self.provider, cfg,
                "MATCH (n {graph: $graph_name}) WITH count(n) AS nodes "
                "OPTIONAL MATCH ()-[r {graph: $graph_name}]->() RETURN nodes, count(r) AS edges",
                {"graph_name": graph_name},
            )
        except Exception as e:  # noqa: BLE001
            return {"error": f"{type(e).__name__}: {e}"}

        node_count = counts_rows[0]["nodes"] if counts_rows else None
        edge_count = counts_rows[0]["edges"] if counts_rows else None
        return {
            "written": True, "conflict_status": statuses[object_],
            "competing_objects": _competing_objects(counts, statuses, object_),
            "node_count": node_count, "edge_count": edge_count,
        }


class _McpServerShapeResource(dg.ConfigurableResource):
    """Minimal MCPServerResource-shaped resource -- inlined per this repo's convention, same
    field shape as knowledge_graph_search_server's own copy."""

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


def _this_module_name() -> str:
    if __spec__ is not None:
        return __spec__.name
    raise RuntimeError(
        "knowledge_graph_capture_server's stdio MCP server must be run as "
        "`python -m <dotted.path.to.this.module>`, not `python component.py` directly "
        "-- the spawned server's own command needs a real importable module name "
        "(available via __spec__.name). See README.md."
    )


class KnowledgeGraphCaptureServerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers a `KnowledgeGraphCaptureResource` (default key `knowledge_graph_capture`) and,
    always, a small inspection asset reporting its settings. Run THIS FILE as the stdio MCP
    server (`python -m dagster_community_components.assets.ai.knowledge_graph_capture_server.
    component`) -- see README.md."""

    resource_key: str = Field(default="knowledge_graph_capture", description="Dagster resource key the in-process KnowledgeGraphCaptureResource is registered under.")
    mcp_server_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "If set, ALSO registers a stdio MCP-server-shaped resource under this key, built from "
            "this component's own settings (python -m this module, with KNOWLEDGE_GRAPH_CAPTURE_* "
            "env vars). Any mcp_servers-aware component can then reference it via server_resource_key."
        ),
    )
    provider: Literal["networkx", "neo4j", "falkordb"] = Field(default="networkx", description="Graph store to write into. 'sql_tables' is not supported -- see module docstring.")
    path: Optional[str] = Field(default=None, description="networkx only: local JSON file path (same file KnowledgeGraphBuilderComponent's write_graph step wrote).")
    uri: Optional[str] = Field(default=None, description="neo4j only: bolt/neo4j connection URI.")
    username_env_var: Optional[str] = Field(default=None, description="neo4j/falkordb: env var holding the username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="neo4j/falkordb: env var holding the password.", json_schema_extra={"ui:widget": "env_var"})
    database: str = Field(default="neo4j", description="neo4j only: database name.")
    host: str = Field(default="localhost", description="falkordb only: Redis host.")
    port: int = Field(default=6379, description="falkordb only: Redis port.")
    graph_name: str = Field(default="knowledge_graph", description="neo4j/falkordb: the `graph` tag / FalkorDB graph key the builder wrote under. networkx: only used to name the default file path when `path` is unset.")
    entity_schema: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Declared {TypeName: {fields: {field: {type, required?, values?}}}} schema, same shape "
            "as knowledge_graph_builder's extract.entity_schema -- configured INDEPENDENTLY, not "
            "shared with the batch pipeline. Validates capture_triple's subject_fields/object_fields."
        ),
    )
    closed_vocabulary: bool = Field(default=False, description="Requires entity_schema. Rejects a capture whose subject_type/object_type isn't a declared entity_schema key.")
    on_invalid_field: Literal["drop_field", "drop_entity", "fail"] = Field(default="drop_field", description="Governs a subject_fields/object_fields validation failure -- see KnowledgeGraphCaptureResource's own field description.")
    inspection_asset_name: str = Field(default="knowledge_graph_capture_tools", description="Asset key for the inspection asset reporting this server's configured settings.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Dict[str, Any]] = Field(default=None, description="Extra asset tags, applied to the inspection asset.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners",), csv=(), tags=("asset_tags",))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Knowledge Graph Capture Server", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> Definitions:
        if self.provider == "neo4j" and not self.uri:
            raise ValueError("KnowledgeGraphCaptureServerComponent: provider='neo4j' requires `uri`.")

        resource = KnowledgeGraphCaptureResource(
            provider=self.provider, path=self.path, uri=self.uri, username_env_var=self.username_env_var,
            password_env_var=self.password_env_var, database=self.database, host=self.host, port=self.port,
            graph_name=self.graph_name, entity_schema=self.entity_schema,
            closed_vocabulary=self.closed_vocabulary, on_invalid_field=self.on_invalid_field,
        )
        resources: Dict[str, Any] = {self.resource_key: resource}

        if self.mcp_server_resource_key:
            mcp_env = {
                "KNOWLEDGE_GRAPH_CAPTURE_PROVIDER": self.provider,
                "KNOWLEDGE_GRAPH_CAPTURE_GRAPH_NAME": self.graph_name,
                "KNOWLEDGE_GRAPH_CAPTURE_DATABASE": self.database,
                "KNOWLEDGE_GRAPH_CAPTURE_HOST": self.host,
                "KNOWLEDGE_GRAPH_CAPTURE_PORT": str(self.port),
            }
            if self.path:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_PATH"] = self.path
            if self.uri:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_URI"] = self.uri
            if self.username_env_var:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_USERNAME_ENV_VAR"] = self.username_env_var
            if self.password_env_var:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_PASSWORD_ENV_VAR"] = self.password_env_var
            if self.entity_schema:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_ENTITY_SCHEMA"] = json.dumps(self.entity_schema)
            if self.closed_vocabulary:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_CLOSED_VOCABULARY"] = "true"
            if self.on_invalid_field != "drop_field":
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_ON_INVALID_FIELD"] = self.on_invalid_field
            passthrough = [v for v in (self.username_env_var, self.password_env_var) if v]
            resources[self.mcp_server_resource_key] = _McpServerShapeResource(
                name=self.mcp_server_resource_key, type="stdio",
                command=[sys.executable, "-m", _this_module_name()], env=mcp_env,
                live_env_passthrough=passthrough,
            )

        tags = dict(self.asset_tags or {})
        tags.setdefault("dagster-community/knowledge-graph-capture", self.graph_name)

        provider, graph_name, path_ = self.provider, self.graph_name, self.path

        @asset(
            key=AssetKey.from_user_string(self.inspection_asset_name),
            group_name=self.group_name,
            description=self.description or "Reports the knowledge-graph-capture server's configured provider/graph settings.",
            owners=self.owners or [],
            tags=tags,
        )
        def _inspection_asset(context: AssetExecutionContext):
            md = {
                "provider": MetadataValue.text(provider),
                "graph_name": MetadataValue.text(graph_name),
                "tool_names": MetadataValue.json(["capture_triple"]),
                "tool_descriptions": MetadataValue.json({
                    "capture_triple": "Writes one (subject, relation, object) triple into the live graph, recomputing conflict_status/competing_objects across the whole (subject, relation) group. Validates subject_fields/object_fields against entity_schema when configured.",
                }),
            }
            if path_:
                md["path"] = MetadataValue.text(path_)
            context.add_output_metadata(md)

        return Definitions(assets=[_inspection_asset], resources=resources)


# ── stdio MCP server entrypoint:  python -m <dotted.path.to.this.module>  ───────────────
def build_mcp_server(resource: KnowledgeGraphCaptureResource, server_name: str = "knowledge-graph-capture"):
    try:
        from mcp.server.mcpserver import MCPServer as _Server
    except ImportError:
        from mcp.server.fastmcp import FastMCP as _Server

    mcp = _Server(server_name)

    @mcp.tool()
    def capture_triple(
        subject: str, relation: str, object: str,
        subject_type: Optional[str] = None, object_type: Optional[str] = None,
        confidence: Optional[float] = None, evidence: Optional[str] = None, source: Optional[str] = None,
        subject_fields: Optional[dict] = None, object_fields: Optional[dict] = None,
    ) -> dict:
        """Write one (subject, relation, object) triple into the live knowledge graph. Exact
        string match only -- find the canonical entity name first via
        knowledge_graph_search_server's search_entities, or this creates a new node. Returns
        {written, conflict_status, competing_objects, node_count, edge_count}. conflict_status is
        'sole' (no other source disagrees), 'majority' (this is the most-mentioned object for this
        (subject, relation) pair), or 'minority' (a DIFFERENT object has more mentions -- check
        competing_objects). There is no 'current'/'superseded' status here (see component
        docstring) -- only knowledge_graph_builder's batch detect_conflicts step with
        timestamp_column can produce those. subject_fields/object_fields are validated against
        this server's own entity_schema (configured independently from knowledge_graph_builder's
        -- keep both in sync by hand) when the entity's type matches a declared key; an
        undeclared field is silently dropped, and a validation failure is governed by
        on_invalid_field (may reject the whole capture). A failure (including an entity_schema
        rejection) raises a tool error."""
        return _safe(resource.capture_triple, subject, relation, object, subject_type, object_type, confidence, evidence, source, subject_fields, object_fields)

    return mcp


def _sdk_tool_error_cls():
    """The MCP SDK's own ToolError class -- see knowledge_graph_search_server's identical helper
    for why this matters (only an exception the SDK recognizes as its own keeps its message)."""
    try:  # mcp 2.x (confirmed live, 2.3.0)
        from mcp.server.mcpserver.exceptions import ToolError as _SdkToolError
    except ImportError:  # mcp 1.x (stable FastMCP API, not live-verified here)
        from mcp.server.fastmcp.exceptions import ToolError as _SdkToolError
    return _SdkToolError


def _safe(fn, *args, **kwargs) -> dict:
    """Adapts KnowledgeGraphCaptureResource's never-raises, {"error": ...}-on-failure contract
    (kept for direct resource callers) into a real MCP ToolError, same pattern as
    knowledge_graph_search_server's own `_safe`."""
    try:
        result = fn(*args, **kwargs)
    except Exception as e:  # noqa: BLE001 -- surface as a real MCP tool error, the agent loop must see the failure
        raise _sdk_tool_error_cls()(f"{type(e).__name__}: {e}") from e
    if isinstance(result, dict) and "error" in result:
        raise _sdk_tool_error_cls()(result["error"])
    return result


def main(argv: Optional[List[str]] = None) -> None:
    """Env: KNOWLEDGE_GRAPH_CAPTURE_PROVIDER (default networkx), KNOWLEDGE_GRAPH_CAPTURE_PATH
    (networkx), KNOWLEDGE_GRAPH_CAPTURE_URI/_USERNAME_ENV_VAR/_PASSWORD_ENV_VAR/_DATABASE (neo4j),
    KNOWLEDGE_GRAPH_CAPTURE_HOST/_PORT (falkordb), KNOWLEDGE_GRAPH_CAPTURE_GRAPH_NAME,
    KNOWLEDGE_GRAPH_CAPTURE_ENTITY_SCHEMA (JSON-encoded), KNOWLEDGE_GRAPH_CAPTURE_CLOSED_VOCABULARY
    ('true' to enable), KNOWLEDGE_GRAPH_CAPTURE_ON_INVALID_FIELD."""
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(message)s")
    entity_schema_env = os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_ENTITY_SCHEMA")
    resource = KnowledgeGraphCaptureResource(
        provider=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_PROVIDER", "networkx"),
        path=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_PATH"),
        uri=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_URI"),
        username_env_var=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_USERNAME_ENV_VAR"),
        password_env_var=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_PASSWORD_ENV_VAR"),
        database=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_DATABASE", "neo4j"),
        host=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_HOST", "localhost"),
        port=int(os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_PORT", "6379")),
        graph_name=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_GRAPH_NAME", "knowledge_graph"),
        entity_schema=(json.loads(entity_schema_env) if entity_schema_env else None),
        closed_vocabulary=(os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_CLOSED_VOCABULARY", "").strip().lower() == "true"),
        on_invalid_field=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_ON_INVALID_FIELD", "drop_field"),
    )
    build_mcp_server(resource).run(transport="stdio")


if __name__ == "__main__":
    main()
