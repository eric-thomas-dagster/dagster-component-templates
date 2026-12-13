"""HiveQueryAssetComponent.

Run HiveQL against HiveServer2 as a Dagster asset -- the Airflow `HiveOperator` / `HiveServer2Hook.run` equivalent.
Connects with PyHive (default) or impyla (both imported lazily), sets `hiveconf` properties for the session
(`SET key=value`), substitutes `${name}` / `${hivevar:name}` / `${hiveconf:name}` placeholders from `params` and
`hiveconf`, and runs each `;`-separated statement of `hql` (or `hql_file`) in order. With `fetch_results: true`
the last statement's rows are returned as a pandas DataFrame (stored by the IO manager); otherwise the asset
records the statements run as metadata. Any statement error fails the asset.
"""
import re
import time
from typing import Any, Dict, List, Optional, Union

import dagster as dg
from pydantic import Field, model_validator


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


# BEGIN generic timeout wrapper (inlined per component; keep copies identical — see tests/test_generic_timeout_drift.py)
def _run_with_timeout(fn, timeout_seconds, *args, **kwargs):
    """Bounds how long this step waits for `fn`, raising dg.Failure past timeout_seconds.
    Python threads can't be forcibly killed -- fn keeps running in the background past the
    deadline (same documented trade-off as this repo's own @timeout decorator); this bounds
    the STEP's wait, not the underlying call itself. Deliberately NOT `with ThreadPoolExecutor()`
    -- that form's __exit__ calls shutdown(wait=True), which blocks until the background call
    finishes anyway, silently defeating the timeout for a call that hangs indefinitely."""
    if not timeout_seconds:
        return fn(*args, **kwargs)
    import concurrent.futures
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = executor.submit(fn, *args, **kwargs)
    try:
        result = future.result(timeout=timeout_seconds)
    except concurrent.futures.TimeoutError:
        executor.shutdown(wait=False)
        raise dg.Failure(description=f"Exceeded timeout_seconds={timeout_seconds}.") from None
    executor.shutdown(wait=False)
    return result
# END generic timeout wrapper


_AUTH_MODES = ("NONE", "NOSASL", "LDAP", "KERBEROS", "CUSTOM")
# impyla's auth_mechanism names for HiveServer2's modes (NONE = SASL PLAIN, HiveServer2's default).
_IMPYLA_AUTH = {"NONE": "PLAIN", "NOSASL": "NOSASL", "LDAP": "LDAP", "KERBEROS": "GSSAPI", "CUSTOM": "PLAIN"}


def split_statements(hql: str) -> List[str]:
    """Split HiveQL on ';' outside quotes and comments; drops empty statements and '--' comment-only ones."""
    statements: List[str] = []
    buf: List[str] = []
    quote: Optional[str] = None
    i, n = 0, len(hql)
    while i < n:
        ch = hql[i]
        if quote:
            buf.append(ch)
            if ch == "\\" and i + 1 < n:
                buf.append(hql[i + 1])
                i += 2
                continue
            if ch == quote:
                quote = None
        elif ch in ("'", '"', "`"):
            quote = ch
            buf.append(ch)
        elif ch == "-" and hql[i:i + 2] == "--":
            end = hql.find("\n", i)
            i = n if end == -1 else end
            continue
        elif ch == ";":
            statements.append("".join(buf))
            buf = []
        else:
            buf.append(ch)
        i += 1
    statements.append("".join(buf))
    return [s.strip() for s in statements if s.strip()]


def substitute(hql: str, params: Dict[str, Any], hiveconf: Dict[str, Any]) -> str:
    """Replace ${hivevar:x} and ${x} from params, ${hiveconf:x} from hiveconf. Unknown names are left as written."""
    def _repl(m: "re.Match") -> str:
        ns, name = m.group(1), m.group(2)
        if ns == "hiveconf":
            return str(hiveconf[name]) if name in hiveconf else m.group(0)
        if ns in (None, "hivevar") and name in params:
            return str(params[name])
        return m.group(0)
    return re.sub(r"\$\{(?:(hivevar|hiveconf):)?([A-Za-z_][\w.]*)\}", _repl, hql)


def _connect(component, password: Optional[str]):
    username = component.username
    if component.driver == "impyla":
        from impala.dbapi import connect

        kwargs: Dict[str, Any] = {
            "host": component.host,
            "port": component.port,
            "database": component.database,
            "auth_mechanism": _IMPYLA_AUTH[component.auth],
            "use_ssl": component.use_ssl,
        }
        if username:
            kwargs["user"] = username
        if password:
            kwargs["password"] = password
        if component.auth == "KERBEROS":
            kwargs["kerberos_service_name"] = component.kerberos_service_name
        return connect(**kwargs)

    from pyhive import hive

    kwargs = {"host": component.host, "port": component.port, "database": component.database, "auth": component.auth}
    if username:
        kwargs["username"] = username
    if password and component.auth in ("LDAP", "CUSTOM"):
        kwargs["password"] = password
    if component.auth == "KERBEROS":
        kwargs["kerberos_service_name"] = component.kerberos_service_name
    return hive.Connection(**kwargs)


class HiveQueryAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run HiveQL (inline or from a file) on HiveServer2 via PyHive or impyla, optionally returning the last
    statement's result as a DataFrame.

    ```yaml
    type: dagster_community_components.HiveQueryAssetComponent
    attributes:
      asset_name: hive_daily_rollup
      host: hive.internal
      database: analytics
      auth: LDAP
      username: etl
      password_env_var: HIVE_PASSWORD
      hql: |
        INSERT OVERWRITE TABLE daily_rollup PARTITION (ds='${ds}')
        SELECT user_id, count(*) FROM events WHERE ds='${ds}' GROUP BY user_id;
      params:
        ds: "2026-12-12"
      hiveconf:
        hive.exec.dynamic.partition.mode: nonstrict
    ```
    """

    asset_name: str = Field(description="Dagster asset key.")
    host: str = Field(description="HiveServer2 host name.")
    port: int = Field(default=10000, description="HiveServer2 Thrift port.")
    database: str = Field(default="default", description="Database (schema) the session starts in.")
    auth: str = Field(default="NONE", description="HiveServer2 authentication: NONE (SASL plain, the default), NOSASL, LDAP, KERBEROS or CUSTOM.")
    username: Optional[str] = Field(default=None, description="User name (LDAP/CUSTOM login, or the user the session runs as).")
    password_env_var: Optional[str] = Field(default=None, description="Env var holding the password (LDAP/CUSTOM auth).", json_schema_extra={"ui:widget": "env_var"})
    kerberos_service_name: str = Field(default="hive", description="Kerberos service name of HiveServer2 (auth KERBEROS; needs a valid ticket in the environment).")
    driver: str = Field(default="pyhive", description="Client library: 'pyhive' (pip install 'pyhive[hive]') or 'impyla' (pip install impyla).")
    use_ssl: bool = Field(default=False, description="Connect over TLS (impyla driver).")
    hql: Optional[str] = Field(default=None, description="HiveQL to run; several statements separated by ';' run in order.")
    hql_file: Optional[str] = Field(default=None, description="Path to a .hql/.sql file to run instead of hql.")
    params: Optional[Dict[str, Any]] = Field(default=None, description="Values for ${name} and ${hivevar:name} placeholders in the HiveQL.")
    hiveconf: Optional[Dict[str, Any]] = Field(default=None, description="Hive properties set for the session (SET key=value before the statements); also fill ${hiveconf:name} placeholders.")
    fetch_results: bool = Field(default=False, description="Return the last statement's rows as a pandas DataFrame (stored by the IO manager) instead of only metadata.")
    max_rows: Optional[int] = Field(default=None, description="With fetch_results: fetch at most this many rows.")
    preview_rows: int = Field(default=10, description="With fetch_results: rows shown in the preview metadata (0 for none).")
    dry_run: bool = Field(default=False, description="Log and record the statements without connecting to Hive.")

    group_name: str = Field(default="hive", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys this query waits for.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog (default ['hive']).")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network errors.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(default="fixed", description="Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'.")
    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool (slots configured at the deployment level).")
    timeout_seconds: Optional[float] = Field(default=None, description="Fail the step if the statements haven't finished after this many seconds (bounds the step's wait; the query may keep running on the server).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        data = coerce_field_shapes(data, lists=("deps", "owners", "kinds"), tags=("asset_tags",))
        if isinstance(data, dict) and isinstance(data.get("auth"), str):
            data["auth"] = data["auth"].strip().upper()
        if isinstance(data, dict) and isinstance(data.get("driver"), str):
            data["driver"] = data["driver"].strip().lower()
        return data

    @model_validator(mode="after")
    def _validate(self):
        if bool(self.hql) == bool(self.hql_file):
            raise ValueError("HiveQueryAssetComponent: set exactly one of hql or hql_file.")
        if self.auth not in _AUTH_MODES:
            raise ValueError(f"HiveQueryAssetComponent: auth must be one of {', '.join(_AUTH_MODES)}; got {self.auth!r}.")
        if self.driver not in ("pyhive", "impyla"):
            raise ValueError(f"HiveQueryAssetComponent: driver must be 'pyhive' or 'impyla'; got {self.driver!r}.")
        if self.max_rows is not None and self.max_rows < 0:
            raise ValueError("HiveQueryAssetComponent: max_rows must be >= 0.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Hive Query", editable=True)

    def _statements(self) -> List[str]:
        text = self.hql
        if self.hql_file:
            with open(self.hql_file, encoding="utf-8") as f:
                text = f.read()
        text = substitute(text or "", self.params or {}, self.hiveconf or {})
        sets = [f"SET {k}={v}" for k, v in (self.hiveconf or {}).items()]
        return sets + split_statements(text)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]

        _retry_policy = None
        if component.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (component.retry_policy_backoff or "fixed").lower()
            _retry_policy = RetryPolicy(
                max_retries=component.retry_policy_max_retries,
                delay=component.retry_policy_delay_seconds or 1,
                backoff=None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()],
            )

        @dg.asset(
            key=dg.AssetKey.from_user_string(component.asset_name),
            description=component.description or f"HiveQL on {component.host}/{component.database}",
            group_name=component.group_name,
            deps=deps_keys,
            owners=component.owners or [],
            tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else {"hive"},
            retry_policy=_retry_policy,
            pool=component.pool,
        )
        def _hive_query(context: dg.AssetExecutionContext):
            statements = component._statements()
            metadata: Dict[str, Any] = {
                "host": dg.MetadataValue.text(f"{component.host}:{component.port}/{component.database}"),
                "statement_count": dg.MetadataValue.int(len(statements)),
                "statements": dg.MetadataValue.md("\n\n".join(f"```sql\n{s}\n```" for s in statements)[:20000]),
                "dry_run": dg.MetadataValue.bool(component.dry_run),
            }
            if component.dry_run:
                for s in statements:
                    context.log.info(f"[dry_run] would run: {s}")
                return dg.MaterializeResult(metadata=metadata)

            def _do():
                import os

                password = None
                if component.password_env_var:
                    password = os.environ.get(component.password_env_var)
                    if password is None:
                        raise dg.Failure(description=f"Env var {component.password_env_var!r} (password_env_var) is not set.")
                conn = _connect(component, password)
                started = time.time()
                columns: List[str] = []
                rows: List[Any] = []
                try:
                    cursor = conn.cursor()
                    for i, statement in enumerate(statements, 1):
                        context.log.info(f"[{i}/{len(statements)}] {statement[:500]}")
                        try:
                            cursor.execute(statement)
                        except Exception as exc:  # noqa: BLE001 -- surface which statement failed
                            raise dg.Failure(description=f"Hive statement {i} of {len(statements)} failed: {exc}\n{statement[:2000]}") from exc
                    if component.fetch_results and cursor.description:
                        columns = [d[0].split(".", 1)[-1] for d in cursor.description]
                        rows = cursor.fetchmany(component.max_rows) if component.max_rows is not None else cursor.fetchall()
                    try:
                        cursor.close()
                    except Exception:  # noqa: BLE001
                        pass
                finally:
                    try:
                        conn.close()
                    except Exception:  # noqa: BLE001
                        pass
                return {"columns": columns, "rows": rows, "duration": time.time() - started}

            outcome = _run_with_timeout(_do, component.timeout_seconds)
            metadata["duration_seconds"] = dg.MetadataValue.float(round(outcome["duration"], 3))
            if not component.fetch_results:
                return dg.MaterializeResult(metadata=metadata)

            import pandas as pd

            df = pd.DataFrame([list(r) for r in outcome["rows"]], columns=outcome["columns"] or None)
            metadata["row_count"] = dg.MetadataValue.int(len(df))
            metadata["columns"] = dg.MetadataValue.json(list(map(str, df.columns)))
            if component.preview_rows and len(df):
                try:
                    metadata["preview"] = dg.MetadataValue.md(df.head(component.preview_rows).to_markdown(index=False))
                except ImportError:  # to_markdown needs tabulate
                    metadata["preview"] = dg.MetadataValue.text(df.head(component.preview_rows).to_string(index=False))
            return dg.Output(df, metadata=metadata)

        return dg.Definitions(assets=[_hive_query])
