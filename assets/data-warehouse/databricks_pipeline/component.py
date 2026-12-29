"""DatabricksPipelineComponent: chain Databricks work (jobs, notebooks, Lakeflow Declarative Pipelines updates, SQL on a
SQL warehouse) in one Dagster asset, with Azure Data Factory-style control flow.

The steps run in order through the same pipeline interpreter as the `*_pipeline` components (pandas, polars,
warehouse, pyspark, snowpark, snowflake): parameters from run config, variables, foreach / if / switch / until /
execute_pipeline, depends_on with Succeeded / Failed / Completed / Skipped, retries, timeouts, inactive steps, ADF
expressions. On top of those, native Databricks steps:

    type: dagster_community_components.DatabricksPipelineComponent
    attributes:
      asset_name: nightly_sales
      warehouse_id_env_var: DATABRICKS_WAREHOUSE_ID     # for sql steps and data steps
      parameters:
        run_date: {type: string, default: "2026-01-01"}
      steps:
        - {name: ingest, op: run_job, job_name: ingest_sales, job_parameters: {run_date: "@pipeline().parameters.run_date"}}
        - {name: refresh, op: run_pipeline, pipeline_name: sales_dlt, depends_on: ingest}
        - {name: score, op: run_notebook, notebook_path: /Repos/ml/score, depends_on: refresh,
           parameters: {run_date: "@pipeline().parameters.run_date"}}
        - {name: audit, op: sql, depends_on: score,
           statement: "INSERT INTO ops.audit VALUES (@{pipeline().RunId}, @{activity('score').output.notebookOutput})"}

Data stays in Databricks: a data step ({id, source: {kind: table | sql}}) is a SQL relation that runs on the SQL
warehouse only when read (a write step, a lookup, a rowCount). `@{...}` inside SQL text is sent as a named statement
parameter, never spliced into the SQL; object names (tables, views) must be plain Unity Catalog names.
"""
import base64
import base64 as _b64
import itertools
import json
import json as _json
import os
import re
import threading
import time
import urllib.parse
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

import dagster as dg
from dagster import (
    AssetExecutionContext,
    BackfillPolicy,
    Component,
    ComponentLoadContext,
    DailyPartitionsDefinition,
    Definitions,
    DynamicPartitionsDefinition,
    HourlyPartitionsDefinition,
    MetadataValue,
    Model,
    MonthlyPartitionsDefinition,
    MultiPartitionsDefinition,
    Resolvable,
    StaticPartitionsDefinition,
    WeeklyPartitionsDefinition,
)
from pydantic import Field, model_validator


def _build_partitions_def(partition_type, partition_start, partition_values, dynamic_partition_name,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if not partition_type:
        return None
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start.")
    if partition_type == "daily":   return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":  return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly": return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":  return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values: raise ValueError("partition_type='static' requires partition_values.")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name: raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values or not partition_start:
            raise ValueError("partition_type='multi' requires partition_values + partition_start.")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    from dagster import EnvVar

    value = EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


# BEGIN pipeline-engine interpreter (engine-neutral; keep identical across the *_pipeline components that carry it)

class PipelineExprError(Exception):
    """A pipeline expression could not be parsed or evaluated."""


class PipelineFail(Exception):
    """A fail step (or a loop that ran out of time/iterations)."""

    def __init__(self, message: str, error_code: str = ""):
        super().__init__(f"{error_code}: {message}" if error_code else message)
        self.error_code = error_code


# ---- pipeline (@) expressions -----------------------------------------------------------------------------------

_PX_TOKEN = re.compile(
    r"\s*(?:(?P<str>'(?:[^']|'')*')|(?P<num>-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?)|(?P<id>[A-Za-z_][A-Za-z0-9_]*)"
    r"|(?P<op>\?\.|\?\[|[(),.\[\]]))"
)


def _px_lex(src: str):
    toks, pos, src = [], 0, src.rstrip()
    while pos < len(src):
        m = _PX_TOKEN.match(src, pos)
        if not m or m.end() == pos:
            raise PipelineExprError(f"cannot read expression {src!r} at position {pos}")
        toks.append((m.lastgroup, m.group(m.lastgroup)))
        pos = m.end()
    return toks


class _PxParser:
    def __init__(self, src: str):
        self.src, self.toks, self.i = src, _px_lex(src), 0

    def _peek(self):
        return self.toks[self.i] if self.i < len(self.toks) else (None, None)

    def _take(self, text=None):
        k, v = self._peek()
        if k is None or (text is not None and v != text):
            raise PipelineExprError(f"expected {text or 'more'} in expression {self.src!r}")
        self.i += 1
        return k, v

    def parse(self):
        node = self._expr()
        if self.i != len(self.toks):
            raise PipelineExprError(f"unexpected {self._peek()[1]!r} in expression {self.src!r}")
        return node

    def _expr(self):
        k, v = self._take()
        if k == "str":
            node = ("lit", v[1:-1].replace("''", "'"))
        elif k == "num":
            node = ("lit", float(v) if any(c in v for c in ".eE") else int(v))
        elif k == "id" and self._peek()[1] == "(":
            self._take("(")
            args = []
            if self._peek()[1] != ")":
                args.append(self._expr())
                while self._peek()[1] == ",":
                    self._take(",")
                    args.append(self._expr())
            self._take(")")
            node = ("call", v.lower(), args)
        elif k == "id" and v.lower() in ("true", "false", "null"):
            node = ("lit", {"true": True, "false": False, "null": None}[v.lower()])
        else:
            raise PipelineExprError(f"{v!r} is not a literal or function call in expression {self.src!r}")
        while True:
            k, v = self._peek()
            if v in (".", "?."):
                self._take()
                nk, name = self._take()
                if nk != "id":
                    raise PipelineExprError(f"expected a property name after {v!r} in expression {self.src!r}")
                node = ("get", node, ("lit", name), v == "?.")
            elif v in ("[", "?["):
                self._take()
                key = self._expr()
                self._take("]")
                node = ("get", node, key, v == "?[")
            else:
                return node


_PX_CACHE: Dict[str, Any] = {}


def _px_compile(src: str):
    node = _PX_CACHE.get(src)
    if node is None:
        node = _PX_CACHE[src] = _PxParser(src).parse()
    return node


def _split_interp(s: str):
    """'a @{x} b' -> [('text','a '), ('expr','x'), ('text',' b')]; quotes inside @{...} may hold '}'."""
    parts, buf, i = [], [], 0
    while i < len(s):
        if s.startswith("@{", i):
            j, quoted = i + 2, False
            while j < len(s) and (quoted or s[j] != "}"):
                if s[j] == "'":
                    quoted = not quoted
                j += 1
            if j >= len(s):
                raise PipelineExprError(f"unclosed '@{{' in {s!r}")
            parts.append(("text", "".join(buf)))
            parts.append(("expr", s[i + 2:j]))
            buf, i = [], j + 1
        else:
            buf.append(s[i])
            i += 1
    parts.append(("text", "".join(buf)))
    return parts


def _px_string(v) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if v is None:
        return ""
    if isinstance(v, (dict, list)):
        return _json.dumps(v, default=str)
    return str(v)


def _truthy(v) -> bool:
    if isinstance(v, str):
        return v.strip().lower() == "true"
    return bool(v)


def _ci_key(d: dict, name):
    if name in d:
        return name
    low = str(name).lower()
    return next((k for k in d if str(k).lower() == low), name)


def _px_get(obj, key, optional: bool):
    if isinstance(obj, dict):
        k = _ci_key(obj, key)
        if k in obj:
            return obj[k]
        if optional:
            return None
        raise PipelineExprError(f"no property {key!r} (has: {', '.join(map(str, list(obj)[:20]))})")
    if isinstance(obj, (list, tuple)) and isinstance(key, int):
        if -len(obj) <= key < len(obj):
            return obj[key]
        if optional:
            return None
        raise PipelineExprError(f"index {key} is out of range for an array of {len(obj)}")
    if obj is None and optional:
        return None
    raise PipelineExprError(f"cannot read {key!r} of {type(obj).__name__}")


_DT_INPUTS = ("%m/%d/%Y %H:%M:%S", "%m/%d/%Y", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d")
_NET_TOKEN = re.compile(r"y{1,5}|M{1,4}|d{1,4}|H{1,2}|h{1,2}|m{1,2}|s{1,2}|f{1,7}|t{1,2}|K|'[^']*'|\\.|.", re.S)


def _parse_dt(s) -> datetime:
    if isinstance(s, datetime):
        return s if s.tzinfo else s.replace(tzinfo=timezone.utc)
    t = re.sub(r"(\.\d{6})\d+", r"\1", str(s).strip().replace("Z", "+00:00"))
    try:
        d = datetime.fromisoformat(t)
    except ValueError:
        for f in _DT_INPUTS:
            try:
                d = datetime.strptime(str(s).strip(), f)
                break
            except ValueError:
                continue
        else:
            raise PipelineExprError(f"cannot read {s!r} as a timestamp")
    return d if d.tzinfo else d.replace(tzinfo=timezone.utc)


def _net_format(d: datetime, fmt: Optional[str]) -> str:
    """The common .NET custom format tokens formatDateTime uses (yyyy, MM, dd, HH, mm, ss, fff, tt, K); default is ISO 8601."""
    fmt = fmt or "yyyy-MM-ddTHH:mm:ss.fffffffK"
    out = []
    for m in _NET_TOKEN.finditer(fmt):
        t, c = m.group(0), m.group(0)[0]
        if c == "'":
            out.append(t[1:-1])
        elif c == "\\" and len(t) == 2:
            out.append(t[1])
        elif c == "y":
            out.append(f"{d.year:04d}" if len(t) >= 4 else f"{d.year % 100:02d}")
        elif c == "M":
            out.append({1: str(d.month), 2: f"{d.month:02d}", 3: d.strftime("%b"), 4: d.strftime("%B")}[len(t)])
        elif c == "d":
            out.append({1: str(d.day), 2: f"{d.day:02d}", 3: d.strftime("%a"), 4: d.strftime("%A")}[len(t)])
        elif c in "Hh":
            h = d.hour if c == "H" else (d.hour % 12 or 12)
            out.append(f"{h:02d}" if len(t) == 2 else str(h))
        elif c == "m":
            out.append(f"{d.minute:02d}" if len(t) == 2 else str(d.minute))
        elif c == "s":
            out.append(f"{d.second:02d}" if len(t) == 2 else str(d.second))
        elif c == "f":
            out.append(f"{d.microsecond:06d}0"[:len(t)])
        elif c == "t":
            out.append(("AM" if d.hour < 12 else "PM")[:len(t)])
        elif c == "K":
            off = d.utcoffset()
            out.append("" if off is None else ("Z" if off == timedelta(0) else d.strftime("%z")[:3] + ":" + d.strftime("%z")[3:]))
        else:
            out.append(t)
    return "".join(out)


def _shift_dt(v, delta: timedelta, fmt=None) -> str:
    return _net_format(_parse_dt(v) + delta, fmt)


def _add_months(d: datetime, n: int) -> datetime:
    import calendar
    m0 = d.month - 1 + n
    y, m = d.year + m0 // 12, m0 % 12 + 1
    return d.replace(year=y, month=m, day=min(d.day, calendar.monthrange(y, m)[1]))


def _shift_unit(d: datetime, n, unit) -> datetime:
    u = str(unit).lower().rstrip("s")
    if u in ("second", "minute", "hour", "day", "week"):
        return d + timedelta(**{u + "s": n})
    if u in ("month", "year"):
        return _add_months(d, int(n) * (12 if u == "year" else 1))
    raise PipelineExprError(f"time unit {unit!r} is not supported")


def _ticks(v) -> int:
    d = _parse_dt(v).astimezone(timezone.utc).replace(tzinfo=None)
    delta = d - datetime(1, 1, 1)
    return (delta.days * 86400 + delta.seconds) * 10_000_000 + delta.microseconds * 10


def _px_union(*a):
    if all(isinstance(x, dict) for x in a):
        out: dict = {}
        for x in a:
            out.update(x)
        return out
    out_l: list = []
    for x in a:
        for i in x:
            if i not in out_l:
                out_l.append(i)
    return out_l


def _px_div(a, b):
    return a // b if isinstance(a, int) and isinstance(b, int) else a / b


def _px_int(v):
    return int(float(v)) if isinstance(v, str) and "." in v else int(v)


# ADF function names (lower-cased) -> implementation. pipeline(), activity(), variables(), item() and env() are
# handled by the evaluator because they read run state.
_PX_FUNCS = {
    "equals": lambda a, b: a == b, "not": lambda a: not _truthy(a), "and": lambda *a: all(_truthy(x) for x in a),
    "or": lambda *a: any(_truthy(x) for x in a), "greater": lambda a, b: a > b, "greaterorequals": lambda a, b: a >= b,
    "less": lambda a, b: a < b, "lessorequals": lambda a, b: a <= b,
    "add": lambda a, b: a + b, "sub": lambda a, b: a - b, "mul": lambda a, b: a * b, "div": _px_div, "mod": lambda a, b: a % b,
    "concat": lambda *a: [i for x in a for i in x] if a and all(isinstance(x, list) for x in a) else "".join(_px_string(x) for x in a),
    "string": _px_string, "int": _px_int, "float": float, "bool": _truthy,
    "json": lambda v: _json.loads(v) if isinstance(v, str) else v,
    "length": len, "empty": lambda c: c is None or len(c) == 0, "first": lambda c: c[0] if len(c) else None,
    "last": lambda c: c[-1] if len(c) else None, "contains": lambda c, v: (str(v) in c) if isinstance(c, str) else (v in c),
    "startswith": lambda s, p: str(s).lower().startswith(str(p).lower()), "endswith": lambda s, p: str(s).lower().endswith(str(p).lower()),
    "tolower": lambda s: str(s).lower(), "toupper": lambda s: str(s).upper(), "trim": lambda s: str(s).strip(),
    "substring": lambda s, start, n=None: str(s)[start:] if n is None else str(s)[start:start + n],
    "replace": lambda s, a, b: str(s).replace(a, b), "split": lambda s, sep: str(s).split(sep),
    "join": lambda a, sep: sep.join(_px_string(x) for x in a), "indexof": lambda s, v: str(s).lower().find(str(v).lower()),
    "lastindexof": lambda s, v: str(s).lower().rfind(str(v).lower()), "coalesce": lambda *a: next((x for x in a if x is not None), None),
    "createarray": lambda *a: list(a), "array": lambda v: [v], "union": _px_union,
    "intersection": lambda first, *rest: [x for x in first if all(x in o for o in rest)],
    "take": lambda c, n: c[:n], "skip": lambda c, n: c[n:], "range": lambda start, n: list(range(start, start + n)),
    "min": lambda *a: min(a[0]) if len(a) == 1 and isinstance(a[0], list) else min(a),
    "max": lambda *a: max(a[0]) if len(a) == 1 and isinstance(a[0], list) else max(a),
    "utcnow": lambda fmt=None: _net_format(datetime.now(timezone.utc), fmt),
    "formatdatetime": lambda v, fmt=None: _net_format(_parse_dt(v), fmt),
    "adddays": lambda v, n, fmt=None: _shift_dt(v, timedelta(days=n), fmt),
    "addhours": lambda v, n, fmt=None: _shift_dt(v, timedelta(hours=n), fmt),
    "addminutes": lambda v, n, fmt=None: _shift_dt(v, timedelta(minutes=n), fmt),
    "addseconds": lambda v, n, fmt=None: _shift_dt(v, timedelta(seconds=n), fmt),
    "startofday": lambda v, fmt=None: _net_format(_parse_dt(v).replace(hour=0, minute=0, second=0, microsecond=0), fmt),
    "addtotime": lambda v, n, unit, fmt=None: _net_format(_shift_unit(_parse_dt(v), n, unit), fmt),
    "subtractfromtime": lambda v, n, unit, fmt=None: _net_format(_shift_unit(_parse_dt(v), -n, unit), fmt),
    "getfuturetime": lambda n, unit, fmt=None: _net_format(_shift_unit(datetime.now(timezone.utc), n, unit), fmt),
    "getpasttime": lambda n, unit, fmt=None: _net_format(_shift_unit(datetime.now(timezone.utc), -n, unit), fmt),
    "startofhour": lambda v, fmt=None: _net_format(_parse_dt(v).replace(minute=0, second=0, microsecond=0), fmt),
    "startofmonth": lambda v, fmt=None: _net_format(_parse_dt(v).replace(day=1, hour=0, minute=0, second=0, microsecond=0), fmt),
    "dayofyear": lambda v: _parse_dt(v).timetuple().tm_yday, "ticks": _ticks,
    "rand": lambda lo, hi: __import__("random").randrange(int(lo), int(hi)),
    "datauri": lambda s: "data:text/plain;charset=utf-8;base64," + _b64.b64encode(str(s).encode()).decode(),
    "datauritostring": lambda s: _b64.b64decode(str(s).split(",", 1)[1]).decode(),
    "dayofmonth": lambda v: _parse_dt(v).day, "dayofweek": lambda v: (_parse_dt(v).weekday() + 1) % 7,
    "guid": lambda fmt="D": uuid.uuid4().hex if str(fmt).upper() == "N" else str(uuid.uuid4()),
    "base64": lambda s: _b64.b64encode(str(s).encode()).decode(), "base64tostring": lambda s: _b64.b64decode(s).decode(),
    "uricomponent": lambda s: urllib.parse.quote(str(s), safe=""), "uricomponenttostring": lambda s: urllib.parse.unquote(str(s)),
}
_PX_STATEFUL = {"pipeline", "trigger", "activity", "variables", "item", "env", "if"}


def _px_eval(node, run, scope):
    kind = node[0]
    if kind == "lit":
        return node[1]
    if kind == "get":
        return _px_get(_px_eval(node[1], run, scope), _px_eval(node[2], run, scope), node[3])
    name, args = node[1], node[2]
    if name == "if":                                      # lazy, so the untaken branch may reference what does not exist
        if len(args) != 3:
            raise PipelineExprError("if() takes 3 arguments")
        return _px_eval(args[1] if _truthy(_px_eval(args[0], run, scope)) else args[2], run, scope)
    vals = [_px_eval(a, run, scope) for a in args]
    if name == "pipeline":
        return run.pipeline_object()
    if name == "trigger":                                 # a Dagster run is the trigger: its start time, no trigger outputs
        return {"startTime": run.trigger_time, "scheduledTime": run.trigger_time, "name": "Manual", "outputs": {}}
    if name == "activity":
        return scope.activity(vals[0])
    if name == "variables":
        return run.var(vals[0])
    if name == "item":
        return scope.item()
    if name == "env":
        if len(vals) > 1:                                 # env('NAME', default): the default when unset or empty
            return os.environ.get(vals[0]) or vals[1]
        if vals[0] not in os.environ:
            raise PipelineExprError(f"environment variable {vals[0]!r} is not set")
        return os.environ[vals[0]]
    fn = _PX_FUNCS.get(name)
    if fn is None:
        raise PipelineExprError(f"unknown function {name}()")
    try:
        return fn(*vals)
    except PipelineExprError:
        raise
    except Exception as e:                                # noqa: BLE001 - re-raised with the function named
        raise PipelineExprError(f"{name}() failed: {e}") from e


def _resolve(value, run, scope):
    """Evaluate the pipeline expressions in a step field: '@expr' -> its value, 'a @{x} b' -> a string, '@@x' -> '@x'."""
    if isinstance(value, str):
        if value.startswith("@@"):
            return value[1:]
        if value.startswith("@") and not value.startswith("@{"):
            return _px_eval(_px_compile(value[1:]), run, scope)
        if "@{" in value:
            return "".join(t if k == "text" else _px_string(_px_eval(_px_compile(t), run, scope)) for k, t in _split_interp(value))
        return value
    if isinstance(value, list):
        return [_resolve(v, run, scope) for v in value]
    if isinstance(value, dict):
        return {k: _resolve(v, run, scope) for k, v in value.items()}
    return value


def _check_px(value, where: str):
    """Parse (not evaluate) every pipeline expression in a field, so a typo fails at load time (dg check defs)."""
    try:
        if isinstance(value, str):
            if value.startswith("@") and not value.startswith(("@@", "@{")):
                _px_compile(value[1:])
            elif "@{" in value:
                for k, t in _split_interp(value):
                    if k == "expr":
                        _px_compile(t)
        elif isinstance(value, list):
            for v in value:
                _check_px(v, where)
        elif isinstance(value, dict):
            for v in value.values():
                _check_px(v, where)
    except PipelineExprError as e:
        raise ValueError(f"{where}: {e}") from None


# ---- SQL text --------------------------------------------------------------------------------------------------

def _sql_literal(v, style: str = "safe") -> str:
    """A value as a SQL literal. Strings are quoted for the engine's SQL dialect (`style`):
    - "standard": '' for a quote (DuckDB, Postgres, SQL Server: a backslash is an ordinary character).
    - "backslash": \\ and \' (Spark / Databricks SQL, BigQuery: a backslash escapes the next character).
    - "safe" (the default, also for a database the engine cannot see): \\ and ''. It cannot be escaped out of in either
      kind of dialect (Snowflake and MySQL read it exactly); a backslash in the value is doubled on a standard one.
    Doubling quotes alone is not enough where a backslash escapes: \' would end the string early."""
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, (int, float)):
        return repr(v)
    if isinstance(v, (list, tuple)):
        return ", ".join(_sql_literal(x, style) for x in v)   # for IN (@{...})
    s = str(v)
    if style == "standard":
        return "'" + s.replace("'", "''") + "'"
    s = s.replace("\\", "\\\\")
    return "'" + (s.replace("'", "\\'") if style == "backslash" else s.replace("'", "''")) + "'"


def _in_sql_string(text: str) -> bool:
    """True when SQL text ends inside a '...' string literal, so a value spliced in there needs escaping but no quotes of
    its own. Comments and "..." / [...] / `...` names are skipped. False when unsure (a backslash before a quote is an
    escape in some dialects only): the value is then quoted, which can fail to parse but cannot inject."""
    i, n, inside = 0, len(text), False
    while i < n:
        ch = text[i]
        if inside:
            if ch == "\\" and text[i + 1:i + 2] == "'":
                return False
            if ch == "'":
                inside = False
        elif ch == "'":
            inside = True
        elif text.startswith("--", i):
            j = text.find("\n", i)
            if j < 0:
                return False
            i = j
        elif text.startswith("/*", i):
            j = text.find("*/", i)
            if j < 0:
                return False
            i = j + 1
        elif ch in '"[`':
            j = text.find("]" if ch == "[" else ch, i + 1)
            if j < 0:
                return False
            i = j
        i += 1
    return inside


def _splice_sql(value: str, run, scope, style: str) -> str:
    out, seen = [], ""                                    # seen: the text written so far, without the values
    for k, t in _split_interp(value):
        if k == "text":
            out.append(t)
            seen += t
            continue
        v = _px_eval(_px_compile(t), run, scope)
        if _in_sql_string(seen):                          # ADF's own spelling: '@{x}' or '%@{x}%'
            out.append(_sql_literal(_px_string(v), style)[1:-1] if v is not None else "")
        else:
            out.append(_sql_literal(v, style))
            seen += "0"
    return "".join(out)


def _resolve_sql(value, run, scope, style=None):
    """Like _resolve, for fields that hold SQL text (a predicate, an expression, a query): each '@{...}' becomes a SQL
    literal ('O''Brien', 42, NULL, a list for IN (...)), so a parameter cannot inject SQL; already inside quotes
    ('@{x}', '%@{x}%') it is escaped and keeps those quotes. A whole-field '@expr' is
    evaluated as usual: that is SQL text you chose to compute. Strings are quoted in the engine's style
    (engine.sql_string_style, default "safe"; see _sql_literal)."""
    style = style or getattr(run.engine, "sql_string_style", "safe")
    if isinstance(value, str) and "@{" in value and not value.startswith("@@"):
        return _splice_sql(value, run, scope, style)
    if isinstance(value, list):
        return [_resolve_sql(v, run, scope, style) for v in value]
    if isinstance(value, dict):
        return {k: _resolve_sql(v, run, scope, style) for k, v in value.items()}
    return _resolve(value, run, scope)


# ---- steps ------------------------------------------------------------------------------------------------------

CONDITIONS = {"succeeded": "Succeeded", "failed": "Failed", "completed": "Completed", "skipped": "Skipped"}
CONTROL_OPS = {"filter", "foreach", "if", "switch", "until", "set_variable", "append_variable", "fail", "wait", "execute_pipeline"}
DATA_OPS = {"data", "copy", "write", "lookup", "get_metadata", "invoke_component", "call_resource", "call_python"}
ASSET_KEY_OPS = {"copy", "write", "invoke_component", "call_resource", "call_python"}      # steps whose asset_key becomes an asset
MARKS = {"succeeded": "Succeeded", "failed": "Failed", "skipped": "Skipped"}
_REQUIRED = {
    "filter": ("items", "condition"), "foreach": ("items", "steps"), "if": ("condition",), "switch": ("expression",),
    "until": ("condition", "steps"), "set_variable": ("variable", "value"), "append_variable": ("variable", "value"),
    "fail": ("message",), "wait": ("seconds",), "data": (), "copy": ("source", "sink"), "write": ("input",), "lookup": (), "get_metadata": ("path",), "execute_pipeline": ("pipeline",),
    "invoke_component": ("component_type",), "call_resource": ("resource_key", "method"), "call_python": ("function",),
}
_NESTED = {"foreach": ("steps",), "until": ("steps",), "if": ("if_true", "if_false"), "switch": ("default",)}

# Keys of a data source spec that hold SQL text ('@{...}' in them becomes a SQL literal).
_SQL_SOURCE_KEYS = ("query", "sql")


def _resolve_source(src, run, scope):
    """Resolve a data source spec: SQL text in it ('query' / 'sql') gets SQL literals, everything else resolves as usual."""
    if not isinstance(src, dict):
        return _resolve(src, run, scope)
    style = "safe" if src.get("resource_key") or src.get("url_env_var") else None    # SQL for another database: its dialect is unknown here
    return {k: (_resolve_sql(v, run, scope, style) if k in _SQL_SOURCE_KEYS else _resolve(v, run, scope)) for k, v in src.items()}


def _norm_deps(raw, where: str):
    """depends_on: 'A' | ['A', {step: B, conditions: [Failed]}] | {A: Succeeded, B: [Failed, Skipped]} -> [(name, [conds])]."""
    if raw is None:
        return []
    items = list(raw.items()) if isinstance(raw, dict) else ([raw] if isinstance(raw, str) else list(raw))
    out = []
    for it in items:
        if isinstance(it, tuple):
            name, conds = it
        elif isinstance(it, str):
            name, conds = it, ["Succeeded"]
        elif isinstance(it, dict):
            name = it.get("step") or it.get("activity")
            conds = it.get("conditions", it.get("condition", ["Succeeded"]))
        else:
            raise ValueError(f"{where}: cannot read depends_on entry {it!r}")
        conds = [conds] if isinstance(conds, str) else list(conds)
        try:
            conds = [CONDITIONS[str(c).lower()] for c in conds]
        except KeyError:
            raise ValueError(f"{where}: depends_on conditions must be Succeeded, Failed, Completed or Skipped, got {conds!r}") from None
        out.append((str(name), conds))
    return out


def _switch_cases(step) -> list:
    cases = step.get("cases") or []
    if isinstance(cases, dict):
        return [(str(k), v or []) for k, v in cases.items()]
    return [(_px_string(c.get("value")), c.get("steps") or []) for c in cases]


def normalize_steps(steps, variables: dict, seen: Optional[set] = None, path: str = "steps") -> list:
    """Validate a step list (recursively) and return a copy with '_deps' parsed. Raises ValueError with the step's path."""
    seen = set() if seen is None else seen
    out, earlier = [], []
    for i, raw in enumerate(steps or []):
        where = f"{path}[{i}]"
        if not isinstance(raw, dict):
            raise ValueError(f"{where}: a step is a mapping: a data step (id, source, operations) or a step with name and op")
        st = dict(raw)
        if True in st and "expression" not in st:          # YAML 1.1 reads an unquoted `on:` key as True
            st["expression"] = st.pop(True)
        if "op" not in st and st.get("id"):                 # the component's own data step: {id, source, operations}
            st["op"] = "data"
            st.setdefault("name", st["id"])
        if "from" in st and "input" not in st:              # write: `from:` (the sinks: spelling) names the dataset too
            st["input"] = st.pop("from")
        name, op = st.get("name"), str(st.get("op", "")).lower()
        if not name:
            raise ValueError(f"{where}: every step needs a name")
        where = f"{path}[{i}] ({name})"
        if op not in _REQUIRED:
            raise ValueError(f"{where}: unknown op {st.get('op')!r}; ops are {sorted(CONTROL_OPS)} and {sorted(DATA_OPS)}")
        if str(name).lower() in seen:
            raise ValueError(f"{where}: step names must be unique across the whole pipeline (as in ADF)")
        seen.add(str(name).lower())
        missing = [f for f in _REQUIRED[op] if st.get(f) in (None, "", [])]
        if missing:
            raise ValueError(f"{where}: op {op} needs {', '.join(missing)}")
        st["op"] = op
        st["_deps"] = _norm_deps(st.get("depends_on"), where)
        state = str(st.get("state") or ("inactive" if _truthy(st.get("inactive", False)) else "active")).lower()
        if state not in ("active", "inactive"):
            raise ValueError(f"{where}: state must be active or inactive, got {st.get('state')!r}")
        mark = str(st.get("on_inactive_mark_as") or "Succeeded").lower()
        if mark not in MARKS:
            raise ValueError(f"{where}: on_inactive_mark_as must be Succeeded, Failed or Skipped")
        st["_inactive"] = MARKS[mark] if state == "inactive" else None
        for dep, _ in st["_deps"]:
            if dep.lower() not in earlier:
                raise ValueError(f"{where}: depends_on {dep!r} is not an earlier step in the same step list")
        if op in ("set_variable", "append_variable") and _ci_key(variables, st["variable"]) not in variables:
            raise ValueError(f"{where}: variable {st['variable']!r} is not declared under variables:")
        if op == "lookup" and not (st.get("input") or st.get("source") or st.get("query")):
            raise ValueError(f"{where}: lookup needs input (a dataset), source (a file or URL) or query (with resource_key)")
        if op == "copy":
            sink = st["sink"]
            if not globals().get("_COPY_STEPS"):
                raise ValueError(f"{where}: copy steps are for pandas_pipeline and polars_pipeline; here use a data step and a write")
            if not isinstance(st["source"], dict) or not isinstance(sink, dict) or not (sink.get("path") or sink.get("table")):
                raise ValueError(f"{where}: copy needs source (as on a data step) and sink with path (a file) or table (a database)")
            if st.get("pre_copy_script") and not sink.get("resource_key"):
                raise ValueError(f"{where}: pre_copy_script runs on the sink's database, so the sink needs table and resource_key")
        if op == "write" and not (st.get("path") or st.get("table")):
            raise ValueError(f"{where}: write needs path (a file) or table (a database)")
        nested = {f: st.get(f) for f in _NESTED.get(op, ())}
        if op == "switch":
            cases = _switch_cases(st)
            st["cases"] = [{"value": v, "steps": normalize_steps(s, variables, seen, f"{where}.cases[{v}]")} for v, s in cases]
        for f, sub in nested.items():
            st[f] = normalize_steps(sub or [], variables, seen, f"{where}.{f}")
        for f, v in st.items():
            if f in nested or (isinstance(f, str) and f.startswith("_")) or f in ("cases", "name", "op", "depends_on", "id"):
                continue
            _check_px(v, f"{where}.{f}")
        earlier.append(str(name).lower())
        out.append(st)
    return out


def _met(statuses: dict, deps) -> bool:
    for name, conds in deps:
        s = statuses.get(_ci_key(statuses, name))
        if not any(c == s or (c == "Completed" and s in ("Succeeded", "Failed")) for c in conds):
            return False
    return True


def _scope_failure(steps, statuses) -> Optional[str]:
    """ADF's rule for whether a step list failed: judge every leaf (a step nothing depends on); a skipped leaf is judged
    by its parents instead. So a lone 'Failed' handler makes the list succeed (try/catch), while a failed step whose
    'Succeeded' follower was skipped fails it. Returns the name of the failed step that decides it, or None."""
    parents = {st["name"]: [d for d, _ in st["_deps"]] for st in steps}
    depended = {d.lower() for ps in parents.values() for d in ps}

    def verdict(n, seen):
        if n in seen:
            return None
        seen.add(n)
        s = statuses.get(_ci_key(statuses, n))
        if s == "Failed":
            return _ci_key(statuses, n)
        if s == "Skipped":
            for p in parents.get(_ci_key(parents, n), []):
                r = verdict(p, seen)
                if r:
                    return r
        return None

    for st in steps:
        if st["name"].lower() not in depended:
            r = verdict(st["name"], set())
            if r:
                return r
    return None


_NO_ITEM = object()


class Scope:
    """One step list's outputs/statuses. A foreach/until iteration and an if/switch branch get a child scope, so
    activity() resolves inside it first (ADF's per-iteration outputs). Datasets made in an iteration stay in it;
    datasets made in an if/switch branch or an until loop are published to the parent."""

    def __init__(self, parent: "Optional[Scope]" = None, item=_NO_ITEM, path: str = "", share_datasets: bool = False):
        self.parent, self._item, self.path = parent, item, path
        self.outputs: Dict[str, Any] = {}
        self.statuses: Dict[str, str] = {}
        self.errors: Dict[str, str] = {}
        self.datasets: Dict[str, Any] = parent.datasets if (share_datasets and parent is not None) else {}

    def activity(self, name):
        s = self
        while s is not None:
            k = _ci_key(s.statuses, name)
            if k in s.statuses:
                err = s.errors.get(k, "")
                return {"output": s.outputs.get(k, {}), "status": s.statuses[k], "error": {"message": err, "errorCode": "StepFailed" if err else ""}}
            s = s.parent
        raise PipelineExprError(f"step {name!r} has not run in this scope (steps inside a foreach/if are only visible within it)")

    def item(self):
        s = self
        while s is not None:
            if s._item is not _NO_ITEM:
                return s._item
            s = s.parent
        raise PipelineExprError("item() is only defined inside filter and foreach")

    def dataset(self, name):
        s = self
        while s is not None:
            k = _ci_key(s.datasets, name)
            if k in s.datasets:
                return s.datasets[k]
            s = s.parent
        raise PipelineExprError(f"no dataset named {name!r} (a data step's dataset is named after its id, or its 'as:')")

    def visible_datasets(self) -> Dict[str, Any]:
        """Every dataset this scope can see, inner names winning: what a data step's ref / join / sql can name."""
        chain, s = [], self
        while s is not None:
            chain.append(s.datasets)
            s = s.parent
        out: Dict[str, Any] = {}
        for d in reversed(chain):
            out.update(d)
        return out


class Run:
    """State of one pipeline run: parameters, variables, the step log and the writes."""

    def __init__(self, name: str, params: dict, variables: dict, engine, log, run_id: str, resources=None):
        self.name, self.params, self.vars, self.engine, self.log, self.run_id = name, params, dict(variables), engine, log, run_id
        self.resources = resources
        self.trigger_time = _net_format(datetime.now(timezone.utc), None)
        self.lock = threading.RLock()
        self.records: List[dict] = []
        self.writes: List[dict] = []
        self.pipelines: Dict[str, dict] = {}                # name -> normalized child pipeline, for execute_pipeline
        self.global_params: Dict[str, Any] = {}
        self.parent: Optional[tuple] = None                 # (pipeline name, run id) of the execute_pipeline caller
        self.depth = 0
        self.extra: Dict[str, Any] = {}                     # engine additions to pipeline(), e.g. partitionKey

    def pipeline_object(self):
        return {"parameters": self.params, "RunId": self.run_id, "Pipeline": self.name, "TriggerTime": self.trigger_time,
                "TriggerType": "PipelineActivity" if self.parent else "Manual", "TriggerName": "Manual", "DataFactory": "dagster",
                "GroupId": self.run_id, "globalParameters": self.global_params,
                "TriggeredByPipelineName": self.parent[0] if self.parent else None,
                "TriggeredByPipelineRunId": self.parent[1] if self.parent else None, **self.extra}

    def child(self, name: str, params: dict, variables: dict) -> "Run":
        c = Run(name, params, variables, self.engine, self.log, str(uuid.uuid4()), resources=self.resources)
        c.lock, c.records, c.writes = self.lock, self.records, self.writes        # one step log and write list per Dagster run
        c.pipelines, c.global_params, c.parent, c.depth = self.pipelines, self.global_params, (self.name, self.run_id), self.depth + 1
        c.extra = self.extra
        return c

    def var(self, name):
        k = _ci_key(self.vars, name)
        if k not in self.vars:
            raise PipelineExprError(f"no variable {name!r}")
        return self.vars[k]

    def set_var(self, name, value):
        with self.lock:
            self.vars[_ci_key(self.vars, name)] = value

    def append_var(self, name, value):
        with self.lock:
            k = _ci_key(self.vars, name)
            cur = self.vars.get(k)
            self.vars[k] = (cur if isinstance(cur, list) else ([] if cur in (None, "") else [cur])) + [value]

    def record(self, **row):
        with self.lock:
            self.records.append(row)


def _with_timeout(fn, seconds, *args):
    """ADF's activity policy timeout. The step fails at the deadline; Python cannot kill the thread, so the work
    itself may finish in the background."""
    pool = ThreadPoolExecutor(max_workers=1)
    fut = pool.submit(fn, *args)
    try:
        return fut.result(timeout=seconds)
    except TimeoutError:
        raise PipelineFail(f"step timed out after {seconds:g}s", "ActivityTimeout") from None
    except Exception as e:                                  # concurrent.futures.TimeoutError is TimeoutError on 3.11+
        if type(e).__name__ == "TimeoutError":
            raise PipelineFail(f"step timed out after {seconds:g}s", "ActivityTimeout") from None
        raise
    finally:
        pool.shutdown(wait=False)


def run_steps(run: Run, scope: Scope, steps: list) -> None:
    """Run a step list in order, honouring depends_on conditions and per-step retry, then decide by ADF's leaf rule
    whether the list failed (raising the deciding step's error)."""
    failures: Dict[str, BaseException] = {}
    for st in steps:
        name, op = st["name"], st["op"]
        label = scope.path + name
        if st.get("_inactive"):                             # ADF "state": "Inactive": not run, marked as onInactiveMarkAs
            mark = st["_inactive"]
            scope.statuses[name] = mark
            scope.outputs[name] = {}
            if mark == "Failed":
                scope.errors[name] = f"inactive step {name} is marked Failed"
                failures[name] = PipelineFail(scope.errors[name], "InactiveMarkedFailed")
            run.record(step=label, op=op, status=f"{mark} (inactive)", ms=0, rows=None, error="")
            run.log(f"{label}: inactive, marked {mark}")
            continue
        if not _met(scope.statuses, st["_deps"]):
            scope.statuses[name] = "Skipped"
            run.record(step=label, op=op, status="Skipped", ms=0, rows=None, error="")
            run.log(f"{label}: Skipped")
            continue
        retries = int(st.get("retry") or 0)
        interval = float(st.get("retry_interval_seconds", 30) or 0)
        for attempt in range(retries + 1):
            t0 = time.monotonic()
            try:
                timeout = st.get("timeout_seconds") if op != "until" else None
                out = _with_timeout(OPS[op], float(_resolve(timeout, run, scope)), run, scope, st) if timeout else OPS[op](run, scope, st)
                out = out if out is not None else {}
                scope.outputs[name] = out
                scope.statuses[name] = "Succeeded"
                run.record(step=label, op=op, status="Succeeded", ms=int((time.monotonic() - t0) * 1000),
                           rows=out.get("rowCount", out.get("rowsWritten")) if isinstance(out, dict) else None, error="")
                run.log(f"{label}: Succeeded")
                break
            except Exception as e:                          # noqa: BLE001 - recorded; the leaf rule decides below
                if attempt < retries and not isinstance(e, PipelineFail):
                    run.log(f"{label}: failed ({e}); retry {attempt + 1}/{retries} in {interval:g}s")
                    time.sleep(interval)
                    continue
                scope.statuses[name] = "Failed"
                scope.errors[name] = str(e)
                failures[name] = e
                run.record(step=label, op=op, status="Failed", ms=int((time.monotonic() - t0) * 1000), rows=None, error=str(e)[:500])
                run.log(f"{label}: Failed: {e}")
                break
    decided = _scope_failure(steps, scope.statuses)
    if decided:
        raise failures[decided]


def _as_list(v) -> list:
    if v is None:
        return []
    if isinstance(v, list):
        return v
    if isinstance(v, str) and v.strip().startswith("["):
        return _json.loads(v)
    raise PipelineExprError(f"items must be an array, got {type(v).__name__}")


def _op_filter(run, scope, st):
    items = _as_list(_resolve(st["items"], run, scope))
    kept = [it for it in items if _truthy(_resolve(st["condition"], run, Scope(scope, item=it)))]
    return {"ItemsCount": len(items), "FilteredItemsCount": len(kept), "Value": kept}


def _op_foreach(run, scope, st):
    items = _as_list(_resolve(st["items"], run, scope))
    sequential = _truthy(st.get("sequential", False))
    batch = max(1, min(int(st.get("batch_count") or 20), 50))
    errors: List[BaseException] = []

    def one(i, it):
        run_steps(run, Scope(scope, item=it, path=f"{scope.path}{st['name']}[{i}]/"), st["steps"])

    if sequential or batch == 1 or len(items) <= 1:
        for i, it in enumerate(items):
            try:
                one(i, it)
            except Exception as e:                          # noqa: BLE001 - every iteration runs, as in ADF
                errors.append(e)
    else:
        with ThreadPoolExecutor(max_workers=batch) as pool:
            for f in [pool.submit(one, i, it) for i, it in enumerate(items)]:
                try:
                    f.result()
                except Exception as e:                      # noqa: BLE001
                    errors.append(e)
    if errors:
        raise PipelineExprError(f"{len(errors)} of {len(items)} iterations failed; first: {errors[0]}") if len(errors) > 1 else errors[0]
    return {"ItemsCount": len(items)}


def _op_if(run, scope, st):
    branch = "if_true" if _truthy(_resolve(st["condition"], run, scope)) else "if_false"
    run_steps(run, Scope(scope, path=f"{scope.path}{st['name']}.{branch}/", share_datasets=True), st.get(branch) or [])
    return {"branch": branch}


def _op_switch(run, scope, st):
    key = _px_string(_resolve(st["expression"], run, scope))
    case = next((c for c in st["cases"] if c["value"] == key), None)
    steps, label = (case["steps"], key) if case else (st.get("default") or [], "default")
    run_steps(run, Scope(scope, path=f"{scope.path}{st['name']}[{label}]/", share_datasets=True), steps)
    return {"case": label}


def _op_until(run, scope, st):
    timeout = float(st.get("timeout_seconds") or 3600)
    max_iter = int(st.get("max_iterations") or 1000)
    start, n = time.monotonic(), 0
    while True:
        n += 1
        child = Scope(scope, path=f"{scope.path}{st['name']}[{n - 1}]/", share_datasets=True)
        try:
            run_steps(run, child, st["steps"])
        except PipelineFail:
            raise
        except Exception as e:                              # noqa: BLE001 - ADF's Until evaluates its condition and goes on
            if _truthy(st.get("fail_on_error", False)):
                raise
            run.log(f"{scope.path}{st['name']}: iteration {n} failed ({e}); the loop continues")
        if _truthy(_resolve(st["condition"], run, child)):
            return {"Iterations": n}
        if n >= max_iter:
            raise PipelineFail(f"until {st['name']}: condition still false after {max_iter} iterations", "UntilMaxIterations")
        if time.monotonic() - start > timeout:
            raise PipelineFail(f"until {st['name']}: timed out after {timeout:g}s", "UntilTimeout")
        if st.get("interval_seconds"):
            time.sleep(float(_resolve(st["interval_seconds"], run, scope)))


def _op_set_variable(run, scope, st):
    value = _resolve(st["value"], run, scope)
    run.set_var(st["variable"], value)
    return {"value": value}


def _op_append_variable(run, scope, st):
    value = _resolve(st["value"], run, scope)
    run.append_var(st["variable"], value)
    return {"value": value}


def _op_fail(run, scope, st):
    raise PipelineFail(_px_string(_resolve(st["message"], run, scope)), _px_string(_resolve(st.get("error_code", ""), run, scope)))


def _op_wait(run, scope, st):
    seconds = float(_resolve(st["seconds"], run, scope))
    time.sleep(seconds)
    return {"seconds": seconds}


def _frame_out(run, scope, st, frame):
    frame = run.engine.as_frame(frame)                  # e.g. a pandas result on the polars engine
    scope.datasets[st.get("as") or st["name"]] = frame
    return {"rowCount": run.engine.count(frame), "columns": run.engine.columns(frame)}


def _op_data(run, scope, st):
    """The component's own data step ({id, source, operations}), run by the engine on the datasets this scope sees."""
    return _frame_out(run, scope, st, run.engine.data_step(run, scope, st))


def _op_write(run, scope, st):
    spec = _resolve({k: v for k, v in st.items() if not k.startswith("_") and k not in ("depends_on", "input")}, run, scope)
    frame = scope.dataset(_resolve(st["input"], run, scope))
    info = dict(run.engine.write(frame, spec, run))
    info.setdefault("rowsWritten", run.engine.count(frame))
    run.writes.append({"step": scope.path + st["name"], "asset_key": st.get("asset_key"), **info})
    return info


def _op_get_metadata(run, scope, st):
    """ADF GetMetadata on a file or folder (a local path or an fsspec URL; cloud credentials come from the environment, as
    for file sources). Output: exists, itemName, itemType (File | Folder), size, lastModified and childItems ([{name, type}],
    sorted by name). A missing path gives {exists: false}, and fails when `field_list` is set without 'exists'."""
    path = _px_string(_resolve(st["path"], run, scope))
    fields = _resolve(st.get("field_list") or [], run, scope)
    fields = [str(f).lower() for f in ([fields] if isinstance(fields, str) else fields)]

    def item(name, folder):
        return {"name": name, "type": "Folder" if folder else "File"}

    def stamp(v):
        if v is None:
            return None
        if isinstance(v, (int, float)):
            v = datetime.fromtimestamp(v, timezone.utc)
        return v.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") if isinstance(v, datetime) else str(v)

    if "://" in path:
        import fsspec
        fs, root = fsspec.core.url_to_fs(path)
        found = fs.exists(root)
        folder = found and fs.isdir(root)
        info = fs.info(root) if found and not folder else {}
        size, changed = info.get("size"), next((info[k] for k in ("last_modified", "LastModified", "updated", "mtime") if info.get(k)), None)
        base = root.rstrip("/")
        kids = [item(str(k["name"]).rstrip("/").rsplit("/", 1)[-1], k["type"] == "directory")
                for k in fs.ls(root, detail=True) if str(k["name"]).rstrip("/") != base] if folder else None
    else:
        found, folder = os.path.exists(path), os.path.isdir(path)
        size = os.path.getsize(path) if found and not folder else None
        changed = os.path.getmtime(path) if found else None
        base = path.rstrip("/\\")
        kids = [item(e.name, e.is_dir()) for e in os.scandir(path)] if folder else None
    if not found:
        if fields and "exists" not in fields:
            raise PipelineFail(f"get_metadata: {path} does not exist (add 'exists' to field_list to test for it)", "PathNotFound")
        return {"exists": False}
    if "childitems" in fields and not folder:
        raise PipelineFail(f"get_metadata: childItems needs a folder, and {path} is a file", "NotAFolder")
    out = {"exists": True, "itemName": base.replace("\\", "/").rsplit("/", 1)[-1], "itemType": "Folder" if folder else "File",
           "size": size, "lastModified": stamp(changed), "childItems": sorted(kids, key=lambda k: k["name"]) if kids is not None else None}
    return {k: v for k, v in out.items() if (k.lower() in fields if fields else v is not None)}


def _run_sql_on(resource, key: str, sql: str):
    """Run one SQL text on a database resource (.get_engine(), or .get_connection(): DuckDB or DB-API) and commit."""
    if hasattr(resource, "get_engine"):
        with resource.get_engine().begin() as conn:
            conn.exec_driver_sql(sql)
        return
    if not hasattr(resource, "get_connection"):
        raise PipelineExprError(f"resource {key!r} must expose .get_connection() or .get_engine()")
    got = resource.get_connection()
    conn = got.__enter__() if hasattr(got, "__enter__") else got
    try:
        if hasattr(conn, "exec_driver_sql"):
            conn.exec_driver_sql(sql)
        elif hasattr(conn, "cursor") and not hasattr(conn, "register"):
            conn.cursor().execute(sql)
        else:
            conn.execute(sql)
        if hasattr(conn, "commit") and not hasattr(conn, "register"):
            conn.commit()
    finally:
        if hasattr(got, "__exit__"):
            got.__exit__(None, None, None)
        elif hasattr(got, "close"):
            got.close()


def _op_copy(run, scope, st):
    """ADF Copy as one step with one status: read `source`, apply `operations`, run `pre_copy_script` on the sink's
    database, write `sink`. The source is read first, so a failed read leaves the target alone."""
    frame = run.engine.data_step(run, scope, {**st, "id": st["name"]})
    sink = _resolve(st["sink"], run, scope)
    if st.get("pre_copy_script"):
        key = sink["resource_key"]
        _run_sql_on(getattr(run.resources, key), key, _resolve_sql(st["pre_copy_script"], run, scope, "safe"))
    info = dict(run.engine.write(frame, {**sink, "name": st["name"]}, run))
    info.setdefault("rowsWritten", run.engine.count(frame))
    run.writes.append({"step": scope.path + st["name"], "asset_key": st.get("asset_key"), **info})
    return {**info, "rowsRead": run.engine.count(frame), "rowsCopied": info["rowsWritten"]}


def _op_lookup(run, scope, st):
    if st.get("input"):
        frame = scope.dataset(_resolve(st["input"], run, scope))
    else:
        style = "safe" if st.get("resource_key") else None   # a query for another database: its dialect is unknown here
        spec = {k: (_resolve_sql(v, run, scope, style) if k == "query" else _resolve_source(v, run, scope) if k == "source" else _resolve(v, run, scope))
                for k, v in st.items() if not k.startswith("_") and k not in ("depends_on",)}
        frame = run.engine.read(spec, run)
    first_only = _truthy(st.get("first_row_only", True))
    rows = run.engine.to_records(frame, 1 if first_only else int(st.get("max_rows") or 5000))
    if first_only:
        if not rows:
            return {"count": 0}                           # ADF: firstRow is absent when nothing came back
        return {"count": 1, "firstRow": rows[0]}
    return {"count": len(rows), "value": rows}


def _op_execute_pipeline(run, scope, st):
    """ADF ExecutePipeline: run a pipeline from `pipelines:` with its own parameters, variables and step scope. It
    always waits (wait_on_completion: false runs it inline too). Output: {pipelineName, pipelineRunId, pipelineReturnValue}."""
    name = _px_string(_resolve(st["pipeline"], run, scope))
    key = _ci_key(run.pipelines, name)
    if key not in run.pipelines:
        raise PipelineExprError(f"no pipeline named {name!r} under pipelines:")
    if run.depth >= 20:
        raise PipelineFail("execute_pipeline nested more than 20 deep", "PipelineDepthExceeded")
    spec = run.pipelines[key]
    given = _resolve(st.get("parameters") or {}, run, scope)
    unknown = [g for g in given if _ci_key(spec["parameters"], g) not in spec["parameters"]]
    if unknown:
        raise PipelineExprError(f"pipeline {key!r} has no parameter(s) {unknown}")
    params = {}
    for p, d in spec["parameters"].items():
        g = _ci_key(given, p)
        if g in given:
            params[p] = coerce_param(given[g], d["type"])
        elif d["default"] is not None or not d["required"]:
            params[p] = d["default"]
        else:
            raise PipelineExprError(f"pipeline {key!r}: parameter {p!r} is required")
    child = run.child(key, params, {v: d["default"] for v, d in spec["variables"].items()})
    top = Scope(path=f"{scope.path}{st['name']}>")
    try:
        run_steps(child, top, spec["steps"])
        ret = {k: _resolve(v, child, top) for k, v in (spec.get("outputs") or {}).items()}
    except Exception as e:                                  # noqa: BLE001
        raise PipelineFail(f"pipeline {key} failed: {e}", getattr(e, "error_code", "") or "ChildPipelineFailed") from e
    return {"pipelineName": key, "pipelineRunId": child.run_id, "pipelineReturnValue": ret}


def _jsonable(v):
    try:
        return _json.loads(_json.dumps(v, default=str))
    except (TypeError, ValueError):
        return str(v)


def _record_asset(run, scope, st):
    """A call with an asset_key (a stored procedure that fills a table) materializes that asset."""
    if st.get("asset_key"):
        run.writes.append({"step": scope.path + st["name"], "asset_key": st["asset_key"]})


def _op_call_resource(run, scope, st):
    """Call a method of a Dagster resource (a registry *_resource component, a warehouse client...). A DataFrame result
    becomes a dataset; anything else is the output's `value`."""
    res = getattr(run.resources, st["resource_key"], None)
    if res is None:
        raise PipelineExprError(f"resource {st['resource_key']!r} is not available to this asset")
    fn = getattr(res, st["method"], None)
    if not callable(fn):
        raise PipelineExprError(f"resource {st['resource_key']!r} has no method {st['method']!r}")
    v = fn(*(_resolve(st.get("args") or [], run, scope)), **(_resolve(st.get("kwargs") or {}, run, scope)))
    _record_asset(run, scope, st)
    if run.engine.is_frame(v):
        return _frame_out(run, scope, st, v)
    return {"value": _jsonable(v)}


def _op_call_python(run, scope, st):
    """Call a Python function in the user's project (`function: pkg.module:name` or `pkg.module.name`) with resolved `args`
    / `kwargs`, plus `context` ({parameters, variables, run_id, pipeline, log, resources}) when `pass_context: true`.
    `input: <step>` passes that step's rows as the first argument, `inputs: {arg: <step>}` by name, as pandas DataFrames.
    For activities with no step of their own (a converter's generated helper): a DataFrame result becomes a dataset,
    anything else is output.value, and a dict result is also merged into the output (so activity('x').output.<k> works)."""
    import importlib
    ref = _px_string(_resolve(st["function"], run, scope))
    mod_name, _, fn_name = ref.partition(":") if ":" in ref else ref.rpartition(".")
    if not mod_name or not fn_name:
        raise PipelineExprError(f"function must be 'module:name' or 'module.name', got {ref!r}")
    fn = getattr(importlib.import_module(mod_name), fn_name, None)
    if not callable(fn):
        raise PipelineExprError(f"{ref!r} is not a callable")
    kwargs = dict(_resolve(st.get("kwargs") or {}, run, scope))
    frames = [run.engine.to_pandas(scope.dataset(_resolve(st["input"], run, scope)))] if st.get("input") else []
    kwargs.update({k: run.engine.to_pandas(scope.dataset(v)) for k, v in _resolve(st.get("inputs") or {}, run, scope).items()})
    if _truthy(st.get("pass_context", False)):
        kwargs["context"] = {"parameters": run.params, "variables": dict(run.vars), "run_id": run.run_id, "pipeline": run.name,
                             "log": run.log, "resources": run.resources}
    v = fn(*frames, *(_resolve(st.get("args") or [], run, scope)), **kwargs)
    _record_asset(run, scope, st)
    if run.engine.is_frame(v):
        return _frame_out(run, scope, st, v)
    out = {"value": _jsonable(v)}
    if isinstance(v, dict):
        out.update({k: x for k, x in out["value"].items() if k != "value"})
    return out


def _resolve_component_class(component_type: str):
    """dagster_community_components.<Class> via the installed package's registry (as agentic_pipeline's
    invoke_component does), or any importable module.Class."""
    import importlib
    import importlib.util
    from pathlib import Path
    if component_type.startswith("dagster_community_components."):
        class_name = component_type.rsplit(".", 1)[1]
        import dagster_community_components as dcc
        rel = dcc._CLASS_PATHS.get(class_name)
        if not rel:
            raise PipelineExprError(f"{class_name!r} is not a registered dagster_community_components component")
        pkg = Path(dcc.__file__).resolve().parent
        for root in (pkg, pkg.parent):
            if (root / rel).exists():
                spec = importlib.util.spec_from_file_location(f"_pe_{class_name}", root / rel)
                mod = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(mod)
                return getattr(mod, class_name)
        raise PipelineExprError(f"cannot find {class_name}'s component.py under {pkg}")
    module_path, _, class_name = component_type.rpartition(".")
    if not module_path:
        raise PipelineExprError(f"component_type must be a dotted path, got {component_type!r}")
    cls = getattr(importlib.import_module(module_path), class_name, None)
    if cls is None:
        raise PipelineExprError(f"{class_name!r} not found in {module_path!r}")
    return cls


def _op_invoke_component(run, scope, st):
    """Run an existing registry component's asset function in-process on this pipeline's datasets (no asset is
    registered): component_type, attributes (its own YAML attributes, @expressions allowed), input (one dataset) or
    inputs ({asset input name: dataset}), resources ({its resource key: this asset's resource key}), asset_name
    (when it builds several assets). A DataFrame result becomes this step's dataset."""
    ctype = _px_string(_resolve(st["component_type"], run, scope))
    cls = _resolve_component_class(ctype)
    attrs = dict(_resolve(st.get("attributes") or {}, run, scope))
    fields = getattr(cls, "model_fields", None) or {}
    if "asset_name" in fields:
        attrs.setdefault("asset_name", f"pipeline_step_{st['name']}")
    if "upstream_asset_key" in fields and "upstream_asset_key" not in attrs and not attrs.get("source"):
        attrs["upstream_asset_key"] = "pipeline_engine/unused_upstream"
    assets = [a for a in (cls(**attrs).build_defs(None).assets or []) if hasattr(a, "op")]
    pick = st.get("asset_name")
    if pick:
        assets = [a for a in assets if pick in [k.to_user_string() for k in a.keys]]
    if len(assets) != 1:
        raise PipelineExprError(f"{ctype} built {len(assets)} matching assets; set asset_name to pick one")
    asset = assets[0]
    ins = list(asset.op.ins.keys())
    if st.get("inputs"):
        kwargs = {k: run.engine.to_pandas(scope.dataset(v)) for k, v in _resolve(st["inputs"], run, scope).items()}
    elif st.get("input"):
        if len(ins) != 1:
            raise PipelineExprError(f"{ctype}'s asset takes inputs {ins}: use inputs: {{name: dataset}}")
        kwargs = {ins[0]: run.engine.to_pandas(scope.dataset(_resolve(st["input"], run, scope)))}
    else:
        kwargs = {}
    resources = {k: getattr(run.resources, v) for k, v in (st.get("resources") or {}).items()}
    result = asset(dg.build_asset_context(resources=resources or None), **kwargs)
    metadata = {}
    if hasattr(result, "metadata") and (hasattr(result, "value") or type(result).__name__ == "MaterializeResult"):
        metadata = {k: getattr(v, "value", v) for k, v in (result.metadata or {}).items()}
        result = getattr(result, "value", None)
    if result is not None and run.engine.is_frame(result):
        out = {**_frame_out(run, scope, st, result), "metadata": _jsonable(metadata)}
    else:
        out = {"value": _jsonable(result), "metadata": _jsonable(metadata)}
    if st.get("asset_key"):                               # like write: the invoked component's result is its own asset
        run.writes.append({"step": scope.path + st["name"], "asset_key": st["asset_key"], "component_type": ctype,
                           "rowsWritten": out.get("rowCount", 0)})
    return out


OPS = {
    "execute_pipeline": _op_execute_pipeline, "call_resource": _op_call_resource, "invoke_component": _op_invoke_component,
    "call_python": _op_call_python,
    "filter": _op_filter, "foreach": _op_foreach, "if": _op_if, "switch": _op_switch, "until": _op_until,
    "set_variable": _op_set_variable, "append_variable": _op_append_variable, "fail": _op_fail, "wait": _op_wait,
    "data": _op_data, "copy": _op_copy, "write": _op_write, "lookup": _op_lookup, "get_metadata": _op_get_metadata,
}

_PARAM_TYPES = {"string": "string", "str": "string", "securestring": "string", "int": "int", "integer": "int",
                "float": "float", "number": "float", "double": "float", "bool": "bool", "boolean": "bool",
                "array": "array", "list": "array", "object": "object", "dict": "object", "any": "any"}


def normalize_decls(decls, kind: str) -> Dict[str, dict]:
    """parameters/variables: name -> {type, default, description} or name -> bare default (type inferred)."""
    out = {}
    for name, d in (decls or {}).items():
        if not (isinstance(d, dict) and ({"type", "default", "description"} & set(d))):
            d = {"default": d}
        t = d.get("type")
        if t is None:
            v = d.get("default")
            t = ("bool" if isinstance(v, bool) else "int" if isinstance(v, int) else "float" if isinstance(v, float)
                 else "array" if isinstance(v, list) else "object" if isinstance(v, dict) else "string")
        if str(t).lower() not in _PARAM_TYPES:
            raise ValueError(f"{kind} {name!r}: type must be one of {sorted(set(_PARAM_TYPES.values()))}, got {t!r}")
        out[str(name)] = {"type": _PARAM_TYPES[str(t).lower()], "default": d.get("default"), "description": d.get("description"),
                          "required": d.get("required", "default" not in d)}
    return out


def coerce_param(value, ptype: str):
    if isinstance(value, str) and ptype in ("array", "object"):
        return _json.loads(value) if value.strip() else ([] if ptype == "array" else {})
    return value

def compile_pipeline(component: str, asset_name: str, steps, parameters, variables, pipelines, outputs):
    """Validate a component's pipeline-mode config at load: (parameters, variables, steps, child pipelines). Checks every
    step list, the outputs' expressions, that write asset keys differ from the asset, and that execute_pipeline targets
    exist without a call cycle."""
    variables = normalize_decls(variables, "variable")
    steps = normalize_steps(steps, {k: v["default"] for k, v in variables.items()})
    children = {}
    for name, spec in (pipelines or {}).items():
        if not isinstance(spec, dict) or not spec.get("steps"):
            raise ValueError(f"pipelines.{name}: a child pipeline needs steps")
        cvars = normalize_decls(spec.get("variables"), f"pipelines.{name} variable")
        for k, v in (spec.get("outputs") or {}).items():
            _check_px(v, f"pipelines.{name}.outputs.{k}")
        children[str(name)] = {"parameters": normalize_decls(spec.get("parameters"), f"pipelines.{name} parameter"), "variables": cvars,
                               "steps": normalize_steps(spec["steps"], {k: v["default"] for k, v in cvars.items()}, path=f"pipelines.{name}.steps"),
                               "outputs": spec.get("outputs") or {}}
    for k, v in (outputs or {}).items():
        _check_px(v, f"outputs.{k}")
    every = steps + [s for c in children.values() for s in c["steps"]]
    if asset_name in [st["asset_key"] for st in _collect(every, "asset_key") if st["op"] in ASSET_KEY_OPS]:
        raise ValueError(f"{component}: a write step's asset_key must differ from asset_name")
    calls = {"<main>": steps, **{k: c["steps"] for k, c in children.items()}}
    graph: Dict[str, set] = {}
    for caller, sts in calls.items():
        graph[caller] = set()
        for st in _collect(sts, "pipeline"):
            if st["op"] != "execute_pipeline" or not isinstance(st["pipeline"], str) or st["pipeline"].startswith("@"):
                continue
            target = _ci_key(children, st["pipeline"])
            if target not in children:
                raise ValueError(f"{component}: step {st['name']!r} executes pipeline {st['pipeline']!r}, which is not under pipelines:")
            graph[caller].add(target)

    def visit(n, stack):
        for m in graph.get(n, ()):
            if m in stack:
                raise ValueError(f"{component}: execute_pipeline cycle {' -> '.join([*stack, m])}")
            visit(m, [*stack, m])
    visit("<main>", ["<main>"])
    return normalize_decls(parameters, "parameter"), variables, steps, children


def _config_field(decl: dict):
    t = {"string": dg.String, "int": dg.Int, "float": dg.Float, "bool": dg.Bool, "array": dg.Array(dg.Any),
         "object": dg.Permissive(), "any": dg.Any}[decl["type"]]
    if decl["default"] is not None:
        return dg.Field(t, default_value=decl["default"], description=decl.get("description"))
    return dg.Field(t, is_required=bool(decl["required"]), description=decl.get("description"))


def _steps_markdown(records: List[dict], cap: int = 200) -> str:
    lines = ["| step | op | status | ms | rows | error |", "|---|---|---|---|---|---|"]
    for r in records[:cap]:
        err = (r.get("error") or "").replace("|", "\\|").replace("\n", " ")[:160]
        lines.append(f"| {r['step']} | {r['op']} | {r['status']} | {r['ms']} | {'' if r.get('rows') is None else r['rows']} | {err} |")
    if len(records) > cap:
        lines.append(f"| ... {len(records) - cap} more | | | | | |")
    return "\n".join(lines)


def _collect(steps, key: str) -> List[Any]:
    """Every step (nested ones too) that has `key` set."""
    found = []
    for st in steps:
        if st.get(key):
            found.append(st)
        for f in ("steps", "if_true", "if_false", "default"):
            found += _collect(st.get(f) or [], key)
        for c in st.get("cases") or []:
            found += _collect(c.get("steps") or [], key)
    return found


def _yaml_on_keys(steps):
    """YAML 1.1 reads an unquoted `on:` key (a switch's expression, ADF's name for it) as True; rename it before validation."""
    out = []
    for st in steps:
        if isinstance(st, dict):
            st = {("expression" if k is True else k): v for k, v in st.items()}
            for f in ("steps", "if_true", "if_false", "default"):
                if isinstance(st.get(f), list):
                    st[f] = _yaml_on_keys(st[f])
            cases = st.get("cases")
            if isinstance(cases, list):
                st["cases"] = [{**c, "steps": _yaml_on_keys(c["steps"])} if isinstance(c, dict) and isinstance(c.get("steps"), list) else c for c in cases]
            elif isinstance(cases, dict):
                st["cases"] = {k: _yaml_on_keys(v) if isinstance(v, list) else v for k, v in cases.items()}
        out.append(st)
    return out

# END pipeline-engine interpreter


def _acquire_connection(resource, resource_key: str):
    from contextlib import nullcontext
    if hasattr(resource, "get_connection"):
        gc = resource.get_connection()
        return gc if hasattr(gc, "__enter__") else nullcontext(gc)
    if hasattr(resource, "get_engine"):
        eng = resource.get_engine()
        return eng if hasattr(eng, "__enter__") else nullcontext(eng)
    raise ValueError(f"resource {resource_key!r} must expose .get_connection() or .get_engine()")


# ---------------------------------------------------------------------------------------------------------------------
# Databricks engine and native steps (registered into the interpreter's op tables below, after the shared block)
# ---------------------------------------------------------------------------------------------------------------------

_DB_PART = r"(?:[A-Za-z_][A-Za-z0-9_]*|`[^`]+`)"
_DB_NAME = re.compile(rf"^{_DB_PART}(?:\.{_DB_PART}){{0,2}}$")
_MARKER = re.compile(r":(__p\d+)\b")
_RUN_TERMINAL = {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}
_UPDATE_DONE = {"COMPLETED"}
_UPDATE_FAILED = {"FAILED", "CANCELED"}


def _enum_name(v) -> str:
    """'SUCCEEDED' from StatementState.SUCCEEDED, 'StatementState.SUCCEEDED' or 'SUCCEEDED'."""
    if v is None:
        return ""
    return str(getattr(v, "value", v)).split(".")[-1]


def _db_name(value, what: str) -> str:
    """A Unity Catalog object name (name, schema.name or catalog.schema.name; `backticked` parts allowed). Anything else
    is refused, so a run-config value cannot smuggle SQL into a table or view name."""
    s = str(value or "").strip()
    if not _DB_NAME.match(s):
        raise PipelineExprError(f"{what} {value!r} is not a Databricks object name (name, schema.name or catalog.schema.name)")
    return s


def _db_jsonable(v):
    if isinstance(v, str) and v[:1] in "[{":
        try:
            return json.loads(v)
        except ValueError:
            return v
    return json.loads(json.dumps(v, default=str))


def _str_map(d) -> Dict[str, str]:
    return {str(k): (v if isinstance(v, str) else json.dumps(v, default=str)) for k, v in (d or {}).items()}


def _substitute_partition_key(obj, partition_key):
    """Replace `<<partition_key>>` in every string (step and sink fields), as snowpark_pipeline does."""
    if partition_key is None:
        return obj
    if isinstance(obj, str):
        return obj.replace("<<partition_key>>", str(partition_key))
    if isinstance(obj, list):
        return [_substitute_partition_key(x, partition_key) for x in obj]
    if isinstance(obj, dict):
        return {k: _substitute_partition_key(v, partition_key) for k, v in obj.items()}
    return obj


def _workspace_client(kwargs: Dict[str, Any]):
    from databricks.sdk import WorkspaceClient
    return WorkspaceClient(**kwargs)


def _client_from_resource(res):
    """A WorkspaceClient from a resource: dagster-databricks' DatabricksClientResource (get_client().workspace_client),
    anything with .workspace_client, or this registry's DatabricksJobsResource (_client())."""
    if getattr(res, "workspace_client", None) is not None:
        return res.workspace_client
    if callable(getattr(res, "get_client", None)):
        c = res.get_client()
        return getattr(c, "workspace_client", None) or c
    if callable(getattr(res, "_client", None)):
        return res._client()
    raise ValueError(f"resource {type(res).__name__} gives no Databricks WorkspaceClient (expected get_client(), "
                     "workspace_client or _client())")


class _Rel:
    """A dataset: SQL text plus the statement parameters it uses. It runs on the SQL warehouse only when read."""
    __slots__ = ("sql", "params")

    def __init__(self, sql: str, params: Optional[Dict[str, Any]] = None):
        self.sql, self.params = sql, dict(params or {})


def _cast(value, type_name: str):
    """JSON_ARRAY results arrive as strings: give numbers and booleans back their types."""
    if value is None:
        return None
    t = (type_name or "").upper()
    try:
        if t in ("INT", "LONG", "SHORT", "BYTE"):
            return int(value)
        if t in ("FLOAT", "DOUBLE"):
            return float(value)
        if t == "DECIMAL":
            f = float(value)
            return int(f) if f.is_integer() and "." not in str(value) else f
        if t == "BOOLEAN":
            return str(value).lower() == "true"
    except (TypeError, ValueError):
        return value
    return value


class _DatabricksEngine:
    """What the interpreter calls for data, through one WorkspaceClient. SQL runs on a SQL warehouse through the
    Statement Execution API: each statement stands alone (no session), so parallel foreach iterations run in parallel.
    `@{...}` values travel as named parameters (:__p0, :__p1, ...), never as SQL text."""
    sql_string_style = "backslash"                           # only for view definitions, where parameters are not allowed

    def __init__(self, client, context, warehouse_id, catalog=None, schema=None, max_wait_seconds=3600, poll_seconds=2.0):
        self.client, self.context = client, context
        self.warehouse_id, self.catalog, self.schema = warehouse_id, catalog, schema
        self.max_wait_seconds, self.poll_seconds = max_wait_seconds, poll_seconds
        self.cluster_id = None
        self.sink_metadata: Dict[str, Any] = {}
        self.statements: List[Dict[str, Any]] = []
        self.runs: List[Dict[str, Any]] = []
        self.last_types: Dict[str, str] = {}
        self._ids = itertools.count()
        self._lock = threading.Lock()
        self._counts: Dict[int, Tuple[Any, int]] = {}

    # -- parameters --
    def bind(self, value, params: Dict[str, Any]) -> str:
        """A marker (or a comma-separated list of markers, for IN (...)) standing for `value`."""
        if isinstance(value, (list, tuple)):
            return ", ".join(self.bind(v, params) for v in value) if value else "NULL"
        with self._lock:
            name = f"__p{next(self._ids)}"
        params[name] = value
        return f":{name}"

    def resolve(self, value, run, scope, params: Dict[str, Any]):
        """Resolve SQL text: each `@{...}` becomes a parameter marker. A whole-field '@expr' is SQL text you computed."""
        if isinstance(value, str) and "@{" in value and not value.startswith("@@"):
            return "".join(t if k == "text" else self.bind(_px_eval(_px_compile(t), run, scope), params) for k, t in _split_interp(value))
        return _resolve(value, run, scope)

    @staticmethod
    def _param_items(params: Dict[str, Any]):
        from databricks.sdk.service.sql import StatementParameterListItem
        items = []
        for name, v in params.items():
            if v is None:
                items.append(StatementParameterListItem(name=name, type="STRING"))
            elif isinstance(v, bool):
                items.append(StatementParameterListItem(name=name, value="true" if v else "false", type="BOOLEAN"))
            elif isinstance(v, int):
                items.append(StatementParameterListItem(name=name, value=str(v), type="BIGINT"))
            elif isinstance(v, float):
                items.append(StatementParameterListItem(name=name, value=repr(v), type="DOUBLE"))
            else:
                items.append(StatementParameterListItem(name=name, value=v if isinstance(v, str) else json.dumps(v, default=str), type="STRING"))
        return items

    def inline(self, rel: _Rel) -> str:
        """The relation with its parameters written as literals (Databricks refuses parameter markers in a view)."""
        return _MARKER.sub(lambda m: _sql_literal(rel.params[m.group(1)], "backslash") if m.group(1) in rel.params else m.group(0), rel.sql)

    # -- statements --
    def execute(self, sql: str, params: Optional[Dict[str, Any]] = None, n: Optional[int] = None, log: bool = True):
        """Run one statement on the SQL warehouse: (column names, rows as dicts (at most n), statement id, affected rows)."""
        from databricks.sdk.service.sql import Disposition, ExecuteStatementRequestOnWaitTimeout, Format
        if not self.warehouse_id:
            raise ValueError("this step runs SQL: set warehouse_id (or warehouse_id_env_var) on the component")
        used = {k: v for k, v in (params or {}).items() if re.search(rf":{k}\b", sql)}
        api = self.client.statement_execution
        resp = api.execute_statement(
            statement=sql, warehouse_id=self.warehouse_id, catalog=self.catalog, schema=self.schema,
            parameters=self._param_items(used) or None, wait_timeout="30s",
            on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE, disposition=Disposition.INLINE,
            format=Format.JSON_ARRAY, row_limit=n,
        )
        sid = resp.statement_id
        deadline = time.monotonic() + self.max_wait_seconds
        while _enum_name(resp.status.state if resp.status else None) in ("PENDING", "RUNNING"):
            if time.monotonic() >= deadline:
                api.cancel_execution(sid)
                raise TimeoutError(f"statement {sid} still running after {self.max_wait_seconds}s (cancelled)")
            time.sleep(self.poll_seconds)
            resp = api.get_statement(sid)
        state = _enum_name(resp.status.state if resp.status else None)
        if state != "SUCCEEDED":
            err = resp.status.error if resp.status else None
            raise RuntimeError(f"statement {state.lower() or 'failed'}: {getattr(err, 'message', None) or 'no error message'}")
        columns = (resp.manifest.schema.columns if resp.manifest and resp.manifest.schema else None) or []
        names = [c.name for c in columns]
        types = [_enum_name(c.type_name) for c in columns]
        data = list((resp.result.data_array if resp.result else None) or [])
        nxt = resp.result.next_chunk_index if resp.result else None
        while nxt is not None and (n is None or len(data) < n):
            chunk = api.get_statement_result_chunk_n(sid, nxt)
            data += chunk.data_array or []
            nxt = chunk.next_chunk_index
        rows = [{c: _cast(v, t) for c, t, v in zip(names, types, r)} for r in (data[:n] if n else data)]
        affected = None
        if rows and "num_affected_rows" in rows[0]:
            affected = rows[0]["num_affected_rows"]
        elif resp.manifest is not None and resp.manifest.total_row_count is not None:
            affected = resp.manifest.total_row_count
        self.last_types = dict(zip(names, types))
        if log:
            self.statements.append({"sql": sql[:2000], "statement_id": sid})
            self.context.log.info(f"databricks sql: {sql[:300]}  [{sid}]")
        return names, rows, sid, affected

    def first(self, sql, params=None, log=True):
        rows = self.execute(sql, params, n=1, log=log)[1]
        return rows[0] if rows else None

    # -- the interpreter's data interface --
    def is_frame(self, v):
        return isinstance(v, _Rel) or type(v).__name__ == "DataFrame"

    def as_frame(self, v):
        if isinstance(v, _Rel):
            return v
        raise PipelineExprError("databricks_pipeline cannot upload a DataFrame returned by call_python / call_resource / "
                                "invoke_component: write it to a table there, then read the table with a data step")

    def to_pandas(self, f):
        import pandas as pd
        cols, rows, _, _ = self.execute(f.sql, f.params)
        return pd.DataFrame(rows, columns=cols)

    def from_pandas(self, df):
        return self.as_frame(df)

    def count(self, f):
        hit = self._counts.get(id(f))
        if hit is not None and hit[0] is f:
            return hit[1]
        row = self.first(f"SELECT COUNT(*) AS n FROM ({f.sql}) AS _count", f.params, log=False)
        n = int(next(iter(row.values()))) if row else 0
        self._counts[id(f)] = (f, n)
        return n

    def columns(self, f):
        return self.execute(f"SELECT * FROM ({f.sql}) AS _probe LIMIT 0", f.params, log=False)[0]

    def to_records(self, f, n):
        rows = self.execute(f"SELECT * FROM ({f.sql}) AS _rows LIMIT {int(n)}", f.params)[1]
        return json.loads(json.dumps(rows, default=str))

    def rel(self, name, src, run, scope, datasets):
        """A data source as a relation. SQL text gets parameter markers; <<id>> reads an earlier relation."""
        kind = str(src.get("kind") or "table").lower()
        if kind == "ref":
            key = _ci_key(datasets, _resolve(src.get("ref"), run, scope))
            if key not in datasets:
                raise PipelineExprError(f"step {name!r}: source ref={src.get('ref')!r} is not a dataset here (known: {sorted(datasets)})")
            return datasets[key]
        if kind == "table":
            return _Rel(f"SELECT * FROM {_db_name(_resolve(src.get('table'), run, scope), 'table')}")
        if kind == "sql":
            params: Dict[str, Any] = {}
            sql = self.resolve(str(src.get("sql") or src.get("query") or ""), run, scope, params)

            def sub(m):
                key = _ci_key(datasets, m.group(1))
                if key not in datasets:
                    raise PipelineExprError(f"step {name!r}: <<{m.group(1)}>> is not a dataset here (known: {sorted(datasets)})")
                params.update(datasets[key].params)
                return f"({datasets[key].sql})"
            return _Rel(re.sub(r"<<\s*([A-Za-z_][\w.]*)\s*>>", sub, sql), params)
        raise PipelineExprError(f"step {name!r}: source kind {kind!r}; use table, sql or ref")

    def data_step(self, run, scope, st):
        return self.rel(st["name"], st.get("source") or {}, run, scope, scope.visible_datasets())

    def read(self, spec, run):                            # lookups are handled by _op_db_lookup; this is a fallback
        raise PipelineExprError("databricks_pipeline lookups take input:, query: or source:")

    def write(self, f, spec, run):
        table = _db_name(spec.get("table"), "write table")
        mode = str(spec.get("mode") or "replace").lower()
        if mode == "replace":
            self.execute(f"CREATE OR REPLACE TABLE {table} AS {f.sql}", f.params)
        elif mode in ("append", "truncate_insert"):
            verb = "INSERT INTO" if mode == "append" else "INSERT OVERWRITE"
            _, rows, _, _ = self.execute(f"{verb} {table} {f.sql}", f.params)
            inserted = (rows[0].get("num_inserted_rows") if rows else None)
        elif mode == "view":
            self.execute(f"CREATE OR REPLACE VIEW {table} AS {self.inline(f)}")
            return {"table": table, "mode": mode, "rowsWritten": 0}
        else:
            raise PipelineExprError(f"write mode must be replace, append, truncate_insert or view, got {mode!r}")
        out: Dict[str, Any] = {"table": table, "mode": mode}
        row = self.first(f"SELECT COUNT(*) AS n FROM {table}", log=False)
        out["tableRowCount"] = int(next(iter(row.values()))) if row else 0
        out["rowsWritten"] = out["tableRowCount"] if mode == "replace" else int(inserted or 0)
        self.sink_metadata[f"databricks/write/{table}/row_count"] = MetadataValue.int(out["tableRowCount"])
        try:                                              # column schema: no rows, just the result manifest
            names, _, _, _ = self.execute(f"SELECT * FROM {table} LIMIT 0", log=False)
            out["columns"] = [{"name": n, "type": (self.last_types.get(n) or "").lower()} for n in names]
        except Exception:                                 # noqa: BLE001 - metadata must never fail a write
            pass
        out["sql"] = f.sql[:4000]
        return out

    # -- persist_variables: a table in the workspace (Delta by default) --
    def _state_table(self, cfg):
        table = _db_name(cfg["table"], "persist_variables.table")
        self.execute(f"CREATE TABLE IF NOT EXISTS {table} (pipeline_key STRING, name STRING, value STRING, updated_at STRING)", log=False)
        return table

    def load_state(self, cfg, key):
        table = self._state_table(cfg)
        _, rows, _, _ = self.execute(f"SELECT name, value FROM {table} WHERE pipeline_key = :__p0", {"__p0": key}, log=False)
        return {r["name"]: json.loads(r["value"]) for r in rows}

    def save_state(self, cfg, key, values):
        table = self._state_table(cfg)
        self.execute(f"DELETE FROM {table} WHERE pipeline_key = :__p0", {"__p0": key}, log=False)
        if values:
            params: Dict[str, Any] = {"__p0": key, "__p1": datetime.now(timezone.utc).isoformat()}
            rows = []
            for i, (n, v) in enumerate(values.items()):
                params[f"__p{2 + 2 * i}"], params[f"__p{3 + 2 * i}"] = n, json.dumps(v)
                rows.append(f"(:__p0, :__p{2 + 2 * i}, :__p{3 + 2 * i}, :__p1)")
            self.execute(f"INSERT INTO {table} VALUES {', '.join(rows)}", params, log=False)

    # -- jobs and pipelines --
    def wait_run(self, run_id, label, poll, max_wait, fetch_output=True):
        jobs = self.client.jobs
        deadline = time.monotonic() + max_wait
        while True:
            r = jobs.get_run(run_id=run_id)
            life = _enum_name(r.state.life_cycle_state if r.state else None)
            if life in _RUN_TERMINAL:
                break
            if time.monotonic() >= deadline:
                raise TimeoutError(f"{label} (run {run_id}) still {life or 'pending'} after max_wait_seconds")
            time.sleep(poll)
        result = _enum_name(r.state.result_state if r.state else None)
        out: Dict[str, Any] = {"runId": run_id, "runPageUrl": r.run_page_url, "lifeCycleState": life, "resultState": result,
                               "stateMessage": r.state.state_message if r.state else None}
        self.runs.append({"label": label, "run_id": run_id, "result_state": result, "url": r.run_page_url})
        self.context.log.info(f"databricks: {label} run {run_id} {life} {result}  {r.run_page_url or ''}")
        if fetch_output:
            tasks = r.tasks or []
            outputs: Dict[str, Any] = {}
            for t in tasks or [r]:
                key = getattr(t, "task_key", None) or str(getattr(t, "run_id", run_id))
                try:
                    o = jobs.get_run_output(run_id=getattr(t, "run_id", run_id))
                    nb = getattr(o, "notebook_output", None)
                    outputs[key] = {"notebookOutput": _db_jsonable(getattr(nb, "result", None)), "error": getattr(o, "error", None)}
                except Exception as e:  # noqa: BLE001 - one task's missing output must not hide the run's state
                    outputs[key] = {"notebookOutput": None, "error": str(e)}
            out["taskOutputs"] = outputs
            if len(outputs) == 1:
                out["notebookOutput"] = next(iter(outputs.values()))["notebookOutput"]
        if result != "SUCCESS":
            raise RuntimeError(f"{label} run {run_id} {result or life}: {out['stateMessage'] or 'no message'}"
                               + (f" ({r.run_page_url})" if r.run_page_url else ""))
        return out


def _db_write_metadata(done: list, engine) -> Dict[str, Any]:
    """A write asset's materialization: rows, table, row count, column schema and the SELECT that produced it."""
    last = done[-1]
    md: Dict[str, Any] = {
        **({"rows_written": MetadataValue.int(sum(int(w.get("rowsWritten") or 0) for w in done))} if any("rowsWritten" in w for w in done) else {}),
        "writes": MetadataValue.int(len(done)),
        "targets": MetadataValue.json([w.get("table") for w in done][:100]),
        "dagster/table_name": MetadataValue.text(str(last.get("table"))),
    }
    if last.get("tableRowCount") is not None:
        md["dagster/row_count"] = MetadataValue.int(int(last["tableRowCount"]))
    if last.get("columns"):
        md["dagster/column_schema"] = dg.TableSchema(columns=[dg.TableColumn(c["name"], c["type"] or "unknown") for c in last["columns"]])
    if last.get("sql"):
        md["databricks/sql"] = MetadataValue.md(f"```sql\n{last['sql']}\n```")
    return md


def _wait_args(run, scope, st):
    return (_truthy(_resolve(st.get("wait", True), run, scope)), float(_resolve(st.get("poll_interval_seconds", 10), run, scope)),
            float(_resolve(st.get("max_wait_seconds", 3600), run, scope)))


def _op_db_sql(run, scope, st):
    engine, ids, first, rc = run.engine, [], None, None
    for statement in (st["statement"] if isinstance(st["statement"], list) else [st["statement"]]):
        params: Dict[str, Any] = {}
        sql = engine.resolve(statement, run, scope, params)
        _, rows, sid, rc = engine.execute(sql, params, n=1)
        ids.append(sid)
        first = rows[0] if rows else None
    out: Dict[str, Any] = {"statementIds": ids, "rowCount": rc}
    if first is not None:
        out["firstRow"] = _db_jsonable(first)
    return out


def _op_db_run_job(run, scope, st):
    jobs = run.engine.client.jobs
    job_id, job_name = _resolve(st.get("job_id"), run, scope), _resolve(st.get("job_name"), run, scope)
    if (job_id is None) == (job_name is None):
        raise PipelineExprError("run_job needs exactly one of job_id or job_name")
    if job_id is None:
        matches = list(jobs.list(name=str(job_name)))
        if len(matches) != 1:
            raise PipelineExprError(f"{len(matches)} Databricks jobs are named {job_name!r}" + (" (pass job_id)" if matches else ""))
        job_id = matches[0].job_id
    kwargs: Dict[str, Any] = {"job_id": int(job_id)}
    for field in ("job_parameters", "notebook_params", "python_named_params", "sql_params"):
        if st.get(field) is not None:
            kwargs[field] = _str_map(_resolve(st[field], run, scope))
    for field in ("python_params", "only"):
        if st.get(field) is not None:
            kwargs[field] = [str(v) for v in _resolve(st[field], run, scope)]
    wait, poll, max_wait = _wait_args(run, scope, st)
    run_id = jobs.run_now(**kwargs).response.run_id
    if not wait:
        return {"runId": run_id, "jobId": int(job_id)}
    return {"jobId": int(job_id), **run.engine.wait_run(run_id, f"job {job_name or job_id}", poll, max_wait,
                                                         _truthy(_resolve(st.get("fetch_output", True), run, scope)))}


def _op_db_run_notebook(run, scope, st):
    from databricks.sdk.service.jobs import NotebookTask, SubmitTask
    path = str(_resolve(st["notebook_path"], run, scope))
    cluster = _resolve(st.get("cluster_id"), run, scope) or run.engine.cluster_id
    task = SubmitTask(task_key="notebook", notebook_task=NotebookTask(notebook_path=path, base_parameters=_str_map(_resolve(st.get("parameters"), run, scope)) or None),
                      existing_cluster_id=cluster or None)
    name = str(_resolve(st.get("run_name"), run, scope) or f"{run.name}:{st['name']}")
    wait, poll, max_wait = _wait_args(run, scope, st)
    run_id = run.engine.client.jobs.submit(run_name=name, tasks=[task]).response.run_id
    if not wait:
        return {"runId": run_id}
    return run.engine.wait_run(run_id, f"notebook {path}", poll, max_wait)


def _op_db_run_pipeline(run, scope, st):
    api = run.engine.client.pipelines
    pid, pname = _resolve(st.get("pipeline_id"), run, scope), _resolve(st.get("pipeline_name"), run, scope)
    if (pid is None) == (pname is None):
        raise PipelineExprError("run_pipeline needs exactly one of pipeline_id or pipeline_name")
    if pid is None:
        if "'" in str(pname):
            raise PipelineExprError(f"pipeline_name {pname!r} may not contain a quote")
        matches = [p for p in api.list_pipelines(filter=f"name LIKE '{pname}'") if p.name == pname]
        if len(matches) != 1:
            raise PipelineExprError(f"{len(matches)} pipelines are named {pname!r}" + (" (pass pipeline_id)" if matches else ""))
        pid = matches[0].pipeline_id
    kwargs: Dict[str, Any] = {}
    if st.get("full_refresh") is not None:
        kwargs["full_refresh"] = _truthy(_resolve(st["full_refresh"], run, scope))
    for field in ("refresh_selection", "full_refresh_selection"):
        if st.get(field) is not None:
            kwargs[field] = [str(v) for v in _resolve(st[field], run, scope)]
    wait, poll, max_wait = _wait_args(run, scope, st)
    update_id = api.start_update(pipeline_id=str(pid), **kwargs).update_id
    run.engine.context.log.info(f"databricks: pipeline {pname or pid} update {update_id} started")
    if not wait:
        return {"pipelineId": pid, "updateId": update_id}
    deadline = time.monotonic() + max_wait
    while True:
        u = api.get_update(pipeline_id=str(pid), update_id=update_id).update
        state = _enum_name(u.state if u else None)
        if state in _UPDATE_DONE:
            run.engine.runs.append({"label": f"pipeline {pname or pid}", "update_id": update_id, "state": state})
            return {"pipelineId": pid, "updateId": update_id, "state": state}
        if state in _UPDATE_FAILED:
            raise RuntimeError(f"pipeline {pname or pid} update {update_id} {state}")
        if time.monotonic() >= deadline:
            raise TimeoutError(f"pipeline {pname or pid} update {update_id} still {state} after max_wait_seconds")
        time.sleep(poll)


_shared_lookup = OPS["lookup"]


def _op_db_lookup(run, scope, st):
    """lookup with query: or source: runs on the SQL warehouse with parameters; input: / resource_key work as everywhere."""
    if st.get("input") or st.get("resource_key") or not (st.get("query") or st.get("source")):
        return _shared_lookup(run, scope, st)
    src = st.get("source") or {"kind": "sql", "sql": st["query"]}
    frame = run.engine.rel(st["name"], src, run, scope, scope.visible_datasets())
    if _truthy(st.get("first_row_only", True)):
        rows = run.engine.to_records(frame, 1)
        return {"count": 1, "firstRow": rows[0]} if rows else {"count": 0}
    rows = run.engine.to_records(frame, int(st.get("max_rows") or 5000))
    return {"count": len(rows), "value": rows}


DATABRICKS_OPS = {
    "sql": (_op_db_sql, ("statement",)),
    "run_job": (_op_db_run_job, ()),
    "run_notebook": (_op_db_run_notebook, ("notebook_path",)),
    "run_pipeline": (_op_db_run_pipeline, ()),
}
for _name, (_fn, _required) in DATABRICKS_OPS.items():   # extend the shared interpreter without editing its block
    OPS[_name], _REQUIRED[_name] = _fn, _required
    DATA_OPS.add(_name)
OPS["lookup"] = _op_db_lookup


# BEGIN pipeline-engine checks and persisted variables (keep identical in pyspark_pipeline and databricks_pipeline)

_CHECK_IF_NOT_RUN = ("warn", "pass", "fail")
_CHECK_ON_FAIL = ("continue", "fail_step")


def _op_check(run, scope, st):
    """op: check -- evaluate `condition` and record the result for the asset check this step declares. A failed check
    lets the pipeline go on (on_fail: continue) unless on_fail: fail_step, which fails this step like any other (so
    depends_on [Failed] steps and the leaf rule apply). Inside a foreach every iteration is one evaluation."""
    passed = _truthy(_resolve(st["condition"], run, scope))
    meta = {str(k): _jsonable(_resolve(v, run, scope)) for k, v in (st.get("metadata") or {}).items()}
    with run.lock:
        run.__dict__.setdefault("checks", {}).setdefault(st["name"], []).append(
            {"passed": passed, "step": scope.path + st["name"], "metadata": meta})
    run.log(f"{scope.path}{st['name']}: check {'passed' if passed else 'FAILED'}")
    if not passed and str(st.get("on_fail") or "continue").lower() == "fail_step":
        raise PipelineFail(f"check {st['name']} failed: {st['condition']}", "CheckFailed")
    return {"passed": passed, **meta}


OPS["check"], _REQUIRED["check"] = _op_check, ("condition",)
CONTROL_OPS.add("check")


def _md_value(v):
    if isinstance(v, (dict, list)):
        return MetadataValue.json(v)
    if v is None:
        return MetadataValue.text("null")
    return v if isinstance(v, (str, int, float, bool)) else MetadataValue.text(str(v))


def pipeline_check_specs(every: list, default_asset: str, allowed_assets) -> list:
    """[(check step, AssetCheckSpec)] for every op: check step anywhere in the pipeline (child pipelines included)."""
    specs, seen = [], set()
    for st in _collect(every, "op"):
        if st["op"] != "check":
            continue
        name = re.sub(r"\W", "_", str(st.get("check_name") or st["name"]))
        asset = str(st.get("asset_key") or default_asset)
        if asset not in allowed_assets:
            raise ValueError(f"check {st['name']!r}: asset_key {asset!r} is not this pipeline's asset or one of its write asset_keys "
                             f"({sorted(allowed_assets)})")
        if (asset, name) in seen:
            raise ValueError(f"check {st['name']!r}: two checks named {name!r} on {asset!r}")
        seen.add((asset, name))
        for field, allowed in (("severity", ("ERROR", "WARN")), ("if_not_run", _CHECK_IF_NOT_RUN), ("on_fail", _CHECK_ON_FAIL)):
            value = st.get(field)
            if value is not None and (str(value).upper() if field == "severity" else str(value).lower()) not in allowed:
                raise ValueError(f"check {st['name']!r}: {field} must be one of {list(allowed)}, got {value!r}")
        specs.append((st, dg.AssetCheckSpec(
            name, asset=dg.AssetKey.from_user_string(asset), blocking=_truthy(st.get("blocking", False)),
            description=str(st.get("description") or f"pipeline check {st['name']}: {st['condition']}"))))
    return specs


def pipeline_check_results(specs: list, run) -> list:
    """One AssetCheckResult per declared check: passed when every evaluation passed. A check whose step never ran (a
    branch not taken, a step skipped, or the run failed first) reports what its if_not_run says: warn (default; a
    WARN-severity failure saying it was not evaluated), pass, or fail."""
    results, evaluated = [], run.__dict__.get("checks", {})
    for st, spec in specs:
        evals = evaluated.get(st["name"], [])
        severity = dg.AssetCheckSeverity.WARN if str(st.get("severity") or "ERROR").upper() == "WARN" else dg.AssetCheckSeverity.ERROR
        if not evals:
            mode = str(st.get("if_not_run") or "warn").lower()
            passed = mode == "pass"
            if mode == "warn":
                severity = dg.AssetCheckSeverity.WARN
            metadata = {"evaluated": False, "condition": str(st["condition"])}
        else:
            failed = [e for e in evals if not e["passed"]]
            passed = not failed
            metadata = {"evaluated": True, "evaluations": len(evals), "failed": len(failed), "condition": str(st["condition"])}
            if len(evals) == 1:
                metadata.update(evals[0]["metadata"])
            else:
                metadata["results"] = [{"step": e["step"], "passed": e["passed"], **e["metadata"]} for e in (failed or evals)[:50]]
        results.append(dg.AssetCheckResult(check_name=spec.name, asset_key=spec.asset_key, passed=passed, severity=severity,
                                           metadata={k: _md_value(v) for k, v in metadata.items()}))
    return results


def persist_config(cfg, variables: dict) -> Optional[dict]:
    """Validate persist_variables: {variables?: [names] (default: all), per_partition?: bool, path | table}."""
    if not cfg:
        return None
    cfg = dict(cfg)
    if not (cfg.get("path") or cfg.get("table")) or (cfg.get("path") and cfg.get("table")):
        raise ValueError("persist_variables needs exactly one of path (a JSON file) or table")
    names = cfg.get("variables") or list(variables)
    if isinstance(names, str):
        names = [names]
    unknown = [n for n in names if _ci_key(variables, n) not in variables]
    if unknown or not names:
        raise ValueError(f"persist_variables.variables {unknown or names} must name declared variables ({sorted(variables)})")
    cfg["variables"] = [_ci_key(variables, n) for n in names]
    return cfg


def persist_key(name: str, cfg: dict, partition_key) -> str:
    return f"{name}|{partition_key}" if _truthy(cfg.get("per_partition", False)) and partition_key is not None else str(name)


def load_persisted_variables(run, cfg: Optional[dict], key: str) -> dict:
    """Before the steps: a value saved by an earlier successful run replaces the variable's default."""
    if not cfg:
        return {}
    saved = run.engine.load_state(cfg, key) or {}
    loaded = {n: saved[n] for n in cfg["variables"] if n in saved}
    run.vars.update(loaded)
    if loaded:
        run.log(f"persist_variables: loaded {sorted(loaded)} from {cfg.get('path') or cfg.get('table')}")
    return loaded


def save_persisted_variables(run, cfg: Optional[dict], key: str) -> dict:
    """After a successful run: save the variables' final values for the next run."""
    if not cfg:
        return {}
    values = {n: _jsonable(run.vars.get(n)) for n in cfg["variables"]}
    run.engine.save_state(cfg, key, values)
    return values

# END pipeline-engine checks and persisted variables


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


class DatabricksPipelineComponent(Component, Model, Resolvable):
    """Chain Databricks work in one asset with ADF-style control flow: `run_job`, `run_notebook`, `run_pipeline`
    (each waits for its run) and `sql` steps, plus data steps (SQL relations on a SQL warehouse), `lookup` / `write`,
    and foreach / if / switch / until / execute_pipeline / set_variable / fail / wait / call_python /
    invoke_component. Parameters become run config."""

    model_config = {"populate_by_name": True}

    asset_name: str = Field(description="Asset key of the pipeline asset (the step log, variables and outputs are its metadata).")
    steps: List[Dict[str, Any]] = Field(
        description=(
            "The pipeline, in order. Databricks steps: {name, op: run_job, job_id | job_name, job_parameters, "
            "notebook_params, python_params, python_named_params, sql_params, only, wait, poll_interval_seconds, "
            "max_wait_seconds}, {name, op: run_notebook, notebook_path, parameters, cluster_id, run_name, wait, ...}, "
            "{name, op: run_pipeline, pipeline_id | pipeline_name, full_refresh, refresh_selection, "
            "full_refresh_selection, wait, ...}, {name, op: sql, statement} (one statement or a list). Data steps: {id, "
            "source: {kind: table | sql | ref, ...}} (a SQL relation on the SQL warehouse; <<step_id>> in sql reads an "
            "earlier one). Control steps: filter, foreach, if, switch, until, set_variable, append_variable, fail, wait, "
            "execute_pipeline, lookup, write, invoke_component, call_resource, call_python. Any step takes depends_on, "
            "retry, retry_interval_seconds, timeout_seconds and state: inactive. Fields take @expressions; @{...} inside "
            "SQL text is sent as a named statement parameter."
        ),
    )
    parameters: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Pipeline parameters: {name: {type, default, description}} or {name: default}. They become the asset's run "
            "config (the Launchpad shows the defaults); one with no default is required. Read them as "
            "@pipeline().parameters.<name>."
        ),
    )
    variables: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Pipeline variables: {name: {type, default}} or {name: default}. Changed by set_variable / append_variable steps; read as @variables('<name>').",
    )
    outputs: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Values recorded when the pipeline finishes (ADF's pipelineReturnValue): {name: '@expression'}. Shown in metadata.",
    )
    pipelines: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description="Child pipelines for execute_pipeline steps: {name: {parameters, variables, steps, outputs}}.",
    )
    pipeline_name: Optional[str] = Field(
        default=None,
        description="The pipeline's name for @pipeline().Pipeline (default: asset_name). Set it when the source system's name is stored by the SQL it runs, e.g. in a LoadedBy column.",
    )
    global_parameters: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Factory-wide values, read as @pipeline().globalParameters.<name>.",
    )

    # Connection: a resource, or databricks-sdk auth ----------------------------------------------------------
    resource_key: Optional[str] = Field(
        default=None,
        description="Key of a resource that gives a WorkspaceClient: dagster-databricks' DatabricksClientResource, or this registry's databricks_jobs_resource. When set, the workspace_* / auth fields are ignored.",
    )
    workspace_host: Optional[str] = Field(default=None, description="Workspace URL, e.g. 'https://dbc-abc123.cloud.databricks.com'. Unset: databricks-sdk unified auth (DATABRICKS_HOST, a profile, ...).")
    workspace_token_env_var: Optional[str] = Field(default=None, description="Env var holding a personal access token. Unset: databricks-sdk unified auth resolves credentials.", json_schema_extra={"ui:widget": "env_var"})
    auth_profile: Optional[str] = Field(default=None, description="databricks-sdk config profile from ~/.databrickscfg. Ignored when workspace_token_env_var is set.")
    client_id_env_var: Optional[str] = Field(default=None, description="OAuth M2M (service principal): env var with the client id.", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: Optional[str] = Field(default=None, description="OAuth M2M (service principal): env var with the client secret.", json_schema_extra={"ui:widget": "env_var"})
    warehouse_id: Optional[str] = Field(default=None, description="SQL warehouse id for sql steps, data steps, lookups and writes.")
    warehouse_id_env_var: Optional[str] = Field(default=None, description="Env var holding the SQL warehouse id (instead of warehouse_id).", json_schema_extra={"ui:widget": "env_var"})
    catalog: Optional[str] = Field(default=None, description="Default Unity Catalog catalog for SQL.")
    schema_name: Optional[str] = Field(default=None, alias="schema", description="Default schema for SQL.")
    cluster_id: Optional[str] = Field(default=None, description="Default existing cluster for run_notebook steps. Unset: the notebook runs on serverless jobs compute.")
    statement_timeout_seconds: int = Field(default=3600, description="Longest a SQL statement may run before it is cancelled.")

    # Asset ------------------------------------------------------------------------------------------------------
    persist_variables: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Keep variables between runs (a watermark, a last-processed id): {variables?: [names] (default all), "
            "table: <catalog.schema.table>, per_partition?: bool}. The table (pipeline_key, name, value, updated_at) is "
            "created if missing. Values saved by the last successful run replace the variables' defaults at the start "
            "of the next."
        ),
    )
    group_name: Optional[str] = Field(default=None)
    description: Optional[str] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (default: databricks).")
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys (ordering only).")
    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'dynamic', or None. The key is @pipeline().partitionKey and <<partition_key>> in any string.",
    )
    partition_start: Optional[str] = Field(default=None, description="Partition start date (ISO), for time-based partitions.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for static partitions.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the DynamicPartitionsDefinition (partition_type='dynamic').")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Cron expression for partition_type='cron'.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition_type='cron' keys.")
    partition_end_offset: int = Field(default=0, description="Include the current, in-progress window when 1.")
    partition_timezone: Optional[str] = Field(default=None, description="IANA timezone for time partitions (default UTC).")
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(default=None, description="Backfill execution strategy for a partitioned asset.")
    backfill_policy_max_partitions_per_run: Optional[int] = Field(default=None, description="For backfill_policy='multi_run': maximum partitions per run.")
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Retries of the whole asset on failure (per-step retry is the step's own `retry:`).")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between asset retries (default 1).")
    retry_policy_backoff: str = Field(default="fixed", description="Asset retry backoff: 'fixed', 'linear' or 'exponential'.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _yaml_on_keys_in_steps(cls, data):
        if isinstance(data, dict):
            data = dict(data)
            if isinstance(data.get("steps"), list):
                data["steps"] = _yaml_on_keys(data["steps"])
            if isinstance(data.get("pipelines"), dict):
                data["pipelines"] = {k: ({**v, "steps": _yaml_on_keys(v["steps"])} if isinstance(v, dict) and isinstance(v.get("steps"), list) else v)
                                     for k, v in data["pipelines"].items()}
        return data

    @classmethod
    def get_description(cls) -> str:
        return "Chain Databricks jobs, notebooks, Lakeflow pipeline updates and SQL in one asset, with ADF-style control flow."

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Databricks Pipeline', editable=True)

    def _client_kwargs(self) -> Dict[str, Any]:
        """WorkspaceClient kwargs (as databricks_jobs_resource builds them): host + token, or what is configured, with
        databricks-sdk unified auth resolving the rest."""
        kwargs: Dict[str, Any] = {}
        if self.workspace_host:
            kwargs["host"] = self.workspace_host
        if self.workspace_token_env_var:
            kwargs["token"] = _require_env(self.workspace_token_env_var)
            return kwargs
        if self.auth_profile:
            kwargs["profile"] = self.auth_profile
        if self.client_id_env_var:
            kwargs["client_id"] = _require_env(self.client_id_env_var)
        if self.client_secret_env_var:
            kwargs["client_secret"] = _require_env(self.client_secret_env_var)
        return kwargs

    def _retry_policy(self):
        if self.retry_policy_max_retries is None:
            return None
        from dagster import Backoff, RetryPolicy
        name = (self.retry_policy_backoff or "fixed").lower()
        return RetryPolicy(max_retries=self.retry_policy_max_retries, delay=self.retry_policy_delay_seconds or 1,
                           backoff=None if name == "fixed" else Backoff[name.upper()])

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        component = self
        params, variables, steps, children = compile_pipeline("databricks_pipeline", self.asset_name, list(self.steps), self.parameters,
                                                              self.variables, self.pipelines, self.outputs)
        every = steps + [s for c in children.values() for s in c["steps"]]
        for st in _collect(every, "op"):
            if st["op"] == "data":
                if st.get("operations"):
                    raise ValueError(f"step {st['name']!r}: databricks_pipeline data steps take a source only (put the logic in "
                                     "source.sql, or use pyspark_pipeline / warehouse_pipeline for an ops list)")
                kind = str((st.get("source") or {}).get("kind") or "table").lower()
                if kind not in ("table", "sql", "ref"):
                    raise ValueError(f"step {st['name']!r}: source kind {kind!r}; use table, sql or ref")
            if st["op"] == "write" and not st.get("table"):
                raise ValueError(f"step {st['name']!r}: a write step needs table:")
        write_keys = list(dict.fromkeys(st["asset_key"] for st in _collect(every, "asset_key") if st["op"] in ASSET_KEY_OPS))
        resource_keys = {st["resource_key"] for st in _collect(every, "resource_key")}
        resource_keys |= {v for st in _collect(every, "resources") if st["op"] == "invoke_component" for v in st["resources"].values()}
        if self.resource_key:
            resource_keys.add(self.resource_key)

        sql_steps = [st["name"] for st in _collect(every, "op") if st["op"] in ("sql", "data", "write")]
        if sql_steps and not (self.warehouse_id or self.warehouse_id_env_var):
            raise ValueError(f"steps {sql_steps[:5]} run SQL: set warehouse_id or warehouse_id_env_var")
        kinds = list(self.kinds or []) or ["databricks"]
        all_tags = dict(self.asset_tags or {})
        for k in kinds:
            all_tags[f"dagster/kind/{k}"] = ""
        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name,
            cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )
        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = BackfillPolicy.multi_run(max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1)

        main_out = "result"
        outs = {main_out: dg.AssetOut(
            key=dg.AssetKey.from_user_string(self.asset_name), description=self.description or self.get_description(),
            group_name=self.group_name, owners=self.owners or None, tags=all_tags, kinds=set(kinds), is_required=True,
        )}
        out_names: Dict[str, str] = {}
        for i, k in enumerate(write_keys):
            out_names[k] = f"write_{i}"
            outs[out_names[k]] = dg.AssetOut(key=dg.AssetKey.from_user_string(k), description=f"Written by pipeline {self.asset_name}",
                                             group_name=self.group_name, owners=self.owners or None, kinds=set(kinds), is_required=False)
        config_schema = {name: _config_field(d) for name, d in params.items()}
        persist = persist_config(self.persist_variables, variables)
        if persist and persist.get("path"):
            raise ValueError("databricks_pipeline: persist_variables takes table: (a workspace table), not path:")
        if persist and not (self.warehouse_id or self.warehouse_id_env_var):
            raise ValueError("databricks_pipeline: persist_variables keeps values in a table: set warehouse_id or warehouse_id_env_var")
        check_specs = pipeline_check_specs(every, self.asset_name, {self.asset_name, *write_keys})

        @dg.multi_asset(
            name=re.sub(r"\W", "_", self.asset_name),
            outs=outs, deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])], can_subset=False,
            config_schema=config_schema or None, required_resource_keys=resource_keys or None,
            partitions_def=partitions_def, backfill_policy=backfill_policy, retry_policy=self._retry_policy(),
            check_specs=[s for _, s in check_specs] or None,
        )
        def _pipeline(context: AssetExecutionContext):
            import contextlib
            if context.has_partition_key:
                partition_key = context.partition_key
            elif context.has_partition_key_range:
                partition_key = ",".join(str(k) for k in context.partition_keys)
            else:
                partition_key = None
            run_top, run_children = (_substitute_partition_key(x, partition_key) for x in (steps, children))
            cfg = dict(context.op_execution_context.op_config or {})
            run_params = {name: coerce_param(cfg.get(name, d["default"]), d["type"]) for name, d in params.items()}
            stack = contextlib.ExitStack()
            if component.resource_key:
                client = _client_from_resource(getattr(context.resources, component.resource_key))
            else:
                client = _workspace_client(component._client_kwargs())
            warehouse = component.warehouse_id or (_require_env(component.warehouse_id_env_var) if component.warehouse_id_env_var else None)
            engine = _DatabricksEngine(client, context, warehouse, component.catalog, component.schema_name,
                                       max_wait_seconds=component.statement_timeout_seconds)
            engine.cluster_id = component.cluster_id
            run = Run(component.pipeline_name or component.asset_name, run_params, {k: v["default"] for k, v in variables.items()}, engine,
                      context.log.info, context.run_id, resources=context.resources)
            run.pipelines, run.global_params = run_children, dict(component.global_parameters or {})
            if partition_key is not None:
                partition_map = dict(context.partition_key.keys_by_dimension) if context.has_partition_key and hasattr(context.partition_key, "keys_by_dimension") else {}
                run.extra = {"partitionKey": str(partition_key), "partition": partition_map}
            top = Scope()
            error, outputs, saved = None, {}, {}
            state_key = persist_key(component.asset_name, persist, partition_key) if persist else ""
            t0 = time.monotonic()
            try:
                load_persisted_variables(run, persist, state_key)
                run_steps(run, top, run_top)
                outputs = {k: _resolve(v, run, top) for k, v in (component.outputs or {}).items()}
                saved = save_persisted_variables(run, persist, state_key)
            except Exception as e:                          # noqa: BLE001 - reported with the step log below
                error = e
            finally:
                stack.close()
            counts = {s: sum(1 for r in run.records if r["status"].split(" ")[0] == s) for s in ("Succeeded", "Failed", "Skipped")}
            metadata: Dict[str, Any] = {
                "databricks/duration_ms": MetadataValue.int(int((time.monotonic() - t0) * 1000)),
                "databricks/steps_succeeded": MetadataValue.int(counts["Succeeded"]),
                "databricks/steps_failed": MetadataValue.int(counts["Failed"]),
                "databricks/steps_skipped": MetadataValue.int(counts["Skipped"]),
                "databricks/step_log": MetadataValue.md(_steps_markdown(run.records)),
                "databricks/parameters": MetadataValue.json(_jsonable(run_params)),
                "databricks/variables": MetadataValue.json(_jsonable(run.vars)),
                "databricks/outputs": MetadataValue.json(_jsonable(outputs)),
                "databricks/writes": MetadataValue.json(_jsonable(run.writes[:200])),
                "databricks/statements": MetadataValue.json(_jsonable(engine.statements[:200])),
                "databricks/runs": MetadataValue.json(_jsonable(engine.runs[:200])),
                "databricks/datasets": MetadataValue.json(sorted(top.datasets)),
            }
            if persist:
                metadata["databricks/persisted_variables"] = MetadataValue.json(_jsonable(saved))
            metadata.update(engine.sink_metadata)
            for key in write_keys:                          # every write target that was written materializes, even on failure
                done = [w for w in run.writes if w.get("asset_key") == key]
                if done:
                    yield dg.Output(None, output_name=out_names[key], metadata=_db_write_metadata(done, engine))
            yield from pipeline_check_results(check_specs, run)
            if error is not None:
                raise dg.Failure(description=f"pipeline {component.asset_name} failed: {error}", metadata=metadata)
            yield dg.Output(None, output_name=main_out, metadata=metadata)

        return Definitions(assets=[_pipeline])
