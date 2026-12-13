"""PandasPipelineEngineComponent.

Run a whole ADF-style pipeline -- control flow plus in-memory data steps -- as ONE Dagster component, with the
pipeline's parameters taken from Dagster run config.

    parameters:   name -> {type, default}       becomes the asset's run config (Launchpad form, defaults pre-filled)
    variables:    name -> {type, default}       pipeline variables (set_variable / append_variable)
    steps:        ordered list of steps         each with depends_on + Succeeded / Failed / Completed / Skipped
    outputs:      name -> @expression           evaluated at the end, shown as metadata (ADF's pipelineReturnValue)

Control-flow ops: filter, foreach (sequential or batch_count threads), if, switch, until, set_variable,
append_variable, fail, wait. Data ops (pandas here; the step list is engine-neutral): read, filter_rows, derive,
select, sort, join, aggregate, union, pivot, distinct, limit, write, lookup.

Two expression languages, each where it fits:
  * pipeline expressions are the ADF subset: a string that starts with '@' (`@greater(item(), 3)`,
    `@activity('Filter').output.Value`, `@pipeline().parameters.inputs`), or '@{...}' interpolation inside a string.
  * row expressions (filter_rows.where, derive.columns, aggregate.aggregations) are a small SQL expression subset
    (`amount > 100 AND region IN ('EU', 'US')`, `CASE WHEN ... END`, `sum(amount)`) -- the one notation that maps onto
    pandas, polars, Spark, Snowpark and a SQL warehouse alike. '@{...}' inside one is replaced by a SQL literal.

Everything between the two "pipeline-engine interpreter" markers is engine-neutral; the engine-specific code is the
_PandasEngine class and the _pd_* row-expression evaluator below it.
"""
import base64 as _b64
import json as _json
import os
import re
import threading
import time
import urllib.parse
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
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


# BEGIN pipeline-engine interpreter (engine-neutral; keep identical across the *_pipeline_engine components)

class PipelineExprError(Exception):
    """A pipeline or row expression could not be parsed or evaluated."""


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


# ---- row (SQL subset) expressions ------------------------------------------------------------------------------

_RX_TOKEN = re.compile(
    r"\s*(?:(?P<str>'(?:[^']|'')*')|(?P<num>\d+(?:\.\d+)?(?:[eE][-+]?\d+)?|\.\d+)|(?P<qid>\"(?:[^\"]|\"\")*\"|`[^`]*`)"
    r"|(?P<id>[A-Za-z_][A-Za-z0-9_]*)|(?P<op><=|>=|<>|!=|\|\||[=<>+\-*/%(),]))"
)
_RX_KEYWORDS = {"and", "or", "not", "is", "null", "in", "between", "like", "case", "when", "then", "else", "end", "true",
                "false", "as", "distinct", "cast"}
RX_AGGREGATES = {"sum", "avg", "mean", "min", "max", "count", "count_distinct", "first", "last", "stddev", "variance", "median"}


def _rx_lex(src: str):
    toks, pos, src = [], 0, src.rstrip()
    while pos < len(src):
        m = _RX_TOKEN.match(src, pos)
        if not m or m.end() == pos:
            raise PipelineExprError(f"cannot read row expression {src!r} at position {pos}")
        k, v = m.lastgroup, m.group(m.lastgroup)
        if k == "id" and v.lower() in _RX_KEYWORDS:
            k, v = "kw", v.lower()
        elif k == "qid":
            k, v = "id", (v[1:-1].replace('""', '"') if v[0] == '"' else v[1:-1])
        toks.append((k, v))
        pos = m.end()
    return toks


class _RxParser:
    """SQL expression subset -> AST tuples: lit, col, star, neg, not, bin, isnull, in, between, like, case, cast, func."""

    def __init__(self, src: str):
        self.src, self.toks, self.i = src, _rx_lex(src), 0

    def _peek(self, ahead=0):
        j = self.i + ahead
        return self.toks[j] if j < len(self.toks) else (None, None)

    def _accept(self, *values):
        if self._peek()[1] in values and self._peek()[0] in ("kw", "op"):
            self.i += 1
            return self.toks[self.i - 1][1]
        return None

    def _expect(self, value):
        if not self._accept(value):
            raise PipelineExprError(f"expected {value.upper()!r} in row expression {self.src!r}")

    def parse(self):
        node = self._or()
        if self.i != len(self.toks):
            raise PipelineExprError(f"unexpected {self._peek()[1]!r} in row expression {self.src!r}")
        return node

    def _or(self):
        node = self._and()
        while self._accept("or"):
            node = ("bin", "or", node, self._and())
        return node

    def _and(self):
        node = self._not()
        while self._accept("and"):
            node = ("bin", "and", node, self._not())
        return node

    def _not(self):
        if self._accept("not"):
            return ("not", self._not())
        return self._predicate()

    def _predicate(self):
        node = self._add()
        op = self._accept("=", "!=", "<>", "<", "<=", ">", ">=")
        if op:
            return ("bin", "!=" if op == "<>" else op, node, self._add())
        if self._accept("is"):
            neg = bool(self._accept("not"))
            self._expect("null")
            return ("isnull", node, neg)
        neg = bool(self._accept("not"))
        if self._accept("in"):
            self._expect("(")
            items = [self._or()]
            while self._accept(","):
                items.append(self._or())
            self._expect(")")
            return ("in", node, items, neg)
        if self._accept("between"):
            lo = self._add()
            self._expect("and")
            return ("between", node, lo, self._add(), neg)
        if self._accept("like"):
            return ("like", node, self._add(), neg)
        if neg:
            raise PipelineExprError(f"NOT must be followed by IN, BETWEEN or LIKE here, in row expression {self.src!r}")
        return node

    def _add(self):
        node = self._mul()
        while True:
            op = self._accept("+", "-", "||")
            if not op:
                return node
            node = ("bin", op, node, self._mul())

    def _mul(self):
        node = self._unary()
        while True:
            op = self._accept("*", "/", "%")
            if not op:
                return node
            node = ("bin", op, node, self._unary())

    def _unary(self):
        if self._accept("-"):
            return ("neg", self._unary())
        return self._primary()

    def _primary(self):
        k, v = self._peek()
        if k is None:
            raise PipelineExprError(f"row expression {self.src!r} ends too early")
        self.i += 1
        if k == "str":
            return ("lit", v[1:-1].replace("''", "'"))
        if k == "num":
            return ("lit", float(v) if any(c in v for c in ".eE") else int(v))
        if k == "kw" and v in ("true", "false", "null"):
            return ("lit", {"true": True, "false": False, "null": None}[v])
        if k == "op" and v == "(":
            node = self._or()
            self._expect(")")
            return node
        if k == "op" and v == "*":
            return ("star",)
        if k == "kw" and v == "case":
            whens = []
            while self._accept("when"):
                cond = self._or()
                self._expect("then")
                whens.append((cond, self._or()))
            other = self._or() if self._accept("else") else ("lit", None)
            self._expect("end")
            if not whens:
                raise PipelineExprError(f"CASE needs at least one WHEN in row expression {self.src!r}")
            return ("case", whens, other)
        if k == "kw" and v == "cast":
            self._expect("(")
            inner = self._or()
            self._expect("as")
            tk, tv = self._peek()
            if tk not in ("id", "kw"):
                raise PipelineExprError(f"CAST needs a type name in row expression {self.src!r}")
            self.i += 1
            if self._accept("("):                          # varchar(20), decimal(10, 2): the size is ignored
                while not self._accept(")"):
                    self.i += 1
            self._expect(")")
            return ("cast", inner, tv.lower())
        if k == "id" and self._peek()[1] == "(" and self._peek()[0] == "op":
            self.i += 1
            distinct = bool(self._accept("distinct"))
            args = []
            if not self._accept(")"):
                args.append(self._or())
                while self._accept(","):
                    args.append(self._or())
                self._expect(")")
            return ("func", v.lower(), args, distinct)
        if k == "id":
            return ("col", v)
        raise PipelineExprError(f"unexpected {v!r} in row expression {self.src!r}")


def _sql_literal(v) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, (int, float)):
        return repr(v)
    if isinstance(v, (list, tuple)):
        return ", ".join(_sql_literal(x) for x in v)          # for IN (@{...})
    return "'" + str(v).replace("'", "''") + "'"


def _rx_compile(src: str, run=None, scope=None):
    """Substitute '@{...}' with SQL literals (run given) or a placeholder (load-time check), then parse."""
    if "@{" in src:
        src = "".join(t if k == "text" else (_sql_literal(_px_eval(_px_compile(t), run, scope)) if run is not None else "0")
                      for k, t in _split_interp(src))
    return _RxParser(src).parse()


def _rx_aggregation(src: str, run=None, scope=None):
    """'sum(amount)' / 'count(*)' / 'count(distinct id)' -> (fn, arg AST or None)."""
    node = _rx_compile(src, run, scope)
    if node[0] != "func" or node[1] not in RX_AGGREGATES:
        raise PipelineExprError(f"aggregation {src!r} must be one of {sorted(RX_AGGREGATES)} applied to a column or expression")
    fn, args, distinct = node[1], node[2], node[3]
    if fn == "mean":
        fn = "avg"
    if fn == "count" and distinct:
        fn = "count_distinct"
    if len(args) != 1:
        raise PipelineExprError(f"aggregation {src!r} takes exactly one argument")
    arg = None if args[0] == ("star",) else args[0]
    if arg is None and fn != "count":
        raise PipelineExprError(f"only count(*) may use '*' ({src!r})")
    return fn, arg


def _sort_keys(by) -> list:
    """['amount desc', 'region', {column: x, descending: true, nulls: first}] -> [(column, ascending, nulls_first|None)]."""
    out = []
    for k in ([by] if isinstance(by, (str, dict)) else by):
        if isinstance(k, dict):
            nulls = k.get("nulls")
            out.append((k["column"], not k.get("descending", False), None if nulls is None else str(nulls).lower() == "first"))
            continue
        words = str(k).split()
        low = [w.lower() for w in words]
        nulls = None
        if len(low) >= 2 and low[-2] == "nulls":
            nulls, words, low = low[-1] == "first", words[:-2], low[:-2]
        asc = True
        if low and low[-1] in ("asc", "desc"):
            asc, words = low[-1] == "asc", words[:-1]
        out.append((" ".join(words), asc, nulls))
    return out


# ---- steps ------------------------------------------------------------------------------------------------------

CONDITIONS = {"succeeded": "Succeeded", "failed": "Failed", "completed": "Completed", "skipped": "Skipped"}
CONTROL_OPS = {"filter", "foreach", "if", "switch", "until", "set_variable", "append_variable", "fail", "wait", "execute_pipeline"}
DATA_OPS = {"read", "filter_rows", "derive", "select", "sort", "join", "aggregate", "union", "pivot", "distinct", "limit", "write", "lookup",
            "invoke_component", "call_resource", "call_python"}
MARKS = {"succeeded": "Succeeded", "failed": "Failed", "skipped": "Skipped"}
_REQUIRED = {
    "filter": ("items", "condition"), "foreach": ("items", "steps"), "if": ("condition",), "switch": ("expression",),
    "until": ("condition", "steps"), "set_variable": ("variable", "value"), "append_variable": ("variable", "value"),
    "fail": ("message",), "wait": ("seconds",), "read": (), "filter_rows": ("input", "where"), "derive": ("input", "columns"),
    "select": ("input",), "sort": ("input", "by"), "join": ("input", "right"), "aggregate": ("input", "aggregations"),
    "union": ("inputs",), "pivot": ("input", "columns", "values"), "distinct": ("input",), "limit": ("input", "n"),
    "write": ("input",), "lookup": (), "execute_pipeline": ("pipeline",), "invoke_component": ("component_type",),
    "call_resource": ("resource_key", "method"), "call_python": ("function",),
}
_NESTED = {"foreach": ("steps",), "until": ("steps",), "if": ("if_true", "if_false"), "switch": ("default",)}
_ROW_EXPR_FIELDS = {"filter_rows": "where", "derive": "columns", "aggregate": "aggregations"}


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
            raise ValueError(f"{where}: a step is a mapping with at least name and op")
        st = dict(raw)
        if True in st and "expression" not in st:          # YAML 1.1 reads an unquoted `on:` key as True
            st["expression"] = st.pop(True)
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
        if op == "read" and not (st.get("path") or st.get("query") or st.get("table")):
            raise ValueError(f"{where}: read needs path (a file) or query/table (a database)")
        if op == "write" and not (st.get("path") or st.get("table")):
            raise ValueError(f"{where}: write needs path (a file) or table (a database)")
        if op == "join" and str(st.get("how", "inner")).lower() != "cross" and not st.get("on"):
            raise ValueError(f"{where}: join needs on (or how: cross)")
        nested = {f: st.get(f) for f in _NESTED.get(op, ())}
        if op == "switch":
            cases = _switch_cases(st)
            st["cases"] = [{"value": v, "steps": normalize_steps(s, variables, seen, f"{where}.cases[{v}]")} for v, s in cases]
        for f, sub in nested.items():
            st[f] = normalize_steps(sub or [], variables, seen, f"{where}.{f}")
        row_field = _ROW_EXPR_FIELDS.get(op)
        for f, v in st.items():
            if f in nested or f.startswith("_") or f in ("cases", "name", "op", "depends_on") or f == row_field:
                continue
            _check_px(v, f"{where}.{f}")
        if row_field:
            try:
                if op == "filter_rows":
                    _rx_compile(st["where"])
                elif op == "derive":
                    for v in st["columns"].values():
                        _rx_compile(str(v))
                else:
                    for v in st["aggregations"].values():
                        _rx_aggregation(str(v))
            except PipelineExprError as e:
                raise ValueError(f"{where}.{row_field}: {e}") from None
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
        raise PipelineExprError(f"no dataset named {name!r} (a data step's dataset is named after the step, or its 'as:')")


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

    def pipeline_object(self):
        return {"parameters": self.params, "RunId": self.run_id, "Pipeline": self.name, "TriggerTime": self.trigger_time,
                "TriggerType": "PipelineActivity" if self.parent else "Manual", "TriggerName": "Manual", "DataFactory": "dagster",
                "GroupId": self.run_id, "globalParameters": self.global_params,
                "TriggeredByPipelineName": self.parent[0] if self.parent else None,
                "TriggeredByPipelineRunId": self.parent[1] if self.parent else None}

    def child(self, name: str, params: dict, variables: dict) -> "Run":
        c = Run(name, params, variables, self.engine, self.log, str(uuid.uuid4()), resources=self.resources)
        c.lock, c.records, c.writes = self.lock, self.records, self.writes        # one step log and write list per Dagster run
        c.pipelines, c.global_params, c.parent, c.depth = self.pipelines, self.global_params, (self.name, self.run_id), self.depth + 1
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
    scope.datasets[st.get("as") or st["name"]] = frame
    return {"rowCount": run.engine.count(frame), "columns": run.engine.columns(frame)}


def _op_read(run, scope, st):
    spec = _resolve({k: v for k, v in st.items() if not k.startswith("_") and k not in ("depends_on",)}, run, scope)
    return _frame_out(run, scope, st, run.engine.read(spec, run))


def _op_filter_rows(run, scope, st):
    return _frame_out(run, scope, st, run.engine.filter_rows(scope.dataset(_resolve(st["input"], run, scope)), _rx_compile(st["where"], run, scope)))


def _op_derive(run, scope, st):
    cols = {str(k): _rx_compile(str(v), run, scope) for k, v in st["columns"].items()}
    return _frame_out(run, scope, st, run.engine.derive(scope.dataset(_resolve(st["input"], run, scope)), cols))


def _op_select(run, scope, st):
    cols = _resolve(st.get("columns"), run, scope)
    pairs = None
    if cols is not None:
        pairs = []
        for c in ([cols] if isinstance(cols, str) else cols):
            m = re.match(r"^\s*(.+?)\s+as\s+(.+?)\s*$", str(c), re.I)
            pairs.append((m.group(1), m.group(2)) if m else (str(c), str(c)))
    frame = run.engine.select(scope.dataset(_resolve(st["input"], run, scope)), pairs,
                              _resolve(st.get("exclude") or [], run, scope), _resolve(st.get("rename") or {}, run, scope))
    return _frame_out(run, scope, st, frame)


def _op_sort(run, scope, st):
    return _frame_out(run, scope, st, run.engine.sort(scope.dataset(_resolve(st["input"], run, scope)), _sort_keys(_resolve(st["by"], run, scope))))


def _op_join(run, scope, st):
    on = _resolve(st.get("on"), run, scope)
    if isinstance(on, str):
        on = [on]
    pairs = list(on.items()) if isinstance(on, dict) else [(k, k) for k in (on or [])]
    how = str(st.get("how", "inner")).lower()
    if how not in ("inner", "left", "right", "full", "outer", "cross", "semi", "anti"):
        raise PipelineExprError(f"join how must be inner, left, right, full, cross, semi or anti, got {how!r}")
    left = scope.dataset(_resolve(st["input"], run, scope))
    right = scope.dataset(_resolve(st["right"], run, scope))
    return _frame_out(run, scope, st, run.engine.join(left, right, pairs, "full" if how == "outer" else how, str(st.get("suffix", "_right"))))


def _op_aggregate(run, scope, st):
    group_by = _resolve(st.get("group_by") or [], run, scope)
    group_by = [group_by] if isinstance(group_by, str) else list(group_by)
    aggs = [(str(out),) + _rx_aggregation(str(expr), run, scope) for out, expr in st["aggregations"].items()]
    return _frame_out(run, scope, st, run.engine.aggregate(scope.dataset(_resolve(st["input"], run, scope)), group_by, aggs))


def _op_union(run, scope, st):
    frames = [scope.dataset(n) for n in _resolve(st["inputs"], run, scope)]
    return _frame_out(run, scope, st, run.engine.union(frames, _truthy(st.get("distinct", False))))


def _op_pivot(run, scope, st):
    index = _resolve(st.get("index") or [], run, scope)
    agg = str(st.get("agg", "sum")).lower()
    if agg not in RX_AGGREGATES:
        raise PipelineExprError(f"pivot agg must be one of {sorted(RX_AGGREGATES)}")
    frame = run.engine.pivot(scope.dataset(_resolve(st["input"], run, scope)), [index] if isinstance(index, str) else list(index),
                             _resolve(st["columns"], run, scope), _resolve(st["values"], run, scope), "avg" if agg == "mean" else agg)
    return _frame_out(run, scope, st, frame)


def _op_distinct(run, scope, st):
    cols = _resolve(st.get("columns"), run, scope)
    return _frame_out(run, scope, st, run.engine.distinct(scope.dataset(_resolve(st["input"], run, scope)), [cols] if isinstance(cols, str) else cols))


def _op_limit(run, scope, st):
    return _frame_out(run, scope, st, run.engine.limit(scope.dataset(_resolve(st["input"], run, scope)), int(_resolve(st["n"], run, scope))))


def _op_write(run, scope, st):
    spec = _resolve({k: v for k, v in st.items() if not k.startswith("_") and k not in ("depends_on", "input")}, run, scope)
    frame = scope.dataset(_resolve(st["input"], run, scope))
    info = dict(run.engine.write(frame, spec, run))
    info.setdefault("rowsWritten", run.engine.count(frame))
    run.writes.append({"step": scope.path + st["name"], "asset_key": st.get("asset_key"), **info})
    return info


def _op_lookup(run, scope, st):
    if st.get("input"):
        frame = scope.dataset(_resolve(st["input"], run, scope))
    else:
        spec = _resolve({k: v for k, v in st.items() if not k.startswith("_") and k not in ("depends_on",)}, run, scope)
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
    if run.engine.is_frame(v):
        return _frame_out(run, scope, st, v)
    return {"value": _jsonable(v)}


def _op_call_python(run, scope, st):
    """Call a Python function in the user's project (`function: pkg.module:name` or `pkg.module.name`) with resolved `args`
    / `kwargs`, plus `context` ({parameters, variables, run_id, pipeline, log, resources}) when `pass_context: true`.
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
    if _truthy(st.get("pass_context", False)):
        kwargs["context"] = {"parameters": run.params, "variables": dict(run.vars), "run_id": run.run_id, "pipeline": run.name,
                             "log": run.log, "resources": run.resources}
    v = fn(*(_resolve(st.get("args") or [], run, scope)), **kwargs)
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
    if result is not None and hasattr(result, "to_pandas") and not run.engine.is_frame(result):
        result = result.to_pandas()
    if result is not None and type(result).__name__ == "DataFrame":
        out = {**_frame_out(run, scope, st, run.engine.from_pandas(result)), "metadata": _jsonable(metadata)}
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
    "read": _op_read, "filter_rows": _op_filter_rows, "derive": _op_derive, "select": _op_select, "sort": _op_sort,
    "join": _op_join, "aggregate": _op_aggregate, "union": _op_union, "pivot": _op_pivot, "distinct": _op_distinct,
    "limit": _op_limit, "write": _op_write, "lookup": _op_lookup,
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

# END pipeline-engine interpreter


# ---- pandas engine ----------------------------------------------------------------------------------------------

def _pd():
    import pandas as pd
    return pd


def _as_series(x, index):
    pd = _pd()
    if isinstance(x, pd.Series):
        return x
    return pd.Series([x] * len(index), index=index, dtype=object if not isinstance(x, (int, float, bool)) or x is None else None)


def _isna(x, index):
    pd = _pd()
    if isinstance(x, pd.Series):
        return x.isna()
    return pd.Series(x is None or (isinstance(x, float) and x != x), index=index, dtype=bool)


def _as_bool(x, index):
    s = _as_series(x, index)
    return s if str(s.dtype) == "boolean" else s.astype("boolean")


def _with_nulls(result, a, b, index):
    """SQL three-valued logic: a comparison with a NULL side is NULL (pandas' nullable boolean is Kleene-logic)."""
    pd = _pd()
    res = _as_series(result, index).astype("boolean")
    na = _isna(a, index) | _isna(b, index)
    if na.any():
        res = res.mask(na, pd.NA)
    return res


def _like_regex(pattern: str) -> str:
    out = []
    for ch in pattern:
        out.append(".*" if ch == "%" else "." if ch == "_" else re.escape(ch))
    return "^" + "".join(out) + "$"


def _pd_col(df, name):
    if name in df.columns:
        return df[name]
    low = {str(c).lower(): c for c in df.columns}
    if name.lower() in low:
        return df[low[name.lower()]]
    raise PipelineExprError(f"no column {name!r} (columns: {', '.join(map(str, df.columns))})")


def _pd_eval(node, df):
    """Evaluate a row-expression AST against a DataFrame: a Series (or a scalar for a constant expression)."""
    import operator
    pd, idx = _pd(), df.index
    kind = node[0]
    if kind == "lit":
        return node[1]
    if kind == "col":
        return _pd_col(df, node[1])
    if kind == "neg":
        return -_pd_eval(node[1], df)
    if kind == "not":
        return ~_as_bool(_pd_eval(node[1], df), idx)
    if kind == "bin":
        op, a, b = node[1], _pd_eval(node[2], df), _pd_eval(node[3], df)
        if op == "and":
            return _as_bool(a, idx) & _as_bool(b, idx)
        if op == "or":
            return _as_bool(a, idx) | _as_bool(b, idx)
        if op == "||":
            sa, sb = _as_series(a, idx), _as_series(b, idx)
            return (sa.astype("string") + sb.astype("string"))
        if op in ("=", "!=", "<", "<=", ">", ">="):
            fn = {"=": operator.eq, "!=": operator.ne, "<": operator.lt, "<=": operator.le, ">": operator.gt, ">=": operator.ge}[op]
            return _with_nulls(fn(_as_series(a, idx), b), a, b, idx)
        fn = {"+": operator.add, "-": operator.sub, "*": operator.mul, "/": operator.truediv, "%": operator.mod}[op]
        return fn(a, b)
    if kind == "isnull":
        r = _isna(_pd_eval(node[1], df), idx)
        return (~r if node[2] else r).astype("boolean")
    if kind == "in":
        v = _as_series(_pd_eval(node[1], df), idx)
        vals = [_pd_eval(x, df) for x in node[2]]
        res = v.isin(vals).astype("boolean").mask(v.isna(), pd.NA)
        return ~res if node[3] else res
    if kind == "between":
        v = _pd_eval(node[1], df)
        lo, hi = _pd_eval(node[2], df), _pd_eval(node[3], df)
        res = _with_nulls(_as_series(v, idx) >= lo, v, lo, idx) & _with_nulls(_as_series(v, idx) <= hi, v, hi, idx)
        return ~res if node[4] else res
    if kind == "like":
        v = _as_series(_pd_eval(node[1], df), idx)
        res = v.astype("string").str.match(_like_regex(str(_pd_eval(node[2], df))), case=True).astype("boolean")
        return ~res if node[3] else res
    if kind == "case":
        out = _as_series(_pd_eval(node[2], df), idx).astype(object)
        for cond, val in reversed(node[1]):
            mask = _as_bool(_pd_eval(cond, df), idx).fillna(False).astype(bool)
            out = _as_series(_pd_eval(val, df), idx).astype(object).where(mask, out)
        return out.infer_objects()
    if kind == "cast":
        return _pd_cast(_as_series(_pd_eval(node[1], df), idx), node[2])
    if kind == "func":
        return _pd_func(node[1], [_pd_eval(a, df) for a in node[2]], idx)
    if kind == "star":
        raise PipelineExprError("'*' is only allowed in count(*)")
    raise PipelineExprError(f"cannot evaluate {kind}")


def _pd_cast(s, t):
    pd, np = _pd(), __import__("numpy")
    if t in ("int", "integer", "bigint", "smallint", "tinyint", "long"):
        return pd.Series(np.trunc(pd.to_numeric(s, errors="coerce")), index=s.index).astype("Int64")
    if t in ("double", "float", "real", "decimal", "numeric", "number"):
        return pd.to_numeric(s, errors="coerce").astype("float64")
    if t in ("string", "varchar", "char", "text", "nvarchar"):
        return s.astype("string")
    if t in ("boolean", "bool"):
        return s.map(lambda v: pd.NA if pd.isna(v) else (str(v).strip().lower() in ("true", "1", "t", "yes", "y"))).astype("boolean")
    if t == "date":
        return pd.to_datetime(s, errors="coerce").dt.normalize()
    if t in ("timestamp", "datetime"):
        return pd.to_datetime(s, errors="coerce")
    raise PipelineExprError(f"CAST to {t!r} is not supported")


def _pd_func(name, args, idx):
    pd = _pd()
    s = lambda i: _as_series(args[i], idx)                 # noqa: E731
    if name in ("lower", "upper", "trim", "length", "len"):
        st = s(0).astype("string").str
        return {"lower": st.lower, "upper": st.upper, "trim": st.strip, "length": st.len, "len": st.len}[name]()
    if name == "abs":
        return s(0).abs()
    if name == "round":
        return s(0).round(int(args[1]) if len(args) > 1 else 0)
    if name == "coalesce":
        out = s(0)
        for i in range(1, len(args)):
            out = out.where(out.notna(), s(i))
        return out
    if name == "nullif":
        return s(0).mask(s(0) == args[1])
    if name == "concat":
        out = s(0).astype("string")
        for i in range(1, len(args)):
            out = out + s(i).astype("string")
        return out
    if name in ("substr", "substring"):
        start = int(args[1]) - 1                          # SQL is 1-based
        st = s(0).astype("string").str
        return st.slice(start, start + int(args[2])) if len(args) > 2 else st.slice(start)
    if name == "replace":
        return s(0).astype("string").str.replace(str(args[1]), str(args[2]), regex=False)
    if name in ("year", "month", "day", "hour"):
        return getattr(pd.to_datetime(s(0), errors="coerce").dt, name).astype("Int64")
    if name in ("date", "to_date"):
        return pd.to_datetime(s(0), errors="coerce").dt.normalize()
    if name in ("current_date", "today"):
        return pd.Timestamp.now(tz="UTC").normalize().tz_localize(None)
    if name in ("current_timestamp", "now"):
        return pd.Timestamp.now(tz="UTC").tz_localize(None)
    if name in ("greatest", "least"):
        frame = pd.concat([s(i) for i in range(len(args))], axis=1)
        return frame.max(axis=1) if name == "greatest" else frame.min(axis=1)
    if name in RX_AGGREGATES:
        raise PipelineExprError(f"{name}() is an aggregate: use it in an aggregate step")
    raise PipelineExprError(f"unknown row function {name}()")


_PD_AGG = {"sum": "sum", "avg": "mean", "min": "min", "max": "max", "count": "count", "count_distinct": "nunique",
           "first": "first", "last": "last", "stddev": "std", "variance": "var", "median": "median"}
_FORMATS = {"csv": "csv", "txt": "csv", "tsv": "csv", "parquet": "parquet", "pq": "parquet", "json": "json", "jsonl": "jsonl",
            "ndjson": "jsonl", "xlsx": "excel", "xls": "excel", "excel": "excel"}


def _format_of(spec) -> str:
    fmt = spec.get("format")
    if not fmt:
        ext = str(spec.get("path", "")).rsplit("?", 1)[0].rsplit(".", 1)[-1].lower()
        fmt = _FORMATS.get(ext)
        if fmt is None:
            raise PipelineExprError(f"cannot tell the file format of {spec.get('path')!r}: set format")
    fmt = _FORMATS.get(str(fmt).lower(), str(fmt).lower())
    if fmt not in ("csv", "parquet", "json", "jsonl", "excel"):
        raise PipelineExprError(f"format must be csv, parquet, json, jsonl or excel, got {fmt!r}")
    return fmt


def _sql_engine(spec, run):
    """A SQLAlchemy engine/connection from resource_key (a Dagster resource), connection_env_var or connection_url."""
    key = spec.get("resource_key")
    if key:
        res = getattr(run.resources, key)
        for attr in ("get_engine", "get_sqlalchemy_engine", "create_engine"):
            if callable(getattr(res, attr, None)):
                return getattr(res, attr)()
        for attr in ("engine", "connection_url", "connection_string", "url"):
            v = getattr(res, attr, None)
            if v is not None:
                return v if not isinstance(v, str) else __import__("sqlalchemy").create_engine(v)
        raise PipelineExprError(f"resource {key!r} offers no SQLAlchemy engine (get_engine(), engine or a connection url)")
    url = os.environ.get(spec["connection_env_var"]) if spec.get("connection_env_var") else spec.get("connection_url")
    if not url:
        raise PipelineExprError("a database read/write needs resource_key, connection_env_var (set in the environment) or connection_url")
    import sqlalchemy
    return sqlalchemy.create_engine(url)


class _PandasEngine:
    name = "pandas"

    def is_frame(self, v):
        return isinstance(v, _pd().DataFrame)

    def to_pandas(self, f):
        return f

    def from_pandas(self, df):
        return df

    def count(self, f):
        return int(len(f))

    def columns(self, f):
        return [str(c) for c in f.columns]

    def read(self, spec, run):
        pd = _pd()
        if spec.get("query") or spec.get("table"):
            eng = _sql_engine(spec, run)
            query = spec.get("query") or f"SELECT * FROM {spec['table']}"
            import sqlalchemy
            return pd.read_sql(sqlalchemy.text(query), eng, params=spec.get("query_parameters") or None)
        fmt, path, opts = _format_of(spec), str(spec["path"]), dict(spec.get("options") or {})
        so = spec.get("storage_options") or None
        paths = [path]
        if any(c in path for c in "*?["):
            import fsspec
            fs, _ = fsspec.core.url_to_fs(path, **(so or {}))
            proto = path.split("://", 1)[0] + "://" if "://" in path else ""
            paths = sorted(proto + p if proto and not p.startswith(proto) else p for p in fs.glob(path.split("://", 1)[-1] if proto else path))
            if not paths:
                raise PipelineExprError(f"no files match {path!r}")
        frames = []
        for p in paths:
            if fmt == "csv":
                if str(p).lower().endswith(".tsv") and "sep" not in opts:
                    opts["sep"] = "\t"
                frames.append(pd.read_csv(p, storage_options=so, **opts))
            elif fmt == "parquet":
                frames.append(pd.read_parquet(p, storage_options=so, **opts))
            elif fmt in ("json", "jsonl"):
                frames.append(pd.read_json(p, lines=fmt == "jsonl", storage_options=so, **opts))
            else:
                frames.append(pd.read_excel(p, storage_options=so, **opts))
        return frames[0] if len(frames) == 1 else pd.concat(frames, ignore_index=True)

    def filter_rows(self, f, node):
        mask = _as_bool(_pd_eval(node, f), f.index).fillna(False).astype(bool)
        return f[mask].reset_index(drop=True)

    def derive(self, f, cols):
        f = f.copy()
        for name, node in cols.items():                   # in order: a later column may use an earlier one
            v = _pd_eval(node, f)
            f[name] = v if not hasattr(v, "index") else v.values
        return f

    def select(self, f, pairs, exclude, rename):
        if pairs is not None:
            f = f[[_pd_col(f, src).name for src, _ in pairs]].copy()
            f.columns = [dst for _, dst in pairs]
        if exclude:
            f = f.drop(columns=[_pd_col(f, c).name for c in exclude])
        if rename:
            f = f.rename(columns={_pd_col(f, k).name: v for k, v in rename.items()})
        return f

    def sort(self, f, keys):
        if not keys:
            return f
        cols = [_pd_col(f, c).name for c, _, _ in keys]
        if len({n for _, _, n in keys}) > 1:
            raise PipelineExprError("pandas sorts every key with the same NULLS FIRST/LAST; give one nulls setting")
        nulls = keys[0][2]
        return f.sort_values(cols, ascending=[a for _, a, _ in keys], na_position="first" if nulls else "last", kind="stable").reset_index(drop=True)

    def join(self, left, right, pairs, how, suffix):
        pd = _pd()
        if how == "cross":
            return left.merge(right, how="cross", suffixes=("", suffix))
        lk, rk = [_pd_col(left, a).name for a, _ in pairs], [_pd_col(right, b).name for _, b in pairs]
        if how in ("semi", "anti"):
            keys = right[rk].drop_duplicates()
            keys.columns = lk
            m = left.merge(keys, on=lk, how="left", indicator="__m")
            keep = m["__m"] == "both" if how == "semi" else m["__m"] == "left_only"
            return left[keep.values].reset_index(drop=True)
        if lk == rk:
            out = left.merge(right, on=lk, how="outer" if how == "full" else how, suffixes=("", suffix))
        else:
            out = left.merge(right, left_on=lk, right_on=rk, how="outer" if how == "full" else how, suffixes=("", suffix))
        return out.reset_index(drop=True) if isinstance(out, pd.DataFrame) else out

    def aggregate(self, f, group_by, aggs):
        pd = _pd()
        f = f.copy()
        spec = {}
        for i, (out, fn, arg) in enumerate(aggs):
            if arg is None:
                col = "__count_star"
                f[col] = 1
                spec[out] = (col, "size")
                continue
            if arg[0] == "col":
                col = _pd_col(f, arg[1]).name
            else:
                col = f"__agg_{i}"
                v = _pd_eval(arg, f)
                f[col] = v.values if hasattr(v, "values") else v
            spec[out] = (col, _PD_AGG[fn])
        if group_by:
            keys = [_pd_col(f, g).name for g in group_by]
            return f.groupby(keys, dropna=False, sort=True).agg(**spec).reset_index()
        return pd.DataFrame({out: [getattr(f[col], how)() if how != "size" else len(f)] for out, (col, how) in spec.items()})

    def union(self, frames, distinct):
        pd = _pd()
        out = pd.concat(frames, ignore_index=True)
        return out.drop_duplicates().reset_index(drop=True) if distinct else out

    def pivot(self, f, index, columns, values, agg):
        out = f.pivot_table(index=index or None, columns=columns, values=values, aggfunc=_PD_AGG[agg], dropna=False)
        out.columns = [str(c) for c in out.columns]
        return out.reset_index() if index else out.reset_index(drop=True)

    def distinct(self, f, cols):
        return f.drop_duplicates(subset=[_pd_col(f, c).name for c in cols] if cols else None).reset_index(drop=True)

    def limit(self, f, n):
        return f.head(n).reset_index(drop=True)

    def to_records(self, f, n):
        return _json.loads(f.head(n).to_json(orient="records", date_format="iso"))

    def write(self, f, spec, run):
        if spec.get("table"):
            mode = str(spec.get("mode", "overwrite")).lower()
            if_exists = {"overwrite": "replace", "append": "append", "error_if_exists": "fail", "error": "fail"}.get(mode)
            if if_exists is None:
                raise PipelineExprError("a table write mode is overwrite, append or error_if_exists")
            f.to_sql(spec["table"], _sql_engine(spec, run), schema=spec.get("schema"), if_exists=if_exists, index=False)
            return {"table": spec["table"], "rowsWritten": int(len(f))}
        import fsspec
        fmt, path, opts = _format_of(spec), str(spec["path"]), dict(spec.get("options") or {})
        so = spec.get("storage_options") or {}
        mode = str(spec.get("mode", "overwrite")).lower()
        fs, fpath = fsspec.core.url_to_fs(path, **so)
        exists = fs.exists(fpath)
        if exists and mode in ("error_if_exists", "error"):
            raise PipelineExprError(f"{path} already exists (mode: error_if_exists)")
        if exists and mode == "ignore":
            return {"path": path, "rowsWritten": 0, "skipped": True}
        if mode not in ("overwrite", "append", "error_if_exists", "error", "ignore"):
            raise PipelineExprError("a file write mode is overwrite, append, error_if_exists or ignore")
        parent = fpath.rsplit("/", 1)[0] if "/" in fpath.replace("\\", "/") else ""
        if parent:
            fs.makedirs(parent, exist_ok=True)
        append = exists and mode == "append"
        if fmt == "csv":
            with fs.open(fpath, "a" if append else "w", newline="") as fh:
                f.to_csv(fh, index=False, header=not append, **opts)
        elif fmt == "jsonl":
            with fs.open(fpath, "a" if append else "w") as fh:
                f.to_json(fh, orient="records", lines=True, date_format="iso", **opts)
        elif append:
            raise PipelineExprError(f"mode: append is supported for csv and jsonl files, not {fmt}")
        elif fmt == "parquet":
            with fs.open(fpath, "wb") as fh:
                f.to_parquet(fh, index=False, **opts)
        elif fmt == "json":
            with fs.open(fpath, "w") as fh:
                f.to_json(fh, orient="records", date_format="iso", **opts)
        else:
            with fs.open(fpath, "wb") as fh:
                f.to_excel(fh, index=False, **opts)
        return {"path": path, "rowsWritten": int(len(f))}


# ---- Dagster component ------------------------------------------------------------------------------------------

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


class PandasPipelineEngineComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run an ADF-style pipeline (parameters from run config, variables, steps with depends_on conditions, control flow
    and pandas data steps) as one Dagster asset. Each write step with an asset_key also materializes its own asset."""

    asset_name: str = Field(description="Dagster asset key of the pipeline asset (and the op name its run config is keyed by).")
    parameters: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Pipeline parameters: name -> {type: string|int|float|bool|array|object, default, description} (or name -> default). "
                    "They become the asset's run config; a parameter with no default is required at launch. Read them as @pipeline().parameters.<name>.",
    )
    variables: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Pipeline variables: name -> {type, default} (or name -> default). Changed by set_variable / append_variable; read as @variables('<name>').",
    )
    steps: List[Dict[str, Any]] = Field(
        description="The pipeline's steps, run in order. Each has name, op and the op's fields, plus optional depends_on "
                    "({step: [Succeeded|Failed|Completed|Skipped]}), retry and retry_interval_seconds. See the README for every op.",
    )
    outputs: Optional[Dict[str, Any]] = Field(
        default=None,
        description="name -> @expression evaluated after the last step (ADF's pipelineReturnValue); shown in the asset's metadata.",
    )
    output_dataset: Optional[str] = Field(
        default=None,
        description="Name of a dataset (a top-level data step's name or 'as:') to return as the pipeline asset's value, so downstream "
                    "DataFrame components can take it as their upstream asset. Unset: the asset returns None (its writes are the result).",
    )
    pipelines: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description="Child pipelines for execute_pipeline (ADF ExecutePipeline): name -> {parameters, variables, steps, outputs}, "
                    "each with its own step names, variables and scope. Their outputs are the caller's activity('x').output.pipelineReturnValue.",
    )
    global_parameters: Optional[Dict[str, Any]] = Field(
        default=None,
        description="ADF global parameters, read as @pipeline().globalParameters.<name> (by every pipeline, children included).",
    )
    group_name: str = Field(default="pipelines", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys the pipeline depends on (lineage and ordering only).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog (default: pandas).")
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries of the whole pipeline on failure (per-step retries are the step's own retry field).")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(default="fixed", description="Backoff strategy: 'fixed' (default), 'linear', or 'exponential'.")
    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Freshness policy: the asset is stale if not materialized within this many minutes.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule for the freshness policy, e.g. '0 9 * * 1-5'.")
    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool (slots configured at the deployment level).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        data = coerce_field_shapes(data, lists=("deps", "owners", "kinds"), tags=("asset_tags",))
        if isinstance(data, dict) and isinstance(data.get("steps"), list):
            data = {**data, "steps": _yaml_on_keys(data["steps"])}
        if isinstance(data, dict) and isinstance(data.get("pipelines"), dict):
            data = {**data, "pipelines": {k: ({**v, "steps": _yaml_on_keys(v["steps"])} if isinstance(v, dict) and isinstance(v.get("steps"), list) else v)
                                          for k, v in data["pipelines"].items()}}
        return data

    @model_validator(mode="after")
    def _validate(self):
        if not self.steps:
            raise ValueError("PandasPipelineEngineComponent: steps is empty")
        params, variables, steps, children = self._compile()
        for k, v in (self.outputs or {}).items():
            _check_px(v, f"outputs.{k}")
        if self.output_dataset and not any((st.get("as") or st["name"]) == self.output_dataset for st in steps if st["op"] in DATA_OPS):
            raise ValueError(f"PandasPipelineEngineComponent: output_dataset {self.output_dataset!r} is not a top-level data step's name or 'as:'")
        every = steps + [s for c in children.values() for s in c["steps"]]
        if self.asset_name in [st["asset_key"] for st in _collect(every, "asset_key") if st["op"] in ("write", "invoke_component")]:
            raise ValueError("PandasPipelineEngineComponent: a write step's asset_key must differ from asset_name")
        # execute_pipeline targets must exist, and the call graph must not loop
        calls = {"<main>": steps, **{k: c["steps"] for k, c in children.items()}}
        graph = {}
        for caller, sts in calls.items():
            graph[caller] = set()
            for st in _collect(sts, "pipeline"):
                if st["op"] != "execute_pipeline" or not isinstance(st["pipeline"], str) or st["pipeline"].startswith("@"):
                    continue
                target = _ci_key(children, st["pipeline"])
                if target not in children:
                    raise ValueError(f"PandasPipelineEngineComponent: step {st['name']!r} executes pipeline {st['pipeline']!r}, which is not under pipelines:")
                graph[caller].add(target)

        def visit(n, stack):
            for m in graph.get(n, ()):
                if m in stack:
                    raise ValueError(f"PandasPipelineEngineComponent: execute_pipeline cycle {' -> '.join([*stack, m])}")
                visit(m, [*stack, m])
        visit("<main>", ["<main>"])
        return self

    def _compile(self):
        variables = normalize_decls(self.variables, "variable")
        steps = normalize_steps(self.steps, {k: v["default"] for k, v in variables.items()})
        children = {}
        for name, spec in (self.pipelines or {}).items():
            if not isinstance(spec, dict) or not spec.get("steps"):
                raise ValueError(f"pipelines.{name}: a child pipeline needs steps")
            cvars = normalize_decls(spec.get("variables"), f"pipelines.{name} variable")
            for k, v in (spec.get("outputs") or {}).items():
                _check_px(v, f"pipelines.{name}.outputs.{k}")
            children[str(name)] = {"parameters": normalize_decls(spec.get("parameters"), f"pipelines.{name} parameter"), "variables": cvars,
                                   "steps": normalize_steps(spec["steps"], {k: v["default"] for k, v in cvars.items()}, path=f"pipelines.{name}.steps"),
                                   "outputs": spec.get("outputs") or {}}
        return normalize_decls(self.parameters, "parameter"), variables, steps, children

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Pipeline Engine (pandas)", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        params, variables, steps, children = self._compile()
        every = steps + [s for c in children.values() for s in c["steps"]]
        write_keys = list(dict.fromkeys(st["asset_key"] for st in _collect(every, "asset_key") if st["op"] in ("write", "invoke_component")))
        read_keys = list(dict.fromkeys(st["asset_key"] for st in _collect(every, "asset_key") if st["op"] in ("read", "lookup")))
        resource_keys = {st["resource_key"] for st in _collect(every, "resource_key")}
        resource_keys |= {v for st in _collect(every, "resources") if st["op"] == "invoke_component" for v in st["resources"].values()}
        deps = [dg.AssetKey.from_user_string(k) for k in list(dict.fromkeys([*(component.deps or []), *read_keys]))]

        retry_policy = None
        if component.retry_policy_max_retries is not None:
            backoff = (component.retry_policy_backoff or "fixed").lower()
            retry_policy = dg.RetryPolicy(max_retries=component.retry_policy_max_retries, delay=component.retry_policy_delay_seconds or 1,
                                          backoff=None if backoff == "fixed" else dg.Backoff[backoff.upper()])
        freshness = None
        if component.freshness_max_lag_minutes is not None:
            freshness = _freshness_policy_compat(component.freshness_max_lag_minutes, component.freshness_cron)

        main_out = "result"
        outs = {main_out: dg.AssetOut(
            key=dg.AssetKey.from_user_string(component.asset_name), description=component.description or f"Pipeline {component.asset_name} (pandas engine)",
            group_name=component.group_name, owners=component.owners or None, tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else {"pandas"}, freshness_policy=freshness, is_required=True,
        )}
        out_names = {}
        for i, k in enumerate(write_keys):
            out_names[k] = f"write_{i}"
            outs[out_names[k]] = dg.AssetOut(key=dg.AssetKey.from_user_string(k), description=f"Written by pipeline {component.asset_name}",
                                             group_name=component.group_name, owners=component.owners or None,
                                             kinds=set(component.kinds) if component.kinds else {"pandas"}, freshness_policy=freshness, is_required=False)

        config_schema = {name: _config_field(d) for name, d in params.items()}

        @dg.multi_asset(
            name=re.sub(r"\W", "_", component.asset_name),
            outs=outs, deps=deps, can_subset=False, config_schema=config_schema or None,
            required_resource_keys=resource_keys or None, retry_policy=retry_policy, pool=component.pool,
        )
        def _pipeline(context: dg.AssetExecutionContext):
            cfg = dict(context.op_execution_context.op_config or {})
            run_params = {name: coerce_param(cfg.get(name, d["default"]), d["type"]) for name, d in params.items()}
            run = Run(component.asset_name, run_params, {k: v["default"] for k, v in variables.items()}, _PandasEngine(),
                      context.log.info, context.run_id, resources=context.resources)
            run.pipelines, run.global_params = children, dict(component.global_parameters or {})
            top = Scope()
            error = None
            t0 = time.monotonic()
            try:
                run_steps(run, top, steps)
                outputs = {k: _resolve(v, run, top) for k, v in (component.outputs or {}).items()}
            except Exception as e:                          # noqa: BLE001 - reported with the step log below
                error, outputs = e, {}
            counts = {s: sum(1 for r in run.records if r["status"].split(" ")[0] == s) for s in ("Succeeded", "Failed", "Skipped")}
            metadata = {
                "engine": dg.MetadataValue.text("pandas"),
                "duration_ms": dg.MetadataValue.int(int((time.monotonic() - t0) * 1000)),
                "steps_succeeded": dg.MetadataValue.int(counts["Succeeded"]),
                "steps_failed": dg.MetadataValue.int(counts["Failed"]),
                "steps_skipped": dg.MetadataValue.int(counts["Skipped"]),
                "step_log": dg.MetadataValue.md(_steps_markdown(run.records)),
                "parameters": dg.MetadataValue.json(_json.loads(_json.dumps(run_params, default=str))),
                "variables": dg.MetadataValue.json(_json.loads(_json.dumps(run.vars, default=str))),
                "outputs": dg.MetadataValue.json(_json.loads(_json.dumps(outputs, default=str))),
                "writes": dg.MetadataValue.json(_json.loads(_json.dumps(run.writes[:200], default=str))),
                "datasets": dg.MetadataValue.json({k: run.engine.count(v) for k, v in top.datasets.items()}),
            }
            for key in write_keys:                          # every write target that was written materializes, even on failure
                done = [w for w in run.writes if w.get("asset_key") == key]
                if done:
                    yield dg.Output(None, output_name=out_names[key], metadata={
                        "rows_written": dg.MetadataValue.int(sum(int(w.get("rowsWritten") or 0) for w in done)),
                        "writes": dg.MetadataValue.int(len(done)),
                        "targets": dg.MetadataValue.json([w.get("path") or w.get("table") for w in done][:100]),
                    })
            if error is not None:
                raise dg.Failure(description=f"pipeline {component.asset_name} failed: {error}", metadata=metadata)
            value = top.dataset(component.output_dataset) if component.output_dataset else None
            if value is not None:
                metadata["dagster/row_count"] = dg.MetadataValue.int(run.engine.count(value))
            yield dg.Output(value, output_name=main_out, metadata=metadata)

        return dg.Definitions(assets=[_pipeline])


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
