"""DatabricksPipelineComponent: chain Databricks work (jobs, notebooks, Lakeflow Declarative Pipelines updates, SQL on a
SQL warehouse) in one Dagster asset, with control flow.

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
    """Text of a value as Data Factory writes it: True / False, 1.0 as 1, arrays and objects as compact JSON, null as nothing."""
    if isinstance(v, bool):
        return "True" if v else "False"
    if v is None:
        return ""
    if isinstance(v, dict) and "$content" in v and "$content-type" in v:
        try:
            return _b64.b64decode(v["$content"]).decode("utf-8")
        except ValueError:
            pass
    if isinstance(v, (dict, list)):
        return _json.dumps(v, default=str, ensure_ascii=False, separators=(",", ":"))
    if isinstance(v, float):
        return str(int(v)) if v.is_integer() and abs(v) < 1e15 else str(float(v)).upper().replace("NAN", "NaN")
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


_DT_INPUTS = ("%m/%d/%Y %H:%M:%S", "%m/%d/%Y %H:%M", "%m/%d/%Y", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%B %d, %Y", "%d %B %Y %H:%M", "%d %B %Y",
              "%d %b %Y", "%b %d, %Y")
_NET_TOKEN = re.compile(r"%.|y{1,5}|M{1,4}|d{1,4}|H{1,2}|h{1,2}|m{1,2}|s{1,2}|\.F{1,7}|F{1,7}|f{1,7}|t{1,2}|z{1,3}|g{1,2}|K|'[^']*'|\"[^\"]*\"|\\.|.", re.S)
# One letter on its own is a .NET standard format, not a part of the date: 'd' is 3/5/2026, 'dd' is 05.
_NET_STANDARD = {
    "d": "M/d/yyyy", "D": "dddd, MMMM d, yyyy", "f": "dddd, MMMM d, yyyy h:mm tt", "F": "dddd, MMMM d, yyyy h:mm:ss tt",
    "g": "M/d/yyyy h:mm tt", "G": "M/d/yyyy h:mm:ss tt", "M": "MMMM d", "m": "MMMM d", "o": "yyyy-MM-ddTHH:mm:ss.fffffffK",
    "O": "yyyy-MM-ddTHH:mm:ss.fffffffK", "R": "ddd, dd MMM yyyy HH:mm:ss 'GMT'", "r": "ddd, dd MMM yyyy HH:mm:ss 'GMT'",
    "s": "yyyy-MM-ddTHH:mm:ss", "t": "h:mm tt", "T": "h:mm:ss tt", "u": "yyyy-MM-dd HH:mm:ss'Z'",
    "U": "dddd, MMMM d, yyyy h:mm:ss tt", "Y": "MMMM yyyy", "y": "MMMM yyyy",
}
_MONTHS = ("January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December")
_WEEKDAYS = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")
_WINDOWS_ZONES = (                                     # Windows time zone name -> IANA name; '*' is ' Standard Time'
    'AUS Central*=Australia/Darwin;AUS Eastern*=Australia/Sydney;Afghanistan*=Asia/Kabul;Alaskan*=America/Anchorage;'
    'Alberta*=America/Edmonton;Aleutian*=America/Adak;Altai*=Asia/Barnaul;Arab*=Asia/Riyadh;Arabian*=Asia/Dubai;'
    'Arabic*=Asia/Baghdad;Argentina*=America/Buenos_Aires;Astrakhan*=Europe/Astrakhan;Atlantic*=America/Halifax;'
    'Aus Central W.*=Australia/Eucla;Azerbaijan*=Asia/Baku;Azores*=Atlantic/Azores;Bahia*=America/Bahia;'
    'Bangladesh*=Asia/Dhaka;Belarus*=Europe/Minsk;Bougainville*=Pacific/Bougainville;'
    'British Columbia*=America/Vancouver;Canada Central*=America/Regina;Cape Verde*=Atlantic/Cape_Verde;'
    'Caucasus*=Asia/Yerevan;Cen. Australia*=Australia/Adelaide;Central America*=America/Guatemala;'
    'Central Asia*=Asia/Bishkek;Central Brazilian*=America/Cuiaba;Central Europe*=Europe/Budapest;'
    'Central European*=Europe/Warsaw;Central Pacific*=Pacific/Guadalcanal;Central*=America/Chicago;'
    'Central* (Mexico)=America/Mexico_City;Chatham Islands*=Pacific/Chatham;China*=Asia/Shanghai;Cuba*=America/Havana;'
    'Dateline*=Etc/GMT+12;E. Africa*=Africa/Nairobi;E. Australia*=Australia/Brisbane;E. Europe*=Europe/Chisinau;'
    'E. South America*=America/Sao_Paulo;Easter Island*=Pacific/Easter;Eastern*=America/New_York;'
    'Eastern* (Mexico)=America/Cancun;Egypt*=Africa/Cairo;Ekaterinburg*=Asia/Yekaterinburg;FLE*=Europe/Kiev;'
    'Fiji*=Pacific/Fiji;GMT*=Europe/London;GTB*=Europe/Bucharest;Georgian*=Asia/Tbilisi;Greenland*=America/Godthab;'
    'Greenwich*=Atlantic/Reykjavik;Haiti*=America/Port-au-Prince;Hawaiian*=Pacific/Honolulu;India*=Asia/Calcutta;'
    'Iran*=Asia/Tehran;Israel*=Asia/Jerusalem;Jordan*=Asia/Amman;Kaliningrad*=Europe/Kaliningrad;Korea*=Asia/Seoul;'
    'Libya*=Africa/Tripoli;Line Islands*=Pacific/Kiritimati;Lord Howe*=Australia/Lord_Howe;Magadan*=Asia/Magadan;'
    'Magallanes*=America/Punta_Arenas;Manitoba*=America/Winnipeg;Marquesas*=Pacific/Marquesas;'
    'Mauritius*=Indian/Mauritius;Middle East*=Asia/Beirut;Montevideo*=America/Montevideo;Morocco*=Africa/Casablanca;'
    'Mountain*=America/Denver;Mountain* (Mexico)=America/Mazatlan;Myanmar*=Asia/Rangoon;'
    'N. Central Asia*=Asia/Novosibirsk;Namibia*=Africa/Windhoek;Nepal*=Asia/Katmandu;New Zealand*=Pacific/Auckland;'
    'Newfoundland*=America/St_Johns;Norfolk*=Pacific/Norfolk;North Asia East*=Asia/Irkutsk;'
    'North Asia*=Asia/Krasnoyarsk;North Korea*=Asia/Pyongyang;Omsk*=Asia/Omsk;Pacific SA*=America/Santiago;'
    'Pacific*=America/Los_Angeles;Pacific* (Mexico)=America/Tijuana;Pakistan*=Asia/Karachi;Paraguay*=America/Asuncion;'
    'Qyzylorda*=Asia/Qyzylorda;Romance*=Europe/Paris;Russia Time Zone 10=Asia/Srednekolymsk;'
    'Russia Time Zone 11=Asia/Kamchatka;Russia Time Zone 3=Europe/Samara;Russian*=Europe/Moscow;'
    'SA Eastern*=America/Cayenne;SA Pacific*=America/Bogota;SA Western*=America/La_Paz;SE Asia*=Asia/Bangkok;'
    'Saint Pierre*=America/Miquelon;Sakhalin*=Asia/Sakhalin;Samoa*=Pacific/Apia;Sao Tome*=Africa/Sao_Tome;'
    'Saratov*=Europe/Saratov;Singapore*=Asia/Singapore;South Africa*=Africa/Johannesburg;South Sudan*=Africa/Juba;'
    'Sri Lanka*=Asia/Colombo;Sudan*=Africa/Khartoum;Syria*=Asia/Damascus;Taipei*=Asia/Taipei;'
    'Tasmania*=Australia/Hobart;Tocantins*=America/Araguaina;Tokyo*=Asia/Tokyo;Tomsk*=Asia/Tomsk;'
    'Tonga*=Pacific/Tongatapu;Transbaikal*=Asia/Chita;Turkey*=Europe/Istanbul;Turks And Caicos*=America/Grand_Turk;'
    'US Eastern*=America/Indianapolis;US Mountain*=America/Phoenix;UTC=Etc/UTC;UTC+12=Etc/GMT-12;UTC+13=Etc/GMT-13;'
    'UTC-02=Etc/GMT+2;UTC-08=Etc/GMT+8;UTC-09=Etc/GMT+9;UTC-11=Etc/GMT+11;Ulaanbaatar*=Asia/Ulaanbaatar;'
    'Venezuela*=America/Caracas;Vladivostok*=Asia/Vladivostok;Volgograd*=Europe/Volgograd;'
    'W. Australia*=Australia/Perth;W. Central Africa*=Africa/Lagos;W. Europe*=Europe/Berlin;W. Mongolia*=Asia/Hovd;'
    'West Asia*=Asia/Tashkent;West Bank*=Asia/Hebron;West Pacific*=Pacific/Port_Moresby;Yakutsk*=Asia/Yakutsk;'
    'Yukon*=America/Whitehorse'
)


class _Moment:
    """A timestamp as Data Factory holds it: `d` (a datetime without a zone), the seventh digit of its second, and the zone
    text it writes back: 'Z', '+00:00' (the input had an offset, and was moved to UTC) or '' (the input had none)."""

    def __init__(self, d: datetime, digit: int = 0, zone: str = "Z"):
        self.d, self.digit, self.zone = d, digit, zone

    def at(self, d: datetime) -> "_Moment":
        return _Moment(d, self.digit, self.zone)

    def start(self, **parts) -> "_Moment":
        return _Moment(self.d.replace(minute=0, second=0, microsecond=0, **parts), 0, self.zone)


def _parse_dt(s) -> _Moment:
    if isinstance(s, _Moment):
        return s
    digit, zone = 0, "Z"
    if isinstance(s, datetime):
        d = s
    else:
        t = str(s).strip()
        fraction = re.search(r":\d\d\.(\d+)", t)
        if fraction:
            digits = (fraction[1] + "0000000")[:7]
            digit = int(digits[6])
            t = t[:fraction.start(1)] + digits[:6] + t[fraction.end(1):]
        if t[-1:] in ("Z", "z"):
            t = t[:-1] + "+00:00"
        else:
            zone = "+00:00" if re.search(r":\d\d(\.\d+)?\s*[+-]\d\d:?\d\d$", t) else ""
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
    if d.tzinfo:
        d = d.astimezone(timezone.utc).replace(tzinfo=None)
    return _Moment(d, digit, zone)


def _net_format(v, fmt: Optional[str]) -> str:
    """.NET date formats, as formatDateTime uses them: the custom ones (yyyy, MM, dd, HH, mm, ss, fff, tt, K, %d ...) and the
    one-letter standard ones (d, D, g, s, u ...); the default is 'o', ISO 8601 with seven digits."""
    m = _parse_dt(v)
    d, fmt = m.d, fmt or "o"
    if len(fmt) == 1:
        if fmt not in _NET_STANDARD:
            raise PipelineExprError(f"{fmt!r} on its own is not a date format; write '%{fmt}' for that part of the date alone")
        fmt = _NET_STANDARD[fmt]
    fraction = f"{d.microsecond:06d}{m.digit}"
    out = []
    for found in _NET_TOKEN.finditer(fmt):
        t = found.group(0)
        if t[0] == "%" and len(t) == 2:
            t = t[1]
        c = t[0]
        if c in "'\"" and len(t) > 1:
            out.append(t[1:-1])
        elif c == "\\" and len(t) == 2:
            out.append(t[1])
        elif c == "y":
            out.append(str(d.year % 100) if len(t) == 1 else f"{d.year % 100:02d}" if len(t) == 2 else str(d.year).zfill(len(t)))
        elif c == "M":
            out.append({1: str(d.month), 2: f"{d.month:02d}", 3: _MONTHS[d.month - 1][:3], 4: _MONTHS[d.month - 1]}[len(t)])
        elif c == "d":
            out.append({1: str(d.day), 2: f"{d.day:02d}", 3: _WEEKDAYS[d.weekday()][:3], 4: _WEEKDAYS[d.weekday()]}[len(t)])
        elif c in "Hh":
            h = d.hour if c == "H" else (d.hour % 12 or 12)
            out.append(f"{h:02d}" if len(t) == 2 else str(h))
        elif c == "m":
            out.append(f"{d.minute:02d}" if len(t) == 2 else str(d.minute))
        elif c == "s":
            out.append(f"{d.second:02d}" if len(t) == 2 else str(d.second))
        elif c == "f":
            out.append(fraction[:len(t)])
        elif c == "F" or t.startswith(".F"):              # like f, without the zeros at the end; the point goes with them
            shown = fraction[:len(t.lstrip("."))].rstrip("0")
            out.append(("." if c == "." and shown else "") + shown)
        elif c == "t":
            out.append(("AM" if d.hour < 12 else "PM")[:len(t)])
        elif c == "z":
            out.append({1: "+0", 2: "+00", 3: "+00:00"}[len(t)])
        elif c == "g":
            out.append("AD")
        elif c == "K":
            out.append(m.zone)
        else:
            out.append(t)
    return "".join(out)


def _shift_dt(v, delta: timedelta, fmt=None) -> str:
    m = _parse_dt(v)
    return _net_format(m.at(m.d + delta), fmt)


def _add_months(d: datetime, n: int) -> datetime:
    import calendar
    m0 = d.month - 1 + n
    y, m = d.year + m0 // 12, m0 % 12 + 1
    return d.replace(year=y, month=m, day=min(d.day, calendar.monthrange(y, m)[1]))


def _shift_unit(v, n, unit) -> _Moment:
    m, u = _parse_dt(v), str(unit).lower().rstrip("s")
    if u in ("second", "minute", "hour", "day", "week"):
        return m.at(m.d + timedelta(**{u + "s": n}))
    if u in ("month", "year"):
        return m.at(_add_months(m.d, int(n) * (12 if u == "year" else 1)))
    raise PipelineExprError(f"time unit {unit!r} is not supported")


def _ticks(v) -> int:
    m = _parse_dt(v)
    delta = m.d - datetime(1, 1, 1)
    return (delta.days * 86400 + delta.seconds) * 10_000_000 + delta.microseconds * 10 + m.digit


def _zone(name):
    """A Windows time zone name ('Eastern Standard Time') or an IANA one ('America/New_York')."""
    from zoneinfo import ZoneInfo
    known = dict(pair.split("=", 1) for pair in _WINDOWS_ZONES.replace("*", " Standard Time").split(";"))
    try:
        return ZoneInfo({k.lower(): z for k, z in known.items()}.get(str(name).lower(), str(name)))
    except Exception:                                     # noqa: BLE001 - zoneinfo raises several kinds for a bad name
        raise PipelineExprError(f"{name!r} is not a time zone") from None


def _from_utc(v, zone, fmt=None) -> str:
    m, z = _parse_dt(v), _zone(zone)
    there = m.d.replace(tzinfo=timezone.utc).astimezone(z).replace(tzinfo=None)
    return _net_format(_Moment(there, m.digit, "Z" if str(z) in ("UTC", "Etc/UTC") else ""), fmt)


def _to_utc(v, zone, fmt=None) -> str:
    m, z = _parse_dt(v), _zone(zone)
    if m.zone and str(z) not in ("UTC", "Etc/UTC"):
        raise PipelineExprError(f"{v!r} says its own time zone, so it can't be read as a time in {zone!r}")
    here = [m.d.replace(tzinfo=z, fold=fold).astimezone(timezone.utc).replace(tzinfo=None) for fold in (0, 1)]
    if here[0] != here[1]:
        raise PipelineExprError(f"{v!r} happens twice or not at all in {zone!r}, on the day its clocks change")
    return _net_format(_Moment(here[0], m.digit), fmt)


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


def _px_numbers(name, *values):
    import numbers
    for v in values:
        if isinstance(v, bool) or not isinstance(v, numbers.Number):
            raise PipelineExprError(f"{name}() works on numbers, not on {v!r}; use int() or float() first")


def _px_math(name, a, b):
    import numbers
    _px_numbers(name, a, b)
    if name == "add":
        return a + b
    if name == "sub":
        return a - b
    if name == "mul":
        return a * b
    if isinstance(a, numbers.Integral) and isinstance(b, numbers.Integral):   # cut off towards zero: div(-7, 2) is -3
        whole = abs(a) // abs(b) * (1 if (a < 0) == (b < 0) else -1)
        return whole if name == "div" else a - b * whole
    if name == "div":
        return a / b
    import math
    return math.fmod(a, b)


def _px_int(v):
    if isinstance(v, str):
        try:
            return int(v)
        except ValueError:
            v = float(v)
    if v != int(v):
        raise PipelineExprError(f"int() can't make a whole number of {v!r}")
    return int(v)


def _px_bool(v):
    if isinstance(v, str) and v.strip().lower() in ("true", "false"):
        return v.strip().lower() == "true"
    if v is None or isinstance(v, str):
        raise PipelineExprError(f"bool() can't read {v!r}; text must be 'true' or 'false'")
    return bool(v)


def _px_order(v):
    """What greater() and less() compare: text goes by letter first, then accent, then lower case before upper case."""
    if not isinstance(v, str):
        return v
    import unicodedata
    plain = unicodedata.normalize("NFKD", v).lower()
    return ("".join(c for c in plain if not unicodedata.combining(c)), plain, v.swapcase())


def _px_case(s, upper: bool) -> str:
    """Letter by letter, as .NET does: a letter with no one-letter counterpart stays ('\u00df')."""
    made = ((c, c.upper() if upper else c.lower()) for c in str(s))
    return "".join(new if len(new) == 1 and c not in "\u0131\u0130" else c for c, new in made)


def _px_substring(s, start, n=None) -> str:
    s = str(s)
    end = len(s) if n is None else start + n
    if start < 0 or start >= len(s) or end < start or end > len(s):
        raise PipelineExprError(f"substring() from {start} to {end} is outside a text of {len(s)} characters")
    return s[start:end]


def _px_binary(data, kind: str = "application/octet-stream") -> dict:
    return {"$content-type": kind, "$content": _b64.b64encode(data if isinstance(data, bytes) else str(data).encode()).decode()}


_XML_TYPE = "application/xml;charset=utf-8"


def _px_xml(v) -> dict:
    import xml.etree.ElementTree as ET
    if isinstance(v, dict) and "$content" not in v:       # json -> xml: {"r": {"@id": 1, "n": [1, 2]}}
        if len(v) != 1:
            raise PipelineExprError("xml() needs an object with exactly one property, the root element")

        def build(name, value):
            el = ET.Element(name)
            for k, x in (value.items() if isinstance(value, dict) else [("#text", value)]):
                if k.startswith("@"):
                    el.set(k[1:], _px_string(x))
                elif k == "#text":
                    el.text = _px_string(x) or None
                else:
                    el.extend(build(k, one) for one in (x if isinstance(x, list) else [x]))
            return el
        (root, value), = v.items()
        return _px_binary(ET.tostring(build(root, value), encoding="unicode"), _XML_TYPE)
    text = _px_string(v)
    ET.fromstring(text)                                   # raises when it isn't XML
    return _px_binary(text, _XML_TYPE)


def _px_json(v):
    if isinstance(v, dict) and str(v.get("$content-type", "")).startswith("application/xml"):
        import xml.etree.ElementTree as ET

        def read(el):
            out: dict = {"@" + k: x for k, x in el.attrib.items()}
            for child in el:
                value = read(child)
                if child.tag in out:
                    out[child.tag] = (out[child.tag] if isinstance(out[child.tag], list) else [out[child.tag]]) + [value]
                else:
                    out[child.tag] = value
            text = (el.text or "").strip()
            if not out:
                return text or None
            return {**out, "#text": text} if text else out
        root = ET.fromstring(_px_string(v))
        return {root.tag: read(root)}
    return _json.loads(v) if isinstance(v, str) else v


def _px_xpath(v, path):
    try:
        from lxml import etree
    except ImportError:
        raise PipelineExprError("xpath() needs the lxml package (pip install lxml)") from None
    if not isinstance(v, dict):
        raise PipelineExprError("xpath() reads the result of xml(), e.g. xpath(xml(...), '/a/b')")
    found = etree.fromstring(_px_string(v).encode(), etree.XMLParser(resolve_entities=False, no_network=True)).getroottree().xpath(path)
    if not isinstance(found, list):
        return str(found) if isinstance(found, str) else found
    return [str(x) if isinstance(x, str) else _px_binary(etree.tostring(x, with_tail=False, encoding="unicode"), _XML_TYPE) for x in found]


# ADF function names (lower-cased) -> implementation. pipeline(), activity(), variables(), item() and env() are
# handled by the evaluator because they read run state.
_PX_FUNCS = {
    "equals": lambda a, b: a == b, "not": lambda a: not _truthy(a), "and": lambda *a: all(_truthy(x) for x in a),
    "or": lambda *a: any(_truthy(x) for x in a), "greater": lambda a, b: _px_order(a) > _px_order(b), "greaterorequals": lambda a, b: _px_order(a) >= _px_order(b),
    "less": lambda a, b: _px_order(a) < _px_order(b), "lessorequals": lambda a, b: _px_order(a) <= _px_order(b),
    **{n: (lambda a, b, n=n: _px_math(n, a, b)) for n in ("add", "sub", "mul", "div", "mod")},
    "concat": lambda *a: "".join(_px_string(x) for x in a),   # always text; union() joins arrays
    "string": _px_string, "int": _px_int, "float": float, "bool": _px_bool,
    "json": _px_json, "xml": _px_xml, "xpath": _px_xpath,
    "length": len, "empty": lambda c: c is None or len(c) == 0, "first": lambda c: c[0] if len(c) else None,
    "last": lambda c: c[-1] if len(c) else None, "contains": lambda c, v: (str(v) in c) if isinstance(c, str) else (_ci_key(c, v) in c) if isinstance(c, dict) else (v in c),
    "startswith": lambda s, p: str(s).lower().startswith(str(p).lower()), "endswith": lambda s, p: str(s).lower().endswith(str(p).lower()),
    "tolower": lambda s: _px_case(s, False), "toupper": lambda s: _px_case(s, True), "trim": lambda s: str(s).strip(),
    "substring": _px_substring,
    "replace": lambda s, a, b: str(s).replace(a, b), "split": lambda s, sep: str(s).split(sep) if sep else [str(s)],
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
    "startofday": lambda v, fmt=None: _net_format(_parse_dt(v).start(hour=0), fmt),
    "addtotime": lambda v, n, unit, fmt=None: _net_format(_shift_unit(v, n, unit), fmt),
    "subtractfromtime": lambda v, n, unit, fmt=None: _net_format(_shift_unit(v, -n, unit), fmt),
    "getfuturetime": lambda n, unit, fmt=None: _net_format(_shift_unit(datetime.now(timezone.utc), n, unit), fmt),
    "getpasttime": lambda n, unit, fmt=None: _net_format(_shift_unit(datetime.now(timezone.utc), -n, unit), fmt),
    "startofhour": lambda v, fmt=None: _net_format(_parse_dt(v).start(), fmt),
    "startofmonth": lambda v, fmt=None: _net_format(_parse_dt(v).start(day=1, hour=0), fmt),
    "dayofyear": lambda v: _parse_dt(v).d.timetuple().tm_yday, "ticks": _ticks,
    "rand": lambda lo, hi: __import__("random").randrange(int(lo), int(hi)),
    "datauri": lambda s: "data:text/plain;charset=utf-8;base64," + _b64.b64encode(str(s).encode()).decode(),
    "datauritostring": lambda s: _b64.b64decode(str(s).split(",", 1)[1]).decode(),
    "dayofmonth": lambda v: _parse_dt(v).d.day, "dayofweek": lambda v: (_parse_dt(v).d.weekday() + 1) % 7,
    "guid": lambda fmt="D": uuid.uuid4().hex if str(fmt).upper() == "N" else str(uuid.uuid4()),
    "base64": lambda s: _b64.b64encode(str(s).encode()).decode(), "base64tostring": lambda s: _b64.b64decode(s).decode(),
    **dict.fromkeys(("uricomponent", "encodeuricomponent"), lambda s: urllib.parse.quote(str(s), safe="")),
    **dict.fromkeys(("uricomponenttostring", "decodeuricomponent"), lambda s: urllib.parse.unquote(str(s))),
    "decodebase64": lambda s: _b64.b64decode(s).decode(), "decodedatauri": lambda s: _b64.b64decode(str(s).split(",", 1)[1]).decode(),
    "binary": _px_binary, "base64tobinary": lambda s: _px_binary(_b64.b64decode(s)),
    "datauritobinary": lambda s: _px_binary(_b64.b64decode(str(s).split(",", 1)[1]), str(s)[5:].split(";", 1)[0]),
    "uricomponenttobinary": lambda s: _px_binary(urllib.parse.unquote(str(s))),
    "convertfromutc": _from_utc, "converttoutc": _to_utc, "converttimezone": lambda v, a, b, fmt=None: _from_utc(v if _parse_dt(v).zone else _to_utc(v, a), b, fmt),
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
            raise ValueError(f"{where}: step names must be unique across the whole pipeline")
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
    value = _resolve(st["expression"], run, scope)
    key = _px_string(value)
    same = (lambda text: text.lower() == key.lower()) if isinstance(value, bool) else key.__eq__   # a case for true may be written 'true'
    case = next((c for c in st["cases"] if same(c["value"])), None)
    steps, label = (case["steps"], case["value"]) if case else (st.get("default") or [], "default")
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
    with contextlib.ExitStack() as door, contextlib.ExitStack() as stack:
        with _CONNECTION_DOOR.opening():
            got = resource.get_connection()
            conn = got.__enter__() if hasattr(got, "__enter__") else got
        if hasattr(got, "__exit__"):
            stack.callback(got.__exit__, None, None, None)
        elif hasattr(got, "close"):
            stack.callback(got.close)
        stack.callback(lambda: door.enter_context(_CONNECTION_DOOR.closing(conn)))  # runs first, then the close
        if hasattr(conn, "exec_driver_sql"):
            conn.exec_driver_sql(sql)
        elif hasattr(conn, "cursor") and not hasattr(conn, "register"):
            conn.cursor().execute(sql)
        else:
            conn.execute(sql)
        if hasattr(conn, "commit") and not hasattr(conn, "register"):
            conn.commit()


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


# BEGIN duckdb open and close (inlined per component; keep copies identical, see tests/test_sql_connections.py)
import contextlib  # noqa: E402,F811
import threading  # noqa: E402,F811


class _ConnectionDoor:
    """Closing the last connection to a DuckDB file shuts that database down, and DuckDB 1.5 can't open the file again in
    another thread until that is done ("Unique file handle conflict"). So a DuckDB connection closes only while none is
    being opened, and none opens meanwhile. Queries, and opening connections, still run side by side."""

    def __init__(self):
        self._changed, self._opening = threading.Condition(), 0

    @contextlib.contextmanager
    def opening(self):
        with self._changed:
            self._opening += 1
        try:
            yield
        finally:
            with self._changed:
                self._opening -= 1
                self._changed.notify_all()

    @contextlib.contextmanager
    def closing(self, connection):
        if "duckdb" not in type(connection).__module__:
            yield
            return
        with self._changed:
            self._changed.wait_for(lambda: not self._opening)
            yield


_CONNECTION_DOOR = _ConnectionDoor()
# END duckdb open and close


@contextlib.contextmanager
def _acquire_connection(resource, resource_key: str):
    if hasattr(resource, "get_connection"):
        with contextlib.ExitStack() as door, contextlib.ExitStack() as stack:
            with _CONNECTION_DOOR.opening():
                gc = resource.get_connection()
                conn = stack.enter_context(gc) if hasattr(gc, "__enter__") else gc
            stack.callback(lambda: door.enter_context(_CONNECTION_DOOR.closing(conn)))  # runs first, then the close
            with _CONNECTION_DOOR.closing(conn):
                pass  # wait for the other opens: the thread that opened the file may still be adding DuckDB's DataFrame functions
            yield conn
        return
    if hasattr(resource, "get_engine"):
        eng = resource.get_engine()
        with eng if hasattr(eng, "__enter__") else contextlib.nullcontext(eng) as conn:
            yield conn
        return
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


# BEGIN step previews (engine-neutral; keep identical in every *_pipeline component that carries it)

_PREVIEW_STEPS, _PREVIEW_COLUMNS, _PREVIEW_CELL = 60, 12, 60          # limits, so the metadata stays readable


class StepPreviews:
    """What each step did to the data: rows and columns after its source and after every operation, and sample rows."""

    def __init__(self, engine, rows: int, log=None):
        self.engine, self.rows, self.log = engine, rows, log
        self.stages: Dict[str, List[tuple]] = {}
        self.taken: Dict[str, tuple] = {}

    def _shape(self, frame) -> tuple:
        try:
            return self.engine.count(frame), self.engine.columns(frame)
        except Exception:                                   # noqa: BLE001 - a preview never fails the run
            return None, []

    def stage(self, step: str, label: str, frame, first: bool = False) -> None:
        if first:                                           # a step in a loop runs again: show its last time
            self.stages[step] = []
        self.stages.setdefault(step, []).append((label, *self._shape(frame)))

    def record(self, run, scope, st, stages: List[tuple], frame) -> None:
        """For an engine whose dataset is a query: preview it when the step runs, because a later step can change the
        tables it reads. Only for a dataset the pipeline's top level keeps."""
        while scope.parent is not None and scope.datasets is scope.parent.datasets:
            scope = scope.parent
        if run.depth or scope.parent is not None:
            return
        step = st.get("as") or st["name"]
        for i, (label, f) in enumerate(stages):
            self.stage(step, label, f, first=i == 0)
        self.taken[step] = (frame, self.entry(step, frame))

    def entry(self, step: str, frame) -> dict:
        if step in self.taken and self.taken[step][0] is frame:
            return self.taken[step][1]
        try:
            sample = self.engine.to_records(frame, self.rows) if self.rows else []
        except Exception as e:                              # noqa: BLE001 - a preview never fails the run
            sample = [{"preview": f"not available: {e}"}]
        stages = self.stages.get(step, [])
        rows, columns = stages[-1][1:] if stages and stages[-1][1] is not None else self._shape(frame)
        e = {"step": step, "rows": rows, "columns": columns, "stages": stages, "sample": sample}
        if self.log:
            before = f", from {stages[0][1]}" if len(stages) > 1 else ""
            self.log(f"{step}: {rows} rows{before}, {len(columns)} columns")
        return e


def _md_cell(v) -> str:
    text = "" if v is None else str(v)
    text = text.replace("|", "\\|").replace("\r", " ").replace("\n", " ")
    return text if len(text) <= _PREVIEW_CELL else text[:_PREVIEW_CELL - 3] + "..."


def _md_table(header: list, rows: list) -> List[str]:
    return ["| " + " | ".join(_md_cell(h) for h in header) + " |", "|" + "---|" * len(header),
            *["| " + " | ".join(_md_cell(v) for v in r) + " |" for r in rows]]


def step_previews_markdown(entries: List[dict]) -> str:
    out: List[str] = []
    for e in entries[:_PREVIEW_STEPS]:
        if "note" in e:                                     # a result that isn't a table, such as a trained model
            out += [f"**{e['step']}**: {e['note']}", ""]
            continue
        out += [f"**{e['step']}**: {'unknown' if e['rows'] is None else e['rows']} rows, {len(e['columns'])} columns", ""]
        if len(e["stages"]) > 1:
            rows, before = [], None
            for label, count, columns in e["stages"]:
                if before is None:
                    change = ""
                else:
                    added, gone = [c for c in columns if c not in before], [c for c in before if c not in columns]
                    change = "; ".join(x for x in ("added " + ", ".join(added) if added else "", "removed " + ", ".join(gone) if gone else "") if x)
                rows.append([label, "unknown" if count is None else count, change])
                before = columns
            out += [*_md_table(["operation", "rows", "columns changed"], rows), ""]
        if e["sample"]:
            shown = list(e["sample"][0])[:_PREVIEW_COLUMNS]
            out += _md_table(shown, [[r.get(c) for c in shown] for r in e["sample"]])
            if len(e["sample"][0]) > len(shown):
                out.append(f"\n{len(e['sample'][0]) - len(shown)} more columns")
            out.append("")
    if len(entries) > _PREVIEW_STEPS:
        out.append(f"{len(entries) - _PREVIEW_STEPS} more steps")
    return "\n".join(out)


# END step previews


# BEGIN op per step (one op or one asset per step; engine-neutral; keep identical in every *_pipeline component that carries it)

def _texts(v):
    """Every string in a step's settings, nested ones too."""
    if isinstance(v, str):
        yield v
    elif isinstance(v, dict):
        for x in v.values():
            yield from _texts(x)
    elif isinstance(v, (list, tuple)):
        for x in v:
            yield from _texts(x)


def _nested(steps) -> list:
    return _collect(steps, "op")


_OUTSIDE_READS = ("lookup", "get_metadata")
_NO_OUTSIDE = ("data", "check", "set_variable", "append_variable", "filter", "fail", "foreach", "if", "switch", "until")


def _touches_outside(st, lazy: bool = False) -> str:
    """'write', 'read' or '': what a step does to files, tables and services outside the pipeline. The step's order among
    the others that do is kept. `lazy`: datasets are queries, so every data step reads its tables again."""
    kinds = set()
    for s in _nested([st]):
        if s["op"] == "data":
            if lazy or str((s.get("source") or {}).get("kind", "upstream")) not in ("ref", "inline", "upstream", "upstream_asset"):
                kinds.add("read")
        elif s["op"] in _OUTSIDE_READS:
            kinds.add("write" if s["op"] != "get_metadata" and not (s.get("input") or s.get("source")) else "read")
        elif s["op"] not in _NO_OUTSIDE:
            kinds.add("write")
    return "write" if "write" in kinds else "read" if "read" in kinds else ""


def step_links(steps: list, lazy: bool = False) -> List[Dict[int, bool]]:
    """For every step, the earlier steps it needs: {index: needs its data too}. A step needs one that it names anywhere (a
    ref, a join, SQL, activity('x')), one in its depends_on, the ones that set a variable it can read, and, when it
    touches something outside the pipeline, the ones that did so before it."""
    names, setters, readers, last_write = [], [], [], None
    links: List[Dict[int, bool]] = []
    for i, st in enumerate(steps):
        need: Dict[int, bool] = {}
        texts = [t for k, v in st.items() if k not in ("name", "id", "as", "op", "depends_on") and not str(k).startswith("_") for t in _texts(v)]
        dynamic = any(isinstance(s.get(f), str) and s[f].startswith("@") for s in _nested([st]) for f in ("input", "ref"))
        for j, words in enumerate(names):
            if dynamic or any(w.search(t) for w in words for t in texts):
                need[j] = True
        by_name = {steps[j]["name"].lower(): j for j in range(i)}
        for dep, _ in st["_deps"]:
            need.setdefault(by_name[dep.lower()], False)
        ops = {s["op"] for s in _nested([st])}
        sets = bool(ops & {"set_variable", "append_variable"})
        if sets or any(s.get("pass_context") for s in _nested([st])) or any("variables(" in t.replace(" ", "").lower() for t in texts):
            for j in setters:
                need.setdefault(j, False)
        if sets:
            setters.append(i)
        outside = _touches_outside(st, lazy)
        if outside:
            for j in ([last_write] if last_write is not None else []) + (readers if outside == "write" else []):
                need.setdefault(j, False)
            if outside == "write":
                last_write, readers = i, []
            else:
                readers.append(i)
        made = {str(s.get("as") or s["name"]) for s in _nested([st])} | {str(s["name"]) for s in _nested([st])}
        names.append([re.compile(r"(?<!\w)" + re.escape(n) + r"(?!\w)", re.IGNORECASE) for n in sorted(made)])
        links.append(need)
    return links


def step_resource_keys(steps: list, sinks: list = ()) -> set:
    """The Dagster resources a step list uses."""
    keys = {st["resource_key"] for st in _collect(steps, "resource_key")}
    keys |= {v for st in _collect(steps, "resources") if st["op"] == "invoke_component" for v in st["resources"].values()}
    keys |= {s["resource_key"] for s in sinks if s.get("resource_key")}
    keys |= {st["sink"]["resource_key"] for st in _collect(steps, "sink") if st["op"] == "copy" and st["sink"].get("resource_key")}
    return keys | {st["source"]["resource_key"] for st in _collect(steps, "source")
                   if isinstance(st["source"], dict) and st["source"].get("resource_key")}


def check_steps_apart(component: str, steps: list, execution: str) -> None:
    for st in steps:
        for dep, conds in st["_deps"]:
            if "Succeeded" not in conds:
                raise ValueError(
                    f"{component}: step {st['name']!r} runs when {dep!r} is {' or '.join(conds)}. With step_execution: {execution} a "
                    "failed step stops the steps after it, so such a step can't run. Use step_execution: single_op, or put both "
                    "steps inside one `if` or `foreach` step.")


class ReplayedDatasets:
    """For an engine whose dataset is a session's DataFrame, which can't leave its process: a step hands on what the dataset
    was made from (its source and operations, with their values filled in), and the next step builds the same DataFrame
    from it. Rows only travel when a step made them in Python. The engine gives _source, _apply and from_pandas."""
    hands_on = False                                        # set when steps run apart (step_execution)

    def remember(self, frame, recipe: dict):
        if self.hands_on:
            self.__dict__.setdefault("_recipes", {})[id(frame)] = (frame, recipe)
        return frame

    def remember_step(self, frame, st, source: dict, operations: list, datasets: dict):
        if not self.hands_on:
            return frame
        texts = list(_texts([source, operations]))
        named = {k: v for k, v in datasets.items() if any(re.search(r"(?<!\w)" + re.escape(k) + r"(?!\w)", t, re.IGNORECASE) for t in texts)}
        return self.remember(frame, {"step": st["name"], "source": source, "operations": operations,
                                     "datasets": {k: self.pack(v) for k, v in named.items()}})

    def pack(self, frame):
        kept = self.__dict__.get("_recipes", {}).get(id(frame))
        if kept is None:
            raise PipelineExprError("a step returned this engine's own DataFrame, which can't go to the next op: return a pandas or "
                                    "polars DataFrame, or write a table and read it with a data step, or use step_execution: single_op")
        return kept[1]

    def unpack(self, recipe: dict):
        built = self.__dict__.setdefault("_built", {})
        if id(recipe) not in built:
            if "frame" in recipe:
                frame = self.from_pandas(recipe["frame"])
            else:
                datasets = {k: self.unpack(r) for k, r in recipe["datasets"].items()}
                frame = self._source(recipe["step"], recipe["source"], datasets)
                for op in recipe["operations"]:
                    frame = self._apply(frame, op, datasets)
            built[id(recipe)] = (recipe, self.remember(frame, recipe))
        return built[id(recipe)][1]


def _plain_json(value):
    """A step's state as JSON, for its materialization."""
    return json.loads(json.dumps(value, default=lambda v: v.item() if hasattr(v, "item") else str(v)))


def pipeline_by_step(plan: dict, execution: str = "op_per_step") -> list:
    """The pipeline with every top-level step on its own, and a last part that makes the pipeline's asset.
    op_per_step: one graph-backed asset with an op per step. A step hands on its state (status, output, variables, log) and
    its datasets, each through the IO manager, so a failed run can be re-executed from the step that failed.
    asset_per_step: an asset per step, named <asset>_steps/<step> (a write step with an asset_key is that asset). The IO manager
    stores the step's data, and its materialization the state, so one step can be materialized from what the others stored.
    An engine with pack / unpack hands on a dataset in its own form (a query, not its rows); one with close() is closed at the
    end of each step. `plan` has the component's own parts:
      start(context, upstreams) -> (engine, run); write_sinks(context, engine, run, top)
      finish(context, engine, run, outputs, primary, previews, counts, ms) -> (value, metadata)
    and optionally lazy (datasets are queries), returns_data (False: finish takes no dataset), prepare(context, step),
    write_metadata(writes, engine), carried (engine lists / dicts that every op adds to), resource_keys (every op needs
    them), retry_policy (for steps without retry:), check_specs + check_results, automation_condition, frame_type (the
    DataFrame class of a data step, for IO managers that store tables)."""
    as_assets = execution == "asset_per_step"
    if as_assets and plan["backfill_policy"] is not None and plan["backfill_policy"].max_partitions_per_run != 1:
        raise ValueError(f"{plan['asset_name']}: step_execution: asset_per_step stores every step's data per partition, so a run takes one "
                         "partition: leave out backfill_policy: single_run (or set backfill_policy_max_partitions_per_run: 1)")
    steps, children, lazy = plan["steps"], plan["children"], plan.get("lazy", False)
    links = step_links(steps, lazy)
    asset_op, io_key, previews_on = plan["name"], plan["io_manager_key"], plan["preview_rows"] is not None
    config, sinks, upstream_args = plan["config_schema"], plan["sinks"], plan.get("upstream_args") or {}
    carried = plan.get("carried", ("sink_metadata", "incremental_offsets"))
    always, policy = set(plan.get("resource_keys") or ()), plan.get("retry_policy")
    prepare = plan.get("prepare") or (lambda context, x: x)

    def with_children(st):
        return [st] + ([s for c in children.values() for s in c["steps"]] if any(s["op"] == "execute_pipeline" for s in _nested([st])) else [])

    alias: List[str] = []
    for st in steps:
        base = re.sub(r"\W", "_", str(st["name"])).strip("_") or "step"
        n, k = base, 2
        while n.lower() in [a.lower() for a in alias] or n == "result":
            n, k = f"{base}_{k}", k + 1
        alias.append(n)

    owners: Dict[str, List[int]] = {}                       # write asset key -> the top-level steps that write it
    for i, st in enumerate(steps):
        for s in _collect(with_children(st), "asset_key"):
            if s["op"] in ASSET_KEY_OPS and i not in owners.setdefault(s["asset_key"], []):
                owners[s["asset_key"]].append(i)

    main_key = dg.AssetKey.from_user_string(plan["asset_name"])
    own_key = [st["asset_key"] if st["op"] in ASSET_KEY_OPS and owners.get(st.get("asset_key")) == [i] else None for i, st in enumerate(steps)]
    step_key = [dg.AssetKey.from_user_string(k) if k else dg.AssetKey([*main_key.path[:-1], f"{main_key.path[-1]}_steps", alias[i]]) for i, k in enumerate(own_key)]

    checks: Dict[int, list] = {i: [] for i in range(-1, len(steps))}        # top-level step (-1: the last op) -> its checks
    for check in plan.get("check_specs") or []:
        having = [i for i, st in enumerate(steps) if any(s is check[0] for s in _nested(with_children(st)))]
        here = len(having) == 1 and (not as_assets or check[1].asset_key in [dg.AssetKey.from_user_string(k) for k, own in owners.items() if own == having])
        if as_assets and not here and check[1].asset_key != main_key:       # on an asset that another step makes: Dagster has no place for it there
            check = (check[0], dg.AssetCheckSpec(re.sub(r"\W", "_", f"{check[1].asset_key.to_user_string()}__{check[1].name}"), asset=main_key,
                                                 blocking=check[1].blocking, description=check[1].description))
        checks[having[0] if here else -1].append(check)

    def check_outs(i):
        return {spec.get_python_identifier(): dg.Out(is_required=False) for _, spec in checks[i]}

    def write_output(key, engine, writes, output_name):
        done = [w for w in writes if w.get("asset_key") == key]
        metadata = plan["write_metadata"](done, engine) if done and plan.get("write_metadata") else write_asset_metadata(done)
        return dg.Output(None, output_name=output_name, metadata=metadata) if done else None

    above: List[set] = []                                   # the steps whose sources a step reads when it runs
    for i in range(len(steps)):
        above.append({i}.union(*(above[j] for j, data in links[i].items() if data)) if lazy else {i})

    def upstream_inputs(indexes):
        used = {(s["source"] or {}).get("upstream_asset_key") for i in indexes for s in _collect(with_children(steps[i]), "source") if isinstance(s["source"], dict)}
        return {arg: dg.In() for key, arg in upstream_args.items() if key in used}

    def close(engine):
        if hasattr(engine, "close"):
            engine.close()

    def load(engine, run, top, inputs, indexes):
        for j in sorted(indexes):
            state = inputs[f"state_{j}"]
            name = steps[j]["name"]
            top.statuses[name], top.outputs[name] = state["status"], state["output"]
            if state["error"]:
                top.errors[name] = state["error"]
            for k, v in state["variables"].items():
                run.vars[_ci_key(run.vars, k)] = v
            data = inputs.get(f"data_{j}") or {}
            top.datasets.update({k: engine.unpack(v) for k, v in data.items()} if hasattr(engine, "unpack") else data)

    # -- one asset per step --
    makes_data = [any(s["op"] in ("data", "invoke_component", "call_resource", "call_python") for s in _nested([st])) for st in steps]

    def step_ins(need):
        """The inputs from other steps. Data comes through the IO manager; the rest is order only, without what follows from it."""
        before = {j: set().union(*({k} | reach[k] for k in links[j])) for j in need}
        ins = {f"step_{j}": dg.AssetIn(key=step_key[j], **frame_type(j)) for j, data in need.items() if data and makes_data[j]}
        ins.update({f"step_{j}": dg.AssetIn(key=step_key[j], dagster_type=dg.Nothing) for j in need
                    if f"step_{j}" not in ins and not any(j in before[k] for k in need if k != j)})
        return ins

    def frame_type(i):
        return {"dagster_type": plan["frame_type"]} if plan.get("frame_type") and steps[i]["op"] == "data" and not steps[i]["_inactive"] else {}

    reach: List[set] = []                                   # for every step, all steps before it
    for need in links:
        reach.append(set().union(*({j} | reach[j] for j in need)))

    def stored(context, inputs, indexes):
        """The inputs as an op gets them: every step's state from its last materialization, and its data under its names."""
        found = {k: v for k, v in inputs.items() if not k.startswith("step_")}
        partition = [context.partition_key] if context.has_partition_key else None
        for j in indexes:
            events = context.instance.fetch_materializations(dg.AssetRecordsFilter(asset_key=step_key[j], asset_partitions=partition), limit=1).records
            kept = events[0].asset_materialization.metadata.get("step_state") if events else None
            if kept is None:
                raise dg.Failure(description=f"step {steps[j]['name']} has no result yet{' for partition ' + str(partition[0]) if partition else ''}: "
                                             f"materialize {step_key[j].to_user_string()} first", allow_retries=False)
            state = found[f"state_{j}"] = kept.value
            value, names = inputs.get(f"step_{j}"), state["datasets"]
            found[f"data_{j}"] = {} if value is None else {names[0]: value} if len(names) == 1 else value
        return found

    def step_asset(i, compute, ins, outs, retry_policy):
        st = steps[i] if i >= 0 else {}
        shown = {"group_name": plan["group_name"], "owners": list(plan["owners"] or []) or None, "automation_condition": plan.get("automation_condition")}
        kinds = {t: v for t, v in plan["tags"].items() if t.startswith("dagster/kind/")}
        asset_outs = {}
        if i >= 0:
            asset_outs["step"] = dg.AssetOut(key=step_key[i], io_manager_key=io_key, tags=kinds, **shown, **(frame_type(i) if makes_data[i] else {"dagster_type": dg.Nothing}),
                                             description=str(st.get("description") or f"{st['op']} step {st['name']} of pipeline {plan['asset_name']}"))
        else:
            asset_outs["result"] = dg.AssetOut(key=main_key, tags=plan["tags"], description=plan["description"], metadata=plan.get("metadata") or None, **shown,
                                               **(frame_type(candidates[0]) if len({str(frame_type(j)) for j in candidates}) == 1 else {}))
        for k, name in plan["write_outputs"].items():
            if name in outs:
                asset_outs[name] = dg.AssetOut(key=dg.AssetKey.from_user_string(k), is_required=False, tags=kinds, description=f"Written by pipeline {plan['asset_name']}", **shown)
        keys = {**{arg: k for k, arg in upstream_args.items()}, **{f"dep_{d}": k for d, k in enumerate(plan["deps"])}}
        ins = {n: v if isinstance(v, dg.AssetIn) else dg.AssetIn(key=dg.AssetKey.from_user_string(keys[n]), **({"dagster_type": dg.Nothing} if n.startswith("dep_") else {}))
               for n, v in ins.items()}

        @dg.multi_asset(
            name=f"{asset_op}__{alias[i] if i >= 0 else 'result'}", outs=asset_outs, ins=ins, check_specs=[spec for _, spec in checks[i]] or None,
            config_schema=config or None, required_resource_keys=((step_resource_keys(with_children(st)) if i >= 0 else step_resource_keys([], sinks)) | always) or None,
            partitions_def=plan["partitions_def"], backfill_policy=plan["backfill_policy"], pool=plan.get("pool"), retry_policy=retry_policy)
        def _step(context: dg.AssetExecutionContext, **inputs):
            context = context.op_execution_context
            yield from compute(context, stored(context, inputs, links[i] if i >= 0 else range(len(steps))))

        return _step

    def begin(context, inputs):
        engine, run = plan["start"](context, {k: v for k, v in inputs.items() if k.startswith("upstream_")})
        engine.hands_on = True
        try:                                                # one trigger time for the whole run, as in a single op
            run.trigger_time = _net_format(context.instance.get_run_record_by_id(context.run_id).create_timestamp, None)
        except Exception:                                   # noqa: BLE001 - this op's own start time will do
            pass
        return engine, run

    def step_op(i, st):
        need, mine = links[i], [k for k, own in owners.items() if own == [i] and not (as_assets and k == own_key[i])]
        retries = int(st.get("retry") or 0)
        retry_policy = dg.RetryPolicy(max_retries=retries, delay=float(st.get("retry_interval_seconds", 30) or 0)) if retries else policy
        ins = step_ins(need) if as_assets else {f"state_{j}": dg.In() for j in need}
        ins.update({} if as_assets else {f"data_{j}": dg.In() for j, data in need.items() if data})
        ins.update(upstream_inputs(above[i]))
        if not need:
            ins.update({f"dep_{d}": dg.In(dg.Nothing) for d in range(len(plan["deps"]))})
        outs = {"state": dg.Out(io_manager_key=io_key), "data": dg.Out(io_manager_key=io_key, is_required=False)}
        outs.update({plan["write_outputs"][k]: dg.Out(is_required=False) for k in mine})
        outs.update(check_outs(i))

        def compute(context, inputs):
            engine, run = begin(context, inputs)
            try:
                top = Scope()
                load(engine, run, top, inputs, need)
                before_vars, before_data = dict(run.vars), dict(top.datasets)
                if previews_on:
                    engine.previews = StepPreviews(engine, plan["preview_rows"], context.log.info)
                error = None
                try:
                    run_steps(run, top, [{**prepare(context, st), "retry": 0}])    # Dagster's retry policy does the retries, so they show in the run
                except Exception as e:                          # noqa: BLE001 - raised below, after what was written is reported
                    error = e
                for k in mine:
                    out = write_output(k, engine, run.writes, plan["write_outputs"][k])
                    if out:
                        yield out
                if checks[i]:
                    yield from plan["check_results"](checks[i], run)
                if error is not None:
                    last = context.retry_number >= (retry_policy.max_retries if retry_policy else 0)
                    raise dg.Failure(description=f"step {st['name']} failed: {error}", allow_retries=not isinstance(error, PipelineFail) and not last,
                                     metadata={"step_log": MetadataValue.md(_steps_markdown(run.records))}) from error
                data = {k: v for k, v in top.datasets.items() if k not in before_data or before_data[k] is not v}
                entries = [engine.previews.entry(k, v) for k, v in data.items()] if previews_on else []
                output = top.outputs.get(st["name"], {})
                known = output.get("rowCount") if len(data) == 1 and isinstance(output, dict) else None      # counting again could cost a query
                state = {"status": top.statuses[st["name"]], "output": output, "error": top.errors.get(st["name"], ""),
                         "variables": {k: v for k, v in run.vars.items() if k not in before_vars or before_vars[k] != v},
                         "records": run.records, "writes": run.writes, "previews": entries, "counts": {k: engine.count(v) if known is None else known for k, v in data.items()},
                         "checks": run.__dict__.get("checks", {}), "engine": {a: getattr(engine, a) for a in carried if hasattr(engine, a)}}
                md: Dict[str, Any] = {"status": MetadataValue.text(state["status"])}
                if data:
                    md["rows"] = MetadataValue.json(state["counts"])
                if entries:
                    md["step_preview"] = MetadataValue.md(step_previews_markdown(entries))
                if len(run.records) > 1:
                    md["step_log"] = MetadataValue.md(_steps_markdown(run.records))
                if as_assets:
                    if len(data) == 1 and isinstance(next(iter(state["counts"].values())), int):
                        md["dagster/row_count"] = MetadataValue.int(next(iter(state["counts"].values())))
                    written = write_output(own_key[i], engine, run.writes, "step") if own_key[i] else None
                    md.update({**(written.metadata if written else {}), **state["engine"].pop("sink_metadata", {})})
                    kept = {k: v for k, v in state.items() if k != "previews"}
                    md["step_state"] = MetadataValue.json(_plain_json({**kept, "datasets": list(data)}))
                    packed = {k: engine.pack(v) for k, v in data.items()} if hasattr(engine, "pack") else data
                    value = next(iter(packed.values())) if len(packed) == 1 else packed or None
                    yield dg.Output(value if makes_data[i] else None, output_name="step", metadata=md)
                    return
                yield dg.Output(state, output_name="state", metadata=md)
                if "data" in context.selected_output_names:     # Dagster leaves out an output that no later step takes
                    yield dg.Output({k: engine.pack(v) for k, v in data.items()} if hasattr(engine, "pack") else data, output_name="data")
            finally:
                close(engine)

        if as_assets:
            return step_asset(i, compute, ins, outs, retry_policy)
        return dg.OpDefinition(
            compute_fn=compute, name=f"{asset_op}__{alias[i]}", ins=ins, outs=outs, config_schema=config or None,
            description=str(st.get("description") or f"{st['op']} step {st['name']}"),
            required_resource_keys=(step_resource_keys(with_children(st)) | always) or None, pool=plan.get("pool"), retry_policy=retry_policy)

    makers = [i for i, st in enumerate(steps) if st["op"] in ("data", "invoke_component", "call_resource", "call_python")]
    dataset_of = {i: str(steps[i].get("as") or steps[i]["name"]) for i in makers}
    if not plan.get("returns_data", True):
        candidates = []
    elif plan.get("primary_step"):
        candidates = [i for i in makers if dataset_of[i] == plan["primary_step"]]
    else:                                                   # the last step that made a dataset, known only at run time
        candidates = []
        for i in reversed(makers):
            candidates.append(i)
            if steps[i]["op"] == "data" and not steps[i]["_deps"] and not steps[i]["_inactive"]:
                break
    needed = {dataset_of[i].lower() for i in candidates} | {str(s.get("from")).lower() for s in sinks}
    # every step that can make a needed dataset: a loop or branch may replace one that an earlier step made
    wanted = {i for i, st in enumerate(steps) for s in _nested([st])
              if any(n == made or n.startswith(made + ".") for made in [str(s.get("as") or s["name"]).lower()] for n in needed)}
    shared = [k for k, own in owners.items() if len(own) > 1]

    def result(context, inputs):
        engine, run = begin(context, inputs)
        try:
            top = Scope()
            load(engine, run, top, inputs, range(len(steps)))
            states = [inputs[f"state_{j}"] for j in range(len(steps))]
            counts: Dict[str, int] = {}
            for s in states:
                run.records += s["records"]
                run.writes += s["writes"]
                counts.update(s["counts"])
                for a, v in s["engine"].items():
                    (getattr(engine, a).extend if isinstance(v, list) else getattr(engine, a).update)(v)
                for name, evaluations in s["checks"].items():
                    run.__dict__.setdefault("checks", {}).setdefault(name, []).extend(evaluations)
            outputs = {k: _resolve(v, run, top) for k, v in (plan["outputs"] or {}).items()}
            plan["write_sinks"](context, engine, run, top)
            primary = next((dataset_of[i] for i in candidates if _ci_key(top.datasets, dataset_of[i]) in top.datasets), None)
            value, metadata = plan["finish"](context, engine, run, outputs, top.dataset(primary) if primary else None,
                                             [e for s in states for e in s.get("previews", [])], counts, sum(r["ms"] for r in run.records))
            for k in shared:
                out = write_output(k, engine, run.writes, plan["write_outputs"][k])
                if out:
                    yield out
            if checks[-1]:
                yield from plan["check_results"](checks[-1], run)
            yield dg.Output(value, output_name="result", metadata=metadata)
        finally:
            close(engine)

    if as_assets:
        ins = step_ins({j: j in wanted for j in range(len(steps))})
    else:
        ins = {**{f"state_{j}": dg.In() for j in range(len(steps))}, **{f"data_{j}": dg.In() for j in sorted(wanted)}}
    ins.update(upstream_inputs(set().union(*(above[j] for j in wanted))) if lazy else {})
    outs = {"result": dg.Out(), **{plan["write_outputs"][k]: dg.Out(is_required=False) for k in shared}, **check_outs(-1)}
    ops = [step_op(i, st) for i, st in enumerate(steps)]
    if as_assets:
        return [*ops, step_asset(-1, result, ins, outs, policy)]
    last = dg.OpDefinition(compute_fn=result, name=f"{asset_op}__result", ins=ins, outs=outs, config_schema=config or None,
                           description="Makes the asset from the steps' results", required_resource_keys=(step_resource_keys([], sinks) | always) or None, pool=plan.get("pool"), retry_policy=policy)

    def node_links(need):
        return {f"{part}_{j}": dg.DependencyDefinition(alias[j], part) for j, data in need.items() for part in (("state", "data") if data else ("state",))}

    dependencies = {dg.NodeInvocation(op.name, alias=alias[i]): node_links(links[i]) for i, op in enumerate(ops)}
    dependencies[dg.NodeInvocation(last.name, alias="result")] = node_links({j: j in wanted for j in range(len(steps))})
    input_mappings = [dg.InputMapping(graph_input_name=n, mapped_node_name=alias[i], mapped_node_input_name=n)
                      for i, op in enumerate(ops) for n in op.ins if n.startswith(("upstream_", "dep_"))]
    input_mappings += [dg.InputMapping(graph_input_name=n, mapped_node_name="result", mapped_node_input_name=n) for n in ins if n.startswith("upstream_")]
    output_mappings = [dg.OutputMapping(graph_output_name="result", mapped_node_name="result", mapped_node_output_name="result")]
    output_mappings += [dg.OutputMapping(graph_output_name=plan["write_outputs"][k], mapped_node_output_name=plan["write_outputs"][k],
                                         mapped_node_name=alias[own[0]] if len(own) == 1 else "result") for k, own in owners.items()]
    output_mappings += [dg.OutputMapping(graph_output_name=n, mapped_node_name="result" if i < 0 else alias[i], mapped_node_output_name=n)
                        for i in checks for n in check_outs(i)]
    graph = dg.GraphDefinition(
        name=asset_op, node_defs=[*ops, last], dependencies=dependencies, input_mappings=input_mappings, output_mappings=output_mappings,
        config=dg.ConfigMapping(config_schema=config, config_fn=lambda cfg: {n: {"config": dict(cfg)} for n in [*alias, "result"]}) if config else None)
    keys = {"result": dg.AssetKey.from_user_string(plan["asset_name"]), **{plan["write_outputs"][k]: dg.AssetKey.from_user_string(k) for k in owners}}
    mapped = {m.graph_input_name for m in input_mappings}
    upstream = {**{arg: k for k, arg in upstream_args.items()}, **{f"dep_{d}": k for d, k in enumerate(plan["deps"])}}
    return [dg.AssetsDefinition.from_graph(
        graph, keys_by_input_name={n: dg.AssetKey.from_user_string(k) for n, k in upstream.items() if n in mapped}, keys_by_output_name=keys,
        partitions_def=plan["partitions_def"], backfill_policy=plan["backfill_policy"], group_name=plan["group_name"], can_subset=False,
        descriptions_by_output_name={"result": plan["description"], **{plan["write_outputs"][k]: f"Written by pipeline {plan['asset_name']}" for k in owners}},
        metadata_by_output_name={"result": plan.get("metadata") or {}}, check_specs=[spec for _, spec in plan.get("check_specs") or []] or None,
        automation_conditions_by_output_name={"result": plan["automation_condition"]} if plan.get("automation_condition") is not None else None,
        tags_by_output_name={"result": plan["tags"], **{plan["write_outputs"][k]: {t: v for t, v in plan["tags"].items() if t.startswith("dagster/kind/")} for k in owners}},
        owners_by_output_name={n: list(plan["owners"] or []) for n in keys})]


def write_asset_metadata(done: list) -> dict:
    return {**({"rows_written": MetadataValue.int(sum(int(w.get("rowsWritten") or 0) for w in done))} if any("rowsWritten" in w for w in done) else {}),
            "writes": MetadataValue.int(len(done)), "targets": MetadataValue.json([w.get("path") or w.get("table") for w in done][:100])}

# END op per step


# BEGIN one op run (keep identical in every *_pipeline component that carries it)

def run_in_one_op(plan: dict, context, upstreams: dict):
    """step_execution: single_op. Every step in this op, from the same plan that pipeline_by_step takes."""
    engine, run = plan["start"](context, upstreams)
    prepare = plan.get("prepare") or (lambda context, x: x)
    if plan["preview_rows"] is not None:
        engine.previews = StepPreviews(engine, plan["preview_rows"], context.log.info)
    top, error, outputs = Scope(), None, {}
    t0 = time.monotonic()
    try:
        try:
            run_steps(run, top, [prepare(context, st) for st in plan["steps"]])
            outputs = {k: _resolve(v, run, top) for k, v in (plan["outputs"] or {}).items()}
            plan["write_sinks"](context, engine, run, top)
        except Exception as e:                              # noqa: BLE001 - reported with the step log below
            error = e
        previews = [engine.previews.entry(k, v) for k, v in top.datasets.items()] if engine.previews else []
    finally:
        if hasattr(engine, "close"):
            engine.close()
    value, metadata = plan["finish"](context, engine, run, outputs, None, previews, dict.fromkeys(top.datasets), (time.monotonic() - t0) * 1000)
    for key, name in plan["write_outputs"].items():         # every write target that was written materializes, even on failure
        done = [w for w in run.writes if w.get("asset_key") == key]
        if done:
            yield dg.Output(None, output_name=name, metadata=plan["write_metadata"](done, engine) if plan.get("write_metadata") else write_asset_metadata(done))
    if plan.get("check_specs"):
        yield from plan["check_results"](plan["check_specs"], run)
    if error is not None:
        raise dg.Failure(description=f"pipeline {plan['asset_name']} failed: {error}", metadata=metadata)
    yield dg.Output(value, output_name="result", metadata=metadata)

# END one op run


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
        self.previews: Optional["StepPreviews"] = None
        self.saved: Dict[str, Any] = {}                     # persist_variables: what this run saved
        self.last_types: Dict[str, str] = {}
        self._ids = itertools.count()
        self._lock = threading.Lock()
        self._counts: Dict[int, Tuple[Any, int]] = {}

    # -- one op per step: a dataset goes to the next op as its query and the query's parameters --
    def pack(self, f):
        return {"sql": f.sql, "params": f.params}

    def unpack(self, kept):
        names = {}                                          # new names: steps that ran apart may have used the same ones
        params: Dict[str, Any] = {}
        for old, value in kept["params"].items():
            names[old] = self.bind(value, params)[1:]
        return _Rel(_MARKER.sub(lambda m: f":{names.get(m.group(1), m.group(1))}", kept["sql"]), params)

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
        if not isinstance(f, _Rel):                         # rows of another database (see read)
            return json.loads(f.head(int(n)).to_json(orient="records", date_format="iso", date_unit="us", double_precision=15, default_handler=str))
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
        rel = self.rel(st["name"], st.get("source") or {}, run, scope, scope.visible_datasets())
        if self.previews:
            self.previews.record(run, scope, st, [("source", rel)], rel)
        return rel

    def read(self, spec, run):
        """A lookup's query on another database (resource_key): a pandas DataFrame. _op_db_lookup runs the other lookups."""
        if not (spec.get("resource_key") and spec.get("query")):
            raise PipelineExprError("a lookup takes input:, source:, query:, or resource_key: with query:")
        import pandas as pd
        with _acquire_connection(getattr(run.resources, spec["resource_key"]), spec["resource_key"]) as conn:
            return pd.read_sql(spec["query"], conn)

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


class DatabricksPipelineComponent(Component, Model, Resolvable):
    """Chain Databricks work in one asset with control flow: `run_job`, `run_notebook`, `run_pipeline`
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
        description="Values recorded when the pipeline finishes: {name: '@expression'}. Shown in metadata.",
    )
    pipelines: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description="Child pipelines for execute_pipeline steps: {name: {parameters, variables, steps, outputs}}.",
    )
    step_previews: bool = Field(
        default=False,
        description=(
            "Show what every step did to the data: rows and columns after its source and after each operation, and a few "
            "sample rows, as the `databricks/step_previews` metadata and in the run's log. Each data step is counted with an extra statement, so it costs warehouse time. The sample rows are stored in Dagster's "
            "event log, so leave it off for sensitive data or set step_preview_rows: 0."
        ),
    )
    step_preview_rows: int = Field(default=5, ge=0, le=50, description="Sample rows per step with step_previews. 0 shows only counts and columns.")
    step_execution: Literal["single_op", "op_per_step", "asset_per_step"] = Field(
        default="single_op",
        description=(
            "'single_op' (default) runs all steps in one op. 'op_per_step' runs every top-level step as its own op of the same "
            "asset: its own box, log, time and retries in the run, and re-execution from the step that failed. The data stays in Databricks: a step hands on its query. "
            "Loops and branches stay one op. 'asset_per_step' makes every top-level step an asset of its own, <asset_name>_steps/<step>, so the "
            "asset graph shows the whole flow; the data still stays where it is, and a step's asset stands for its query, as a view does."
        ),
    )
    step_io_manager_key: str = Field(
        default="io_manager",
        description=(
            "With step_execution: op_per_step or asset_per_step, the IO manager that passes each step's status, variables and query to the next. It must store any "
            "Python object, as Dagster's default does: set another key when your `io_manager` only takes tables, or when steps run on different machines."
        ),
    )
    pipeline_name: Optional[str] = Field(
        default=None,
        description="The pipeline's name for @pipeline().Pipeline (default: asset_name). Set it when the SQL it runs stores the pipeline's name, e.g. in a LoadedBy column.",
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
        return "Chain Databricks jobs, notebooks, Lakeflow pipeline updates and SQL in one asset, with control flow."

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

        def _start(context, upstreams):
            """The engine and the run state for one op."""
            if context.has_partition_key:
                partition_key = context.partition_key
            elif context.has_partition_key_range:
                partition_key = ",".join(str(k) for k in context.partition_keys)
            else:
                partition_key = None
            cfg = dict(getattr(context, "op_execution_context", context).op_config or {})
            run_params = {name: coerce_param(cfg.get(name, d["default"]), d["type"]) for name, d in params.items()}
            if component.resource_key:
                client = _client_from_resource(getattr(context.resources, component.resource_key))
            else:
                client = _workspace_client(component._client_kwargs())
            warehouse = component.warehouse_id or (_require_env(component.warehouse_id_env_var) if component.warehouse_id_env_var else None)
            engine = _DatabricksEngine(client, context, warehouse, component.catalog, component.schema_name,
                                       max_wait_seconds=component.statement_timeout_seconds)
            engine.cluster_id = component.cluster_id
            run = Run(component.pipeline_name or component.asset_name, run_params, {k: v["default"] for k, v in variables.items()}, engine,
                      context.log.info, context.run.run_id, resources=context.resources)
            run.pipelines, run.global_params = _substitute_partition_key(children, partition_key), dict(component.global_parameters or {})
            if partition_key is not None:
                partition_map = dict(context.partition_key.keys_by_dimension) if context.has_partition_key and hasattr(context.partition_key, "keys_by_dimension") else {}
                run.extra = {"partitionKey": str(partition_key), "partition": partition_map}
            if persist:
                engine.persisted_key = persist_key(component.asset_name, persist, partition_key)
                load_persisted_variables(run, persist, engine.persisted_key)
            return engine, run

        def _prepare(context, st):
            key = context.partition_key if context.has_partition_key else ",".join(str(k) for k in context.partition_keys) if context.has_partition_key_range else None
            return _substitute_partition_key(st, key)

        def _write_sinks(context, engine, run, top):        # writes are steps here; what is left is to save the variables
            if persist:
                engine.saved = save_persisted_variables(run, persist, engine.persisted_key)

        def _finish(context, engine, run, outputs, _frame, previews, counts, duration_ms):
            """The asset's value and metadata, from the step log."""
            done = {s: sum(1 for r in run.records if r["status"].split(" ")[0] == s) for s in ("Succeeded", "Failed", "Skipped")}
            metadata: Dict[str, Any] = {
                "databricks/duration_ms": MetadataValue.int(int(duration_ms)),
                "databricks/steps_succeeded": MetadataValue.int(done["Succeeded"]),
                "databricks/steps_failed": MetadataValue.int(done["Failed"]),
                "databricks/steps_skipped": MetadataValue.int(done["Skipped"]),
                "databricks/step_log": MetadataValue.md(_steps_markdown(run.records)),
                "databricks/parameters": MetadataValue.json(_jsonable(run.params)),
                "databricks/variables": MetadataValue.json(_jsonable(run.vars)),
                "databricks/outputs": MetadataValue.json(_jsonable(outputs)),
                "databricks/writes": MetadataValue.json(_jsonable(run.writes[:200])),
                "databricks/statements": MetadataValue.json(_jsonable(engine.statements[:200])),
                "databricks/runs": MetadataValue.json(_jsonable(engine.runs[:200])),
                "databricks/datasets": MetadataValue.json(sorted(counts)),
            }
            if previews:
                metadata["databricks/step_previews"] = MetadataValue.md(step_previews_markdown(previews))
            if persist:
                metadata["databricks/persisted_variables"] = MetadataValue.json(_jsonable(engine.saved))
            metadata.update(engine.sink_metadata)
            return None, metadata

        plan: Dict[str, Any] = {
            "name": re.sub(r"\W", "_", self.asset_name), "asset_name": self.asset_name, "steps": steps, "children": children, "sinks": [],
            "outputs": self.outputs, "write_outputs": out_names, "deps": list(self.deps or []), "config_schema": config_schema,
            "preview_rows": self.step_preview_rows if self.step_previews else None, "io_manager_key": self.step_io_manager_key,
            "start": _start, "write_sinks": _write_sinks, "finish": _finish, "lazy": True, "returns_data": False,
            "prepare": _prepare, "carried": ("sink_metadata", "statements", "runs"), "retry_policy": self._retry_policy(),
            "resource_keys": [self.resource_key] if self.resource_key else [], "write_metadata": _db_write_metadata,
            "check_specs": check_specs, "check_results": pipeline_check_results,
            "partitions_def": partitions_def, "backfill_policy": backfill_policy, "group_name": self.group_name,
            "description": self.description or self.get_description(), "tags": all_tags, "owners": self.owners,
        }
        if self.step_execution != "single_op":
            check_steps_apart("databricks_pipeline", steps, self.step_execution)
            return Definitions(assets=pipeline_by_step(plan, self.step_execution))

        @dg.multi_asset(
            name=re.sub(r"\W", "_", self.asset_name),
            outs=outs, deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])], can_subset=False,
            config_schema=config_schema or None, required_resource_keys=resource_keys or None,
            partitions_def=partitions_def, backfill_policy=backfill_policy, retry_policy=self._retry_policy(),
            check_specs=[s for _, s in check_specs] or None,
        )
        def _pipeline(context: AssetExecutionContext):
            yield from run_in_one_op(plan, context, {})

        return Definitions(assets=[_pipeline])
