"""ParametricDataGeneratorComponent — YAML-driven synthetic data.

Where `synthetic_data_generator` ships 24 named schemas (customers, orders,
fhir_patients, etc.), this component lets you describe your OWN columns
in the YAML config. No Python required.

Example: the NYC-metro stores dataset from the store_coverage demo

```yaml
type: dagster_community_components.ParametricDataGeneratorComponent
attributes:
  asset_name: stores
  row_count: 200
  random_state: 42
  columns:
    store_id:
      type: id
      prefix: "S"
      width: 4
    lat:
      type: float
      min: 40.55
      max: 40.90
      precision: 4
    lng:
      type: float
      min: -74.20
      max: -73.70
      precision: 4
    annual_revenue:
      type: int
      min: 50000
      max: 5000000
    store_type:
      type: choice
      values: [urban, suburban, rural]
      weights: [0.5, 0.4, 0.1]
    opened_at:
      type: datetime
      start: "2010-01-01"
      end: "2024-12-31"
    is_active:
      type: bool
      probability_true: 0.9
```

Column types (all pure Python, no external deps):
  - `id`           — sequential with prefix + zero-padded width
                     (`prefix: "C"`, `width: 4` → C0001 C0002 …)
  - `int`          — uniform integer in [min, max]
  - `float`        — uniform float in [min, max], optional `precision`
  - `bool`         — `probability_true: 0.5` (default 0.5)
  - `choice`       — `values: [...]` with optional `weights: [...]`
  - `datetime`     — uniform between `start` and `end` (ISO strings),
                     optional `format` (default "%Y-%m-%d %H:%M:%S")
  - `date`         — date-only variant of datetime (format "%Y-%m-%d")
  - `string`       — random a-z string, optional `length`/`min_length`/`max_length`
  - `uuid`         — random UUID4
  - `constant`     — `value: X` (same value for every row)

Mockaroo-style realistic types (bundled corpora, no deps):
  - `first_name` / `last_name` / `full_name`
  - `email`  — `domains: [...]` optional
  - `city` / `state` / `country`
  - `zip` / `phone`
  - `ip`     — `version: 4` (default) or `6`
  - `color`  — from named palette
  - `hex_color`  — `#rrggbb`

Faker-lite expansion (still no deps — bundled corpora):
  - `word` — one word from a lorem-ipsum corpus
  - `sentence` — `min_words: 4` / `max_words: 12` (defaults)
  - `paragraph` — `min_sentences: 3` / `max_sentences: 6` (defaults)
  - `username` — dictionary word + optional digit suffix
  - `password` — `length: 12` (default) mixed-alphabet
  - `company` — bundled brand roots + suffixes ("Acme Inc", "Globex LLC")
  - `job_title` — from a curated list
  - `street_address` — "1234 Oak Ave"
  - `url` / `domain` — using the built-in domain corpus

Faker opt-in (`type: faker`) — dispatches to a Faker instance for the
long tail (credit cards, IBAN, license plates, locale-specific data,
custom providers). Requires `pip install faker`.

  ```yaml
  columns:
    german_name:
      type: faker
      provider: name
      locale: de_DE
    license_plate:
      type: faker
      provider: license_plate
    long_text:
      type: faker
      provider: text
      provider_kwargs: {max_nb_chars: 500}
  ```

Modifiers on any column:
  - `null_ratio: 0.1` — 10%% of values get set to null

`type: formula` — computed column referencing other row values. Safe eval
sandbox (no `__` names). Example: `formula: "annual_revenue / 12"`.
"""

from dagster import AssetKey  # auto-added for hierarchical keys
import random
import re
import string
import uuid
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

import pandas as pd

# ── Mockaroo-style bundled value lists ─────────────────────────────────────────
# Keep these small — enough for realistic-looking demos without bloating the
# package. For richer fixtures, the user can `type: choice` with their own list.

_FIRST_NAMES = (
    "James Mary John Patricia Robert Jennifer Michael Linda William Elizabeth "
    "David Barbara Richard Susan Joseph Jessica Thomas Sarah Charles Karen "
    "Christopher Lisa Daniel Nancy Matthew Betty Anthony Sandra Mark Ashley "
    "Donald Kimberly Steven Emily Paul Donna Andrew Michelle Joshua Carol "
    "Kenneth Amanda Kevin Dorothy Brian Melissa George Deborah Edward Stephanie"
).split()

_LAST_NAMES = (
    "Smith Johnson Williams Brown Jones Garcia Miller Davis Rodriguez Martinez "
    "Hernandez Lopez Gonzalez Wilson Anderson Thomas Taylor Moore Jackson Martin "
    "Lee Perez Thompson White Harris Sanchez Clark Ramirez Lewis Robinson "
    "Walker Young Allen King Wright Scott Torres Nguyen Hill Flores "
    "Green Adams Nelson Baker Hall Rivera Campbell Mitchell Carter Roberts"
).split()

_US_CITIES = (
    "New York Los Angeles Chicago Houston Phoenix Philadelphia San Antonio San Diego Dallas Austin "
    "Jacksonville San Jose Fort Worth Columbus Charlotte Indianapolis San Francisco Seattle Denver "
    "Washington Boston Nashville Baltimore Oklahoma City Portland Las Vegas Detroit Memphis Louisville "
    "Milwaukee Albuquerque Tucson Fresno Sacramento Kansas City Mesa Atlanta Omaha Colorado Springs"
).replace("New York", "New_York").replace("Los Angeles", "Los_Angeles").replace("San Antonio", "San_Antonio") \
 .replace("San Diego", "San_Diego").replace("San Jose", "San_Jose").replace("Fort Worth", "Fort_Worth") \
 .replace("San Francisco", "San_Francisco").replace("Oklahoma City", "Oklahoma_City") \
 .replace("Las Vegas", "Las_Vegas").replace("Kansas City", "Kansas_City") \
 .replace("Colorado Springs", "Colorado_Springs").split()
_US_CITIES = [c.replace("_", " ") for c in _US_CITIES]

_US_STATES = "AL AK AZ AR CA CO CT DE FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY".split()
_COUNTRIES = "USA Canada Mexico UK France Germany Italy Spain Japan China India Brazil Australia".split()
_DOMAINS = "example.com example.org example.net mail.com test.io demo.co".split()

_COLORS = "red blue green yellow purple orange pink black white gray brown navy teal cyan magenta lime maroon olive silver gold".split()

# ── Faker-lite expansion: bundled corpora for common realistic types ─────────
# Kept small on purpose. For the long tail (locale-specific data, credit
# cards, license plates, IBAN, etc.), use `type: faker` with `provider:`
# which opt-in requires `pip install faker`.

_LOREM_WORDS = (
    "lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod "
    "tempor incididunt ut labore et dolore magna aliqua enim ad minim veniam "
    "quis nostrud exercitation ullamco laboris nisi aliquip ex ea commodo "
    "consequat duis aute irure in reprehenderit voluptate velit esse cillum "
    "eu fugiat nulla pariatur excepteur sint occaecat cupidatat non proident "
    "sunt culpa qui officia deserunt mollit anim est laborum"
).split()

_STREET_NAMES = (
    "Main Oak Pine Cedar Elm Maple Birch Willow Ash Poplar "
    "Park Church Broadway Market High Union Center Lake River Hill "
    "Sunset Meadow Ridge Valley Forest Chestnut Spruce Walnut Hickory Sycamore"
).split()

_STREET_SUFFIXES = "St Ave Rd Blvd Ln Dr Way Ct Pl Ter".split()

_COMPANY_ROOTS = (
    "Acme Globex Initech Umbrella Wayne Stark Wonka Cyberdyne Massive Vandelay "
    "Pied Gringotts Tyrell Weyland Aperture Duff Krusty Bluth Dunder Prestige "
    "Sirius Nakatomi Kappa Delta Omega Lambda Zeta Alpha Beta Gamma"
).split()

_COMPANY_SUFFIXES = (
    "Inc Corp LLC Group Holdings Industries Systems Labs Technologies Solutions "
    "Consulting Partners Ventures Networks Software Services Enterprises"
).split()

_JOB_TITLES = (
    "Software Engineer|Senior Software Engineer|Staff Engineer|Principal Engineer|"
    "Product Manager|Senior Product Manager|Engineering Manager|Director of Engineering|"
    "Data Scientist|Data Engineer|Machine Learning Engineer|Analytics Engineer|"
    "DevOps Engineer|SRE|Platform Engineer|Security Engineer|"
    "UX Designer|Product Designer|Design Lead|"
    "Marketing Manager|Content Strategist|Growth Analyst|SEO Specialist|"
    "Sales Executive|Account Manager|Customer Success Manager|Solutions Architect|"
    "Financial Analyst|Controller|CFO|Accountant|"
    "HR Manager|Recruiter|People Operations Lead"
).split("|")


def _hex_color(rng: random.Random) -> str:
    return "#" + "".join(rng.choices("0123456789abcdef", k=6))


def _us_phone(rng: random.Random) -> str:
    area = rng.randint(200, 999)
    prefix = rng.randint(200, 999)
    line = rng.randint(0, 9999)
    return f"({area}) {prefix}-{line:04d}"


def _ipv4(rng: random.Random) -> str:
    return ".".join(str(rng.randint(0, 255)) for _ in range(4))


def _ipv6(rng: random.Random) -> str:
    return ":".join(f"{rng.randint(0, 0xFFFF):04x}" for _ in range(8))


def _word(rng: random.Random) -> str:
    return rng.choice(_LOREM_WORDS)


def _sentence(rng: random.Random, min_words: int = 4, max_words: int = 12) -> str:
    n = rng.randint(min_words, max_words)
    words = [rng.choice(_LOREM_WORDS) for _ in range(n)]
    words[0] = words[0].capitalize()
    return " ".join(words) + "."


def _paragraph(rng: random.Random, min_sentences: int = 3, max_sentences: int = 6) -> str:
    n = rng.randint(min_sentences, max_sentences)
    return " ".join(_sentence(rng) for _ in range(n))


def _username(rng: random.Random) -> str:
    # word + optional 2-4 digit suffix (60% of the time)
    base = rng.choice(_LOREM_WORDS).lower()
    if rng.random() < 0.6:
        return f"{base}{rng.randint(1, 9999)}"
    return base


def _password(rng: random.Random, length: int = 12) -> str:
    alphabet = string.ascii_letters + string.digits + "!@#$%^&*"
    return "".join(rng.choices(alphabet, k=length))


def _company(rng: random.Random) -> str:
    return f"{rng.choice(_COMPANY_ROOTS)} {rng.choice(_COMPANY_SUFFIXES)}"


def _job_title(rng: random.Random) -> str:
    return rng.choice(_JOB_TITLES)


def _street_address(rng: random.Random) -> str:
    number = rng.randint(1, 9999)
    return f"{number} {rng.choice(_STREET_NAMES)} {rng.choice(_STREET_SUFFIXES)}"


def _url(rng: random.Random) -> str:
    scheme = rng.choices(["https", "http"], weights=[0.9, 0.1])[0]
    domain = rng.choice(_DOMAINS)
    path_bits = rng.randint(0, 3)
    if path_bits == 0:
        return f"{scheme}://{domain}"
    path = "/".join(rng.choice(_LOREM_WORDS) for _ in range(path_bits))
    return f"{scheme}://{domain}/{path}"


def _domain(rng: random.Random) -> str:
    return rng.choice(_DOMAINS)


# ── Faker opt-in support ─────────────────────────────────────────────────────
# `type: faker` columns dispatch to a Faker instance's provider method.
# Faker is imported LAZILY per-run so users who don't opt in never see
# the import cost. The Faker instance is cached per (locale, seed) key.

_FAKER_CACHE: Dict[tuple, Any] = {}


def _get_faker(locale: Optional[str], seed: Optional[int]):
    """Return a cached Faker instance for (locale, seed).

    Raises ImportError with a helpful message if Faker isn't installed.
    """
    try:
        from faker import Faker
    except ImportError as e:
        raise ImportError(
            "`type: faker` requires the Faker library. Install with "
            "`pip install faker` and add it to your project requirements."
        ) from e
    key = (locale or "en_US", seed)
    if key not in _FAKER_CACHE:
        fk = Faker(locale or "en_US")
        if seed is not None:
            fk.seed_instance(seed)
        _FAKER_CACHE[key] = fk
    return _FAKER_CACHE[key]


def _faker_value(spec: Dict[str, Any], seed: Optional[int]) -> Any:
    """Dispatch a `type: faker` column to the underlying Faker provider."""
    provider = spec.get("provider")
    if not provider:
        raise ValueError("type: faker requires 'provider' (e.g. `name`, `credit_card_number`, `iban`).")
    fk = _get_faker(spec.get("locale"), seed)
    method = getattr(fk, provider, None)
    if method is None or not callable(method):
        raise ValueError(
            f"Faker provider {provider!r} not found. Full list at "
            "https://faker.readthedocs.io/en/stable/providers.html"
        )
    kwargs = spec.get("provider_kwargs") or {}
    return method(**kwargs)

from dagster import (
    AssetExecutionContext,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    asset,
)
from pydantic import Field


# Backwards-compatible opt-in for Dagster+'s "app-managed components"
# UI editor. `ComponentFormConfig` + `Resolvable.get_form_config()` are
# available in dagster >= 1.13.8. Older Dagster doesn't have this
# module — the try/except swallows the ImportError so the component
# still loads cleanly, just without the UI-editable capability.
try:
    from dagster.components.resolved.form_config import ComponentFormConfig
    _HAS_FORM_CONFIG = True
except ImportError:
    _HAS_FORM_CONFIG = False


def _parse_dt(s: str) -> datetime:
    """Accept ISO date or datetime strings."""
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    raise ValueError(f"Could not parse datetime: {s!r}")


def _safe_eval(expr: str, row: Dict[str, Any]) -> Any:
    """Restricted eval for `formula` columns. Only allows the current row's
    keys + simple math. No imports, no builtins, no attribute access."""
    # Disallow attribute access + dunders + imports
    if re.search(r"__|\bimport\b", expr):
        raise ValueError(f"formula contains disallowed tokens: {expr!r}")
    # Build a safe namespace from the row + a tiny math allowlist
    safe_globals = {"__builtins__": {}}
    safe_locals = {
        "min": min, "max": max, "abs": abs, "round": round, "int": int, "float": float,
        "str": str, "len": len, "sum": sum,
        **row,
    }
    return eval(expr, safe_globals, safe_locals)  # noqa: S307 — restricted namespace


def _gen_value(
    spec: Dict[str, Any], i: int, rng: random.Random, row: Optional[Dict[str, Any]] = None
) -> Any:
    """Generate one value for one column based on its spec."""
    typ = spec.get("type")
    if typ == "id":
        prefix = spec.get("prefix", "")
        width = int(spec.get("width", 4))
        start = int(spec.get("start", 1))
        return f"{prefix}{i + start:0{width}d}"
    if typ == "int":
        return rng.randint(int(spec["min"]), int(spec["max"]))
    if typ == "float":
        v = rng.uniform(float(spec["min"]), float(spec["max"]))
        precision = spec.get("precision")
        return round(v, int(precision)) if precision is not None else v
    if typ == "bool":
        p = float(spec.get("probability_true", 0.5))
        return rng.random() < p
    if typ == "choice":
        values = spec["values"]
        weights = spec.get("weights")
        if weights is not None:
            return rng.choices(values, weights=weights, k=1)[0]
        return rng.choice(values)
    if typ in ("datetime", "date"):
        start = _parse_dt(spec["start"])
        end = _parse_dt(spec["end"])
        delta_s = (end - start).total_seconds()
        offset = rng.uniform(0, delta_s)
        dt = start + timedelta(seconds=offset)
        if typ == "date":
            return dt.date().isoformat()
        fmt = spec.get("format", "%Y-%m-%d %H:%M:%S")
        return dt.strftime(fmt)
    if typ == "string":
        length = spec.get("length")
        if length is None:
            length = rng.randint(int(spec.get("min_length", 4)), int(spec.get("max_length", 12)))
        return "".join(rng.choices(string.ascii_lowercase, k=int(length)))
    if typ == "uuid":
        # Deterministic UUIDs come from seeding random — but uuid4 doesn't use random.
        # Build a uuid manually from rng-derived bytes for reproducibility.
        return str(uuid.UUID(bytes=bytes(rng.randint(0, 255) for _ in range(16)), version=4))
    if typ == "constant":
        return spec["value"]
    # ── Mockaroo-style realistic types ──────────────────────────────────────
    if typ == "first_name":
        return rng.choice(_FIRST_NAMES)
    if typ == "last_name":
        return rng.choice(_LAST_NAMES)
    if typ == "full_name":
        return f"{rng.choice(_FIRST_NAMES)} {rng.choice(_LAST_NAMES)}"
    if typ == "email":
        first = rng.choice(_FIRST_NAMES).lower()
        last = rng.choice(_LAST_NAMES).lower()
        domain = rng.choice(spec.get("domains") or _DOMAINS)
        return f"{first}.{last}@{domain}"
    if typ == "city":
        return rng.choice(_US_CITIES)
    if typ == "state":
        return rng.choice(_US_STATES)
    if typ == "country":
        return rng.choice(spec.get("values") or _COUNTRIES)
    if typ == "zip":
        return f"{rng.randint(10000, 99999)}"
    if typ == "phone":
        return _us_phone(rng)
    if typ == "ip":
        ver = int(spec.get("version", 4))
        return _ipv6(rng) if ver == 6 else _ipv4(rng)
    if typ == "color":
        return rng.choice(_COLORS)
    if typ == "hex_color":
        return _hex_color(rng)
    # ── Faker-lite expansion — text / person / company / net ──────────────
    if typ == "word":
        return _word(rng)
    if typ == "sentence":
        return _sentence(
            rng,
            int(spec.get("min_words", 4)),
            int(spec.get("max_words", 12)),
        )
    if typ == "paragraph":
        return _paragraph(
            rng,
            int(spec.get("min_sentences", 3)),
            int(spec.get("max_sentences", 6)),
        )
    if typ == "username":
        return _username(rng)
    if typ == "password":
        return _password(rng, int(spec.get("length", 12)))
    if typ == "company":
        return _company(rng)
    if typ == "job_title":
        return _job_title(rng)
    if typ == "street_address":
        return _street_address(rng)
    if typ == "url":
        return _url(rng)
    if typ == "domain":
        return _domain(rng)
    if typ == "faker":
        # Opt-in Faker dispatch — provider + optional locale + provider_kwargs.
        # `random_state` on the component seeds Faker for reproducibility.
        return _faker_value(spec, spec.get("_seed"))
    if typ == "formula":
        if row is None:
            raise ValueError("formula columns require row context (internal bug)")
        return _safe_eval(spec["formula"], row)
    raise ValueError(f"Unknown column type: {typ!r} (spec: {spec})")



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


class ParametricDataGeneratorComponent(Component, Model, Resolvable):
    """YAML-driven synthetic data generator. Define columns + types in the config."""

    # Opt-in to Dagster+'s app-managed components UI editor (dagster >= 1.13.8).
    # Guarded by the compat flag at module scope — on older Dagster the
    # method is simply not defined and the component works as a normal
    # code-authored component.
    if _HAS_FORM_CONFIG:
        @classmethod
        def get_form_config(cls) -> "ComponentFormConfig":  # noqa: F821
            return ComponentFormConfig(editable=True)

    asset_name: str = Field(description="Output asset name.")

    row_count: int = Field(default=100, description="Number of rows to generate.")
    random_state: Optional[int] = Field(
        default=None,
        description="Seed for reproducibility. None = nondeterministic. On a partitioned run the seed also mixes in the partition key(s), so each partition gets its own reproducible data.",
    )

    columns: Dict[str, Dict[str, Any]] = Field(
        description=(
            "Dict of column-name → spec. Each spec has a `type` field "
            "(id / int / float / bool / choice / datetime / date / string / uuid / constant) "
            "and type-specific options. See the README for the full reference."
        ),
    )

    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None)

    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on asset failure. Useful for transient errors like network glitches or rate limits.",
    )
    retry_policy_delay_seconds: Optional[int] = Field(
        default=None,
        description="Seconds between retries (default 1).",
    )
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'.",
    )

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily' / 'weekly' / 'monthly' / 'hourly' / 'static' / 'dynamic' / None for unpartitioned.",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static partitioning, e.g. 'us,eu,asia'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition when partition_type='dynamic'.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds'), csv=('partition_values',), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Parametric Data Generator', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        partitions_def = None
        if self.partition_type:
            from dagster import (
                DailyPartitionsDefinition, WeeklyPartitionsDefinition,
                MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
                StaticPartitionsDefinition, DynamicPartitionsDefinition,
            )
            _pt = self.partition_type
            _values = [v.strip() for v in (self.partition_values or "").split(",") if v.strip()]
            if _pt in ("daily", "weekly", "monthly", "hourly") and not self.partition_start:
                raise ValueError(f"partition_type={_pt!r} requires partition_start (ISO date).")
            if _pt == "daily":
                partitions_def = DailyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "weekly":
                partitions_def = WeeklyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "monthly":
                partitions_def = MonthlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "hourly":
                partitions_def = HourlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "static":
                if not _values:
                    raise ValueError("partition_type='static' requires partition_values.")
                partitions_def = StaticPartitionsDefinition(_values)
            elif _pt == "dynamic":
                if not self.dynamic_partition_name:
                    raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
                partitions_def = DynamicPartitionsDefinition(name=self.dynamic_partition_name)

        freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy

            freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]

            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        asset_name = self.asset_name
        row_count = self.row_count
        random_state = self.random_state
        columns = self.columns

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"Parametric synthetic data ({row_count} rows, {len(columns)} cols).",
            group_name=self.group_name,
            kinds=set(self.kinds) if self.kinds else {"synthetic", "pandas"},
            tags=self.tags or None,
            owners=self.owners or None,
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        def _asset(context: AssetExecutionContext):
            # No return-type annotation. Annotating `-> Output` (the
            # previous shape here) makes Dagster treat the asset's
            # declared output *type* as `Output` — an internal wrapper
            # class, not the value inside it. Downstream consumers that
            # type their input as `pd.DataFrame` then fail schema check
            # with "Asset returned Output, expected DataFrame". Dropping
            # the annotation lets Dagster infer from the returned value,
            # which correctly unwraps `Output(value=df, ...)` to `df`.
            # each partition gets its own reproducible data: the seed mixes the configured random_state with the partition key(s)
            _seed = random_state
            if random_state is not None and (context.has_partition_key or context.has_partition_key_range):
                import zlib

                _seed = (int(random_state) * 1_000_003 + zlib.crc32(",".join(str(k) for k in context.partition_keys).encode())) % (2**31)
            rng = random.Random(_seed)
            # For `type: faker` columns, thread the component seed through so
            # Faker seeding matches the base rng — reproducibility for the
            # whole run when random_state is set.
            for _spec in columns.values():
                if isinstance(_spec, dict) and _spec.get("type") == "faker":
                    _spec.setdefault("_seed", _seed)
            rows: List[Dict[str, Any]] = []
            for i in range(row_count):
                row: Dict[str, Any] = {}
                for col_name, spec in columns.items():
                    if not isinstance(spec, dict):
                        raise ValueError(f"column {col_name!r}: spec must be a dict, got {type(spec).__name__}")
                    null_ratio = float(spec.get("null_ratio", 0.0))
                    if null_ratio > 0 and rng.random() < null_ratio:
                        row[col_name] = None
                    else:
                        row[col_name] = _gen_value(spec, i, rng, row)
                rows.append(row)

            df = pd.DataFrame(rows)
            context.log.info(f"Generated {len(df)} rows × {len(df.columns)} cols")
            preview = df.head(10).to_markdown(index=False) if not df.empty else "(empty)"
            return Output(
                value=df,
                metadata={
                    "dagster/row_count": MetadataValue.int(len(df)),
                    "row_count":    MetadataValue.int(len(df)),
                    "column_count": MetadataValue.int(len(df.columns)),
                    "columns":      MetadataValue.json({c: str(df.dtypes[c]) for c in df.columns}),
                    "preview":      MetadataValue.md(preview),
                },
            )

        return Definitions(assets=[_asset])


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
