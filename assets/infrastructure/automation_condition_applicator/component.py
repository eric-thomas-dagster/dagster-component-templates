"""Automation Condition Applicator.

Broadly apply Dagster AutomationConditions to many assets at once via selection
rules — without rewriting each asset's defs.yaml. Supports fall-through
priority (CSS-specificity-like) and preserves anything already set explicitly
upstream.

Why this exists:

Dagster lets you set ONE `automation_condition` per asset. Customers with
hundreds of assets typically want to set this BROADLY ("everything tagged
`tier=gold` runs daily at 9am") but also override NARROWLY for special cases
("but `critical_metrics` runs every 5 min"). Doing this per-asset means
editing every defs.yaml; doing it via this component centralizes the rules.

Five rule shapes supported:

1. **Cron string** — `cron: "0 9 * * *"` → `on_cron(cron)`
   With optional `ignore_selection` / `allow_selection` for the daily+monthly
   mix pattern (see README). Preset rules take the same two fields, e.g.
   `preset: eager` + `allow_selection` -> `eager().allow(...)`.

2. **Preset** — `preset: eager` / `any_downstream_conditions` / `on_missing` /
   `on_deploy_if_code_changed` / `eager_fill_missing` — the named
   AutomationCondition factory methods, plus six synthetic composites:
   `on_deploy_if_code_changed` fires exactly once per deploy for assets whose
   `code_version` changed (great for "run changed dbt models immediately
   after deploy"); `eager_fill_missing` is `eager()` plus a safe one-time
   backfill of the latest missing partition, for turning automation on for a
   graph that already has its upstream data (bare `eager()` only reacts to
   changes AFTER its first evaluation, so it would otherwise leave an
   already-fed graph unbuilt until the next new event).

   Four more synthetic presets mirror Airflow trigger rules (dependency-completion-based,
   not cron-based): `all_upstream_done` (Airflow's `all_done` — run once every dependency
   finishes, success or failure, don't care which); `any_upstream_failed` (Airflow's
   `one_failed` — run once any dependency's latest execution failed); `none_failed_min_one_success`
   (run when a dependency updates, provided none is currently in a failed state);
   `any_of_updated` (an alias for Dagster's own `any_deps_updated()`). Each fires once per
   event via `.newly_true()` rather than re-requesting on every tick while the underlying
   state stays true.

3. **Wait for dependencies since a cron tick** —
   `all_deps_updated_since_cron: "0 9 * * *"` → `all_deps_updated_since_cron(cron)
   & ~any_deps_in_progress() & ~in_progress()`. How an asset waits for work it
   doesn't own (a job outside Dagster's control) without hand-written polling:
   hold until every dependency has reported an update since the tick, then
   run once.

4. **Derive from upstreams** — `derive_from_upstreams: true` + `strategy:
   most_frequent | least_frequent`. Walks each asset's dependencies, finds
   their cron schedules / freshness policies, and generates the right
   `on_cron(...)` + ignore/allow combination automatically. Handles the
   "3 daily upstreams + 1 monthly" case the Dagster skill described.

5. **Python escape hatch** — `python: "module.path:function_name"` — for
   anything the four shapes above can't express.

One modifier composes with any of the five shapes: `require_blocking_checks_passed: true`
ANDs `all_deps_blocking_checks_passed()` onto the condition — for gating
downstream work on upstream data-quality checks, not just upstream freshness.

Fall-through semantics:

Rules are evaluated TOP TO BOTTOM. The first rule whose `selection` matches
an asset wins — narrow rules listed first, broad catch-alls last. Assets that
already have `automation_condition` set explicitly (by their own component)
are preserved if `preserve_existing: true` (default).

This is the same "first match wins" pattern as CSS selectors with
`preserve_existing` acting like `!important` on per-asset settings.

How to wire it in (`definitions.py`) — one line:

    ```python
    from dagster_community_components import defs_with_automation_rules

    defs = defs_with_automation_rules(__file__)
    ```

That helper loads the defs folder, walks it for any
`AutomationConditionApplicatorComponent` YAML, and applies their rules to the
merged Definitions. Without this wiring the component is a no-op — Dagster
components can't post-process other components' output via `build_defs` alone.

Binary choice — which shape do you need?

| Need | Use |
|---|---|
| Apply ONE `AutomationCondition` per asset selection ("everything tagged X gets `eager`") | Built-in `dagster.DefsFolderComponent` with `post_processing.assets[].attributes.automation_condition`. Zero custom code. |
| Fall-through rules, `derive_from_upstreams` (6 strategies), `tiered` / `staggered`, `business_hours_only`, `min_interval_minutes`, `python:` escape hatch | This component + one-line `defs_with_automation_rules(__file__)` in `definitions.py`. |

The built-in shape can't express fall-through or upstream-derivation because
post-processing overlays are static attribute writes. That's what this
component adds on top.
"""

from typing import Any, Dict, List, Optional

import contextvars
import dagster as dg
from pydantic import Field


# BEGIN calendar-condition helpers (inlined per component; kept identical in
# automation_condition_applicator -- see its tests/test_calendar_block_drift.py)
_CALENDAR_CONDITIONS = ("last_day_of_month", "last_business_day_of_month", "first_business_day_of_month")
_CALENDAR_WEEKDAYS = {"mon": 0, "tue": 1, "wed": 2, "thu": 3, "fri": 4, "sat": 5, "sun": 6}
_CALENDAR_WEEKDAY_FULL = {
    "monday": "mon", "tuesday": "tue", "wednesday": "wed", "thursday": "thu",
    "friday": "fri", "saturday": "sat", "sunday": "sun",
}
# Same calendar vocabulary as the run_window_only_on field of the run-window asset components
# (the original three *_of_month names stay accepted).
_CALENDAR_ALIASES = {
    "last_day_of_month": "month_end",
    "last_business_day_of_month": "last_business_day",
    "first_business_day_of_month": "first_business_day",
}
_CALENDAR_NAMED = frozenset(
    {"month_start", "month_end", "first_business_day", "last_business_day", "business_day",
     "weekend", "holiday"} | set(_CALENDAR_WEEKDAYS)
)
_CALENDAR_VOCABULARY = (
    "last_day_of_month, last_business_day_of_month, first_business_day_of_month, month_start, "
    "month_end, first_business_day, last_business_day, business_day, weekend, holiday, "
    "mon..sun (or monday..sunday), day_of_month:N (1..31, or -1..-31 from the month end; "
    "-1 = last day)"
)


def _normalize_calendar_condition(condition: str) -> str:
    key = condition.strip().lower()
    key = _CALENDAR_WEEKDAY_FULL.get(key, key)
    key = _CALENDAR_ALIASES.get(key, key)
    if key.startswith("day_of_month:"):
        key = "day_of_month:" + key.split(":", 1)[1].strip()
    return key


def _assert_valid_calendar_condition(condition: str) -> None:
    key = _normalize_calendar_condition(condition)
    if key in _CALENDAR_NAMED:
        return
    if key.startswith("day_of_month:"):
        try:
            n = int(key.split(":", 1)[1])
        except ValueError:
            n = 0
        if n != 0 and -31 <= n <= 31:
            return
        raise ValueError(
            f"calendar_condition={condition!r}: day_of_month:N needs N in 1..31 or -1..-31 "
            f"(-1 = last day of the month)."
        )
    raise ValueError(f"calendar_condition must be one of: {_CALENDAR_VOCABULARY}; got {condition!r}.")


def _load_holiday_calendar(name: str, years):
    """Build the holiday calendar named by holiday_calendar via the optional `holidays` package
    (imported lazily): an ISO country code with an optional subdivision ('US', 'DE-BY',
    'GB-ENG'; subdivision matched case-insensitively) or a financial market ('NYSE'). Raises
    ImportError if the package is missing, ValueError for an unknown code."""
    import holidays as _holidays_pkg

    code, _, subdiv = name.strip().partition("-")
    code, subdiv = code.strip().upper(), (subdiv.strip() or None)
    if code in _holidays_pkg.list_supported_financial():
        if subdiv:
            raise ValueError(f"holiday_calendar={name!r}: financial market calendars take no subdivision.")
        return _holidays_pkg.financial_holidays(code, years=years)
    countries = _holidays_pkg.list_supported_countries()
    if code not in countries:
        raise ValueError(
            f"holiday_calendar={name!r}: unknown country/market code {code!r} -- use an ISO "
            f"country code with an optional subdivision (e.g. 'US', 'DE-BY', 'GB-ENG') or a "
            f"financial market (e.g. 'NYSE')."
        )
    if subdiv:
        by_upper = {s.upper(): s for s in countries[code]}
        if subdiv.upper() not in by_upper:
            raise ValueError(
                f"holiday_calendar={name!r}: unknown subdivision {subdiv!r} for {code}; "
                f"known: {', '.join(countries[code])}."
            )
        subdiv = by_upper[subdiv.upper()]
    return _holidays_pkg.country_holidays(code, subdiv=subdiv, years=years)


def _holiday_set(day, holidays=None, holiday_calendar=None) -> set:
    """ISO date strings counted as holidays around `day` (its year, and the next or previous one
    near New Year): `holidays` plus the named calendar's dates. A calendar that fails at tick time (package missing, unknown code) is skipped and
    only the explicit dates are used -- never fails the tick."""
    result = {str(h).strip() for h in (holidays or [])}
    if holiday_calendar:
        try:
            from datetime import timedelta as _td
            cal = _load_holiday_calendar(holiday_calendar, sorted({(day + _td(days=n)).year for n in (-15, 0, 15)}))
            result.update(d.isoformat() for d in cal.keys())
        except Exception:
            pass
    return result


_MOVES = ("next", "previous")
_NOT_MOVABLE = ("first_business_day", "last_business_day", "business_day", "weekend", "holiday")


def _assert_valid_move(move, condition) -> None:
    """move_to_business_day: 'next' or 'previous', with a calendar_condition that names a day."""
    if move is None:
        return
    if move not in _MOVES:
        raise ValueError(f"move_to_business_day must be 'next' or 'previous'; got {move!r}.")
    if not condition:
        raise ValueError(
            "move_to_business_day needs calendar_condition to name the day that moves, e.g. 'day_of_month:15'."
        )
    if _normalize_calendar_condition(condition) in _NOT_MOVABLE:
        raise ValueError(
            f"move_to_business_day has no effect with calendar_condition={condition!r}: use it with "
            "'day_of_month:N', 'month_start', 'month_end' or a weekday ('mon'..'sun')."
        )


def _calendar_day_matches(condition: str, day, holiday_set=None, move=None) -> bool:
    """_calendar_condition_matches, with move_to_business_day: a matching day that is a weekend day
    or holiday counts on the next (or previous) business day instead."""
    if not move:
        return _calendar_condition_matches(condition, day, holiday_set)
    from datetime import timedelta as _td

    def _is_business(d) -> bool:
        return _calendar_condition_matches("business_day", d, holiday_set)

    if not _is_business(day):
        return False
    step, d = _td(days=-1 if move == "next" else 1), day
    for _ in range(31):  # this day, then the closed days right before (or after) it
        if _calendar_condition_matches(condition, d, holiday_set):
            return True
        d += step
        if _is_business(d):
            return False
    return False


def _calendar_condition_matches(condition: str, day, holiday_set=None) -> bool:
    """`day` is a datetime.date (the tick's own scheduled_execution_time date). 'business day' is
    Mon-Fri and, when holiday_set is non-empty (holidays / holiday_calendar), not a holiday;
    with no holidays it is plain Mon-Fri (weekday() < 5), exactly as before."""
    import calendar as _calendar_mod

    holiday_set = holiday_set or set()

    def _is_business(d) -> bool:
        return d.weekday() < 5 and d.isoformat() not in holiday_set

    key = _normalize_calendar_condition(condition)
    days_in_month = _calendar_mod.monthrange(day.year, day.month)[1]

    if key == "month_end":
        return day.day == days_in_month
    if key == "month_start":
        return day.day == 1
    if key == "last_business_day":
        for n in range(days_in_month, 0, -1):  # walk back from month-end past Sat/Sun/holidays
            if _is_business(day.replace(day=n)):
                return day.day == n
        return False
    if key == "first_business_day":
        for n in range(1, days_in_month + 1):  # walk forward from the 1st past Sat/Sun/holidays
            if _is_business(day.replace(day=n)):
                return day.day == n
        return False
    if key == "business_day":
        return _is_business(day)
    if key == "weekend":
        return day.weekday() >= 5
    if key == "holiday":
        return day.isoformat() in holiday_set
    if key in _CALENDAR_WEEKDAYS:
        return day.weekday() == _CALENDAR_WEEKDAYS[key]
    if key.startswith("day_of_month:"):
        n = int(key.split(":", 1)[1])
        return day.day == (n if n > 0 else days_in_month + 1 + n)

    raise ValueError(f"unknown calendar_condition: {condition!r}")  # unreachable -- validated at model-validation time
# END calendar-condition helpers


_CRON_TICK_RULE_KEYS = ("cron", "all_deps_updated_since_cron", "any_deps_updated_since_cron", "cron_and_all_deps_updated")
CALENDAR_SENSOR_NAME = "automation_condition_applicator_calendar_sensor"


class _CalendarGate(dg.AutomationCondition):
    """True when the most recent tick of `cron` (at or before the evaluation time) fell on a
    day matching `calendar_condition` (cron_schedule's calendar vocabulary, holiday-aware).

    Gating on the tick's date rather than the evaluation time keeps a cron rule from firing
    late: a tick on a non-matching day stays false until the next tick, so a Saturday tick
    skipped by 'business_day' does not fire at midnight Monday. Arbitrary Python, so it is
    evaluated on the code server (apply_rules adds an AutomationConditionSensorDefinition with
    use_user_code_server=True for the gated assets)."""

    def __init__(self, calendar_condition, cron, cron_timezone="UTC", holidays=(), holiday_calendar=None, move_to_business_day=None):
        self.calendar_condition = calendar_condition
        self.move_to_business_day = move_to_business_day
        self.cron = cron
        self.cron_timezone = cron_timezone or "UTC"
        self.holidays = tuple(str(h).strip() for h in (holidays or ()))
        self.holiday_calendar = holiday_calendar

    @property
    def requires_cursor(self) -> bool:
        return False

    @property
    def name(self) -> str:
        return "calendar_condition"

    @property
    def description(self) -> str:
        extra = ""
        if self.holidays or self.holiday_calendar:
            extra = f", holidays={list(self.holidays)}, holiday_calendar={self.holiday_calendar!r}"
        if self.move_to_business_day:
            extra += f", moved to the {self.move_to_business_day} business day"
        return f"calendar_condition({self.calendar_condition!r}) on the latest tick of {self.cron!r} ({self.cron_timezone}){extra}"

    def latest_tick_day(self, when):
        from dagster._utils.schedules import reverse_cron_string_iterator

        tick = next(iter(reverse_cron_string_iterator(when.timestamp(), self.cron, self.cron_timezone)))
        return tick.date()

    def matches_at(self, when) -> bool:
        day = self.latest_tick_day(when)
        hs = _holiday_set(day, self.holidays, self.holiday_calendar) if (self.holidays or self.holiday_calendar) else None
        return _calendar_day_matches(self.calendar_condition, day, hs, self.move_to_business_day)

    def evaluate(self, context):
        if self.matches_at(context.evaluation_time):
            true_subset = context.candidate_subset
        else:
            true_subset = context.get_empty_subset()
        return dg.AutomationResult(context=context, true_subset=true_subset)


def _calendar_gate_for_rule(rule: dict) -> Optional["_CalendarGate"]:
    """The calendar gate a cron-tick rule asks for (calendar_condition / holidays /
    holiday_calendar), validated; None when the rule has no calendar_condition."""
    name = rule.get("name", "<unnamed>")
    cond = rule.get("calendar_condition")
    if not cond:
        if rule.get("holidays") or rule.get("holiday_calendar"):
            raise ValueError(f"rule {name!r}: holidays / holiday_calendar only affect calendar_condition -- set calendar_condition.")
        if rule.get("move_to_business_day"):
            raise ValueError(f"rule {name!r}: move_to_business_day needs calendar_condition to name the day that moves.")
        return None
    cron_key = next((k for k in _CRON_TICK_RULE_KEYS if rule.get(k)), None)
    if cron_key is None:
        raise ValueError(
            f"rule {name!r}: calendar_condition needs a cron tick to gate -- use it with 'cron', "
            "'all_deps_updated_since_cron', 'any_deps_updated_since_cron' or 'cron_and_all_deps_updated'."
        )
    _assert_valid_calendar_condition(cond)
    try:
        _assert_valid_move(rule.get("move_to_business_day"), cond)
    except ValueError as exc:
        raise ValueError(f"rule {name!r}: {exc}") from None
    hol = rule.get("holidays") or []
    if isinstance(hol, str):
        hol = [h.strip() for h in hol.split(",") if h.strip()]
    import datetime as _dt
    for h in hol:
        try:
            _dt.datetime.strptime(str(h).strip(), "%Y-%m-%d")
        except ValueError:
            raise ValueError(f"rule {name!r}: holidays: {h!r} is not an ISO 'YYYY-MM-DD' date.")
    if rule.get("holiday_calendar"):
        try:
            _load_holiday_calendar(rule["holiday_calendar"], [_dt.date.today().year])
        except ImportError:
            raise ValueError(
                f"rule {name!r}: holiday_calendar={rule['holiday_calendar']!r} needs the optional "
                "`holidays` package: pip install holidays (or list the dates in `holidays`)."
            )
    if _normalize_calendar_condition(cond) == "holiday" and not (hol or rule.get("holiday_calendar")):
        raise ValueError(f"rule {name!r}: calendar_condition='holiday' needs holidays and/or holiday_calendar.")
    return _CalendarGate(cond, rule[cron_key], rule.get("cron_timezone") or "UTC", hol, rule.get("holiday_calendar"), rule.get("move_to_business_day"))


def _contains_calendar_gate(condition) -> bool:
    if isinstance(condition, _CalendarGate):
        return True
    return any(_contains_calendar_gate(c) for c in (getattr(condition, "children", None) or []))


# --------------------------------------------------------------------------
# Rule application logic
# --------------------------------------------------------------------------


def _parse_selection(selection: Any):
    """Accept a string ('tag:key=value', 'group:foo', '*', etc.) OR an
    already-built AssetSelection."""
    if isinstance(selection, dg.AssetSelection):
        return selection
    if isinstance(selection, str):
        s = selection.strip()
        if s in ("*", "all"):
            return dg.AssetSelection.all()
        return dg.AssetSelection.from_string(s)
    raise ValueError(f"selection must be str or AssetSelection, got {type(selection).__name__}")


def _apply_dep_selection(condition: dg.AutomationCondition, rule: dict) -> dg.AutomationCondition:
    """Apply a rule's optional `ignore_selection` / `allow_selection` to a
    condition via `.ignore()` / `.allow()` (used by the `cron` and `preset`
    shapes). Both narrow every dependency-based sub-condition inside it."""
    ignore_sel = rule.get("ignore_selection")
    allow_sel = rule.get("allow_selection")
    if not ignore_sel and not allow_sel:
        return condition
    for field, sel, method_name in (
        ("ignore_selection", ignore_sel, "ignore"),
        ("allow_selection", allow_sel, "allow"),
    ):
        if not sel:
            continue
        method = getattr(condition, method_name, None)
        if method is None:
            raise ValueError(
                f"rule {rule.get('name', '<unnamed>')!r}: {field} is not supported for "
                f"{rule.get('preset') or 'this rule'!r} ({type(condition).__name__} has no "
                f".{method_name}()); use it with 'cron' or a dep-based preset such as 'eager'."
            )
        condition = method(_parse_selection(sel))
    return condition


def _dep_updated_since_last_run_terms(
    spec, rule_name: str, rule: Optional[dict] = None, defs=None, reset: Optional[dg.AutomationCondition] = None
) -> List[dg.AutomationCondition]:
    """One condition per dependency of the asset: updated since the asset was last requested, or,
    with `reset`, since that condition was last true. The rule's ignore_selection /
    allow_selection leave dependencies out."""
    dep_keys: List[dg.AssetKey] = []
    for dep in (spec.deps or []):
        key = dep if isinstance(dep, dg.AssetKey) else getattr(dep, "asset_key", None)
        if isinstance(key, dg.AssetKey):
            dep_keys.append(key)
    if not dep_keys:
        raise ValueError(f"{rule_name} requires at least one upstream dependency on this asset.")
    ignore_sel, allow_sel = (rule or {}).get("ignore_selection"), (rule or {}).get("allow_selection")
    if ignore_sel or allow_sel:
        graph = defs.resolve_asset_graph()
        ignored = _parse_selection(ignore_sel).resolve(graph) if ignore_sel else set()
        allowed = _parse_selection(allow_sel).resolve(graph) if allow_sel else set(dep_keys)
        dep_keys = [k for k in dep_keys if k in allowed and k not in ignored]
    updated = [dg.AutomationCondition.asset_matches(k, dg.AutomationCondition.newly_updated()) for k in dep_keys]
    return [u.since(reset) if reset is not None else u.since_last_handled() for u in updated]


def _build_condition_for_rule(
    rule: dict,
    spec: Any,  # AssetSpec or _SpecView — duck-typed (.key / .deps / .metadata / ...)
    defs: dg.Definitions,
    effective_crons: Optional[Dict[dg.AssetKey, str]] = None,
) -> Optional[dg.AutomationCondition]:
    """Build the AutomationCondition for a rule + a specific asset spec.

    `effective_crons` (asset key → cron string) carries the result of earlier
    rule passes in topological order so derive_from_upstreams sees each
    upstream's *post-rule* cadence, not its raw metadata.

    Returns None if the rule cannot yield a condition for this asset
    (e.g., derive_from_upstreams when no upstream has a cron) — caller
    falls through to the next rule.

    Rule shape (one of `python`, `preset`, `cron`, `derive_from_upstreams`
    is required, plus optional `label`, `business_hours_only`,
    `min_interval_minutes` modifiers).
    """
    condition: Optional[dg.AutomationCondition] = None

    # ---- Python escape hatch (universal — for anything YAML can't express)
    python_ref = rule.get("python")
    if python_ref:
        condition = _resolve_python_condition(python_ref, spec, defs)

    # ---- Preset shortcuts ------------------------------------------------
    elif rule.get("preset"):
        preset = rule["preset"]
        # Synthetic composite presets — not bare AutomationCondition methods.
        if preset == "on_deploy_if_code_changed":
            # Fire exactly once per deployment for assets whose code_version
            # changed. Common use case: run changed dbt models immediately
            # after a code deploy, without re-running unchanged ones.
            #   code_version_changed()  — asset's code_version differs from
            #                              the last materialization's version.
            #   .since_last_handled()   — only fire once per version bump;
            #                              subsequent ticks with the same
            #                              (unchanged) version stay idle.
            #   & ~in_progress()        — don't stack while one is running.
            condition = (
                dg.AutomationCondition.code_version_changed().since_last_handled()
                & ~dg.AutomationCondition.in_progress()
            )
        elif preset == "eager_fill_missing":
            # eager() alone only reacts to CHANGES after its first evaluation —
            # turning automation on for a graph that already has its upstream
            # data would leave everything unbuilt until the next new event.
            # The second clause is plain state, not an event: the latest
            # partition is missing, its dependencies already exist, nothing
            # is running, and the last attempt didn't fail.
            fill_missing = (
                dg.AutomationCondition.in_latest_time_window()
                & dg.AutomationCondition.missing()
                & ~dg.AutomationCondition.any_deps_missing()
                & ~dg.AutomationCondition.any_deps_in_progress()
                & ~dg.AutomationCondition.in_progress()
                & ~dg.AutomationCondition.execution_failed()
            )
            condition = dg.AutomationCondition.eager() | fill_missing
        elif preset == "all_upstream_done":
            # Airflow's `all_done` trigger rule: run once every dependency has finished --
            # regardless of whether it succeeded or failed. `.newly_true()` fires exactly
            # once on the tick this becomes true, instead of re-requesting every
            # subsequent tick while it stays true (no deps ever start again).
            condition = (
                (~dg.AutomationCondition.any_deps_in_progress()).newly_true()
                & ~dg.AutomationCondition.in_progress()
            )
        elif preset == "any_upstream_failed":
            # Airflow's `one_failed` trigger rule: run once any dependency's latest
            # execution failed. execution_failed() is sticky (stays true until that
            # dependency succeeds again) -- .newly_true() turns it into a one-shot fire
            # on the failure itself, not every tick afterward.
            condition = (
                dg.AutomationCondition.any_deps_match(dg.AutomationCondition.execution_failed()).newly_true()
                & ~dg.AutomationCondition.in_progress()
            )
        elif preset == "none_failed_min_one_success":
            # Airflow's `none_failed_min_one_success` trigger rule: run when a
            # dependency updates (any_deps_updated() is itself already edge-triggered --
            # true only since the previous tick), provided no dependency is currently in
            # a failed state.
            condition = (
                dg.AutomationCondition.any_deps_updated()
                & ~dg.AutomationCondition.any_deps_match(dg.AutomationCondition.execution_failed())
                & ~dg.AutomationCondition.in_progress()
            )
        elif preset == "any_of_updated":
            # Name alias for Dagster's own any_deps_updated() -- already edge-triggered,
            # the extra guard just matches the other trigger-rule presets' shape.
            condition = dg.AutomationCondition.any_deps_updated() & ~dg.AutomationCondition.in_progress()
        elif preset == "all_of_updated_since_last_run":
            # "Run when every listed upstream asset has updated since this asset last
            # ran" -- Airflow's implicit all-deps-updated join. VERIFIED LIVE that a
            # single since_last_handled() wrapped around the whole AND gives WRONG
            # results (never fires once upstreams update at different ticks, since the
            # AND-as-a-whole almost never becomes newly true in one single tick):
            #   (A.newly_updated() & B.newly_updated()).since_last_handled()  # WRONG
            # The correct construction applies since_last_handled() to EACH per-asset
            # term individually, then ANDs the already-sticky terms together, so a term
            # that became true on an earlier tick stays true until this asset actually
            # runs:
            #   A.newly_updated().since_last_handled() & B.newly_updated().since_last_handled()  # RIGHT
            # dg.AutomationCondition.all_deps_match(newly_updated().since_last_handled())
            # does NOT give the same result either (verified live: never fires) --
            # all_deps_match's inner condition isn't tracked independently per
            # dependency the way an explicit per-key asset_matches() term is. Needs the
            # asset's own dependency keys, not a deps-generic combinator.
            per_dep_terms = _dep_updated_since_last_run_terms(spec, "preset='all_of_updated_since_last_run'")
            all_updated = per_dep_terms[0]
            for term in per_dep_terms[1:]:
                all_updated = all_updated & term
            condition = all_updated & ~dg.AutomationCondition.in_progress()
        else:
            method = getattr(dg.AutomationCondition, preset, None)
            if method is None or not callable(method):
                raise ValueError(
                    f"preset={preset!r} is not a valid AutomationCondition factory "
                    f"(e.g. 'eager', 'any_downstream_conditions', 'on_missing', "
                    f"'on_deploy_if_code_changed')."
                )
            result = method()
            if not isinstance(result, dg.AutomationCondition):
                raise ValueError(
                    f"preset={preset!r} did not return an AutomationCondition (got {type(result).__name__})."
                )
            condition = result
        # allow_selection / ignore_selection scope which dependencies the
        # preset's dep-based sub-conditions (any_deps_updated, any_deps_missing,
        # ...) look at -- e.g. eager().allow(<upstream pipeline assets>) so an
        # asset that also reads a never-materialized external source still gets
        # requested when its other upstreams update.
        condition = _apply_dep_selection(condition, rule)

    # ---- Explicit cron ---------------------------------------------------
    elif rule.get("cron"):
        cron = rule["cron"]
        condition = _apply_dep_selection(
            dg.AutomationCondition.on_cron(cron, rule.get("cron_timezone") or "UTC"), rule
        )

    # ---- Derive from upstreams ------------------------------------------
    elif rule.get("derive_from_upstreams"):
        condition = _derive_condition_from_upstreams(
            spec,
            defs,
            strategy=rule.get("strategy", "most_frequent"),
            effective_crons=effective_crons or {},
            offset_minutes=rule.get("offset_minutes", 0),
        )

    # ---- Wait for every dependency since a cron tick, then run once ----
    elif rule.get("all_deps_updated_since_cron"):
        # How an asset waits for work it doesn't own (e.g. a job started
        # outside Dagster): hold until every dependency has reported an
        # update since the most recent cron tick, then fire exactly once.
        # ~any_deps_in_progress() / ~in_progress() are not optional here --
        # unlike on_cron (which Dagster itself dedupes per tick),
        # all_deps_updated_since_cron stays TRUE for the whole period
        # between ticks, so without these guards it would re-request on
        # every single automation-sensor evaluation while that's the case.
        condition = (
            dg.AutomationCondition.all_deps_updated_since_cron(
                rule["all_deps_updated_since_cron"], rule.get("cron_timezone") or "UTC"
            )
            & ~dg.AutomationCondition.any_deps_in_progress()
            & ~dg.AutomationCondition.in_progress()
        )
        condition = _apply_dep_selection(condition, rule)

    # ---- Any dependency updated since a cron tick (OR), then run once ----
    elif rule.get("any_deps_updated_since_cron"):
        # The OR counterpart of all_deps_updated_since_cron: fire once ANY
        # dependency has updated since the latest tick. cron_tick_passed(...)
        # .since_last_handled() makes it once per tick: it turns false when
        # this asset is requested and re-arms at the next tick.
        _cron = rule["any_deps_updated_since_cron"]
        _tz = rule.get("cron_timezone") or "UTC"
        condition = (
            dg.AutomationCondition.any_deps_match(
                dg.AutomationCondition.newly_updated().since(
                    dg.AutomationCondition.cron_tick_passed(_cron, _tz)
                )
                | dg.AutomationCondition.will_be_requested()
            ).with_label(f"any_deps_updated_since_cron({_cron}, {_tz})")
            & dg.AutomationCondition.cron_tick_passed(_cron, _tz).since_last_handled()
            & ~dg.AutomationCondition.in_progress()
        )
        condition = _apply_dep_selection(condition, rule)

    # ---- A cron tick AND an update of every dependency, in either order ----
    elif rule.get("cron_and_all_deps_updated"):
        # Both are counted since this asset was last requested, so an update that came
        # before the tick is kept for it (on_cron only counts updates after the tick), and a
        # late one runs the asset when it arrives. Each term is sticky on its own, for the
        # reason given at 'all_of_updated_since_last_run'.
        _cron = rule["cron_and_all_deps_updated"]
        _tz = rule.get("cron_timezone") or "UTC"
        _tick = dg.AutomationCondition.cron_tick_passed(_cron, _tz)
        condition = _tick.since_last_handled()
        _reset = None
        if rule.get("updates_reset_cron"):
            # A new period starts at this tick: what came before it, the cron tick included,
            # no longer counts. ~reset.since(tick), not tick.since(reset): when the daemon was
            # down and sees both ticks at once, since() lets its second argument win, and the
            # tick the asset waits for is the later of the two.
            _reset = dg.AutomationCondition.cron_tick_passed(rule["updates_reset_cron"], _tz)
            condition = condition & ~_reset.since(_tick)
        for term in _dep_updated_since_last_run_terms(spec, "cron_and_all_deps_updated", rule, defs, _reset):
            condition = condition & term
        condition = (condition & ~dg.AutomationCondition.in_progress()).with_label(
            f"cron_and_all_deps_updated({_cron}, {_tz})"
        )

    else:
        raise ValueError(
            f"rule {rule.get('name', '<unnamed>')!r}: must specify one of "
            "'python', 'preset', 'cron', 'all_deps_updated_since_cron', "
            "'any_deps_updated_since_cron', 'cron_and_all_deps_updated', or 'derive_from_upstreams'."
        )

    if condition is None:
        return None  # rule didn't yield (e.g. derive with no upstream crons)

    if rule.get("updates_reset_cron") and not rule.get("cron_and_all_deps_updated"):
        raise ValueError(
            f"rule {rule.get('name', '<unnamed>')!r}: updates_reset_cron only works with 'cron_and_all_deps_updated'."
        )

    # ---- Modifiers (apply to whatever condition we just built) ---------
    if rule.get("min_interval_minutes"):
        condition = _apply_min_interval(condition, int(rule["min_interval_minutes"]), rule)

    if rule.get("business_hours_only"):
        condition = _apply_business_hours(
            condition,
            hours=rule.get("business_hours", "9-17"),
            days=rule.get("business_days", "1-5"),
            rule_name=rule.get("name", "<unnamed>"),
        )

    gate = _calendar_gate_for_rule(rule)
    if gate is not None:
        condition = condition & gate

    if rule.get("require_blocking_checks_passed"):
        # Orthogonal to the rule shape above -- composes with any of them
        # (preset / cron / all_deps_updated_since_cron / derive_from_upstreams).
        condition = condition & dg.AutomationCondition.all_deps_blocking_checks_passed()

    # ---- Label override (auto-labels are descriptive but verbose) ------
    label = rule.get("label")
    if label:
        condition = condition.with_label(label)  # type: ignore[attr-defined]

    return condition


def _resolve_python_condition(ref: str, spec, defs):
    """Load an AutomationCondition from a 'module.path:function_name' reference.

    The referenced callable must return an `AutomationCondition`. It may take
    zero args, or one arg (the asset spec — useful for per-asset customization).
    """
    if ":" not in ref:
        raise ValueError(
            f"python ref must be 'module.path:function_name', got {ref!r}"
        )
    module_path, func_name = ref.rsplit(":", 1)
    module_path = module_path.strip()
    func_name = func_name.strip()

    import importlib
    import inspect

    try:
        mod = importlib.import_module(module_path)
    except ImportError as e:
        raise ValueError(
            f"python: cannot import module {module_path!r}: {e}"
        ) from e
    func = getattr(mod, func_name, None)
    if func is None:
        raise ValueError(
            f"python: module {module_path!r} has no attribute {func_name!r}"
        )
    if not callable(func):
        raise ValueError(f"python: {ref!r} is not callable")

    try:
        sig = inspect.signature(func)
        positional_params = [
            p
            for p in sig.parameters.values()
            if p.kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.POSITIONAL_ONLY)
            and p.default is inspect.Parameter.empty
        ]
        if len(positional_params) == 0:
            result = func()
        else:
            result = func(spec)
    except TypeError:
        # Mismatched signature — try the other shape
        try:
            result = func()
        except TypeError:
            result = func(spec)

    if not isinstance(result, dg.AutomationCondition):
        raise ValueError(
            f"python: {ref!r} returned {type(result).__name__}, expected AutomationCondition"
        )
    return result


def _apply_min_interval(
    condition: dg.AutomationCondition,
    min_minutes: int,
    rule: dict,
) -> dg.AutomationCondition:
    """Floor the condition's effective cron to a minimum interval.

    Replaces the inner cron with a coarser one if the original is faster.
    Requires the condition to have an extractable cron — non-cron strategies
    (any_dep_updated, all_deps_updated) raise.
    """
    inner_cron = _extract_cron_from_condition(condition)
    if inner_cron is None:
        raise ValueError(
            f"rule {rule.get('name', '<unnamed>')!r}: min_interval_minutes requires a "
            "cron-producing strategy (cron / derive_from_upstreams with most_frequent / "
            "least_frequent / tiered / staggered). Got non-cron condition."
        )
    current_seconds = _cron_period_seconds(inner_cron)
    if current_seconds >= min_minutes * 60:
        return condition  # already slower than floor
    return dg.AutomationCondition.on_cron(_cron_for_interval_minutes(min_minutes)).with_label(
        f"min_interval({min_minutes}min)"
    )


def _cron_for_interval_minutes(minutes: int) -> str:
    """Return a cron expression with period >= `minutes`. Uses sane round values.

    Supports: 5/10/15/20/30 minutely; 1/2/3/4/6/8/12 hourly; daily; weekly.
    """
    if minutes <= 0:
        raise ValueError(f"min_interval_minutes must be > 0, got {minutes}")
    if minutes < 60:
        # Pick the smallest divisor of 60 that's >= minutes
        for n in (5, 10, 15, 20, 30, 60):
            if n >= minutes:
                if n == 60:
                    return "0 * * * *"
                return f"*/{n} * * * *"
    hours, rem = divmod(minutes, 60)
    if rem > 0:
        hours += 1
    if hours <= 12:
        # Pick smallest divisor of 24 that's >= hours
        for h in (1, 2, 3, 4, 6, 8, 12, 24):
            if h >= hours:
                if h == 24:
                    return "0 0 * * *"
                return f"0 */{h} * * *"
    if hours <= 24:
        return "0 0 * * *"
    if hours <= 24 * 7:
        return "0 0 * * 0"  # weekly
    return "0 0 1 * *"  # monthly floor


def _apply_business_hours(
    condition: dg.AutomationCondition,
    hours: str,
    days: str,
    rule_name: str,
) -> dg.AutomationCondition:
    """Constrain the condition's cron to business hours and days.

    Supported: simple cron strategies whose cron has a single hour value.
    For tiered conditions (multiple inner crons), this raises with a clear
    error — use the python escape hatch instead.
    """
    inner_cron = _extract_cron_from_condition(condition)
    if inner_cron is None:
        raise ValueError(
            f"rule {rule_name!r}: business_hours_only requires a cron-producing strategy."
        )

    # Refuse for tiered (multi-cron) conditions — replacing one cron breaks the
    # tier composition. Users should compose business_hours_only at the cron
    # level, or use the python escape hatch.
    if _count_distinct_crons_in_condition(condition) > 1:
        raise ValueError(
            f"rule {rule_name!r}: business_hours_only doesn't compose with tiered "
            "strategies (multiple inner crons). Use `cron:` + `business_hours_only` "
            "directly, or write a custom condition via `python:`."
        )

    parts = inner_cron.split()
    if len(parts) != 5:
        raise ValueError(
            f"rule {rule_name!r}: business_hours_only got malformed cron {inner_cron!r}."
        )
    minute, hour, dom, month, dow = parts
    # Apply business-hour bounds: replace `*` hour with the range; replace `*` dow with weekdays.
    new_hour = hours if hour == "*" else hour
    new_dow = days if dow == "*" else dow
    new_cron = f"{minute} {new_hour} {dom} {month} {new_dow}"
    return dg.AutomationCondition.on_cron(new_cron).with_label(f"business_hours({new_cron})")


def _shift_cron(cron: str, offset_minutes: int) -> str:
    """Shift a fixed-time cron by offset_minutes. Rejects crosses-day-boundary
    or non-fixed-time crons with clear errors."""
    parts = cron.split()
    if len(parts) != 5:
        raise ValueError(f"staggered: cron must have 5 fields, got {cron!r}")
    minute, hour, dom, month, dow = parts
    if minute == "*" or hour == "*":
        raise ValueError(
            f"staggered: only fixed minute+hour crons (e.g. '0 6 * * *') can be shifted; "
            f"got {cron!r}. For finer-grained shifts, write an explicit cron."
        )
    try:
        m = int(minute)
        h = int(hour)
    except ValueError:
        raise ValueError(
            f"staggered: requires integer minute+hour, got {cron!r}"
        ) from None
    total = m + h * 60 + offset_minutes
    if not (0 <= total < 24 * 60):
        raise ValueError(
            f"staggered: offset of {offset_minutes}min from {cron!r} would cross a day boundary "
            "(total time would be < 0 or ≥ 24h). For cross-day offsets, write an explicit cron "
            "or use the python escape hatch."
        )
    new_h, new_m = divmod(total, 60)
    return f"{new_m} {new_h} {dom} {month} {dow}"


def _count_distinct_crons_in_condition(condition) -> int:
    """Count distinct cron_schedule strings across a condition's tree."""
    seen: set = set()

    def walk(c):
        if c is None:
            return
        cs = getattr(c, "cron_schedule", None)
        if isinstance(cs, str):
            seen.add(cs)
        for attr in ("trigger_condition", "reset_condition", "operand"):
            walk(getattr(c, attr, None))
        for op in getattr(c, "operands", None) or []:
            walk(op)

    walk(condition)
    return len(seen)


def _derive_condition_from_upstreams(
    spec,  # AssetSpec or _SpecView — duck-typed
    defs: dg.Definitions,
    strategy: str,
    effective_crons: Dict[dg.AssetKey, str],
    offset_minutes: int = 0,
) -> Optional[dg.AutomationCondition]:
    """Build an AutomationCondition by inspecting the cron schedules of upstream assets.

    `effective_crons` (asset_key → cron) lets us see each upstream's POST-RULE
    effective cadence rather than its raw metadata. Makes propagation work
    for chains of depth ≥ 2.

    `offset_minutes` only applies to `strategy: staggered` — shifts the derived
    cron by that many minutes (positive = later). Errors if it would cross
    a day boundary.

    strategy:
      - 'most_frequent': fire on the fastest upstream's cron; ignore slower deps.
        Use when slower deps are nice-to-have but shouldn't block.
      - 'least_frequent': fire on the slowest upstream's cron; require all deps.
        Use when downstream MUST see every dep's update before firing.
      - 'tiered': fire on the fastest upstream's cron, BUT on each slower tier's
        boundary, also wait for that tier. Per-tier `allow()` gating. The
        "daily-with-monthly-boundary" pattern.
      - 'staggered': like 'most_frequent', but shifts the derived cron by
        `offset_minutes`. Use to add a buffer after upstream completion.
      - 'any_dep_updated': no cron — fire whenever ANY upstream updates since
        the last fire. Event-driven; ignores upstream cron metadata entirely.
      - 'all_deps_updated': no cron — fire only when ALL upstreams have updated
        since the last fire. Strict join semantics; ignores upstream cron metadata.
    """
    # --- No-cron strategies: don't even walk upstream cron metadata --------
    if strategy == "any_dep_updated":
        cond = (
            dg.AutomationCondition.in_latest_time_window()
            & dg.AutomationCondition.any_deps_updated().since_last_handled()
            & ~dg.AutomationCondition.any_deps_in_progress()
        )
        return cond.with_label("any_dep_updated")  # type: ignore[attr-defined]

    if strategy == "all_deps_updated":
        # VERIFIED LIVE: all_deps_match(newly_updated()).since_last_handled() never
        # fires once upstreams update on different ticks -- since_last_handled()
        # wrapped around the combinator doesn't track each dependency independently.
        # Same fix as preset='all_of_updated_since_last_run' above: build the
        # per-dependency since_last_handled() term explicitly for each upstream key
        # and AND those together, which stays correct regardless of when each
        # upstream updates.
        dep_keys: List[dg.AssetKey] = []
        for dep in (spec.deps or []):
            if isinstance(dep, dg.AssetKey):
                dep_keys.append(dep)
            else:
                ak = getattr(dep, "asset_key", None)
                if isinstance(ak, dg.AssetKey):
                    dep_keys.append(ak)
        if not dep_keys:
            raise ValueError("strategy='all_deps_updated' requires at least one upstream dependency.")
        per_dep_terms = [
            dg.AutomationCondition.asset_matches(k, dg.AutomationCondition.newly_updated()).since_last_handled()
            for k in dep_keys
        ]
        all_updated = per_dep_terms[0]
        for term in per_dep_terms[1:]:
            all_updated = all_updated & term
        cond = (
            dg.AutomationCondition.in_latest_time_window()
            & all_updated
            & ~dg.AutomationCondition.any_deps_in_progress()
        )
        return cond.with_label("all_deps_updated")  # type: ignore[attr-defined]
    asset_graph = defs.resolve_asset_graph()
    upstream_deps = list(spec.deps) if spec.deps else []
    upstream_crons: List[tuple] = []  # (cron_str, asset_key)
    for dep in upstream_deps:
        # AssetSpec.deps yields AssetDep objects with an `.asset_key` of type AssetKey;
        # tolerate the rarer case of a bare AssetKey by checking type.
        if isinstance(dep, dg.AssetKey):
            dep_key = dep
        else:
            ak = getattr(dep, "asset_key", None)
            if not isinstance(ak, dg.AssetKey):
                continue
            dep_key = ak
        # Prefer the post-rule effective cron (propagation through chains);
        # fall back to the upstream's raw metadata/condition.
        cron = effective_crons.get(dep_key)
        if not cron:
            try:
                up_node = asset_graph.get(dep_key)
            except Exception:
                continue
            cron = _extract_cron_from_spec(up_node)
        if cron:
            upstream_crons.append((cron, dep_key))

    if not upstream_crons:
        return None  # nothing to derive from — caller falls through to next rule

    if strategy == "most_frequent":
        # Bucket by cron expression; ignore-list is everything NOT on the fastest cron.
        sorted_crons = sorted(upstream_crons, key=lambda x: _cron_period_seconds(x[0]))
        fastest_cron = sorted_crons[0][0]
        slow_keys = [k for c, k in sorted_crons if c != fastest_cron]
        cond = dg.AutomationCondition.on_cron(fastest_cron)
        if slow_keys:
            cond = cond.ignore(dg.AssetSelection.assets(*slow_keys))
        return cond

    if strategy == "least_frequent":
        sorted_crons = sorted(upstream_crons, key=lambda x: -_cron_period_seconds(x[0]))
        slowest_cron = sorted_crons[0][0]
        return dg.AutomationCondition.on_cron(slowest_cron)

    if strategy == "staggered":
        # Same as most_frequent but shifts the cron by offset_minutes.
        # Useful for pipeline pacing: fire 1 hour AFTER the upstream's daily tick.
        if offset_minutes == 0:
            raise ValueError(
                "strategy='staggered' requires offset_minutes > 0 (or use 'most_frequent')."
            )
        sorted_crons = sorted(upstream_crons, key=lambda x: _cron_period_seconds(x[0]))
        fastest_cron = sorted_crons[0][0]
        shifted_cron = _shift_cron(fastest_cron, offset_minutes)
        slow_keys = [k for c, k in sorted_crons if c != fastest_cron]
        cond = dg.AutomationCondition.on_cron(shifted_cron)
        if slow_keys:
            cond = cond.ignore(dg.AssetSelection.assets(*slow_keys))
        return cond.with_label(f"staggered({shifted_cron})")  # type: ignore[attr-defined]

    if strategy == "tiered":
        # Group upstreams by cron expression — each distinct cron is a "tier".
        # The fastest tier drives the firing cadence (cron_tick_passed).
        # Slower tiers add `allow`-gated all_deps_updated_since_cron checks —
        # they're checked on their own cron boundaries (e.g. on the 1st for
        # a monthly tier).
        from collections import defaultdict

        buckets: dict = defaultdict(list)
        for cron, key in upstream_crons:
            buckets[cron].append(key)

        # Single-tier degenerate case → fall back to plain on_cron.
        if len(buckets) == 1:
            only_cron = next(iter(buckets))
            return dg.AutomationCondition.on_cron(only_cron)

        sorted_tiers = sorted(buckets.items(), key=lambda kv: _cron_period_seconds(kv[0]))
        fastest_cron = sorted_tiers[0][0]
        slower_tiers = sorted_tiers[1:]
        slower_keys_union = [k for _, keys in slower_tiers for k in keys]

        # Build the ANDed condition matching the customer pattern:
        # in_latest_time_window
        # & cron_tick_passed(FAST).since_last_handled()
        # & all_deps_updated_since_cron(FAST).ignore(SLOW_UNION)
        # & all_deps_updated_since_cron(<each slower cron>).allow(<its keys>)
        slow_sel_union = dg.AssetSelection.assets(*slower_keys_union)
        cond = (
            dg.AutomationCondition.in_latest_time_window()
            & dg.AutomationCondition.cron_tick_passed(fastest_cron).since_last_handled()
            & dg.AutomationCondition.all_deps_updated_since_cron(fastest_cron).ignore(slow_sel_union)
        )
        for tier_cron, tier_keys in slower_tiers:
            tier_sel = dg.AssetSelection.assets(*tier_keys)
            cond = cond & dg.AutomationCondition.all_deps_updated_since_cron(tier_cron).allow(tier_sel)
        return cond.with_label(f"tiered_on_cron({fastest_cron})")

    raise ValueError(f"unknown strategy: {strategy!r}")


def _extract_cron_from_spec(spec) -> Optional[str]:
    """Pull a cron schedule from an AssetSpec/AssetGraphNode.

    Looks (in order): automation_condition.cron_schedule, freshness_policy.cron_schedule,
    metadata['cron_schedule'].
    """
    # AutomationCondition with cron_schedule attribute
    ac = getattr(spec, "automation_condition", None)
    if ac is not None and hasattr(ac, "cron_schedule"):
        cs = getattr(ac, "cron_schedule", None)
        if cs:
            return cs
    # FreshnessPolicy
    fp = getattr(spec, "freshness_policy", None)
    if fp is not None:
        cs = getattr(fp, "cron_schedule", None)
        if cs:
            return cs
    # metadata fallback
    md = getattr(spec, "metadata", None) or {}
    if isinstance(md, dict):
        cs = md.get("cron_schedule")
        if isinstance(cs, str):
            return cs
    return None


def _cron_period_seconds(cron: str) -> int:
    """Crude cron-period estimate for sorting. Coarse heuristic — good enough
    for the typical hourly/daily/weekly/monthly cases."""
    parts = cron.split()
    if len(parts) < 5:
        return 60  # malformed — treat as frequent
    minute, hour, dom, month, dow = parts[:5]
    if minute == "*":
        return 60
    if hour == "*":
        return 60 * 60
    if dom == "*" and dow == "*":
        return 24 * 60 * 60  # daily
    if dom == "*":
        return 7 * 24 * 60 * 60  # weekly (DOW set)
    if month == "*":
        return 30 * 24 * 60 * 60  # monthly (DOM set)
    return 365 * 24 * 60 * 60  # yearly


def _calendar_sensor_status(value) -> str:
    status = str(value or "RUNNING").strip().upper()
    if status not in ("RUNNING", "STOPPED"):
        raise ValueError(f"calendar_sensor_default_status must be 'RUNNING' or 'STOPPED'; got {value!r}.")
    return status


def apply_rules(
    defs: dg.Definitions,
    rules: List[dict],
    preserve_existing: bool = True,
    precedence: str = "first_match",
    calendar_sensor_default_status: str = "RUNNING",
) -> dg.Definitions:
    """Apply automation-condition rules to a Definitions. Returns a new Definitions.

    Rules are evaluated top-to-bottom. The `precedence` flag controls which
    match wins when multiple rules' selections overlap on an asset:

      - 'first_match' (default): the FIRST matching rule wins.
        Convention: list narrow rules first, broad catch-alls last.
        Example: `[{selection: "tag:critical", ...}, {selection: "*", ...}]`
        — critical-tag wins for those; "*" catches the rest.

      - 'last_match': the LAST matching rule wins.
        Convention: list defaults first, overrides later. Like CSS cascade
        or dbt's config layering.
        Example: `[{selection: "*", preset: eager}, {selection: "tag:critical", ...}]`
        — eager applies to everything, then critical-tag override wins.

    `preserve_existing=True` (default): assets with their own explicit
    automation_condition are skipped regardless of `precedence` — per-asset
    settings always win, like CSS !important.

    Cadence propagation: assets are processed in **topological order** so
    `derive_from_upstreams` sees each upstream's POST-RULE effective cadence,
    not its raw metadata. Chains of depth ≥ 2 work correctly.
    """
    if precedence not in ("first_match", "last_match"):
        raise ValueError(
            f"precedence must be 'first_match' or 'last_match', got {precedence!r}"
        )
    # Resolve selections to concrete asset-key sets up front (one pass).
    resolved_rules = []
    asset_graph = defs.resolve_asset_graph()
    for rule in rules:
        sel = _parse_selection(rule["selection"])
        try:
            matched = sel.resolve(asset_graph)
        except Exception:
            matched = set()
        resolved_rules.append((rule, matched))

    # Topological order: roots first, leaves last. Cadence propagates downstream.
    sorted_keys = asset_graph.toposorted_asset_keys

    # Effective-cron map: asset_key → cron string. Built incrementally as we
    # process each asset in topological order, so when we process a downstream,
    # its upstreams' effective crons are already populated.
    effective_crons: Dict[dg.AssetKey, str] = {}

    # Pre-populate effective_crons for unchanged roots (their existing crons propagate).
    for key in sorted_keys:
        try:
            node = asset_graph.get(key)
        except Exception:
            continue
        cron = _extract_cron_from_spec(node)
        if cron:
            effective_crons[key] = cron

    # Compute the AutomationCondition each asset will get, in topological order.
    asset_conditions: Dict[dg.AssetKey, dg.AutomationCondition] = {}
    for key in sorted_keys:
        try:
            node = asset_graph.get(key)
        except Exception:
            continue
        # preserve_existing → asset's own explicit condition wins; don't touch.
        if preserve_existing and getattr(node, "automation_condition", None) is not None:
            continue
        # Build a synthetic spec to pass to the rule (we want spec-shape access
        # but using the AssetGraphNode's view of deps + metadata).
        spec_view = _SpecView(node)
        # Iterate forward; with last_match we keep updating, with first_match we break.
        for rule, matched_keys in resolved_rules:
            if key not in matched_keys:
                continue
            condition = _build_condition_for_rule(rule, spec_view, defs, effective_crons)
            if condition is None:
                continue  # rule didn't yield (e.g. derive with no upstream crons) — fall through
            asset_conditions[key] = condition
            # Update effective_crons so DOWNSTREAM assets see this asset's new cadence.
            new_cron = _extract_cron_from_condition(condition)
            if new_cron:
                effective_crons[key] = new_cron
            if precedence == "first_match":
                break
            # else last_match: continue — let a later rule override

    # Single map pass — apply the pre-computed conditions.
    def transform(spec: dg.AssetSpec) -> dg.AssetSpec:
        cond = asset_conditions.get(spec.key)
        if cond is None:
            return spec
        return spec.replace_attributes(automation_condition=cond)

    # Definitions.map_asset_specs() rejects SourceAsset instances with
    # DagsterInvariantViolationError ("Can only map over AssetSpec or
    # AssetsDefinition"). The `selection` kwarg only scopes which
    # assets `func` runs on — it doesn't filter the iteration the
    # framework type-checks against, so passing selection didn't help.
    # Split the Definitions into (mappable, sources), transform the
    # mappable subset, reattach the sources untouched. Any project
    # that emits @observable_source_asset (snowflake_workspace's
    # streams / stages / alerts / openflow flows, etc.) lands here.
    sources = [a for a in (defs.assets or []) if isinstance(a, dg.SourceAsset)]
    mappable = [a for a in (defs.assets or []) if not isinstance(a, dg.SourceAsset)]

    if not mappable:
        return defs

    # Calendar-gated rules are arbitrary Python, which the daemon's default
    # automation sensor can't evaluate: give those assets their own sensor on
    # the code server (they then leave the default sensor's coverage).
    sensors = list(defs.sensors or [])
    gated_keys = [k for k, c in asset_conditions.items() if _contains_calendar_gate(c)]
    if gated_keys:
        # One sensor for the project: rules from another defs.yaml may have made it already.
        target = dg.AssetSelection.assets(*gated_keys)
        status = dg.DefaultSensorStatus(_calendar_sensor_status(calendar_sensor_default_status))
        for s in [s for s in sensors if getattr(s, "name", None) == CALENDAR_SENSOR_NAME]:
            sensors.remove(s)
            target = target | s.asset_selection
            if s.default_status == dg.DefaultSensorStatus.STOPPED:
                status = dg.DefaultSensorStatus.STOPPED
        sensors.append(
            dg.AutomationConditionSensorDefinition(
                CALENDAR_SENSOR_NAME,
                target=target,
                use_user_code_server=True,
                default_status=status,
            )
        )

    trimmed = dg.Definitions(
        assets=mappable,
        schedules=defs.schedules,
        sensors=sensors,
        jobs=defs.jobs,
        resources=defs.resources,
        executor=defs.executor,
        loggers=defs.loggers,
        asset_checks=defs.asset_checks,
    )
    transformed = trimmed.map_asset_specs(func=transform)

    if not sources:
        return transformed

    return dg.Definitions(
        assets=[*(transformed.assets or []), *sources],
        schedules=transformed.schedules,
        sensors=transformed.sensors,
        jobs=transformed.jobs,
        resources=transformed.resources,
        executor=transformed.executor,
        loggers=transformed.loggers,
        asset_checks=transformed.asset_checks,
    )


class _SpecView:
    """Thin adapter so _build_condition_for_rule can read .deps / .key / .metadata
    from an AssetGraphNode the same way it does from an AssetSpec."""

    def __init__(self, node):
        self._node = node
        self.key = node.key
        # parent_keys is a set of AssetKey — wrap as fake AssetDep-like objects
        self.deps = [_Dep(k) for k in node.parent_keys]
        self.metadata = getattr(node, "metadata", {}) or {}
        self.automation_condition = getattr(node, "automation_condition", None)
        self.freshness_policy = getattr(node, "freshness_policy", None)


class _Dep:
    def __init__(self, key):
        self.asset_key = key


def _extract_cron_from_condition(condition) -> Optional[str]:
    """Pull a cron string out of an AutomationCondition (recursing through wrappers).

    AutomationConditions nest in several shapes:
      - AndAutomationCondition / OrAutomationCondition → `.operands` list
      - SinceCondition → `.trigger_condition` + `.reset_condition`
      - AllDepsCondition / AnyDepsCondition / NotAutomationCondition → `.operand`
      - CronTickPassedCondition → has `.cron_schedule` directly
    We check the named attributes (cron-bearing leaf) first, then descend through
    every known wrapper relation.
    """
    if condition is None:
        return None
    cs = getattr(condition, "cron_schedule", None)
    if isinstance(cs, str):
        return cs

    # Descend through all known child-relation attributes
    for attr in ("trigger_condition", "reset_condition", "operand"):
        child = getattr(condition, attr, None)
        if child is not None:
            sub = _extract_cron_from_condition(child)
            if sub:
                return sub
    operands = getattr(condition, "operands", None) or []
    for op in operands:
        sub = _extract_cron_from_condition(op)
        if sub:
            return sub
    return None


# --------------------------------------------------------------------------
# Component
# --------------------------------------------------------------------------


class AutomationConditionApplicatorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Broadly apply AutomationConditions to many assets via fall-through rules.

    Without explicit wiring, this component is a NO-OP at load time (Dagster
    doesn't allow components to post-process other components' assets directly).
    To take effect, the user wires it in their `definitions.py` — one line:

        ```python
        from dagster_community_components import defs_with_automation_rules

        defs = defs_with_automation_rules(__file__)
        ```

    Or for custom-Python flexibility (build rules inline instead of YAML):

        ```python
        from dagster_community_components.assets.infrastructure.automation_condition_applicator.component import (
            apply_rules,
        )

        @definitions
        def defs():
            base = load_from_defs_folder(...)
            return apply_rules(base, rules=[
                {"selection": "tag:cadence=hourly", "cron": "0 * * * *"},
                {"selection": "*", "preset": "eager"},
            ])
        ```

    Example YAML config (fall-through priority — narrow first, broad last):

        ```yaml
        type: dagster_community_components.AutomationConditionApplicatorComponent
        attributes:
          preserve_existing: true
          rules:
            - name: critical_hourly
              selection: "tag:cadence=hourly"
              cron: "0 * * * *"

            - name: daily_gold
              selection: "group:gold"
              cron: "0 9 * * *"
              ignore_selection: "tag:tier=archive"

            - name: derive_for_silver
              selection: "group:silver"
              derive_from_upstreams: true
              strategy: most_frequent

            - name: wait_for_external_job
              selection: "key:lab_results_staging"
              all_deps_updated_since_cron: "30 18 * * 1-5"
              require_blocking_checks_passed: true

            - name: catchall_eager
              selection: "*"
              preset: eager_fill_missing
              require_blocking_checks_passed: true
        ```
    """

    preserve_existing: bool = Field(
        default=True,
        description=(
            "If true (default): assets that already have automation_condition set "
            "by their own component are NOT overwritten. Like CSS !important — "
            "explicit per-asset wins over broad rules."
        ),
    )

    precedence: str = Field(
        default="first_match",
        description=(
            "How overlapping rule selections resolve. "
            "'first_match' (default): list narrow rules first, broad catch-alls last — first match wins. "
            "'last_match': list defaults first, overrides later — like CSS cascade / dbt config layering, last match wins."
        ),
    )

    rules: List[Dict[str, Any]] = Field(
        description=(
            "Ordered list of rules. First selection-match wins (fall-through). Each "
            "rule has 'selection' + one of: 'cron' (with optional "
            "'ignore_selection'/'allow_selection'), 'preset' (also takes optional "
            "'ignore_selection'/'allow_selection', e.g. eager().allow(...)) (incl. "
            "'eager_fill_missing', and the trigger-rule presets 'all_upstream_done', "
            "'any_upstream_failed', 'none_failed_min_one_success', 'any_of_updated'), "
            "'all_deps_updated_since_cron' (wait for every dependency since a cron "
            "tick, then run once), 'any_deps_updated_since_cron' (run once when ANY "
            "dependency has updated since a cron tick), 'cron_and_all_deps_updated' (run once "
            "when a cron tick has passed AND every dependency has updated since the last run, "
            "in either order; with 'updates_reset_cron' only updates since that tick count, e.g. "
            "'0 0 * * *' for today's only), 'derive_from_upstreams: true' "
            "(+ optional 'strategy'), or 'python' (escape hatch). Any rule can also "
            "set 'require_blocking_checks_passed: true' to additionally gate on "
            "all_deps_blocking_checks_passed(). The four cron-tick shapes also take 'ignore_selection' / 'allow_selection', "
            "'cron_timezone' (default UTC) and 'calendar_condition' (+ optional "
            "'holidays' / 'holiday_calendar'; cron_schedule's vocabulary: "
            "business_day, last_business_day, month_end, mon..sun, day_of_month:N, "
            "holiday, ...), which gates the rule on the date of the cron's latest "
            "tick, and 'move_to_business_day' ('next' | 'previous': a day that is a weekend day or "
            "holiday moves to that business day; the cron must fire every day)."
        ),
    )

    if_not_applied: str = Field(
        default="warn",
        description=(
            "What build_defs does when the rules will not be applied, i.e. the project is "
            "not loaded through defs_with_automation_rules(__file__) and its definitions.py "
            "does not call .apply(...) / apply_rules: 'warn' (default: log a warning), "
            "'error' (fail the load, so `dg check defs` catches a project assembled without "
            "the wiring), or 'ignore'."
        ),
    )

    calendar_sensor_default_status: str = Field(
        default="RUNNING",
        description=(
            "Rules with calendar_condition are evaluated by their own sensor, "
            "'automation_condition_applicator_calendar_sensor'. 'RUNNING' (default) turns it on when the project is deployed; "
            "'STOPPED' leaves it off until someone turns it on, e.g. before a cutover. With several "
            "components in a project, one 'STOPPED' is enough."
        ),
    )

    def get_rules(self) -> List[Dict[str, Any]]:
        """Returned for use by the project-level helper."""
        return self.rules

    def get_preserve_existing(self) -> bool:
        return self.preserve_existing

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Automation Condition Applicator', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        # No-op by itself: Dagster's component framework doesn't let one
        # component post-process another's already-built Definitions, so
        # this component's rules only take effect via
        # defs_with_automation_rules(__file__) (or this component's own
        # .apply(defs)) from definitions.py. A real user hit exactly this
        # trap -- declared rules, nothing applied, no error anywhere to
        # explain why -- so warn loudly here rather than stay silent.
        # defs_with_automation_rules() sets _APPLYING_RULES while it loads
        # the defs folder: the rules ARE applied then, so the warning would
        # be a false alarm in every correctly wired project.
        # With the .apply(defs) / apply_rules flavor the load isn't marked, so
        # also look at the project's definitions.py before warning.
        if self.if_not_applied not in ("warn", "error", "ignore"):
            raise ValueError(f"if_not_applied must be 'warn', 'error' or 'ignore'; got {self.if_not_applied!r}.")
        if (
            self.rules
            and self.if_not_applied != "ignore"
            and not _APPLYING_RULES.get()
            and not _definitions_py_applies_rules(context)
        ):
            msg = (
                f"AutomationConditionApplicatorComponent has {len(self.rules)} rule(s) configured, "
                "but this component does nothing by itself -- it has no effect until something "
                "calls defs_with_automation_rules(__file__) (or this component's own "
                ".apply(defs)) from definitions.py. Without that wiring, every rule here is "
                "silently ignored and no automation_condition is ever applied. See this "
                "component's README for the one-line fix."
            )
            if self.if_not_applied == "error":
                raise ValueError(msg + " (if_not_applied: error)")
            import logging

            logging.getLogger(__name__).warning(msg)
        return dg.Definitions(assets=[])

    def apply(self, base_defs: dg.Definitions) -> dg.Definitions:
        """Convenience method: apply this component's rules to a Definitions."""
        return apply_rules(
            base_defs,
            self.rules,
            preserve_existing=self.preserve_existing,
            precedence=self.precedence,
            calendar_sensor_default_status=self.calendar_sensor_default_status,
        )


# --------------------------------------------------------------------------
# Helper — reduces the definitions.py wiring to one line
# --------------------------------------------------------------------------


# True while defs_with_automation_rules() is loading the defs folder, so the
# component's build_defs knows its rules will be applied and stays quiet.
_APPLYING_RULES: "contextvars.ContextVar[bool]" = contextvars.ContextVar(
    "automation_condition_applicator_applying_rules", default=False
)


def _definitions_py_applies_rules(context) -> bool:
    """True when the project's definitions.py (nearest one above this component's folder)
    applies rules itself -- calls .apply(...) or apply_rules -- the wiring flavor that the
    _APPLYING_RULES flag can't see. A definitions.py that only calls
    defs_with_automation_rules doesn't count: that call marks its own load, so reaching here
    means the project was loaded some other way."""
    from pathlib import Path as _Path

    start = getattr(context, "path", None)
    if start is None:
        return False
    try:
        here = _Path(start).resolve()
    except Exception:  # noqa: BLE001
        return False
    for folder in [here, *here.parents][:8]:
        candidate = folder / "definitions.py"
        if candidate.is_file():
            try:
                text = candidate.read_text(encoding="utf-8", errors="replace")
            except OSError:
                return False
            return "apply_rules" in text or ".apply(" in text
    return False


def defs_with_automation_rules(dunder_file: str) -> "dg.Definitions":
    """One-line replacement for ``load_from_defs_folder`` + applicator wiring.

    Use in ``definitions.py`` in place of the 3-line boilerplate:

        ```python
        # definitions.py
        from dagster_community_components import defs_with_automation_rules

        defs = defs_with_automation_rules(__file__)
        ```

    Under the hood:

    1. Loads the project's defs folder (same as ``load_from_defs_folder``).
    2. Walks the ``defs/`` tree for any ``defs.yaml`` whose ``type:`` is this
       applicator (or a subclass named ``…AutomationConditionApplicatorComponent``).
    3. Parses each applicator's YAML config and applies its rules in file-tree
       order, respecting each instance's own ``preserve_existing`` /
       ``precedence``.

    ``dunder_file`` should be the ``__file__`` of your ``definitions.py``.

    Why this exists (and why there's no folder-scoped drop-in variant):

    Dagster's component tree is built bottom-up — each component's
    ``build_defs`` runs in isolation, and the merge happens above every
    component. A component can't post-process the merged Definitions of its
    siblings without help from the project level. This helper is that help,
    in one line.

    For the SIMPLE case ("apply one AutomationCondition to a selection of
    assets in a folder"), you don't need this component at all — use
    ``dagster.DefsFolderComponent`` with its built-in ``post_processing:``
    block. See the component README for a comparison.
    """
    from pathlib import Path as _Path

    project_dir = _Path(dunder_file).parent
    token = _APPLYING_RULES.set(True)
    try:
        base = dg.load_from_defs_folder(path_within_project=project_dir)
    finally:
        _APPLYING_RULES.reset(token)
    for rules_cfg in _find_applicator_yaml_configs(project_dir):
        base = apply_rules(
            base,
            rules_cfg["rules"],
            preserve_existing=rules_cfg.get("preserve_existing", True),
            precedence=rules_cfg.get("precedence", "first_match"),
            calendar_sensor_default_status=rules_cfg.get("calendar_sensor_default_status", "RUNNING"),
        )
    return base


def _find_applicator_yaml_configs(project_dir):
    """Walk ``project_dir`` for ``defs.yaml`` files whose ``type:`` targets
    ``AutomationConditionApplicatorComponent``. Yield the resolved
    ``attributes:`` dict from each match, in filesystem-sorted order for
    determinism (and document order within a multi-document ``---`` file).

    Matches on suffix ``AutomationConditionApplicatorComponent`` so
    subclasses / re-exports resolve too.
    """
    import yaml as _yaml

    for defs_yaml in sorted(project_dir.rglob("defs.yaml")):
        # A defs.yaml may hold several component instances separated by
        # `---`; safe_load() raises on that, so read every document.
        try:
            docs = list(_yaml.safe_load_all(defs_yaml.read_text(encoding="utf-8")))
        except Exception:
            continue
        for raw in docs:
            if not isinstance(raw, dict):
                continue
            typ = raw.get("type") or ""
            if not typ.endswith("AutomationConditionApplicatorComponent"):
                continue
            attrs = raw.get("attributes") or {}
            rules = attrs.get("rules")
            if not rules:
                continue
            yield attrs
