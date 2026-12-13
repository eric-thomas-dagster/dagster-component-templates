"""Calendar run-window rules (run_window_only_on, run_window_holidays,
run_window_holiday_calendar, and the widened run_window_exclude_dates vocabulary) in this
component's inlined `# BEGIN run_window` block. The block is identical in every component that
has it (tests/test_run_window_drift.py); these are the same unit tests in each copy's own folder.
"""
import importlib.util
import pathlib
from datetime import datetime, timezone

import pytest

_COMPONENT_PY = pathlib.Path(__file__).resolve().parent.parent / "component.py"
_spec = importlib.util.spec_from_file_location("semantic_model_refresh_asset_run_window_calendar", _COMPONENT_PY)
assert _spec is not None and _spec.loader is not None
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)

SemanticModelRefreshAssetComponent = mod.SemanticModelRefreshAssetComponent


def _ts(y, m, d, hh=12, mm=0):
    return datetime(y, m, d, hh, mm, tzinfo=timezone.utc).timestamp()


ALL_DAY = "00:00-24:00 UTC"


# ---- acceptance ----
def test_only_on_last_business_day():
    # 2026-10-30 is a Friday and the last business day of Oct 2026 (31st is a Saturday)
    assert mod._is_in_run_window(_ts(2026, 10, 30), ALL_DAY, only_on=["last_business_day"]) is True
    assert mod._is_in_run_window(_ts(2026, 10, 29), ALL_DAY, only_on=["last_business_day"]) is False


def test_holidays_shift_last_business_day():
    # 2026-12-31 is a Thursday; declared a holiday, the last business day becomes 12-30
    hol = ["2026-12-31"]
    assert mod._is_in_run_window(_ts(2026, 12, 30), ALL_DAY, only_on=["last_business_day"], holidays=hol) is True
    assert mod._is_in_run_window(_ts(2026, 12, 31), ALL_DAY, only_on=["last_business_day"], holidays=hol) is False
    # without the holiday, 12-31 is the last business day (unchanged behaviour)
    assert mod._is_in_run_window(_ts(2026, 12, 31), ALL_DAY, only_on=["last_business_day"]) is True


def test_day_of_month_negative_counts_from_month_end():
    # Feb 2026 has 28 days: -1 = 28th, -2 = 27th
    assert mod._is_in_run_window(_ts(2026, 2, 27), ALL_DAY, only_on=["day_of_month:-2"]) is True
    assert mod._is_in_run_window(_ts(2026, 2, 28), ALL_DAY, only_on=["day_of_month:-2"]) is False
    assert mod._is_in_run_window(_ts(2026, 2, 28), ALL_DAY, only_on=["day_of_month:-1"]) is True
    assert mod._is_in_run_window(_ts(2026, 3, 15), ALL_DAY, only_on=["day_of_month:15"]) is True
    assert mod._is_in_run_window(_ts(2026, 2, 28), ALL_DAY, only_on=["day_of_month:31"]) is False


def test_exclude_wins_over_only_on():
    # 2026-01-31 is a Saturday: month_end, but excluded as weekend
    assert mod._is_in_run_window(_ts(2026, 1, 31), ALL_DAY, only_on=["month_end"], exclude_dates=["weekend"]) is False
    assert mod._is_in_run_window(_ts(2026, 1, 31), ALL_DAY, only_on=["month_end"]) is True
    # 2026-04-30 is a Thursday: month_end and not a weekend
    assert mod._is_in_run_window(_ts(2026, 4, 30), ALL_DAY, only_on=["month_end"], exclude_dates=["weekend"]) is True


# ---- vocabulary ----
def test_weekday_names_and_business_day():
    # 2026-12-14 is a Monday
    assert mod._is_in_run_window(_ts(2026, 12, 14), ALL_DAY, only_on=["mon"]) is True
    assert mod._is_in_run_window(_ts(2026, 12, 14), ALL_DAY, only_on=["Monday"]) is True
    assert mod._is_in_run_window(_ts(2026, 12, 15), ALL_DAY, only_on=["mon", "wed"]) is False
    assert mod._is_in_run_window(_ts(2026, 12, 14), ALL_DAY, only_on=["business_day"]) is True
    assert mod._is_in_run_window(_ts(2026, 12, 13), ALL_DAY, only_on=["business_day"]) is False
    assert mod._is_in_run_window(_ts(2026, 12, 14), ALL_DAY, only_on=["business_day"], holidays=["2026-12-14"]) is False


def test_holiday_rule_and_iso_date_in_only_on():
    hol = ["2026-12-24"]
    assert mod._is_in_run_window(_ts(2026, 12, 24), ALL_DAY, exclude_dates=["holiday"], holidays=hol) is False
    assert mod._is_in_run_window(_ts(2026, 12, 23), ALL_DAY, exclude_dates=["holiday"], holidays=hol) is True
    assert mod._is_in_run_window(_ts(2026, 12, 24), ALL_DAY, only_on=["holiday"], holidays=hol) is True
    assert mod._is_in_run_window(_ts(2026, 7, 1), ALL_DAY, only_on=["2026-07-01"]) is True
    assert mod._is_in_run_window(_ts(2026, 7, 2), ALL_DAY, only_on=["2026-07-01"]) is False


def test_first_business_day_skips_holidays():
    # 2026-01-01 (Thu) is a holiday -> first business day is Fri 01-02
    assert mod._is_in_run_window(_ts(2026, 1, 1), ALL_DAY, only_on=["first_business_day"]) is True
    hol = ["2026-01-01"]
    assert mod._is_in_run_window(_ts(2026, 1, 1), ALL_DAY, only_on=["first_business_day"], holidays=hol) is False
    assert mod._is_in_run_window(_ts(2026, 1, 2), ALL_DAY, only_on=["first_business_day"], holidays=hol) is True


def test_only_on_judged_in_run_window_timezone():
    # 2026-10-30 23:30 UTC is already 2026-10-31 (a Saturday) in Berlin
    ts = _ts(2026, 10, 30, 23, 30)
    assert mod._is_in_run_window(ts, "00:00-24:00 UTC", only_on=["last_business_day"]) is True
    assert mod._is_in_run_window(ts, "00:00-24:00 Europe/Berlin", only_on=["last_business_day"]) is False


def test_only_on_still_respects_the_hours():
    assert mod._is_in_run_window(_ts(2026, 10, 30, 3), "09:00-17:00 UTC", only_on=["last_business_day"]) is False
    assert mod._is_in_run_window(_ts(2026, 10, 30, 10), "09:00-17:00 UTC", only_on=["last_business_day"]) is True


def test_existing_named_exclude_rules_unchanged():
    assert mod._is_in_run_window(_ts(2026, 1, 30), ALL_DAY, exclude_dates=["last_business_day"]) is False
    assert mod._is_in_run_window(_ts(2026, 1, 29), ALL_DAY, exclude_dates=["last_business_day"]) is True
    assert mod._is_in_run_window(_ts(2026, 3, 2), ALL_DAY, exclude_dates=["first_business_day"]) is False
    assert mod._is_in_run_window(_ts(2026, 3, 1), ALL_DAY, exclude_dates=["month_start"]) is False
    assert mod._is_in_run_window(_ts(2026, 2, 28), ALL_DAY, exclude_dates=["month_end"]) is False
    assert mod._is_in_run_window(_ts(2026, 2, 28), ALL_DAY, exclude_dates=["weekend"]) is False


# ---- run_window unset: only_on implies a whole-day UTC window ----
def test_closed_when_nothing_set_is_never_closed():
    assert mod._run_window_closed(_ts(2026, 10, 29), None) is False


def test_exclude_and_holidays_alone_are_ignored_as_before():
    assert mod._run_window_closed(_ts(2026, 10, 29), None, exclude_dates=["2026-10-29"], holidays=["2026-10-29"]) is False


def test_only_on_alone_implies_whole_day_window():
    assert mod._run_window_closed(_ts(2026, 10, 30, 0, 5), None, only_on=["last_business_day"]) is False
    assert mod._run_window_closed(_ts(2026, 10, 30, 23, 55), None, only_on=["last_business_day"]) is False
    assert mod._run_window_closed(_ts(2026, 10, 29), None, only_on=["last_business_day"]) is True
    # with only_on set, exclude applies too
    assert mod._run_window_closed(_ts(2026, 1, 31), None, only_on=["month_end"], exclude_dates=["weekend"]) is True


def test_malformed_spec_still_fails_open():
    assert mod._run_window_closed(_ts(2026, 10, 29), "garbage", only_on=["last_business_day"]) is False


# ---- holiday calendar (optional `holidays` package) ----
def test_holiday_calendar_shifts_business_days():
    pytest.importorskip("holidays")
    # 2026-12-25 (Fri, Christmas Day) is a German public holiday; 12-23 is not
    assert mod._is_in_run_window(_ts(2026, 12, 25), ALL_DAY, exclude_dates=["holiday"], holiday_calendar="DE-BY") is False
    assert mod._is_in_run_window(_ts(2026, 12, 23), ALL_DAY, exclude_dates=["holiday"], holiday_calendar="DE-BY") is True
    # 2026-01-06 (Epiphany) is a holiday in Bavaria but not in Berlin
    assert mod._is_in_run_window(_ts(2026, 1, 6), ALL_DAY, only_on=["business_day"], holiday_calendar="de-by") is False
    assert mod._is_in_run_window(_ts(2026, 1, 6), ALL_DAY, only_on=["business_day"], holiday_calendar="DE-BE") is True


def test_holiday_calendar_failure_at_runtime_falls_back_to_explicit_dates(monkeypatch):
    import sys
    monkeypatch.setitem(sys.modules, "holidays", None)  # simulate the package missing
    assert mod._run_window_holiday_set(datetime(2026, 12, 1).date(), ["2026-12-24"], "DE") == {"2026-12-24"}


# ---- model validation ----
def _validate(**kw):
    mod._assert_valid_run_window_calendar(
        kw.get("exclude"), kw.get("only_on"), kw.get("holidays"), kw.get("holiday_calendar")
    )


def test_unknown_rule_lists_the_vocabulary():
    with pytest.raises(ValueError, match="day_of_month:N"):
        _validate(only_on=["month_ending"])
    with pytest.raises(ValueError, match="run_window_exclude_dates"):
        _validate(exclude=["holiday:us"])


def test_new_names_accepted_in_both_lists():
    _validate(
        only_on=["month_start", "month_end", "first_business_day", "last_business_day", "business_day",
                 "weekend", "mon", "Sunday", "day_of_month:-1", "day_of_month:31", "2026-12-24", "holiday"],
        exclude=["Sat", "weekend", "holiday", "day_of_month:1"],
        holidays=["2026-12-24"],
    )


def test_bad_day_of_month_and_bad_holiday_date():
    for bad in ("day_of_month:0", "day_of_month:32", "day_of_month:-32", "day_of_month:x"):
        with pytest.raises(ValueError, match="day_of_month"):
            _validate(only_on=[bad])
    with pytest.raises(ValueError, match="run_window_holidays"):
        _validate(holidays=["24.12.2026"])


def test_holiday_rule_needs_a_holiday_source():
    with pytest.raises(ValueError, match="'holiday' rule needs"):
        _validate(exclude=["holiday"])


def test_holiday_calendar_validation():
    pytest.importorskip("holidays")
    _validate(holiday_calendar="DE-BY")
    _validate(holiday_calendar="US")
    _validate(holiday_calendar="NYSE")
    with pytest.raises(ValueError, match="unknown country"):
        _validate(holiday_calendar="XX")
    with pytest.raises(ValueError, match="unknown subdivision"):
        _validate(holiday_calendar="DE-ZZ")


def test_holiday_calendar_without_package_is_a_clear_error(monkeypatch):
    import sys
    monkeypatch.setitem(sys.modules, "holidays", None)
    with pytest.raises(ValueError, match="pip install holidays"):
        _validate(holiday_calendar="DE")


def test_component_declares_the_new_fields():
    fields = SemanticModelRefreshAssetComponent.model_fields
    for name in ("run_window_only_on", "run_window_holidays", "run_window_holiday_calendar"):
        assert name in fields
        assert fields[name].default is None
