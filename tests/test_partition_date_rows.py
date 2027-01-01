"""A partitioned run keeps the rows of its whole period: an hour, a day, a week or a month."""
import re
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
BLOCK = re.compile(r"# BEGIN partition date rows.*?# END partition date rows", re.S)
TEXTS = {p: p.read_text(encoding="utf-8") for p in ROOT.glob("*/*/*/component.py")}
TEXTS.update({p: p.read_text(encoding="utf-8") for p in ROOT.glob("*/*/component.py")})
BLOCKS = {p: BLOCK.search(t).group(0) for p, t in TEXTS.items() if "# BEGIN partition date rows" in t}


def _rows(partitions, key, dates):
    scope = {}
    exec(next(iter(BLOCKS.values())), scope)
    context = SimpleNamespace(assets_def=SimpleNamespace(partitions_def=partitions))
    return list(scope["_in_partition_dates"](context, pd.Series(dates), key))


def test_every_copy_is_the_same():
    assert len(BLOCKS) > 300 and len(set(BLOCKS.values())) == 1


def test_no_component_compares_dates_with_the_key_as_text():
    assert [str(p) for p, t in TEXTS.items() if "_col_dates == _date_key" in t] == []


@pytest.mark.parametrize("partitions, key, dates, want", [
    (dg.DailyPartitionsDefinition("2026-01-01"), "2026-01-05", ["2026-01-04 23:59", "2026-01-05 00:00", "2026-01-05 23:59", "2026-01-06 00:00"], [0, 1, 1, 0]),
    (dg.WeeklyPartitionsDefinition("2026-01-04"), "2026-01-04", ["2026-01-03", "2026-01-04", "2026-01-10 23:00", "2026-01-11"], [0, 1, 1, 0]),
    (dg.MonthlyPartitionsDefinition("2026-01-01"), "2026-01-01", ["2025-12-31", "2026-01-01", "2026-01-31 23:00", "2026-02-01"], [0, 1, 1, 0]),
    (dg.HourlyPartitionsDefinition("2026-01-01-00:00"), "2026-01-05-10:00", ["2026-01-05 09:59", "2026-01-05 10:00", "2026-01-05 10:59", "2026-01-05 11:00"], [0, 1, 1, 0]),
    (dg.TimeWindowPartitionsDefinition(cron_schedule="0 0 * * 1-5", start="2026-01-01", fmt="%Y-%m-%d"), "2026-01-02", ["2026-01-02", "2026-01-04", "2026-01-05"], [1, 1, 0]),
    (dg.DailyPartitionsDefinition("2026-01-01", timezone="America/New_York"), "2026-01-05", ["2026-01-05 01:00", "2026-01-06 01:00"], [1, 0]),
    (dg.DailyPartitionsDefinition("2026-01-01", timezone="America/New_York"), "2026-01-05", ["2026-01-05T01:00Z", "2026-01-06T01:00Z"], [0, 1]),
    (dg.StaticPartitionsDefinition(["2026-01-05"]), "2026-01-05", ["2026-01-05 10:00", "2026-01-06"], [1, 0]),
    (dg.StaticPartitionsDefinition(["east"]), "east", ["2026-01-05", None], [1, 1]),
    (dg.DailyPartitionsDefinition("2026-01-01"), "2026-01-05", ["2026-01-05 10:00", "2026-01-05", "2026-01-05T11:00:00.5", None, "no date"], [1, 1, 1, 0, 0]),
])
def test_rows_of_the_period(partitions, key, dates, want):
    assert _rows(partitions, key, dates) == [bool(w) for w in want]


def test_date_axis_of_several_axes():
    both = dg.MultiPartitionsDefinition({"date": dg.WeeklyPartitionsDefinition("2026-01-04"), "static_dim": dg.StaticPartitionsDefinition(["a"])})
    assert _rows(both, "2026-01-04", ["2026-01-08", "2026-01-12"]) == [True, False]
