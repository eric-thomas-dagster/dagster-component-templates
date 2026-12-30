"""`template_vars`: run-time `{name}` values (partition key, Airflow's ds/ts/data_interval_*, run id) inlined into
sql_asset, shell_command_asset, task_chain_asset, email_send_asset, trigger_job_asset, spark_submit_asset,
hive_query_asset and dbt_command_asset. Components share no
helpers, so the block is copied; this guards the copies against drift and checks the helper itself."""
import types
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
_BEGIN = "# BEGIN run-template vars"
_END = "# END run-template vars"


def _blocks():
    blocks = {}
    for p in sorted(ROOT.glob("**/component.py")):
        parts = p.relative_to(ROOT).parts
        if ".venv" in parts or "site-packages" in parts or parts[0] in ("dist", "quickstarts"):
            continue
        text = p.read_text(encoding="utf-8")
        if _BEGIN in text:
            blocks.setdefault(text[text.index(_BEGIN): text.index(_END) + len(_END)], []).append(str(p.relative_to(ROOT)))
    return blocks


def test_inlined_blocks_are_identical():
    blocks = _blocks()
    assert len(blocks) == 1, {k[:60]: v for k, v in blocks.items()}
    assert sum(len(v) for v in blocks.values()) >= 8


@pytest.fixture(scope="module")
def ns():
    namespace = {}
    exec(next(iter(_blocks())), namespace)
    return namespace


class _Ctx:
    def __init__(self, keys, window, tags, run_id):
        self.has_partition_key, self.has_partition_key_range = bool(keys), False
        self.partition_keys = keys or []
        self.run = types.SimpleNamespace(run_id=run_id, tags=tags or {})
        self._window = window

    @property
    def partition_time_window(self):
        if self._window is None:
            raise ValueError("no time window")
        return types.SimpleNamespace(start=self._window[0], end=self._window[1])


def _ctx(keys=None, window=None, tags=None, run_id="r1"):
    return _Ctx(keys, window, tags, run_id)


def test_time_window_partition(ns):
    utc = timezone.utc
    tokens = ns["_run_template_vars"](_ctx(["2026-01-03"], (datetime(2026, 1, 3, tzinfo=utc), datetime(2026, 1, 4, tzinfo=utc))))
    assert tokens == {
        "run_id": "r1", "retry_number": "0", "try_number": "1", "partition_key": "2026-01-03", "partition_start": "2026-01-03T00:00:00",
        "partition_end": "2026-01-04T00:00:00", "partition_date": "2026-01-03", "ds": "2026-01-03",
        "ds_nodash": "20260103", "ts": "2026-01-03T00:00:00+00:00", "ts_nodash": "20260103T000000",
        "logical_date": "2026-01-03T00:00:00+00:00",
        "data_interval_start": "2026-01-03T00:00:00+00:00", "data_interval_end": "2026-01-04T00:00:00+00:00",
        "prev_ds": "2026-01-02", "prev_ds_nodash": "20260102", "next_ds": "2026-01-04", "next_ds_nodash": "20260104",
    }


def test_date_like_static_key_and_plain_static_key(ns):
    assert ns["_run_template_vars"](_ctx(["2026-02-28-05:00"]))["data_interval_end"] == "2026-02-28T06:00:00+00:00"
    plain = ns["_run_template_vars"](_ctx(["eu"], tags={"dagster/scheduled_execution_time": "2026-05-01T00:00:00+00:00"}))
    assert plain["partition_key"] == "eu" and plain["ds"] == "2026-05-01" and "partition_date" not in plain


def test_unpartitioned_falls_back_to_now(ns):
    tokens = ns["_run_template_vars"](_ctx())
    assert "partition_key" not in tokens
    assert datetime.fromisoformat(tokens["ts"]).tzinfo is not None
    assert tokens["data_interval_start"] == tokens["data_interval_end"]


def test_render_only_replaces_known_names(ns):
    render = ns["_render_run_template"]
    tokens = {"ds": "2026-01-03", "partition_key": "k"}
    assert render({"a": ["{ds}", 5, None], "b": "awk '{print $1}' ${ds} {other} {\"j\": 1}"}, tokens) == {
        "a": ["2026-01-03", 5, None], "b": "awk '{print $1}' ${ds} {other} {\"j\": 1}"}
    with pytest.raises(ValueError, match="partition_date"):
        render("{partition_date}", tokens)
    with pytest.raises(ValueError, match="unpartitioned"):
        render("{partition_key}", {"ds": "x"})


def test_strftime_format_token(ns):
    render = ns["_render_run_template"]
    tokens = {"ds": "2026-01-03", "ts": "2026-01-03T07:30:00+00:00", "logical_date": "2026-01-03T07:30:00+00:00",
              "partition_key": "eu", "run_id": "r1", "data_interval_end": "2026-01-04T00:00:00+00:00"}
    assert render("{ts:%H}|{logical_date:%Y/%m/%d %H:%M}|{ds:%d.%m.%Y}|{data_interval_end:%Y%m%d}", tokens) == \
        "07|2026/01/03 07:30|03.01.2026|20260104"
    assert render("{ts}", tokens) == "2026-01-03T07:30:00+00:00"
    # unknown names with a colon (JSON-ish, python format specs) are left alone; ${ts:x} is shell
    assert render("{other:%H} {\"a\": 1} ${ts:-x}", tokens) == "{other:%H} {\"a\": 1} ${ts:-x}"
    with pytest.raises(ValueError, match="not a date/time"):
        render("{partition_key:%Y}", tokens)
    with pytest.raises(ValueError, match="not a date/time"):
        render("{run_id:%Y}", tokens)


# --- retry / try number, day offsets, logical-date override, Airflow-2 data interval (Control-M row 19, Airflow row 20)

def test_retry_and_try_number(ns):
    ctx = _ctx()
    ctx.retry_number = 2
    tokens = ns["_run_template_vars"](ctx)
    assert tokens["retry_number"] == "2" and tokens["try_number"] == "3"
    assert ns["_run_template_vars"](_ctx())["try_number"] == "1"


def test_day_hour_week_offsets_keep_the_names_layout(ns):
    utc = timezone.utc
    tokens = ns["_run_template_vars"](_ctx(["2026-01-03"], (datetime(2026, 1, 3, tzinfo=utc), datetime(2026, 1, 4, tzinfo=utc))))
    render = ns["_render_run_template"]
    assert render("{ds:-3d}", tokens) == "2025-12-31"
    assert render("{ds_nodash:-3d}", tokens) == "20251231"
    assert render("{ds:+1w:%Y%m%d}", tokens) == "20260110"
    assert render("{ts:-2h:%H}", tokens) == "22"
    assert render("{ts:+1d}", tokens) == "2026-01-04T00:00:00+00:00"
    assert render("{partition_date:-1d}", tokens) == "2026-01-02"
    assert render("{ds_nodash:%Y/%m}", tokens) == "2026/01"
    with pytest.raises(ValueError):
        render("{run_id:-1d}", tokens)


def test_logical_date_run_tag_pins_an_unpartitioned_run(ns):
    tokens = ns["_run_template_vars"](_ctx(tags={
        "template_vars/logical_date": "2026-03-01",
        "dagster/scheduled_execution_time": "2026-05-01T00:00:00+00:00",
    }))
    assert tokens["ds"] == "2026-03-01" and tokens["ds_nodash"] == "20260301"
    with pytest.raises(ValueError):
        ns["_run_template_vars"](_ctx(tags={"template_vars/logical_date": "yesterday"}))


def test_interval_cron_tag_gives_airflow2_data_interval(ns):
    pytest.importorskip("dagster")
    # A weekday 04:30 schedule: Monday's tick covers Friday 04:30 -> Monday 04:30, ds = Friday.
    tokens = ns["_run_template_vars"](_ctx(tags={
        "dagster/scheduled_execution_time": "2026-12-14T04:30:00+00:00",
        "template_vars/interval_cron": "30 4 * * 1-5",
    }))
    assert tokens["ds"] == "2026-12-11"
    assert tokens["data_interval_start"] == "2026-12-11T04:30:00+00:00"
    assert tokens["data_interval_end"] == "2026-12-14T04:30:00+00:00"
    assert tokens["ts"] == "2026-12-11T04:30:00+00:00"
    # Hourly: ts is the previous hour.
    hourly = ns["_run_template_vars"](_ctx(tags={
        "dagster/scheduled_execution_time": "2026-12-14T10:00:00+00:00",
        "template_vars/interval_cron": "0 * * * *",
    }))
    assert hourly["ts"] == "2026-12-14T09:00:00+00:00"


def test_interval_cron_tag_with_timezone(ns):
    pytest.importorskip("dagster")
    tokens = ns["_run_template_vars"](_ctx(tags={
        "dagster/scheduled_execution_time": "2026-12-15T05:00:00+00:00",  # 06:00 Berlin
        "template_vars/interval_cron": "0 6 * * *",
        "template_vars/interval_timezone": "Europe/Berlin",
    }))
    assert tokens["data_interval_start"] == "2026-12-14T05:00:00+00:00"
    assert tokens["ds"] == "2026-12-14"


def test_a_time_zone_on_a_moment(ns):
    render = ns["_render_run_template"]
    evening = {"ts": "2026-07-01T02:30:00+00:00", "ds": "2026-07-01", "run_id": "r1"}  # 22:30 on 30 June in New York
    assert render("{ts@America/New_York:%Y-%m-%d}", evening) == "2026-06-30"
    assert render("{ts@America/New_York:-1d:%Y%m%d}", evening) == "20260629"
    assert render("{ts@America/New_York}", evening) == "2026-06-30T22:30:00-04:00"
    winter = {"ts": "2026-01-15T04:30:00+00:00"}
    assert render("{ts@America/New_York:%H:%M}", winter) == "23:30"
    assert render("me@example.com {x@y} ${ts@UTC}", evening) == "me@example.com {x@y} ${ts@UTC}"
    for bad in ("{ds@America/New_York}", "{run_id@UTC}", "{ts@Mars/Olympus}"):
        with pytest.raises(ValueError, match="template_vars"):
            render(bad, evening)
