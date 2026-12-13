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
        "run_id": "r1", "partition_key": "2026-01-03", "partition_start": "2026-01-03T00:00:00",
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
