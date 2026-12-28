"""start_from: 'now' records a baseline on the first tick (no runs for existing files) and fires
only for files after it; the default 'beginning' is unchanged. Faked azure.storage.filedatalake."""
import json
from datetime import datetime, timezone

import dagster as dg

from .test_template_empty_deleted import T0, T1, _Item, _sensor, _tick, instance, listing, mod  # noqa: F401

T2 = datetime(2026, 12, 1, 11, 0, 0, tzinfo=timezone.utc)


def test_default_beginning_fires_for_existing_files(mod, instance, listing):
    listing.paths = [_Item("in/a.csv", T0), _Item("in/b.csv", T1)]
    res = _tick(_sensor(mod), instance)
    assert len(res.run_requests) == 2


def test_now_skips_existing_files_then_fires_for_new_ones(mod, instance, listing):
    listing.paths = [_Item("in/a.csv", T0), _Item("in/b.csv", T1)]
    s = _sensor(mod, start_from="now")
    first = _tick(s, instance)
    assert not first.run_requests
    assert first.cursor and T1.isoformat() in first.cursor

    # Same listing again: still nothing.
    again = _tick(s, instance, cursor=first.cursor)
    assert not again.run_requests

    # A new file after the baseline fires; a second file sharing the baseline's timestamp too.
    listing.paths = [_Item("in/a.csv", T0), _Item("in/b.csv", T1), _Item("in/c.csv", T1), _Item("in/d.csv", T2)]
    nxt = _tick(s, instance, cursor=first.cursor)
    fired = sorted(json.loads(r.tags["sensor/event"])["file_path"] for r in nxt.run_requests)
    assert fired == ["in/c.csv", "in/d.csv"]


def test_now_with_an_empty_container_uses_the_current_time(mod, instance, listing):
    listing.paths = []
    s = _sensor(mod, start_from="now")
    before = datetime.now(timezone.utc)
    first = _tick(s, instance)
    assert not first.run_requests
    import json
    wm = datetime.fromisoformat(json.loads(first.cursor)["watermark"])
    assert wm >= before
    listing.paths = [_Item("in/new.csv", datetime.now(timezone.utc).replace(year=2099))]
    assert len(_tick(s, instance, cursor=first.cursor).run_requests) == 1


def test_now_is_ignored_once_a_cursor_exists(mod, instance, listing):
    listing.paths = [_Item("in/a.csv", T0)]
    cursor = '{"watermark": "2020-01-01T00:00:00+00:00", "seen_at_watermark": []}'
    res = _tick(_sensor(mod, start_from="now"), instance, cursor=cursor)
    assert len(res.run_requests) == 1
