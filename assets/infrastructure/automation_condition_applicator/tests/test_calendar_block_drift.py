"""The calendar-condition helper block is inlined from cron_schedule (components share no
helpers); keep the two copies identical so both use the same calendar vocabulary."""
import pathlib
import re

import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_CRON = _HERE.parents[2] / "schedules" / "cron_schedule" / "component.py"
_PAT = re.compile(r"# BEGIN calendar-condition helpers.*?# END calendar-condition helpers", re.S)


def _block(path):
    m = _PAT.search(path.read_text(encoding="utf-8"))
    assert m, f"calendar block markers missing in {path}"
    return m.group(0).replace("\r\n", "\n")


@pytest.mark.skipif(not _CRON.exists(), reason="cron_schedule not in this checkout")
def test_calendar_block_matches_cron_schedule():
    assert _block(_HERE / "component.py") == _block(_CRON)
