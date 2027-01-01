"""Pipeline expressions answer as Azure Data Factory does. The expected values come from Microsoft's own expression engine
(the data-factory-testing-framework package); the block under test is identical in every *_pipeline component."""
import base64
import importlib.util
import json
import re
import urllib.parse
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import pytest

ROOT = Path(__file__).resolve().parent.parent
SOURCE = (ROOT / "assets/transforms/pandas_pipeline/component.py").read_text(encoding="utf-8")
START = SOURCE.index("# ---- pipeline (@) expressions")
NAMES: Dict[str, Any] = {
    "re": re, "_json": json, "_b64": base64, "urllib": urllib, "uuid": uuid, "datetime": datetime, "timedelta": timedelta,
    "timezone": timezone, "Dict": Dict, "List": List, "Any": Any, "Optional": Optional, "PipelineExprError": type("PipelineExprError", (Exception,), {}),
}
exec(SOURCE[START:SOURCE.index("def _check_px(")], NAMES)  # noqa: S102 - our own source

Z, LOCAL, OFFSET = "'2026-03-05T14:07:09.1234567Z'", "'2026-03-05T14:07:09'", "'2026-03-05T10:20:30+02:00'"
ANSWERS = {
    # text of values
    "concat('a',1,true)": "a1True", "string(1.0)": "1", "string(1e20)": "1E+20", "string(0.00001)": "1E-05", "string(null)": "",
    "string(createArray(1,'a'))": '[1,"a"]', "concat(createArray(1),createArray(2))": "[1][2]", "join(createArray(1,true,'a',1.5),',')": "1,True,a,1.5",
    "toUpper('straße')": "STRAßE",
    # numbers
    "div(-7,2)": -3, "div(7,2)": 3, "div(7.0,2)": 3.5, "mod(-7,3)": -1, "mod(7,-3)": 1, "mod(7.5,2)": 1.5, "int('5e2')": 500, "int(5.0)": 5, "bool(2)": True,
    "bool('TRUE')": True,
    # order of text
    "greater('B','a')": True, "less('a','A')": True, "greater('é','f')": False, "less('a-b','ab')": True, "contains(json('{\"a\":1}'),'A')": True,
    # dates: seven digits, and the zone text of the input
    f"formatDateTime({Z})": "2026-03-05T14:07:09.1234567Z", f"addDays({Z},1)": "2026-03-06T14:07:09.1234567Z", "addDays('2026-03-05',1)": "2026-03-06T00:00:00.0000000",
    f"addDays({OFFSET},1)": "2026-03-06T08:20:30.0000000+00:00", f"startOfDay({OFFSET})": "2026-03-05T00:00:00.0000000+00:00", f"startOfMonth({Z})": "2026-03-01T00:00:00.0000000Z",
    f"addToTime({LOCAL},1,'Year')": "2027-03-05T14:07:09.0000000", f"ticks({Z})": 639083164291234567, "addDays('March 5, 2026',0)": "2026-03-05T00:00:00.0000000",
    # one-letter formats
    f"formatDateTime({Z},'d')": "3/5/2026", f"formatDateTime({Z},'D')": "Thursday, March 5, 2026", f"formatDateTime({Z},'s')": "2026-03-05T14:07:09",
    f"formatDateTime({Z},'u')": "2026-03-05 14:07:09Z", f"formatDateTime({Z},'R')": "Thu, 05 Mar 2026 14:07:09 GMT", f"formatDateTime({Z},'%d')": "5",
    f"formatDateTime({Z},'FFF')": "123", "formatDateTime('2026-03-05T14:07:09Z','ss.FFF')": "09", f"formatDateTime({Z},'y-M')": "26-3", f"formatDateTime({Z},'yyyyMMdd')": "20260305",
    # time zones
    f"convertFromUtc({Z},'Eastern Standard Time')": "2026-03-05T09:07:09.1234567", "convertFromUtc('2026-07-01T12:00:00Z','Pacific Standard Time')": "2026-07-01T05:00:00.0000000",
    "convertToUtc('2026-07-01 08:00','W. Europe Standard Time','HH:mm')": "06:00", "convertTimeZone('2026-03-05T14:00:00','UTC','Tokyo Standard Time')": "2026-03-05T23:00:00.0000000",
    # encodings and XML
    "decodeBase64('w7w=')": "ü", "encodeUriComponent('ü&/')": "%C3%BC%26%2F", "decodeUriComponent('a%26b')": "a&b", "string(xml('<a><b>1</b></a>'))": "<a><b>1</b></a>",
    "json(xml('<r><n>1</n></r>'))": {"r": {"n": "1"}}, "xml(json('{\"r\":{\"n\":1}}'))": {"$content-type": "application/xml;charset=utf-8", "$content": "PHI+PG4+MTwvbj48L3I+"},
    "uriComponentToBinary('a%20b')": {"$content-type": "application/octet-stream", "$content": "YSBi"},
}
ERRORS = ["int('5.5')", "int(5.5)", "int(null)", "bool('1')", "bool(null)", "add('1','2')", "add(true,1)", "div(1,0)", "mod(5,0)", "substring('hello',3,9)", "substring('hello',-1,2)",
          f"formatDateTime({Z},'x')", "convertToUtc('2026-03-08 02:30','Eastern Standard Time')", "convertToUtc('2026-11-01 01:30','Eastern Standard Time')",
          "convertFromUtc('2026-03-05T10:00:00Z','Nowhere')", "xml('not xml')"]


def _same(a, b):
    return a == b and isinstance(a, bool) == isinstance(b, bool)


@pytest.mark.parametrize("expression", ANSWERS)
def test_answers_as_data_factory_does(expression):
    answer = NAMES["_resolve"]("@" + expression, None, None)
    assert _same(answer, ANSWERS[expression]), answer


@pytest.mark.parametrize("expression", ERRORS)
def test_refuses_what_data_factory_refuses(expression):
    with pytest.raises(NAMES["PipelineExprError"]):
        NAMES["_resolve"]("@" + expression, None, None)


def test_xpath():
    pytest.importorskip("lxml")
    ask = lambda path: NAMES["_resolve"](f"@xpath(xml('<r><n>1</n><n>2</n></r>'),'{path}')", None, None)
    assert ask("sum(/r/n)") == 3.0 and ask("string(/r/n)") == "1" and ask("/r/n/text()") == ["1", "2"]
    assert ask("/r/n")[0] == {"$content-type": "application/xml;charset=utf-8", "$content": "PG4+MTwvbj4="}


def test_every_windows_time_zone_name_is_known():
    for pair in NAMES["_WINDOWS_ZONES"].replace("*", " Standard Time").split(";"):
        assert NAMES["_zone"](pair.split("=")[0]) is not None


def test_a_lookup_date_keeps_its_zone_mark():
    assert NAMES["_net_format"](datetime(2026, 3, 5, 1, 2, 3), None) == "2026-03-05T01:02:03.0000000Z"
