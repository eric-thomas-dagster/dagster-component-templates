"""The Google key of the calendar step can be a saved key, so nothing on this computer is needed."""
import importlib.util
import json
import sys
from pathlib import Path
from types import ModuleType

import dagster as dg
import pytest

PATH = Path(__file__).parents[1] / "assets/ingestion/google_calendar_ingestion/component.py"


@pytest.fixture
def used(monkeypatch):
    """What the sign-in is given, with Google left out."""
    got = []

    class Credentials:
        @staticmethod
        def from_service_account_info(info, scopes=None):
            got.append(info)
            raise RuntimeError("far enough")

    for name in ("google", "google.oauth2", "google.oauth2.service_account", "googleapiclient", "googleapiclient.discovery"):
        monkeypatch.setitem(sys.modules, name, ModuleType(name))
    sys.modules["google.oauth2.service_account"].Credentials = Credentials
    sys.modules["google.oauth2"].service_account = sys.modules["google.oauth2.service_account"]
    sys.modules["googleapiclient.discovery"].build = None
    return got


def run():
    spec = importlib.util.spec_from_file_location("google_calendar", PATH)
    m = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = m
    spec.loader.exec_module(m)
    defs = m.GoogleCalendarIngestionComponent(asset_name="events", credentials_json_env_var="CALENDAR_KEY").build_defs(None)
    with pytest.raises(Exception) as e:
        dg.materialize(list(defs.assets))
    return str(e.value) + str(e.value.__cause__ or "")


def test_the_key_is_read_from_the_variable(used, monkeypatch):
    monkeypatch.setenv("CALENDAR_KEY", json.dumps({"client_email": "a@b.test"}))
    assert "far enough" in run() and used == [{"client_email": "a@b.test"}]


@pytest.mark.parametrize("value", ["", "C:/key.json", "[1]"])
def test_it_says_what_is_wrong_and_never_the_value(value, used, monkeypatch):
    monkeypatch.setenv("CALENDAR_KEY", value)
    said = run()
    assert "CALENDAR_KEY" in said and not used and (not value or value not in said)
