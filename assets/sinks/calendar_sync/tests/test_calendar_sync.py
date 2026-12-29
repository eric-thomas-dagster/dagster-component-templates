"""Against a made-up Google Calendar that keeps events the way the real one does: ids stay taken after an event is removed."""
import json
import re
from datetime import datetime, timedelta, timezone
from urllib.parse import unquote

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()
NOW = datetime.now(timezone.utc).replace(microsecond=0)


def event(id, hours=24, title="Dentist", **more):
    start = NOW + timedelta(hours=hours)
    return {"id": id, "iCalUID": f"{id}@google.com", "summary": title, "status": "confirmed", "location": "Main St 1", "description": "Bring x-rays",
            "start": {"dateTime": start.isoformat()}, "end": {"dateTime": (start + timedelta(hours=1)).isoformat()}, **more}


class Google:
    def __init__(self, **calendars):
        self.has = {name: {e["id"]: e for e in events} for name, events in calendars.items()}
        self.calls, self.broken = [], {}

    def request(self, method, url, params=None, json=None, headers=None, timeout=None):
        who = headers["Authorization"].removeprefix("Bearer token-")
        calendar, copy_id = re.match(r".*/calendars/([^/]+)/events/?(.*)$", url).groups()
        self.calls.append((method, who, unquote(calendar), copy_id, params))
        if who in self.broken:
            return Answer(*self.broken[who])
        on = self.has[who]
        if method == "GET":
            live = [e for e in on.values() if e["status"] != "cancelled"]
            at = int((params or {}).get("pageToken") or 0)
            return Answer(200, {"items": live[at:at + 2], **({"nextPageToken": str(at + 2)} if len(live) > at + 2 else {})})
        assert params["sendUpdates"] == "none"
        if method == "POST":
            assert re.fullmatch(r"[0-9a-v]{5,1024}", json["id"])
            if json["id"] in on:
                return Answer(409, {})
            on[json["id"]] = dict(json)
        elif method == "PUT":
            on[copy_id] = {**json, "id": copy_id}
        else:
            on[copy_id]["status"] = "cancelled"
        return Answer(200, {})

    def own(self, who):
        return [e for e in self.has[who].values() if not mod._of(e, mod._BY)]

    def copies(self, who):
        return [e for e in self.has[who].values() if mod._of(e, mod._BY) and e["status"] != "cancelled"]


class Answer:
    def __init__(self, status_code, body):
        self.status_code, self.body, self.text = status_code, body, body if isinstance(body, str) else json.dumps(body)

    def json(self):
        return self.body


class SignIn(dg.ConfigurableResource):
    name: str
    env: dict


@pytest.fixture
def google(monkeypatch):
    fake = Google(home=[event("dentist")], work=[event("standup", 2, "Standup"), event("review", 5, "Review"), event("lunch", 7, "Lunch")])
    monkeypatch.setattr("requests.request", fake.request)
    monkeypatch.setattr(mod._hmo_time, "sleep", lambda s: None)
    return fake


def run(raises=True, **settings):
    made = mod.CalendarSyncComponent(**{"asset_name": "in_step", "connections": ["home", "work"], **settings})
    defs = made.build_defs(None)
    result = dg.materialize(list(defs.assets), resources={n: SignIn(name=n, env={"HOSTED_MCP_ACCESS_TOKEN": f"token-{n}"}) for n in made.connections if n not in (made.key_files or {})}, raise_on_error=raises)
    if not result.success:
        return result
    meta = result.asset_materializations_for_node("in_step")[0].metadata
    return tuple(meta[k].value for k in ("added", "changed", "removed"))


def test_both_ways_and_nothing_more_the_second_time(google):
    assert run() == (4, 0, 0)
    assert len(google.copies("work")) == 1 and len(google.copies("home")) == 3
    copy = google.copies("work")[0]
    assert copy["summary"] == "Busy" and copy["visibility"] == "private"
    assert "Dentist" not in json.dumps(copy) and "x-rays" not in json.dumps(copy) and "Main St" not in json.dumps(copy)
    assert run() == (0, 0, 0)  # copies aren't copied back


def test_a_moved_and_a_removed_event_and_one_that_comes_back(google):
    run()
    moved = event("dentist", 30)
    google.has["home"]["dentist"] = moved
    assert run() == (0, 1, 0) and mod._when(google.copies("work")[0]) == mod._when(moved)
    del google.has["home"]["dentist"]
    assert run() == (0, 0, 1) and google.copies("work") == []
    google.has["home"]["dentist"] = moved
    assert run() == (1, 0, 0) and len(google.copies("work")) == 1


def test_a_copy_someone_moved_goes_back(google):
    run()
    copy = google.copies("work")[0]
    copy["start"], copy["end"] = event("x", 90)["start"], event("x", 90)["end"]
    assert run() == (0, 1, 0)


def test_only_its_own_copies_are_touched(google):
    before = json.dumps([google.own("home"), google.own("work")])
    run()
    run(asset_name="in_step", show="title")
    google.has["home"].pop("dentist")
    run()
    assert json.dumps([google.own("work")]) == json.dumps([json.loads(before)[1]])
    google.has["work"]["other"] = {**event("other", 50), "extendedProperties": {"private": {mod._BY: "another_sync"}}}
    assert run() == (0, 0, 0) and google.has["work"]["other"]["status"] == "confirmed"


@pytest.mark.parametrize("more", [
    {"transparency": "transparent"}, {"eventType": "workingLocation"}, {"start": {"date": "2030-01-01"}, "end": {"date": "2030-01-02"}},
    {"attendees": [{"self": True, "responseStatus": "declined"}]},
])
def test_what_is_left_out(google, more):
    google.has["home"]["dentist"].update(more)
    run()
    assert google.copies("work") == []


def test_a_meeting_on_both_calendars_is_not_doubled(google):
    google.has["work"]["dentist"] = {**event("dentist"), "id": "dentist"}
    run()
    assert google.copies("work") == [] and len(google.copies("home")) == 3


def test_one_way_with_details(google):
    assert run(copy_into=["work"], show="details") == (1, 0, 0)
    copy = google.copies("work")[0]
    assert (copy["summary"], copy["location"], copy["description"]) == ("Dentist", "Main St 1", "Bring x-rays") and "attendees" not in copy


def test_only_looking_changes_nothing(google):
    assert run(demo_mode=True) == (4, 0, 0)
    assert {c[0] for c in google.calls} == {"GET"}


def test_a_calendar_that_cant_be_read_removes_nothing(google):
    run()
    google.calls.clear()
    google.broken["home"] = (401, "expired")
    result = run(raises=False)
    assert "Sign in to it again" in str(result.failure_data_for_node("in_step").error)
    assert {c[0] for c in google.calls} == {"GET"} and len(google.copies("work")) == 1


def test_which_calendar(google):
    run(calendar_ids={"home": "family@group.calendar.google.com"})
    assert {c[2] for c in google.calls} == {"family@group.calendar.google.com", "primary"}


@pytest.mark.parametrize("settings, says", [
    ({"connections": ["home"]}, "two or more"), ({"copy_into": ["hme"]}, "hme"), ({"days_ahead": 0}, "1 to 365"),
    ({"key_files": {"home": "k.json"}}, "which calendar"),
])
def test_settings_that_make_no_sense(settings, says):
    with pytest.raises(Exception, match=says):
        mod.CalendarSyncComponent(**{"asset_name": "a", "connections": ["home", "work"], **settings})
