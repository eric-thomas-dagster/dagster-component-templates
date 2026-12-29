import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

mod = load_component_module()
ROWS = [{"todo": "Later", "what": "paint", "why": None}, {"todo": "Now", "what": "roof {leaks}", "why": "rain"}, {"todo": "Later", "what": "door", "why": "old"}, {"todo": "Other", "what": "x", "why": "y"}]


def note(rows, **settings):
    @dg.asset
    def jobs():
        return pd.DataFrame(rows, columns=["todo", "what", "why"])
    made = mod.TableToNoteComponent(**{"asset_name": "a/note", "upstream_asset_key": "jobs", "line_template": "{what} ({why})", **settings}).build_defs(None)
    return dg.materialize([jobs, *made.assets], raise_on_error=False)


def test_headings_order_and_lines():
    out = note(ROWS, title="{rows} jobs", group_by="todo", group_order=["Now", "Gone", "Later"], group_line_templates={"Later": "{what}"}).asset_value(dg.AssetKey(["a", "note"]))
    assert out["extracted"] == {"title": "4 jobs", "body": "Now\n\u2022 roof {leaks} (rain)\n\nLater\n\u2022 paint\n\u2022 door\n\nOther\n\u2022 x (y)"}


def test_without_headings_and_with_too_many_rows():
    assert note(ROWS, max_rows_per_group=1).asset_value(dg.AssetKey(["a", "note"]))["extracted"]["body"] == "\u2022 paint ()\n\u2022 and 3 more"


def test_no_rows():
    assert note([], empty_text="All good.", group_by="todo").asset_value(dg.AssetKey(["a", "note"]))["extracted"]["body"] == "All good."


@pytest.mark.parametrize("settings", [{"line_template": "{price}"}, {"group_by": "price"}])
def test_a_column_that_is_not_there_is_named(settings):
    result = note(ROWS, **settings)
    assert not result.success and "price" in str(result.get_step_failure_events()[0].event_specific_data.error)
