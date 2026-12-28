"""Rows go to the sheet as plain values, under every column's own name when no names are given."""
import importlib.util
from pathlib import Path

import dagster as dg
import pandas as pd
import pytest

SPEC = importlib.util.spec_from_file_location("sheets_upsert", Path(__file__).resolve().parents[1] / "component.py")
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class Sheet:
    row_count = 100

    def __init__(self, rows):
        self.rows, self.updates = rows, []

    def row_values(self, n):
        return self.rows[n - 1] if len(self.rows) >= n else []

    def clear(self):
        self.rows = []

    def append_row(self, row, **_):
        self.rows.append(row)

    def append_rows(self, rows, **_):
        self.rows += rows

    def get_all_records(self):
        return [dict(zip(self.rows[0], r)) for r in self.rows[1:]]

    def __getattr__(self, name):
        return lambda *a, **k: self.updates.append((name, a, k))


def write(sheet, **settings):
    @dg.asset
    def rows():
        return pd.DataFrame({"id": [1, 2], "on": pd.to_datetime(["2026-01-02", None]), "tags": [["a"], None], "n": [1.5, float("nan")]})

    class Service:
        def open_worksheet(self, *_):
            return sheet

    out = MODULE.GoogleSheetsRowUpsertComponent(
        asset_name="out", upstream_asset_key="rows", spreadsheet_id="s", worksheet_name="t", **settings).build_defs(None)
    dg.materialize([rows, *out.assets], resources={"google_sheets_resource": Service()})
    return sheet


def test_every_column_is_written_when_none_are_named():
    sheet = write(Sheet([]), key_column="id")
    assert sheet.rows == [["id", "on", "tags", "n"], [1, "2026-01-02 00:00:00", '["a"]', 1.5], [2, "", "", ""]]


def test_named_columns_and_rows_that_are_there_already():
    sheet = write(Sheet([["Number"], [1]]), key_column="id", fields_map={"id": "Number"})
    assert sheet.rows == [["Number"], [1], [2]] and sheet.updates


def test_a_key_that_is_no_column():
    with pytest.raises(dg.Failure, match="no column 'nr'.*'id'"):
        write(Sheet([]), key_column="nr")
