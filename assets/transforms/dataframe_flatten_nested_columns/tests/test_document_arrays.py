"""expand_document_arrays: Alteryx-style indexing of lists of documents (AX18)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _run(mod, rows, **kw):
    @dg.asset(name="src")
    def src():
        return pd.DataFrame(rows)

    comp = mod.DataframeFlattenNestedColumnsComponent(
        asset_name="out_asset", upstream_asset_key="src", expand=True, **kw
    )
    result = dg.materialize(
        [src] + list(comp.build_defs(None).assets),
        resources={"io_manager": dg.InMemoryIOManager()},
    )
    assert result.success
    return result.output_for_node("out_asset")


ROWS = [
    {"id": 1, "Revisions": [{"Rev": 1, "Applications": [{"FileName": "a"}, {"FileName": "b"}]}], "z": 9},
    {"id": 2, "Revisions": None, "z": 8},
]


def test_lists_of_documents_indexed_in_place(mod):
    df = _run(mod, ROWS, expand_arrays=True, expand_document_arrays=True)
    assert list(df.columns) == [
        "id", "Revisions.0.Rev", "Revisions.0.Applications.0.FileName",
        "Revisions.0.Applications.1.FileName", "z",
    ]
    assert df.loc[0, "Revisions.0.Applications.1.FileName"] == "b"
    assert df.loc[1, "Revisions.0.Rev"] is None


def test_default_still_serializes_lists_of_documents(mod):
    df = _run(mod, ROWS, expand_arrays=True)
    assert "Revisions" in df.columns
    assert isinstance(df.loc[0, "Revisions"], str)
