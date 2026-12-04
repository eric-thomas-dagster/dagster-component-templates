"""provider='lancedb' -- closes the provider-list gap where VectorStoreQueryComponent could
already query an existing lancedb table (db.open_table(collection_name)) but nothing in this
repo could ever populate one. lancedb is a real, free, embedded/local library (same convention
as faiss) -- no mocking needed, dg.materialize() and the real lancedb package run throughout,
backed by a tmp_path connection_string."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

mod = load_component_module()
VectorStoreWriterComponent = mod.VectorStoreWriterComponent


def _materialize(comp, df):
    @dg.asset(name="embeddings")
    def embeddings():
        return df

    defs = comp.build_defs(None)
    return dg.materialize([embeddings, *defs.assets], raise_on_error=True)


def _df(rows):
    return pd.DataFrame(rows)


def test_lancedb_creates_table_on_first_write(tmp_path):
    import lancedb

    comp = VectorStoreWriterComponent(
        asset_name="vecs", provider="lancedb", collection_name="docs",
        upstream_asset_key="embeddings", connection_string=str(tmp_path / "lancedb_data"),
        id_column="doc_id",
    )
    df = _df([
        {"doc_id": "a", "embedding": [0.1, 0.2], "text": "hello"},
        {"doc_id": "b", "embedding": [0.3, 0.4], "text": "world"},
    ])
    result = _materialize(comp, df)
    assert result.success

    db = lancedb.connect(str(tmp_path / "lancedb_data"))
    rows = db.open_table("docs").to_pandas()
    assert set(rows["chunk_id"]) == {"a", "b"}
    assert sorted(rows.loc[rows["chunk_id"] == "a", "vector"].iloc[0]) == [0.1, 0.2]


def test_lancedb_upserts_on_matching_id_and_inserts_new_rows(tmp_path):
    import lancedb

    connection_string = str(tmp_path / "lancedb_data")
    comp = VectorStoreWriterComponent(
        asset_name="vecs", provider="lancedb", collection_name="docs",
        upstream_asset_key="embeddings", connection_string=connection_string,
        id_column="doc_id",
    )
    _materialize(comp, _df([
        {"doc_id": "a", "embedding": [0.1, 0.2], "text": "hello"},
        {"doc_id": "b", "embedding": [0.3, 0.4], "text": "world"},
    ]))
    _materialize(comp, _df([
        {"doc_id": "b", "embedding": [0.9, 0.9], "text": "world-updated"},
        {"doc_id": "c", "embedding": [0.5, 0.6], "text": "new"},
    ]))

    db = lancedb.connect(connection_string)
    rows = db.open_table("docs").to_pandas().set_index("chunk_id")
    assert set(rows.index) == {"a", "b", "c"}
    assert rows.loc["b", "text"] == "world-updated"
    assert list(rows.loc["b", "vector"]) == [0.9, 0.9]
    assert rows.loc["a", "text"] == "hello"  # untouched by the second run


def test_lancedb_prune_missing_sources_deletes_vanished_rows(tmp_path):
    import lancedb

    connection_string = str(tmp_path / "lancedb_data")
    comp = VectorStoreWriterComponent(
        asset_name="vecs", provider="lancedb", collection_name="docs",
        upstream_asset_key="embeddings", connection_string=connection_string,
        id_column="doc_id", prune_missing_sources=True,
    )
    _materialize(comp, _df([
        {"doc_id": "keep-1", "embedding": [0.1, 0.2], "text": "a"},
        {"doc_id": "gone-1", "embedding": [0.3, 0.4], "text": "b"},
    ]))
    _materialize(comp, _df([{"doc_id": "keep-1", "embedding": [0.1, 0.2], "text": "a"}]))

    db = lancedb.connect(connection_string)
    rows = db.open_table("docs").to_pandas()
    assert set(rows["chunk_id"]) == {"keep-1"}


def test_lancedb_prune_false_leaves_stale_rows(tmp_path):
    import lancedb

    connection_string = str(tmp_path / "lancedb_data")
    comp = VectorStoreWriterComponent(
        asset_name="vecs", provider="lancedb", collection_name="docs",
        upstream_asset_key="embeddings", connection_string=connection_string,
        id_column="doc_id",
    )
    _materialize(comp, _df([
        {"doc_id": "keep-1", "embedding": [0.1, 0.2], "text": "a"},
        {"doc_id": "stale-1", "embedding": [0.3, 0.4], "text": "b"},
    ]))
    _materialize(comp, _df([{"doc_id": "keep-1", "embedding": [0.1, 0.2], "text": "a"}]))

    db = lancedb.connect(connection_string)
    rows = db.open_table("docs").to_pandas()
    assert set(rows["chunk_id"]) == {"keep-1", "stale-1"}


def test_lancedb_metadata_columns_carried_through(tmp_path):
    import lancedb

    connection_string = str(tmp_path / "lancedb_data")
    comp = VectorStoreWriterComponent(
        asset_name="vecs", provider="lancedb", collection_name="docs",
        upstream_asset_key="embeddings", connection_string=connection_string,
        id_column="doc_id", metadata_columns=["source_uri"],
    )
    _materialize(comp, _df([
        {"doc_id": "a", "embedding": [0.1, 0.2], "text": "hello", "source_uri": "s3://bucket/a.pdf"},
    ]))

    db = lancedb.connect(connection_string)
    rows = db.open_table("docs").to_pandas()
    assert rows.iloc[0]["source_uri"] == "s3://bucket/a.pdf"


def test_lancedb_without_id_column_uses_positional_doc_ids(tmp_path):
    import lancedb

    connection_string = str(tmp_path / "lancedb_data")
    comp = VectorStoreWriterComponent(
        asset_name="vecs", provider="lancedb", collection_name="docs",
        upstream_asset_key="embeddings", connection_string=connection_string,
    )
    _materialize(comp, _df([{"embedding": [0.1, 0.2], "text": "hello"}]))

    db = lancedb.connect(connection_string)
    rows = db.open_table("docs").to_pandas()
    assert list(rows["chunk_id"]) == ["doc_0"]
