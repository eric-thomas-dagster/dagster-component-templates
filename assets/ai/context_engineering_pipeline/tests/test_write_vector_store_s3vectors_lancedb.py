"""write_vector_store op providers 's3vectors' and 'lancedb'.

lancedb is embedded/local (like chromadb) -- exercised for real, including merge_insert
upsert and sync_mode='replace_sources' orphan deletion via a real SQL predicate. s3vectors
needs a real AWS account, so `boto3.client` is mocked (matching how this repo's standalone
vector_store_writer/vector_store_query test s3vectors' real-mode path) -- only the local
`_DemoS3VectorsClient`-equivalent behavior here is a bare MagicMock, not a fake local file,
since CEP's write_vector_store op has no demo_mode concept for any provider (chromadb is the
only one exercised live; pinecone/qdrant are documented as untested against live services).
"""
import hashlib
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from .conftest import load_component_module, requires_lancedb


@pytest.fixture()
def mod():
    return load_component_module()


class Ctx:
    class log:
        @staticmethod
        def info(*a, **k): ...
        warning = info


def _df(ids, texts, embeddings, source_ids=None):
    return pd.DataFrame({
        "chunk_id": ids,
        "chunk_text": texts,
        "embedding": embeddings,
        "source_id": source_ids or ids,
        "content_hash": [hashlib.sha256(t.encode()).hexdigest() for t in texts],
    })


# ── lancedb: real, end-to-end ────────────────────────────────────────────────

@requires_lancedb
def test_lancedb_writes_a_searchable_table(mod, tmp_path):
    import lancedb

    df = _df(["c1", "c2"], ["alpha text", "beta text"], [[1.0, 0.0], [0.0, 1.0]])
    step = {"op": "write_vector_store", "provider": "lancedb",
            "connection_string": str(tmp_path / "lance"), "collection_name": "kb"}
    out = mod._do_write_vector_store(df, step, "source_id", Ctx)
    assert out.attrs["stats"]["upserted"] == 2

    db = lancedb.connect(str(tmp_path / "lance"))
    tbl = db.open_table("kb")
    hits = tbl.search([1.0, 0.0]).limit(1).to_pandas()
    assert hits.iloc[0]["chunk_id"] == "c1"
    assert hits.iloc[0]["chunk_text"] == "alpha text"


@requires_lancedb
def test_lancedb_upsert_updates_existing_rows_not_duplicates(mod, tmp_path):
    import lancedb

    step = {"op": "write_vector_store", "provider": "lancedb",
            "connection_string": str(tmp_path / "lance"), "collection_name": "kb", "sync_mode": "upsert"}
    mod._do_write_vector_store(_df(["c1"], ["original"], [[1.0, 0.0]]), step, "source_id", Ctx)
    mod._do_write_vector_store(_df(["c1"], ["updated"], [[1.0, 0.0]]), step, "source_id", Ctx)

    db = lancedb.connect(str(tmp_path / "lance"))
    tbl = db.open_table("kb")
    rows = tbl.to_pandas()
    assert len(rows) == 1
    assert rows.iloc[0]["chunk_text"] == "updated"


@requires_lancedb
def test_lancedb_replace_sources_deletes_orphaned_chunks(mod, tmp_path):
    import lancedb

    step = {"op": "write_vector_store", "provider": "lancedb",
            "connection_string": str(tmp_path / "lance"), "collection_name": "kb"}
    # First run: source doc "d1" produces 2 chunks.
    mod._do_write_vector_store(
        _df(["d1_0", "d1_1"], ["a", "b"], [[1.0, 0.0], [0.0, 1.0]], source_ids=["d1", "d1"]),
        step, "source_id", Ctx,
    )
    # Second run: "d1" shrank to 1 chunk -- d1_1 is now an orphan and must be deleted.
    out = mod._do_write_vector_store(
        _df(["d1_0"], ["a"], [[1.0, 0.0]], source_ids=["d1"]),
        step, "source_id", Ctx,
    )
    assert out.attrs["stats"]["orphans_deleted"] == 1

    db = lancedb.connect(str(tmp_path / "lance"))
    tbl = db.open_table("kb")
    assert set(tbl.to_pandas()["chunk_id"]) == {"d1_0"}


# ── Hooli feedback: vector dtype, feedback-column schema evolution, quarantine exclude ──────

@requires_lancedb
def test_lancedb_vector_column_is_always_a_fixed_size_list_never_a_variable_list(mod, tmp_path):
    """The real reported bug (reuse_from + LanceDB): without an explicit cast, LanceDB's own
    create_table()/merge_insert() INFER the vector column's shape from a modal-list-length heuristic
    over a peeked sample (lancedb.table._infer_target_schema) -- a heuristic that only runs on a
    brand-new table and silently leaves the column as a plain variable-length list<double> whenever
    it doesn't land cleanly. A variable list can never be searched ("There is no vector column in the
    data"). A tiny single-row batch is the simplest case that can trip an inference heuristic, so it's
    exercised here directly against the real schema this op produces -- not a mock."""
    import lancedb
    import pyarrow as pa

    step = {"op": "write_vector_store", "provider": "lancedb",
            "connection_string": str(tmp_path / "lance"), "collection_name": "kb"}
    mod._do_write_vector_store(_df(["c1"], ["only one row"], [[0.1, 0.2, 0.3]]), step, "source_id", Ctx)

    db = lancedb.connect(str(tmp_path / "lance"))
    tbl = db.open_table("kb")
    assert pa.types.is_fixed_size_list(tbl.schema.field("vector").type)
    assert tbl.schema.field("vector").type.list_size == 3
    # And it must actually be searchable, not just correctly typed.
    hits = tbl.search([0.1, 0.2, 0.3]).limit(1).to_pandas()
    assert hits.iloc[0]["chunk_id"] == "c1"


@requires_lancedb
def test_lancedb_reuse_from_roundtrip_keeps_a_searchable_fixed_size_vector(mod, tmp_path):
    """End-to-end: embed with reuse_from pointed at a real lancedb table, write the (partially
    reused) result back -- the exact reuse_from + LanceDB path Hooli reported broken. Must stay
    searchable after the second write, not degrade into a variable-length list."""
    import lancedb

    conn = str(tmp_path / "lance")
    write_step = {"op": "write_vector_store", "provider": "lancedb", "connection_string": conn, "collection_name": "kb"}
    d1 = _df(["c1", "c2"], ["alpha", "beta"], [[0.1, 0.2, 0.3], [0.4, 0.5, 0.6]])
    d1["embedding_model"] = "all-MiniLM-L6-v2"
    mod._do_write_vector_store(d1, write_step, "source_id", Ctx)

    embed_step = {"op": "embed", "provider": "sentence_transformers",
                  "reuse_from": {"provider": "lancedb", "connection_string": conn, "collection_name": "kb"}}
    d2 = pd.DataFrame({
        "chunk_id": ["c1", "c2"], "chunk_text": ["alpha", "beta"],
        "content_hash": [hashlib.sha256(t.encode()).hexdigest() for t in ["alpha", "beta"]],
        "source_id": ["c1", "c2"],
    })
    out_embed = mod._do_embed(d2, embed_step, Ctx)
    assert out_embed.attrs["stats"]["embeddings_reused"] == 2  # both chunks were already indexed, nothing re-embedded
    mod._do_write_vector_store(out_embed, write_step, "source_id", Ctx)

    db = lancedb.connect(conn)
    tbl = db.open_table("kb")
    import pyarrow as pa
    assert pa.types.is_fixed_size_list(tbl.schema.field("vector").type)
    hits = tbl.search([0.1, 0.2, 0.3]).limit(2).to_pandas()
    assert set(hits["chunk_id"]) == {"c1", "c2"}


@requires_lancedb
def test_lancedb_gains_feedback_columns_on_a_table_built_before_receipts_was_enabled(mod, tmp_path):
    """Item 4: a table first built WITHOUT receipts: (no feedback_* columns) must not crash on the
    next rebuild once receipts: gets enabled -- previously: ValueError: Field 'feedback_retrievals'
    not found in target schema, because merge_insert refuses a write whose data has a field the
    target table's schema doesn't have yet."""
    step = {"op": "write_vector_store", "provider": "lancedb",
            "connection_string": str(tmp_path / "lance"), "collection_name": "kb"}
    mod._do_write_vector_store(_df(["c1", "c2"], ["a", "b"], [[1.0, 0.0], [0.0, 1.0]]), step, "source_id", Ctx)

    df_with_feedback = _df(["c1", "c2"], ["a", "b"], [[1.0, 0.0], [0.0, 1.0]])
    df_with_feedback["feedback_retrievals"] = [5, 0]
    df_with_feedback["feedback_rated"] = [2, 0]
    df_with_feedback["feedback_mean_outcome"] = [0.5, 0.0]
    out = mod._do_write_vector_store(df_with_feedback, step, "source_id", Ctx)
    assert out.attrs["stats"]["upserted"] == 2

    import lancedb
    db = lancedb.connect(str(tmp_path / "lance"))
    tbl = db.open_table("kb")
    assert "feedback_retrievals" in tbl.schema.names
    rows = tbl.to_pandas().set_index("chunk_id")
    assert rows.loc["c1", "feedback_retrievals"] == 5


@requires_lancedb
def test_lancedb_quarantine_exclude_deletes_the_purged_chunk_ids(mod, tmp_path):
    """Item 6: receipts.quarantine.mode='exclude' is no longer chromadb-only -- the write step
    deletes chunks named in step['_purge_chunk_ids'] (the same mechanism the pipeline's receipts
    logic already uses for chromadb) from a real lancedb table."""
    step = {"op": "write_vector_store", "provider": "lancedb",
            "connection_string": str(tmp_path / "lance"), "collection_name": "kb"}
    mod._do_write_vector_store(_df(["c1", "c2", "c3"], ["a", "b", "c"], [[1.0, 0.0], [0.0, 1.0], [1.0, 1.0]]), step, "source_id", Ctx)

    step_with_purge = dict(step, _purge_chunk_ids=["c2"])
    out = mod._do_write_vector_store(
        _df(["c1", "c3"], ["a", "c"], [[1.0, 0.0], [1.0, 1.0]]), step_with_purge, "source_id", Ctx,
    )
    assert out.attrs["stats"]["quarantined_deleted"] == 1

    import lancedb
    db = lancedb.connect(str(tmp_path / "lance"))
    tbl = db.open_table("kb")
    assert set(tbl.to_pandas()["chunk_id"]) == {"c1", "c3"}


# ── s3vectors: boto3 mocked (needs a real AWS account otherwise) ────────────

def _fake_s3vectors_client():
    client = MagicMock()

    class _Conflict(Exception):
        pass

    client.exceptions.ConflictException = _Conflict
    return client


def test_s3vectors_requires_bucket_and_region(mod):
    df = _df(["c1"], ["a"], [[1.0, 0.0]])
    step = {"op": "write_vector_store", "provider": "s3vectors", "collection_name": "idx"}
    with pytest.raises(ValueError, match="vector_bucket_name.*aws_region"):
        mod._do_write_vector_store(df, step, "source_id", Ctx)


def test_s3vectors_creates_bucket_index_and_puts_vectors(mod):
    df = _df(["c1", "c2"], ["alpha", "beta"], [[1.0, 0.0], [0.0, 1.0]])
    step = {"op": "write_vector_store", "provider": "s3vectors", "collection_name": "idx",
            "vector_bucket_name": "buck", "aws_region": "us-east-2"}
    client = _fake_s3vectors_client()
    with patch("boto3.client", return_value=client) as mock_boto:
        mod._do_write_vector_store(df, step, "source_id", Ctx)

    mock_boto.assert_called_once_with("s3vectors", region_name="us-east-2")
    client.create_vector_bucket.assert_called_once_with(vectorBucketName="buck")
    client.create_index.assert_called_once()
    assert client.create_index.call_args.kwargs["dimension"] == 2
    assert client.create_index.call_args.kwargs["distanceMetric"] == "cosine"
    client.put_vectors.assert_called_once()
    put_kwargs = client.put_vectors.call_args.kwargs
    assert put_kwargs["vectorBucketName"] == "buck"
    assert put_kwargs["indexName"] == "idx"
    assert {v["key"] for v in put_kwargs["vectors"]} == {"c1", "c2"}


def test_s3vectors_tolerates_already_existing_bucket_and_index(mod):
    df = _df(["c1"], ["alpha"], [[1.0, 0.0]])
    step = {"op": "write_vector_store", "provider": "s3vectors", "collection_name": "idx",
            "vector_bucket_name": "buck", "aws_region": "us-east-2"}
    client = _fake_s3vectors_client()
    client.create_vector_bucket.side_effect = client.exceptions.ConflictException("exists")
    client.create_index.side_effect = client.exceptions.ConflictException("exists")
    with patch("boto3.client", return_value=client):
        out = mod._do_write_vector_store(df, step, "source_id", Ctx)
    assert out.attrs["stats"]["upserted"] == 1


def test_s3vectors_put_vectors_batches_at_500(mod):
    n = 1200
    df = _df([f"c{i}" for i in range(n)], [str(i) for i in range(n)], [[float(i), 0.0] for i in range(n)])
    step = {"op": "write_vector_store", "provider": "s3vectors", "collection_name": "idx",
            "vector_bucket_name": "buck", "aws_region": "us-east-2", "batch_size": 1000}
    client = _fake_s3vectors_client()
    with patch("boto3.client", return_value=client):
        mod._do_write_vector_store(df, step, "source_id", Ctx)
    assert client.put_vectors.call_count == 3  # 500 + 500 + 200, regardless of batch_size
    for call in client.put_vectors.call_args_list:
        assert len(call.kwargs["vectors"]) <= 500


def test_s3vectors_non_upsert_sync_mode_warns_and_behaves_as_upsert(mod):
    df = _df(["c1"], ["alpha"], [[1.0, 0.0]])
    step = {"op": "write_vector_store", "provider": "s3vectors", "collection_name": "idx",
            "vector_bucket_name": "buck", "aws_region": "us-east-2", "sync_mode": "replace_sources"}
    warnings = []
    ctx = Ctx
    ctx.log.warning = staticmethod(lambda msg: warnings.append(msg))
    client = _fake_s3vectors_client()
    with patch("boto3.client", return_value=client):
        mod._do_write_vector_store(df, step, "source_id", ctx)
    assert any("s3vectors" in w and "upsert" in w for w in warnings)
