"""lancedb_storage_options -- confirms the field is plumbed through, unmodified, to both real
`lancedb.connect(connection_string, storage_options=...)` call sites in this component (the
query path, and the opt-in track_retrieval_count write-back path via
`_increment_retrieval_counts`). Mocks only the unavoidable boundary (the real `lancedb.connect`
call) -- no real S3 bucket needed to confirm the plumbing. Confirmed live against the installed
lancedb 0.41.0 that `connect()` genuinely accepts a `storage_options: Optional[Dict[str, str]]`
kwarg (its own docstring's worked S3 example uses 'aws_access_key_id'/'aws_secret_access_key'/
'aws_region' as real key names)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

mod = load_component_module()
VectorStoreQueryComponent = mod.VectorStoreQueryComponent

lancedb = pytest.importorskip("lancedb")


def _write_table(path, table_name, rows):
    db = lancedb.connect(str(path))
    df = pd.DataFrame({
        "chunk_id": [r[0] for r in rows],
        "vector": [r[1] for r in rows],
        "chunk_text": [r[2] for r in rows],
    })
    db.create_table(table_name, df, mode="overwrite")


def _component(**kw):
    attrs = dict(asset_name="results", provider="lancedb", collection_name="kb", upstream_asset_key="queries")
    attrs.update(kw)
    return VectorStoreQueryComponent(**attrs)


def _materialize(comp, df, **kwargs):
    @dg.asset(name="queries")
    def queries():
        return df

    defs = comp.build_defs(None)
    return dg.materialize([queries, *defs.assets], **kwargs)


def test_query_path_passes_storage_options_through_to_connect(tmp_path, monkeypatch):
    _write_table(tmp_path / "lance", "kb", [("c0", [1.0, 0.0], "cat")])

    captured = []
    real_connect = lancedb.connect

    def _fake_connect(uri, *args, **kwargs):
        captured.append(kwargs.get("storage_options"))
        return real_connect(uri, *args, **kwargs)

    monkeypatch.setattr(lancedb, "connect", _fake_connect)

    storage_options = {
        "aws_access_key_id": "AKIAFAKE",
        "aws_secret_access_key": "fake-secret",
        "aws_region": "us-east-1",
    }
    comp = _component(
        connection_string=str(tmp_path / "lance"), top_k=1,
        lancedb_storage_options=storage_options,
    )
    result = _materialize(comp, pd.DataFrame({"embedding": [[1.0, 0.0]]}), raise_on_error=True)
    assert result.success
    assert captured and captured[0] == storage_options


def test_track_retrieval_count_write_back_passes_storage_options_through(tmp_path, monkeypatch):
    _write_table(tmp_path / "lance", "kb", [("c0", [1.0, 0.0], "cat")])

    captured = []
    real_connect = lancedb.connect

    def _fake_connect(uri, *args, **kwargs):
        captured.append(kwargs.get("storage_options"))
        return real_connect(uri, *args, **kwargs)

    monkeypatch.setattr(lancedb, "connect", _fake_connect)

    storage_options = {"aws_access_key_id": "AKIAFAKE", "aws_region": "us-east-1"}
    comp = _component(
        connection_string=str(tmp_path / "lance"), top_k=1, track_retrieval_count=True,
        lancedb_storage_options=storage_options,
    )
    result = _materialize(comp, pd.DataFrame({"embedding": [[1.0, 0.0]]}), raise_on_error=True)
    assert result.success
    # Both the query-path connect() and the retrieval-count write-back connect() must have
    # received storage_options -- not just the first.
    assert len(captured) >= 2
    assert all(c == storage_options for c in captured)


def test_lancedb_storage_options_defaults_to_none(tmp_path, monkeypatch):
    """Backward compatibility: an unset lancedb_storage_options passes storage_options=None to
    connect() -- lancedb.connect's own default -- so an unconfigured component behaves exactly
    as it did before this field existed."""
    _write_table(tmp_path / "lance", "kb", [("c0", [1.0, 0.0], "cat")])

    captured = []
    real_connect = lancedb.connect

    def _fake_connect(uri, *args, **kwargs):
        captured.append(kwargs.get("storage_options", "MISSING"))
        return real_connect(uri, *args, **kwargs)

    monkeypatch.setattr(lancedb, "connect", _fake_connect)

    comp = _component(connection_string=str(tmp_path / "lance"), top_k=1)
    result = _materialize(comp, pd.DataFrame({"embedding": [[1.0, 0.0]]}), raise_on_error=True)
    assert result.success
    assert captured and captured[0] is None
