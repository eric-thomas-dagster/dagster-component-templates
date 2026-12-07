"""lancedb_storage_options -- confirms the field is plumbed through, unmodified, to
`lancedb.connect(connection_string, storage_options=...)`. Mocks only the unavoidable
boundary (the real `lancedb.connect` call, which this component imports fresh via a local
`import lancedb` inside the asset body) -- no real S3 bucket needed to confirm the plumbing.
Confirmed live against the installed lancedb 0.41.0 that `connect()` genuinely accepts a
`storage_options: Optional[Dict[str, str]]` kwarg (its own docstring's worked S3 example uses
'aws_access_key_id'/'aws_secret_access_key'/'aws_region' as real key names)."""
import dagster as dg
import pandas as pd

from .conftest import load_component_module

mod = load_component_module()
VectorStoreWriterComponent = mod.VectorStoreWriterComponent


def _materialize(comp, df):
    @dg.asset(name="embeddings")
    def embeddings():
        return df

    defs = comp.build_defs(None)
    return dg.materialize([embeddings, *defs.assets], raise_on_error=True)


def test_lancedb_storage_options_passed_through_to_connect(tmp_path, monkeypatch):
    import lancedb

    captured = {}
    real_connect = lancedb.connect

    def _fake_connect(uri, *args, **kwargs):
        captured["uri"] = uri
        captured["storage_options"] = kwargs.get("storage_options")
        return real_connect(uri, *args, **kwargs)

    monkeypatch.setattr(lancedb, "connect", _fake_connect)

    storage_options = {
        "aws_access_key_id": "AKIAFAKE",
        "aws_secret_access_key": "fake-secret",
        "aws_region": "us-east-1",
    }
    comp = VectorStoreWriterComponent(
        asset_name="vecs", provider="lancedb", collection_name="docs",
        upstream_asset_key="embeddings", connection_string=str(tmp_path / "lancedb_data"),
        id_column="doc_id", lancedb_storage_options=storage_options,
    )
    df = pd.DataFrame([{"doc_id": "a", "embedding": [0.1, 0.2], "text": "hello"}])
    result = _materialize(comp, df)
    assert result.success

    assert captured["storage_options"] == storage_options


def test_lancedb_storage_options_defaults_to_none(tmp_path, monkeypatch):
    """Backward compatibility: an unset lancedb_storage_options passes storage_options=None
    to connect() -- lancedb.connect's own default -- so an unconfigured component behaves
    exactly as it did before this field existed."""
    import lancedb

    captured = {}
    real_connect = lancedb.connect

    def _fake_connect(uri, *args, **kwargs):
        captured["storage_options"] = kwargs.get("storage_options", "MISSING")
        return real_connect(uri, *args, **kwargs)

    monkeypatch.setattr(lancedb, "connect", _fake_connect)

    comp = VectorStoreWriterComponent(
        asset_name="vecs", provider="lancedb", collection_name="docs",
        upstream_asset_key="embeddings", connection_string=str(tmp_path / "lancedb_data"),
        id_column="doc_id",
    )
    df = pd.DataFrame([{"doc_id": "a", "embedding": [0.1, 0.2], "text": "hello"}])
    result = _materialize(comp, df)
    assert result.success

    assert captured["storage_options"] is None
