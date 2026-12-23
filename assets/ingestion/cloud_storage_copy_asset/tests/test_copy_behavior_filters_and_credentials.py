"""copy_behavior, wildcard_folder, modified_after/before, delete_source_after_copy, the CSV read options, the
Avro/ORC sinks and the extra credential env vars (SAS token, service principal, S3 key). Real local files via
fsspec's local backend; credentials are checked on the storage_options built, never against a live service."""
import os
import time

import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _materialize(component):
    asset_def = component.build_defs(None).assets[0]
    result = dg.materialize([asset_def])
    assert result.success
    return result.asset_materializations_for_node(asset_def.op.name)[0].metadata


def _tree(tmp_path):
    src = tmp_path / "src"
    (src / "a").mkdir(parents=True)
    (src / "b").mkdir(parents=True)
    (src / "a" / "x.csv").write_text("id\n1\n", encoding="utf-8")
    (src / "b" / "y.csv").write_text("id\n2\n", encoding="utf-8")
    (src / "b" / "skip.txt").write_text("nope", encoding="utf-8")
    return src


def test_flatten_puts_files_from_subfolders_in_sink_root(mod, tmp_path):
    src = _tree(tmp_path)
    sink = tmp_path / "sink"
    md = _materialize(mod.CloudStorageCopyAssetComponent(
        asset_key="c", source_path=str(src), wildcard="*.csv", recursive=True,
        sink_path=str(sink), copy_behavior="flatten",
    ))
    assert sorted(p.name for p in sink.iterdir()) == ["x.csv", "y.csv"]
    assert md["files_copied"].value == 2
    assert md["copy_behavior"].value == "flatten"


def test_preserve_is_still_the_default(mod, tmp_path):
    src = _tree(tmp_path)
    sink = tmp_path / "sink"
    _materialize(mod.CloudStorageCopyAssetComponent(asset_key="c", source_path=str(src), wildcard="*.csv", recursive=True, sink_path=str(sink)))
    assert (sink / "a" / "x.csv").exists() and (sink / "b" / "y.csv").exists()


def test_flatten_fails_on_a_name_collision(mod, tmp_path):
    src = _tree(tmp_path)
    (src / "b" / "x.csv").write_text("id\n3\n", encoding="utf-8")
    component = mod.CloudStorageCopyAssetComponent(
        asset_key="c", source_path=str(src), wildcard="*.csv", recursive=True,
        sink_path=str(tmp_path / "sink"), copy_behavior="flatten",
    )
    with pytest.raises(Exception, match="same name"):
        dg.materialize([component.build_defs(None).assets[0]])


def test_merge_concatenates_into_one_file(mod, tmp_path):
    src = _tree(tmp_path)
    sink = tmp_path / "merged.csv"
    md = _materialize(mod.CloudStorageCopyAssetComponent(
        asset_key="c", source_path=str(src), wildcard="*.csv", recursive=True,
        sink_path=str(sink), copy_behavior="merge",
    ))
    assert sink.read_text(encoding="utf-8") == "id\n1\nid\n2\n"
    assert md["files_copied"].value == 2


def test_wildcard_folder_limits_the_folders(mod, tmp_path):
    src = _tree(tmp_path)
    sink = tmp_path / "sink"
    _materialize(mod.CloudStorageCopyAssetComponent(asset_key="c", source_path=str(src), wildcard_folder="b", wildcard="*.csv", sink_path=str(sink)))
    assert [p.name for p in sink.rglob("*") if p.is_file()] == ["y.csv"]


def test_wildcard_folder_alone_copies_every_file_in_matching_folders(mod, tmp_path):
    src = _tree(tmp_path)
    sink = tmp_path / "sink"
    md = _materialize(mod.CloudStorageCopyAssetComponent(asset_key="c", source_path=str(src), wildcard_folder="b", sink_path=str(sink)))
    assert md["files_copied"].value == 2


def test_modified_after_filters_an_older_file(mod, tmp_path):
    src = tmp_path / "src"
    src.mkdir()
    old, new = src / "old.csv", src / "new.csv"
    old.write_text("id\n1\n", encoding="utf-8")
    new.write_text("id\n2\n", encoding="utf-8")
    two_days_ago = time.time() - 2 * 86400
    os.utime(old, (two_days_ago, two_days_ago))
    cutoff = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() - 86400))
    sink = tmp_path / "sink"
    md = _materialize(mod.CloudStorageCopyAssetComponent(asset_key="c", source_path=str(src), wildcard="*.csv", sink_path=str(sink), modified_after=cutoff))
    assert [p.name for p in sink.iterdir()] == ["new.csv"]
    assert md["files_skipped_by_modified"].value == 1

    sink2 = tmp_path / "sink2"
    _materialize(mod.CloudStorageCopyAssetComponent(asset_key="c", source_path=str(src), wildcard="*.csv", sink_path=str(sink2), modified_before=cutoff))
    assert [p.name for p in sink2.iterdir()] == ["old.csv"]


def test_delete_source_after_copy_wildcard_and_single_file(mod, tmp_path):
    src = _tree(tmp_path)
    md = _materialize(mod.CloudStorageCopyAssetComponent(
        asset_key="c", source_path=str(src), wildcard="*.csv", recursive=True,
        sink_path=str(tmp_path / "sink"), delete_source_after_copy=True,
    ))
    assert md["files_deleted"].value == 2
    assert not (src / "a" / "x.csv").exists() and not (src / "b" / "y.csv").exists()
    assert (src / "b" / "skip.txt").exists()

    one = tmp_path / "one.bin"
    one.write_bytes(b"abc")
    _materialize(mod.CloudStorageCopyAssetComponent(asset_key="c", source_path=str(one), sink_path=str(tmp_path / "one_copy.bin"), delete_source_after_copy=True))
    assert not one.exists() and (tmp_path / "one_copy.bin").read_bytes() == b"abc"


def test_csv_delimiter_and_read_as_text_keep_leading_zeros(mod, tmp_path):
    import pandas as pd
    src = tmp_path / "in.csv"
    src.write_text("code;name\n001;a\n002;b\n", encoding="utf-8")
    sink = tmp_path / "out.jsonl"
    _materialize(mod.CloudStorageCopyAssetComponent(
        asset_key="c", source_path=str(src), copy_mode="dataframe", sink_path=str(sink), sink_format="jsonl",
        csv_delimiter=";", read_as_text=True,
    ))
    out = pd.read_json(sink, lines=True, dtype=str)
    assert out["code"].tolist() == ["001", "002"]


def test_csv_null_value_header_row_quote_escape_encoding(mod, tmp_path):
    import pandas as pd
    src = tmp_path / "in.csv"
    src.write_bytes("1|'caf\u00e9|x'|\\N\n".encode("latin-1"))
    sink = tmp_path / "out.parquet"
    pytest.importorskip("pyarrow")
    _materialize(mod.CloudStorageCopyAssetComponent(
        asset_key="c", source_path=str(src), source_format="csv", copy_mode="dataframe", sink_path=str(sink), sink_format="parquet",
        csv_delimiter="|", csv_quotechar="'", header_row=None, null_value="\\N", encoding="latin-1",
    ))
    out = pd.read_parquet(sink)
    assert out.iloc[0].tolist()[1] == "caf\u00e9|x"
    assert pd.isna(out.iloc[0].tolist()[2])


def test_avro_sink(mod, tmp_path):
    fastavro = pytest.importorskip("fastavro")
    src = tmp_path / "in.csv"
    src.write_text("id,name,score\n1,a,1.5\n2,,2.5\n", encoding="utf-8")
    sink = tmp_path / "out.avro"
    _materialize(mod.CloudStorageCopyAssetComponent(asset_key="c", source_path=str(src), copy_mode="dataframe", sink_path=str(sink), sink_format="avro"))
    with open(sink, "rb") as f:
        rows = list(fastavro.reader(f))
    assert rows == [{"id": 1, "name": "a", "score": 1.5}, {"id": 2, "name": None, "score": 2.5}]


def test_orc_sink(mod, tmp_path):
    pytest.importorskip("pyarrow.orc")
    import pandas as pd
    src = tmp_path / "in.csv"
    src.write_text("id,name\n1,a\n2,b\n", encoding="utf-8")
    sink = tmp_path / "out.orc"
    _materialize(mod.CloudStorageCopyAssetComponent(asset_key="c", source_path=str(src), copy_mode="dataframe", sink_path=str(sink), sink_format="orc"))
    out = pd.read_orc(sink)
    assert out["id"].tolist() == [1, 2] and out["name"].tolist() == ["a", "b"]


def test_sas_token_service_principal_and_s3_key_storage_options(mod, monkeypatch):
    monkeypatch.setenv("SAS", "?sv=2024&sig=abc")
    monkeypatch.setenv("ACCT", "myacct")
    monkeypatch.setenv("TENANT", "t")
    monkeypatch.setenv("CLIENT", "c")
    monkeypatch.setenv("SECRET", "s")
    monkeypatch.setenv("AK", "AKIA")
    monkeypatch.setenv("SK", "shh")
    component = mod.CloudStorageCopyAssetComponent(
        asset_key="c", source_path="s3://b/k.csv", sink_path="abfss://c@myacct.dfs.core.windows.net/k.csv",
        azure_account_name_env_var="ACCT", azure_sas_token_env_var="SAS",
        azure_tenant_id_env_var="TENANT", azure_client_id_env_var="CLIENT", azure_client_secret_env_var="SECRET",
        s3_access_key_id_env_var="AK", s3_secret_access_key_env_var="SK",
    )
    az = mod._storage_options(component, component.sink_path)
    assert az == {"account_name": "myacct", "sas_token": "sv=2024&sig=abc", "tenant_id": "t", "client_id": "c", "client_secret": "s"}
    assert mod._storage_options(component, component.source_path) == {"key": "AKIA", "secret": "shh"}
    assert mod._storage_options(component, "/local/path") == {}


def test_partial_service_principal_is_rejected(mod):
    with pytest.raises(Exception, match="service principal"):
        mod.CloudStorageCopyAssetComponent(asset_key="c", source_path="a", sink_path="b", azure_client_id_env_var="CLIENT")


def test_modified_filter_without_wildcard_is_rejected(mod):
    with pytest.raises(Exception, match="requires wildcard"):
        mod.CloudStorageCopyAssetComponent(asset_key="c", source_path="a", sink_path="b", modified_after="2026-01-01")
