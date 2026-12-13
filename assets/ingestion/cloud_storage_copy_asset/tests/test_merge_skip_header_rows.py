"""copy_behavior='merge' with merge_skip_header_rows: keep the first file's header, drop each later file's first
line, insert a newline between files that don't end with one. Three CSVs on fsspec's in-memory filesystem."""
import uuid

import dagster as dg
import fsspec
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _write(files):
    root = f"memory://merge-{uuid.uuid4().hex}"
    fs = fsspec.filesystem("memory")
    for name, data in files.items():
        with fs.open(f"{root}/src/{name}", "wb") as f:
            f.write(data)
    return root, fs


def _run(mod, root, **kw):
    component = mod.CloudStorageCopyAssetComponent(
        asset_key="merged", source_path=f"{root}/src", wildcard="*.csv",
        sink_path=f"{root}/out/merged.csv", copy_behavior="merge", **kw,
    )
    asset_def = component.build_defs(None).assets[0]
    result = dg.materialize([asset_def])
    assert result.success
    with fsspec.open(f"{root}/out/merged.csv", "rb") as f:
        return f.read(), result.asset_materializations_for_node(asset_def.op.name)[0].metadata


THREE = {
    "a.csv": b"id,name\n1,ann\n",
    "b.csv": b"id,name\n2,bob",          # no trailing newline
    "c.csv": b"id,name\r\n3,cy\r\n",     # CRLF
}


def test_skip_header_rows_keeps_one_header(mod):
    root, _ = _write(THREE)
    data, md = _run(mod, root, merge_skip_header_rows=True)
    assert data == b"id,name\n1,ann\n2,bob\n3,cy\r\n"
    assert md["files_copied"].value == 3


def test_default_is_plain_byte_concatenation(mod):
    root, _ = _write(THREE)
    data, _ = _run(mod, root)
    assert data == b"".join(THREE[n] for n in sorted(THREE))


def test_first_file_without_trailing_newline_gets_one(mod):
    root, _ = _write({"a.csv": b"h\n1", "b.csv": b"h\n2\n", "c.csv": b"h\n"})  # c is header-only
    data, _ = _run(mod, root, merge_skip_header_rows=True)
    assert data == b"h\n1\n2\n"


def test_requires_merge(mod):
    with pytest.raises(Exception, match="merge_skip_header_rows requires copy_behavior='merge'"):
        mod.CloudStorageCopyAssetComponent(
            asset_key="m", source_path="memory://x/src", wildcard="*.csv",
            sink_path="memory://x/out", copy_behavior="flatten", merge_skip_header_rows=True,
        )
