"""The JSON path mappings block is inlined in cloud_storage_copy_asset and adls_to_database_asset: keep the
two copies identical."""
import pathlib
import re

HERE = pathlib.Path(__file__).resolve().parent.parent
OTHER = HERE.parent / "adls_to_database_asset" / "component.py"
_BLOCK = re.compile(r"# BEGIN JSON path mappings.*?# END JSON path mappings", re.S)


def _block(path):
    m = _BLOCK.search(path.read_text(encoding="utf-8").replace("\r\n", "\n"))
    assert m, f"no JSON path mappings block in {path}"
    return m.group(0)


def test_json_path_mappings_block_is_identical():
    if not OTHER.exists():  # the components can be installed one at a time
        return
    assert _block(HERE / "component.py") == _block(OTHER)
