"""AF18: BTEQ `.IMPORT VARTEXT` blocks -> parse_bteq_import (a checked mapping) -> import_vartext /
import_bteq, against the fake teradatasql driver of test_teradata_resource."""
import pytest

from .test_teradata_resource import _DatabaseError, _resource, db, mod  # noqa: F401  (fixtures)

BLOCK = """
.IMPORT VARTEXT ',' FILE = orders.csv, SKIP = 1
.QUIET ON
.REPEAT *
USING (id VARCHAR(10), amount VARCHAR(20), note VARCHAR(50))
INSERT INTO stage.orders (id, amount, note, src) VALUES (:id, :amount, :note, 'a:b');
.IMPORT RESET
"""


def test_parse_maps_a_vartext_block(mod):
    spec = mod.parse_bteq_import(BLOCK)
    assert spec == {
        "path": "orders.csv", "delimiter": ",", "skip": 1, "max_rows": None,
        "columns": ["id", "amount", "note"],
        "sql": "INSERT INTO stage.orders (id, amount, note, src) VALUES (:id, :amount, :note, 'a:b')",
    }


def test_no_repeat_is_one_record_and_default_delimiter_is_a_bar(mod):
    spec = mod.parse_bteq_import(".IMPORT VARTEXT FILE=x.txt\nUSING (a VARCHAR(5)) INSERT INTO t VALUES (:a);")
    assert spec["delimiter"] == "|" and spec["max_rows"] == 1 and spec["skip"] == 0
    assert mod.parse_bteq_import(
        ".IMPORT VARTEXT FILE=x.txt\n.REPEAT 5 PACK 100\nUSING (a VARCHAR(5)) INSERT INTO t VALUES (:a);")["max_rows"] == 5


@pytest.mark.parametrize("block, reason", [
    (".IMPORT DATA FILE=x.dat\nUSING (a INTEGER) INSERT INTO t VALUES (:a);", "DATA is not mapped"),
    (".IMPORT REPORT FILE=x\nUSING (a VARCHAR(5)) INSERT INTO t VALUES (:a);", "REPORT is not mapped"),
    (".IMPORT VARTEXT FILE=x\nUSING (a INTEGER) INSERT INTO t VALUES (:a);", "must be VARCHAR"),
    (".IMPORT VARTEXT FILE=x\nUSING (a VARCHAR(5)) INSERT INTO t VALUES (:b);", ":b is not one of"),
    (".IMPORT VARTEXT DDNAME=x\nUSING (a VARCHAR(5)) INSERT INTO t VALUES (:a);", "DDNAME"),
    (".IMPORT VARTEXT FILE=x\n.SET ERRORLEVEL 3807 SEVERITY 0\nUSING (a VARCHAR(5)) INSERT INTO t VALUES (:a);", ".SET"),
    (".IMPORT VARTEXT FILE=x\nUSING (a VARCHAR(5)) INSERT INTO t VALUES (:a); DELETE FROM u;", "one request"),
    ("USING (a VARCHAR(5)) INSERT INTO t VALUES (:a);", "no .IMPORT"),
])
def test_what_does_not_map_says_why(mod, block, reason):
    with pytest.raises(ValueError, match=reason):
        mod.parse_bteq_import(block)


def test_import_bteq_loads_in_one_transaction_with_nulls_and_skip(mod, db, monkeypatch, tmp_path):
    (tmp_path / "orders.csv").write_text("id,amount,note\n1,9.5,first\n2,,\n3,7,x\n", encoding="utf-8")
    r = _resource(mod, monkeypatch)
    out = r.import_bteq(BLOCK, base_dir=str(tmp_path), batch_size=2)
    assert out == {"rows": 3, "batches": 2}
    con = db.connections[0]
    sql = "INSERT INTO stage.orders (id, amount, note, src) VALUES (?, ?, ?, 'a:b')"
    assert con.log == [(sql, [["1", "9.5", "first"], ["2", None, None]]), (sql, [["3", "7", "x"]])]
    assert con.autocommit is False and con.committed and not con.rolled_back


def test_placeholders_bind_in_request_order(mod, db, monkeypatch, tmp_path):
    (tmp_path / "f.txt").write_text("a|b\n", encoding="utf-8")
    r = _resource(mod, monkeypatch)
    r.import_vartext(str(tmp_path / "f.txt"), "UPDATE t SET y = :y WHERE x = :x", ["x", "y"])
    assert db.connections[0].log == [("UPDATE t SET y = ? WHERE x = ?", [["b", "a"]])]


def test_a_short_record_or_a_database_error_rolls_back(mod, db, monkeypatch, tmp_path):
    (tmp_path / "f.txt").write_text("1|a\n2\n", encoding="utf-8")
    r = _resource(mod, monkeypatch)
    with pytest.raises(ValueError, match="line 2: 1 fields"):
        r.import_vartext(str(tmp_path / "f.txt"), "INSERT INTO t VALUES (:a, :b)", ["a", "b"])
    (tmp_path / "g.txt").write_text("1|a\n", encoding="utf-8")
    db.handler = lambda sql, params: _DatabaseError("[Error 2801] Duplicate unique prime key error")
    with pytest.raises(_DatabaseError):
        r.import_vartext(str(tmp_path / "g.txt"), "INSERT INTO t VALUES (:a, :b)", ["a", "b"])
    assert db.connections[-1].rolled_back and not db.connections[-1].committed


def test_session_import_shares_the_session_and_sets_activity_count(mod, db, monkeypatch, tmp_path):
    (tmp_path / "orders.csv").write_text("h\n1,2,3\n", encoding="utf-8")
    r = _resource(mod, monkeypatch)
    with r.session() as s:
        s.execute("CREATE VOLATILE TABLE vt (a INT) ON COMMIT PRESERVE ROWS")
        s.import_bteq(BLOCK, base_dir=str(tmp_path))
        assert s.activity_count == 1
    assert len(db.connections) == 1
    assert db.connections[0].log[1][1] == [["1", "2", "3"]]
