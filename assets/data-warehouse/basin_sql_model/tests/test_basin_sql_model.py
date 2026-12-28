"""BasinSqlModelComponent. Cloudflare's answers are made up in the documented shape. Saving is tested for real with PyIceberg, on a
local catalog in place of Basin's: same calls, other address."""
from types import SimpleNamespace

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()
pd = pytest.importorskip("pandas")
QUERY = ("POST", "https://api.sql.cloudflarestorage.com/api/v1/accounts/acc/basin-sql/query/shop".split("/accounts/acc/")[1])


def make(**more):
    return mod.BasinSqlModelComponent(**{"asset_name": "basin/default/daily", "query": "SELECT day, n FROM default.orders", "bucket": "shop", "account_id": "acc", "api_token_env_var": "CF_TOKEN", **more})


def answer(rows, schema=(("day", "Date32"), ("n", "Int64"))):
    return {"request_id": "r", "schema": [{"name": n, "type": t} for n, t in schema], "rows": rows, "metrics": {"r2_requests_count": 1, "files_scanned": 2, "bytes_scanned": 100}}


def run(component, **kwargs):
    (asset,) = component.build_defs(SimpleNamespace(path=".")).assets
    return dg.materialize([asset], **kwargs)


def test_rows_become_a_typed_table(cloudflare):
    cloudflare.answers[QUERY] = answer(
        [{"i": 1, "f": 1.5, "s": "a", "b": True, "t": "2026-01-01T00:00:00Z", "d": "2026-01-01", "l": [1]}, {"i": None, "f": None, "s": None, "b": None, "t": None, "d": None, "l": None}],
        [("i", "Int64"), ("f", "f64"), ("s", "Utf8"), ("b", "Boolean"), ("t", "Timestamp(Microsecond, Some(\"UTC\"))"), ("d", "Date32"), ("l", "List(Int64)")],
    )
    result = run(make())
    frame = result.output_for_node("basin__default__daily")
    assert [str(t) for t in frame.dtypes][:4] == ["Int64", "float64", str(frame["s"].dtype), "boolean"]
    assert frame["t"][0] == pd.Timestamp("2026-01-01", tz="UTC") and str(frame["d"][0]) == "2026-01-01" and frame["l"][0] == [1]
    assert cloudflare.calls[-1][2] == {"warehouse": "acc_shop", "query": "SELECT day, n FROM default.orders\nLIMIT 10000"}  # without a LIMIT, Basin gives 500
    metadata = result.asset_materializations_for_node("basin__default__daily")[0].metadata
    assert metadata["basin/bytes_scanned"].value == 100 and "| i | f |" in metadata["preview"].value


def test_an_empty_result_without_metrics(cloudflare):
    cloudflare.answers[QUERY] = {"schema": [{"name": "n", "type": "Int64"}], "rows": []}
    assert list(run(make()).output_for_node("basin__default__daily").columns) == ["n"]


def test_a_result_is_never_cut_off(cloudflare, monkeypatch):
    monkeypatch.setattr(mod, "_MOST_ROWS", 2)
    data = [{"day": "2026-01-01", "n": i} for i in range(5)]

    def page(kwargs):
        sql = kwargs["json"]["query"]
        start = int(sql.split("OFFSET ")[1]) if "OFFSET" in sql else 0
        return answer(data[start:start + 2])

    cloudflare.answers[QUERY] = page
    with pytest.raises(dg.Failure, match="order_by"):
        run(make())
    assert run(make(order_by="n")).output_for_node("basin__default__daily")["n"].tolist() == [0, 1, 2, 3, 4]
    assert cloudflare.calls[-1][2]["query"] == "SELECT * FROM (\nSELECT day, n FROM default.orders\n) AS result ORDER BY n LIMIT 2 OFFSET 4"
    with pytest.raises(dg.Failure, match="max_rows"):
        run(make(order_by="n", max_rows=3))
    cloudflare.calls.clear()
    assert len(run(make(query="SELECT day, n FROM default.orders LIMIT 2;")).output_for_node("basin__default__daily")) == 2  # your own LIMIT is kept
    assert len(cloudflare.calls) == 1


def test_what_basin_says_is_passed_on(cloudflare, monkeypatch):
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    cloudflare.answers[QUERY] = (400, [{"code": 40003, "message": "invalid SQL: near FORM"}])
    with pytest.raises(mod._BasinError, match="near FORM"):
        run(make())
    assert len(cloudflare.calls) == 1
    turns = iter([(500, [{"code": 80001, "message": "edge service call failed"}]), answer([])])
    cloudflare.answers[QUERY] = lambda kwargs: next(turns)
    assert run(make()).success


def test_partitions_fill_in_the_query(cloudflare):
    cloudflare.answers[QUERY] = answer([])
    run(make(query="SELECT * FROM default.o WHERE d = '{partition_key}' AND t < '{partition_end}'", partition_type="daily", partition_start="2026-01-01"), partition_key="2026-01-02")
    assert "d = '2026-01-02' AND t < '2026-01-03T00:00:00+00:00'" in cloudflare.calls[-1][2]["query"]


def test_upstream_comes_from_the_query():
    pytest.importorskip("sqlglot")
    keys = lambda c: {k.to_user_string() for k in c._upstream()}  # noqa: E731
    assert keys(make(query="WITH a AS (SELECT * FROM default.orders WHERE d = '{partition_key}') SELECT * FROM a JOIN raw.web.clicks c ON c.id = a.id")) == {"basin/default/orders", "basin/raw/web/clicks"}
    assert keys(make(deps=["x/y"])) == {"x/y"}
    assert keys(make(query="SELECT * FROM default.daily")) == set()  # reading its own table isn't a dependency


@pytest.mark.parametrize("more", [{"write_mode": "merge"}, {"save_as": "daily"}, {"write_mode": "replace_partition", "save_as": "a.b"}, {"save_as": "a.b", "partition_type": "daily", "partition_start": "2026-01-01"}])
def test_settings_that_cannot_work_are_refused_at_load(more):
    with pytest.raises(ValueError):
        make(**more).build_defs(SimpleNamespace(path="."))


# --- saving, with a real Iceberg catalog on disk ---

@pytest.fixture
def catalog(tmp_path, monkeypatch):
    pytest.importorskip("pyiceberg")
    pytest.importorskip("sqlalchemy")
    from pyiceberg.catalog.sql import SqlCatalog

    made = SqlCatalog("basin", uri=f"sqlite:///{(tmp_path / 'c.db').as_posix()}", warehouse=f"file://{(tmp_path / 'w').as_posix()}", **{"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"})  # its other file layer can't read Windows paths
    monkeypatch.setattr(mod.BasinSqlModelComponent, "_catalog", lambda self, basin: made)
    return made


def saved(catalog):
    return sorted(catalog.load_table("default.daily").scan().to_arrow().to_pylist(), key=str)


def test_replace_makes_the_table_and_takes_new_columns(cloudflare, catalog):
    cloudflare.answers[QUERY] = answer([{"day": "2026-01-01", "n": 1}, {"day": "2026-01-02", "n": None}])
    model = make(save_as="default.daily")
    result = run(model)
    assert [(r["day"].isoformat(), r["n"]) for r in saved(catalog)] == [("2026-01-01", 1), ("2026-01-02", None)]
    assert result.asset_materializations_for_node("basin__default__daily")[0].metadata["basin/snapshot_id"].value
    cloudflare.answers[QUERY] = answer([{"day": "2026-01-03", "n": 3, "who": "x"}], (("day", "Date32"), ("n", "Int64"), ("who", "Utf8")))
    run(model)
    assert [(r["n"], r["who"]) for r in saved(catalog)] == [(3, "x")]


def test_every_type_can_be_saved(cloudflare, catalog):
    cloudflare.answers[QUERY] = answer(
        [{"day": "2026-01-01", "t": "2026-01-01T01:02:03Z", "u": "2026-01-01T01:02:03.5", "m": "1.50", "o": "?", "b": True, "l": [1, 2]}, dict.fromkeys(("day", "t", "u", "m", "o", "b", "l"))],
        (("day", "Date32"), ("t", "Timestamp(Microsecond, Some(\"UTC\"))"), ("u", "Timestamp(Nanosecond, None)"), ("m", "Decimal128(10, 2)"), ("o", "SomethingNew"), ("b", "Boolean")),
    )
    got = cloudflare.answers[QUERY]
    got["schema"].append({"name": "l", "descriptor": {"type": {"name": "list", "item": {"type": {"name": "int64"}, "nullable": True}}, "nullable": True}})
    run(make(save_as="default.daily"))
    row = next(r for r in saved(catalog) if r["day"])
    assert (str(row["m"]), row["o"], row["b"], row["l"], row["u"].microsecond) == ("1.50", "?", True, [1, 2], 500000) and row["t"].tzinfo


def test_append_adds(cloudflare, catalog):
    cloudflare.answers[QUERY] = answer([{"day": "2026-01-01", "n": 1}])
    for _ in range(2):
        run(make(save_as="default.daily", write_mode="append"))
    assert len(saved(catalog)) == 2


def test_replace_partition_is_safe_to_run_again(cloudflare, catalog):
    model = make(save_as="default.daily", write_mode="replace_partition", partition_column="day", partition_type="daily", partition_start="2026-01-01")
    for day, n in (("2026-01-01", 1), ("2026-01-02", 2), ("2026-01-02", 3)):
        cloudflare.answers[QUERY] = answer([{"day": day, "n": n}])
        run(model, partition_key=day)
    assert [r["n"] for r in saved(catalog)] == [1, 3]
    cloudflare.answers[QUERY] = answer([{"day": "2026-01-01", "n": 9}, {"day": "2026-01-02", "n": 9}])
    with pytest.raises(dg.Failure, match="also has day = 2026-01-01"):
        run(model, partition_key="2026-01-02")
    assert [r["n"] for r in saved(catalog)] == [1, 3]


def test_the_catalog_address_comes_from_cloudflare(cloudflare, monkeypatch):
    rest = pytest.importorskip("pyiceberg.catalog.rest")
    cloudflare.answers[("GET", "basin-catalog/shop")] = {"name": "acc_shop", "catalog_uri": "https://catalog.example/acc/shop"}
    monkeypatch.setattr(rest, "RestCatalog", lambda **kwargs: kwargs)
    component = make()
    assert component._catalog(mod._Basin(component)) == {"name": "basin", "warehouse": "acc_shop", "uri": "https://catalog.example/acc/shop", "token": "t0ken"}
