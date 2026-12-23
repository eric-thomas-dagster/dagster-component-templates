"""The `text_case` op on PySparkPipelineComponent, against a real local Spark session."""


def test_cases(mod, spark):
    df = spark.createDataFrame([("SAM MOORE", 1), ("kira evans", 2), (None, 3)], ["name", "n"])
    got = {}
    for case in ("upper", "lower", "title", "sentence"):
        out = mod._apply_op(spark, df, {"op": "text_case", "columns": ["name"], "case": case}, {})
        got[case] = [r.name for r in out.orderBy("n").collect()]
    assert got == {
        "upper": ["SAM MOORE", "KIRA EVANS", None], "lower": ["sam moore", "kira evans", None],
        "title": ["Sam Moore", "Kira Evans", None], "sentence": ["Sam moore", "Kira evans", None],
    }
