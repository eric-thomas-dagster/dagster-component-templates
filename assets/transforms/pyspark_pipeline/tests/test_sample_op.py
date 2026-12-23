"""The `sample` op on PySparkPipelineComponent: exact row counts, random (seedable) or the first rows."""
import pytest


def _df(spark):
    return spark.createDataFrame([(i, i * 10) for i in range(20)], ["id", "v"])


def test_random_n_exact_and_seed_repeatable(mod, spark):
    a = mod._apply_op(spark, _df(spark), {"op": "sample", "n": 5, "seed": 3}, {}).collect()
    b = mod._apply_op(spark, _df(spark), {"op": "sample", "n": 5, "seed": 3}, {}).collect()
    assert len(a) == 5 and sorted(r.id for r in a) == sorted(r.id for r in b)


def test_fraction_exact_count(mod, spark):
    assert mod._apply_op(spark, _df(spark), {"op": "sample", "fraction": 0.25}, {}).count() == 5


def test_not_random_first_rows(mod, spark):
    out = mod._apply_op(spark, _df(spark), {"op": "sample", "n": 3, "random": False}, {}).collect()
    assert len(out) == 3


@pytest.mark.parametrize("op", [{"op": "sample"}, {"op": "sample", "n": 1, "fraction": 0.1}])
def test_bad_settings(mod, spark, op):
    with pytest.raises(ValueError, match="sample op"):
        mod._apply_op(spark, _df(spark), op, {})
