"""The pipeline interpreter block is engine-neutral and copied verbatim into each *_pipeline component that has
pipeline mode (components stay self-contained). This fails if a copy drifts: change one, copy it to the others."""
import pathlib

TRANSFORMS = pathlib.Path(__file__).resolve().parents[2]
BEGIN, END = "# BEGIN pipeline-engine interpreter", "# END pipeline-engine interpreter"
CARRIERS = ("pandas_pipeline", "polars_pipeline", "warehouse_pipeline", "pyspark_pipeline", "snowpark_pipeline",
            "../data-warehouse/snowflake_pipeline", "../data-warehouse/databricks_pipeline",
            "../analytics/ml_pipeline")


def _block(name: str) -> str:
    text = (TRANSFORMS / name / "component.py").read_text(encoding="utf-8")
    assert text.count(BEGIN) == 1 and text.count(END) == 1, f"{name}: interpreter markers missing or repeated"
    return text[text.index(BEGIN):text.index(END)]


def test_every_copy_of_the_interpreter_is_identical():
    blocks = {name: _block(name) for name in CARRIERS}
    reference = blocks[CARRIERS[0]]
    drifted = [name for name, block in blocks.items() if block != reference]
    assert not drifted, f"interpreter block differs from {CARRIERS[0]} in: {drifted}"


CHECKS_BEGIN = "# BEGIN pipeline-engine checks and persisted variables"
CHECKS_END = "# END pipeline-engine checks and persisted variables"
CHECKS_CARRIERS = ("pyspark_pipeline", "../data-warehouse/databricks_pipeline")


def test_every_copy_of_the_checks_and_persisted_variables_block_is_identical():
    blocks = {}
    for name in CHECKS_CARRIERS:
        text = (TRANSFORMS / name / "component.py").read_text(encoding="utf-8")
        assert text.count(CHECKS_BEGIN) == 1 and text.count(CHECKS_END) == 1, f"{name}: checks block markers missing or repeated"
        blocks[name] = text[text.index(CHECKS_BEGIN):text.index(CHECKS_END)]
    drifted = [name for name, block in blocks.items() if block != blocks[CHECKS_CARRIERS[0]]]
    assert not drifted, f"checks block differs from {CHECKS_CARRIERS[0]} in: {drifted}"
