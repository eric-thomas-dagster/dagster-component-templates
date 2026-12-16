"""The registry describes the real component (not the first enum's docstring) and search finds it by check type."""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
ROOT = HERE.parent.parent


def test_schema_describes_check_types_blocking_severity_and_sources():
    schema = json.loads((HERE / "schema.json").read_text(encoding="utf-8"))
    desc = schema["description"]
    assert "Comparison operators" not in desc and "Comparison operators" not in schema["summary"]
    for word in ("row_count_check", "null_check", "uniqueness_check", "cross_table_validation", "custom_sql_check",
                 "anomaly_detection", "blocking", "severity", "data_source_type", "Snowflake"):
        assert word in desc, word
    for tag in ("referential integrity", "volume anomaly", "row count check", "null check"):
        assert tag in schema["tags"], tag


def test_readme_fields_section_lists_component_and_per_check_fields():
    readme = (HERE / "README.md").read_text(encoding="utf-8")
    fields = readme[readme.index("## Fields"):readme.index("## Key Features")]
    for name in ("`row_count_check`", "`cross_table_validation`", "`data_source_type`", "`database_resource_key`",
                 "`blocking`", "`severity`", "`allowed_failures`"):
        assert name in fields, name


def test_manifest_keywords_cover_check_type_searches():
    entry = next(c for c in json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))["components"]
                 if c["id"] == "enhanced_data_quality_checks")
    assert "Comparison operators" not in entry["description"] + entry["agent_hints"]["outputs"]
    for kw in ("referential integrity", "volume anomaly", "row count", "null check", "uniqueness", "data quality checks"):
        assert kw in entry["keywords"], kw
