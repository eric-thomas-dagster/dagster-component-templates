"""The registry describes the real component (not the first enum's docstring) and search finds it by check type."""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
ROOT = HERE.parent.parent


def test_schema_description_is_concise_and_check_types_are_still_searchable():
    """The description used to literally be the first enum's docstring ("Comparison operators...")
    -- a real bug, still guarded against below. It was then fixed into a single ~1900-character
    sentence naming every check type by its snake_case field name, which a user flagged directly
    as "TOO long and doesn't say what it can really do." The description is now short, human
    prose; check-type keyword coverage for search lives in `tags` (already duplicated into
    manifest.json's own `tags`/`keywords`, covered by test_manifest_keywords_cover_check_type_searches
    below), not crammed into the free-text description."""
    schema = json.loads((HERE / "schema.json").read_text(encoding="utf-8"))
    desc = schema["description"]
    assert "Comparison operators" not in desc and "Comparison operators" not in schema["summary"]
    assert len(desc) < 600, f"description regressed back toward a wall of text ({len(desc)} chars)"
    for tag in ("referential integrity", "volume anomaly", "row count check", "null check", "snowflake"):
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
