"""The "own a sensor + an asset together" file-arrival ingestion components
(sftp_ingestion, s3_ingestion, gcs_ingestion, adls_ingestion) are deliberately
NOT byte-identical -- each has genuinely different source-specific logic
(paramiko vs. boto3 vs. google-cloud-storage vs. azure-storage-file-datalake).
But they share a SOURCE-AGNOSTIC CONTRACT: the same field names and the same
allowed enum values for dedup/schema-change/success/failure handling, so a
person who has configured one of these four components already knows the
shape of the other three.

This test catches CONTRACT drift (a field renamed, or an enum value added to
one sibling but not the others) without requiring byte-identical code -- see
assets/ingestion/sftp_ingestion/component.py's own module docstring for the
full source-agnostic/source-specific split this was built against.
"""
import ast
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent / "assets" / "ingestion"
COMPONENTS = ["sftp_ingestion", "s3_ingestion", "gcs_ingestion", "adls_ingestion"]

# Fields every one of these components must declare with the IDENTICAL
# annotation string and (where applicable) the identical Literal enum values.
SHARED_FIELD_NAMES = {
    "file_pattern",
    "max_files_per_tick",
    "dedup_mode",
    "on_schema_change",
    "on_success",
    "on_failure",
    "retry_policy_max_retries",
    "retry_policy_delay_seconds",
    "retry_policy_backoff",
    "schedule_cron",
    "schedule_timezone",
    "on_missing_file",
}


def _field_annotations(rel: str) -> dict:
    """Return {field_name: annotation_source} for every class-level
    AnnAssign in the component's module (covers every class defined in it,
    which is fine -- field NAMES are unique enough across this repo's
    components that a name collision would itself be worth catching)."""
    src = (ROOT / rel / "component.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    out = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef):
            for stmt in node.body:
                if isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
                    out[stmt.target.id] = ast.unparse(stmt.annotation)
    return out


def test_shared_ingestion_fields_have_identical_annotations_across_sources():
    per_component = {rel: _field_annotations(rel) for rel in COMPONENTS}
    ref_rel = COMPONENTS[0]
    ref = per_component[ref_rel]

    missing = {
        rel: sorted(SHARED_FIELD_NAMES - set(fields))
        for rel, fields in per_component.items()
    }
    missing = {rel: names for rel, names in missing.items() if names}
    assert not missing, f"ingestion components missing shared fields: {missing}"

    mismatches = []
    for field_name in sorted(SHARED_FIELD_NAMES):
        ref_annotation = ref[field_name]
        for rel in COMPONENTS[1:]:
            got = per_component[rel][field_name]
            if got != ref_annotation:
                mismatches.append(
                    f"{field_name}: {ref_rel}={ref_annotation!r} vs {rel}={got!r}"
                )
    assert not mismatches, "ingestion field contract drifted:\n" + "\n".join(mismatches)


def test_every_ingestion_component_has_a_schema_contract_helper():
    """Each component must inline its own _SCHEMA_CONTRACT_MAP/_resolve_schema_contract
    -- same allow_all/allow_new_columns/block_all keys, since on_schema_change's
    allowed values are only meaningful if every component maps them the same way."""
    for rel in COMPONENTS:
        src = (ROOT / rel / "component.py").read_text(encoding="utf-8")
        assert "_SCHEMA_CONTRACT_MAP" in src, f"{rel}: missing _SCHEMA_CONTRACT_MAP"
        for key in ("allow_all", "allow_new_columns", "block_all"):
            assert f'"{key}"' in src, f"{rel}: _SCHEMA_CONTRACT_MAP missing {key!r}"
