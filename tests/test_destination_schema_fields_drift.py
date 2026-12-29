"""Every ingestion schema.json with a `destination` field must carry enough metadata for
a UI to build a destination-picker form from schema.json alone, per dagster-component-templates
feedback: "Ingestion schemas: declare destinations and field rules in schema.json, so every UI
can build the form from it". Specifically:
  - `destination` has an `enum` of supported dlt destinations
  - `destination_credentials_url` has the `x-dagster-destination-fields` credential-field map
  - `bucket_url` and `athena_query_result_bucket` each have the right `x-dagster-visible-when`
    rule, so they only show up for the destinations that actually use them

This only pins the parts a UI actually keys off of (the enum, the credential-field map, the
two visible-when rules) -- not label/description wording, which is free to vary per component
and is NOT asserted here. `tools/sync_destination_schema_fields.py` is what keeps new/fixed
components in sync with the canonical (notion_ingestion) shape; this test is what catches a
future edit drifting one component away from it again.
"""
import json
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
REFERENCE = ROOT / "assets/ingestion/notion_ingestion/schema.json"

# dlt_load_collection and dlt_rest_api_source are generic/meta dlt components that
# legitimately support one more destination (dlt's generic "sqlalchemy" destination,
# covering mysql/mariadb/sqlite/oracle/etc, which has no standalone dlt destination name)
# than every vendor-specific component -- a real superset, not drift.
EXTRA_DESTINATION_ALLOWED = {
    "assets/ingestion/dlt_load_collection/schema.json",
    "assets/ingestion/dlt_rest_api_source/schema.json",
}

VISIBLE_WHEN_CANONICAL = {"field": "destination", "values": ["filesystem", "databricks", "athena"]}
ATHENA_VISIBLE_WHEN_CANONICAL = {"field": "destination", "values": ["athena"]}


def _canonical_enum() -> set[str]:
    attrs = json.loads(REFERENCE.read_text(encoding="utf-8"))["attributes"]
    return set(attrs["destination"]["enum"])


def _canonical_destination_fields() -> dict:
    attrs = json.loads(REFERENCE.read_text(encoding="utf-8"))["attributes"]
    return attrs["destination_credentials_url"]["x-dagster-destination-fields"]


def _schemas_with_destination():
    for p in sorted(ROOT.glob("assets/ingestion/*/schema.json")):
        attrs = json.loads(p.read_text(encoding="utf-8")).get("attributes") or {}
        if "destination" in attrs:
            yield p, attrs


def test_destination_enum_covers_canonical_set():
    canon = _canonical_enum()
    for p, attrs in _schemas_with_destination():
        enum = set(attrs["destination"].get("enum") or [])
        rel = p.relative_to(ROOT).as_posix()
        assert enum, f"{rel}: destination has no enum"
        if rel in EXTRA_DESTINATION_ALLOWED:
            assert enum >= canon, f"{rel}: missing canonical destinations {canon - enum}"
        else:
            assert enum == canon, f"{rel}: destination enum drifted from canonical set"


def test_destination_credentials_url_has_canonical_fields():
    canon = _canonical_destination_fields()
    canon_options = set(canon["options"])
    for p, attrs in _schemas_with_destination():
        rel = p.relative_to(ROOT).as_posix()
        cred = attrs.get("destination_credentials_url") or {}
        fields = cred.get("x-dagster-destination-fields")
        assert fields, f"{rel}: destination_credentials_url missing x-dagster-destination-fields"
        options = set(fields.get("options") or {})
        if rel in EXTRA_DESTINATION_ALLOWED:
            assert options >= canon_options, f"{rel}: missing canonical destination options"
            for k in canon_options:
                assert fields["options"][k] == canon["options"][k], f"{rel}: {k} option drifted"
        else:
            assert fields == canon, f"{rel}: x-dagster-destination-fields drifted from canonical"


def test_bucket_url_visible_when_matches_canonical():
    for p, attrs in _schemas_with_destination():
        rel = p.relative_to(ROOT).as_posix()
        bucket = attrs.get("bucket_url") or {}
        assert bucket.get("x-dagster-visible-when") == VISIBLE_WHEN_CANONICAL, (
            f"{rel}: bucket_url's x-dagster-visible-when drifted from canonical"
        )


def test_athena_query_result_bucket_visible_when_matches_canonical():
    for p, attrs in _schemas_with_destination():
        rel = p.relative_to(ROOT).as_posix()
        athena = attrs.get("athena_query_result_bucket") or {}
        assert athena.get("x-dagster-visible-when") == ATHENA_VISIBLE_WHEN_CANONICAL, (
            f"{rel}: athena_query_result_bucket's x-dagster-visible-when drifted from canonical"
        )
