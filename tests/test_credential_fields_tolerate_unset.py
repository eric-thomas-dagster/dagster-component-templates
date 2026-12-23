"""Per dagster-component-templates feedback: "Ingestion components: an unset credential env
var should not stop the whole code location from loading". A credential field templated as
`{{ env.SOME_VAR }}` resolves to None when that env var is unset. Before the fix, every such
field was a required `str`, so this crashed the WHOLE code location at component-resolution
time with a pydantic ValidationError -- not just the one component that needed the secret.

This test has two layers:
  1. Static: every schema.json field marked `"ui:widget": "password"` (the UI's own "this is a
     secret" marker) must not be a plain required `str` in the matching component.py -- it must
     tolerate None at the type level.
  2. Dynamic: instantiating the component with those fields explicitly set to None, then calling
     build_defs(), must succeed. This is what actually proves the failure was pushed from
     component-resolution time to asset-execution time -- a guard placed too early (e.g. in
     build_defs's own immediate scope rather than inside a nested asset/sensor function) would
     fail this even though the static check above passes.

Reuses tools/validate_manifest.py's own instantiate-and-build_defs harness (the same one used
for L1 manifest validation) rather than re-implementing component loading.
"""
import json
import sys
import warnings
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tools"))
from validate_manifest import (  # noqa: E402
    _StubComponentLoadContext,
    _import_module_from_path,
    _pick_primary_yaml_doc,
)


def _password_fields(schema_path: Path) -> list[str]:
    attrs = json.loads(schema_path.read_text(encoding="utf-8")).get("attributes") or {}
    return [k for k, v in attrs.items() if isinstance(v, dict) and v.get("ui:widget") == "password"]


def _ingestion_components_with_secrets():
    for schema_path in sorted(ROOT.glob("assets/ingestion/*/schema.json")):
        fields = _password_fields(schema_path)
        if fields:
            yield schema_path.parent, fields


CASES = list(_ingestion_components_with_secrets())


def test_found_a_reasonable_number_of_secret_bearing_components():
    # Sanity check the discovery mechanism itself -- if this drops to 0 or a handful,
    # something about schema.json's ui:widget convention or this glob broke.
    assert len(CASES) >= 100


@pytest.mark.parametrize("comp_dir,fields", CASES, ids=[str(c.relative_to(ROOT)) for c, _ in CASES])
def test_credential_field_is_not_a_bare_required_str(comp_dir: Path, fields: list[str]):
    src = (comp_dir / "component.py").read_text(encoding="utf-8")
    bad = []
    for field in fields:
        import re
        m = re.search(r"^    " + re.escape(field) + r":\s*([^\n=]+?)\s*=\s*Field\(([^\n)]*)", src, re.M)
        assert m, f"{field}: could not find its Field() declaration in {comp_dir / 'component.py'}"
        type_str, field_kwargs_start = m.group(1).strip(), m.group(2)
        if type_str == "str" and "default" not in field_kwargs_start:
            # default= might be on a later line for a multi-line Field() -- check the whole call.
            i = src.index("Field(", m.start())
            depth, j = 1, i + len("Field(")
            while depth > 0:
                if src[j] == "(":
                    depth += 1
                elif src[j] == ")":
                    depth -= 1
                j += 1
            if "default" not in src[i:j]:
                bad.append(field)
    assert not bad, (
        f"{comp_dir.name}: credential field(s) {bad} are still a bare required `str` -- "
        "an unset `{{ env.X }}` template will crash the whole code location at load time"
    )


@pytest.mark.parametrize("comp_dir,fields", CASES, ids=[str(c.relative_to(ROOT)) for c, _ in CASES])
def test_build_defs_tolerates_the_credential_fields_being_unset(comp_dir: Path, fields: list[str]):
    example_yaml = comp_dir / "example.yaml"
    if not example_yaml.exists():
        pytest.skip("no example.yaml")
    with example_yaml.open(encoding="utf-8") as f:
        docs = list(yaml.safe_load_all(f))
    primary = _pick_primary_yaml_doc(docs)
    if primary is None:
        pytest.skip("example.yaml has no single parseable document with type: + attributes:")

    attributes = dict(primary.get("attributes", {}) or {})
    for field in fields:
        attributes[field] = None  # simulates `{{ env.UNSET_VAR }}` resolving to None

    type_str = primary.get("type", "")
    cls_name = type_str.rsplit(".", 1)[-1]

    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            mod = _import_module_from_path(comp_dir / "component.py")
    except ModuleNotFoundError as exc:
        pytest.skip(f"optional dependency missing: {exc}")

    cls = getattr(mod, cls_name, None)
    if cls is None:
        pytest.skip(f"class {cls_name!r} not found in component.py")

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        try:
            instance = cls(**attributes)
        except TypeError:
            if hasattr(cls, "model_validate"):
                instance = cls.model_validate(attributes)
            else:
                raise

        ctx = _StubComponentLoadContext()
        defs = instance.build_defs(ctx)

    assert defs is not None, (
        f"{comp_dir.name}: build_defs() returned None with credential field(s) {fields} unset"
    )
