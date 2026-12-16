"""schema.json `required` agrees with the pydantic model.

The Designer and the agents that build from the registry read a field's
`"required"` in schema.json: `true` means "you must set this". A field the
component's model gives a default (None, False, a value, a default_factory) is
optional, so marking it required sends people (and agents) off to fill in
things they don't need -- e.g. a whole `subscriptions` block on a monitor site
whose default is "off". Field-level `required` is also a boolean in
schema-spec.json (fieldDescriptor); a JSON-Schema style list there reads as
"this field is required".

AST only (no imports), so it runs across the whole registry cheaply.
"""
import ast
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _schemas():
    for f in sorted(ROOT.glob("*/*/schema.json")) + sorted(ROOT.glob("*/*/*/schema.json")):
        parts = f.relative_to(ROOT).parts
        if ".venv" in parts or "site-packages" in parts or parts[0] in {"dist", "node_modules"}:
            continue
        if (f.parent / "component.py").exists():
            yield f


def _has_default(node: ast.AnnAssign) -> bool:
    v = node.value
    if v is None:
        return False
    if isinstance(v, ast.Call) and getattr(v.func, "id", getattr(v.func, "attr", None)) == "Field":
        if v.args:
            a = v.args[0]
            return not (isinstance(a, ast.Constant) and a.value is Ellipsis)
        return any(k.arg in {"default", "default_factory"} for k in v.keywords)
    return not (isinstance(v, ast.Constant) and v.value is Ellipsis)


def _defaulted_fields(tree: ast.Module, cls_name: str) -> set[str]:
    classes = {n.name: n for n in tree.body if isinstance(n, ast.ClassDef)}
    out: set[str] = set()
    seen: set[str] = set()

    def walk(name: str):
        if name in seen or name not in classes:
            return
        seen.add(name)
        c = classes[name]
        for b in c.bases:  # same-file base classes first; subclass overrides win below
            walk(getattr(b, "id", ""))
        for st in c.body:
            if isinstance(st, ast.AnnAssign) and isinstance(st.target, ast.Name):
                if _has_default(st):
                    out.add(st.target.id)
                else:
                    out.discard(st.target.id)

    walk(cls_name)
    return out


def _offenders():
    bad = []
    for f in _schemas():
        try:
            data = json.loads(f.read_text(encoding="utf-8"))
        except ValueError:
            continue
        attrs = data.get("attributes")
        if not isinstance(attrs, dict):
            continue
        rel = str(f.parent.relative_to(ROOT)).replace("\\", "/")
        for name, spec in attrs.items():
            if isinstance(spec, dict) and "required" in spec and not isinstance(spec["required"], bool):
                bad.append(f"{rel}: {name}: field-level required must be true/false, not {spec['required']!r}")
        cls = (data.get("component_type") or "").rsplit(".", 1)[-1]
        if not cls:
            continue
        try:
            tree = ast.parse((f.parent / "component.py").read_text(encoding="utf-8"))
        except (SyntaxError, ValueError):
            continue
        defaulted = _defaulted_fields(tree, cls)
        for name, spec in attrs.items():
            if isinstance(spec, dict) and spec.get("required") is True and name in defaulted:
                bad.append(f"{rel}: {name}: required in schema.json but the model gives it a default")
    return bad


def test_schema_required_never_lists_a_defaulted_field():
    bad = _offenders()
    assert not bad, "schema.json required mismatches:\n  " + "\n  ".join(bad)


if __name__ == "__main__":
    for b in _offenders():
        print(b)
