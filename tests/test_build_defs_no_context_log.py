"""build_defs receives a ComponentLoadContext, which has no `.log` (only run/execution contexts do).
`context.log` there raises AttributeError and fails every project that loads the component.
Nested functions (asset/op bodies, whose `context` is an execution context) are ignored."""
import ast
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
SKIP = {".venv", "node_modules", ".git", "dagster_community_components"}


def _offenders():
    out = []
    for f in ROOT.rglob("component.py"):
        if SKIP & set(f.relative_to(ROOT).parts):
            continue
        try:
            tree = ast.parse(f.read_text(encoding="utf-8"))
        except SyntaxError:
            continue
        for fn in ast.walk(tree):
            if not (isinstance(fn, ast.FunctionDef) and fn.name == "build_defs" and len(fn.args.args) >= 2):
                continue
            ctx = fn.args.args[1].arg

            def visit(node):
                for ch in ast.iter_child_nodes(node):
                    if isinstance(ch, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef)):
                        continue
                    if isinstance(ch, ast.Attribute) and ch.attr == "log" and isinstance(ch.value, ast.Name) and ch.value.id == ctx:
                        out.append(f"{f.relative_to(ROOT)}:{ch.lineno}")
                    visit(ch)

            visit(fn)
    return out


def test_no_context_log_in_build_defs():
    assert _offenders() == []
