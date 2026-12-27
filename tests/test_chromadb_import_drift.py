"""Dagster+ puts older opentelemetry packages first on the path, which chromadb can't be imported with. The block that gets
around it is copied into each component that uses chromadb, so that every component.py works on its own."""
import os
import pathlib
import re
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
BEGIN = "# BEGIN shared chromadb import"
END = "# END shared chromadb import"
USES = re.compile(r"^[ \t]*(?:import chromadb\b|from chromadb\b)", re.M)


def _sources():
    found = {}
    for top in ("assets", "resources", "sensors", "jobs", "integrations", "observations", "asset_checks"):
        for path in (ROOT / top).rglob("component.py"):
            src = path.read_text(encoding="utf-8")
            if USES.search(src):
                found[path.relative_to(ROOT).as_posix()] = src
    return found


def _block(src):
    return src[src.index(BEGIN): src.index(END) + len(END)]


def test_every_component_that_uses_chromadb_has_the_same_block():
    sources = _sources()
    assert len(sources) >= 12
    assert all(BEGIN in src for src in sources.values()), [k for k, src in sources.items() if BEGIN not in src]
    assert len({_block(src) for src in sources.values()}) == 1


def test_it_is_called_before_every_import():
    for rel, src in _sources().items():
        rest = src.replace(_block(src), "").splitlines()
        for i, line in enumerate(rest):
            if USES.match(line):
                assert rest[i - 1].strip() == "_ready_chromadb()", f"{rel}: {line.strip()}"


def _package(folder, name, files):
    for file, text in files.items():
        path = folder / name / file
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")


def test_chromadb_loads_beside_dagster_plus_packages(tmp_path):
    old, new = tmp_path / "otel-auto-instrumentation-python", tmp_path / "site"
    sender = "exporter/otlp/proto/grpc/trace_exporter.py"
    # The __init__.py makes this one win when the real package is installed too, as it does on Dagster+.
    _package(old, "opentelemetry", {"names.py": "OLD = 1\n", "exporter/otlp/proto/grpc/__init__.py": "", sender: "from opentelemetry.names import NEW\n"})
    _package(new, "chromadb", {"__init__.py": "from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter\nOK = 1\n"})
    block = _block(next(iter(_sources().values())))
    code = (f"import sys, opentelemetry.names as before\n{block}\n_ready_chromadb()\nimport chromadb\n"
            "print(chromadb.OK, sys.modules['opentelemetry.names'] is before, 'opentelemetry.exporter.otlp.proto.grpc.trace_exporter' in sys.modules)\n")
    run = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, encoding="utf-8",
                         env={**os.environ, "PYTHONPATH": os.pathsep.join([str(old), str(new)])})
    assert run.stdout.split() == ["1", "True", "False"], run.stderr


def test_another_import_problem_is_still_reported(tmp_path):
    _package(tmp_path, "chromadb", {"__init__.py": "raise ImportError('no numpy')\n"})
    block = _block(next(iter(_sources().values())))
    run = subprocess.run([sys.executable, "-c", f"{block}\n_ready_chromadb()\n"], capture_output=True, text=True, encoding="utf-8",
                         env={**os.environ, "PYTHONPATH": str(tmp_path)})
    assert "no numpy" in run.stderr
