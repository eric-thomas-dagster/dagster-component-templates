"""Guard: every text-mode file read/write and text-mode subprocess call names its encoding.

Without `encoding=`, Python falls back to the platform's locale encoding: UTF-8 on Linux/macOS, but
cp1252 on most Windows machines, where reading a component.py with an em dash (or writing a report with
a non-ASCII column name) raises UnicodeDecodeError / UnicodeEncodeError. The repo rule is: treat
everything as UTF-8 and say so explicitly.

This AST-scans every tracked *.py file and flags, with file:line:
  - `open(...)`, `io.open(...)`, `codecs.open(...)`, `os.fdopen(...)`, `<expr>.open(...)` (Path.open, gzip.open, ...) in
    text mode (no "b" in the mode) without `encoding=`
  - `<expr>.read_text()` / `<expr>.write_text(...)` without `encoding=`
  - `tempfile.NamedTemporaryFile/TemporaryFile/SpooledTemporaryFile(mode="w...")` without `encoding=`
  - `subprocess.run/Popen/check_output/call/check_call(..., text=True | universal_newlines=True)`
    without `encoding=`
A mode that isn't a string literal counts as text mode unless it visibly contains "b". For the rare
justified exception, put `# utf8-ok: <reason>` on the call's first or last line.

Run directly (`python tests/test_utf8_io.py`) to list the offenders.
"""

import ast
import io
import re
import subprocess
import sys
import tokenize
import warnings
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SKIP_DIRS = {".git", ".venv", "venv", "node_modules", "__pycache__", ".tox", "build", "dist"}
OK_MARKER = "utf8-ok:"

# Receivers whose `.open(...)` is not a text-file open (binary-only or unrelated APIs).
NON_FILE_OPEN_RECEIVERS = {
    "webbrowser", "Image", "PIL", "zipfile", "zf", "zip_file", "zfile", "zipf", "archive", "tarfile", "tar",
    "tf", "wave", "sunau", "aifc", "dbm", "shelve", "os", "pty", "sftp", "ftp", "pdfplumber", "fitz",
    "h5py", "rasterio", "xr", "xarray", "nc", "netCDF4", "pyarrow", "pa", "pq",
}
MODE_RE = re.compile(r"^[rwxabt+U]{1,4}$")
PREFILTER = re.compile(r"open\(|read_text|write_text|TemporaryFile|text\s*=|universal_newlines")
SUBPROCESS_FUNCS = {"run", "Popen", "check_output", "call", "check_call"}
TEMPFILE_FUNCS = {"NamedTemporaryFile", "TemporaryFile", "SpooledTemporaryFile"}


def _python_files():
    try:
        out = subprocess.run(
            ["git", "ls-files", "*.py"], cwd=REPO_ROOT, capture_output=True, text=True, encoding="utf-8", check=True
        ).stdout
        files = [REPO_ROOT / line for line in out.splitlines() if line.strip()]
        if files:
            return files
    except (OSError, subprocess.CalledProcessError):
        pass
    return [p for p in REPO_ROOT.rglob("*.py") if not SKIP_DIRS.intersection(p.relative_to(REPO_ROOT).parts)]


def _kw(call, name):
    for k in call.keywords:
        if k.arg == name:
            return k.value
    return None


def _has_encoding(call, positional_index):
    if _kw(call, "encoding") is not None:
        return True
    # `**kwargs` may carry it; can't tell statically, so trust the caller.
    if any(k.arg is None for k in call.keywords):
        return True
    return positional_index is not None and len(call.args) > positional_index


def _is_text_mode(mode):
    """mode: the AST node of the mode argument, or None for the default ("r", text)."""
    if mode is None:
        return True
    if isinstance(mode, ast.Constant):
        return isinstance(mode.value, str) and "b" not in mode.value
    # not a literal: binary only if a string piece of it visibly contains "b"
    for n in ast.walk(mode):
        if isinstance(n, ast.Constant) and isinstance(n.value, str) and "b" in n.value:
            return False
    return True


def _looks_like_mode(node):
    return isinstance(node, ast.Constant) and isinstance(node.value, str) and bool(MODE_RE.match(node.value))


def _truthy(node):
    return node is not None and not (isinstance(node, ast.Constant) and not node.value)


def _receiver_name(func):
    v = func.value
    while isinstance(v, ast.Attribute):
        v = v.value
    if isinstance(v, ast.Name):
        return v.id
    return None


def _dotted(func):
    parts = []
    v = func
    while isinstance(v, ast.Attribute):
        parts.append(v.attr)
        v = v.value
    if isinstance(v, ast.Name):
        parts.append(v.id)
        return ".".join(reversed(parts))
    return None


def check_call(call):
    """Return a short description if `call` is an unencoded text-mode I/O call, else None."""
    f = call.func
    if isinstance(f, ast.Name):
        if f.id == "open":
            mode = call.args[1] if len(call.args) > 1 else _kw(call, "mode")
            if _is_text_mode(mode) and not _has_encoding(call, 3):
                return "open() in text mode"
        return None
    if not isinstance(f, ast.Attribute):
        return None
    attr = f.attr
    dotted = _dotted(f) or ""
    recv = _receiver_name(f)
    if attr == "fdopen" and dotted == "os.fdopen":
        mode = call.args[1] if len(call.args) > 1 else _kw(call, "mode")
        if _is_text_mode(mode) and not _has_encoding(call, 3):
            return "os.fdopen() in text mode"
        return None
    if attr == "open":
        if dotted in ("io.open", "codecs.open"):
            mode = call.args[1] if len(call.args) > 1 else _kw(call, "mode")
            idx = 3 if dotted == "io.open" else 2
            if _is_text_mode(mode) and not _has_encoding(call, idx):
                return f"{dotted}() in text mode"
            return None
        if recv in NON_FILE_OPEN_RECEIVERS or (recv and recv.endswith("_os")):
            return None  # binary-only / unrelated `.open` APIs (os.open aliased as `_x_os` too)
        if dotted in ("gzip.open", "bz2.open", "lzma.open"):
            mode = call.args[1] if len(call.args) > 1 else _kw(call, "mode")
            if mode is None or not _is_text_mode(mode) or "t" not in getattr(mode, "value", "t"):
                return None  # these default to binary; only "rt"/"wt" are text
            if not _has_encoding(call, 3):
                return f"{dotted}() in text mode"
            return None
        # Path.open(mode="r", buffering=-1, encoding=None, ...) vs fsspec-style fs.open(path, mode="rb", ...)
        enc_idx = None
        if call.args and _looks_like_mode(call.args[0]):
            mode, enc_idx = call.args[0], 2  # Path.open("w")
        elif _kw(call, "mode") is not None:
            mode = _kw(call, "mode")
        elif len(call.args) >= 2:
            mode = call.args[1]  # fs.open(path, "w")
            if not isinstance(mode, (ast.Constant, ast.Name, ast.JoinedStr)):
                return None  # e.g. os.open(path, os.O_CREAT | os.O_RDWR): int flags, not a text mode
        elif not call.args:
            mode = None  # Path.open(): text by default
        else:
            return None  # one non-mode positional: pdfplumber.open(path), opener.open(req), fs.open(p) (binary)
        if _is_text_mode(mode) and not _has_encoding(call, enc_idx):
            return ".open() in text mode"
        return None
    if attr == "read_text" and not _has_encoding(call, 0):
        return ".read_text()"
    if attr == "write_text" and not _has_encoding(call, 1):
        return ".write_text()"
    if attr in TEMPFILE_FUNCS and recv == "tempfile":
        mode = call.args[0] if call.args else _kw(call, "mode")
        if mode is not None and _is_text_mode(mode) and not _has_encoding(call, 3):
            return f"tempfile.{attr}() in text mode"
        return None
    if attr in SUBPROCESS_FUNCS and recv == "subprocess":
        if (_truthy(_kw(call, "text")) or _truthy(_kw(call, "universal_newlines"))) and _kw(call, "encoding") is None:
            if not any(k.arg is None for k in call.keywords):
                return f"subprocess.{attr}(text=True)"
    return None


def _comment_lines(source):
    """line number -> comment text, for every line carrying a comment."""
    out = {}
    try:
        for tok in tokenize.generate_tokens(io.StringIO(source).readline):
            if tok.type == tokenize.COMMENT:
                out[tok.start[0]] = tok.string
    except (tokenize.TokenError, IndentationError, SyntaxError):
        pass
    return out


def scan_source(source, filename="<string>"):
    """Yield (lineno, description, call_node) for every offending call."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # invalid escape sequences etc. aren't this guard's concern
        tree = ast.parse(source, filename=filename)
    comments = None
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        desc = check_call(node)
        if not desc:
            continue
        if comments is None:
            comments = _comment_lines(source)
        lines = {node.lineno, getattr(node, "end_lineno", node.lineno) or node.lineno}
        if any(OK_MARKER in comments.get(ln, "") for ln in lines):
            continue
        yield node.lineno, desc, node


def find_offenders():
    offenders = []
    for path in _python_files():
        if not path.is_file():
            continue
        try:
            source = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as e:
            offenders.append(f"{path.relative_to(REPO_ROOT).as_posix()}: not readable as UTF-8 ({e})")
            continue
        if not PREFILTER.search(source):
            continue  # nothing that could match: skip the (slow) parse
        try:
            hits = list(scan_source(source, str(path)))
        except SyntaxError:
            continue  # not this guard's concern (py_compile / other tests catch it)
        rel = path.relative_to(REPO_ROOT).as_posix()
        offenders.extend(f"{rel}:{ln}: {desc} without encoding=" for ln, desc, _ in hits)
    return sorted(offenders)


def test_scanner_examples():
    bad = [
        "open('x')",
        "open('x', 'w')",
        "open('x', mode)",
        "open('x', mode='a+')",
        "Path('x').read_text()",
        "p.write_text(s)",
        "p.open('w')",
        "io.open('x')",
        "codecs.open('x', 'r')",
        "os.fdopen(fd, 'w')",
        "tempfile.NamedTemporaryFile(mode='w')",
        "subprocess.run(cmd, text=True)",
        "subprocess.check_output(cmd, universal_newlines=True)",
        "gzip.open('x', 'rt')",
        "fs.open(path, 'w')",
        "p.open()",
    ]
    good = [
        "open('x', 'rb')",
        "open('x', encoding='utf-8')",
        "open('x', 'w', -1, 'utf-8')",
        "open('x', 'r' + 'b')",
        "Path('x').read_text(encoding='utf-8')",
        "Path('x').read_text('utf-8')",
        "p.write_text(s, encoding='utf-8')",
        "p.open('rb')",
        "p.read_bytes()",
        "os.fdopen(fd, 'wb')",
        "tempfile.NamedTemporaryFile()",
        "tempfile.NamedTemporaryFile(suffix='.txt')",
        "subprocess.run(cmd)",
        "subprocess.run(cmd, text=True, encoding='utf-8')",
        "subprocess.run(cmd, text=False)",
        "webbrowser.open(url)",
        "zf.open('member')",
        "fs.open(path, 'wb')",
        "fs.open(path)",
        "pdfplumber.open(path)",
        "_x_os.open(p, _x_os.O_CREAT | _x_os.O_RDWR, 0o600)",
        "fs.open(path, 'r', encoding='utf-8')",
        "gzip.open('x')",
        "open('x', **kw)",
        "open('x')  # utf8-ok: testing the marker",
    ]
    for src in bad:
        assert list(scan_source(src)), f"should flag: {src}"
    for src in good:
        assert not list(scan_source(src)), f"should not flag: {src}"


def test_all_text_io_is_utf8():
    offenders = find_offenders()
    assert not offenders, (
        "text-mode file I/O / subprocess calls must pass encoding=\"utf-8\" (Windows defaults to cp1252); "
        "add it, or mark a justified exception with `# utf8-ok: <reason>`:\n  " + "\n  ".join(offenders)
    )


if __name__ == "__main__":
    found = find_offenders()
    print("\n".join(found))
    print(f"{len(found)} offender(s)", file=sys.stderr)
    sys.exit(1 if found else 0)
