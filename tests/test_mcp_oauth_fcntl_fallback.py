"""The inlined MCP OAuth blocks take their token-file lock with fcntl.flock, which Windows lacks. Each copy imports fcntl
in a try and, without it, defines a stand-in with the same flock(fd, LOCK_EX | LOCK_UN) on one byte of the lock file through
msvcrt. These tests run that stand-in from every copy with fcntl blocked: with a recording msvcrt everywhere, and with the
real one on Windows."""
import os
import re
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
FILES = {
    "_nmo": ["assets/ingestion/notion_mcp_documents/component.py", "assets/ai/notion_mcp_server/component.py", "resources/notion_mcp_login/__main__.py"],
    "_hmo": ["assets/ai/hosted_mcp_server/component.py", "resources/mcp_oauth_login/__main__.py"],
}
CASES = [(p, f) for p, fs in FILES.items() for f in fs]


def _fallback_namespace(prefix, path, monkeypatch, msvcrt):
    """Run the file's `try: import fcntl ... except ImportError:` statement with fcntl unavailable; return its names."""
    src = (ROOT / path).read_text(encoding="utf-8")
    m = re.search(rf"^try:\n    import fcntl as {prefix}_fcntl.*?(?=^(?!except)\S)", src, re.S | re.M)
    assert m, f"{path}: no guarded fcntl import"
    assert not re.search(r"^import fcntl", src, re.M), f"{path}: an unguarded `import fcntl` remains"
    monkeypatch.setitem(sys.modules, "fcntl", None)          # `import fcntl` now raises ImportError
    monkeypatch.setitem(sys.modules, "msvcrt", msvcrt)
    ns = {f"{prefix}_os": os}
    exec(compile(m.group(0), path, "exec"), ns)
    return ns[f"{prefix}_fcntl"]


class _RecordingMsvcrt(types.ModuleType):
    LK_UNLCK, LK_LOCK = 0, 1

    def __init__(self, busy=0):
        super().__init__("msvcrt")
        self.calls, self.busy = [], busy

    def locking(self, fd, mode, nbytes):
        self.calls.append((mode, nbytes, os.lseek(fd, 0, os.SEEK_CUR)))
        if mode == self.LK_LOCK and self.busy:
            self.busy -= 1
            raise OSError(36, "Resource deadlock avoided")    # what LK_LOCK raises after its ~10 s of retries


@pytest.mark.parametrize("prefix,path", CASES)
def test_the_stand_in_locks_and_unlocks_byte_zero_and_keeps_waiting(prefix, path, monkeypatch, tmp_path):
    ms = _RecordingMsvcrt(busy=2)
    fl = _fallback_namespace(prefix, path, monkeypatch, ms)
    fd = os.open(tmp_path / "t.lock", os.O_CREAT | os.O_RDWR, 0o600)
    try:
        os.write(fd, b"xyz")                                   # the position moves; the lock is still taken at byte 0
        fl.flock(fd, fl.LOCK_EX)
        fl.flock(fd, fl.LOCK_UN)
    finally:
        os.close(fd)
    assert ms.calls == [(1, 1, 0)] * 3 + [(0, 1, 0)]         # two busy attempts retried, then locked, then unlocked


@pytest.mark.skipif(sys.platform != "win32", reason="the real msvcrt exists only on Windows")
@pytest.mark.parametrize("prefix,path", CASES)
def test_the_stand_in_excludes_a_second_holder_on_windows(prefix, path, monkeypatch, tmp_path):
    import msvcrt
    fl = _fallback_namespace(prefix, path, monkeypatch, msvcrt)
    lock = tmp_path / "t.lock"
    a = os.open(lock, os.O_CREAT | os.O_RDWR, 0o600)
    b = os.open(lock, os.O_RDWR)
    try:
        fl.flock(a, fl.LOCK_EX)
        with pytest.raises(OSError):
            msvcrt.locking(b, msvcrt.LK_NBLCK, 1)               # held: a second descriptor cannot take byte 0
        fl.flock(a, fl.LOCK_UN)
        msvcrt.locking(b, msvcrt.LK_NBLCK, 1)                   # released: now it can
        msvcrt.locking(b, msvcrt.LK_UNLCK, 1)
    finally:
        os.close(a)
        os.close(b)
