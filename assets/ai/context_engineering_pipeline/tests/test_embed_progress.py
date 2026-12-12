"""The embed step logs its progress: a 70k-chunk embed otherwise went quiet for 14 minutes (and died with no sign of how far it got)."""
import importlib.util
import pathlib
import sys


def _mod():
    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("cep_progress_under_test", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


class _Log:
    def __init__(self):
        self.lines = []

    def info(self, msg):
        self.lines.append(msg)


def test_progress_logged_at_each_tenth_and_at_the_end():
    m, log = _mod(), _Log()
    vecs = m._Float32Vectors(total=1000, log=log)
    for _ in range(40):
        vecs.extend([[0.1, 0.2]] * 25)
    assert len(vecs) == 1000
    assert len(log.lines) == 10                       # 10%, 20%, ... 100%: nothing in between (well under a minute)
    assert log.lines[0].startswith("embed: 100 of 1,000 chunks (10%)")
    assert log.lines[-1].startswith("embed: 1,000 of 1,000 chunks (100%)")
    assert "left" in log.lines[0] and "left" not in log.lines[-1]
    assert str(vecs[0].dtype) == "float32"


def test_no_log_no_total_stays_silent():
    m = _mod()
    vecs = m._Float32Vectors()
    vecs.extend([[1.0]] * 3)
    assert len(vecs) == 3
