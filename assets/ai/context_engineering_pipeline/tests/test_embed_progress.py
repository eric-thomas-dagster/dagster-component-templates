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


def test_embed_batches_keep_order_and_cap_in_flight():
    import threading
    import time
    m = _mod()
    lock, live, peak = threading.Lock(), [0], [0]

    def call(batch):
        with lock:
            live[0] += 1
            peak[0] = max(peak[0], live[0])
        time.sleep(0.01)
        with lock:
            live[0] -= 1
        return [t.upper() for t in batch]

    texts = [f"t{i}" for i in range(100)]
    out = [x for r in m._embed_batches(call, texts, 7, 4) for x in r]
    assert out == [t.upper() for t in texts]
    assert 1 < peak[0] <= 4
    assert [x for r in m._embed_batches(call, texts, 7, 1) for x in r] == out


def test_concurrency_does_not_change_the_recipe_fingerprint():
    m = _mod()
    base = [{"id": "e", "op": "embed", "provider": "openai"}]
    assert m._recipe_fingerprint(base) == m._recipe_fingerprint([{**base[0], "concurrency": 8}])


def test_checkpoint_table_only_for_pgvector_reuse_and_can_be_turned_off():
    m = _mod()
    pg = {"op": "embed", "reuse_from": {"provider": "pgvector", "collection_name": "public.kb"}}
    assert m._checkpoint_table(pg) == "public.kb_embed_checkpoint"
    assert m._checkpoint_table({**pg, "checkpoint_table": "public.ck"}) == "public.ck"
    assert m._checkpoint_table({**pg, "checkpoint": False}) is None
    assert m._checkpoint_table({"op": "embed", "reuse_from": {"provider": "chromadb", "collection_name": "kb"}}) is None
    assert m._checkpoint_table({"op": "embed"}) is None


def test_psycopg_url_accepts_sqlalchemy_form():
    m = _mod()
    assert m._psycopg_url("postgresql+psycopg://u:p@h/db?sslmode=require") == "postgresql://u:p@h/db?sslmode=require"
    assert m._psycopg_url("postgres+psycopg2://u@h/db") == "postgresql://u@h/db"
    assert m._psycopg_url("postgresql://u@h/db") == "postgresql://u@h/db"


def test_on_batch_hook_sees_every_batch():
    m = _mod()
    seen = []
    vecs = m._Float32Vectors(total=30, on_batch=lambda v: seen.append(len(v)))
    for _ in range(3):
        vecs.extend([[0.0]] * 10)
    assert seen == [10, 20, 30]


def test_write_progress_logs_each_tenth_and_the_end():
    m = _mod()
    msgs = []
    log = type("L", (), {"info": lambda self, s: msgs.append(s)})()
    p = m._WriteProgress(1000, log, "pgvector table 'public.kb'")
    for _ in range(40):
        p.add(25)
    assert msgs[0] == "write_vector_store: writing 1,000 chunks to pgvector table 'public.kb'"
    done = [s for s in msgs if "chunks written" in s]
    assert len(done) == 10 and "(10%)" in done[0] and "1,000 of 1,000 chunks written (100%)" in done[-1]
    assert "left" in done[0] and "left" not in done[-1]
    m._WriteProgress(5, None, "x").add(5)  # no log: no error
