"""Module-level target functions for EventAutomationComponent's `python_callable` action tests --
referenced via dotted 'module.path:function_name' strings, so they must be real, importable
module-level functions. Writes to a file named by an env var (not in-memory module state) so the
result is observable regardless of whether `importlib.import_module`'s absolute dotted path and
the test file's own relative import end up as the same module object -- a real risk with two
different import routes to the same file."""
import json
import os


def record_context(context):
    path = os.environ.get("TEST_RECORD_CONTEXT_PATH")
    if not path:
        raise RuntimeError("TEST_RECORD_CONTEXT_PATH not set")
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(context) + "\n")


def always_raises(context):
    raise RuntimeError("boom")
