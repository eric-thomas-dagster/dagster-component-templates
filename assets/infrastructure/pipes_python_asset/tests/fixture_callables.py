"""Real top-level functions used as `callable_path` targets in tests -- matches the exact
dotted-import convention `wait_until_asset`'s `callable_path` field already uses in this repo
(module.path:function_name, resolved via importlib, not pickled)."""


def add_one(n=0):
    return n + 1


def returns_unserializable():
    class _NotJSON:
        pass
    return _NotJSON()


NOT_CALLABLE = 42  # a non-callable target, for a validation test
