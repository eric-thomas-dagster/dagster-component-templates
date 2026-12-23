"""Module-level target functions for DynamicFanoutAssetComponent tests -- referenced via
dotted 'module:function' strings, so they must be real, importable module-level functions."""
CALLS = {}


def reset():
    CALLS.clear()


def discover_static(**kwargs):
    CALLS["discover_kwargs"] = kwargs
    return [1, 2, 3]


def discover_from_upstream(upstream, **kwargs):
    CALLS["upstream"] = upstream
    return [x * 10 for x in upstream]


def double(item, **kwargs):
    CALLS.setdefault("processed", []).append(item)
    return item * 2


def total(results):
    CALLS["collected"] = list(results)
    return sum(results)


def greet(guest, greeting="hi"):
    CALLS.setdefault("guests", []).append(guest)
    return f"{greeting} {guest}"


def count(results):
    CALLS["collect_calls"] = CALLS.get("collect_calls", 0) + 1
    return len(results)


def flaky_double(item, **kwargs):
    """Fails the first attempt for each item, then succeeds -- exercises the retry policy."""
    attempts = CALLS.setdefault("attempts", {})
    attempts[item] = attempts.get(item, 0) + 1
    if attempts[item] == 1:
        raise RuntimeError(f"transient failure for {item}")
    return item * 2
