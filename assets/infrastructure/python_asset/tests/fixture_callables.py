"""Importable functions for the callable_path tests (looked up by 'module.path:function_name')."""
CALLS = {"n": 0, "seen": []}


def reset():
    CALLS["n"] = 0
    CALLS["seen"] = []


def add(a, b=0, *, scale=1, orders=None):
    return (a + b) * scale + (len(orders) if orders is not None else 0)


def with_context_and_params(context, params, orders):
    CALLS["seen"].append(type(context).__name__)
    return {"rate": params["rate"], "rows": len(orders)}


def takes_var_kwargs(**kw):
    return sorted(kw)


def returns_output():
    import dagster as dg
    return dg.Output(7, metadata={"note": "hi"})


def increment():
    CALLS["n"] += 1
    return CALLS["n"]


def stop_at_three(loop):
    return loop.result >= 3


def stop_with_reason(loop):
    CALLS["seen"].append((loop.index, loop.previous))
    return (loop.result >= 2, "enough")


def never_stops(loop):
    return False


def bad_until(loop):
    return None


def slow():
    import time
    time.sleep(5)
    return 1


def halve_until_small(frame, iteration_number):
    import pandas as pd
    CALLS["seen"].append(iteration_number)
    small = frame[frame["n"] <= 1]
    rest = frame[frame["n"] > 1].assign(n=lambda d: d["n"] // 2)
    return rest, small if len(small) else pd.DataFrame(columns=["n"])
