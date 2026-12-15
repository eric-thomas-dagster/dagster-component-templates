"""Module-level target functions for LoopGateAssetComponent tests -- referenced via dotted
'module.path:function_name' strings, so they must be real, importable module-level functions.
"""
from typing import Any, Dict

CALLS: Dict[str, Any] = {}


def reset():
    CALLS.clear()


def increment():
    CALLS["n"] = CALLS.get("n", 0) + 1
    return CALLS["n"]


def wants_upstream(upstream_a):
    CALLS["upstream_a"] = upstream_a
    CALLS["n"] = CALLS.get("n", 0) + 1
    return (upstream_a, CALLS["n"])


def stop_at_three(loop):
    return loop.result >= 3


def stop_at_three_with_reason(loop):
    return (loop.result >= 3, f"reached {loop.result}")


def never_stops(loop):
    return False


def returns_none(loop):
    pass


def previous_matches_prior_result(loop):
    expected = None if loop.index == 1 else loop.index - 1
    assert loop.previous == expected, f"loop.previous={loop.previous!r} expected={expected!r} at index={loop.index}"
    return loop.index >= 3


def slow_increment():
    import time
    time.sleep(0.05)
    return increment()


# --- feedback_mode (Alteryx iterative macro) bodies ---------------------------------------

def halve_until_small(frame, iteration_number):
    """Rows with n > 1 iterate (n halved); rows with n <= 1 leave via the output."""
    import pandas as pd
    CALLS.setdefault("iterations", []).append(iteration_number)
    done = frame[frame["n"] <= 1].assign(iter=iteration_number)
    again = frame[frame["n"] > 1].assign(n=lambda d: d["n"] // 2)
    return again, done


def named_outputs(frame):
    big = frame[frame["n"] >= 4]
    return {
        "iteration": frame[frame["n"] > 1].assign(n=lambda d: d["n"] - 1),
        "small": frame[frame["n"] == 1],
        "big": big,
    }


def never_empties(frame):
    return frame, frame.iloc[0:0]
