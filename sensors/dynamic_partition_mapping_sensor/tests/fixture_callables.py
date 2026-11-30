"""Real callables referenced by callable_path in tests -- matches production usage exactly
(a plain 'module.path:function_name' import, never mocked)."""


def expand_by_two(key: str):
    """fan_out: each upstream key becomes 2 downstream keys."""
    return [f"{key}-a", f"{key}-b"]


def rollup_to_prefix(key: str) -> str:
    """rollup: group upstream keys by their text before the last '_'."""
    return key.rsplit("_", 1)[0]


def only_even(key: str) -> bool:
    """allowed_keys callable: keep only keys ending in an even digit."""
    return key[-1] in "02468"


def custom_pairwise_sum(upstream_key_lists):
    """custom: zip two upstream key lists together into combined keys."""
    a, b = upstream_key_lists
    return [f"{x}+{y}" for x, y in zip(a, b)]
