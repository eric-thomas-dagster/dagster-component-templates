"""Module-level target functions for RuntimePartitionAssetComponent tests -- referenced via
dotted 'module.path:function_name' strings, so they must be real, importable module-level
functions."""
CALLS = {}


def reset():
    CALLS.clear()


def choose_region():
    """key_source='callable_return': returns (key, payload)."""
    CALLS["called"] = True
    return "us-east", {"rows": 42}


def choose_region_bad_shape():
    return "not-a-tuple"


def plain_compute():
    """key_source in ('run_tag', 'run_config'): just returns the payload."""
    CALLS["called"] = True
    return {"rows": 7}


def wants_upstream(upstream_a):
    CALLS["upstream_a"] = upstream_a
    return f"region-{upstream_a}", {"rows": upstream_a}


REGIONS = ("us", "eu", "apac")
TIMESTAMP = "2026-06-14T03:00:00"


def emit_regions_list():
    """ingest_regional_sales: one composite region|timestamp key per region, no payload."""
    return [f"{r}|{TIMESTAMP}" for r in REGIONS]


def emit_regions_dict():
    """Several keys, each with its own payload."""
    return {f"{r}|{TIMESTAMP}": {"region": r, "rows": i} for i, r in enumerate(REGIONS)}


def emit_regions_shared_payload():
    """(list_of_keys, payload): every key gets the same payload."""
    return [f"{r}|{TIMESTAMP}" for r in REGIONS], {"batch": 1}


def emit_no_keys():
    return []
