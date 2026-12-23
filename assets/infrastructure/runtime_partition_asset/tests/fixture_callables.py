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


# --- outlet_events (Airflow 3 task bodies, copied unchanged) -----------------------------------
class _Asset:
    """Stand-in for Airflow's `Asset(uri=..., name=...)`."""

    def __init__(self, uri, name):
        self.uri = uri
        self.name = name


regional_sales = _Asset(uri="file://incoming/sales/regional.csv", name="regional_sales")


def ingest_sales(*, outlet_events=None):
    """Airflow's example_asset_partition `ingest_sales`, unchanged."""
    timestamp = "2026-06-14T03:00:00"
    for region in ("us", "eu", "apac"):
        outlet_events[regional_sales].add_partitions(f"{region}|{timestamp}")


def ingest_with_extra_and_return(outlet_events):
    outlet_events[regional_sales].add_partitions(["us|x", "eu|x"])
    outlet_events[regional_sales].extra["source"] = "api"
    outlet_events["regional_sales"].extra["rows"] = 12  # a string addresses the same asset
    return {"batch": 9}


def ingest_via_kwargs(**context):
    context["outlet_events"][regional_sales].partition_keys = ["apac|y"]
    CALLS["keys_seen"] = list(context["outlet_events"][regional_sales].partition_keys)


def extra_only(outlet_events=None):
    outlet_events[regional_sales].extra = {"note": "tagged"}
    return {"rows": 3}
