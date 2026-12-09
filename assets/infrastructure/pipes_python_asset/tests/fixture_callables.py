"""Real top-level functions used as `callable_path` targets in tests -- matches the exact
dotted-import convention `wait_until_asset`'s `callable_path` field already uses in this repo
(module.path:function_name, resolved via importlib, not pickled)."""


def add_one(n=0):
    return n + 1


def echo_partition_key(partition_key=None):
    return {"partition_key": partition_key}


def report_checks_and_metadata(rmse=0.0):
    return {
        "metadata": {"rmse": rmse},
        "checks": [
            {"name": "calibration_ok", "passed": rmse < 0.5, "metadata": {"rmse": rmse}},
        ],
    }


def echo_run_config(vol_shock=None, scenario_id=None):
    return {"vol_shock": vol_shock, "scenario_id": scenario_id}


def returns_unserializable():
    class _NotJSON:
        pass
    return _NotJSON()


NOT_CALLABLE = 42  # a non-callable target, for a validation test
