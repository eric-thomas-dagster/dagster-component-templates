"""Module-level target functions for WaitUntilAssetComponent's condition='callable' tests --
referenced via dotted 'module.path:function_name' strings, so they must be real, importable
module-level functions."""
STATE = {"calls": 0, "true_after": 1}


def reset(true_after=1):
    STATE["calls"] = 0
    STATE["true_after"] = true_after


def becomes_true_after_n_calls():
    STATE["calls"] += 1
    return STATE["calls"] >= STATE["true_after"]


def always_raises():
    raise RuntimeError("boom")


class FakePokeReturnValue:
    """Duck-typed stand-in for Airflow's PokeReturnValue(is_done, xcom_value)."""

    def __init__(self, is_done, xcom_value=None):
        self.is_done = is_done
        self.xcom_value = xcom_value


def poke_object_after_n_calls():
    STATE["calls"] += 1
    done = STATE["calls"] >= STATE["true_after"]
    return FakePokeReturnValue(done, {"rows": STATE["calls"]} if done else None)


def poke_dict_after_n_calls():
    STATE["calls"] += 1
    done = STATE["calls"] >= STATE["true_after"]
    return {"is_done": done, "xcom_value": "s3://bucket/ready.csv" if done else None}


def poke_tuple_after_n_calls():
    STATE["calls"] += 1
    done = STATE["calls"] >= STATE["true_after"]
    return (done, [1, 2, 3] if done else None)


def plain_value_after_n_calls():
    STATE["calls"] += 1
    return "found-it" if STATE["calls"] >= STATE["true_after"] else None
