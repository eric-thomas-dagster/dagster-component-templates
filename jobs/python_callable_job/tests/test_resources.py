"""`resources`: a shared connection handed to the callable."""
import importlib.util
import pathlib
import sys

import dagster as dg
import pytest
from pydantic import ValidationError

HERE = pathlib.Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
spec = importlib.util.spec_from_file_location("python_callable_job_resources", HERE.parent / "component.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)
got = []


class Shop(dg.ConfigurableResource):
    password: str


def use(shop, n):
    sys.modules["test_resources"].got.append((shop.password, n))


def test_the_callable_gets_the_connection_and_the_log_does_not(capfd):
    c = mod.PythonCallableJobComponent(job_name="j", callable_path="test_resources:use", kwargs={"n": 1}, resources={"shop": "shop_db"})
    defs = dg.Definitions.merge(c.build_defs(None), dg.Definitions(resources={"shop_db": Shop(password="hunter2")}))
    assert defs.resolve_job_def("j").execute_in_process().success
    assert sys.modules["test_resources"].got == [("hunter2", 1)]
    out, err = capfd.readouterr()
    assert "calling test_resources:use" in out + err and "hunter2" not in out + err


def test_an_argument_given_twice_is_refused():
    with pytest.raises(ValidationError, match="given twice"):
        mod.PythonCallableJobComponent(job_name="j", callable_path="m:f", kwargs={"shop": 1}, resources={"shop": "shop_db"})
