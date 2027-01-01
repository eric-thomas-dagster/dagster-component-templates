"""`resources`: a shared connection handed to the callable."""
import dagster as dg
import pytest
from pydantic import ValidationError

from .conftest import load_component_module

ME = "assets.infrastructure.python_callable_asset.tests.test_resources"


class Shop(dg.ConfigurableResource):
    address: str


def use(shop, table):
    return f"{shop.address}/{table}"


def _asset(**more):
    mod = load_component_module()
    return mod.PythonCallableAssetComponent(asset_key="orders", callable_path=f"{ME}:use", resources={"shop": "shop_db"}, **more)


@pytest.mark.parametrize("more", [{}, {"context_mode": "airflow"}, {"op_name": "orders_step"}])
def test_the_callable_gets_the_connection(more):
    defs = dg.Definitions.merge(_asset(kwargs={"table": "t"}, **more).build_defs(None), dg.Definitions(resources={"shop_db": Shop(address="here")}))
    result = defs.resolve_implicit_global_asset_job_def().execute_in_process()
    assert result.success and result.output_for_node(more.get("op_name", "orders")) == "here/t"


def test_an_argument_given_twice_is_refused():
    with pytest.raises(ValidationError, match="given twice"):
        _asset(kwargs={"shop": 1})
