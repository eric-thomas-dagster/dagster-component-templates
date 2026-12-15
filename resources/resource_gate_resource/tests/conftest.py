import importlib.util
import pathlib

_HERE = pathlib.Path(__file__).resolve().parent.parent


def load_component_module():
    spec = importlib.util.spec_from_file_location("resource_gate_resource_component", _HERE / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod
