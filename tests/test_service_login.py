"""One general connection type holds the login of services without a type of their own. Every step that takes one is loaded here
from its own example, with its login settings left out and a connection in their place."""
import importlib.util
import json
import re
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import dagster as dg
import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tools"))
from gen_service_login_schema import HERE, schema, steps  # noqa: E402

STEPS = {path: (service, settings) for path, service, settings in steps()}


def _module(path):
    name = "service_login_" + Path(path).name
    spec = importlib.util.spec_from_file_location(name, ROOT / path / "component.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def test_the_list_of_services_is_up_to_date():
    assert json.loads((HERE / "schema.json").read_text(encoding="utf-8")) == schema(), "run tools/gen_service_login_schema.py"


def test_the_resource_reads_its_variables(monkeypatch):
    module = _module("resources/service_login_resource")
    login = module.ServiceLoginResourceComponent(resource_key="zoom", service="Zoom", secret_env_var="ZOOM_TOKEN", base_url="https://zoom.example")
    resource = login.build_defs(None).resources["zoom"]
    with pytest.raises(ValueError, match="Zoom login reads ZOOM_TOKEN, which isn't set"):
        resource.secret
    monkeypatch.setenv("ZOOM_TOKEN", "abc")
    assert (resource.secret, resource.address) == ("abc", "https://zoom.example")
    with pytest.raises(ValueError, match="has no username_env_var"):
        resource.username


@pytest.mark.parametrize("path", STEPS)
def test_a_step_loads_with_a_connection_instead_of_a_login(path, tmp_path, monkeypatch):
    service, settings = STEPS[path]
    text = (ROOT / path / "example.yaml").read_text(encoding="utf-8")
    example = next(d for d in yaml.safe_load_all(text) if isinstance(d, dict))
    attributes = json.loads(re.sub(r"\{\{.*?\}\}", "templated", json.dumps(example.get("attributes") or {}, default=str)))
    fields = json.loads((ROOT / path / "schema.json").read_text(encoding="utf-8"))["attributes"]
    key = next(k for k, f in fields.items() if f.get("x-dagster-resource-service"))
    for setting in settings:  # and the raw secret that a *_env_var setting stands in for
        attributes.pop(setting, None)
        attributes.pop(setting.removesuffix("_env_var"), None)
    # Dagster reads "12345" in YAML as a number, which a text setting refuses, with or without a connection.
    attributes = json.loads(re.sub(r'"([\d,]+)"', r'"id\1"', json.dumps(attributes, default=str)))
    login = {"resource_key": "shared", "service": service}
    for theirs in settings.values():
        theirs = theirs.lstrip("$")
        login[theirs] = f"SHARED_{theirs}".upper() if theirs.endswith("_env_var") else "https://service.example"
        if theirs.endswith("_env_var"):
            monkeypatch.setenv(login[theirs], "https://service.example" if "url" in theirs else "value")
    for folder, doc in (("login", {"type": "x.ServiceLoginResourceComponent", "attributes": login}), ("step", {})):
        (tmp_path / "defs" / folder).mkdir(parents=True)
        (tmp_path / "defs" / folder / "defs.yaml").write_text(yaml.safe_dump(doc), encoding="utf-8")
    if "aws_" in path:  # these list what the account has while they load
        boto3 = pytest.importorskip("boto3")
        monkeypatch.setattr(boto3, "client", MagicMock())
        monkeypatch.setattr(boto3, "Session", MagicMock())
    try:
        module = _module(path)
    except ImportError as e:
        pytest.skip(f"needs {e.name}")
    cls = getattr(module, json.loads((ROOT / path / "schema.json").read_text(encoding="utf-8"))["component_type"].rsplit(".", 1)[-1])
    # Steps that keep what they found look for the project, and its folder of definitions, by module name.
    project = f"login_project_{abs(hash(path))}"
    (tmp_path / project).mkdir()
    (tmp_path / project / "__init__.py").write_text("", encoding="utf-8")
    (tmp_path / "dg.toml").write_text(f'directory_type = "project"\n[project]\nroot_module = "{project}"\ndefs_module = "{project}"\n', encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    context = SimpleNamespace(path=tmp_path / "defs" / "step", project_root=tmp_path)
    attributes[key] = "shared"
    # resolve_from_yaml can't take a setting called `model`, though a project can.
    step = cls(**attributes) if "model" in attributes else cls.resolve_from_yaml(yaml.safe_dump(attributes))
    try:
        assert isinstance(step.build_defs(context), dg.Definitions)
    except ImportError as e:
        pytest.skip(f"needs {e.name}")
