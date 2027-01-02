"""`resource_key` on a component that has its own key settings: the connection it names fills in what the step leaves empty.
The helper is inlined per component (this repo's "inlined helper, drift-tested" convention)."""
import ast
import importlib.util
import json
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parent.parent
BEGIN, END = "# BEGIN connection helper", "# END connection helper"
MANIFEST = {c["path"]: c for c in json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))["components"]}


def _calls():
    """{component folder, and its setting when that isn't resource_key: (class name, its settings map, what else the call says)}.
    The alerts sign in their `slack` block instead of the step itself: tests/test_slack_functions.py. The knowledge search
    servers put a store's settings in their own terms first: tests/test_search_server_connections.py."""
    out = {}
    for path in MANIFEST:
        file = ROOT / path / "component.py"
        text = file.read_text(encoding="utf-8") if file.exists() else ""
        if BEGIN not in text:
            continue
        for cls in ast.parse(text).body:
            build = next((f for f in getattr(cls, "body", []) if isinstance(f, ast.FunctionDef) and f.name == "build_defs"), None)
            if isinstance(cls, ast.ClassDef) and build:
                calls = [n for n in ast.walk(build) if isinstance(n, ast.Call) and getattr(n.func, "id", "") == "_use_connection"]
                assert calls or "# BEGIN slack alert" in text or "# BEGIN teams job post" in text or "class _StoreSettings" in text or "class _GraphSettings" in text or "class _ConnectionSettings" in text, path
                for nth, call in enumerate(calls):
                    options = {"required": [], "key": "resource_key", **{k.arg: ast.literal_eval(k.value) for k in call.keywords}}
                    out[path if not nth else f"{path}:{options['key']}"] = (cls.name, ast.literal_eval(call.args[2]), options, build, call, nth)
    return out


CALLS = _calls()
RESOURCES = {c["id"]: json.loads((ROOT / c["path"] / "schema.json").read_text(encoding="utf-8"))["attributes"]
             for c in MANIFEST.values() if c.get("category") == "resource" and (ROOT / c["path"] / "schema.json").exists()}


def test_helper_copies_are_identical():
    blocks = {re.search(rf"{BEGIN}.*?{END}", text, re.S).group(0)
              for p in MANIFEST if (ROOT / p / "component.py").exists() and BEGIN in (text := (ROOT / p / "component.py").read_text(encoding="utf-8"))}
    assert len(blocks) == 1
    assert len(CALLS) > 370


@pytest.mark.parametrize("path", CALLS)
def test_component_is_wired_up(path):
    name, settings, options, build, call, nth = CALLS[path]
    path = path.split(":")[0]
    required = options["required"]
    first = [n for n in build.body if not (isinstance(n, ast.Expr) and isinstance(n.value, ast.Constant))][nth]
    assert isinstance(first, ast.Assign) and first.value is call, "the connection has to be used before anything reads a setting"
    schema = json.loads((ROOT / path / "schema.json").read_text(encoding="utf-8"))["attributes"]
    connection = re.search(r"\(a (\w+) component\)", schema[options["key"]]["description"]).group(1)
    for mine, theirs in settings.items():
        assert mine in schema and theirs.lstrip("$") in RESOURCES[connection], (mine, theirs)
        # A variable's name goes to a setting that wants a name, a value to one that wants a value.
        assert (mine.endswith(("_env_var", "_env")) and mine != "use_demo_env") == (theirs.endswith("_env_var") and not theirs.startswith("$")), (mine, theirs)
    assert not any(schema[r].get("required") for r in required)
    assert schema[options["key"]].get("x-dagster-resource-service") == options.get("service")


@pytest.fixture(scope="module")
def helper():
    path = next(iter(CALLS))
    text = re.search(rf"{BEGIN}.*?{END}", (ROOT / path / "component.py").read_text(encoding="utf-8"), re.S).group(0)
    space = {}
    exec(text, space)
    return space["_use_connection"]


@pytest.fixture
def project(tmp_path):
    def write(folder, kind, **attributes):
        import yaml
        d = tmp_path / "defs" / folder
        d.mkdir(parents=True)
        (d / "defs.yaml").write_text(yaml.safe_dump({"type": f"x.{kind}", "attributes": attributes}), encoding="utf-8")
        return SimpleNamespace(path=d)
    return write


def _step(**values):
    from typing import Any, Dict, Optional

    from pydantic import BaseModel

    class Step(BaseModel):
        resource_key: Optional[str] = None
        api_key_env_var: Optional[str] = None
        host: str = "localhost"
        credentials: Optional[Dict[str, Any]] = None
    return Step(**values)


def test_only_whats_left_empty_is_filled_in(helper, project, monkeypatch):
    project("crm", "CrmResourceComponent", resource_key="crm", api_key_env_var="CRM_KEY", host="{{ env.CRM_HOST }}")
    here = project("step", "CrmIngestionComponent", resource_key="crm")
    monkeypatch.setenv("CRM_HOST", "crm.example")
    names = {"api_key_env_var": "api_key_env_var", "host": "host"}
    got = helper(_step(resource_key="crm"), here, names)
    assert (got.api_key_env_var, got.host) == ("CRM_KEY", "crm.example")
    assert helper(_step(resource_key="crm", api_key_env_var="MINE"), here, names).api_key_env_var == "MINE"
    alone = _step(api_key_env_var="MINE")
    assert helper(alone, here, names) is alone


def test_a_key_file_is_read_from_the_connections_variable(helper, project, monkeypatch):
    project("bq", "BigQueryResourceComponent", resource_key="bq", gcp_credentials_env_var="KEY_FILE")
    here = project("step", "QueryComponent", resource_key="bq")
    monkeypatch.setenv("KEY_FILE", '{"type": "service_account"}')
    assert helper(_step(resource_key="bq"), here, {"credentials": "$gcp_credentials_env_var"}).credentials == {"type": "service_account"}


def test_a_connection_without_a_name_goes_by_its_components_default(helper, project, monkeypatch):
    import sys
    from pydantic import BaseModel

    class VmResourceComponent(BaseModel):
        resource_key: str = "vm_resource"
    monkeypatch.setitem(sys.modules, "x", SimpleNamespace(VmResourceComponent=VmResourceComponent))
    project("metrics", "VmResourceComponent", api_key_env_var="VM_KEY")
    here = project("step", "QueryComponent", resource_key="vm_resource")
    assert helper(_step(resource_key="vm_resource"), here, {"api_key_env_var": "api_key_env_var"}).api_key_env_var == "VM_KEY"


def test_whats_wrong_is_said_plainly(helper, project):
    project("crm", "CrmResourceComponent", resource_key="crm")
    here = project("step", "CrmIngestionComponent", resource_key="nope")
    with pytest.raises(ValueError, match="Connections here: crm"):
        helper(_step(resource_key="nope"), here, {})
    with pytest.raises(ValueError, match="set api_key_env_var, or resource_key"):
        helper(_step(), here, {}, required=["api_key_env_var"])


@pytest.mark.parametrize("path", CALLS)
def test_each_component_takes_its_connections_settings(path, project, monkeypatch):
    """The real class: made with just its other required settings, it gets every mapped one from the connection."""
    name, settings, options, *_ = CALLS[path]
    path = path.split(":")[0]
    spec = importlib.util.spec_from_file_location("connection_" + Path(path).name, ROOT / path / "component.py")
    module = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(module)
    except ImportError as e:
        pytest.skip(f"needs {e.name}")
    cls = getattr(module, name)
    schema = json.loads((ROOT / path / "schema.json").read_text(encoding="utf-8"))["attributes"]
    connection = RESOURCES[re.search(r"\(a (\w+) component\)", schema[options["key"]]["description"]).group(1)]
    attributes, want = {"resource_key": "conn", "service": options.get("service")}, {}
    for mine, theirs in settings.items():
        there = theirs.lstrip("$")
        value = {"integer": 4321, "boolean": True}.get(connection[there].get("type"), f"V_{there}".upper())
        attributes[there] = want[mine] = value
        if theirs.startswith("$"):
            is_dict = "Dict" in str(cls.model_fields[mine].annotation)
            monkeypatch.setenv(value, '{"a": 1}' if is_dict else "the value")
            want[mine] = {"a": 1} if is_dict else "the value"
    project("conn", "AnyResourceComponent", **attributes)
    here = project("step", name)
    got = module._use_connection(cls.model_construct(**{options["key"]: "conn"}), here, settings, **options)
    assert {m: getattr(got, m) for m in settings} == want


def test_a_login_for_another_service_is_refused(helper, project):
    project("pay", "ServiceLoginResourceComponent", resource_key="pay", service="PayPal", secret_env_var="KEY")
    here = project("step", "ZoomIngestionComponent", resource_key="pay")
    names = {"api_key_env_var": "secret_env_var"}
    assert helper(_step(resource_key="pay"), here, names, service="PayPal").api_key_env_var == "KEY"
    with pytest.raises(ValueError, match="'pay' is for PayPal. This step needs one for Zoom"):
        helper(_step(resource_key="pay"), here, names, service="Zoom")


def test_a_practising_step_goes_live_with_a_connection(helper, project):
    from typing import Optional

    from pydantic import BaseModel

    class Step(BaseModel):
        resource_key: Optional[str] = None
        demo_mode: bool = True
    project("ci", "ServiceLoginResourceComponent", resource_key="ci", service="Jenkins")
    here = project("step", "JenkinsIntegrationComponent", resource_key="ci")
    assert helper(Step(resource_key="ci"), here, {}).demo_mode is False
    assert helper(Step(resource_key="ci", demo_mode=True), here, {}).demo_mode is True
    assert helper(Step(), here, {}).demo_mode is True


def test_connections_are_read_once_per_load_of_the_project(tmp_path, monkeypatch):
    """Hundreds of steps share one reading of the project's files; the next load reads them again."""
    spec = importlib.util.spec_from_file_location("conn_once", ROOT / "assets/ingestion/bigquery_load_from_gcs_asset/component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    defs = tmp_path / "defs"
    (defs / "bq").mkdir(parents=True)
    file = defs / "bq" / "defs.yaml"
    line = "type: dagster_community_components.BigQueryResourceComponent\nattributes:\n  resource_key: bq\n  project: {}\n"
    file.write_text(line.format("one"), encoding="utf-8")
    reads, read = [], Path.read_text
    monkeypatch.setattr(Path, "read_text", lambda self, *a, **k: reads.append(self) or read(self, *a, **k))

    def project(tree):
        step = mod.BigQueryLoadFromGcsAssetComponent(asset_name="t", source_uris=["gs://b/a"], destination_table_id="p.d.t", resource_key="bq")
        return mod._use_connection(step, SimpleNamespace(path=defs / "t", component_tree=tree), {"project_id": "project"}).project_id

    tree = SimpleNamespace()
    assert [project(tree), project(tree), project(tree)] == ["one"] * 3
    assert reads == [file]
    file.write_text(line.format("two"), encoding="utf-8")
    assert project(SimpleNamespace()) == "two"
