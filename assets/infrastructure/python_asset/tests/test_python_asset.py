import time

import pytest

from .conftest import materialize


def test_basic_code_sets_result(mod):
    component = mod.PythonAssetComponent(asset_name="simple_asset", code="result = 1 + 1")
    result = materialize(component)
    assert result.success


def test_result_value_round_trips_through_subprocess(mod):
    out = mod._execute_isolated("result = {'a': 1, 'b': [1, 2, 3]}", {}, {}, 30)
    assert out == {"a": 1, "b": [1, 2, 3]}


def test_params_bound_in_namespace(mod):
    out = mod._execute_isolated("result = params['x'] * 2", {}, {"x": 21}, 30)
    assert out == 42


def test_inputs_bound_in_namespace(mod):
    out = mod._execute_isolated("result = inputs['orders']['total']", {"orders": {"total": 99}}, {}, 30)
    assert out == 99


def test_inputs_also_bound_by_name(mod):
    out = mod._execute_isolated("result = copy['title'] + str(params['n'])", {"copy": {"title": "Hi"}, "params": 1}, {"n": 2}, 30)
    assert out == "Hi2"  # an input named like a reserved name doesn't shadow it


def test_arbitrary_picklable_object_round_trips(mod):
    from types import SimpleNamespace

    thing = SimpleNamespace(v=5)
    out = mod._execute_isolated("result = inputs['thing'].v + 1", {"thing": thing}, {}, 30)
    assert out == 6


def test_no_result_assigned_returns_none(mod):
    out = mod._execute_isolated("x = 1  # no result assigned", {}, {}, 30)
    assert out is None


def test_runtime_error_raises_clear_message(mod):
    with pytest.raises(RuntimeError, match="ZeroDivisionError"):
        mod._execute_isolated("result = 1 / 0", {}, {}, 30)


def test_syntax_error_raises(mod):
    with pytest.raises(RuntimeError, match="python_asset:"):
        mod._execute_isolated("this is not : valid python(((", {}, {}, 30)


def test_timeout_enforced(mod):
    start = time.monotonic()
    with pytest.raises(TimeoutError, match="timeout_seconds=1"):
        mod._execute_isolated("import time\nwhile True:\n    time.sleep(0.01)", {}, {}, 1)
    elapsed = time.monotonic() - start
    assert elapsed < 10  # really killed, not just documented


def test_inputs_key_must_be_identifier(mod):
    with pytest.raises(ValueError, match="valid Python identifier"):
        mod.PythonAssetComponent(asset_name="a", code="result = 1", inputs={"not an identifier": "x/y"})


def test_deps_and_inputs_build_defs_without_double_counting(mod):
    component = mod.PythonAssetComponent(
        asset_name="combined",
        code="result = inputs['a']",
        inputs={"a": "upstream/a"},
        deps=["upstream/a", "upstream/b"],
    )
    defs = component.build_defs(context=None)
    (assets_def,) = defs.assets
    dep_keys = {k.to_user_string() for k in assets_def.dependency_keys}
    assert dep_keys == {"upstream/a", "upstream/b"}


def test_field_shape_coercion_for_lists_and_tags(mod):
    component = mod.PythonAssetComponent(
        asset_name="a",
        code="result = 1",
        deps="x, y",
        owners="alice, bob",
        asset_tags=["team=data"],
    )
    assert component.deps == ["x", "y"]
    assert component.owners == ["alice", "bob"]
    assert component.asset_tags == {"team": "data"}


def test_default_kind_is_python(mod):
    component = mod.PythonAssetComponent(asset_name="a", code="result = 1")
    defs = component.build_defs(context=None)
    (assets_def,) = defs.assets
    spec = next(iter(assets_def.specs))
    assert "python" in spec.kinds


def test_print_in_user_code_does_not_corrupt_the_result(mod):
    code = "print('hello from user code')\nimport os\nos.write(1, b'raw fd write\\n')\nresult = {'n': 3}\nprint(result)"
    lines = []

    class _Log:
        def info(self, msg):
            lines.append(msg)

    out = mod._execute_isolated(code, {}, {}, 30, log=_Log())
    assert out == {"n": 3}
    assert any("hello from user code" in m and "raw fd write" in m for m in lines)


def test_print_then_error_still_reports_the_error(mod):
    with pytest.raises(RuntimeError, match="ZeroDivisionError"):
        mod._execute_isolated("print('before')\nresult = 1 / 0", {}, {}, 30)


# --- `metadata` variable -> materialization metadata --------------------------

def test_metadata_variable_round_trips_and_is_coerced(mod):
    code = (
        "class Thing:\n"
        "    def __str__(self):\n"
        "        return 'a-thing'\n"
        "result = 1\n"
        "metadata = {'n': 3, 'ratio': 0.5, 'ok': True, 'name': 'x', 'cols': ['a', 'b'],\n"
        "            'nested': {'k': [1, 2]}, 'obj': Thing(), 'bad_list': [Thing()], 'none': None, 7: 'int key'}\n"
    )
    result, metadata = mod._execute_isolated(code, {}, {}, 30, return_metadata=True)
    assert result == 1
    bad_list = metadata.pop("bad_list")
    assert isinstance(bad_list, str) and "Thing" in bad_list  # not JSON-serializable -> str()
    assert metadata == {
        "n": 3, "ratio": 0.5, "ok": True, "name": "x", "cols": ["a", "b"],
        "nested": {"k": [1, 2]}, "obj": "a-thing", "none": None, "7": "int key",
    }


def test_no_metadata_assigned_returns_empty_dict(mod):
    assert mod._execute_isolated("result = 5", {}, {}, 30, return_metadata=True) == (5, {})


def test_non_dict_metadata_is_ignored(mod):
    assert mod._execute_isolated("result = 5\nmetadata = 'not a dict'", {}, {}, 30, return_metadata=True) == (5, {})


def test_default_return_shape_unchanged_when_metadata_assigned(mod):
    assert mod._execute_isolated("result = 5\nmetadata = {'a': 1}", {}, {}, 30) == 5


def test_input_named_metadata_is_not_output_metadata(mod):
    out = mod._execute_isolated("result = metadata['v']", {"metadata": {"v": 9}}, {}, 30, return_metadata=True)
    assert out == (9, {})


def test_metadata_value_objects_pass_through(mod):
    code = "import dagster as dg\nresult = 1\nmetadata = {'doc': dg.MetadataValue.md('# hi'), 'link': dg.MetadataValue.url('https://example.com')}"
    _, metadata = mod._execute_isolated(code, {}, {}, 30, return_metadata=True)
    assert metadata["doc"].value == "# hi"
    assert metadata["link"].value == "https://example.com"


def test_metadata_attached_to_materialization(mod):
    component = mod.PythonAssetComponent(
        asset_name="with_meta",
        code="result = [1, 2, 3]\nmetadata = {'row_count': len(result), 'label': 'demo', 'cols': ['a'], 'empty': None}",
    )
    result = materialize(component)
    assert result.success
    (mat,) = result.asset_materializations_for_node("with_meta")
    md = mat.metadata
    assert md["row_count"].value == 3
    assert md["label"].value == "demo"
    assert md["cols"].value == ["a"]
    assert md["empty"].value is None
    assert result.output_for_node("with_meta") == [1, 2, 3]


def test_no_metadata_materialization_still_works(mod):
    component = mod.PythonAssetComponent(asset_name="no_meta", code="result = 'v'")
    result = materialize(component)
    assert result.success
    assert result.output_for_node("no_meta") == "v"
    (mat,) = result.asset_materializations_for_node("no_meta")
    assert "row_count" not in mat.metadata
