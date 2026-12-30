"""Text written in a component's YAML reaches a text field as it was written, whatever it looks like."""
import importlib.util
import json
import sys
import textwrap
import types
from pathlib import Path
from typing import Annotated, Any, Dict, List, Literal, Optional, Union

import dagster as dg
import pytest

from dagster_community_components._text_values import keep_text


class Inner(dg.Model, dg.Resolvable):
    code: str
    size: int = 0


class Plain(dg.Model):
    code: str


@keep_text
class Sample(dg.Component, dg.Model, dg.Resolvable):
    text: Optional[str] = None
    env: Optional[Dict[str, str]] = None
    maybe_env: Optional[Dict[str, Optional[str]]] = None
    items: Optional[List[str]] = None
    number: int = 0
    text_or_number: Optional[Union[str, int]] = None
    text_or_list: Optional[Union[str, List[str]]] = None
    text_or_map: Optional[Dict[str, Union[str, Dict[str, str]]]] = None
    anything: Optional[Dict[str, Any]] = None
    choice: Literal["1.10", "auto"] = "auto"
    inner: Optional[Inner] = None
    inners: Optional[List[Inner]] = None
    plain: Optional[Plain] = None
    custom: Annotated[Optional[int], dg.Resolver(lambda c, v: c.resolve_value(v), model_field_type=Optional[str])] = None

    def build_defs(self, context):
        return dg.Definitions()


def load(yaml: str, **scope) -> Sample:
    return Sample.resolve_from_yaml(textwrap.dedent(yaml), scope=scope)


@pytest.mark.parametrize("text", ["5", "3.10", "1_000", "0x1F", "1e5", "True", "None!", "-7", "[1, 2]", "('a', 'b')", '{"a": 1}',
                                  "007", "it's", 'say "5"', "a\\b", "", "héllo", "'"])
def test_text_is_kept_as_written(text):
    quoted = json.dumps(text)       # a JSON string is a YAML string
    s = load(f"text: {quoted}\nenv: {{A: {quoted}}}\nitems: [{quoted}, x]\ninner: {{code: {quoted}, size: 3}}\n"
             f"inners: [{{code: {quoted}}}]\n")
    assert (s.text, s.env, s.items) == (text, {"A": text}, [text, "x"])
    assert (s.inner.code, s.inner.size, s.inners[0].code) == (text, 3, text)


def test_a_plain_model_inside_is_left_alone():
    """Dagster doesn't render values inside a model that isn't Resolvable, so there is nothing to protect."""
    assert load('plain: {code: "5"}').plain.code == "5"


def test_text_from_a_template_is_kept_as_it_is_in_the_source():
    s = load("""
        text: "{{ version }}"
        env: {ACCOUNT: "{{ account }}", MIXED: "id-{{ account }}", PAIR: "{{ account }}.{{ account }}"}
        """, version="3.10", account="0012345")
    assert s.text == "3.10"
    assert s.env == {"ACCOUNT": "0012345", "MIXED": "id-0012345", "PAIR": "0012345.0012345"}
    assert load('text: "{{ n }}"', n=5).text == "5"


def test_fields_that_take_other_types_are_unchanged():
    s = load("""
        number: "5"
        text_or_number: "5"
        text_or_list: "['a', 'b']"
        anything: {n: "5", l: "[1]"}
        maybe_env: {A: "None", B: "5", C: null}
        text_or_map: {A: "5", B: {asset: "7"}}
        custom: "9"
        """)
    assert (s.number, s.text_or_number, s.text_or_list, s.custom) == (5, 5, ["a", "b"], 9)
    assert s.anything == {"n": 5, "l": [1]}
    assert s.maybe_env == {"A": None, "B": "5", "C": None}
    assert s.text_or_map == {"A": "5", "B": {"asset": "7"}}


def test_literal_text_choices():
    assert load('choice: "1.10"').choice == "1.10"


def test_an_unquoted_number_is_still_refused_in_a_text_field():
    with pytest.raises(Exception, match="valid string"):
        load("text: 5")


def test_a_template_error_is_reported_by_dagster():
    with pytest.raises(Exception, match="missing"):
        load('text: "{{ missing }}"')


def test_a_subclass_keeps_text_too():
    class Child(Sample):
        extra: str = ""

    s = Child.resolve_from_yaml('text: "5"\nextra: "6"\n')
    assert (s.text, s.extra) == ("5", "6")


@pytest.fixture()
def library(monkeypatch):
    """The library loading ShellCommandAssetComponent from this checkout (its folders move into the package only in a build)."""
    import dagster_community_components as dcc

    root, name = Path(dcc.__file__).resolve().parent.parent, "ShellCommandAssetComponent"
    monkeypatch.setattr(dcc, "_PACKAGE_ROOT", root)
    module = "dagster_community_components." + dcc._CLASS_PATHS[name][:-3].replace("/", ".")
    parts = module.split(".")
    for i in range(2, len(parts)):
        package = types.ModuleType(".".join(parts[:i]))
        package.__path__ = []
        monkeypatch.setitem(sys.modules, package.__name__, package)
    spec = importlib.util.spec_from_file_location(module, root / dcc._CLASS_PATHS[name])
    loaded = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, module, loaded)
    spec.loader.exec_module(loaded)
    monkeypatch.setattr(dcc, "_loaded", {})
    monkeypatch.setattr(dcc, "_stubs", {})
    return dcc


def test_a_library_component_gets_its_text_as_written(library):
    from dagster.components.testing import create_defs_folder_sandbox

    with create_defs_folder_sandbox() as sandbox:
        folder = sandbox.defs_folder_path / "step"
        folder.mkdir(parents=True)
        (folder / "defs.yaml").write_text(textwrap.dedent("""
            type: dagster_community_components.ShellCommandAssetComponent
            attributes:
              asset_name: step
              command: echo "$THREADS $VERSION"
              env_vars: {THREADS: "4", VERSION: "3.10"}
              return_last_stdout_line: true
            """), encoding="utf-8")
        with sandbox.load_component_and_build_defs(defs_path=folder) as (_, defs):
            result = defs.resolve_implicit_global_asset_job_def().execute_in_process()
    assert result.output_for_node("step") == "4 3.10"
