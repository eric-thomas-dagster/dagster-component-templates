"""Shared test helpers for SnowparkPipelineComponent."""
import importlib.util
import pathlib
from types import ModuleType


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("snowpark_pipeline_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


import pytest  # noqa: E402


@pytest.fixture(scope="session")
def mod():
    return load_component_module()


@pytest.fixture
def local_session(mod, monkeypatch):
    """Snowpark's local testing session, shared by the test and every pipeline run in it (pipeline mode opens a
    session per run; local testing keeps tables per session). No Snowflake account needed."""
    pytest.importorskip("snowflake.snowpark")
    from snowflake.snowpark import Session
    session = Session.builder.configs({"local_testing": True}).create()
    close = session.close
    session.close = lambda: None
    monkeypatch.setattr(mod, "_snowpark_session", lambda params: session)
    yield session
    close()
