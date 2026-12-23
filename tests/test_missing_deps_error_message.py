"""Regression test (Hooli feedback item 8): a component whose hard dependency is missing
must fail with a CLEAR, specific error naming that dependency -- not dagster's own generic
"Component is not resolvable from YAML, but attributes were provided" / "must be a
subclass of dagster.Component" messages.

Root cause: `_load_real_class` already captures the real ImportError's message on
`_MissingDepsPlaceholder._cause`, and the placeholder's `.load()`/`.__call__()` already
raise it clearly. But dagster's own `YamlDecl._load_component` calls
`component_type.get_model_cls()` BEFORE `.load()` -- and our stub's `_delegate` fell back
to the real `Component` base's default `get_model_cls()` (dagster's `EmptyAttributesModel`)
whenever the real class resolved to a `_MissingDepsPlaceholder`. Dagster's own loader
special-cases `EmptyAttributesModel` + non-empty YAML `attributes` by raising its OWN
generic error before `.load()` is ever reached -- so the real, specific missing-dependency
message never surfaced; the opaque message did instead. Fixed in
`dagster_community_components/__init__.py`'s `_delegate` to return a permissive model
(extra="allow") instead of `EmptyAttributesModel`, for `get_model_cls` specifically, when
deps are missing -- letting control reach `.load()`, where the clear error already lived.
"""
import pytest
import yaml


def test_missing_dependency_error_names_the_missing_package(monkeypatch):
    import dagster_community_components as dcc
    from dagster.components.testing import create_defs_folder_sandbox

    name = "SitemapCrawlerIngestionComponent"

    # Seed the cache the way `_load_real_class` itself would after a real `import dlt`
    # failure during discovery (the realistic Hooli scenario: dlt is absent at the time
    # dagster first walks the full ~1,400-component registry, well before this specific
    # defs.yaml is loaded). Reproducing the real `importlib.import_module` dotted-path
    # resolution itself is an unrelated dev-checkout-only quirk (see
    # tests/test_lazy_stub_load.py) -- irrelevant here: the bug under test is in how
    # `__getattr__`/`get_model_cls` handle an ALREADY-cached placeholder, not in how the
    # placeholder gets created.
    dcc._loaded[name] = dcc._MissingDepsPlaceholder(name, "No module named 'dlt'")
    dcc._stubs.pop(name, None)

    with create_defs_folder_sandbox() as sb:
        d = sb.defs_folder_path / "f"
        d.mkdir()
        (d / "defs.yaml").write_text(
            yaml.safe_dump({
                "type": f"dagster_community_components.{name}",
                "attributes": {
                    "asset_name": "pages",
                    "sitemap_url": "https://example.com/sitemap.xml",
                },
            }), encoding="utf-8"
        )
        with pytest.raises(Exception) as exc_info:
            with sb.load_component_and_build_defs(defs_path=d):
                pass

    # Dagster's own ComponentTreeException wraps the real cause (`raise ... from e`) --
    # the real, specific error we care about is that __cause__, not the wrapper's own text.
    cause = exc_info.value.__cause__
    assert isinstance(cause, ImportError), f"expected our clear ImportError as the cause, got: {cause!r}"
    message = str(cause)
    assert "dlt" in message, f"expected the missing package named in the error, got: {message!r}"
    assert "is not resolvable from YAML" not in message
    assert "must be a subclass of dagster.Component" not in message


def test_get_model_cls_is_permissive_not_empty_attributes_model_when_deps_missing(monkeypatch):
    """Narrower unit check of the actual fallback, isolated from the full sandbox/dagster
    loader round-trip above: the stub's `get_model_cls()` must NOT be dagster's
    `EmptyAttributesModel` when the real class is a `_MissingDepsPlaceholder` -- that's the
    exact type dagster's own loader special-cases to raise its opaque error on any non-empty
    YAML `attributes`."""
    import dagster_community_components as dcc
    from dagster.components.component.component import EmptyAttributesModel

    name = "SitemapCrawlerIngestionComponent"
    dcc._loaded[name] = dcc._MissingDepsPlaceholder(name, "No module named 'dlt'")
    monkeypatch.setitem(dcc._stubs, name, None)  # force a fresh stub to pick up the cached placeholder
    dcc._stubs.pop(name, None)
    stub = dcc._make_stub(name)

    model_cls = stub.get_model_cls()
    assert model_cls is not EmptyAttributesModel
    assert not issubclass(model_cls, EmptyAttributesModel)

    # And it must actually accept arbitrary attributes without raising.
    instance = model_cls(asset_name="pages", sitemap_url="https://example.com/sitemap.xml")
    assert instance.asset_name == "pages"
