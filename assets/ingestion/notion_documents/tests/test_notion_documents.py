"""Tests for NotionDocumentsComponent.

`dlt.pipeline(...)` is faked (see conftest.py); the REAL `@dlt.resource` object dlt
builds is still exercised, so hash_columns/exclude_columns/max_rows_per_resource/
on_schema_change are verified by iterating the real resource the component built
(`fake_pipeline.run_calls[-1]`). The one real "paid call" this component makes --
`requests.post`/`requests.get` against Notion's real endpoints (`POST /v1/databases/
{id}/query`, `GET /v1/blocks/{id}/children`, `GET /v1/pages/{id}`) -- is mocked via
`install_fake_requests`.
"""
import hashlib

import dagster as dg
import pydantic
import pytest

from .conftest import (
    FakeResponse,
    install_fake_dlt,
    install_fake_requests,
    load_component_module,
    notion_block,
    notion_page_obj,
)


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture(autouse=True)
def _api_key_env(monkeypatch):
    monkeypatch.setenv("NOTION_API_KEY", "test-key-123")


def _build_component(mod, **overrides):
    defaults = dict(
        asset_name="test_asset",
        database_id="db-1",
        include_preview_metadata=False,
    )
    defaults.update(overrides)
    return mod.NotionDocumentsComponent(**defaults)


def _materialize(component):
    asset_def = component.build_defs(context=None).assets[0]
    return dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})


def _database(db_id):
    return {"object": "database", "id": db_id, "data_sources": [{"id": db_id, "name": "Default"}]}


def _route_requests(monkeypatch, mod, *, db_pages=None, blocks_children=None, pages_by_id=None,
                     db_has_more_sequence=None, blocks_has_more_sequence=None):
    """Wires fake_post (database query) + fake_get (block children / page retrieve) by
    URL, routing on the real Notion URL shapes this component calls."""
    db_pages = db_pages or {}
    blocks_children = blocks_children or {}
    pages_by_id = pages_by_id or {}

    def fake_post(url, json=None, headers=None, timeout=None):
        assert "/data_sources/" in url and url.endswith("/query")
        assert headers["Authorization"] == "Bearer test-key-123"
        assert headers["Notion-Version"] == mod.NOTION_VERSION
        db_id = url.split("/data_sources/")[1].split("/query")[0]
        return FakeResponse(json_body={
            "results": db_pages.get(db_id, []),
            "has_more": False,
            "next_cursor": None,
        })

    def fake_get(url, params=None, headers=None, timeout=None):
        assert headers["Authorization"] == "Bearer test-key-123"
        if "/databases/" in url:  # GET /databases/{id}: its data sources (one per database here, same id)
            return FakeResponse(json_body=_database(url.split("/databases/")[1]))
        if "/blocks/" in url and url.endswith("/children"):
            block_id = url.split("/blocks/")[1].split("/children")[0]
            children = blocks_children.get(block_id, [])
            return FakeResponse(json_body={"results": children, "has_more": False, "next_cursor": None})
        if "/pages/" in url:
            page_id = url.split("/pages/")[1]
            return FakeResponse(json_body=pages_by_id[page_id])
        raise AssertionError(f"unexpected GET {url}")

    install_fake_requests(monkeypatch, mod, post=fake_post, get=fake_get)
    return fake_post, fake_get


# --- validation ----------------------------------------------------------------------

def test_requires_exactly_one_of_database_id_or_root_page_ids(mod):
    with pytest.raises(pydantic.ValidationError, match="database_id.*root_page_ids|root_page_ids.*database_id"):
        mod.NotionDocumentsComponent(asset_name="test_asset")


def test_rejects_both_database_id_and_root_page_ids(mod):
    with pytest.raises(pydantic.ValidationError, match="database_id.*root_page_ids|root_page_ids.*database_id"):
        mod.NotionDocumentsComponent(asset_name="test_asset", database_id="db-1", root_page_ids="page-1")


def test_missing_api_key_raises(mod, monkeypatch):
    monkeypatch.delenv("NOTION_API_KEY", raising=False)
    install_fake_dlt(monkeypatch, mod)
    component = _build_component(mod)
    with pytest.raises(Exception, match="NOTION_API_KEY"):
        _materialize(component)


# --- database mode: listing + block-walking + markdown rendering -----------------------

def test_database_mode_renders_multiple_block_types_to_markdown(mod, monkeypatch):
    page = notion_page_obj("page-1", title="My Page")
    blocks = [
        notion_block("heading_1", rich_text=["Section One"]),
        notion_block("paragraph", rich_text=["Some body text."]),
        notion_block("bulleted_list_item", rich_text=["First bullet"]),
        notion_block("to_do", rich_text=["Finish the thing"], checked=True),
        notion_block("quote", rich_text=["A wise quote"]),
        notion_block("code", rich_text=["print('hi')"], language="python"),
        notion_block("divider"),  # no rich_text -- must be skipped, not crash
    ]
    _route_requests(
        monkeypatch, mod,
        db_pages={"db-1": [page]},
        blocks_children={"page-1": blocks},
    )
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = _build_component(mod, rate_limit_delay=0)
    result = _materialize(component)
    assert result.success

    rows = list(fake_pipeline.run_calls[-1][0])
    assert len(rows) == 1
    content = rows[0]["content"]
    assert "# Section One" in content
    assert "Some body text." in content
    assert "- First bullet" in content
    assert "- [x] Finish the thing" in content
    assert "> A wise quote" in content
    assert "```python\nprint('hi')\n```" in content


def test_database_mode_paginates_block_children(mod, monkeypatch):
    page = notion_page_obj("page-1", title="Paged")

    def fake_post(url, json=None, headers=None, timeout=None):
        return FakeResponse(json_body={"results": [page], "has_more": False, "next_cursor": None})

    calls = {"n": 0}

    def fake_get(url, params=None, headers=None, timeout=None):
        if "/databases/" in url:
            return FakeResponse(json_body=_database("db-1"))
        assert "/blocks/page-1/children" in url
        calls["n"] += 1
        if params.get("start_cursor") is None:
            return FakeResponse(json_body={
                "results": [notion_block("paragraph", rich_text=["Page 1 text"])],
                "has_more": True,
                "next_cursor": "cursor-2",
            })
        assert params["start_cursor"] == "cursor-2"
        return FakeResponse(json_body={
            "results": [notion_block("paragraph", rich_text=["Page 2 text"])],
            "has_more": False,
            "next_cursor": None,
        })

    install_fake_requests(monkeypatch, mod, post=fake_post, get=fake_get)
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = _build_component(mod, rate_limit_delay=0)
    result = _materialize(component)
    assert result.success
    assert calls["n"] == 2
    rows = list(fake_pipeline.run_calls[-1][0])
    assert "Page 1 text" in rows[0]["content"]
    assert "Page 2 text" in rows[0]["content"]


def test_database_mode_paginates_database_query(mod, monkeypatch):
    page_a = notion_page_obj("page-a", title="A")
    page_b = notion_page_obj("page-b", title="B")

    calls = {"n": 0}

    def fake_post(url, json=None, headers=None, timeout=None):
        calls["n"] += 1
        if json.get("start_cursor") is None:
            return FakeResponse(json_body={"results": [page_a], "has_more": True, "next_cursor": "db-cursor-2"})
        assert json["start_cursor"] == "db-cursor-2"
        return FakeResponse(json_body={"results": [page_b], "has_more": False, "next_cursor": None})

    def fake_get(url, params=None, headers=None, timeout=None):
        if "/databases/" in url:
            return FakeResponse(json_body=_database("db-1"))
        return FakeResponse(json_body={"results": [], "has_more": False, "next_cursor": None})

    install_fake_requests(monkeypatch, mod, post=fake_post, get=fake_get)
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = _build_component(mod, rate_limit_delay=0)
    result = _materialize(component)
    assert result.success
    assert calls["n"] == 2
    rows = list(fake_pipeline.run_calls[-1][0])
    assert {r["doc_id"] for r in rows} == {"page-a", "page-b"}


def test_database_mode_emits_document_source_contract_columns(mod, monkeypatch):
    page = notion_page_obj("page-1", title="Contract Page", url="https://www.notion.so/page1",
                            last_edited_time="2025-06-01T12:00:00.000Z")
    _route_requests(
        monkeypatch, mod,
        db_pages={"db-1": [page]},
        blocks_children={"page-1": [notion_block("paragraph", rich_text=["hello world"])]},
    )
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = _build_component(mod, rate_limit_delay=0)
    result = _materialize(component)
    assert result.success

    row = list(fake_pipeline.run_calls[-1][0])[0]
    assert row["doc_id"] == "page-1"
    assert row["content"] == "hello world"
    assert row["title"] == "Contract Page"
    assert row["url"] == "https://www.notion.so/page1"
    assert row["source_type"] == "notion"
    assert row["updated_at"] == "2025-06-01T12:00:00.000Z"
    assert row["content_hash"] == hashlib.sha256("hello world".encode("utf-8")).hexdigest()


def test_nested_blocks_are_walked_recursively(mod, monkeypatch):
    page = notion_page_obj("page-1")
    parent_block = notion_block("bulleted_list_item", rich_text=["Parent item"], has_children=True, block_id="parent-block")
    child_block = notion_block("paragraph", rich_text=["Nested child text"])
    blocks_children = {
        "page-1": [parent_block],
        "parent-block": [child_block],
    }
    _route_requests(monkeypatch, mod, db_pages={"db-1": [page]}, blocks_children=blocks_children)
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = _build_component(mod, rate_limit_delay=0)
    result = _materialize(component)
    assert result.success
    content = list(fake_pipeline.run_calls[-1][0])[0]["content"]
    assert "Parent item" in content
    assert "Nested child text" in content


# --- page-tree mode: recursion through child_page blocks --------------------------------

def test_page_tree_mode_recurses_into_child_pages(mod, monkeypatch):
    root_page = notion_page_obj("root-page", title="Root")
    child_page = notion_page_obj("child-page", title="Child")

    # child_page blocks carry a `title` string, not rich_text -- id must match the
    # real page id so _get_page(page_id, ...) in page-tree mode resolves correctly.
    child_page_block = notion_block("child_page", block_id="child-page", title="Child")

    blocks_children = {
        "root-page": [notion_block("paragraph", rich_text=["Root body"]), child_page_block],
        "child-page": [notion_block("paragraph", rich_text=["Child body"])],
    }
    _route_requests(
        monkeypatch, mod,
        blocks_children=blocks_children,
        pages_by_id={"root-page": root_page, "child-page": child_page},
    )
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = _build_component(mod, database_id=None, root_page_ids="root-page", rate_limit_delay=0)
    result = _materialize(component)
    assert result.success

    rows = list(fake_pipeline.run_calls[-1][0])
    assert {r["doc_id"] for r in rows} == {"root-page", "child-page"}
    root_row = next(r for r in rows if r["doc_id"] == "root-page")
    child_row = next(r for r in rows if r["doc_id"] == "child-page")
    assert "Root body" in root_row["content"]
    # child_page block itself contributes no markdown line to the parent's content
    assert "Child body" not in root_row["content"]
    assert "Child body" in child_row["content"]


def test_page_tree_mode_multiple_root_ids_deduplicates_shared_child(mod, monkeypatch):
    root_a = notion_page_obj("root-a")
    root_b = notion_page_obj("root-b")
    shared_child = notion_page_obj("shared-child")

    shared_child_block = {"object": "block", "id": "cp-1", "type": "child_page", "has_children": False, "child_page": {"title": "Shared"}}

    blocks_children = {
        "root-a": [shared_child_block],
        "root-b": [shared_child_block],
        "shared-child": [],
    }
    # the same child_page block id appears under both roots' children but points at the
    # same underlying page id via `_get_page` lookup
    shared_child_block["id"] = "shared-child"

    _route_requests(
        monkeypatch, mod,
        blocks_children=blocks_children,
        pages_by_id={"root-a": root_a, "root-b": root_b, "shared-child": shared_child},
    )
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = _build_component(mod, database_id=None, root_page_ids="root-a,root-b", rate_limit_delay=0)
    result = _materialize(component)
    assert result.success
    rows = list(fake_pipeline.run_calls[-1][0])
    doc_ids = [r["doc_id"] for r in rows]
    assert doc_ids.count("shared-child") == 1
    assert set(doc_ids) == {"root-a", "root-b", "shared-child"}


def test_page_tree_mode_ignores_child_database_by_default(mod, monkeypatch):
    root_page = notion_page_obj("root-page")
    child_db_block = {"object": "block", "id": "child-db-1", "type": "child_database", "has_children": False, "child_database": {"title": "Linked DB"}}
    _route_requests(
        monkeypatch, mod,
        blocks_children={"root-page": [child_db_block]},
        pages_by_id={"root-page": root_page},
    )
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = _build_component(
        mod, database_id=None, root_page_ids="root-page", include_child_databases=False, rate_limit_delay=0,
    )
    result = _materialize(component)
    assert result.success
    rows = list(fake_pipeline.run_calls[-1][0])
    assert len(rows) == 1
    assert rows[0]["doc_id"] == "root-page"


def test_page_tree_mode_recurses_into_child_database_when_enabled(mod, monkeypatch):
    root_page = notion_page_obj("root-page")
    db_page = notion_page_obj("db-page-1", title="From linked DB")
    child_db_block = {"object": "block", "id": "child-db-1", "type": "child_database", "has_children": False, "child_database": {"title": "Linked DB"}}

    def fake_post(url, json=None, headers=None, timeout=None):
        assert "/data_sources/child-db-1/query" in url
        return FakeResponse(json_body={"results": [db_page], "has_more": False, "next_cursor": None})

    def fake_get(url, params=None, headers=None, timeout=None):
        if "/databases/child-db-1" in url:
            return FakeResponse(json_body=_database("child-db-1"))
        if "/blocks/root-page/children" in url:
            return FakeResponse(json_body={"results": [child_db_block], "has_more": False, "next_cursor": None})
        if "/blocks/db-page-1/children" in url:
            return FakeResponse(json_body={"results": [notion_block("paragraph", rich_text=["DB page body"])], "has_more": False, "next_cursor": None})
        if url.endswith("/pages/root-page"):
            return FakeResponse(json_body=root_page)
        if url.endswith("/pages/db-page-1"):
            return FakeResponse(json_body=db_page)
        raise AssertionError(f"unexpected GET {url}")

    install_fake_requests(monkeypatch, mod, post=fake_post, get=fake_get)
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = _build_component(
        mod, database_id=None, root_page_ids="root-page", include_child_databases=True, rate_limit_delay=0,
    )
    result = _materialize(component)
    assert result.success
    rows = list(fake_pipeline.run_calls[-1][0])
    assert {r["doc_id"] for r in rows} == {"root-page", "db-page-1"}
    db_row = next(r for r in rows if r["doc_id"] == "db-page-1")
    assert "DB page body" in db_row["content"]


# --- dlt-advanced-options wiring (real DltResource, faked pipeline) ---------------------

def test_hash_columns_pseudonymizes_the_real_resource(mod, monkeypatch):
    page = notion_page_obj("page-1", title="Secret Title")
    _route_requests(monkeypatch, mod, db_pages={"db-1": [page]}, blocks_children={"page-1": []})
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = _build_component(mod, hash_columns=["title"], hash_salt="pepper", rate_limit_delay=0)
    result = _materialize(component)
    assert result.success
    rows = list(fake_pipeline.run_calls[-1][0])
    expected = hashlib.sha256(("Secret Title" + "pepper").encode()).hexdigest()
    assert rows[0]["title"] == expected


def test_exclude_columns_drops_the_column_from_the_real_resource(mod, monkeypatch):
    page = notion_page_obj("page-1", title="T")
    _route_requests(monkeypatch, mod, db_pages={"db-1": [page]}, blocks_children={"page-1": []})
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = _build_component(mod, exclude_columns=["title"], rate_limit_delay=0)
    result = _materialize(component)
    assert result.success
    rows = list(fake_pipeline.run_calls[-1][0])
    assert "title" not in rows[0]


def test_max_rows_per_resource_caps_rows_on_the_real_resource(mod, monkeypatch):
    pages = [notion_page_obj(f"page-{i}") for i in range(3)]
    _route_requests(
        monkeypatch, mod,
        db_pages={"db-1": pages},
        blocks_children={p["id"]: [] for p in pages},
    )
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = _build_component(mod, max_rows_per_resource=1, rate_limit_delay=0)
    result = _materialize(component)
    assert result.success
    rows = list(fake_pipeline.run_calls[-1][0])
    assert len(rows) == 1


def test_on_schema_change_applies_schema_contract_hint_to_the_real_resource(mod, monkeypatch):
    page = notion_page_obj("page-1")
    _route_requests(monkeypatch, mod, db_pages={"db-1": [page]}, blocks_children={"page-1": []})
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = _build_component(mod, on_schema_change="block_all", rate_limit_delay=0)
    result = _materialize(component)
    assert result.success
    resource = fake_pipeline.run_calls[-1][0]
    assert resource.compute_table_schema()["schema_contract"] == {
        "tables": "evolve", "columns": "freeze", "data_type": "freeze",
    }


# --- markdown-rendering helper unit tests ------------------------------------------------

def test_block_to_markdown_renders_each_type(mod):
    assert mod._block_to_markdown(notion_block("heading_1", rich_text=["H1"])) == "# H1"
    assert mod._block_to_markdown(notion_block("heading_2", rich_text=["H2"])) == "## H2"
    assert mod._block_to_markdown(notion_block("heading_3", rich_text=["H3"])) == "### H3"
    assert mod._block_to_markdown(notion_block("bulleted_list_item", rich_text=["B"])) == "- B"
    assert mod._block_to_markdown(notion_block("numbered_list_item", rich_text=["N"])) == "1. N"
    assert mod._block_to_markdown(notion_block("to_do", rich_text=["T"], checked=False)) == "- [ ] T"
    assert mod._block_to_markdown(notion_block("to_do", rich_text=["T"], checked=True)) == "- [x] T"
    assert mod._block_to_markdown(notion_block("quote", rich_text=["Q"])) == "> Q"
    assert mod._block_to_markdown(notion_block("code", rich_text=["c = 1"], language="python")) == "```python\nc = 1\n```"
    assert mod._block_to_markdown(notion_block("paragraph", rich_text=["P"])) == "P"


def test_block_to_markdown_returns_none_for_non_rich_text_types(mod):
    assert mod._block_to_markdown(notion_block("divider")) is None
    child_page_block = {"object": "block", "id": "x", "type": "child_page", "has_children": False, "child_page": {"title": "X"}}
    assert mod._block_to_markdown(child_page_block) is None
    child_db_block = {"object": "block", "id": "y", "type": "child_database", "has_children": False, "child_database": {"title": "Y"}}
    assert mod._block_to_markdown(child_db_block) is None


# --- write_disposition: resource hints (fake-dlt, real .apply_hints()) -----------------

def test_default_write_disposition_is_replace(mod, monkeypatch):
    page = notion_page_obj("page-1")
    _route_requests(monkeypatch, mod, db_pages={"db-1": [page]}, blocks_children={"page-1": []})
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = _build_component(mod, rate_limit_delay=0)
    result = _materialize(component)
    assert result.success

    resource = fake_pipeline.run_calls[-1][0]
    assert resource.write_disposition == "replace"
    metadata = result.asset_materializations_for_node("test_asset")[0].metadata
    assert "write_disposition" in metadata
    assert metadata["write_disposition"].value == "replace"


def test_merge_write_disposition_sets_primary_key(mod, monkeypatch):
    page = notion_page_obj("page-1")
    _route_requests(monkeypatch, mod, db_pages={"db-1": [page]}, blocks_children={"page-1": []})
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = _build_component(mod, rate_limit_delay=0, write_disposition="merge")
    result = _materialize(component)
    assert result.success

    resource = fake_pipeline.run_calls[-1][0]
    assert resource.write_disposition == "merge"
    assert resource.compute_table_schema()["columns"]["doc_id"]["primary_key"] is True


def test_append_write_disposition_is_explicit_opt_in(mod, monkeypatch):
    page = notion_page_obj("page-1")
    _route_requests(monkeypatch, mod, db_pages={"db-1": [page]}, blocks_children={"page-1": []})
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = _build_component(mod, rate_limit_delay=0, write_disposition="append")
    result = _materialize(component)
    assert result.success

    resource = fake_pipeline.run_calls[-1][0]
    assert resource.write_disposition == "append"


# --- _dedupe_by_doc_id: pure-function safety net ---------------------------------------

def test_dedupe_by_doc_id_keeps_latest_updated_at(mod):
    import pandas as pd

    df = pd.DataFrame([
        {"doc_id": "page-a", "updated_at": "2024-01-01T00:00:00.000Z", "content": "old"},
        {"doc_id": "page-a", "updated_at": "2024-02-01T00:00:00.000Z", "content": "new"},
        {"doc_id": "page-b", "updated_at": "2024-01-01T00:00:00.000Z", "content": "b"},
    ])
    deduped, removed = mod._dedupe_by_doc_id(df)
    assert removed == 1
    assert len(deduped) == 2
    assert deduped.set_index("doc_id").loc["page-a", "content"] == "new"


def test_dedupe_by_doc_id_no_doc_id_column_is_a_no_op(mod):
    import pandas as pd

    df = pd.DataFrame([{"a": 1}, {"a": 2}])
    deduped, removed = mod._dedupe_by_doc_id(df)
    assert removed == 0
    assert len(deduped) == 2


def test_dedupe_by_doc_id_empty_dataframe_is_a_no_op(mod):
    import pandas as pd

    df = pd.DataFrame(columns=["doc_id", "updated_at"])
    deduped, removed = mod._dedupe_by_doc_id(df)
    assert removed == 0
    assert len(deduped) == 0


def test_dedupe_by_doc_id_without_updated_at_column_still_dedupes(mod):
    import pandas as pd

    df = pd.DataFrame([{"doc_id": "x", "v": 1}, {"doc_id": "x", "v": 2}])
    deduped, removed = mod._dedupe_by_doc_id(df)
    assert removed == 1
    assert len(deduped) == 1


def test_extract_title_finds_the_title_typed_property(mod):
    props = {
        "Status": {"type": "select", "select": {"name": "Done"}},
        "Name": {"type": "title", "title": [{"plain_text": "Hello "}, {"plain_text": "World"}]},
    }
    assert mod._extract_title(props) == "Hello World"
    assert mod._extract_title(None) == ""
    assert mod._extract_title({}) == ""


def test_database_with_several_data_sources_reads_them_all(mod, monkeypatch):
    seen = []

    def fake_post(url, json=None, headers=None, timeout=None):
        ds = url.split("/data_sources/")[1].split("/query")[0]
        seen.append(ds)
        return FakeResponse(json_body={"results": [notion_page_obj(f"page-{ds}", title=ds)], "has_more": False, "next_cursor": None})

    def fake_get(url, params=None, headers=None, timeout=None):
        if url.endswith("/databases/db-1"):
            return FakeResponse(json_body={"object": "database", "id": "db-1", "data_sources": [{"id": "ds-a"}, {"id": "ds-b"}]})
        return FakeResponse(json_body={"results": [], "has_more": False, "next_cursor": None})

    install_fake_requests(monkeypatch, mod, post=fake_post, get=fake_get)
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    assert _materialize(_build_component(mod, rate_limit_delay=0)).success
    assert seen == ["ds-a", "ds-b"]
    assert {r["doc_id"] for r in fake_pipeline.run_calls[-1][0]} == {"page-ds-a", "page-ds-b"}


def test_notion_error_message_is_in_the_exception(mod, monkeypatch):
    import requests

    def fake_get(url, params=None, headers=None, timeout=None):
        return FakeResponse(json_body={"object": "error", "code": "object_not_found",
                                       "message": "Could not find database with ID: db-1. Make sure the relevant pages and databases are shared with your integration."},
                            status_code=404)

    def fake_post(url, json=None, headers=None, timeout=None):
        return FakeResponse(json_body={"object": "error", "code": "object_not_found", "message": "nope"}, status_code=404)

    install_fake_requests(monkeypatch, mod, post=fake_post, get=fake_get)
    with pytest.raises(requests.HTTPError, match="shared with your integration"):
        mod._query_database_pages("db-1", {"Authorization": "Bearer x"})


def test_unreadable_block_is_skipped_not_fatal(mod, monkeypatch):
    """A synced block or a link into a page the integration can't see returns 404; the rest still loads."""
    page_ok, page_locked = notion_page_obj("page-ok", title="OK"), notion_page_obj("page-locked", title="Locked")

    def fake_post(url, json=None, headers=None, timeout=None):
        return FakeResponse(json_body={"results": [page_ok, page_locked], "has_more": False, "next_cursor": None})

    def fake_get(url, params=None, headers=None, timeout=None):
        if "/databases/" in url:
            return FakeResponse(json_body=_database("db-1"))
        if "/blocks/page-ok/children" in url:
            return FakeResponse(json_body={"results": [notion_block("paragraph", rich_text=["Readable"])], "has_more": False, "next_cursor": None})
        return FakeResponse(json_body={"object": "error", "code": "object_not_found",
                                       "message": "Could not find block. Make sure the relevant pages are shared with your integration."},
                            status_code=404)

    install_fake_requests(monkeypatch, mod, post=fake_post, get=fake_get)
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    assert _materialize(_build_component(mod, rate_limit_delay=0)).success
    rows = {r["doc_id"]: r for r in fake_pipeline.run_calls[-1][0]}
    assert "Readable" in rows["page-ok"]["content"] and rows["page-locked"]["content"] == ""


def test_other_errors_still_fail(mod, monkeypatch):
    import requests

    def fake_get(url, params=None, headers=None, timeout=None):
        return FakeResponse(json_body={"object": "error", "code": "unauthorized", "message": "API token is invalid."}, status_code=401)

    install_fake_requests(monkeypatch, mod, get=fake_get)
    with pytest.raises(requests.HTTPError, match="invalid"):
        mod._walk_blocks("b", {"Authorization": "x"}, [])


def test_rate_limit_is_retried_with_retry_after(mod, monkeypatch):
    """Notion's 429 is waited out (Retry-After) and retried instead of failing the run."""
    calls, sleeps = [], []
    limited = FakeResponse(json_body={"object": "error", "code": "rate_limited", "message": "You have been rate limited."},
                           status_code=429)
    limited.headers = {"Retry-After": "2"}
    ok = FakeResponse(json_body={"results": [notion_block("paragraph", rich_text=["Hi"])], "has_more": False, "next_cursor": None})

    def fake_get(url, params=None, headers=None, timeout=None):
        calls.append(url)
        return limited if len(calls) < 3 else ok

    install_fake_requests(monkeypatch, mod, get=fake_get)
    monkeypatch.setattr(mod.time, "sleep", lambda s: sleeps.append(s))
    assert [b["type"] for b in mod._get_block_children("b", {})] == ["paragraph"]
    assert len(calls) == 3 and sleeps == [2.0, 2.0]
    assert mod._RETRY_STATS["retries"] >= 2


def test_rate_limit_gives_up_after_max_retries(mod, monkeypatch):
    import requests

    def fake_get(url, params=None, headers=None, timeout=None):
        return FakeResponse(json_body={"object": "error", "code": "rate_limited", "message": "slow down"}, status_code=429)

    install_fake_requests(monkeypatch, mod, get=fake_get)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    with pytest.raises(requests.HTTPError, match="429"):
        mod._get_block_children("b", {})


def test_waits_and_progress_show_in_the_run_log(mod, monkeypatch):
    """Rate-limit waits and page progress reach the Dagster run's log as they happen, not only at the end."""
    pages = [notion_page_obj(f"p{i}", title=f"Page {i}") for i in range(12)]
    first_block_call = []

    def fake_post(url, json=None, headers=None, timeout=None):
        return FakeResponse(json_body={"results": pages, "has_more": False, "next_cursor": None})

    def fake_get(url, params=None, headers=None, timeout=None):
        if "/databases/" in url:
            return FakeResponse(json_body=_database("db-1"))
        if not first_block_call:
            first_block_call.append(url)
            r = FakeResponse(json_body={"object": "error", "code": "rate_limited", "message": "slow down"}, status_code=429)
            r.headers = {"Retry-After": "1"}
            return r
        return FakeResponse(json_body={"results": [notion_block("paragraph", rich_text=["x"])], "has_more": False, "next_cursor": None})

    install_fake_requests(monkeypatch, mod, post=fake_post, get=fake_get)
    install_fake_dlt(monkeypatch, mod)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    instance = dg.DagsterInstance.ephemeral()
    asset_def = _build_component(mod, rate_limit_delay=0).build_defs(context=None).assets[0]
    result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()}, instance=instance)
    assert result.success
    msgs = [e.user_message for e in instance.all_logs(result.run_id)]
    assert any("rate limited (429)" in m and "waiting 1s" in m for m in msgs)
    progress = [m for m in msgs if m.startswith("Notion progress")]
    assert any(m.startswith("Notion progress: 10/12") for m in progress)
    assert any("12/12" in m and "waited out 1" in m for m in progress)


# --- incremental mode -------------------------------------------------------------------------------------------

def _incremental_env(mod, monkeypatch, tmp_path, pages, block_text):
    """Fake Notion database `db-1` with `pages`; records which pages' blocks were read."""
    read = []

    def fake_post(url, json=None, headers=None, timeout=None):
        return FakeResponse(json_body={"results": pages(), "has_more": False, "next_cursor": None})

    def fake_get(url, params=None, headers=None, timeout=None):
        if "/databases/" in url:
            return FakeResponse(json_body=_database("db-1"))
        page_id = url.split("/blocks/")[1].split("/")[0]
        read.append(page_id)
        return FakeResponse(json_body={"results": [notion_block("paragraph", rich_text=[block_text(page_id)])],
                                       "has_more": False, "next_cursor": None})

    install_fake_requests(monkeypatch, mod, post=fake_post, get=fake_get)
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    monkeypatch.setenv("NOTION_CACHE_URL", f"sqlite:///{(tmp_path / 'cache.db').as_posix()}")
    return read, fake_pipeline


def _page(pid, edited):
    p = notion_page_obj(pid, title=pid)
    p["last_edited_time"] = edited
    return p


def test_incremental_reads_only_new_and_edited_pages(mod, monkeypatch, tmp_path):
    import datetime as _dt
    monkeypatch.setattr(mod, "_SAME_MINUTE_SLACK_SECONDS", 0)  # exact timestamps in this test
    state = {"pages": [_page("a", "2026-01-01T00:00:00.000Z"), _page("b", "2026-01-01T00:00:00.000Z"),
                       _page("c", "2026-01-01T00:00:00.000Z")], "version": 1}
    read, fake_pipeline = _incremental_env(mod, monkeypatch, tmp_path, lambda: state["pages"],
                                           lambda pid: f"{pid} v{state['version']}")
    comp = _build_component(mod, rate_limit_delay=0, incremental_cache_url_env_var="NOTION_CACHE_URL")

    assert _materialize(comp).success
    assert sorted(read) == ["a", "b", "c"]  # first run reads everything

    read.clear()
    state["version"] = 2
    state["pages"] = [_page("a", "2026-01-01T00:00:00.000Z"),       # unchanged
                      _page("b", "2026-02-01T00:00:00.000Z"),       # edited
                      _page("d", "2026-02-01T00:00:00.000Z")]       # new; c was removed
    assert _materialize(comp).success
    assert sorted(read) == ["b", "d"]
    rows = {r["doc_id"]: r for r in fake_pipeline.run_calls[-1][0]}
    assert sorted(rows) == ["a", "b", "d"]                        # output: every current page, c dropped
    assert "a v1" in rows["a"]["content"] and "b v2" in rows["b"]["content"] and "d v2" in rows["d"]["content"]

    read.clear()
    assert _materialize(comp).success
    assert read == []                                             # nothing changed: no block reads at all


def test_incremental_rereads_pages_edited_in_the_minute_they_were_read(mod, monkeypatch, tmp_path):
    from datetime import datetime, timezone
    now_minute = datetime.now(timezone.utc).replace(second=0, microsecond=0).isoformat().replace("+00:00", ".000Z")
    read, _ = _incremental_env(mod, monkeypatch, tmp_path, lambda: [_page("a", now_minute)], lambda pid: pid)
    comp = _build_component(mod, rate_limit_delay=0, incremental_cache_url_env_var="NOTION_CACHE_URL")
    assert _materialize(comp).success and _materialize(comp).success
    assert read == ["a", "a"]  # same timestamp, but too close to when it was read to trust


def test_incremental_keeps_progress_when_a_run_fails(mod, monkeypatch, tmp_path):
    pages = [_page(f"p{i:02d}", "2026-01-01T00:00:00.000Z") for i in range(30)]
    read, _ = _incremental_env(mod, monkeypatch, tmp_path, lambda: pages, lambda pid: pid)
    real_render = mod._render_page_content

    def flaky(page_id, headers, skipped=None):
        if page_id == "p27":
            raise RuntimeError("boom")
        return real_render(page_id, headers, skipped)

    monkeypatch.setattr(mod, "_render_page_content", flaky)
    comp = _build_component(mod, rate_limit_delay=0, incremental_cache_url_env_var="NOTION_CACHE_URL")
    with pytest.raises(Exception):
        dg.materialize([comp.build_defs(context=None).assets[0]], resources={"io_manager": dg.InMemoryIOManager()})
    monkeypatch.setattr(mod, "_render_page_content", real_render)
    monkeypatch.setattr(mod, "_SAME_MINUTE_SLACK_SECONDS", 0)
    read.clear()
    assert _materialize(comp).success
    assert sorted(read) == ["p25", "p26", "p27", "p28", "p29"]  # the first 25 were saved before the failure


def test_incremental_rejects_page_tree_mode(mod):
    with pytest.raises(Exception, match="database_id or search_shared"):
        mod.NotionDocumentsComponent(asset_name="x", api_key_env_var="K", root_page_ids="abc",
                                     incremental_cache_url_env_var="NOTION_CACHE_URL")


def test_incremental_cache_table_is_validated(mod):
    with pytest.raises(Exception, match="must be a table name"):
        mod.NotionDocumentsComponent(asset_name="x", api_key_env_var="K", database_id="d",
                                     incremental_cache_url_env_var="U", incremental_cache_table="x; drop table y")


def test_postgres_url_uses_installed_driver(mod):
    url = mod._normalize_sqlalchemy_url("postgres://u:p@h/db")
    assert url.startswith("postgresql")
    assert mod._normalize_sqlalchemy_url("sqlite:///x.db") == "sqlite:///x.db"


# --- search_shared mode -----------------------------------------------------------------

def test_search_shared_counts_as_the_one_source_and_rejects_a_second(mod):
    assert mod.NotionDocumentsComponent(asset_name="test_asset", search_shared=True).search_shared
    with pytest.raises(pydantic.ValidationError, match="search_shared"):
        mod.NotionDocumentsComponent(asset_name="test_asset", search_shared=True, database_id="db-1")


def test_search_shared_reads_every_shared_page_across_search_pages(mod, monkeypatch):
    """POST /v1/search filtered to pages, paginated; trashed pages are skipped; each page's blocks are walked."""
    p1, p2, gone = notion_page_obj("page-1", title="Handbook"), notion_page_obj("page-2", title="SLA"), notion_page_obj("page-3", title="Old")
    gone["in_trash"] = True
    bodies = []

    def fake_post(url, json=None, headers=None, timeout=None):
        assert url.endswith("/search")
        assert json["filter"] == {"property": "object", "value": "page"}
        bodies.append(dict(json))
        if "start_cursor" not in json:
            return FakeResponse(json_body={"results": [p1, gone], "has_more": True, "next_cursor": "c2"})
        assert json["start_cursor"] == "c2"
        return FakeResponse(json_body={"results": [p2], "has_more": False, "next_cursor": None})

    def fake_get(url, params=None, headers=None, timeout=None):
        page_id = url.split("/blocks/")[1].split("/children")[0]
        text = {"page-1": "Handbook body", "page-2": "SLA body"}[page_id]
        return FakeResponse(json_body={"results": [notion_block("paragraph", rich_text=[text])], "has_more": False, "next_cursor": None})

    install_fake_requests(monkeypatch, mod, post=fake_post, get=fake_get)
    fake_pipeline = install_fake_dlt(monkeypatch, mod)
    component = _build_component(mod, database_id=None, search_shared=True, rate_limit_delay=0)
    assert _materialize(component).success
    rows = list(fake_pipeline.run_calls[-1][0])
    assert [r["title"] for r in rows] == ["Handbook", "SLA"]
    assert "SLA body" in rows[1]["content"]
    assert len(bodies) == 2


# --- pool / partition row filter ------------------------------------------------------

def test_pool_reaches_the_asset_definition(mod):
    assert _build_component(mod, pool="notion-pool").build_defs(context=None).assets[0].op.pool == "notion-pool"
    assert _build_component(mod).build_defs(context=None).assets[0].op.pool is None


def test_partition_date_column_keeps_only_the_partitions_pages(mod, monkeypatch):
    import pandas as pd

    pages = [notion_page_obj("page-1", last_edited_time="2024-01-02T10:00:00.000Z"),
             notion_page_obj("page-2", last_edited_time="2024-01-03T10:00:00.000Z")]
    _route_requests(monkeypatch, mod, db_pages={"db-1": pages}, blocks_children={"page-1": [], "page-2": []})
    back = pd.DataFrame({"doc_id": ["page-1", "page-2"], "updated_at": ["2024-01-02T10:00:00Z", "2024-01-03T10:00:00Z"]})
    install_fake_dlt(monkeypatch, mod, table_rows={"pages": back})
    component = _build_component(mod, rate_limit_delay=0, partition_type="daily", partition_start="2024-01-01",
                                 partition_date_column="updated_at")
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize([asset_def], partition_key="2024-01-03", resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    assert result.output_for_node("test_asset")["doc_id"].tolist() == ["page-2"]


def test_partition_static_column_keeps_only_the_partitions_pages(mod, monkeypatch):
    import pandas as pd

    pages = [notion_page_obj("page-1"), notion_page_obj("page-2")]
    _route_requests(monkeypatch, mod, db_pages={"db-1": pages}, blocks_children={"page-1": [], "page-2": []})
    back = pd.DataFrame({"doc_id": ["page-1", "page-2"], "space": ["eng", "ops"], "updated_at": ["2024-01-01", "2024-01-01"]})
    install_fake_dlt(monkeypatch, mod, table_rows={"pages": back})
    component = _build_component(mod, rate_limit_delay=0, partition_type="static", partition_values="eng,ops",
                                 partition_static_column="space")
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize([asset_def], partition_key="ops", resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    assert result.output_for_node("test_asset")["doc_id"].tolist() == ["page-2"]
