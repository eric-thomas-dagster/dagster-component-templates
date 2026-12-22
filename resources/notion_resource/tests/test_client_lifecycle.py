"""The convenience methods reuse ONE notion_client.Client per resource instance and close it
at teardown; get_client() still returns a new, caller-owned client."""
import dagster as dg


def _materialize(mod, body):
    @dg.asset
    def uses_notion(notion: mod.NotionResource):
        body(notion)

    return dg.materialize([uses_notion], resources={"notion": mod.NotionResource(token="t")}, raise_on_error=False)


def test_convenience_methods_reuse_one_client(mod, fake_notion):
    r = mod.NotionResource(token="t")
    r.get_page("p1")
    r.whoami()
    r.list_users()
    r.search("x")
    assert len(fake_notion.instances) == 1
    client = fake_notion.instances[0]
    assert client.auth == "t"
    client.pages.retrieve.assert_called_once_with(page_id="p1")
    client.close.assert_not_called()


def test_iter_generator_uses_the_shared_client(mod, fake_notion):
    r = mod.NotionResource(token="t")
    r.get_page("p1")
    fake_notion.instances[0].search.return_value = {"results": [{"id": 1}, {"id": 2}], "has_more": False}
    assert [x["id"] for x in r.iter_search("q")] == [1, 2]
    assert len(fake_notion.instances) == 1


def test_get_client_still_returns_a_new_client(mod, fake_notion):
    r = mod.NotionResource(token="t")
    r.get_page("p1")
    assert r.get_client() is not fake_notion.instances[0]


def test_client_closed_after_a_successful_run(mod, fake_notion):
    assert _materialize(mod, lambda n: (n.get_page("p"), n.whoami())).success
    assert len(fake_notion.instances) == 1
    fake_notion.instances[0].close.assert_called_once_with()


def test_client_closed_when_the_asset_fails(mod, fake_notion):
    def body(n):
        n.get_page("p")
        raise RuntimeError("boom")

    assert not _materialize(mod, body).success
    fake_notion.instances[0].close.assert_called_once_with()


def test_teardown_is_a_noop_when_nothing_ran(mod, fake_notion):
    assert _materialize(mod, lambda n: None).success
    assert fake_notion.instances == []


def test_teardown_never_raises_if_close_fails(mod, fake_notion):
    def body(n):
        n.get_page("p")
        fake_notion.instances[0].close.side_effect = RuntimeError("close failed")

    assert _materialize(mod, body).success
