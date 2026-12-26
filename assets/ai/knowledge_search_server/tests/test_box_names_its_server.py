"""The box on the map names the server it describes, so Dagster shows that as what it uses."""


def test_box_names_its_server(mod):
    def used(**kw):
        return mod.KnowledgeSearchServerComponent(collection_name="kb", resource_key="look_up", **kw).build_defs(None).assets[0].required_resource_keys - {"io_manager"}

    assert used() == {"look_up"}
    assert used(mcp_server_resource_key="docs_search_mcp") == {"docs_search_mcp"}
