"""The box on the map names the server it describes, so Dagster shows that as what it uses."""
from .conftest import load_component_module


def test_box_names_its_server():
    mod = load_component_module()

    def used(**kw):
        return mod.KnowledgeGraphCaptureServerComponent(graph_name="g", resource_key="look_up", **kw).build_defs(None).assets[0].required_resource_keys - {"io_manager"}

    assert used() == {"look_up"}
    assert used(mcp_server_resource_key="docs_search_mcp") == {"docs_search_mcp"}
