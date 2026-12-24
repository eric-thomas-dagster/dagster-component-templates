"""Every setting that names a connection says which connections fit (`x-dagster-resource-type`), so a form can offer a Slack
step the project's Slack connections and nothing else. A setting that is this component's own name is plain text instead."""
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
MANIFEST = json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))["components"]
CLASSES = {c["component_type"].rsplit(".", 1)[-1].removesuffix("Component") for c in MANIFEST}
# These take several unrelated kinds of object, so no list would be right.
ANY = {("enhanced_data_quality_checks", "database_resource_key"), ("seed_data_asset", "sql_resource_key")}


def _fields():
    for c in MANIFEST:
        path = ROOT / c["path"] / "schema.json"
        if c["category"] == "resource" or not path.exists():
            continue
        for name, field in (json.loads(path.read_text(encoding="utf-8")).get("attributes") or {}).items():
            if name.endswith("resource_key") and field.get("type") != "object" and (c["id"], name) not in ANY:
                yield pytest.param(field, id=f"{c['id']}.{name}")


@pytest.mark.parametrize("field", _fields())
def test_says_which_connections_fit(field):
    if field.get("ui:widget") == "text":  # the component's own name
        return
    assert "x-dagster-resource-type" in field, (
        "Add \"x-dagster-resource-type\": [\"SlackResource\"] (the connection's class without 'Component'), [] when only a "
        "resource written in Python fits, or \"ui:widget\": \"text\" when this is the component's own name."
    )
    assert set(field["x-dagster-resource-type"]) <= CLASSES
