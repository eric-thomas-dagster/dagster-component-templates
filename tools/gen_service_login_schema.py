"""Writes resources/service_login_resource/schema.json: which services exist, and which settings each one needs, follow from the
steps that take a service login. Run it after adding such a step (tests/test_service_login.py checks that it is up to date)."""
import ast
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
HERE = ROOT / "resources" / "service_login_resource"
WORDS = {"api": "API", "id": "ID", "lwa": "LWA", "dsn": "DSN", "hec": "HEC", "url": "URL", "jwt": "JWT", "aws": "AWS", "mcd": "MCD", "hf": "Hugging Face"}
LABELS = {"base_url": "Address", "base_url_env_var": "Address (environment variable)", "account": "Account", "region": "Region",
          "tenant_id_env_var": "Tenant ID", "client_id_env_var": "Client ID", "secret_env_var": "Secret", "refresh_token_env_var": "Refresh token",
          "username_env_var": "User name", "password_env_var": "Password"}


def steps():
    """(component folder, service, {its setting: the login's}) for each step that takes a service login."""
    for c in json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))["components"]:
        file = ROOT / c["path"] / "component.py"
        text = file.read_text(encoding="utf-8") if file.exists() else ""
        line = next((x for x in text.splitlines() if x.strip().startswith("self = _use_connection(") and "service=" in x), None)
        if line:
            call = ast.parse(line.strip()).body[0].value
            yield c["path"], next(ast.literal_eval(k.value) for k in call.keywords if k.arg == "service"), ast.literal_eval(call.args[2])


def label(setting: str) -> str:
    """client_secret_env_var -> Client secret"""
    words = [WORDS.get(w, w) for w in setting.removesuffix("_var").removesuffix("_env").split("_")]
    return " ".join([words[0][:1].upper() + words[0][1:], *words[1:]])


def schema() -> dict:
    needs, labels = {}, {}
    for _path, service, settings in steps():
        for mine, theirs in settings.items():
            theirs = theirs.lstrip("$")
            needs.setdefault(theirs, set()).add(service)
            if theirs in ("secret_env_var", "account", "client_id_env_var", "refresh_token_env_var"):
                labels.setdefault(theirs, {}).setdefault(service, label(mine))
    tree = ast.parse((HERE / "component.py").read_text(encoding="utf-8"))
    cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name.endswith("Component"))
    attributes = {}
    for field in (n for n in cls.body if isinstance(n, ast.AnnAssign)):
        name, call = field.target.id, field.value
        words = {k.arg: ast.literal_eval(k.value) for k in call.keywords}
        entry = {"type": "string", "label": LABELS.get(name, name.replace("_", " ").capitalize()),
                 "description": words.get("description") or ast.literal_eval(call.args[0]), "required": name == "service"}
        if name == "resource_key":
            entry.update(label="Name", default=words["default"])
        elif name == "service":
            entry["enum"] = sorted(set().union(*needs.values()), key=str.lower)
        else:
            entry["default"] = None
            if name.endswith("_env_var"):
                entry["ui:widget"] = "env_var"
            entry["x-dagster-visible-when"] = {"field": "service", "values": sorted(needs[name], key=str.lower)}
            if name in labels:
                entry["x-dagster-label-by"] = {"field": "service", "labels": dict(sorted(labels[name].items(), key=lambda x: x[0].lower()))}
        attributes[name] = entry
    return {
        "component_type": "dagster_community_components.ServiceLoginResourceComponent",
        "name": "Service Login",
        "description": "A login for one service, set up once and shared by every step that uses that service. For services without a connection type of their own.",
        "summary": "Set up a login once for services such as PayPal, Zoom, Jenkins or Hugging Face.",
        "category": "resource",
        "icon": "KeyRound",
        "x-dagster-io": {},
        "x-dagster-provides": ["service_login_resource"],
        "attributes": attributes,
        "tags": ["resource", "connection", "login", "api-key", "oauth2"],
    }


if __name__ == "__main__":
    (HERE / "schema.json").write_text(json.dumps(schema(), indent=2, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n")
