"""Mark the components that really ran as `validation.level: live` in manifest.json (the "Live OK" badge on the site).

Reads what Dagster recorded, so nobody has to remember to do it after a test:

    python tools/live_from_runs.py PROJECT [PROJECT ...]          # projects with a run history on this computer
    python tools/live_from_runs.py --made made.json PROJECT ...   # the code of a deployment, and when its assets were made
    ... --write                                                   # change manifest.json (without it: only show)

`made.json` is {"asset/key": {"at": seconds, "ok": true}, ...}, e.g. from the `assetsLatestInfo` query of Dagster+.

What counts: an asset named in the component's own settings (`asset_name`) was materialized, or a sensor or schedule of
that name started a run that succeeded. A check, a resource or a tool server isn't proven by that, so those are left to
people. Settings that point to this computer or to a stand-in don't count either. Nothing is ever lowered.
"""
import argparse
import datetime
import json
import os
import re
import sqlite3
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
_STAND_IN = re.compile(r"127\.0\.0\.1|localhost|\bmock|\bfake|\bstub", re.I)
_SKIP = {"node_modules", "site-packages"}
LOCAL = "Ran for real in a Dagster project: the run succeeded with real files and real services (read from its run history)."
DEPLOYED = "Ran for real in a project deployed on Dagster+."


def _rows(db: Path, query: str) -> list:
    try:
        con = sqlite3.connect(f"{db.resolve().as_uri()}?mode=ro", uri=True, timeout=3)
        try:
            return con.execute(query).fetchall()
        finally:
            con.close()
    except sqlite3.Error:
        return []


def history(project: Path) -> tuple[dict[str, str], dict[str, str]]:
    """({asset: day it was last made}, {sensor or schedule: day it last started a run that succeeded})."""
    made: dict[str, str] = {}
    started: dict[str, str] = {}
    for home in {p.parent for p in [*project.glob("*/history"), *project.glob("history")] if p.is_dir()}:
        for db in (home / "history" / "runs").glob("*.db"):
            for key, at in _rows(db, "select asset_key, timestamp from event_logs where dagster_event_type = 'ASSET_MATERIALIZATION'"):
                if key:
                    name = "/".join(json.loads(key)) if key.startswith("[") else key
                    made[name] = max(made.get(name, ""), str(at)[:10])
        for name, at in _rows(home / "history" / "runs.db", "select t.value, r.create_timestamp from run_tags t join runs r on r.run_id = t.run_id "
                              "where r.status = 'SUCCESS' and t.key in ('dagster/sensor_name', 'dagster/schedule_name')"):
            started[name] = max(started.get(name, ""), str(at)[:10])
    return made, started


def _steps(project: Path):
    for folder, inside, files in os.walk(project):
        inside[:] = [d for d in inside if d not in _SKIP and not d.startswith(".")]
        if "defs.yaml" in files:
            yield Path(folder) / "defs.yaml"


def proven(project: Path, made: dict[str, str], started: dict[str, str], by_type: dict[str, str]) -> dict[str, str]:
    """{component id: the last day it ran}."""
    out: dict[str, str] = {}
    for file in _steps(project):
        try:
            docs = [d for d in yaml.safe_load_all(file.read_text(encoding="utf-8")) if isinstance(d, dict)]
        except (OSError, yaml.YAMLError):
            continue
        for doc in docs:
            settings, component = doc.get("attributes") or {}, by_type.get(str(doc.get("type", "")).split(".")[-1])
            if not component or not isinstance(settings, dict) or _STAND_IN.search(json.dumps(settings, default=str)):
                continue
            days = [made.get(str(settings.get("asset_name", "")).replace(".", "/"))]
            days += [started.get(str(settings.get(k))) for k in ("sensor_name", "schedule_name")]
            if day := max((d for d in days if d), default=None):
                out[component] = max(out.get(component, ""), day)
    return out


def mark(components: list[dict], days: dict[str, str], evidence: str) -> list[str]:
    """Raises the level of what ran, and moves the date of what was live already. Returns the ids that are new."""
    new = []
    for c in components:
        if not (day := days.get(c["id"])):
            continue
        was = c.get("validation") or {}
        if was.get("level") != "live":
            new.append(c["id"])
            c["validation"] = {"level": "live", "evidence": evidence, "last_validated": day}
        elif day > (was.get("last_validated") or ""):
            c["validation"] = {**was, "last_validated": day}
    return new


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("projects", nargs="+", type=Path)
    parser.add_argument("--made", type=Path)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    path = ROOT / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    by_type: dict[str, str] = {}
    for c in manifest["components"]:
        by_type.setdefault(c["component_type"].split(".")[-1], c["id"])
    given = None
    if args.made:
        found = json.loads(args.made.read_text(encoding="utf-8"))
        given = {k: datetime.date.fromtimestamp(v["at"]).isoformat() for k, v in found.get("assets", found).items() if v.get("at")}
    days: dict[str, str] = {}
    for project in args.projects:
        made, started = (given, {}) if given is not None else history(project)
        for component, day in proven(project, made, started, by_type).items():
            days[component] = max(days.get(component, ""), day)
    new = mark(manifest["components"], days, DEPLOYED if args.made else LOCAL)
    print(f"{len(days)} components ran for real; {len(new)} weren't marked live yet:")
    for component in new:
        print(f"  {component}  {days[component]}")
    if args.write:
        path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
