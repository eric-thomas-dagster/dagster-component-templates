# Validation Metadata Convention

## Consumers

These read `manifest.json[].validation.level`:

- The catalog site at <https://dagster-component-ui.vercel.app/> renders
  a "Trust & feedback" section per component from it.
- `dagster-community-components-cli`: `dagster-component search --json`
  emits it as `validation_level`, and the migration skills'
  `provider_coverage.py` prints it next to each registry match in its
  coverage report. Both pass the string through verbatim (no mapping,
  no allow-list), so whatever level a component carries is what a
  migration session sees.

None of them gate on it. `validation:` is a signal for humans and
planning agents, not a runtime gate. If you want it to gate
installation, add a filter to your installer of choice.

## Manifest field

Add a `validation` block to the component's manifest entry:

```json
{
  "id": "my_component",
  "validation": {
    "level": "live",
    "evidence": "https://github.com/.../examples/my_demo.md",
    "last_validated": "2026-05-06"
  }
}
```

## Levels

Every value in use, strongest first. `live`, `infra`, `unit`,
`component_only`, `code` and `unverified` are the canonical set; use
one of those for new entries.

| Level | Meaning |
|---|---|
| `live` | Validated end-to-end against the real external system (a real account, workspace or production-shape service with real credentials). The gold standard: a specific demo / walkthrough ran the component against the real backend and got the expected result. |
| `infra` | Validated end-to-end against a real running instance of the *same kind* of system, self-hosted or local, rather than the vendor's hosted service: e.g. a Docker container of the database / server (ArangoDB, NiFi, Presto, Samba, Hadoop), or a real local protocol server (pyftpdlib FTP, `http.server`). The real client library and wire protocol are exercised; nothing at the library boundary is mocked. Not validated against the live hosted product. |
| `unit` | The component's own `tests/` run it through `dg.materialize` / `build_defs` with the external service faked (stub modules, recording fakes, `memory://` filesystems, patched subprocess). Behaviour of the component's logic is tested; the real service is not involved. `evidence` should point at the test file. |
| `component_only` | The component was built and its own tests pass (typically against a local fake HTTP server implementing the documented API), but nothing beyond the component itself was exercised: no real backend, no end-to-end demo. Used for vendor integrations whose API was read from the vendor's docs. Roughly the same bar as `unit`; set `evidence` if you can. |
| `code` | Compile-validated: imports, passes `dg check defs` / L1 manifest validation, follows the SDK/API spec, but never run end-to-end. |
| `unverified` | Explicitly not validated: the author is flagging that the existing tests mock the external library at its boundary so heavily that they say little about real behaviour (e.g. the CDC monitors, whose replication / LogMiner streams are mocked). `evidence` says what is missing. Omitting `validation` entirely also means unverified. |

Legacy spellings still present in the manifest (treat as aliases, don't
use for new entries): `tested` and `unit_tested` mean `unit`.

When you're building a component, default to omitting `validation`
(unverified). Only set it when you genuinely meet the bar.

## Keeping `live` up to date

Dagster already records what ran, so read it from there after testing in
a real project, instead of editing entries by hand:

```bash
python tools/live_from_runs.py ~/projects/my_project          # shows what would change
python tools/live_from_runs.py ~/projects/my_project --write  # changes manifest.json
```

For a deployment, pass its code and `--made` (when each asset was last
made; see the tool's help). It never lowers a level. Resources, tool
servers and checks aren't proven by an asset run, so set those by hand
once you have seen them work.

## Evidence URL

Point at a walkthrough doc (`examples/<demo>.md`) or a README section
that demonstrates validation. The web UI will render this as a clickable
link in the trust section.

## Examples

```json
// Validated end-to-end against a live Azure subscription
{
  "id": "azure_data_factory",
  "validation": {
    "level": "live",
    "evidence": "https://raw.githubusercontent.com/eric-thomas-dagster/dagster-community-components-cli/main/examples/azure_data_factory.md",
    "last_validated": "2026-05-06"
  }
}

// Validated against synthetic data in a local demo
{
  "id": "scd_type_2",
  "validation": {
    "level": "live",
    "evidence": "https://raw.githubusercontent.com/eric-thomas-dagster/dagster-community-components-cli/main/examples/scd_type_2.md",
    "last_validated": "2026-05-06"
  }
}

// Code-validated only — built from the API spec, not yet run
{
  "id": "azure_openai_resource",
  "validation": {
    "level": "code",
    "evidence": "https://raw.githubusercontent.com/eric-thomas-dagster/dagster-component-templates/main/resources/azure_openai_resource/README.md",
    "last_validated": "2026-05-06"
  }
}
```

## Web UI rendering (separate work)

The Vercel-deployed UI repo needs to read this field and render
something useful — e.g.:
- Green "✓ Validated live (2026-05-06)" badge with link to evidence
- Yellow "Validated against infrastructure" badge
- Gray "Code-validated" badge with caveat
- Default "Unverified" when the field is missing

That repo update is separate from this convention. This file documents
the producer side.

## Counts at last update

As of 2027-01-01 (1,682 entries): `live` 817, `code` 642, `unit` 33,
`component_only` 11, `infra` 3, `unverified` 1, no `validation` block (unverified) 175. Regenerate
these counts with:

```bash
python3 -c "import json; d=json.load(open('manifest.json'));
from collections import Counter;
print(Counter((c.get('validation') or {}).get('level','unverified')
              for c in d['components']))"
```
