# External brief: keep the goal out of the YAML

The pipeline definition (`pipeline.yaml`) says *how* the work gets done. The brief (`briefs/campaign_brief.md`) says *what* to do this time. Keeping them apart means:

- The people who own the brief (marketing, a trader, a hiring manager) edit a document, not Dagster YAML, and don't need a deploy to change it.
- The same pipeline runs against many briefs: one file per campaign, per day or per job opening.
- The brief shows up in the run's metadata (`source_path` / `source_url`), so you can see which version of it produced which output.

```
briefs/campaign_brief.md
         │   source: {kind: file}
         ▼
   ┌──────────┐      ┌────────────────┐
   │ strategy │ ───▶ │ linkedin_posts │ ◀── brief: {from: source}
   └──────────┘      └────────────────┘     (the brief again, for its "off limits" rules)
```

`{from: source}` is how any step gets the original brief back as a named input, even after earlier steps have rewritten it.

## Where the brief can live

Change only the `source:` block; the steps stay the same.

**A file, one per day or per item.** With `partition_type: daily`, each day's run reads its own brief, and a backfill re-reads the brief that was in force on that day:

```yaml
partition_type: daily
partition_start: "2026-01-01"
source:
  kind: file
  path: briefs/{partition_key}.md
```

**One standing brief for a partitioned pipeline.** For example, a trading goal that every day's run should read. Set `full_read_per_partition: true` to say the shared file is intended, which silences the load-time warning:

```yaml
source:
  kind: file
  path: briefs/trading_goal.md
  full_read_per_partition: true
```

**A document someone edits in a browser.** Any URL that returns text works: a raw GitHub file, a published Google Doc (`.../export?format=txt`), or a Notion or Confluence export endpoint. Put tokens in `headers_env`, never in the YAML:

```yaml
source:
  kind: url
  url: https://raw.githubusercontent.com/acme/briefs/main/campaigns/enterprise_q1.md
  headers_env: {Authorization: GITHUB_BRIEFS_AUTH}   # env var holds "Bearer ghp_..."
```

**A row in a table.** For example, a `briefs` table that a form or an internal tool writes to:

```yaml
source:
  kind: database
  database_url_env_var: BRIEFS_DB_URL
  query: "SELECT title, goal, constraints FROM briefs WHERE campaign_id = {partition_key}"
```

**Another Dagster asset.** Use this when the brief is itself computed, for example from ingested Jira tickets or a CRM export: `source: {kind: upstream_asset, upstream_asset_key: todays_brief}`. The brief asset then appears as a parent in the asset graph.

## Run it

```bash
export OPENAI_API_KEY=...
dg launch --assets 'campaign_strategy,campaign_linkedin_posts'
```

The outputs land in `out/campaign/`. Edit the brief, re-materialize, and compare.
