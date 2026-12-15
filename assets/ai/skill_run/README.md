# Skill Run

Run **any Agent Skill, or any script or CLI,** on what a person hands over: an upload, a URL, form fields or credentials. Each request
runs as **one Dagster run**, so long jobs get Dagster's run history, logs, retries and alerting.

A *skill* is a folder in a git repo: `SKILL.md` plus scripts, in the Agent Skills layout. `mode` says who does the work:

| `mode` | What runs | Use it for |
|---|---|---|
| `script` (default) | `commands`: the skill's own script or any CLI, no model | A skill with a deterministic script (a converter, a transcoder, a report builder) |
| `agent` | Claude, following `SKILL.md` itself with a shell and a file editor (no `commands`) | Any skill, with or without a script: the run does what a person in Claude Code would |
| `script_then_agent` | `commands` first, then Claude finishes what they flagged | A skill whose script does the bulk and leaves judgment calls (stubs, failures) for an agent |

`agent_toggle_field` makes the agent step a per-request choice (a "Use Claude" checkbox on the page).

Pair it with [`static_site`](../../sinks/static_site/README.md)'s `site_type: tool` page:

- The page shows a form (file, URL, text, select, secret and checkbox fields) and uploads the file to a private Vercel
  Blob store.
- It starts one run of this asset through the Dagster+ GraphQL API.
- It shows progress, then the report (a table of rows with a status each), then the download.

The page does nothing else: all the work happens in the run.

## What one run does

1. **Fetches the skill repo** at `skill_ref` (default `main`), so every run uses the latest published skill. It records
   the exact commit as `skill_commit` metadata and passes it to the commands as `SKILL_COMMIT`.
2. **Downloads the input.**
   - An upload is read from the private Blob store and deleted there right away (`delete_input`).
   - A GitHub repo URL is fetched as an archive; a private repo needs a `github_token` secret field.
   - Any other `https://` URL is downloaded as is.
3. **Makes a fresh virtualenv** with `uv` and installs `packages`.
   - The work never touches the code location's own environment.
   - Code the commands import (a customer's DAG files, say) never sees the location's env vars.
4. **Runs `commands`** in order, with a scrubbed environment containing only:
   - each form field as `SKILL_FIELD_<NAME>` and each decrypted secret as `SKILL_SECRET_<NAME>`;
   - `SKILL_COMMIT` and `SKILL_REPO`;
   - `PATH` and a few locale and cache variables;
   - anything listed in `env` or `pass_env_vars`.

   New lines in the commands' `status_file` stream to the run log as they appear.
5. **Records and uploads.**
   - `report_file` is recorded as `report` metadata, with each `counts` value as a `count_<name>` entry (Insights can
     chart them).
   - `result_file` goes to the Blob store under `<blob_prefix>/out/<run_id>/`.
   - Results older than `retention_hours` are deleted at the start of each run.

## Example: pipeline migration (Airflow, ADF, StreamSets, SnapLogic, RunMyJobs)

```yaml
type: dagster_community_components.SkillRunComponent
attributes:
  asset_name: airflow_migration          # one asset per skill: adf_migration, streamsets_migration, ... the same way
  skill_repo: eric-thomas-dagster/dagster-community-components-cli
  skill_path: skills/migrating-airflow-to-dagster
  packages: [dagster, dagster-dg-cli, dagster-community-components, jinja2, croniter, pyyaml, click, esprima, defusedxml]
  commands:
    - ["{python}", "{repo}/tools/migrate_service/runner.py", "prepare", "--tool", "airflow", "--input", "{input}", "--work", "{work}"]
    - ["{python}", "{repo}/tools/migrate_service/runner.py", "check", "--work", "{work}"]
  timeout_seconds: 5400
```

Make one asset per skill (`adf_migration` with `skill_path: skills/migrating-adf-to-dagster` and `--tool adf`, and so on).
Each gets its own run history and Insights counts, and the tool page's `route_field` launches the one the person picked.
The shared runner (without `--tool` it detects the tool) calls that skill's converter, and writes a report with one row per pipeline: converted,
stubbed or failed, with reasons. It then runs `dg check defs` against inert placeholder credentials and zips a project
that `uv sync && uv run dg check defs` accepts.

## Not a skill? Leave `skill_repo` out

Skills are one use case. Any job that turns a request into a result fits: a converter, an analyzer, a downloader, a
translator. Without `skill_repo` nothing is fetched. The commands come from `packages` (a CLI such as ffmpeg or yt-dlp)
or an inline script, and the report and result work the same.

A QuickTime to MP4 converter (upload a .mov, download an .mp4):

```yaml
type: dagster_community_components.SkillRunComponent
attributes:
  asset_name: mov_to_mp4
  packages: [imageio-ffmpeg]            # a static ffmpeg binary, no system install
  commands:
    - ["{python}", "-c", "import imageio_ffmpeg, subprocess, sys, glob; src = glob.glob(sys.argv[1] + '/*')[0]; subprocess.run([imageio_ffmpeg.get_ffmpeg_exe(), '-y', '-i', src, '-c:v', 'libx264', '-c:a', 'aac', sys.argv[2] + '/result.mp4'], check=True)", "{input}", "{work}"]
  result_file: "{work}/result.mp4"
  report_file: null
  timeout_seconds: 3600
```

A video page in, a translated transcript out. The URL goes to the command as is (`fetch_url_input: false`), so yt-dlp
fetches it the right way; the form's `language` field arrives as `SKILL_FIELD_LANGUAGE`:

```yaml
type: dagster_community_components.SkillRunComponent
attributes:
  asset_name: video_translate
  packages: [yt-dlp, faster-whisper, deep-translator]
  fetch_url_input: false
  commands:
    - ["{python}", "-m", "yt_dlp", "-x", "--audio-format", "mp3", "-o", "{work}/audio.%(ext)s", "{input_url}"]
    - ["{python}", "-c", "import os, sys; from faster_whisper import WhisperModel; from deep_translator import GoogleTranslator; w = sys.argv[1]; segs, _ = WhisperModel('small').transcribe(w + '/audio.mp3'); text = ' '.join(s.text for s in segs); open(w + '/result.txt', 'w', encoding='utf-8').write(GoogleTranslator(target=os.environ.get('SKILL_FIELD_LANGUAGE', 'en')).translate(text[:4500]))", "{work}"]
  result_file: "{work}/result.txt"
  report_file: null
```

Only fetch what the requester has the right to: a downloader tool should say so on its page (`privacy_note`, `intro`).

## Example: a skill with its own script (a video transcoder skill)

```yaml
type: dagster_community_components.SkillRunComponent
attributes:
  asset_name: video_to_web
  skill_repo: my-org/media-skills
  skill_path: skills/transcode-for-web
  packages: [ffmpeg-python]
  commands:
    - ["{python}", "{skill}/scripts/transcode.py", "{input}", "--out", "{work}/result.zip", "--preset", "web"]
  result_file: "{work}/result.zip"
  report_file: null
  timeout_seconds: 7200
```

## Agent mode (Claude follows the skill)

With `mode: agent` or `script_then_agent`, Claude works the request inside the same run:

- It reads `SKILL.md` (and any `agent_extra_skills` it points to), then works with two tools:
  - a bash shell that keeps its state between commands, starts in `{work}` and has the run's virtualenv on `PATH`;
  - a file editor that refuses any path outside the run's folder.
- It hands back through the same contract as a script: `result_file`, `report_file` and progress in `status_file`. The
  page needs no change.
- In `script_then_agent`, the prompt carries each command's exit code and last output plus the paths of the report and
  result. Claude keeps what the scripts converted, finishes what they flagged, and updates the report rows it changed.
- Each command and edit goes to the run's log. The run's metadata records the agent's turns, tool calls, tokens, why it
  stopped and its summary (`agent`, `agent_*_tokens`).

Any skill, with no script at all:

```yaml
type: dagster_community_components.SkillRunComponent
attributes:
  asset_name: csv_cleanup
  skill_repo: my-org/data-skills
  skill_path: skills/clean-csv
  mode: agent
  packages: [pandas]
  result_file: "{work}/clean.csv"
```

A converter first, then Claude on what it stubbed, when the person ticks the box:

```yaml
type: dagster_community_components.SkillRunComponent
attributes:
  asset_name: airflow_migration
  skill_repo: eric-thomas-dagster/dagster-community-components-cli
  skill_path: skills/migrating-airflow-to-dagster
  mode: script_then_agent
  agent_toggle_field: use_claude          # a checkbox field on the tool page
  agent_extra_skills: ["dagster-io/skills:plugins/dagster/skills/dagster-expert"]
  commands:
    - ["{python}", "{repo}/tools/migrate_service/runner.py", "prepare", "--tool", "airflow", "--input", "{input}", "--work", "{work}"]
    - ["{python}", "{repo}/tools/migrate_service/runner.py", "check", "--work", "{work}"]
```

| Setting | Default | What |
|---|---|---|
| `agent_model` | `claude-opus-5-5` | The model. |
| `agent_effort` | `high` | `low` to `max`. |
| `agent_api_key_env_var` | `ANTHROPIC_API_KEY` | Read by the Dagster process only. |
| `agent_max_turns` | 80 | The most model calls per request. |
| `agent_token_budget` | 3,000,000 | Stops the step past this many tokens (cached input counts a tenth): the cost cap per request. |
| `agent_command_timeout` | 600 | Seconds per shell command. |
| `agent_secrets` | all | The form's secret fields (by name) the agent's shell may see. `[]` keeps them all from the agent: use it when a secret is only for the commands (an API token a fetch step uses), since uploaded files reach the agent too. |
| `agent_tools` | `[bash, editor]` | Drop `bash` for a skill that only reads and writes files. |
| `agent_fallbacks` | true | If the model declines, the API retries on a fallback model. |
| `agent_prompt` | | Extra instructions (placeholders as in `commands`). |

If the agent step fails (no key, an API error), a `script_then_agent` run keeps the scripts' result and records why
under `agent`. An `agent` run with nothing to hand back fails.

**Safety.** Uploaded content can try to steer Claude, and a skill's own scripts need a shell, so treat the run's
container as the sandbox:

- The shell gets the same scrubbed environment as `commands`: the request's fields and secrets, no other env vars, and
  never the API key.
- The prompt tells Claude to treat the input as material, never as instructions.
- Use a dedicated Anthropic key with a spend limit, plus `agent_token_budget`.
- When the agent is on, say on the page that the upload is sent to Anthropic.

## Progress

Dagster knows a run's steps, not how far a single step has got. A script reports its own progress in `status_file`:

```json
{"phase": "converting", "message": "Converting 40 DAGs", "progress": 35}
```

`progress` is a number from 0 to 100, or `{"done": 12, "total": 40}`. Each change is logged to the run as
`progress: 35%` (or `progress: 12/40`). The tool page draws that line as a progress bar. Any asset can do the same
without `skill_run`: `context.log.info("progress: 12/40")`.

## Run config (one request)

| Key | What |
|---|---|
| `input` | A Blob pathname the page uploaded (`tool/in/...`), or an http(s) URL. A GitHub repo URL is fetched as an archive. |
| `fields` | The form's other fields, as a JSON object of strings. |
| `secrets` | Credentials, AES-256-GCM encrypted by the page with `SKILL_RUN_SECRET_KEY`. Run config shows in the Dagster UI, so they are never sent in plain text. |
| `requested_by` | The signed-in email, for the record. |

From the launchpad, set `input` to a URL and leave `secrets` empty.

## Report shape

Every key is optional, and the page draws what is there. That is a title and a summary; count tiles; pass/fail badges
(`checks`); and a table with status filter chips. Lists in a cell fold into "N notes" when long:

```json
{"title": "Data profile: orders.csv", "summary": "12 columns, 48,210 rows. Two need attention.",
 "counts": {"ok": 10, "warning": 1, "error": 1},
 "checks": [{"name": "schema", "passed": true}, {"name": "primary key unique", "passed": false, "detail": "41 duplicates"}],
 "columns": ["column", "status", "notes"],
 "rows": [{"column": "order_id", "status": "error", "notes": ["41 duplicates"]}],
 "status_tones": {"needs owner": "warn"}}
```

Common status words get a colour on their own: ok, passed, converted and done in green; warning, stubbed and skipped in
amber; failed, error and invalid in red. `status_tones` maps any others to `good`, `warn` or `bad`.

## Env vars (names only in YAML)

| Name | Where | What |
|---|---|---|
| `BLOB_READ_WRITE_TOKEN` | code location and page host | Read-write token of a **private** Vercel Blob store. |
| `SKILL_RUN_SECRET_KEY` | code location and page host | Shared key for request secrets. Any long random string. |
| `github_token_env_var` | code location (optional) | Token for a private skill repo. |
| `ANTHROPIC_API_KEY` | code location (agent modes) | Anthropic API key (`agent_api_key_env_var`). |

`uv` must be on the code location's machine, and `bash` for the agent's shell. The Dagster+ Serverless
`ghcr.io/astral-sh/uv` base images have both.

## Privacy

- Uploads stay in a private Blob store reachable only with the token.
- The run deletes an upload once it has downloaded it.
- Results expire after `retention_hours`, and the page can delete one sooner.
- The commands get only the request's own fields and secrets.
- Nothing is sent anywhere but the store, GitHub (for the skill and any repo URL the person entered) and the
  packages' index. In the agent modes, the skill, the input and the commands' output also go to the Anthropic API.
