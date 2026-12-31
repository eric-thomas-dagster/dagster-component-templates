# Templates for Dagster Designer

Two files, both read from `main`, so a template added here shows up without a new version of Designer (which carries a
copy for when it can't reach GitHub): `agents.json` for agents, and `pipelines.json` for everything made of several steps.

## Agents

`agents.json` holds the ready-made agents on Designer's **Templates** page.

Each one becomes an `agentic_pipeline` step, and opens in Designer's agent editor so people can change it before they add it.

| Field | What it is |
|---|---|
| `id` | Unique, and never changes. |
| `title`, `description` | What the card says. Plain words: what it does, not how. |
| `category` | The heading it goes under. A new one gets a heading of its own. |
| `words` | Other words people search for. |
| `needs` | What someone has to have, like "An AI key". |
| `name` | What its assets start with. |
| `featured` | Also on the Agents page. |
| `runs` | Starts with access to this project's runs. |
| `settings.source` | What goes in. Use sample text, so it runs as it is. |
| `settings.steps` | The steps, as `agentic_pipeline` takes them. Leave each `model` empty: Designer fills in the one the person picks. |
| `settings.slack_reply` | Optional: `{"step": "answer"}` posts that step's answer back in Slack. |

Run every template with a real model before adding it: `tests/test_designer_templates.py` only checks that it loads.

## Pipelines

A template in `pipelines.json` is a short form and the steps its answers go into. `id`, `title`, `description`, `category`,
`words`, `needs` and `name` are as above. `shows` is the little picture on the card: the names of its steps, in order.
`schedule` is what the form suggests for when to run it: `{"cadence": "weekdays", "time": "08:00"}`.
`"tabs": "each"` lets people pick several tabs of a workbook, and each gets steps and a result of its own. Without it they pick one.

**`form`** is a list of parts, `{"title": "What to follow", "fields": [...]}`. A field is one question:

| Field | What it is |
|---|---|
| `id`, `label` | `id` is how the steps refer to the answer. |
| `setting` | `"step.setting"`: the answer goes into that step's setting. What to show (a list, a number, a choice, a connection picker) and the help come from that component's own `schema.json`, so they aren't written twice. |
| `type` | For an answer that isn't one setting: `text`, `long_text`, `number`, `yes_no`, `choice`, `list`, `file`, `folder`, `key`, `connection`, `accounts` or `one_way`. It also replaces what `setting` would show. |
| `help` | Replaces the component's. `""` shows none. |
| `default`, `example` | `default` is filled in; `example` is only shown in grey. |
| `required`, `options` | `options` is `[{"value", "label"}]`. |
| `when` | `{"send_to": "slack"}`: only asked for that answer. |
| `sign_in`, `at_least`, `changes` | For `accounts`, which gives a list of names: the sign-in they are (`gmail_sign_in`, `google_calendar_sign_in`), how many it takes, and whether it has to be allowed to change things. |
| `of` | For `one_way`, which asks where copies go: the `accounts` question it is about. The answer is a list with the one name picked, and empty for both ways. |
| `find` | A pattern that takes the ID out of a pasted link. |

**`steps`** are `{"id", "component", "settings"}`, with `when` for a step that is only added for some answers, and
`"ai": true` for one that uses the AI model the person picks. Designer names each step's asset `<name>_<id>`. In settings:

| Write | To get |
|---|---|
| `{{topic}}` | The answer. On its own it keeps its type; inside a text a list is joined with commas. `{{name}}` is the template's name in the project. |
| `{{care\|nothing}}` | The answer, or this when it was left empty. |
| `{{topic:url}}`, `{{topic:id}}`, `{{folder:folder}}` | The answer made fit for a web address, a column name, or the start of a path. |
| `{"$each": "{{repos}}", "make": "https://github.com/{{item}}"}` | A list with one of these for each answer. With `"key"` too, an object. |
| `{"$join": …}`, `{"$count": …}` | The list as one text with commas, or how many there are. |

**`library`** says, by component, the first library version that has the settings the templates use: `{"feed_ingestion": "0.10.302"}`. Designer updates the project's library to it before it adds the steps. Add a line when a template uses a setting that isn't released yet.

**`parts`** are endings several templates share (send it somewhere, save it as a file), used with `"use": [{"part": "send"}]`.
"Send" needs a step `digest` with a `title` and a `body`, and the same as a one-row table in `message`.

A part with a Slack step can have a **`slack_layout`**, and one with an email step an **`email_layout`**: from library version
`since` on, Designer gives that step these `settings` too, and swaps the `words` of `slack_layout` in what the AI is told (both
use them), so the message is written with its formatting. In Teams it stays plain. An older Designer ignores it.

`tests/test_designer_pipelines.py` builds every template with every ending and loads it. It can't tell whether the result
is any good: run a new one with a real, small model and read what it writes. Don't ask a model to count.
