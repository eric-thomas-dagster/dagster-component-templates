# Templates for Dagster Designer

`agents.json` holds the ready-made agents on Designer's **Templates** page. Designer reads it from `main`, so a template
added here shows up without a new version of Designer. It carries a copy for when it can't reach GitHub.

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
