# Docs Chatbot Quickstart: a Slack bot that knows the Dagster docs

A Slack bot that answers questions about Dagster from the docs at dagster.io/docs, with a link to every page it used. It is built only from components in this repo: ten YAML files and no custom Python. Swap the sitemap and the golden questions and it works for any docs site: your internal handbook, an API reference, a product's help center.

```
sitemap ─▶ docs_pages ─▶ docs_kb_chunks ─▶ docs_kb_embedded ─▶ docs_kb_indexed (Chroma)  ─┐
                                  └──────▶ docs_kg (knowledge graph)                       ├─▶ docs_search (vector + graph, MCP)
                                                                                          ─┘          │
Slack @mention ─▶ dagster_docs_bot sensor ─▶ docs_bot_answer (Claude + docs_search + thread) ─▶ docs_bot_reply (same thread)
weekly schedule ─▶ re-crawl, rebuild, docs_kb_eval (fails if retrieval quality drops)
```

| # | File | Component | What it does |
|---|---|---|---|
| 1 | `01_docs_pages.yaml` | `sitemap_crawler_ingestion` | Reads every page listed in the docs sitemap (~730 pages) into rows of `url, title, content`. Free, no API key, respects robots.txt. |
| 2 | `02_docs_kb.yaml` | `context_engineering_pipeline` | Chunks, embeds locally (all-MiniLM-L6-v2) and indexes in Chroma. `per_step_ops` makes the chunks their own asset, so the graph reuses them. |
| 3 | `03_docs_kg.yaml` | `knowledge_graph_builder` | Extracts Dagster concepts and how they relate (`asset_sensor` *monitors* asset, `IOManager` *stores* outputs…), merges aliases, writes a graph. |
| 4 | `04_docs_search.yaml` | `hybrid_knowledge_search_server` | One search over both, joined by `chunk_id`. Registered as a resource and as an MCP server. |
| 5 | `05_slack_chat_tools.yaml` | `slack_chat_tools` | Lets the agent read the thread it's answering, and only that thread. |
| 6 | `06_docs_bot_answer.yaml` | `anthropic_agent` | Reads the thread, searches the docs, answers with Slack-formatted citations. Told never to invent APIs or flags. |
| 7 | `07_docs_bot_reply.yaml` | `slack_reply` | Posts the answer into the same thread, and says so if a run fails. |
| 8 | `08_docs_bot_sensor.yaml` | `slack_agent_request_sensor` | Starts a run for each @-mention and for follow-ups in threads it already answered. |
| 9 | `09_docs_kb_eval.yaml` | `knowledge_base_eval` | Asks known questions against the live search after each rebuild; fails below `min_score` or on a 10% regression. |
| 10 | `10_docs_refresh.yaml` | `cron_schedule` | Re-crawls and rebuilds every Sunday at 3 AM Pacific. |

## Set it up

1. Put the ten files in your project's `defs/` folder, one per component folder, e.g. with `dg scaffold defs` for each type.
2. Create a Slack app with a bot token that has `channels:history` (or `groups:history`), `chat:write`, `reactions:write` and `users:read.email`. Invite it to your channel and put the channel id in `08_docs_bot_sensor.yaml`.
3. Set the environment variables: `SLACK_BOT_TOKEN`, and `ANTHROPIC_API_KEY` (used by the agent and the graph extraction).
4. Materialize the knowledge base once: `docs_pages`, then the `docs_kb_*` assets, then `docs_kg`. Then turn on the `dagster_docs_bot` sensor and the weekly schedule.
5. In Slack: `@docs-bot how do I backfill only the failed partitions?`

`./data/` holds the Chroma index and the graph file. On Dagster+ Serverless, or anywhere runs don't share a disk, point `connection_string` / `path` at shared storage. For example, use a Chroma server, `pgvector` instead of Chroma, or an `s3://` path for the graph.

## Microsoft Teams instead of Slack

Swap three files: `teams_agent_request_sensor` for the sensor, `teams_reply` for the reply, and `teams_chat_tools` for the thread reader. Keep the asset names and the rest stays the same.

## Choices you might change

- **Embeddings:** `sentence_transformers` runs locally and free. For better retrieval, use `provider: litellm, model: text-embedding-3-small` and change the search server's `embed_provider` / `embed_model` to match. Both sides must use the same model.
- **Graph extraction cost:** it makes one LLM call per chunk on each rebuild. `sync_mode: replace_sources` rewrites only pages whose content changed. `method: spacy` is free but less precise.
- **Answer model:** `claude-haiku-5-5` is fast and cheap. Use a larger model if answers need more reasoning across pages.
- **Scope:** narrow the crawl with `include_patterns` (e.g. `/docs/guides/,/docs/api/`). The sitemap has ~244 integration pages you may not need.

## What the test covers

`tests/test_docs_chatbot.py` loads all ten YAML files into the real components and builds one `Definitions`. It checks that asset keys line up (pages → chunks → graph, answer → reply), that the sensor and schedule select real assets, and that the search and chat MCP resources exist. It makes no network or API calls.

The crawler was also run live against three real sensor and partition sections of the docs; it returned clean page text with url and title. A full build, real Slack traffic and the LLM steps were not run here.
