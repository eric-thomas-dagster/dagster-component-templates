#!/usr/bin/env python3
"""Backfill a readable `name:` on every manifest entry that still has `name == id`
(the raw snake_case identifier, shown verbatim with underscores on the component
website instead of a humanized display name).

1163 of 1570 entries already have a proper humanized `name` (e.g. `adls_ingestion` ->
`"ADLS Ingestion"`, `ab_test_analysis` -> `"A/B Test Analysis"`) -- hand-written per
entry, no generator tool ever existed for this field. This backfills the other ~407
with the same style: split the id on underscores, uppercase any word that's a known
acronym, title-case everything else, join with spaces. The acronym list below was
bootstrapped by extracting every all-caps token already used across the 1163 existing
good names, plus a manually-added set of common ones that didn't happen to appear
there yet.

This is a readability heuristic, not a guarantee of a perfect name -- run --dry-run
first and spot-check the output; it's expected that a handful of entries will read a
little awkwardly (the same is true of some of the 1163 hand-written ones already in
the file, e.g. "ABControls" with no space) and are fine to leave as the heuristic
produces them unless you want to hand-tune a specific one afterward.

Idempotent: an entry whose name != id (already humanized, however it was produced) is
left untouched unless --override is passed.

Usage:
    python3 tools/backfill_manifest_names.py              # write manifest.json in place
    python3 tools/backfill_manifest_names.py --dry-run     # show proposed changes only
    python3 tools/backfill_manifest_names.py --only kafka  # substring filter on id
    python3 tools/backfill_manifest_names.py --override    # re-humanize every entry, even ones already != id

The written file preserves em-dashes and other non-ASCII characters
(ensure_ascii=False) so the diff stays minimal.
"""
from __future__ import annotations

import argparse
import json
import re
from pathlib import Path
from typing import List, Tuple

ROOT = Path(__file__).resolve().parent.parent
MANIFEST = ROOT / "manifest.json"

# Bootstrapped from every all-caps token already used in the 1163 existing
# hand-written good names, plus common ones added by hand that hadn't appeared yet.
_ACRONYMS = {
    "acord", "adls", "adp", "ai", "api", "ar", "arima", "aws", "cdk", "cpi", "crm",
    "csv", "ctas", "db", "dlt", "ecs", "emr", "ets", "fcm", "ftp", "gcs", "hana",
    "hdfs", "hris", "http", "ibm", "id", "idmc", "io", "jde", "json", "llm", "ltv",
    "ml", "mq", "mqtt", "ms", "nats", "ocr", "pca", "pii", "rag", "rest", "rfc",
    "rfm", "rpa", "s3", "sap", "sftp", "sla", "sms", "smtp", "sns", "sql", "sqs",
    "ssh", "ssis", "svm", "url", "v2", "wap", "wb", "x12", "xml",
    # manually added -- common in component ids, didn't happen to appear in the 1163
    "mcp", "cli", "ui", "etl", "elt", "bi", "crud", "uuid", "cdc",
    "ddl", "dml", "kpi", "roi", "nlp", "ner", "cte", "orm", "sdk", "cpu", "gpu",
    "ram", "cron", "vpc", "iam", "kms", "acl", "cors", "cdn", "dns", "tcp", "udp",
    "ip", "grpc", "soap", "wsdl", "xsd", "yaml", "toml", "ini",
    "pdf", "a2a", "sp", "otlp", "siem", "hec", "tm1",
}

# Brand/mixed-case words and lowercase joining words, extracted the same way the
# acronym list was: scanned every one of the 1163 existing hand-written good names
# for a word that doesn't match simple title-casing. Checked before the acronym/
# title-case fallback in _humanize.
_SPECIAL_CASE = {
    "activecampaign": "ActiveCampaign", "arangodb": "ArangoDB", "automl": "AutoML",
    "autosys": "AutoSys", "bamboohr": "BambooHR", "bigcommerce": "BigCommerce",
    "bigquery": "BigQuery", "by": "by", "chatgpt": "ChatGPT", "chromadb": "ChromaDB",
    "churnzero": "ChurnZero", "circleci": "CircleCI", "clickhouse": "ClickHouse",
    "clickup": "ClickUp", "cloudformation": "CloudFormation", "cosmosdb": "CosmosDB",
    "couchdb": "CouchDB", "dataframe": "DataFrame", "datetime": "DateTime",
    "dbt": "dbt", "docusign": "DocuSign", "duckdb": "DuckDB", "dynamodb": "DynamoDB",
    "from": "from", "geoip": "GeoIP", "github": "GitHub", "gitlab": "GitLab",
    "graphql": "GraphQL", "hashicorp": "HashiCorp", "hubspot": "HubSpot",
    "huggingface": "HuggingFace", "lakefs": "LakeFS", "langchain": "LangChain",
    "launchdarkly": "LaunchDarkly", "linkedin": "LinkedIn", "litellm": "LiteLLM",
    "logrocket": "LogRocket", "minio": "MinIO", "mlflow": "MLflow",
    "mongodb": "MongoDB", "motherduck": "MotherDuck", "mparticle": "mParticle",
    "mysql": "MySQL", "netsuite": "NetSuite", "nifi": "NiFi", "oauth": "OAuth",
    "odata": "OData", "onesignal": "OneSignal", "openai": "OpenAI",
    "openapi": "OpenAPI", "openflow": "OpenFlow", "openrouter": "OpenRouter",
    "opensearch": "OpenSearch", "pagerduty": "PagerDuty", "pandadoc": "PandaDoc",
    "paypal": "PayPal", "payscale": "PayScale", "pgvector": "pgvector",
    "powercenter": "PowerCenter", "pyspark": "PySpark", "questdb": "QuestDB",
    "quickbooks": "QuickBooks", "rabbitmq": "RabbitMQ", "ringcentral": "RingCentral",
    "rudderstack": "RudderStack", "sendgrid": "SendGrid", "servicenow": "ServiceNow",
    "sharepoint": "SharePoint", "snaplogic": "SnapLogic", "streamsets": "StreamSets",
    "surveymonkey": "SurveyMonkey", "tiktok": "TikTok", "timescaledb": "TimescaleDB",
    "to": "to", "woocommerce": "WooCommerce", "workos": "WorkOS",
    "zoominfo": "ZoomInfo", "influxdb": "InfluxDB", "eventhub": "EventHub",
    "eventhubs": "EventHubs", "starrocks": "StarRocks", "victoriametrics": "VictoriaMetrics",
    "datahub": "DataHub", "openmetadata": "OpenMetadata", "wandb": "WandB",
}

# Minor words lowercased mid-name (standard title-case convention), unless first word.
_LOWERCASE_JOINERS = {"to", "and", "or", "of", "for", "in", "on", "a", "an", "the", "vs", "by", "from", "with"}


def _humanize(id_: str) -> str:
    words = id_.split("_")
    out = []
    for i, w in enumerate(words):
        lw = w.lower()
        if lw in _SPECIAL_CASE:
            mapped = _SPECIAL_CASE[lw]
            out.append(mapped[:1].upper() + mapped[1:] if i == 0 else mapped)
        elif lw in _ACRONYMS:
            out.append(lw.upper())
        elif w.isdigit():
            out.append(w)
        elif lw in _LOWERCASE_JOINERS and i != 0:
            out.append(lw)
        else:
            out.append(w[:1].upper() + w[1:])
    return " ".join(out)


def _find_entry_spans(raw: str) -> List[Tuple[int, int]]:
    """Field order is NOT consistent across all 1570 entries (name sometimes appears before id,
    sometimes after, with varying other fields between them -- confirmed by inspection, not
    assumed), so anchoring a regex on "id" and scanning forward for "name" is unreliable. Instead,
    find the exact (start, end) character span of every top-level object inside the
    `"components": [ ... ]` array via brace-depth counting -- robust regardless of field order,
    and guaranteed to never cross an entry boundary since it tracks real `{`/`}` nesting (ignoring
    braces inside string literals)."""
    marker = raw.index('"components": [')
    i = raw.index("[", marker) + 1
    spans = []
    depth = 0
    start = None
    in_string = False
    escape = False
    n = len(raw)
    while i < n:
        ch = raw[i]
        if in_string:
            if escape:
                escape = False
            elif ch == "\\":
                escape = True
            elif ch == '"':
                in_string = False
        elif ch == '"':
            in_string = True
        elif ch == "{":
            if depth == 0:
                start = i
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                spans.append((start, i + 1))
        elif ch == "]" and depth == 0:
            break
        i += 1
    return spans


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--only", default=None, help="substring filter on id")
    ap.add_argument("--override", action="store_true", help="re-humanize every entry, even ones already != id")
    args = ap.parse_args()

    # Parse with json to decide WHAT changes, but apply via a targeted text substitution on the
    # raw file -- never a full json.dumps round-trip, which would re-serialize every entry (e.g.
    # normalizing — escapes to literal em-dashes elsewhere in the file) and produce a diff
    # thousands of lines larger than the entries actually being changed. This repo's hard rule:
    # a manifest.json edit touches only the bytes it means to.
    raw = MANIFEST.read_text()
    data = json.loads(raw)
    spans = _find_entry_spans(raw)
    if len(spans) != len(data["components"]):
        raise RuntimeError(f"found {len(spans)} entry spans but json parsed {len(data['components'])} components -- span-finder is wrong, fix before applying anything")

    # Collect (span, old_name_json, new_name_json) edits first, applying none, so a single bad
    # entry aborts before any byte of the file is touched.
    edits: List[Tuple[Tuple[int, int], str, str]] = []
    changed = 0
    for c, (s, e) in zip(data["components"], spans):
        cid = c["id"]
        if json.loads(raw[s:e])["id"] != cid:
            raise RuntimeError(f"span {s}:{e} does not correspond to component {cid!r} -- span-finder/component order mismatch, fix before applying anything")
        if args.only and args.only not in cid:
            continue
        if not args.override and c.get("name") != cid:
            continue  # already humanized (or deliberately set to something else) -- leave it
        new_name = _humanize(cid)
        old_name = c.get("name")
        if new_name == old_name:
            continue
        print(f"{cid!r}: {old_name!r} -> {new_name!r}")
        changed += 1
        if args.dry_run:
            continue
        entry_text = raw[s:e]
        pattern = r'"name": ' + re.escape(json.dumps(old_name))
        new_entry_text, n = re.subn(pattern, '"name": ' + json.dumps(new_name), entry_text, count=1)
        if n != 1:
            raise RuntimeError(f"{cid!r}: expected exactly 1 \"name\" match within its own entry span, got {n}")
        edits.append(((s, e), entry_text, new_entry_text))

    print(f"\n{'Would change' if args.dry_run else 'Changed'}: {changed} entries")
    if args.dry_run or not edits:
        return

    # Apply from the END of the file backward so earlier spans' offsets stay valid as later ones
    # are rewritten in place.
    for (s, e), _old_text, new_text in sorted(edits, key=lambda x: x[0][0], reverse=True):
        raw = raw[:s] + new_text + raw[e:]
    MANIFEST.write_text(raw)
    # Verify the result is still valid JSON with the expected total before trusting it.
    reparsed = json.loads(raw)
    if len(reparsed["components"]) != len(data["components"]):
        raise RuntimeError("post-write component count changed -- something went wrong, inspect manifest.json's git diff before committing")


if __name__ == "__main__":
    main()
