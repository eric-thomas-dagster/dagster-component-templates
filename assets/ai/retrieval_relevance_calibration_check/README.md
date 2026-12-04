# Retrieval Relevance Calibration Check

Reports precision/recall/F1 for `vector_store_query`'s `score_threshold` retrieval cutoff, against a human-labeled sample of its own uncertain-band candidates — the same "Relevant / Not relevant / Can't tell" three-way labeling scheme used elsewhere in this repo to calibrate a similarity-based auto-link/dedup feature (see `embedding_merge_calibration_check`, the same idea applied to `knowledge_graph_builder`'s entity-merge cutoff instead).

A naive similarity/distance threshold has two failure modes: false negatives (genuinely relevant chunks that don't score well enough to be kept) and false positives (superficially-similar-but-irrelevant chunks that do). There's no way to know how well-calibrated `score_threshold` actually is without labeled human judgment on real near-miss retrieval results — this component is the read-back half of that calibration loop.

## The workflow

1. **Produce the raw log.** On `vector_store_query`, set `score_threshold` plus `review_margin` and `review_output_path`:

   ```yaml
   type: dagster_community_components.VectorStoreQueryComponent
   attributes:
     asset_name: support_search_results
     provider: chromadb
     collection_name: support_docs
     score_threshold: 0.35
     review_margin: 0.05
     review_output_path: /tmp/support_search_review.jsonl
   ```

   Every retrieval candidate whose metric value falls in `[0.30, 0.40]` gets appended to that file as one JSON line — kept or dropped, so both near-miss false negatives and near-miss false positives get sampled.

2. **Label a copy, by hand.** Each raw record looks like:

   ```json
   {"query_text": "how do I reset my password", "document_text_preview": "To reset your password, go to...", "metric_name": "distance", "metric_value": 0.37, "kept": false, "run_id": "01h...", "timestamp": "2026-01-01T00:00:00+00:00"}
   ```

   A human copies the file and adds a `"label"` key to each row: `"relevant"` (this chunk really does answer the query), `"not_relevant"` (it doesn't), or `"cant_tell"` (ambiguous even for a person — excluded from scoring).

3. **Point this component at the labeled copy:**

   ```yaml
   type: dagster_community_components.RetrievalRelevanceCalibrationCheckComponent
   attributes:
     asset_name: support_search_retrieval_calibration
     labeled_review_path: /tmp/support_search_review_labeled.jsonl
     deps: [support_search_results]
   ```

   Materialize it whenever a new batch has been labeled to get an up-to-date calibration report.

## Direction handling (why this isn't just a copy of the entity-merge version)

`vector_store_query`'s `score_threshold` means different things depending on what the provider/rerank setup actually returned for a given query:

- `relevance_score` (set when `rerank_model` is configured) and `score` (pinecone/qdrant's native similarity score) are **higher is better** — a candidate is kept when its value is `>= score_threshold`.
- `distance` (chromadb/faiss/s3vectors/lancedb's native output) is **lower is better** — kept when `<= score_threshold`.

Every logged record carries its own `metric_name`, so this component reads it per-row rather than assuming one direction for the whole file. A labeled file in practice will usually be homogeneous (one `vector_store_query` configuration logging over time), but a file spanning more than one `metric_name` (e.g. `rerank_model` toggled on and off between runs) is handled, not rejected: the global precision/recall/F1 (vector_store_query's own `kept` decisions vs the human label -- this needs no direction information, so it's always one number regardless of how many metric shapes the file mixes) stays at the top level either way. The threshold-sweep *recommendation* is inherently metric-specific -- a distance value and a relevance_score value aren't comparable numbers -- so `best_threshold_by_f1` is only surfaced flat in the common single-`metric_name` case; a multi-metric file gets a `by_metric` breakdown instead (and `{metric_name}/precision`, `{metric_name}/best_threshold_by_f1`, etc. in the asset's `metadata`).

Because `distance`, `score`, and `relevance_score` live on different, unnormalized scales, the threshold sweep (`candidate_thresholds`) defaults to an evenly-spaced range (`sweep_steps`, default 50) over each `metric_name` group's own *observed* `metric_value` range in the labeled data, rather than one hardcoded `[0, 1]`-style window that wouldn't fit a `distance` metric the same way it fits a cosine-similarity-like score.

## What it computes

- **Unlabeled rows** (no `label` key, or an unrecognized value) are excluded from every metric; their count is reported as `n_unlabeled`.
- **`cant_tell` rows** are excluded from precision/recall/F1 too (`n_cant_tell`).
- **At the threshold actually used**: the log's own `kept` field already encodes what `vector_store_query` decided for each row, so precision/recall/F1 here are the real-world performance of that run's `score_threshold` — `kept=True` is "predicted relevant", `label="relevant"` is "actually relevant", standard confusion-matrix counts over the `relevant`/`not_relevant` rows only.
- **Threshold sweep**: recomputes what the keep/drop decision *would have been* at each candidate threshold, using each row's own stored `metric_value` (never re-queries the vector store), in the correct direction for that row's `metric_name`, and reports whichever threshold maximizes F1 as `best_threshold_by_f1` / `best_threshold_f1`.

## Why an asset, not an asset check

Same reasoning as `embedding_merge_calibration_check`: the labeled review file is produced asynchronously and manually, on no fixed schedule tied to any one upstream materialization, so a plain `@asset` a person materializes on demand (after finishing a labeling batch) fits better than a pass/fail gate that should block something downstream.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Output Dagster asset name. |
| `labeled_review_path` | `str` | Path to the human-labeled JSONL review log: a copy of vector_store_query's review_output_path, with a `label` field added to each row -- one of 'relevant', 'not_relevant', or 'cant_tell'. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group name. |
| `description` | `str` | — | Asset description shown in the Dagster catalog. |
| `deps` | `List[str]` | — | Lineage-only upstream asset keys (no data passed at runtime) -- e.g. the vector_store_query asset this calibrates. |
| `owners` | `List[str]` | — | Asset owners -- list of team names or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags to apply to the asset. |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog. Defaults to ['ai', 'eval'] if unset. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `candidate_thresholds` | `List[float]` | — | Candidate score_threshold values to sweep for the best-F1 recommendation, per metric_name group. Defaults to an evenly-spaced sweep (sweep_steps points) over that group's own observed metric_value range when unset -- dis… _(full docs in schema.json + component README)_ |
| `sweep_steps` | `int` | `50` | Number of evenly-spaced threshold candidates to sweep per metric_name group when candidate_thresholds is unset. |

[//]: # (FIELDS:END)
