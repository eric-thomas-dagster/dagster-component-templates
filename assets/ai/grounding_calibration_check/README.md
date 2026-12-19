# Grounding Calibration Check

Reports precision/recall/F1 for `rag_grounding_check`'s `per_row_grounded_threshold` cutoff, against a human-labeled sample of its own uncertain-band rows — the same "Belongs / Doesn't / Can't tell"-style three-way labeling scheme used to calibrate any score-threshold-based accept/reject decision (see `embedding_merge_calibration_check` for the sibling built against `knowledge_graph_builder`'s entity-dedup threshold).

A fixed `grounding_score` cutoff has two failure modes: false positives (answers marked grounded that actually aren't) and false negatives (grounded answers whose score happens to land low — e.g. a paraphrase that shares few n-grams with its source under `mode='overlap'`). There's no way to know how well-calibrated a given threshold actually is without labeled human judgment on real near-miss rows — this component is the read-back half of that calibration loop.

## The workflow

1. **Produce the raw log.** On a `rag_grounding_check` component, set `review_margin` and `review_output_path` alongside `per_row_grounded_threshold`:

   ```yaml
   type: dagster_community_components.RagGroundingCheckComponent
   attributes:
     asset_name: support_rag_grounding_check
     upstream_asset_key: support_rag_answers
     per_row_grounded_threshold: 0.3
     review_margin: 0.1
     review_output_path: /tmp/support_rag_grounding_review.jsonl
   ```

   Every row whose `grounding_score` falls in `[0.2, 0.4]` gets appended to that file as one JSON line — grounded or not, so both near-miss false positives and near-miss false negatives get sampled. See `rag_grounding_check`'s own README for the full field reference.

2. **Label a copy, by hand.** Each raw record looks like:

   ```json
   {"query": "What's our refund window?", "answer": "Refunds are accepted within 45 days.", "sources_preview": "Our policy allows returns within 30 days of purchase...", "grounding_score": 0.34, "grounded": true, "mode": "overlap", "run_id": "01h...", "timestamp": "2026-01-01T00:00:00+00:00"}
   ```

   A human copies the file and adds a `"label"` key to each row: `"grounded"` (the answer really is supported by its sources), `"not_grounded"` (it isn't), or `"cant_tell"` (ambiguous even for a person — excluded from scoring).

3. **Point this component at the labeled copy:**

   ```yaml
   type: dagster_community_components.GroundingCalibrationCheckComponent
   attributes:
     asset_name: support_rag_grounding_calibration
     labeled_review_path: /tmp/support_rag_grounding_review_labeled.jsonl
     deps: [support_rag_grounding_check]
   ```

   Materialize it whenever a new batch has been labeled to get an up-to-date calibration report.

## What it computes

- **Unlabeled rows** (no `label` key, or an unrecognized value) are excluded from every metric; their count is reported as `n_unlabeled`.
- **`cant_tell` rows** are excluded from precision/recall/F1 too (`n_cant_tell`).
- **At the threshold actually used**: the log's own `grounded` field already encodes what `rag_grounding_check` decided for each row, so precision/recall/F1 here are the real-world performance of that run's `per_row_grounded_threshold` — `grounded=True` is "predicted grounded", `label="grounded"` is "actually grounded", standard confusion-matrix counts over the `grounded`/`not_grounded` rows only.
- **Threshold sweep**: for each of a configurable set of candidate thresholds (default `[0.00, 0.02, ..., 0.98]`, 50 steps of 0.02, spanning `grounding_score`'s full `[0.0, 1.0]` range in both `mode='overlap'` and `mode='llm_judge'` — see `candidate_thresholds` to override), recomputes what the grounded decision *would have been* using each row's own stored `grounding_score` (never re-scores anything), and reports whichever threshold maximizes F1 as `best_threshold_by_f1` / `best_threshold_f1`.

## Why an asset, not an asset check

Same reasoning as `embedding_merge_calibration_check`: the labeled review file is produced **asynchronously and manually**, on no fixed schedule tied to any one `rag_grounding_check` materialization, so there's no single upstream materialization this naturally gates. A plain `@asset`, materialized on demand whenever a labeling batch is ready, fits that cadence — it reports calibration *metrics* for a person to act on (e.g. retune `per_row_grounded_threshold`), not a boolean gate that should block anything downstream.

## Labeling without files

Skip the JSONL files when a UI labels the rows. Set only `review_margin` on the `rag_grounding_check`: it publishes the uncertain rows as `review_rows` metadata on each materialization, each with a stable `row_id`. A labeling page reports one asset event per label on a labels asset (`row_id` and `label` metadata, newest wins), and this component joins them:

```yaml
type: dagster_community_components.GroundingCalibrationCheckComponent
attributes:
  asset_name: support_rag_calibration
  review_asset: support_rag_grounding
  labels_asset: support_rag_grounding_labels
```

Set exactly one of `labeled_review_path` or `review_asset`.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Output Dagster asset name. |
| `labeled_review_path` | `str` | Path to the human-labeled JSONL review log: a copy of rag_grounding_check's review_output_path, with a `label` field added to each row -- one of 'grounded', 'not_grounded', or 'cant_tell'. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group name. |
| `description` | `str` | — | Asset description shown in the Dagster catalog. |
| `deps` | `List[str]` | — | Lineage-only upstream asset keys (no data passed at runtime) -- e.g. the rag_grounding_check asset this calibrates. |
| `owners` | `List[str]` | — | Asset owners -- list of team names or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags to apply to the asset. |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog. Defaults to ['ai', 'eval'] if unset. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `candidate_thresholds` | `List[float]` | — | Candidate grounding_score thresholds to sweep for the best-F1 recommendation. Defaults to [0.00, 0.02, ..., 0.98] (50 steps of 0.02) when unset. |

[//]: # (FIELDS:END)
