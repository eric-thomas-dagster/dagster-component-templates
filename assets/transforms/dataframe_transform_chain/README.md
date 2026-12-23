# Transform Chain (`dataframe_transform_chain`)

Run an ordered list of transform steps on one upstream DataFrame, in memory, inside one asset. This is an SSIS data flow (Derived Column, Conditional Split, Multicast, Data Conversion, Row Count, Sort, Lookup, Union All, Aggregate) as one asset. Wiring `formula`, `router`, `lookup`, `sort`, ... together instead gives one asset per transform, with an IO manager round trip between each. Conditional split and multicast outputs can be emitted as extra assets of the same `multi_asset`.

## How it runs

1. `upstream_asset_key` gives the starting frame. `reference_asset_keys` (`{alias: asset_key}`) loads other DataFrame assets that `lookup` and `union` steps read by alias.
2. `steps` run in order. Each step takes the current frame and returns the next one. Split-type steps also write **named outputs**.
3. `branches` (`{output name: [steps]}`) then runs steps on a named output: the transforms on an SSIS path after a split. The branch's result replaces that output.
4. The main asset is the frame the steps end with. `outputs` (`{output name: asset key}`) emits named outputs as extra assets. With no `outputs`, the component is a plain single asset, and named outputs are only counted in metadata.

Expressions are pandas `DataFrame.eval` expressions (Python engine, so `name.str.upper()` works). Row counts can be used as `@variable`. What `eval` can't express falls back to a small restricted evaluator: string concatenation with literals (`first + ' ' + last`, `'id_' + n.astype('str')`), dict and list literals (`status.map({'A': 'Active'})`, `status in ['A', 'B']`). It allows column names, `@variables`, literals, arithmetic, comparison and boolean operators, and a whitelist of Series methods (`str.*`, `dt.*`, `astype`, `map`, `fillna`, `replace`, `isin`, ...). Builtins, other attributes and names starting with `_` are refused. For anything eval can't express, such as an SSIS expression translated to Python, use `callable: "package.module:function"`. The function gets the frame (plus any `kwargs`) and returns a Series, or a DataFrame for a `derived_column` with no `column`. The module must be importable in the code location.

## Step types

| type | options | SSIS |
|---|---|---|
| `derived_column` | `column` + `expression` or `callable` (+ `kwargs`); or `columns: {name: expression}`; or a `callable` alone that returns the whole frame | Derived Column |
| `filter` | `condition` or `callable` (a boolean Series); `rejected_output: name` keeps the dropped rows | Conditional Split with one case |
| `conditional_split` | `cases: [{output, condition or callable}]` (a row goes to the first case it matches), `default_output`, `continue_with` (the output the chain carries on with; default `default_output`) | Conditional Split |
| `multicast` | `outputs: [names]`: copies of the current frame | Multicast |
| `convert` | `dtypes: {column: dtype}` (`float64`, `Int64`, `string`, `bool`, `datetime64[ns]`, `date`, ...), `errors: raise or coerce`, `datetime_format` | Data Conversion |
| `row_count` | `variable: name`. The count goes into metadata as `row_count/<name>` and into later expressions as `@name` | Row Count |
| `sort` | `by`, `ascending`, `drop_duplicates` (keep the first row per sort key), `na_position` | Sort |
| `lookup` | `reference` (an alias or a named output), `on` or `left_on` + `right_on`, `columns`, `rename`, `multiple_match: first or last`, `no_match: ignore, fail or output` + `no_match_output` (unmatched rows leave the main flow) | Lookup |
| `union` | `inputs: [names]` (named outputs or references), `include_current` (default true) | Union All |
| `aggregate` | `group_by`, `aggregations: {out: {column, function}}` or `{out: [column, function]}`. Functions: sum, mean/avg, min, max, count, count_all, count_distinct, first, last, median, std | Aggregate |
| `select` | `columns` (keep and order), `rename` | (column selection) |
| `dedupe` / `latest` | `keys` (column or list), `order_by` (column or list), `keep: last` (default) or `first`, `ascending`. One row per key, e.g. the latest version of each record by `updated_at`. With no `order_by`, the last (or first) row per key in the current order. Kept rows stay in their original order. | Sort + remove duplicates |

Any step can also take `name` (a label in logs and metadata) and `output_as: name`, which keeps a copy of its result as a named output.

## Metadata

The main asset records:

- `dagster/row_count`
- `steps`: a table of rows in and out per step
- `row_count/<variable>` for each `row_count` step
- `output_rows/<name>` for each named output

Each extra asset records its own `dagster/row_count`.

## Not covered yet

- SSIS expression syntax itself. Translate it to a pandas expression or a Python callable.
- Merge Join with all matches, Pivot / Unpivot, Fuzzy Lookup, Script Component.
- Error outputs per step: use `filter` with `rejected_output`, or lookup `no_match: output`.
- `outputs` emits the extra assets every run. They cannot be materialized alone.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Main output asset key: the frame the chain ends with. |
| `upstream_asset_key` | `Union[str, List[str]]` | Upstream asset providing the DataFrame the steps run on. |
| `steps` | `List[Dict[str, Any]]` | Ordered steps; each is {type: ..., name: optional label, ...options}. Types: derived_column (column + expression \| callable 'module:function', or columns: {name: expression}), filter (condition \| callable; rejected_out… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"transforms"` | Asset group name |
| `description` | `str` | — | — |
| `deps` | `List[str]` | — | Lineage-only upstream asset keys |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. |
| `asset_tags` | `Dict[str, str]` | — | Additional key-value tags applied to the asset(s). |
| `kinds` | `List[str]` | — | Asset kinds for the catalog. Default ['pandas']. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null is treated as 'fixed'. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `reference_asset_keys` | `Dict[str, str]` | — | Other upstream DataFrame assets steps can read by alias, {alias: asset_key}: a lookup step's reference, or a union step's inputs. |
| `branches` | `Dict[str, List[Dict[str, Any]]]` | — | Steps run on a named output after the main steps, {output name: [steps]} -- the transforms on an SSIS path after a conditional split or multicast. The branch's result replaces that output. |
| `outputs` | `Dict[str, str]` | — | Named outputs to emit as additional assets, {output name: asset key}. With any set, the component is a multi_asset (the main asset plus these). Named outputs not listed here are only counted in metadata. |
| `include_preview_metadata` | `bool` | `false` | Add a markdown preview of each emitted frame to its metadata. |
| `preview_rows` | `int` | `10` | Rows in the preview when include_preview_metadata is true. |

[//]: # (FIELDS:END)

## Example YAML

See `example.yaml`: an SSIS LoadProducts-like flow with a lookup whose no-match rows become their own asset, a conditional split emitting `products_expensive`, and a branch on the no-match rows.

## Required packages

```
pandas>=1.5.0
```
