"""CDC Events to DataFrame Component.

Turns the change batch a CDC monitor sensor hands its run (mysql_cdc_monitor,
postgres_cdc_monitor, oracle_cdc_monitor, sqlserver_cdc_monitor) into a
DataFrame a CDC-apply sink can write: one row per change, holding the row
image (`after`, or `before` for a delete), then `_cdc_op`
(insert / update / delete), then any metadata columns you ask for.
"""
import fnmatch
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
from pydantic import Field

# Keys every monitor's event carries that are not row columns.
_IMAGE_KEYS = ("before", "after")
_OP_COLUMN = "_cdc_op"
_SEQ = "_seq"


def _flatten_events(events: List[dict]) -> Dict[str, List[dict]]:
    """run_config events -> {table: [flat row]} in the same layout the
    mysql_cdc_monitor parquet transport writes: `_seq`, the event's scalar
    keys, and `before.<col>` / `after.<col>`."""
    by_table: Dict[str, List[dict]] = {}
    for seq, ev in enumerate(events or []):
        flat: Dict[str, Any] = {_SEQ: seq}
        for k, v in ev.items():
            if k in _IMAGE_KEYS:
                for col, val in (v or {}).items():
                    flat[f"{k}.{col}"] = val
            else:
                flat[k] = v
        by_table.setdefault(str(ev.get("table")), []).append(flat)
    return by_table


def _read_parquet_batch(config: dict):
    """Read the parquet transport's files (one per table). Uses the exact
    file list the sensor wrote when present, else lists batch_uri."""
    import pandas as pd

    files = list(config.get("batch_files") or [])
    batch_uri = config.get("batch_uri")
    if not files and batch_uri:
        if "://" in batch_uri:
            import fsspec

            fs, _, paths = fsspec.get_fs_token_paths(batch_uri.rstrip("/") + "/*.parquet")
            protocol = batch_uri.split("://", 1)[0]
            files = [p if "://" in p else f"{protocol}://{p}" for p in sorted(paths)]
        else:
            import glob
            import os

            files = sorted(glob.glob(os.path.join(batch_uri, "*.parquet")))
    return [_read_parquet_file(f) for f in files]


def _nullable_int_dtype(arrow_type):
    """pyarrow integer type -> the matching pandas nullable integer dtype (Int64 etc.)."""
    name = str(arrow_type)  # 'int8' .. 'int64', 'uint8' .. 'uint64'
    return "UInt" + name[4:] if name.startswith("uint") else "Int" + name[3:]


def _read_parquet_file(path):
    """pd.read_parquet, except an integer column holding a null comes back as a pandas
    nullable integer (Int64, ...) instead of float64 -- re-read from the arrow table, so
    big integers keep every digit. Float columns stay float."""
    import pandas as pd

    df = pd.read_parquet(path)
    floated = [c for c in df.columns if df[c].dtype.kind == "f"]
    if not floated:
        return df
    import pyarrow as pa
    import pyarrow.parquet as pq

    if "://" in path:
        import fsspec

        with fsspec.open(path, "rb") as fh:
            table = pq.read_table(fh)
    else:
        table = pq.read_table(path)
    names = table.column_names
    for c in floated:
        if c not in names:
            continue
        i = names.index(c)
        arrow_type = table.schema.field(i).type
        if pa.types.is_integer(arrow_type):
            df[c] = pd.array(table.column(i).to_pylist(), dtype=_nullable_int_dtype(arrow_type))
    return df


def _frame_from_rows(rows: List[dict]):
    """pd.DataFrame(rows), except a column whose values are all Python ints (bools
    excluded) apart from nulls is a nullable Int64 -- pandas alone turns it into float64
    as soon as one row is null. Columns holding any float stay float."""
    import pandas as pd

    df = pd.DataFrame(rows)
    for col in df.columns:
        values = [r.get(col) for r in rows]
        present = [v for v in values if v is not None]
        if present and all(isinstance(v, int) and not isinstance(v, bool) for v in present):
            try:
                df[col] = pd.array(values, dtype="Int64")
            except (OverflowError, TypeError, ValueError):
                pass  # beyond int64: leave pandas' own choice
    return df


def _restore_int_dtypes(df):
    """Nullable integer columns with no nulls left go back to plain numpy ints (int64 etc.),
    so only integer columns that really hold a null come out as Int64."""
    import pandas as pd

    for col in df.columns:
        dtype = df[col].dtype
        if isinstance(dtype, pd.api.extensions.ExtensionDtype) and dtype.kind in "iu" and not df[col].isna().any():
            df[col] = df[col].astype(dtype.numpy_dtype)
    return df


def _image_frame(frame, keep_seq: bool = True):
    """One table's flat frame -> row-image columns + `_cdc_op` + the other
    scalar keys. Deletes take the `before.` image, everything else `after.`
    (an update that sets a column to NULL keeps the NULL)."""
    import pandas as pd

    ops = frame[_OP_COLUMN].astype(str).str.lower() if _OP_COLUMN in frame.columns else pd.Series([""] * len(frame), index=frame.index)
    is_delete = ops == "delete"
    image_cols: List[str] = []
    for c in frame.columns:
        if c.startswith("after.") or c.startswith("before."):
            base = c.split(".", 1)[1]
            if base not in image_cols:
                image_cols.append(base)
    out = {}
    for col in image_cols:
        a = frame[f"after.{col}"] if f"after.{col}" in frame.columns else None
        b = frame[f"before.{col}"] if f"before.{col}" in frame.columns else None
        if a is None:
            s = b.where(is_delete)
        elif b is None or not is_delete.any():
            s = a
        elif is_delete.all():
            s = b
        else:
            s = a.where(~is_delete, b)
        out[col] = s
    result = pd.DataFrame(out, index=frame.index)
    result[_OP_COLUMN] = ops
    for c in frame.columns:
        if c.startswith("after.") or c.startswith("before.") or c == _OP_COLUMN:
            continue
        if c == _SEQ and not keep_seq:
            continue
        result[f"__meta__{c}"] = frame[c]
    return result


# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization


class CdcEventsToDataframeComponent(dg.Component, dg.Model, dg.Resolvable):
    """Asset that turns a CDC monitor sensor's change batch into a DataFrame.

    Wiring: the CDC monitor sensor (`op_name` set to this asset's op name)
    -> a job selecting this asset and its downstream sink (e.g. asset_job)
    -> a CDC-apply sink reading `_cdc_op` (dataframe_to_table
    `operation_column: _cdc_op`, which accepts insert / update / delete).

    Example:
        ```yaml
        type: dagster_community_components.CdcEventsToDataframeComponent
        attributes:
          asset_name: orders_changes
          tables: [orders]
          metadata_columns: [table, log_file, log_pos]
        ```
    """

    asset_name: str = Field(
        description=(
            "Asset key this component produces. Its op name (the key with '/' "
            "replaced by '__') is what the CDC monitor sensor's `op_name` must "
            "be set to, so the sensor's run_config reaches this asset."
        ),
    )
    tables: Optional[List[str]] = Field(
        default=None,
        description=(
            "Keep only changes to these tables: fnmatch patterns ('*', and SQL "
            "'%') matched against each event's `table` exactly as the sensor "
            "emits it (bare 'orders', or 'sales.orders' when the sensor tracks "
            "several schemas/databases). Default: every table in the batch. "
            "With several tables, their columns are unioned into one frame; "
            "set this to one table per asset when feeding a per-table sink."
        ),
    )
    metadata_columns: List[str] = Field(
        default_factory=list,
        description=(
            "Event fields to add as columns after `_cdc_op`, in this order. "
            "Any key the monitor puts on its events works: 'table', 'schema', "
            "'log_file', 'log_pos' (MySQL), 'lsn' (Postgres), 'scn' (Oracle). "
            "'database' is the event's own database (SQL Server multi-database "
            "mode), else the batch's `database`, else the event's `schema` when "
            "the MySQL sensor tracks several `databases`. A field the events do "
            "not carry becomes an all-null column. Default: none."
        ),
    )
    metadata_prefix: str = Field(
        default="",
        description=(
            "Prefix for the metadata column names (e.g. '_cdc_' gives `_cdc_table`, `_cdc_log_pos`), so they "
            "cannot clash with the source table's own columns. Default '': the bare names, as before."
        ),
    )
    on_metadata_collision: Literal["warn", "fail", "keep_source"] = Field(
        default="warn",
        description=(
            "What to do when a metadata column's name (after metadata_prefix) is also a column of the "
            "changed rows -- e.g. a source table with a `table` column. 'warn' (default, the old behaviour "
            "plus a warning): the metadata value replaces the source column. 'fail': raise, naming the "
            "columns. 'keep_source': keep the source column and leave that metadata column out."
        ),
    )
    group_name: Optional[str] = Field(default=None, description="Dagster asset group.")
    description: Optional[str] = Field(default=None, description="Asset description shown in the UI.")
    deps: Optional[List[str]] = Field(
        default=None,
        description="Lineage-only upstream asset keys (e.g. the monitor's source_asset_key).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Change Events (CDC) to Table", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        asset_key = dg.AssetKey.from_user_string(self.asset_name)
        table_patterns = [p.replace("%", "*") for p in (self.tables or [])]
        metadata_columns = list(self.metadata_columns or [])

        @dg.asset(
            key=asset_key,
            group_name=self.group_name,
            description=self.description or "Rows changed in the CDC source, one per change, with _cdc_op.",
            config_schema=dg.Permissive(),
            deps=[dg.AssetKey.from_user_string(d) for d in (self.deps or [])],
            kinds={"pandas"},
        )
        def _cdc_events_asset(context: dg.AssetExecutionContext):
            import pandas as pd

            config = dict(context.op_execution_context.op_config or {})
            if config.get("batch_transport") == "parquet" or config.get("batch_uri") or config.get("batch_files"):
                transport = "parquet"
                frames = _read_parquet_batch(config)
            else:
                transport = "run_config"
                frames = [_frame_from_rows(rows) for rows in _flatten_events(config.get("events") or []).values()]
                if not config:
                    context.log.warning(
                        "No CDC batch in this run's config (run it from the CDC monitor sensor, "
                        "with the sensor's op_name set to this asset's op name); returning an empty frame."
                    )

            if table_patterns:
                frames = [
                    f[f["table"].astype(str).map(lambda t: any(fnmatch.fnmatch(t, p) for p in table_patterns))]
                    if "table" in f.columns else f.iloc[0:0]
                    for f in frames
                ]
            frames = [f for f in frames if len(f)]

            if frames:
                parts = [_image_frame(f) for f in frames]
                df = pd.concat(parts) if len(parts) > 1 else parts[0]
                if f"__meta__{_SEQ}" in df.columns:
                    df = df.sort_values(f"__meta__{_SEQ}", kind="stable")
                df = df.reset_index(drop=True)
            else:
                df = pd.DataFrame({_OP_COLUMN: pd.Series([], dtype=object)})

            image_cols = [c for c in df.columns if not c.startswith("__meta__") and c != _OP_COLUMN]
            out = df[image_cols + [_OP_COLUMN]].copy()
            prefix = self.metadata_prefix or ""
            clashes = [prefix + n for n in metadata_columns if prefix + n in image_cols]
            if clashes:
                msg = (
                    f"metadata column(s) {clashes} have the same name as column(s) of the changed rows; "
                    "set metadata_prefix (e.g. '_cdc_') to keep both."
                )
                if self.on_metadata_collision == "fail":
                    raise ValueError(f"cdc_events_to_dataframe: {msg}")
                if self.on_metadata_collision == "keep_source":
                    context.log.warning(f"{msg} on_metadata_collision='keep_source': the source columns are kept and those metadata columns left out.")
                else:
                    context.log.warning(f"{msg} on_metadata_collision='warn': the metadata values replace the source columns.")
            for name in metadata_columns:
                meta = f"__meta__{name}"
                target = prefix + name
                if target in clashes and self.on_metadata_collision == "keep_source":
                    continue
                if name == "database" and meta not in df.columns:
                    if config.get("database") is not None:
                        out[target] = config.get("database")
                    elif config.get("databases") and "__meta__schema" in df.columns:
                        out[target] = df["__meta__schema"].values
                    else:
                        out[target] = None
                elif meta in df.columns:
                    out[target] = df[meta].values
                else:
                    out[target] = None

            out = _restore_int_dtypes(out)
            ops = out[_OP_COLUMN].value_counts().to_dict() if len(out) else {}
            tables_seen = sorted({str(t) for t in df["__meta__table"]}) if "__meta__table" in df.columns else []
            context.add_output_metadata({
                "dagster/row_count": len(out),
                "row_count": len(out),
                "inserts": int(ops.get("insert", 0)),
                "updates": int(ops.get("update", 0)),
                "deletes": int(ops.get("delete", 0)),
                "tables": ", ".join(tables_seen),
                "batch_transport": transport,
                **({"batch_uri": str(config["batch_uri"])} if config.get("batch_uri") else {}),
            })
            return out

        return dg.Definitions(assets=[_cdc_events_asset])
