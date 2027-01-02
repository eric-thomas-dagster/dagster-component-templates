"""DataframeFromFileList Component.

Read every file listed in a column of an upstream DataFrame (e.g. the output of file_lister) and union
them into one DataFrame -- CSV, Excel, Parquet, JSON or JSON Lines, picked by extension or set
explicitly. Or, with read_mode: blob, return one row per file holding its raw bytes.

Motivating examples: Alteryx Dynamic Input (read a list of files) and Blob Input.
"""
import os
from typing import Any, Dict, List, Literal, Optional, Union

import pandas as pd
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    Resolvable,
    asset,
)
from pydantic import Field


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


# BEGIN upstream-asset-key normalization (inlined per component; keep copies identical — see tests/test_upstream_keys.py)
from typing import List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def normalize_upstream_keys(single, plural=None) -> List[str]:
    """Merge ``upstream_asset_key`` / ``upstream_asset_keys`` into one clean list.

    Each argument may be a str, a list/tuple of str, or None. Entries are
    stripped, empties dropped, and duplicates removed (order preserved).
    """
    out: List[str] = []
    for value in (single, plural):
        if value is None:
            continue
        items = [value] if isinstance(value, str) else value
        if not isinstance(items, (list, tuple)):
            raise ValueError(
                f"upstream asset key(s) must be a string or a list of strings, got {value!r}"
            )
        for item in items:
            if not isinstance(item, str):
                raise ValueError(f"upstream asset keys must be strings, got {item!r}")
            item = item.strip()
            if item and item not in out:
                out.append(item)
    return out


def coerce_upstream_input(data, *, component: str, mode: str, optional: bool = True):
    """Rewrite raw component input so both spellings/shapes land on the declared field(s).

    mode "single": declared field is ``upstream_asset_key`` (str); >1 key is an error.
    mode "multi":  declared field is ``upstream_asset_keys`` (list).
    mode "both":   both fields are declared; everything is merged into the plural one.
    """
    if not isinstance(data, dict):
        return data
    if "upstream_asset_key" not in data and "upstream_asset_keys" not in data:
        return data
    keys = normalize_upstream_keys(data.get("upstream_asset_key"), data.get("upstream_asset_keys"))
    out = {k: v for k, v in data.items() if k not in ("upstream_asset_key", "upstream_asset_keys")}
    if mode == "single":
        if len(keys) > 1:
            raise ValueError(f"{component} takes exactly one upstream asset, got {keys}")
        out["upstream_asset_key"] = keys[0] if keys else (None if optional else "")
    else:
        out["upstream_asset_keys"] = keys or (None if optional else [])
    return out
# END upstream-asset-key normalization


# BEGIN file-name-field helper (inlined per file reader; keep copies identical)
def _file_name_value(path, fmt):
    """The source file's name as Alteryx 'Output File Name as Field' gives it: full_path (absolute
    for a local file), name (with extension) or stem (without extension)."""
    import os as _os

    path = _os.fspath(path) if not isinstance(path, str) else path
    if fmt == "full_path":
        return path if "://" in path else _os.path.abspath(path)
    name = path[max(path.rfind("/"), path.rfind("\\")) + 1:]
    if fmt == "name":
        return name
    if fmt == "stem":
        return _os.path.splitext(name)[0]
    raise ValueError(f"file_name_format must be full_path, name or stem (got {fmt!r}).")
# END file-name-field helper


_EXTENSION_FORMATS = {
    ".csv": "csv", ".txt": "csv", ".tsv": "tsv", ".tab": "tsv",
    ".xlsx": "excel", ".xlsm": "excel", ".xls": "excel",
    ".parquet": "parquet", ".pq": "parquet",
    ".json": "json", ".jsonl": "jsonl", ".ndjson": "jsonl",
}


def _format_for(path, fmt):
    """The reader for one file: fmt itself, or (fmt 'auto') the one its extension implies."""
    if fmt and fmt != "auto":
        return fmt
    ext = os.path.splitext(path.split("?", 1)[0])[1].lower()
    if ext not in _EXTENSION_FORMATS:
        raise ValueError(
            f"dataframe_from_file_list: can't tell the format of {path!r} from its extension; set format "
            "(or format_column)."
        )
    return _EXTENSION_FORMATS[ext]


def _read_bytes(path, storage_options=None):
    if "://" in path:
        import fsspec

        with fsspec.open(path, "rb", **(storage_options or {})) as fh:
            return fh.read()
    with open(path, "rb") as fh:
        return fh.read()


class DataframeFromFileListComponent(Component, Model, Resolvable):
    """Read every file listed in an upstream DataFrame's path column and union them (or return their bytes)."""

    asset_name: str = Field(description="Output Dagster asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(
        description="Upstream asset whose DataFrame lists the files to read, one path per row (e.g. a file_lister asset)."
    )
    path_column: str = Field(
        default="path",
        description=(
            "Column of the upstream DataFrame holding each file's path or fsspec URL (default 'path', "
            "file_lister's column; use FullPath with its extended column set). Env vars are expanded; "
            "empty values are skipped."
        ),
    )
    read_mode: Literal["union", "blob"] = Field(
        default="union",
        description=(
            "union (default): read each file as a table and stack them, columns aligned by name (a column "
            "missing from a file is null there). blob: one row per file with its raw bytes in blob_column "
            "and its path in file_name_field (default FileName)."
        ),
    )
    format: Literal["auto", "csv", "tsv", "excel", "parquet", "json", "jsonl"] = Field(
        default="auto",
        description=(
            "Reader for every file. auto (default) picks it from each file's extension: .csv/.txt csv, "
            ".tsv tsv, .xlsx/.xlsm/.xls excel, .parquet parquet, .json json, .jsonl/.ndjson jsonl."
        ),
    )
    format_column: Optional[str] = Field(
        default=None,
        description="Upstream column naming each file's format (csv, tsv, excel, parquet, json, jsonl or auto); overrides format per row.",
    )
    file_name_field: Optional[str] = Field(
        default=None,
        description=(
            "Add a column with this name holding each row's source file (format set by file_name_format). "
            "read_mode union: default unset (no column). read_mode blob: default FileName."
        ),
    )
    file_name_format: Literal["full_path", "name", "stem"] = Field(
        default="full_path",
        description="With file_name_field: full_path (default, absolute path), name (with extension) or stem (without extension).",
    )
    blob_column: str = Field(default="Blob", description="read_mode blob: name of the bytes column (default Blob).")
    delimiter: str = Field(default=",", description="csv files: column delimiter (default ',').")
    encoding: str = Field(default="utf-8", description="csv / tsv / json files: text encoding (default utf-8).")
    has_header: bool = Field(
        default=True,
        description="csv / tsv / excel files: the first row holds the column names (default true). false names columns Field_1..Field_n.",
    )
    keep_default_na: bool = Field(
        default=True,
        description="csv / tsv files: true (default) turns '', 'NA', 'NULL'... into null; false keeps cells as written.",
    )
    sheet_name: Union[str, int] = Field(default=0, description="excel files: sheet name or 0-based position (default 0, the first sheet).")
    on_missing_file: Literal["fail", "skip"] = Field(
        default="fail",
        description="A listed file that doesn't exist: fail (default) fails the run; skip logs a warning and leaves it out.",
    )
    storage_options: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Non-secret fsspec options for remote paths (endpoint_url, anon...). Credentials come from the ambient environment.",
    )
    include_preview_metadata: bool = Field(default=False, description="Add a markdown preview of the output to the asset metadata.")
    preview_rows: int = Field(default=25, ge=1, le=500, description="Rows in the preview metadata.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description shown in the Dagster catalog.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners, e.g. ['team:analytics', 'user@company.com'].")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Extra asset tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the Dagster catalog. Defaults to ['python'].")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (no data passed at runtime).")
    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="FreshnessPolicy max lag in minutes.")
    freshness_cron: Optional[str] = Field(default=None, description="FreshnessPolicy deadline cron.")
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: str = Field(
        default="fixed",
        description="Backoff strategy: 'fixed' (default, same delay every retry), 'linear', or 'exponential'. null/None is treated as 'fixed'.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "kinds", "deps"), tags=("asset_tags",))

    @classmethod
    def get_description(cls) -> str:
        return "Read every file listed in an upstream DataFrame and union them, or return each file's bytes."

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Files From a List", editable=True)

    def read_file(self, path: str, fmt: str) -> pd.DataFrame:
        """Read one listed file with the reader for fmt."""
        so = {"storage_options": self.storage_options} if self.storage_options and "://" in path else {}
        if fmt in ("csv", "tsv"):
            df = pd.read_csv(
                path, sep="\t" if fmt == "tsv" else self.delimiter, encoding=self.encoding,
                header="infer" if self.has_header else None, keep_default_na=self.keep_default_na, **so,
            )
        elif fmt == "excel":
            df = pd.read_excel(path, sheet_name=self.sheet_name, header=0 if self.has_header else None, **so)
        elif fmt == "parquet":
            df = pd.read_parquet(path, **so)
        elif fmt == "json":
            df = pd.read_json(path, encoding=self.encoding, **so)
        elif fmt == "jsonl":
            df = pd.read_json(path, lines=True, encoding=self.encoding, **so)
        else:
            raise ValueError(f"dataframe_from_file_list: unknown format {fmt!r}.")
        if not self.has_header and fmt in ("csv", "tsv", "excel"):
            df.columns = [f"Field_{i + 1}" for i in range(len(df.columns))]
        return df

    def read_list(self, listing: pd.DataFrame, log=None) -> pd.DataFrame:
        """The output for one upstream listing."""
        if self.path_column not in listing.columns:
            raise ValueError(f"dataframe_from_file_list: column {self.path_column!r} is not in the upstream DataFrame.")
        if self.format_column and self.format_column not in listing.columns:
            raise ValueError(f"dataframe_from_file_list: column {self.format_column!r} is not in the upstream DataFrame.")
        name_field = self.file_name_field or ("FileName" if self.read_mode == "blob" else None)
        pieces, blobs = [], []
        for _, row in listing.iterrows():
            raw = row[self.path_column]
            if raw is None or (isinstance(raw, float) and raw != raw) or not str(raw).strip():
                continue
            path = os.path.expandvars(str(raw))
            if "://" not in path and not os.path.exists(path):
                if self.on_missing_file == "skip":
                    if log:
                        log.warning(f"dataframe_from_file_list: {path!r} does not exist; skipped.")
                    continue
                raise FileNotFoundError(f"dataframe_from_file_list: {path!r} does not exist.")
            name = _file_name_value(path, self.file_name_format) if name_field else None
            if self.read_mode == "blob":
                blobs.append({name_field: name, self.blob_column: _read_bytes(path, self.storage_options)})
                continue
            row_fmt = row[self.format_column] if self.format_column else None
            fmt = _format_for(path, str(row_fmt).strip().lower() if isinstance(row_fmt, str) and row_fmt.strip() else self.format)
            df = self.read_file(path, fmt)
            if name_field:
                df[name_field] = name
            pieces.append(df)
        if self.read_mode == "blob":
            return pd.DataFrame(blobs, columns=[name_field, self.blob_column])
        pieces = [p for p in pieces if len(p.columns)]
        return pd.concat(pieces, ignore_index=True, sort=False) if pieces else pd.DataFrame()

    def build_defs(self, load_context: ComponentLoadContext) -> Definitions:
        _self = self
        tags = dict(self.asset_tags or {})
        for kind in self.kinds or ["python"]:
            tags[f"dagster/kind/{kind}"] = ""
        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy

            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()],
            )
        freshness_policy = (
            _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
            if self.freshness_max_lag_minutes is not None else None
        )

        @asset(
            key=AssetKey.from_user_string(self.asset_name),
            ins={"upstream": AssetIn(key=AssetKey.from_user_string(self.upstream_asset_key))},
            group_name=self.group_name,
            description=self.description or DataframeFromFileListComponent.get_description(),
            owners=self.owners or [],
            tags=tags,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
        )
        def _asset(context: AssetExecutionContext, upstream: Any) -> pd.DataFrame:
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
            if isinstance(upstream, dict):
                frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
            df = _self.read_list(upstream, context.log)
            context.log.info(f"dataframe_from_file_list: {len(df)} row(s) from {len(upstream)} listed file(s) (read_mode={_self.read_mode})")
            metadata = {
                "dagster/row_count": MetadataValue.int(len(df)),
                "files_listed": MetadataValue.int(len(upstream)),
                "read_mode": MetadataValue.text(_self.read_mode),
            }
            if _self.include_preview_metadata and len(df) and _self.read_mode == "union":
                try:
                    metadata["preview"] = MetadataValue.md(df.head(_self.preview_rows).to_markdown(index=False))
                except Exception as e:  # noqa: BLE001
                    context.log.warning(f"preview emission failed: {e}")
            context.add_output_metadata(metadata)
            return df

        return Definitions(assets=[_asset])


# BEGIN freshness-policy compat (inlined per component; keep copies identical, see tests/test_freshness_policy_compat.py)
def _freshness_policy_compat(max_lag_minutes, cron_schedule=None):
    """Build a FreshnessPolicy on the current Dagster API (time_window / cron) and on the older constructor."""
    from datetime import timedelta

    from dagster import FreshnessPolicy

    lag = timedelta(minutes=max_lag_minutes)
    if hasattr(FreshnessPolicy, "time_window"):
        if cron_schedule:
            return FreshnessPolicy.cron(deadline_cron=cron_schedule, lower_bound_delta=lag)
        return FreshnessPolicy.time_window(fail_window=lag)
    return FreshnessPolicy(maximum_lag_minutes=max_lag_minutes, cron_schedule=cron_schedule)
# END freshness-policy compat
