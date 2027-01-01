"""LocalParquetIOManagerComponent.

YAML/Component wrapper around `LocalParquetIOManager`. Use `resource_key:
io_manager` to make this the default IO manager for the project.

`backend: polars` reads/writes real polars DataFrames via
`DataFrame.write_parquet`/`pl.read_parquet` -- eager, direct calls, not
`pl.scan_parquet`, so this never touches the upstream `dagster-polars`
package or its `PolarsParquetIOManager` wrapper at all. That matters
because the currently-released `dagster-polars` crashes under Polars 2.0
(`ArgumentRemovedError: rechunk ... removed in version 2.0`, confirmed by
reproducing it directly) -- a real, open upstream bug
(community-integrations#359), not something this repo can fix. This
backend sidesteps it entirely rather than waiting on that PR to merge.
No polars version floor here either (it's an optional backend, like
`dataframe_join`'s).
"""
import dagster as dg
from pydantic import Field
import os
from pathlib import Path
from typing import Any
from collections.abc import Mapping
import pandas as pd


def _sanitize(s: str) -> str:
    return s.replace("[", "--").replace("]", "--").replace(" ", "_").replace("/", "__")


def _is_partition_range(context) -> bool:
    """True when the context covers a partition RANGE (BackfillPolicy.single_run):
    it has asset partitions but no single partition_key."""
    return bool(context.has_asset_partitions) and not context.has_partition_key


def _range_label(context) -> str:
    keys = list(context.asset_partition_keys)
    return f"{keys[0]}...{keys[-1]}" if len(keys) > 1 else str(keys[0])


def _range_items(context, obj, who: str, df_type):
    """Validate a range write: obj must be {partition_key: DataFrame} for exactly the range's keys."""
    keys = list(context.asset_partition_keys)
    if not isinstance(obj, Mapping):
        raise TypeError(
            f"{who}: this output covers a partition range ({_range_label(context)}), e.g. a "
            f"BackfillPolicy.single_run() backfill. A multi-partition output must be a dict "
            f"{{partition_key: DataFrame}} with one entry per partition key {keys}; got {type(obj).__name__}."
        )
    missing = [k for k in keys if k not in obj]
    extra = [k for k in obj if k not in keys]
    if missing or extra:
        raise ValueError(
            f"{who}: dict keys must equal the partition keys of the range. "
            f"Missing: {missing}; unexpected: {extra}."
        )
    for k in keys:
        if not isinstance(obj[k], df_type):
            raise TypeError(f"{who}: value for partition {k!r} must be a DataFrame; got {type(obj[k]).__name__}.")
    return [(k, obj[k]) for k in keys]


class LocalParquetIOManager(dg.ConfigurableIOManager):
    """Reads/writes pandas DataFrames as parquet files in a local directory.

    Partition ranges (single_run backfills): for an asset with
    ``BackfillPolicy.single_run()`` a run covers a range of partitions. The
    asset must then return ``{partition_key: DataFrame}`` covering exactly the
    range's keys; each is written to its own per-partition file. Loading a
    range returns ``{partition_key: DataFrame}``. Single-partition and
    unpartitioned behaviour is unchanged.
    """

    base_dir: str = Field(default="dagster_storage", description="Local directory under which to store assets.")
    create_dir: bool = Field(default=True, description="Create base_dir if missing.")
    backend: str = Field(default="pandas", description="'pandas' or 'polars'. Determines the DataFrame type read/written.")

    def _df_type(self):
        if self.backend == "polars":
            import polars as pl
            return pl.DataFrame
        return pd.DataFrame

    def _path_for(self, context, partition_key=None) -> Path:
        parts = list(context.asset_key.path)
        if partition_key is not None:
            parts.append(partition_key)
        elif context.has_asset_partitions:
            parts.append(context.asset_partition_key)
        sanitized = [_sanitize(str(p)) for p in parts]
        return Path(self.base_dir) / Path(*sanitized).with_suffix(".parquet")

    def _write(self, path: Path, obj) -> None:
        if self.create_dir:
            path.parent.mkdir(parents=True, exist_ok=True)
        if self.backend == "polars":
            obj.write_parquet(path)
        else:
            obj.to_parquet(path, index=False)

    def _read(self, path: Path):
        if self.backend == "polars":
            import polars as pl
            return pl.read_parquet(path)
        return pd.read_parquet(path)

    def handle_output(self, context, obj) -> None:
        if obj is None:
            return
        if _is_partition_range(context):
            items = _range_items(context, obj, "LocalParquetIOManager", self._df_type())
            paths = []
            for key, df in items:
                path = self._path_for(context, key)
                self._write(path, df)
                paths.append(str(path.resolve()))
            context.add_output_metadata({
                "paths": dg.MetadataValue.json(paths),
                "partition_key": dg.MetadataValue.text(_range_label(context)),
                "dagster/row_count": dg.MetadataValue.int(sum(len(df) for _, df in items)),
                "row_count": dg.MetadataValue.int(sum(len(df) for _, df in items)),
            })
            return
        path = self._path_for(context)
        self._write(path, obj)
        context.add_output_metadata({
            "path": dg.MetadataValue.path(str(path.resolve())),
            "dagster/row_count": dg.MetadataValue.int(len(obj)),
            "row_count": dg.MetadataValue.int(len(obj)),
        })

    def load_input(self, context):
        upstream = context.upstream_output
        if _is_partition_range(upstream):
            return {
                key: self._read(self._path_for(upstream, key))
                for key in upstream.asset_partition_keys
            }
        path = self._path_for(upstream)
        return self._read(path)


class LocalParquetIOManagerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Store DataFrames as Parquet files on the local filesystem (dev / no-warehouse)."""

    resource_key: str = Field(
        default="io_manager",
        description="Dagster resource key for this IO manager. Use 'io_manager' to make it the default.",
    )
    base_dir: str = Field(
        default="dagster_storage",
        description="Local directory under which to store assets, e.g. '/tmp/dagster_data'.",
    )
    create_dir: bool = Field(
        default=True,
        description="Create base_dir if it doesn't exist.",
    )
    backend: str = Field(
        default="pandas",
        description="'pandas' or 'polars'. 'polars' reads/writes via `DataFrame.write_parquet`/`pl.read_parquet` directly -- not through the `dagster-polars` package, so it isn't affected by that package's Polars 2.0 incompatibility (community-integrations#359).",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Local Parquet IO Manager', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        backend = (self.backend or "pandas").lower()
        if backend not in ("pandas", "polars"):
            raise ValueError(f"backend must be 'pandas' or 'polars', got {self.backend!r}")
        if backend == "polars":
            try:
                import polars  # noqa: F401
            except ImportError:
                raise ImportError("backend='polars' requested but `polars` is not installed.")

        io_manager = LocalParquetIOManager(
            base_dir=self.base_dir,
            create_dir=self.create_dir,
            backend=backend,
        )
        return dg.Definitions(resources={self.resource_key: io_manager})
