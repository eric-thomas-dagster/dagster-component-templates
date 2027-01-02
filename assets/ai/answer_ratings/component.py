"""AnswerRatingsComponent -- keeps what people think of an agent's answers in the receipt store.

One asset. Each run of it is one rating of one answer: good, not good, or none to take an earlier one back. What to rate is the run's
config, so a rating can come from the launchpad in Dagster, Dagster+'s API, a sensor, or an app. It works for every agent that writes
receipts (``receipts`` on agentic_pipeline), with or without a knowledge base.

The ratings live where the context_receipt_store keeps its receipts, such as a Postgres database, and nowhere else. The store's usage
sensor then puts them on the agent's assets, where asset checks such as agent_health_checks read them.
"""
import os
from enum import Enum
from typing import Any, Dict, List, Optional

import dagster as dg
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


# How something that wants to give ratings finds this asset. The value says what it takes.
RATES_TAG = "dagster-community/keeps-ratings"


class Rating(Enum):
    good = "good"
    not_good = "not_good"
    none = "none"


SIGNALS = {Rating.good: "thumbs_up", Rating.not_good: "thumbs_down"}


class RatingConfig(dg.Config):
    receipt_ids: List[str] = Field(description="The receipt of the answer: receipt_id in the metadata of the agent's asset. Also the receipts of what it looked up for it, when those have their own.")
    rating: Rating = Field(description="good, not_good, or none to take an earlier rating back.")
    rated_by: Optional[str] = Field(default=None, description="Who says so. Their newer rating of the same answer replaces the older one. Default: rated_by of the component.")


def lost_on_dagster_plus(store: Any) -> bool:
    """Whether the store is a file that is gone when this run ends."""
    return bool(os.environ.get("DAGSTER_CLOUD_DEPLOYMENT_NAME")) and type(store).__name__ == "ContextReceiptStore"


class AnswerRatingsComponent(dg.Component, dg.Model, dg.Resolvable):
    """An asset that keeps ratings of an agent's answers in the receipt store. Each run is one rating."""

    asset_name: str = Field(default="answer_ratings", description="Name of the asset.")
    store_resource_key: str = Field(default="context_receipts", description="Name (resource_key) of the context_receipt_store the agent writes its receipts to.", json_schema_extra={"ui:widget": "resource-picker"})
    rated_by: str = Field(default="dagster", description="Who a rating is by when the run doesn't say. One person's newer rating of an answer replaces the older one.")
    group_name: Optional[str] = Field(default="context_receipts", description="Asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners (team:name or emails).")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Tags added to the asset.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "kinds"), csv=(), tags=("asset_tags",))

    @model_validator(mode="after")
    def _check(self):
        if not self.rated_by.strip():
            raise ValueError("rated_by must say who a rating is by, such as 'dagster'")
        return self

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        store_key, somebody = self.store_resource_key, self.rated_by.strip()

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            group_name=self.group_name,
            description=self.description or "Puts a rating of an agent's answer in the receipt store. Each run is one rating.",
            owners=self.owners or [],
            tags={**(self.asset_tags or {}), RATES_TAG: "config", **{f"dagster/kind/{k}": "" for k in (self.kinds or ["python", "feedback"])}},
            required_resource_keys={store_key},
        )
        def _rate(context: dg.AssetExecutionContext, config: RatingConfig) -> dg.MaterializeResult:
            store = getattr(context.resources, store_key)
            who = (config.rated_by or "").strip() or somebody
            asked = list(dict.fromkeys(r.strip() for r in config.receipt_ids if r.strip()))
            known = [r for r in asked if store.get_receipt(r) is not None]
            if not known:
                raise dg.Failure(
                    f"The receipt store has no receipt {', '.join(asked) or 'like that'}, so there is nothing to put a rating on."
                    + (" The store is a file here, and Dagster+ throws files away after each run. Give it a database: backend: sql." if lost_on_dagster_plus(store) else ""),
                    allow_retries=False)
            for receipt in known:
                if config.rating is Rating.none:
                    store.retract_outcome(receipt, who, actor=who)
                else:
                    store.record_outcome(receipt, signal=SIGNALS[config.rating], source="answer_ratings", outcome_ref=who)
            # A store that writes in the background has to be done before the run is.
            if callable(getattr(store, "flush", None)):
                store.flush()
            return dg.MaterializeResult(metadata={
                "receipt_ids": known, "rating": config.rating.value, "rated_by": who, **({"unknown_receipt_ids": missing} if (missing := [r for r in asked if r not in known]) else {})})

        return dg.Definitions(assets=[_rate])
