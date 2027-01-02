"""StripeRefundComponent -- issue Stripe refunds for the rows of an upstream DataFrame.

One refund per row, against a charge (`charge_id_column`) or a PaymentIntent
(`payment_intent_id_column`). The asset's output is a DataFrame with one row per
input row: the target ids, the refund id, a status, the amount and any error.

Never refunds twice:
  * Every create carries an Idempotency-Key: the row's `idempotency_key_column`
    value, or one derived from (charge/PaymentIntent id, amount). A retry of the
    same request within Stripe's 24-hour idempotency window returns the original
    refund instead of creating a second one.
  * The key is also stamped on the refund as `metadata.dagster_idempotency_key`.
    With `skip_already_refunded` (default on), each row first checks the charge's
    existing refunds through the Stripe API and is skipped if the charge is fully
    refunded or already carries a refund with that key -- this holds after the
    24-hour window too.
  * A row repeating an idempotency key already handled earlier in the same run
    is skipped without any API call.

Errors: a failing row is recorded (`status=error`, `error=<message>`) and the
remaining rows are still processed. With `fail_on_error` (default on) the run
then fails, listing the errors; refunds already issued are safe to retry because
of the guards above. Set `fail_on_error: false` to finish the run and inspect the
error rows downstream.

`dry_run` validates and logs every row and makes no Stripe API calls at all.

Auth: a Stripe secret or restricted key in the env var named by `api_key_env_var`
(default STRIPE_API_KEY). A restricted key needs Refunds write, plus Charges and
PaymentIntents read for `skip_already_refunded`.
"""
import hashlib
import os
from typing import Any, Dict, List, Optional, Union

import dagster as dg
from pydantic import Field, model_validator

_VALID_REASONS = {"duplicate", "fraudulent", "requested_by_customer"}
_OUTPUT_COLUMNS = [
    "row_index", "charge_id", "payment_intent_id", "refund_id", "status", "refund_status",
    "amount", "currency", "idempotency_key", "error",
]
IDEMPOTENCY_METADATA_KEY = "dagster_idempotency_key"


def _is_blank(value: Any) -> bool:
    import math

    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    if isinstance(value, str) and not value.strip():
        return True
    try:
        import pandas as pd

        if value is pd.NA or value is pd.NaT:
            return True
    except Exception:  # pragma: no cover - pandas always present at runtime
        pass
    return False


def _field(obj: Any, key: str) -> Any:
    """Read a field from a Stripe object (not a dict since stripe-python 13) or a plain dict."""
    if obj is None:
        return None
    if isinstance(obj, dict):
        return obj.get(key)
    try:
        return obj[key]
    except (KeyError, TypeError, IndexError):
        return getattr(obj, key, None)


def parse_amount(value: Any) -> Optional[int]:
    """Amount in the currency's minor units (cents). Blank means a full refund (None)."""
    if _is_blank(value):
        return None
    if isinstance(value, bool):
        raise ValueError(f"amount must be a positive integer in minor units, got {value!r}")
    try:
        number = float(str(value).strip())
    except ValueError:
        raise ValueError(f"amount must be a positive integer in minor units, got {value!r}") from None
    if not number.is_integer() or number <= 0:
        raise ValueError(f"amount must be a positive integer in minor units (e.g. 500 for $5.00), got {value!r}")
    return int(number)


def derive_idempotency_key(target_id: str, amount: Optional[int]) -> str:
    """Deterministic key from (charge or PaymentIntent id, amount): the same row always maps to the same key."""
    digest = hashlib.sha256(f"{target_id}:{amount if amount is not None else 'full'}".encode("utf-8")).hexdigest()
    return f"dagster-refund-{digest[:32]}"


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


# BEGIN connection helper (inlined per component; keep copies identical, see tests/test_connection_helper.py)
def _use_connection(component, context, settings, required=(), service=None, key="resource_key"):
    """Fill the settings a step leaves empty from the connection its `resource_key` (or the setting in `key`) names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value. `service` is what a service login
    has to be for. A step that practises until told otherwise (demo_mode) stops doing so."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    chosen = getattr(component, key)

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {chosen!r} reads {match.group(1)}, which isn't set.")
        return value

    if chosen:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        # Read once per load of the project, and kept on that load: with hundreds of steps this is most of the loading time.
        tree = getattr(context, "component_tree", None)
        kept = getattr(tree, "_library_connections", None)
        if kept is None or kept[0] != root:
            kept = (root, [])
            for path in sorted(root.rglob("*.yaml")):
                if path.name not in ("defs.yaml", "component.yaml"):
                    continue
                text = path.read_text(encoding="utf-8")
                if "ResourceComponent" not in text:
                    continue
                for doc in yaml.safe_load_all(text):
                    if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                        continue
                    attributes = doc.get("attributes") or {}
                    name = attributes.get("resource_key")
                    if not name:  # left out: the connection goes by its component's default name
                        module, _, cls = doc["type"].rpartition(".")
                        try:
                            name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                        except (ImportError, AttributeError, KeyError, ValueError):
                            continue
                    kept[1].append((name, attributes))
            try:
                object.__setattr__(tree, "_library_connections", kept)
            except (AttributeError, TypeError):
                pass  # no such object here (a test, another Dagster version): the next step reads them again
        found = next((a for n, a in reversed(kept[1]) if n == chosen), None)
        others = [str(n) for n, _ in kept[1]]
        if found is None:
            raise ValueError(
                f"{key}={chosen!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        if service and found.get("service") != service:
            raise ValueError(f"The connection {chosen!r} is for {found.get('service') or 'something else'}. This step needs one for {service}.")
        updates = {}
        if "demo_mode" in type(component).model_fields and "demo_mode" not in component.model_fields_set:
            updates["demo_mode"] = False
        for mine, theirs in settings.items():
            now, field = getattr(component, mine), type(component).model_fields[mine]
            value = found.get(theirs.lstrip("$"))
            if value in (None, "") or not (now in (None, "") or now == field.default):
                continue
            if theirs.startswith("$"):
                value = os.environ.get(value)
                if value and "Dict" in str(field.annotation):
                    value = json.loads(value)
            elif isinstance(value, str):
                value = re.sub(r"\{\{\s*env(?:\.|\(['\"])(\w+)(?:['\"]\))?\s*\}\}", _env, value)
            if value is not None:
                updates[mine] = value
        component = component.model_copy(update=updates)
    missing = [name for name in required if getattr(component, name) in (None, "")]
    if missing:
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or {key} to a connection that has it.")
    return component
# END connection helper


class StripeRefundComponent(dg.Component, dg.Model, dg.Resolvable):
    """Issue Stripe refunds for the rows of an upstream DataFrame (one refund per row).

    Example:
        ```yaml
        type: dagster_community_components.StripeRefundComponent
        attributes:
          asset_name: stripe_refunds_issued
          upstream_asset_key: approved_refunds
          charge_id_column: charge_id
          amount_column: refund_amount_cents
          reason_column: refund_reason
          metadata_columns: [ticket_id, approved_by]
          dry_run: true
        ```
    """

    asset_name: str = Field(description="Name of the asset this component creates (one row per input row: refund id, status, amount, error).")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream asset providing the DataFrame of refunds to issue, one row per refund.")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Stripe connection in this project (a stripe_resource component). It fills in whichever of these are left empty: api_key_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_key_env_var: str = Field(
        default="STRIPE_API_KEY",
        description="Env var holding the Stripe secret (sk_...) or restricted (rk_...) key. Not needed for dry_run.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    charge_id_column: Optional[str] = Field(
        default=None,
        description="Column holding the Stripe charge id (ch_...) to refund. Set exactly one of charge_id_column / payment_intent_id_column.",
    )
    payment_intent_id_column: Optional[str] = Field(
        default=None,
        description="Column holding the Stripe PaymentIntent id (pi_...) to refund. Set exactly one of charge_id_column / payment_intent_id_column.",
    )
    amount_column: Optional[str] = Field(
        default=None,
        description="Column holding the amount to refund in the currency's minor units (e.g. 500 = $5.00). Unset, or a blank value, refunds the full remaining amount.",
    )
    reason_column: Optional[str] = Field(
        default=None,
        description="Column holding the refund reason: duplicate, fraudulent or requested_by_customer. Blank values send no reason; any other value is an error row.",
    )
    metadata_columns: List[str] = Field(
        default_factory=list,
        description="Columns copied into the refund's Stripe metadata (column name as the key). Blank values are left out.",
    )
    idempotency_key_column: Optional[str] = Field(
        default=None,
        description=(
            "Column holding a per-row idempotency key. Unset (or blank) derives one from the charge/PaymentIntent id + amount, "
            "so a retry never refunds the same row twice. Use your own key to issue two identical partial refunds on one charge."
        ),
    )
    skip_already_refunded: bool = Field(
        default=True,
        description=(
            "Before creating, check the charge's existing refunds via the Stripe API and skip the row if the charge is fully "
            "refunded or already has a refund with this row's idempotency key."
        ),
    )
    dry_run: bool = Field(default=False, description="Validate and log every row but make no Stripe API calls; rows get status dry_run.")
    fail_on_error: bool = Field(
        default=True,
        description="Fail the run if any row errors (after trying the rest). Set false to finish and keep error rows in the output.",
    )
    group_name: Optional[str] = Field(default="stripe", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Catalog tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (auto-includes 'stripe').")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'metadata_columns'), csv=(), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @model_validator(mode="after")
    def _check(self):
        if bool(self.charge_id_column) == bool(self.payment_intent_id_column):
            raise ValueError("StripeRefundComponent: set exactly one of charge_id_column or payment_intent_id_column.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Stripe Refund", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"api_key_env_var": "api_key_env_var"})
        component = self
        kinds = set(self.kinds) if self.kinds else set()
        kinds.add("stripe")

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))},
            group_name=self.group_name,
            description=self.description or "Issues Stripe refunds for the rows of an upstream DataFrame.",
            owners=self.owners,
            tags=self.tags,
            kinds=kinds,
        )
        def _refund(context: dg.AssetExecutionContext, upstream: Any):
            return component._run(context, upstream)

        return dg.Definitions(assets=[_refund])

    # -- execution ---------------------------------------------------------

    def _run(self, context, upstream):
        import pandas as pd

        if hasattr(upstream, "value") and hasattr(upstream, "metadata"):  # an Output/MaterializeResult wrapper
            upstream = upstream.value
        if isinstance(upstream, pd.DataFrame):
            df = upstream
        elif isinstance(upstream, dict):
            df = pd.DataFrame([upstream])
        else:
            df = pd.DataFrame(upstream)

        id_column = self.charge_id_column or self.payment_intent_id_column
        wanted = [id_column, self.amount_column, self.reason_column, self.idempotency_key_column, *self.metadata_columns]
        missing = [c for c in wanted if c and c not in df.columns]
        if missing:
            raise dg.Failure(f"Columns not in upstream: {missing}. Available: {list(df.columns)}")

        stripe = None
        api_key = None
        if not self.dry_run and len(df):
            api_key = os.environ.get(self.api_key_env_var)
            if not api_key:
                raise dg.Failure(f"env var {self.api_key_env_var!r} is unset -- set it to your Stripe secret or restricted key.")
            try:
                import stripe  # noqa: F811 - imported lazily so the module loads without the SDK
            except ImportError as exc:
                raise ImportError("StripeRefundComponent needs the Stripe SDK: pip install stripe") from exc

        rows: List[Dict[str, Any]] = []
        errors: List[str] = []
        seen_keys: set = set()
        for index, record in df.iterrows():
            row = self._process_row(context, stripe, api_key, index, record.to_dict(), seen_keys)
            if row["status"] == "error":
                errors.append(f"row {index}: {row['error']}")
            rows.append(row)

        out = pd.DataFrame(rows, columns=_OUTPUT_COLUMNS)
        counts = out["status"].value_counts().to_dict() if len(out) else {}
        refunded = int(counts.get("refunded", 0))
        skipped = int(counts.get("skipped_already_refunded", 0))
        refunded_amounts = out.loc[out["status"] == "refunded", "amount"].dropna()
        context.log.info(
            f"Stripe refunds: {refunded} refunded, {skipped} skipped (already refunded), "
            f"{int(counts.get('dry_run', 0))} dry_run, {len(errors)} errors, of {len(out)} rows."
        )
        if errors:
            context.log.error("First errors:\n" + "\n".join(errors[:5]))
        context.add_output_metadata({
            "dry_run": self.dry_run,
            "rows_total": len(out),
            "refunded": refunded,
            "skipped": skipped,
            "errors": len(errors),
            "amount_refunded": int(refunded_amounts.sum()) if len(refunded_amounts) else 0,
            "status_counts": dg.MetadataValue.json({str(k): int(v) for k, v in counts.items()}),
        })
        if errors and self.fail_on_error:
            raise dg.Failure(
                f"{len(errors)} Stripe refund row(s) failed ({refunded} refunded before the failure; re-running is safe): "
                + "; ".join(errors[:5])
            )
        return out

    def _process_row(self, context, stripe, api_key, index, record: Dict[str, Any], seen_keys: set) -> Dict[str, Any]:
        def value(col: Optional[str]):
            if not col:
                return None
            v = record.get(col)
            return None if _is_blank(v) else v

        target = value(self.charge_id_column or self.payment_intent_id_column)
        target = str(target).strip() if target is not None else None
        by_charge = bool(self.charge_id_column)
        row: Dict[str, Any] = {
            "row_index": index, "charge_id": target if by_charge else None,
            "payment_intent_id": None if by_charge else target, "refund_id": None, "status": None,
            "refund_status": None, "amount": None, "currency": None, "idempotency_key": None, "error": None,
        }
        try:
            if not target:
                raise ValueError(f"{'charge' if by_charge else 'PaymentIntent'} id is blank")
            amount = parse_amount(value(self.amount_column))
            row["amount"] = amount
            reason = value(self.reason_column)
            reason = str(reason).strip() if reason is not None else None
            if reason is not None and reason not in _VALID_REASONS:
                raise ValueError(f"reason must be one of {sorted(_VALID_REASONS)}, got {reason!r}")
            own_key = value(self.idempotency_key_column)
            key = str(own_key).strip() if own_key is not None else derive_idempotency_key(target, amount)
            row["idempotency_key"] = key
            metadata = {c: str(value(c)) for c in self.metadata_columns if value(c) is not None}
            metadata[IDEMPOTENCY_METADATA_KEY] = key

            if key in seen_keys:
                row["status"] = "skipped_already_refunded"
                row["error"] = "idempotency key repeats an earlier row in this run"
                return row
            seen_keys.add(key)

            params: Dict[str, Any] = {("charge" if by_charge else "payment_intent"): target, "metadata": metadata}
            if amount is not None:
                params["amount"] = amount
            if reason is not None:
                params["reason"] = reason

            if self.dry_run:
                row["status"] = "dry_run"
                context.log.info(f"[DRY-RUN] would create Stripe refund {params} (idempotency_key={key})")
                return row

            if self.skip_already_refunded:
                existing = self._existing_refund(stripe, api_key, by_charge, target, key)
                if existing is not None:
                    charge_id, refund = existing
                    row["status"] = "skipped_already_refunded"
                    if charge_id and not row["charge_id"]:
                        row["charge_id"] = charge_id
                    if refund is not None:
                        row.update(refund_id=_field(refund, "id"), refund_status=_field(refund, "status"),
                                   amount=_field(refund, "amount"), currency=_field(refund, "currency"))
                    return row

            refund = stripe.Refund.create(api_key=api_key, idempotency_key=key, **params)
            row.update(
                status="refunded", refund_id=_field(refund, "id"), refund_status=_field(refund, "status"),
                amount=_field(refund, "amount") if _field(refund, "amount") is not None else amount,
                currency=_field(refund, "currency"),
            )
            if not row["charge_id"]:
                charge = _field(refund, "charge")
                row["charge_id"] = charge if isinstance(charge, str) else _field(charge, "id")
            if refund_status_failed(row["refund_status"]):
                row.update(status="error", error=f"Stripe refund {row['refund_id']} has status {row['refund_status']}")
        except Exception as e:  # noqa: BLE001 - one bad row must not stop the rest
            row.update(status="error", error=f"{type(e).__name__}: {e}")
        return row

    def _existing_refund(self, stripe, api_key, by_charge: bool, target: str, key: str):
        """Return (charge_id, refund_or_None) if this row should be skipped, else None.

        Skips when a non-failed refund on the charge carries this row's idempotency key in its metadata, or when the
        charge has nothing left to refund."""
        if by_charge:
            charge = stripe.Charge.retrieve(target, api_key=api_key)
        else:
            intent = stripe.PaymentIntent.retrieve(target, api_key=api_key, expand=["latest_charge"])
            charge = _field(intent, "latest_charge")
            if isinstance(charge, str):
                charge = stripe.Charge.retrieve(charge, api_key=api_key)
        charge_id = _field(charge, "id")

        listing = stripe.Refund.list(api_key=api_key, limit=100, **({"charge": target} if by_charge else {"payment_intent": target}))
        refunds = listing.auto_paging_iter() if hasattr(listing, "auto_paging_iter") else (_field(listing, "data") or [])
        for refund in refunds:
            if refund_status_failed(_field(refund, "status")):
                continue
            if (_field(_field(refund, "metadata"), IDEMPOTENCY_METADATA_KEY)) == key:
                return charge_id, refund
        if charge is not None and _field(charge, "refunded"):
            return charge_id, None
        return None


def refund_status_failed(status: Optional[str]) -> bool:
    return status in ("failed", "canceled")
