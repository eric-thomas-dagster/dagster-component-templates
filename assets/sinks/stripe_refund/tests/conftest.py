import importlib.util
import pathlib
import sys
import types

import pytest


@pytest.fixture
def mod():
    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location(f"{path.parent.name}_component", path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


class _Listing:
    def __init__(self, items):
        self._items = items

    def auto_paging_iter(self):
        return iter(self._items)


class FakeStripe:
    """In-memory stand-in for the `stripe` SDK: charges, PaymentIntents and refunds; records every call."""

    def __init__(self):
        self.calls = []
        self.charges = {}   # id -> {"id", "amount", "refunded", "payment_intent"}
        self.refunds = []   # dicts like Stripe returns
        self.fail_for = {}  # charge/PI id -> error message raised by Refund.create
        fake = self

        class Charge:
            @staticmethod
            def retrieve(id, **kw):
                fake.calls.append(("Charge.retrieve", id, kw))
                return fake.charges[id]

        class PaymentIntent:
            @staticmethod
            def retrieve(id, **kw):
                fake.calls.append(("PaymentIntent.retrieve", id, kw))
                charge = next((c for c in fake.charges.values() if c.get("payment_intent") == id), None)
                return {"id": id, "latest_charge": charge}

        class Refund:
            @staticmethod
            def list(**kw):
                fake.calls.append(("Refund.list", None, kw))
                if "charge" in kw:
                    items = [r for r in fake.refunds if r["charge"] == kw["charge"]]
                else:
                    items = [r for r in fake.refunds if r.get("payment_intent") == kw["payment_intent"]]
                return _Listing(items)

            @staticmethod
            def create(**kw):
                fake.calls.append(("Refund.create", None, kw))
                target = kw.get("charge") or kw.get("payment_intent")
                if target in fake.fail_for:
                    raise RuntimeError(fake.fail_for[target])
                charge_id = kw.get("charge") or next(
                    c["id"] for c in fake.charges.values() if c.get("payment_intent") == target)
                charge = fake.charges[charge_id]
                refund = {"id": f"re_{len(fake.refunds) + 1}", "object": "refund", "status": "succeeded",
                          "amount": kw.get("amount", charge["amount"]), "currency": "usd", "charge": charge_id,
                          "payment_intent": charge.get("payment_intent"), "metadata": kw.get("metadata", {})}
                fake.refunds.append(refund)
                return refund

        self.Charge, self.PaymentIntent, self.Refund = Charge, PaymentIntent, Refund

    def creates(self):
        return [kw for name, _, kw in self.calls if name == "Refund.create"]


@pytest.fixture
def fake_stripe(monkeypatch):
    fake = FakeStripe()
    module = types.ModuleType("stripe")
    module.Charge, module.PaymentIntent, module.Refund = fake.Charge, fake.PaymentIntent, fake.Refund
    monkeypatch.setitem(sys.modules, "stripe", module)
    monkeypatch.setenv("STRIPE_API_KEY", "sk_test_fake")
    return fake
