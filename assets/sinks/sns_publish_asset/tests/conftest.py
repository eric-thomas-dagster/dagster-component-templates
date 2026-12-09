"""Test helpers for SnsPublishAssetComponent.

Loads component.py directly via importlib so tests don't require the parent package to be
pip-installed. Only the external service (boto3 SNS client's publish_batch call) is faked;
everything the component itself owns -- batching, entry-building, FIFO validation, partition
filtering, metadata -- runs for real under dg.materialize().
"""
import importlib.util
import pathlib
from types import ModuleType

import dagster as dg
import pandas as pd


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("sns_publish_asset_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def upstream_asset(name="orders_src", rows=None):
    rows = rows if rows is not None else [{"id": 1, "status": "ok"}, {"id": 2, "status": "ok"}]

    @dg.asset(name=name)
    def _up() -> pd.DataFrame:
        return pd.DataFrame(rows)
    return _up


class FakeSnsClient:
    """Records every publish_batch call and returns a real-shaped response: one Successful
    entry per input entry, in the SAME order the real API documents (Id-correlated, not
    necessarily input order) -- unless `fail_ids` (shared across every client instance a given
    install_fake_boto3() call creates -- a fresh client is constructed on EVERY asset
    execution, so per-instance state wouldn't survive a second dg.materialize() call) says
    otherwise, to simulate partial batch failure."""

    def __init__(self, fail_ids, region_name=None, aws_access_key_id=None, aws_secret_access_key=None):
        self.region_name = region_name
        self.aws_access_key_id = aws_access_key_id
        self.aws_secret_access_key = aws_secret_access_key
        self.calls = []
        self.fail_ids = fail_ids
        self._next_message_id = 0

    def publish_batch(self, TopicArn, PublishBatchRequestEntries):
        self.calls.append({"TopicArn": TopicArn, "PublishBatchRequestEntries": PublishBatchRequestEntries})
        successful, failed = [], []
        for entry in PublishBatchRequestEntries:
            if entry["Id"] in self.fail_ids:
                failed.append({"Id": entry["Id"], "Code": "InternalError", "Message": "simulated failure"})
            else:
                self._next_message_id += 1
                successful.append({"Id": entry["Id"], "MessageId": f"msg-{self._next_message_id}"})
        return {"Successful": successful, "Failed": failed}


def install_fake_boto3(monkeypatch):
    """Replace boto3.client (the real boto3 stays importable); restored by monkeypatch. Every
    client this creates shares one `fail_ids` set -- mutate it directly (`fake_fail_ids.add(...)`)
    to affect the NEXT client a later dg.materialize() call constructs."""
    import boto3

    created = []
    fail_ids: set = set()

    def client(service, **kwargs):
        assert service == "sns"
        c = FakeSnsClient(fail_ids, **kwargs)
        created.append(c)
        return c

    monkeypatch.setattr(boto3, "client", client)
    return created, fail_ids
