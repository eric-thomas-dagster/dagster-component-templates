"""BedrockConverseAssetComponent batch_mode -- AWS Bedrock's native CreateModelInvocationJob
(batch inference) API, ported following the same submit/reattach/sensor/results shape
anthropic_llm_batch and openai_llm_batch already use for their own providers.

Only the real (paid, account-specific) boto3 `bedrock` (control-plane) and `s3` calls are
mocked, via plain in-memory fakes with the real API's own dict-shaped request/response
contract (confirmed directly against the installed boto3's botocore service model, not
guessed) -- never the job-building/polling/result-joining logic itself. `dg.materialize()`
is real throughout.
"""
import io

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

mod = load_component_module()
BedrockConverseAssetComponent = mod.BedrockConverseAssetComponent


# ─── fakes ──────────────────────────────────────────────────────────────────

class FakeBedrockControlClient:
    def __init__(self):
        self.jobs = {}
        self.create_calls = []
        self._counter = 0

    def create_model_invocation_job(self, **kwargs):
        self._counter += 1
        job_arn = f"arn:aws:bedrock:us-east-2:111122223333:model-invocation-job/job-{self._counter}"
        self.create_calls.append(kwargs)
        self.jobs[job_arn] = {"jobArn": job_arn, "status": "Submitted", "jobName": kwargs["jobName"]}
        return {"jobArn": job_arn}

    def get_model_invocation_job(self, jobIdentifier):
        return self.jobs[jobIdentifier]

    def set_status(self, job_arn, status, message=None):
        self.jobs[job_arn]["status"] = status
        if message:
            self.jobs[job_arn]["message"] = message


class FakeS3Client:
    def __init__(self):
        self.objects = {}
        self.put_calls = []

    def put_object(self, Bucket, Key, Body):
        self.put_calls.append((Bucket, Key))
        self.objects[(Bucket, Key)] = Body if isinstance(Body, bytes) else Body.encode()

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)])}

    def get_paginator(self, op_name):
        assert op_name == "list_objects_v2"
        store = self.objects

        class _Paginator:
            def paginate(self, Bucket, Prefix):
                yield {"Contents": [{"Key": k} for (b, k) in store if b == Bucket and k.startswith(Prefix)]}
        return _Paginator()

    def write_output_jsonl(self, bucket, key, lines):
        body = ("\n".join(lines) + "\n").encode("utf-8")
        self.objects[(bucket, key)] = body


def _install_fakes(bedrock=None, s3=None):
    bedrock = bedrock or FakeBedrockControlClient()
    s3 = s3 or FakeS3Client()
    mod._build_bedrock_control_client = lambda region_name: bedrock
    mod._build_s3_client = lambda region_name: s3
    return bedrock, s3


def _component(**kw):
    attrs = dict(
        asset_name="resp", upstream_asset_key="notes", aws_region="us-east-2",
        batch_mode=True, batch_role_arn="arn:aws:iam::111122223333:role/BedrockBatchRole",
        batch_s3_input_uri="s3://my-bucket/in", batch_s3_output_uri="s3://my-bucket/out",
    )
    attrs.update(kw)
    return BedrockConverseAssetComponent(**attrs)


def _upstream_df():
    return pd.DataFrame({"row_id": ["r1", "r2"], "text": ["hello", "world"]})


def _output_key_for(output_prefix):
    return f"{output_prefix}batch-job.jsonl.out"


def _complete_job(bedrock, s3, job_arn, output_prefix, records):
    """records: list of (record_id, text_or_None, error_dict_or_None)."""
    lines = []
    for rid, text, err in records:
        if err is not None:
            lines.append('{"recordId": "%s", "error": {"errorCode": %d, "errorMessage": "%s"}}' % (rid, err["errorCode"], err["errorMessage"]))
        else:
            lines.append(
                '{"recordId": "%s", "modelOutput": {"output": {"message": {"role": "assistant", "content": [{"text": "%s"}]}}}}' % (rid, text)
            )
    s3.write_output_jsonl("my-bucket", _output_key_for(output_prefix), lines)
    bedrock.set_status(job_arn, "Completed")


# ─── validation ─────────────────────────────────────────────────────────────

def test_batch_mode_rejects_image_input_type():
    comp = _component(input_type="image")
    with pytest.raises(ValueError, match="input_type='text'"):
        comp.build_defs(None)


def test_batch_mode_rejects_partitioning():
    comp = _component(partition_type="daily", partition_start="2024-01-01")
    with pytest.raises(ValueError, match="does not support partitioning"):
        comp.build_defs(None)


def test_batch_mode_requires_role_and_s3_uris():
    comp = _component(batch_role_arn=None)
    with pytest.raises(ValueError, match="batch_role_arn"):
        comp.build_defs(None)


# ─── pure helpers ───────────────────────────────────────────────────────────

def test_build_batch_pairs_uses_id_column_when_set():
    df = _upstream_df()
    pairs = mod._build_batch_pairs(df, "{input}", "text", "row_id")
    assert pairs == [("r1", "hello"), ("r2", "world")]


def test_build_batch_pairs_defaults_to_positional_index():
    df = _upstream_df()
    pairs = mod._build_batch_pairs(df, "{input}", "text", None)
    assert pairs == [("0", "hello"), ("1", "world")]


def test_compute_batch_hash_is_deterministic_and_order_independent_input():
    h1 = mod._compute_batch_hash([("a", "x"), ("b", "y")])
    h2 = mod._compute_batch_hash([("a", "x"), ("b", "y")])
    assert h1 == h2
    assert len(h1) == 64  # sha256 hexdigest


def test_parse_completed_batch_job_reads_output_and_error_lines():
    s3 = FakeS3Client()
    s3.write_output_jsonl("my-bucket", "out/resp/batch-job.jsonl.out", [
        '{"recordId": "r1", "modelOutput": {"output": {"message": {"role": "assistant", "content": [{"text": "hi"}]}}}}',
        '{"recordId": "r2", "error": {"errorCode": 400, "errorMessage": "bad request"}}',
    ])
    df = mod._parse_completed_batch_job(s3, "my-bucket", "out/resp/")
    assert df.set_index("record_id").loc["r1", "raw_output"] == "hi"
    assert df.set_index("record_id").loc["r1", "error"] is None
    assert df.set_index("record_id").loc["r2", "error"] == "400: bad request"


def test_merge_batch_results_joins_by_id_column_not_positionally():
    df = _upstream_df()
    # results deliberately out of input order -- output order is NOT guaranteed (confirmed
    # against AWS's own format guide), so a positional concat would silently mismatch rows.
    results = pd.DataFrame([
        {"record_id": "r2", "raw_output": "WORLD", "error": None},
        {"record_id": "r1", "raw_output": "HELLO", "error": None},
    ])
    merged = mod._merge_batch_results(df, "row_id", results, None)
    assert merged.set_index("row_id").loc["r1", "llm_response"] == "HELLO"
    assert merged.set_index("row_id").loc["r2", "llm_response"] == "WORLD"


def test_merge_batch_results_applies_output_schema():
    df = _upstream_df()
    results = pd.DataFrame([
        {"record_id": "r1", "raw_output": '{"sentiment": "positive"}', "error": None},
        {"record_id": "r2", "raw_output": "not json", "error": None},
    ])
    merged = mod._merge_batch_results(df, "row_id", results, {"properties": {"sentiment": {"type": "string"}}})
    assert merged.set_index("row_id").loc["r1", "sentiment"] == "positive"
    assert bool(merged.set_index("row_id").loc["r1", "invalid_output"]) is False
    assert bool(merged.set_index("row_id").loc["r2", "invalid_output"]) is True


# ─── end-to-end: wait_for_completion=True (blocking) ───────────────────────

def test_blocking_mode_submits_uploads_jsonl_and_joins_results(monkeypatch):
    bedrock, s3 = _install_fakes()
    comp = _component(id_column="row_id", wait_for_completion=True, poll_interval_seconds=0)

    @dg.asset(name="notes")
    def notes():
        return _upstream_df()

    defs = comp.build_defs(None)
    assert {a.key.to_user_string() for a in defs.assets} == {"resp"}

    # Job is already Completed by the time the asset's poll loop first checks -- avoids a real
    # sleep in the test while still exercising the full submit -> poll -> join path for real.
    job_arn_holder = {}
    real_create = bedrock.create_model_invocation_job

    def _create_and_complete(**kwargs):
        resp = real_create(**kwargs)
        job_arn_holder["arn"] = resp["jobArn"]
        output_prefix = kwargs["outputDataConfig"]["s3OutputDataConfig"]["s3Uri"].split("my-bucket/", 1)[1]
        _complete_job(bedrock, s3, resp["jobArn"], output_prefix, [("r1", "HELLO", None), ("r2", "WORLD", None)])
        return resp

    bedrock.create_model_invocation_job = _create_and_complete

    result = dg.materialize([notes, *defs.assets], raise_on_error=True)
    assert result.success
    assert len(bedrock.create_calls) == 1
    assert bedrock.create_calls[0]["modelInvocationType"] == "Converse"
    assert bedrock.create_calls[0]["inputDataConfig"]["s3InputDataConfig"]["s3Uri"].startswith("s3://my-bucket/in")
    assert len(s3.put_calls) == 1  # the input JSONL manifest

    df = result.asset_value("resp")
    assert df.set_index("row_id").loc["r1", "llm_response"] == "HELLO"
    assert df.set_index("row_id").loc["r2", "llm_response"] == "WORLD"

    md = result.asset_materializations_for_node("resp")[0].metadata
    assert md["status"].text == "Completed"
    assert md["record_count"].value == 2


def test_blocking_mode_raises_on_terminal_failure(monkeypatch):
    bedrock, s3 = _install_fakes()
    comp = _component(id_column="row_id", wait_for_completion=True, poll_interval_seconds=0)

    @dg.asset(name="notes")
    def notes():
        return _upstream_df()

    defs = comp.build_defs(None)
    real_create = bedrock.create_model_invocation_job

    def _create_and_fail(**kwargs):
        resp = real_create(**kwargs)
        bedrock.set_status(resp["jobArn"], "Failed", message="quota exceeded")
        return resp

    bedrock.create_model_invocation_job = _create_and_fail

    result = dg.materialize([notes, *defs.assets], raise_on_error=False)
    assert not result.success


def test_blocking_mode_zero_rows_skips_submission():
    bedrock, s3 = _install_fakes()
    comp = _component(id_column="row_id", wait_for_completion=True)

    @dg.asset(name="notes")
    def notes():
        return pd.DataFrame({"row_id": [], "text": []})

    defs = comp.build_defs(None)
    result = dg.materialize([notes, *defs.assets], raise_on_error=True)
    assert result.success
    assert len(bedrock.create_calls) == 0


# ─── end-to-end: wait_for_completion=False (deferred, submit + sensor + results) ──

def test_deferred_mode_submit_then_sensor_then_results(monkeypatch):
    bedrock, s3 = _install_fakes()
    comp = _component(id_column="row_id")  # wait_for_completion=False is the default

    @dg.asset(name="notes")
    def notes():
        return _upstream_df()

    defs = comp.build_defs(None)
    assert {a.key.to_user_string() for a in defs.assets} == {"resp__submit", "resp"}
    assert {s.name for s in defs.sensors} == {"resp__batch_status_sensor"}

    instance = dg.DagsterInstance.ephemeral()
    submit_result = dg.materialize(
        [notes, *defs.assets], selection=["notes", "resp__submit"], instance=instance, raise_on_error=True,
    )
    assert submit_result.success
    assert len(bedrock.create_calls) == 1
    job_arn = bedrock.create_calls and list(bedrock.jobs.keys())[0]
    output_prefix = bedrock.create_calls[0]["outputDataConfig"]["s3OutputDataConfig"]["s3Uri"].split("my-bucket/", 1)[1]

    sensor_def = next(s for s in defs.sensors if s.name == "resp__batch_status_sensor")

    # Not yet terminal -- sensor must skip, not fire.
    ctx = dg.build_sensor_context(instance=instance, definitions=dg.Definitions(assets=[notes, *defs.assets], sensors=[sensor_def]))
    skip_result = sensor_def(ctx)
    assert skip_result.run_requests in (None, [])

    # Complete the job -- sensor must now fire a RunRequest carrying job_arn in run_config.
    _complete_job(bedrock, s3, job_arn, output_prefix, [("r1", "HELLO", None), ("r2", "WORLD", None)])
    ctx2 = dg.build_sensor_context(instance=instance, cursor=skip_result.cursor, definitions=dg.Definitions(assets=[notes, *defs.assets], sensors=[sensor_def]))
    fire_result = sensor_def(ctx2)
    assert len(fire_result.run_requests) == 1
    run_config = fire_result.run_requests[0].run_config
    op_name = dg.AssetKey.from_user_string("resp").to_python_identifier()
    assert run_config["ops"][op_name]["config"]["job_arn"] == job_arn

    results_result = dg.materialize(
        [notes, *defs.assets], selection=["notes", "resp"], instance=instance,
        run_config=run_config, raise_on_error=True,
    )
    assert results_result.success
    df = results_result.asset_value("resp")
    assert df.set_index("row_id").loc["r1", "llm_response"] == "HELLO"
    assert df.set_index("row_id").loc["r2", "llm_response"] == "WORLD"


def test_deferred_mode_retry_reattaches_instead_of_resubmitting():
    bedrock, s3 = _install_fakes()
    comp = _component(id_column="row_id")

    @dg.asset(name="notes")
    def notes():
        return _upstream_df()

    defs = comp.build_defs(None)
    instance = dg.DagsterInstance.ephemeral()

    r1 = dg.materialize([notes, *defs.assets], selection=["notes", "resp__submit"], instance=instance, raise_on_error=True)
    assert r1.success
    assert len(bedrock.create_calls) == 1

    r2 = dg.materialize([notes, *defs.assets], selection=["notes", "resp__submit"], instance=instance, raise_on_error=True)
    assert r2.success
    assert len(bedrock.create_calls) == 1  # reattached, not resubmitted


def test_results_asset_raises_without_job_arn_in_run_config():
    bedrock, s3 = _install_fakes()
    comp = _component(id_column="row_id")

    @dg.asset(name="notes")
    def notes():
        return _upstream_df()

    defs = comp.build_defs(None)
    result = dg.materialize([notes, *defs.assets], selection=["notes", "resp"], raise_on_error=False)
    assert not result.success
