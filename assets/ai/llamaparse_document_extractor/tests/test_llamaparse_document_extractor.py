"""LlamaParseDocumentExtractorComponent: real dg.materialize() throughout. The only thing
mocked is the actual network boundary -- llama_cloud.LlamaCloud's constructor (so
_build_llama_cloud_client picks up a fake client) -- never Dagster's own machinery. Fake
responses are plain SimpleNamespace objects matching the REAL llama_cloud.types
.parsing_get_response.ParsingGetResponse shape (job.status/job.error_message/job.tier,
markdown.pages[i].{markdown,page_number,success}, text.pages[i].{text,page_number},
metadata.pages[i].confidence) -- this component's own code only ever does attribute access
(no isinstance checks), confirmed by reading it, so plain SimpleNamespace fakes are faithful."""
from types import SimpleNamespace

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

mod = load_component_module()
LlamaParseDocumentExtractorComponent = mod.LlamaParseDocumentExtractorComponent


def _job(status="COMPLETED", error_message=None, tier="fast", job_id="job-1"):
    return SimpleNamespace(id=job_id, status=status, error_message=error_message, tier=tier)


def _md_page(page_number, text, success=True, error=None):
    if success:
        return SimpleNamespace(markdown=text, page_number=page_number, success=True)
    return SimpleNamespace(error=error, page_number=page_number, success=False)


def _text_page(page_number, text):
    return SimpleNamespace(text=text, page_number=page_number)


def _meta_page(page_number, confidence):
    return SimpleNamespace(page_number=page_number, confidence=confidence)


def _response(*, status="COMPLETED", error_message=None, tier="fast", job_id="job-1",
              markdown_pages=None, text_pages=None, metadata_pages=None):
    return SimpleNamespace(
        job=_job(status=status, error_message=error_message, tier=tier, job_id=job_id),
        markdown=SimpleNamespace(pages=markdown_pages) if markdown_pages is not None else None,
        text=SimpleNamespace(pages=text_pages) if text_pages is not None else None,
        metadata=SimpleNamespace(pages=metadata_pages) if metadata_pages is not None else None,
    )


class _FakeParsing:
    def __init__(self, responses):
        # responses: dict[file_path] -> response, or a single response reused for every call,
        # or a callable(file_path, **kwargs) -> response for tests that need to inspect kwargs.
        self.responses = responses
        self.calls = []

    def parse(self, *, upload_file, tier, version, expand, **kwargs):
        self.calls.append({"upload_file": upload_file, "tier": tier, "version": version, "expand": expand, **kwargs})
        if callable(self.responses):
            return self.responses(upload_file, tier=tier, version=version, expand=expand, **kwargs)
        if isinstance(self.responses, dict):
            return self.responses[upload_file]
        return self.responses


class _FakeClient:
    def __init__(self, responses):
        self.parsing = _FakeParsing(responses)


def _install_fake_llama_cloud(monkeypatch, responses):
    import llama_cloud

    client = _FakeClient(responses)
    monkeypatch.setenv("LLAMA_CLOUD_API_KEY", "test-key")
    monkeypatch.setattr(llama_cloud, "LlamaCloud", lambda **kw: client)
    return client


def _write_local_file(tmp_path, name="doc.pdf", content=b"fake pdf bytes"):
    p = tmp_path / name
    p.write_bytes(content)
    return str(p)


def _materialize_with_upstream_df(component, df):
    @dg.asset(name="upstream")
    def upstream():
        return df

    defs = component.build_defs(None)
    return dg.materialize([upstream, *defs.assets], raise_on_error=True)


def test_requires_exactly_one_of_upstream_asset_key_or_path():
    with pytest.raises(ValueError, match="exactly one of"):
        component = LlamaParseDocumentExtractorComponent(asset_name="parsed")
        component.build_defs(None)


def test_requires_exactly_one_when_both_set():
    with pytest.raises(ValueError, match="exactly one of"):
        component = LlamaParseDocumentExtractorComponent(asset_name="parsed", upstream_asset_key="x", path="y/*.pdf")
        component.build_defs(None)


def test_custom_prompt_rejected_on_fast_tier():
    with pytest.raises(ValueError, match="custom_prompt requires tier"):
        LlamaParseDocumentExtractorComponent(
            asset_name="parsed", upstream_asset_key="x", tier="fast", custom_prompt="steer me",
        )


def test_custom_prompt_allowed_on_non_fast_tier():
    component = LlamaParseDocumentExtractorComponent(
        asset_name="parsed", upstream_asset_key="x", tier="agentic", custom_prompt="steer me",
    )
    assert component.custom_prompt == "steer me"


def test_document_mode_produces_one_row_per_file_with_concatenated_text(monkeypatch, tmp_path):
    f1 = _write_local_file(tmp_path, "a.pdf")
    f2 = _write_local_file(tmp_path, "b.pdf")
    responses = {
        f1: _response(markdown_pages=[_md_page(1, "page one"), _md_page(2, "page two")], metadata_pages=[_meta_page(1, 0.9), _meta_page(2, 0.8)]),
        f2: _response(markdown_pages=[_md_page(1, "solo page")], metadata_pages=[_meta_page(1, 0.95)]),
    }
    client = _install_fake_llama_cloud(monkeypatch, responses)

    component = LlamaParseDocumentExtractorComponent(asset_name="parsed", upstream_asset_key="upstream")
    df = pd.DataFrame([{"local_path": f1}, {"local_path": f2}])
    result = _materialize_with_upstream_df(component, df)

    out = result.asset_value("parsed")
    assert len(out) == 2
    row1 = out[out["file_path"] == f1].iloc[0]
    assert row1["text"] == "page one\n\npage two"
    assert row1["page_count"] == 2
    assert row1["confidence"] == pytest.approx(0.85)
    assert row1["tier_used"] == "fast"
    assert row1["job_id"] == "job-1"
    assert pd.isna(row1["parse_error"])
    assert len(client.parsing.calls) == 2


def test_emit_per_page_produces_one_row_per_page(monkeypatch, tmp_path):
    f1 = _write_local_file(tmp_path)
    responses = {f1: _response(markdown_pages=[_md_page(1, "page one"), _md_page(2, "page two")], metadata_pages=[_meta_page(1, 0.9), _meta_page(2, 0.7)])}
    _install_fake_llama_cloud(monkeypatch, responses)

    component = LlamaParseDocumentExtractorComponent(asset_name="parsed", upstream_asset_key="upstream", emit_per_page=True)
    df = pd.DataFrame([{"local_path": f1}])
    result = _materialize_with_upstream_df(component, df)

    out = result.asset_value("parsed")
    assert len(out) == 2
    assert list(out["page_number"]) == [1, 2]
    assert list(out["text"]) == ["page one", "page two"]
    assert list(out["confidence"]) == [0.9, 0.7]


def test_output_mode_text_reads_from_text_pages(monkeypatch, tmp_path):
    f1 = _write_local_file(tmp_path)
    responses = {f1: _response(text_pages=[_text_page(1, "plain text content")], metadata_pages=[_meta_page(1, 0.5)])}
    _install_fake_llama_cloud(monkeypatch, responses)

    component = LlamaParseDocumentExtractorComponent(asset_name="parsed", upstream_asset_key="upstream", output_mode="text")
    df = pd.DataFrame([{"local_path": f1}])
    result = _materialize_with_upstream_df(component, df)

    out = result.asset_value("parsed")
    assert out.iloc[0]["text"] == "plain text content"


def test_job_level_failure_is_a_soft_per_row_failure_not_a_crash(monkeypatch, tmp_path):
    f1 = _write_local_file(tmp_path, "good.pdf")
    f2 = _write_local_file(tmp_path, "bad.pdf")
    responses = {
        f1: _response(markdown_pages=[_md_page(1, "fine")], metadata_pages=[_meta_page(1, 0.9)]),
        f2: _response(status="FAILED", error_message="unsupported encoding"),
    }
    _install_fake_llama_cloud(monkeypatch, responses)

    component = LlamaParseDocumentExtractorComponent(asset_name="parsed", upstream_asset_key="upstream")
    df = pd.DataFrame([{"local_path": f1}, {"local_path": f2}])
    result = _materialize_with_upstream_df(component, df)

    out = result.asset_value("parsed")
    assert len(out) == 2
    bad_row = out[out["file_path"] == f2].iloc[0]
    assert bad_row["text"] == ""
    assert bad_row["parse_error"] == "unsupported encoding"
    good_row = out[out["file_path"] == f1].iloc[0]
    assert pd.isna(good_row["parse_error"])  # NaN from pandas 3 on


def test_page_level_failure_logs_warning_and_leaves_empty_text_by_default(monkeypatch, tmp_path):
    f1 = _write_local_file(tmp_path)
    responses = {f1: _response(markdown_pages=[_md_page(1, "ok page"), _md_page(2, "", success=False, error="page OCR failed")])}
    _install_fake_llama_cloud(monkeypatch, responses)

    component = LlamaParseDocumentExtractorComponent(asset_name="parsed", upstream_asset_key="upstream", emit_per_page=True)
    df = pd.DataFrame([{"local_path": f1}])
    result = _materialize_with_upstream_df(component, df)

    out = result.asset_value("parsed")
    assert list(out["text"]) == ["ok page", ""]


def test_fail_on_page_error_raises_instead(monkeypatch, tmp_path):
    f1 = _write_local_file(tmp_path)
    responses = {f1: _response(markdown_pages=[_md_page(1, "", success=False, error="page OCR failed")])}
    _install_fake_llama_cloud(monkeypatch, responses)

    component = LlamaParseDocumentExtractorComponent(asset_name="parsed", upstream_asset_key="upstream", fail_on_page_error=True)
    df = pd.DataFrame([{"local_path": f1}])

    @dg.asset(name="upstream")
    def upstream():
        return df

    defs = component.build_defs(None)
    result = dg.materialize([upstream, *defs.assets], raise_on_error=False)
    assert not result.success


def test_missing_api_key_raises_a_clear_environment_error(monkeypatch, tmp_path):
    monkeypatch.delenv("LLAMA_CLOUD_API_KEY", raising=False)
    f1 = _write_local_file(tmp_path)
    component = LlamaParseDocumentExtractorComponent(asset_name="parsed", upstream_asset_key="upstream")
    df = pd.DataFrame([{"local_path": f1}])

    @dg.asset(name="upstream")
    def upstream():
        return df

    defs = component.build_defs(None)
    with pytest.raises(Exception, match="LLAMA_CLOUD_API_KEY"):
        dg.materialize([upstream, *defs.assets], raise_on_error=True)


def test_authentication_error_propagates_uncaught_not_swallowed_per_row(monkeypatch, tmp_path):
    import httpx
    import llama_cloud

    f1 = _write_local_file(tmp_path)
    fake_response = httpx.Response(401, request=httpx.Request("POST", "https://api.cloud.llamaindex.ai/api/v2/parse/upload"))

    class _RaisingParsing:
        def parse(self, **kwargs):
            raise llama_cloud.AuthenticationError("invalid api key", response=fake_response, body=None)

    class _RaisingClient:
        def __init__(self):
            self.parsing = _RaisingParsing()

    monkeypatch.setenv("LLAMA_CLOUD_API_KEY", "test-key")
    monkeypatch.setattr(llama_cloud, "LlamaCloud", lambda **kw: _RaisingClient())

    component = LlamaParseDocumentExtractorComponent(asset_name="parsed", upstream_asset_key="upstream")
    df = pd.DataFrame([{"local_path": f1}])

    @dg.asset(name="upstream")
    def upstream():
        return df

    defs = component.build_defs(None)
    with pytest.raises(llama_cloud.AuthenticationError):
        dg.materialize([upstream, *defs.assets], raise_on_error=True)


def test_prefers_local_path_over_remote_path_column(monkeypatch, tmp_path):
    f1 = _write_local_file(tmp_path)
    responses = {f1: _response(markdown_pages=[_md_page(1, "hi")])}
    _install_fake_llama_cloud(monkeypatch, responses)

    component = LlamaParseDocumentExtractorComponent(asset_name="parsed", upstream_asset_key="upstream")
    df = pd.DataFrame([{"path": "s3://bucket/a.pdf", "local_path": f1}])
    result = _materialize_with_upstream_df(component, df)
    out = result.asset_value("parsed")
    assert out.iloc[0]["file_path"] == f1


def test_remote_path_without_local_path_raises_a_clear_error(monkeypatch):
    component = LlamaParseDocumentExtractorComponent(asset_name="parsed", upstream_asset_key="upstream")
    df = pd.DataFrame([{"path": "s3://bucket/a.pdf"}])
    _install_fake_llama_cloud(monkeypatch, {})

    @dg.asset(name="upstream")
    def upstream():
        return df

    defs = component.build_defs(None)
    with pytest.raises(Exception, match="remote fsspec URI"):
        dg.materialize([upstream, *defs.assets], raise_on_error=True)


def test_direct_path_mode_lists_and_parses_files(monkeypatch, tmp_path):
    f1 = _write_local_file(tmp_path, "x.pdf")
    responses = {f1: _response(markdown_pages=[_md_page(1, "direct mode text")])}
    _install_fake_llama_cloud(monkeypatch, responses)

    component = LlamaParseDocumentExtractorComponent(asset_name="parsed", path=str(tmp_path / "*.pdf"), download=False)
    defs = component.build_defs(None)
    result = dg.materialize(list(defs.assets), raise_on_error=True)
    out = result.asset_value("parsed")
    assert len(out) == 1
    assert out.iloc[0]["text"] == "direct mode text"


def test_custom_prompt_passed_as_agentic_options(monkeypatch, tmp_path):
    f1 = _write_local_file(tmp_path)
    responses = {f1: _response(markdown_pages=[_md_page(1, "hi")])}
    client = _install_fake_llama_cloud(monkeypatch, responses)

    component = LlamaParseDocumentExtractorComponent(
        asset_name="parsed", upstream_asset_key="upstream", tier="agentic", custom_prompt="preserve tables",
    )
    df = pd.DataFrame([{"local_path": f1}])
    _materialize_with_upstream_df(component, df)

    assert client.parsing.calls[0]["agentic_options"] == {"custom_prompt": "preserve tables"}


def test_confidence_absent_when_metadata_not_returned(monkeypatch, tmp_path):
    f1 = _write_local_file(tmp_path)
    responses = {f1: _response(markdown_pages=[_md_page(1, "hi")], metadata_pages=None)}
    _install_fake_llama_cloud(monkeypatch, responses)

    component = LlamaParseDocumentExtractorComponent(asset_name="parsed", upstream_asset_key="upstream")
    df = pd.DataFrame([{"local_path": f1}])
    result = _materialize_with_upstream_df(component, df)
    out = result.asset_value("parsed")
    assert out.iloc[0]["confidence"] is None
