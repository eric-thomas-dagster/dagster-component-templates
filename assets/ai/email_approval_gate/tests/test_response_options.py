"""response_options: branch-selection mode (the Airflow HITLBranchOperator use case) --
the responder picks ONE of N named options instead of a binary approve/reject. The written
token gains `selected_option`; `approved` stays `true` iff the FIRST configured option was
picked, so composition with HumanApprovalGateComponent (which only reads `approved`) is
unchanged. A downstream pipeline branches on `selected_option` the same way `conditional_asset`
branches on a chosen multi_asset output today.

Real dg.materialize()/real sensor invocation throughout (dg.build_sensor_context /
sensor_def(ctx), same convention slack_agent_request_sensor's own tests use) -- only
_send_email and the IMAP connection (_connect_imap) are faked, never the classification or
quorum logic itself."""
import email
import json
from email.message import EmailMessage as _StdEmailMessage

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()


def _basic_kwargs(tmp_path, **overrides):
    base = dict(
        asset_name="gate",
        upstream_asset_key="upstream_x",
        approval_dir=str(tmp_path),
        smtp_server="smtp.example.com",
        smtp_username_env_var="SMTP_USER",
        smtp_password_env_var="SMTP_PASS",
        from_email="bot@example.com",
        to_emails=["approver@example.com"],
        imap_server="imap.example.com",
        imap_username_env_var="SMTP_USER",
        imap_password_env_var="SMTP_PASS",
        approver_allowlist=["approver@example.com", "approver2@example.com"],
    )
    base.update(overrides)
    return base


def _upstream():
    @dg.asset(name="upstream_x")
    def upstream_x():
        return "content"
    return upstream_x


class _FakeImapConn:
    """Minimal fake standing in for imaplib's IMAP4(_SSL): one canned search result,
    one canned message per uid. Mirrors exactly the subset of the real API
    `_watcher` actually calls (`.uid("search", ...)`, `.uid("fetch", uid, "(RFC822)")`,
    `.logout()`)."""
    def __init__(self, messages):
        # messages: list of real email.message.EmailMessage objects
        self._messages = messages

    def uid(self, cmd, *args):
        if cmd == "search":
            uids = b" ".join(str(i).encode() for i in range(len(self._messages)))
            return ("OK", [uids] if uids else [b""])
        if cmd == "fetch":
            uid = int(args[0])
            raw = self._messages[uid].as_bytes()
            return ("OK", [(b"1 (RFC822 {%d}" % len(raw), raw)])
        raise AssertionError(f"unexpected uid() command in fake IMAP conn: {cmd}")

    def logout(self):
        pass


def _reply(*, from_addr, subject, first_body_line):
    msg = _StdEmailMessage()
    msg["From"] = from_addr
    msg["Subject"] = subject
    msg["To"] = "bot@example.com"
    msg.set_content(first_body_line + "\n")
    return email.message_from_bytes(msg.as_bytes())


def _post_and_get_sidecar(monkeypatch, tmp_path, **comp_overrides):
    """Builds the component, materializes the posted asset (mocking the actual SMTP
    send), and returns (component, sensor_def, approval_dir)."""
    monkeypatch.setenv("SMTP_USER", "bot@example.com")
    monkeypatch.setenv("SMTP_PASS", "pw")
    monkeypatch.setattr(mod, "_send_email", lambda **kw: None)
    comp = mod.EmailApprovalGateComponent(**_basic_kwargs(tmp_path, **comp_overrides))
    defs = comp.build_defs(None)
    posted = next(a for a in defs.assets if hasattr(a, "node_def") and "posted" in str(a.node_def.name))
    result = dg.materialize([posted, _upstream()], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    sensor_def = defs.sensors[0]
    return comp, sensor_def


def _run_sensor_with_fake_messages(monkeypatch, sensor_def, messages):
    monkeypatch.setattr(mod, "_connect_imap", lambda **kw: _FakeImapConn(messages))
    ctx = dg.build_sensor_context()
    return sensor_def(ctx)


def _read_token(tmp_path):
    files = list(tmp_path.glob("*.json"))
    tokens = [f for f in files if not f.name.endswith(".email_state.json")]
    assert len(tokens) == 1, f"expected exactly one token file, got {[f.name for f in files]}"
    return json.loads(tokens[0].read_text(encoding="utf-8"))


# ── _classify_reply_option: pure unit tests, no mocking at all ──────────────────────────

def test_classify_reply_option_matches_subject_tag():
    assert mod._classify_reply_option("Re: [SELL]", "", ["BUY", "SELL", "HOLD"]) == "SELL"


def test_classify_reply_option_matches_first_body_line_case_insensitive():
    assert mod._classify_reply_option("Re: decision", "hold\nsome more text", ["BUY", "SELL", "HOLD"]) == "HOLD"


def test_classify_reply_option_ambiguous_subject_returns_none():
    # Both BUY and BUYBACK-ish overlap is contrived; use two options that both literally
    # appear in the same subject to force a real ambiguous match.
    assert mod._classify_reply_option("Re: [BUY] or [SELL]?", "", ["BUY", "SELL", "HOLD"]) is None


def test_classify_reply_option_no_match_returns_none():
    assert mod._classify_reply_option("Re: decision", "no idea what to do", ["BUY", "SELL", "HOLD"]) is None


def test_classify_reply_option_ignores_quoted_lines_in_body():
    body = "> SELL (quoted from someone else)\nBUY\nmore text"
    assert mod._classify_reply_option("Re: decision", body, ["BUY", "SELL", "HOLD"]) == "BUY"


# ── Component-level validation ──────────────────────────────────────────────────────────

def test_response_options_requires_at_least_two_entries(tmp_path):
    with pytest.raises(ValueError, match="response_options needs >= 2 entries"):
        mod.EmailApprovalGateComponent(**_basic_kwargs(tmp_path, response_options=["ONLY_ONE"]))


def test_response_options_unset_is_fine_back_compat(tmp_path):
    # Must not raise -- the field is optional and absent by default.
    mod.EmailApprovalGateComponent(**_basic_kwargs(tmp_path))


# ── End-to-end: sensor resolves a branch-selecting reply ────────────────────────────────

def test_a_selected_option_resolves_to_a_token_naming_that_exact_option(monkeypatch, tmp_path):
    comp, sensor_def = _post_and_get_sidecar(
        monkeypatch, tmp_path,
        response_options=["BUY", "SELL", "HOLD"],
        required_approvers=1,
    )
    messages = [_reply(from_addr="approver@example.com", subject="Re: decision", first_body_line="SELL")]
    _run_sensor_with_fake_messages(monkeypatch, sensor_def, messages)
    token = _read_token(tmp_path)
    assert token["selected_option"] == "SELL"
    # SELL is not response_options[0] ("BUY") -> approved must be False, so composing
    # unchanged with HumanApprovalGateComponent (binary approved-only reader) is safe.
    assert token["approved"] is False


def test_the_first_configured_option_maps_to_approved_true(monkeypatch, tmp_path):
    comp, sensor_def = _post_and_get_sidecar(
        monkeypatch, tmp_path,
        response_options=["BUY", "SELL", "HOLD"],
        required_approvers=1,
    )
    messages = [_reply(from_addr="approver@example.com", subject="Re: decision", first_body_line="BUY")]
    _run_sensor_with_fake_messages(monkeypatch, sensor_def, messages)
    token = _read_token(tmp_path)
    assert token["selected_option"] == "BUY"
    assert token["approved"] is True


def test_different_approvers_choosing_different_options_race_independently(monkeypatch, tmp_path):
    """required_approvers=2: one vote for BUY, one vote for SELL -- neither option alone
    reaches quorum yet, so no token should be written this tick."""
    comp, sensor_def = _post_and_get_sidecar(
        monkeypatch, tmp_path,
        response_options=["BUY", "SELL", "HOLD"],
        required_approvers=2,
    )
    messages = [
        _reply(from_addr="approver@example.com", subject="Re: decision", first_body_line="BUY"),
        _reply(from_addr="approver2@example.com", subject="Re: decision", first_body_line="SELL"),
    ]
    _run_sensor_with_fake_messages(monkeypatch, sensor_def, messages)
    tokens = [f for f in tmp_path.glob("*.json") if not f.name.endswith(".email_state.json")]
    assert tokens == []


def test_second_vote_for_the_same_option_reaches_quorum(monkeypatch, tmp_path):
    comp, sensor_def = _post_and_get_sidecar(
        monkeypatch, tmp_path,
        response_options=["BUY", "SELL", "HOLD"],
        required_approvers=2,
    )
    messages = [
        _reply(from_addr="approver@example.com", subject="Re: decision", first_body_line="SELL"),
        _reply(from_addr="approver2@example.com", subject="Re: decision", first_body_line="SELL"),
    ]
    _run_sensor_with_fake_messages(monkeypatch, sensor_def, messages)
    token = _read_token(tmp_path)
    assert token["selected_option"] == "SELL"
    assert sorted(token["approver"].split(",")) == ["approver2@example.com", "approver@example.com"]


def test_ambiguous_reply_resolves_nothing(monkeypatch, tmp_path):
    comp, sensor_def = _post_and_get_sidecar(
        monkeypatch, tmp_path,
        response_options=["BUY", "SELL", "HOLD"],
        required_approvers=1,
    )
    messages = [_reply(from_addr="approver@example.com", subject="Re: [BUY] or [SELL]?", first_body_line="not sure")]
    _run_sensor_with_fake_messages(monkeypatch, sensor_def, messages)
    tokens = [f for f in tmp_path.glob("*.json") if not f.name.endswith(".email_state.json")]
    assert tokens == []


def test_reply_from_a_non_allowlisted_sender_is_ignored(monkeypatch, tmp_path):
    comp, sensor_def = _post_and_get_sidecar(
        monkeypatch, tmp_path,
        response_options=["BUY", "SELL", "HOLD"],
        required_approvers=1,
    )
    messages = [_reply(from_addr="stranger@example.com", subject="Re: decision", first_body_line="SELL")]
    _run_sensor_with_fake_messages(monkeypatch, sensor_def, messages)
    tokens = [f for f in tmp_path.glob("*.json") if not f.name.endswith(".email_state.json")]
    assert tokens == []


def test_binary_mode_token_has_no_selected_option_key(monkeypatch, tmp_path):
    """Back-compat lock-in: when response_options is unset, the token shape is byte-for-byte
    what it was before this feature -- no stray selected_option key leaking in."""
    comp, sensor_def = _post_and_get_sidecar(monkeypatch, tmp_path, required_approvers=1)
    messages = [_reply(from_addr="approver@example.com", subject="Re: decision", first_body_line="APPROVE")]
    _run_sensor_with_fake_messages(monkeypatch, sensor_def, messages)
    token = _read_token(tmp_path)
    assert token["approved"] is True
    assert "selected_option" not in token
