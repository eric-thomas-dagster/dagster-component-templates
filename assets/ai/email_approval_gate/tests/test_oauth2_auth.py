"""auth_mode='oauth2': Exchange Online / Office 365 modern auth (SASL XOAUTH2) for tenants
that have disabled Basic Auth for IMAP/SMTP. Real request-construction logic is exercised
throughout; only the actual network calls (requests.post to the token endpoint, the real
IMAP/SMTP socket connections) are mocked -- this is the one unavoidable boundary, since there's
no real Exchange Online tenant to test against in CI."""
import base64
from unittest.mock import MagicMock, patch

import dagster as dg
import pytest

from .conftest import load_component_module

PARTS = dg.DailyPartitionsDefinition("2024-01-01")


def _upstream():
    @dg.asset(name="upstream_x", partitions_def=PARTS)
    def upstream_x():
        return "content"
    return upstream_x


def test_xoauth2_string_matches_microsofts_documented_format(monkeypatch):
    mod = load_component_module()
    s = mod._xoauth2_string("alice@example.com", "tok123")
    assert s == b"user=alice@example.com\x01auth=Bearer tok123\x01\x01"


class _FakeTokenResponse:
    def __init__(self, body):
        self._body = body

    def raise_for_status(self):
        return None

    def json(self):
        return self._body


def test_get_email_oauth2_bearer_requests_the_correct_scopes_and_endpoint(monkeypatch, tmp_path):
    mod = load_component_module()
    monkeypatch.setenv("T_TENANT", "tenant-123")
    monkeypatch.setenv("T_CLIENT", "client-abc")
    monkeypatch.setenv("T_SECRET", "secret-xyz")
    monkeypatch.setenv("T_REFRESH", "seed-refresh-token")

    captured = {}

    def fake_post(url, data=None, timeout=None):
        captured["url"] = url
        captured["data"] = data
        return _FakeTokenResponse({"access_token": "new-access-token"})

    with patch("requests.post", side_effect=fake_post):
        fs = mod._ApprovalFS(str(tmp_path))
        token = mod._get_email_oauth2_bearer(fs, "T_TENANT", "T_CLIENT", "T_SECRET", "T_REFRESH")

    assert token == "new-access-token"
    assert captured["url"] == "https://login.microsoftonline.com/tenant-123/oauth2/v2.0/token"
    assert captured["data"]["grant_type"] == "refresh_token"
    assert captured["data"]["refresh_token"] == "seed-refresh-token"
    assert captured["data"]["client_id"] == "client-abc"
    assert captured["data"]["client_secret"] == "secret-xyz"
    # Exchange Online protocol scopes -- NOT Graph's Mail.Read/Mail.Send, which only
    # authorize Graph REST calls, not a direct IMAP/SMTP connection.
    assert "https://outlook.office.com/IMAP.AccessAsUser.All" in captured["data"]["scope"]
    assert "https://outlook.office.com/SMTP.Send" in captured["data"]["scope"]
    assert "offline_access" in captured["data"]["scope"]
    assert "graph.microsoft.com" not in captured["data"]["scope"]


def test_get_email_oauth2_bearer_persists_a_rotated_refresh_token(monkeypatch, tmp_path):
    mod = load_component_module()
    monkeypatch.setenv("T_TENANT", "tenant-123")
    monkeypatch.setenv("T_CLIENT", "client-abc")
    monkeypatch.setenv("T_SECRET", "secret-xyz")
    monkeypatch.setenv("T_REFRESH", "seed-refresh-token")

    def fake_post(url, data=None, timeout=None):
        return _FakeTokenResponse({"access_token": "tok", "refresh_token": "rotated-token"})

    fs = mod._ApprovalFS(str(tmp_path))
    with patch("requests.post", side_effect=fake_post):
        mod._get_email_oauth2_bearer(fs, "T_TENANT", "T_CLIENT", "T_SECRET", "T_REFRESH")

    state_path = fs.path(".email_oauth_state.json")
    assert fs.exists(state_path)
    saved = fs.read_json(state_path)
    assert saved["refresh_token"] == "rotated-token"

    # Second call must prefer the rotated token over the original env var seed.
    seen_refresh_tokens = []

    def fake_post_2(url, data=None, timeout=None):
        seen_refresh_tokens.append(data["refresh_token"])
        return _FakeTokenResponse({"access_token": "tok2"})

    with patch("requests.post", side_effect=fake_post_2):
        mod._get_email_oauth2_bearer(fs, "T_TENANT", "T_CLIENT", "T_SECRET", "T_REFRESH")
    assert seen_refresh_tokens == ["rotated-token"]


def test_get_email_oauth2_bearer_raises_a_clear_error_when_env_vars_missing(tmp_path):
    mod = load_component_module()
    fs = mod._ApprovalFS(str(tmp_path))
    with pytest.raises(RuntimeError, match="Email OAuth2 env vars not all set"):
        mod._get_email_oauth2_bearer(fs, "MISSING_TENANT", "MISSING_CLIENT", "MISSING_SECRET", "MISSING_REFRESH")


def test_connect_imap_with_access_token_calls_authenticate_not_login():
    mod = load_component_module()
    fake_conn = MagicMock()
    fake_conn.select.return_value = ("OK", [b"1"])
    with patch.object(mod.imaplib, "IMAP4_SSL", return_value=fake_conn):
        mod._connect_imap(
            imap_server="imap.example.com", imap_port=993, username="alice@example.com",
            password=None, use_ssl=True, mailbox="INBOX", access_token="tok123",
        )
    fake_conn.login.assert_not_called()
    assert fake_conn.authenticate.call_count == 1
    mechanism, callback = fake_conn.authenticate.call_args.args
    assert mechanism == "XOAUTH2"
    assert callback(None) == b"user=alice@example.com\x01auth=Bearer tok123\x01\x01"


def test_connect_imap_without_access_token_still_calls_login_unchanged():
    mod = load_component_module()
    fake_conn = MagicMock()
    fake_conn.select.return_value = ("OK", [b"1"])
    with patch.object(mod.imaplib, "IMAP4_SSL", return_value=fake_conn):
        mod._connect_imap(
            imap_server="imap.example.com", imap_port=993, username="alice@example.com",
            password="hunter2", use_ssl=True, mailbox="INBOX",
        )
    fake_conn.authenticate.assert_not_called()
    fake_conn.login.assert_called_once_with("alice@example.com", "hunter2")


def test_send_email_with_access_token_issues_auth_xoauth2_docmd_not_login():
    mod = load_component_module()
    fake_smtp = MagicMock()
    fake_smtp.docmd.return_value = (235, b"2.7.0 Authentication successful")
    fake_smtp.__enter__ = MagicMock(return_value=fake_smtp)
    fake_smtp.__exit__ = MagicMock(return_value=False)
    with patch.object(mod.smtplib, "SMTP", return_value=fake_smtp):
        mod._send_email(
            smtp_server="smtp.example.com", smtp_port=587, username="alice@example.com",
            password=None, use_tls=True, from_email="alice@example.com",
            to_emails=["bob@example.com"], cc_emails=[], subject="s", body="b",
            message_id="<1@x>", access_token="tok123",
        )
    fake_smtp.login.assert_not_called()
    assert fake_smtp.docmd.call_count == 1
    cmd, arg = fake_smtp.docmd.call_args.args
    assert cmd == "AUTH"
    assert arg.startswith("XOAUTH2 ")
    decoded = base64.b64decode(arg[len("XOAUTH2 "):])
    assert decoded == b"user=alice@example.com\x01auth=Bearer tok123\x01\x01"
    fake_smtp.send_message.assert_called_once()


def test_send_email_with_access_token_raises_on_a_non_235_auth_response():
    mod = load_component_module()
    fake_smtp = MagicMock()
    fake_smtp.docmd.return_value = (535, b"5.7.3 Authentication unsuccessful")
    fake_smtp.__enter__ = MagicMock(return_value=fake_smtp)
    fake_smtp.__exit__ = MagicMock(return_value=False)
    with patch.object(mod.smtplib, "SMTP", return_value=fake_smtp):
        with pytest.raises(RuntimeError, match="SMTP XOAUTH2 auth failed"):
            mod._send_email(
                smtp_server="smtp.example.com", smtp_port=587, username="alice@example.com",
                password=None, use_tls=True, from_email="alice@example.com",
                to_emails=["bob@example.com"], cc_emails=[], subject="s", body="b",
                message_id="<1@x>", access_token="tok123",
            )
    fake_smtp.send_message.assert_not_called()


def _oauth2_kwargs(**overrides):
    base = dict(
        asset_name="gate",
        upstream_asset_key="upstream_x",
        smtp_server="smtp.office365.com",
        smtp_username_env_var="O_USER",
        from_email="bot@example.com",
        to_emails=["approver@example.com"],
        imap_server="outlook.office365.com",
        imap_username_env_var="O_USER",
        approver_allowlist=["approver@example.com"],
        auth_mode="oauth2",
        oauth_tenant_id_env_var="O_TENANT",
        oauth_client_id_env_var="O_CLIENT",
        oauth_client_secret_env_var="O_SECRET",
        oauth_refresh_token_env_var="O_REFRESH",
    )
    base.update(overrides)
    return base


def test_auth_mode_oauth2_requires_all_four_oauth_env_vars(tmp_path):
    mod = load_component_module()
    with pytest.raises(Exception, match="oauth_client_id_env_var"):
        mod.EmailApprovalGateComponent(**_oauth2_kwargs(approval_dir=str(tmp_path), oauth_client_id_env_var=None))


def test_auth_mode_basic_requires_both_passwords(tmp_path):
    mod = load_component_module()
    with pytest.raises(Exception, match="smtp_password_env_var"):
        mod.EmailApprovalGateComponent(
            asset_name="gate", upstream_asset_key="upstream_x", approval_dir=str(tmp_path),
            smtp_server="smtp.example.com", smtp_username_env_var="U",
            from_email="bot@example.com", to_emails=["a@example.com"],
            imap_server="imap.example.com", imap_username_env_var="U",
            approver_allowlist=["a@example.com"],
        )


def test_oauth2_mode_end_to_end_posts_via_access_token_not_password(monkeypatch, tmp_path):
    """Real dg.materialize() run; only _send_email and the token HTTP call are mocked."""
    mod = load_component_module()
    monkeypatch.setenv("O_USER", "bot@example.com")
    monkeypatch.setenv("O_TENANT", "tenant-1")
    monkeypatch.setenv("O_CLIENT", "client-1")
    monkeypatch.setenv("O_SECRET", "secret-1")
    monkeypatch.setenv("O_REFRESH", "refresh-1")

    send_calls = []
    monkeypatch.setattr(mod, "_send_email", lambda **kw: send_calls.append(kw))

    def fake_post(url, data=None, timeout=None):
        return _FakeTokenResponse({"access_token": "real-bearer-token"})

    comp = mod.EmailApprovalGateComponent(**_oauth2_kwargs(approval_dir=str(tmp_path)))
    defs = comp.build_defs(None)
    posted = next(a for a in defs.assets if hasattr(a, "node_def") and "posted" in str(a.node_def.name))

    with patch("requests.post", side_effect=fake_post):
        result = dg.materialize([posted, _upstream()], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    assert len(send_calls) == 1
    assert send_calls[0]["access_token"] == "real-bearer-token"
    assert send_calls[0]["password"] is None
