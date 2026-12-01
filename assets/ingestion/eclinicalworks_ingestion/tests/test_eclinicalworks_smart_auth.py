"""Real (unmocked) tests of the SMART-on-FHIR backend-services JWT assertion: built
and signed against a real locally-generated RSA keypair, then verified by actually
decoding it with the matching public key -- proving the JWT this component sends is
genuinely well-formed and correctly signed, not just "didn't raise"."""
import time

import pytest

from .conftest import load_component_module, generate_rsa_keypair

mod = load_component_module()


def test_assertion_decodes_with_matching_public_key():
    import jwt

    private_pem, public_pem = generate_rsa_keypair()
    token = mod.build_smart_backend_services_assertion(
        client_id="client-123", token_endpoint="https://fhir4.eclinicalworks.com/oauth/token", private_key=private_pem,
    )
    claims = jwt.decode(
        token, public_pem, algorithms=["RS384"],
        audience="https://fhir4.eclinicalworks.com/oauth/token",
    )
    assert claims["iss"] == "client-123"
    assert claims["sub"] == "client-123"
    assert claims["aud"] == "https://fhir4.eclinicalworks.com/oauth/token"
    assert "jti" in claims and claims["jti"]
    assert claims["exp"] > int(time.time())


def test_assertion_fails_with_wrong_public_key():
    import jwt

    private_pem, _ = generate_rsa_keypair()
    _, other_public_pem = generate_rsa_keypair()
    token = mod.build_smart_backend_services_assertion(
        client_id="client-123", token_endpoint="https://x/token", private_key=private_pem,
    )
    with pytest.raises(jwt.InvalidSignatureError):
        jwt.decode(token, other_public_pem, algorithms=["RS384"], audience="https://x/token")


def test_assertion_includes_kid_header_when_set():
    import jwt

    private_pem, _ = generate_rsa_keypair()
    token = mod.build_smart_backend_services_assertion(
        client_id="client-123", token_endpoint="https://x/token", private_key=private_pem, kid="key-1",
    )
    header = jwt.get_unverified_header(token)
    assert header["kid"] == "key-1"


def test_assertion_omits_kid_header_when_unset():
    import jwt

    private_pem, _ = generate_rsa_keypair()
    token = mod.build_smart_backend_services_assertion(
        client_id="client-123", token_endpoint="https://x/token", private_key=private_pem,
    )
    header = jwt.get_unverified_header(token)
    assert "kid" not in header


def test_two_assertions_have_different_jti():
    """jti must be unique per request (replay protection) -- not a constant."""
    private_pem, _ = generate_rsa_keypair()
    import jwt

    t1 = mod.build_smart_backend_services_assertion("c", "https://x/token", private_pem)
    t2 = mod.build_smart_backend_services_assertion("c", "https://x/token", private_pem)
    c1 = jwt.decode(t1, options={"verify_signature": False})
    c2 = jwt.decode(t2, options={"verify_signature": False})
    assert c1["jti"] != c2["jti"]


def test_exchange_posts_correct_grant_shape(monkeypatch):
    """The token-exchange POST body must match SMART's backend-services spec exactly --
    grant_type=client_credentials (not jwt-bearer, which is a different family's
    grant_type convention), client_assertion_type as the JWT-bearer client-assertion
    URN, and the assertion + scope."""
    import requests

    captured = {}

    class FakeResp:
        def raise_for_status(self):
            return None

        def json(self):
            return {"access_token": "tok-abc"}

    def fake_post(url, data=None, headers=None):
        captured["url"] = url
        captured["data"] = data
        return FakeResp()

    monkeypatch.setattr(requests, "post", fake_post)
    private_pem, _ = generate_rsa_keypair()
    token = mod.exchange_smart_backend_services_token(
        "https://fhir4.eclinicalworks.com/oauth/token", "client-123", private_pem, "system/*.read",
    )
    assert token == "tok-abc"
    assert captured["url"] == "https://fhir4.eclinicalworks.com/oauth/token"
    assert captured["data"]["grant_type"] == "client_credentials"
    assert captured["data"]["client_assertion_type"] == "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
    assert captured["data"]["scope"] == "system/*.read"
    assert captured["data"]["client_assertion"]


def test_exchange_raises_http_error_on_failure(monkeypatch):
    import requests

    class FailingResp:
        def raise_for_status(self):
            raise requests.HTTPError("401 unauthorized")

    monkeypatch.setattr(requests, "post", lambda *a, **kw: FailingResp())
    private_pem, _ = generate_rsa_keypair()
    with pytest.raises(requests.HTTPError):
        mod.exchange_smart_backend_services_token("https://x/token", "client-123", private_pem, "system/*.read")


def test_discover_token_endpoint(monkeypatch):
    import requests

    class FakeResp:
        def raise_for_status(self):
            return None

        def json(self):
            return {"token_endpoint": "https://fhir4.eclinicalworks.com/oauth/token", "authorization_endpoint": "https://x/auth"}

    captured = {}

    def fake_get(url):
        captured["url"] = url
        return FakeResp()

    monkeypatch.setattr(requests, "get", fake_get)
    endpoint = mod.discover_smart_token_endpoint("https://fhir4.eclinicalworks.com/fhir/r4/PRACTICE1")
    assert endpoint == "https://fhir4.eclinicalworks.com/oauth/token"
    assert captured["url"] == "https://fhir4.eclinicalworks.com/fhir/r4/PRACTICE1/.well-known/smart-configuration"
