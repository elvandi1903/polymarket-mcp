"""Credential lifecycle against the pinned SDK with only an in-memory HTTP stub."""

import asyncio
import base64
import json
import stat

import httpx
import pytest
from polymarket.models.clob.api_key import ApiKeyCreds

from polymarket_mcp import credentials
from polymarket_mcp.config import Settings

SETTINGS = Settings(
    private_key="0x" + "11" * 32,
    wallet="0x6Cd089333445c89b55B7693c6009DCc229613738",
    nonce=17,
)
OLD = ApiKeyCreds(
    apiKey="fixture-old-1111",
    secret=base64.urlsafe_b64encode(b"fixture-old-secret").decode(),
    passphrase="fixture-old-passphrase",
)
NEW = ApiKeyCreds(
    apiKey="fixture-new-2222",
    secret=base64.urlsafe_b64encode(b"fixture-new-secret").decode(),
    passphrase="fixture-new-passphrase",
)


@pytest.fixture
def clob_stub(monkeypatch):
    """Run the real SDK, including auth bootstrap, against a fake wire."""
    real_client = httpx.AsyncClient
    clients = []
    requests = []

    def install(reply):
        def construct(**kwargs):
            def handle(request):
                requests.append((client, request.method, request.url.path,
                                 request.headers.get("POLY_API_KEY"),
                                 request.headers.get("POLY_NONCE")))
                return reply(request)

            client = real_client(**kwargs, transport=httpx.MockTransport(handle))
            clients.append(client)
            return client

        monkeypatch.setattr(httpx, "AsyncClient", construct)
        return requests

    yield install
    assert all(client.is_closed for client in clients)


def revoke(**kwargs):
    return asyncio.run(credentials.revoke_credentials(SETTINGS, OLD, **kwargs))


@pytest.mark.parametrize(
    ("status", "body", "active"),
    [
        (401, {"error": "invalid auth"}, False),
        (200, {"apiKeys": [NEW.key]}, False),
        (500, {"error": "unavailable"}, None),
        (200, {"apiKeys": None}, None),
    ],
)
def test_revoke_does_not_fall_back_or_delete_if_target_cannot_be_validated(
    clob_stub, status, body, active,
):
    def reply(request):
        if request.url.path == "/auth/api-keys":
            return httpx.Response(status, json=body)
        # If the app accidentally uses the public constructor, the SDK can
        # replace OLD with NEW, and will then authenticate DELETE with NEW.
        if request.method == "POST":
            return httpx.Response(200, json=NEW.model_dump(by_alias=True))
        if request.url.path == "/deployed":
            return httpx.Response(200, json={"deployed": True})
        return httpx.Response(200, json="OK")

    requests = clob_stub(reply)
    result = revoke(rotate=True, new_nonce=23)
    assert [call[1:] for call in requests] == [("GET", "/auth/api-keys", OLD.key, None)]
    assert result["status"] == "revoke_failed"
    assert result["failed_stage"] == "validate"
    if active is False:
        assert result["active"] is False
    if status == 500:
        assert result["error"]["status"] == 500


@pytest.mark.parametrize("delete_status", [200, 401])
def test_revoke_validates_and_deletes_with_same_client_without_auth_recovery(
    clob_stub, delete_status,
):
    def reply(request):
        if request.url.path == "/auth/api-keys":
            return httpx.Response(200, json={"apiKeys": [OLD.key]})
        if request.url.path == "/deployed":
            return httpx.Response(200, json={"deployed": True})
        return httpx.Response(delete_status, json="OK" if delete_status == 200 else {"error": "expired"})

    requests = clob_stub(reply)
    result = revoke()
    assert [call[1:] for call in requests] == [
        ("GET", "/auth/api-keys", OLD.key, None),
        ("DELETE", "/auth/api-key", OLD.key, None),
    ]
    assert requests[0][0] is requests[1][0]
    if delete_status == 200:
        assert result["status"] == "revoked"
        assert result["deleted_current_api_key"] is True
    else:
        assert result["status"] == "revoke_failed"
        assert result["failed_stage"] == "delete"
        assert result["error"]["status"] == 401


def test_revoke_without_explicit_credentials_never_calls_sdk_endpoints(clob_stub):
    requests = clob_stub(lambda request: httpx.Response(500, json={"error": "unexpected"}))

    result = asyncio.run(credentials.revoke_credentials(SETTINGS, None))

    assert not requests
    assert result["status"] == "revoke_failed"


@pytest.mark.parametrize(
    "outcome", [
        "saved", "same_key", "incomplete_key", "save_failed", "sync_failed", "derive_failed", "delete_failed",
    ],
)
def test_rotation_requires_a_different_key_saved_before_deleting(
    clob_stub, tmp_path, monkeypatch, outcome,
):
    path = tmp_path / "credentials.json"
    monkeypatch.setattr(credentials, "DEFAULT_PATH", path)
    credentials.save_credentials(OLD, path=path)
    old_payload = path.read_bytes()

    if outcome == "save_failed":
        def fail_replace(*args):
            raise OSError("cannot replace")

        monkeypatch.setattr(credentials.os, "replace", fail_replace)
    elif outcome == "sync_failed":
        fsync = credentials.os.fsync

        def fail_directory_sync(fd):
            if stat.S_ISDIR(credentials.os.fstat(fd).st_mode):
                raise OSError("cannot sync credential directory")
            fsync(fd)

        monkeypatch.setattr(credentials.os, "fsync", fail_directory_sync)

    def reply(request):
        if request.url.path == "/auth/api-keys":
            return httpx.Response(200, json={"apiKeys": [OLD.key]})
        if request.url.path == "/deployed":
            return httpx.Response(200, json={"deployed": True})
        if request.method == "POST":
            if outcome == "derive_failed":
                return httpx.Response(503, json={"error": "unavailable"})
            creds = OLD if outcome == "same_key" else NEW
            payload = creds.model_dump(by_alias=True)
            if outcome == "incomplete_key":
                payload["secret"] = ""
            return httpx.Response(200, json=payload)
        assert json.loads(path.read_text()) == {
            "key": NEW.key, "secret": NEW.secret, "passphrase": NEW.passphrase,
        }
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        status = 503 if outcome == "delete_failed" else 200
        return httpx.Response(status, json="OK" if status == 200 else {"error": "unavailable"})

    requests = clob_stub(reply)
    result = revoke(rotate=True, new_nonce=23)

    expected = [("GET", "/auth/api-keys", OLD.key, None), ("POST", "/auth/api-key", None, "23")]
    if outcome in ("saved", "delete_failed"):
        expected.append(("DELETE", "/auth/api-key", OLD.key, None))
    assert [call[1:] for call in requests] == expected
    assert list(tmp_path.iterdir()) == [path]
    if outcome in ("saved", "delete_failed"):
        assert result["rotated_to_tail"] == "2222"
        assert json.loads(path.read_text())["key"] == NEW.key
        assert requests[0][0] is requests[-1][0]
        if outcome == "saved":
            assert result["status"] == "revoked"
        else:
            assert result["status"] == "revoke_failed"
            assert result["failed_stage"] == "delete"
            assert result["rotated"] is True
    else:
        assert result["status"] == "revoke_failed"
        assert result["failed_stage"] == ("save" if outcome in ("save_failed", "sync_failed") else "derive")
        if outcome != "sync_failed":
            assert path.read_bytes() == old_payload
    for cred in (OLD, NEW):
        assert all(part not in json.dumps(result) for part in (cred.key, cred.secret, cred.passphrase))


def test_revoke_does_not_echo_credentials_from_an_endpoint_error(clob_stub):
    def reply(request):
        if request.url.path == "/auth/api-keys":
            return httpx.Response(200, json={"apiKeys": [OLD.key]})
        if request.url.path == "/deployed":
            return httpx.Response(200, json={"deployed": True})
        return httpx.Response(400, json={"error": OLD.passphrase, "code": OLD.key})

    clob_stub(reply)
    result = revoke()

    assert result["status"] == "revoke_failed"
    assert result["error"]["status"] == 400
    assert OLD.passphrase not in json.dumps(result)
    assert OLD.key not in json.dumps(result)


def test_validate_checks_only_supplied_credential(clob_stub):
    requests = clob_stub(lambda request: httpx.Response(401, json={"error": "invalid"}))

    result = asyncio.run(credentials.validate_credentials(SETTINGS, OLD))

    assert [call[1:] for call in requests] == [("GET", "/auth/api-keys", OLD.key, None)]
    assert result["status"] == "invalid"
    assert result["active"] is False
