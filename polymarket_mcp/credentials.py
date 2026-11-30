"""Automatic CLOB (L2) credential lifecycle for a Proxy Wallet account.

Source facts (from the SDK's own code + official docs, no assumptions):

* Credentials are derived by signing a ClobAuth EIP-712 payload
  (``sign_api_key_auth``, chain 137, nonce) and calling
  ``create_or_derive_api_key`` which POSTs ``/auth/api-key`` and, **only on
  a 400**, falls back to GET ``/auth/derive-api-key``. Any other status
  propagates. This module delegates to the SDK's constructor for bootstrap
  and to its auth action directly for rotation.
* Validation is a real L2-signed ``GET /auth/api-keys`` probe: this module
  checks membership via ``fetch_api_keys``; a 401 returns False (invalid),
  any other error propagates to the caller handling the probe.
* ``PolymarketError``/``RequestRejectedError`` carry ``status``/``code``.
  We surface endpoint status codes; we do not guess at them.
* ``delete_api_key`` (DELETE ``/auth/api-key``) deletes the api-key id
  **currently** used by the client, not a key passed as an argument. Revoke
  pins the supplied credential and checks membership on that same client.
* Builder (``create_builder_api_key`` / ``fetch_builder_api_keys`` /
  ``revoke_builder_api_key``) and Relayer (``RelayerApiKey`` headers) are
  account-level concepts that need Builder/Relayer API keys from the
  polymarket.com UI. They are exposed here only as no-secret scaffolds;
  they never mint for an unsigned / non-Proxy account.

Persistence: credentials are written to a 0600 JSON file via a temp-file +
atomic rename. ``ApiKeyCreds`` is pydantic with ``repr=False`` on every
field, so printing/logging it is safe by construction; this module
additionally never returns ``key``/``secret``/``passphrase`` in any dict.
"""

from __future__ import annotations

import json
import os
import stat
import tempfile
import time
from pathlib import Path

from polymarket.errors import RequestRejectedError

from . import client as clientmod
from .config import Settings

DEFAULT_PATH = Path(
    os.environ.get(
        "POLY_CRED_FILE",
        os.path.expanduser("~/.config/polymarket-mcp/credentials.json"),
    )
)


class CredentialError(RuntimeError):
    pass


def describe_error(exc: BaseException) -> dict:
    """Safe error summary: no secrets, endpoint status included."""
    out: dict = {"error": type(exc).__name__, "message": str(exc)[:300]}
    if isinstance(exc, RequestRejectedError):
        out["status"] = exc.status
        out["code"] = exc.code
        out["retry_after"] = exc.retry_after
    return out


# ---- persistence ----------------------------------------------------------
def _ensure_parent(p: Path) -> None:
    p.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(p.parent, 0o700)
    except OSError:
        pass


def save_credentials(creds, *, path: Path = DEFAULT_PATH) -> dict:
    """Persist (key, secret, passphrase) atomically with mode 0600.

    Returns only non-secret metadata.
    """
    _ensure_parent(path)
    payload = {
        "key": creds.key,
        "secret": creds.secret,
        "passphrase": creds.passphrase,
    }
    tmp = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                         prefix=".credentials-", delete=False) as stream:
            tmp = Path(stream.name)
            json.dump(payload, stream)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, path)
        tmp = None
        # Sync the renamed directory entry before rotation can delete the old key.
        directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)
    return {
        "path": str(path),
        "mode": oct(stat.S_IMODE(path.stat().st_mode)),
        "api_key_tail": creds.key[-4:] if creds.key else None,
        "saved_at": int(time.time()),
    }


def load_credentials(path: Path = DEFAULT_PATH):
    from polymarket.models.clob.api_key import ApiKeyCreds

    if not path.exists():
        raise CredentialError(f"No saved credentials at {path}")
    data = json.loads(path.read_text("utf-8"))
    return ApiKeyCreds(apiKey=data["key"], secret=data["secret"], passphrase=data["passphrase"])


def saved_summary(path: Path = DEFAULT_PATH) -> dict:
    """Non-secret summary of the saved credential (never the secret)."""
    if not path.exists():
        return {"exists": False, "path": str(path)}
    st = path.stat()
    return {
        "exists": True,
        "path": str(path),
        "mode": oct(stat.S_IMODE(st.st_mode)),
        "size": st.st_size,
        "mtime": int(st.st_mtime),
    }


# ---- derive / validate ----------------------------------------------------
async def derive_credentials(settings: Settings) -> dict:
    """Derive-or-create credentials via AsyncSecureClient.create.

    Preflight first (Proxy check); if that fails we surface it and do not
    touch the network. The SDK owns the create(POST)/derive(GET on 400)
    dance internally — we do not reimplement it.
    """
    from polymarket import AsyncSecureClient

    try:
        classification = clientmod.assert_proxy_wallet(settings)
    except Exception as exc:
        return {"status": "derive_failed", "error": describe_error(exc)}
    provided = clientmod.build_credentials(settings)
    client = None
    try:
        client = await AsyncSecureClient.create(
            private_key=settings.private_key,
            wallet=settings.wallet,
            credentials=provided,
            nonce=settings.nonce,
        )
    except Exception as exc:
        return {
            "status": "derive_failed",
            "classification": classification,
            "error": describe_error(exc),
        }
    finally:
        if client is not None:
            await client.close()
    # AsyncSecureClient.create resolves credentials internally; but to give the
    # caller the actual creds we re-derive via the same SDK path explicitly
    # only when the caller wants them persisted. For the common path the caller
    # has supplied POLY_API_* via env, so we simply confirm it is active.
    if provided is not None:
        active = await _validate_via_client(settings, provided)
        return {
            "status": "validated",
            "active": bool(active),
            "classification": classification,
            "api_key_tail": provided.key[-4:],
        }
    return {
        "status": "derived",
        "classification": classification,
        "note": "AsyncSecureClient derived credentials internally; to persist them "
        "capture the returned ApiKeyCreds from the SDK call. See README 'Creds' section.",
    }


async def _client_for_credentials(settings: Settings, creds):
    from polymarket import AsyncSecureClient

    if creds is None or not (creds.key and creds.secret and creds.passphrase):
        raise CredentialError("Explicit CLOB credentials are required")
    # In SDK 0.20.1, create() can substitute a nonce-0 key if the given key
    # is rejected. The L2 transport itself has no auth recovery or retry.
    return await AsyncSecureClient._create(
        private_key=settings.private_key,
        wallet=settings.wallet,
        credentials=creds,
        validate_credentials=False,
    )


async def _client_has_key(client, key: str) -> bool:
    try:
        return key in await client.fetch_api_keys()
    except RequestRejectedError as exc:
        if exc.status == 401:
            return False
        raise


async def _validate_via_client(settings: Settings, creds) -> bool:
    """Real L2 validation: GET /auth/api-keys signed with the supplied creds."""
    client = await _client_for_credentials(settings, creds)
    try:
        return await _client_has_key(client, creds.key)
    finally:
        await client.close()


async def validate_credentials(settings: Settings, creds) -> dict:
    try:
        pre = clientmod.assert_proxy_wallet(settings)
    except Exception as exc:
        return {"status": "validate_failed", "error": describe_error(exc)}
    try:
        active = await _validate_via_client(settings, creds)
    except Exception as exc:
        return {"status": "validate_failed", "classification": pre, "error": describe_error(exc)}
    return {
        "status": "validated" if active else "invalid",
        "active": bool(active),
        "classification": pre,
        "api_key_tail": creds.key[-4:],
    }


async def test_connection(settings: Settings) -> dict:
    """Preflight + derive/validate + a read-only balance query.

    No orders, no state mutations. Failures are surfaced, never guessed.
    """
    stage = "preflight"
    pre = None
    try:
        pre = clientmod.assert_proxy_wallet(settings)
    except Exception as exc:
        return {"status": "preflight_failed", "error": describe_error(exc)}
    from polymarket import AsyncSecureClient

    client = None
    try:
        stage = "create_client"
        client = await AsyncSecureClient.create(
            private_key=settings.private_key,
            wallet=settings.wallet,
            credentials=clientmod.build_credentials(settings),
            nonce=settings.nonce,
        )
        stage = "balance"
        bal = await client.get_balance_allowance(asset_type="COLLATERAL")
        return {
            "status": "connected",
            "classification": pre,
            "wallet_type": getattr(client, "wallet_type", None),
            "balance_allowance": str(bal),
            "stages": ["preflight", "create_client", "balance"],
        }
    except Exception as exc:
        return {"status": "failed", "failed_stage": stage, "classification": pre,
                "error": describe_error(exc)}
    finally:
        if client is not None:
            await client.close()


async def revoke_credentials(settings: Settings, creds, *, rotate: bool = False,
                             new_nonce: int | None = None) -> dict:
    """Revoke exactly the supplied active key, optionally saving its replacement first."""
    pre = clientmod.assert_proxy_wallet(settings)
    if rotate and new_nonce is None:
        raise CredentialError("rotate=True requires new_nonce")

    out = {"classification": pre, "rotated": False}
    stage = "validate"
    client = None
    try:
        client = await _client_for_credentials(settings, creds)
        if not await _client_has_key(client, creds.key):
            return {**out, "status": "revoke_failed", "failed_stage": stage, "active": False}
        if rotate:
            stage = "derive"
            backup = await _derive_only(settings, nonce=new_nonce)
            if not (backup.key and backup.secret and backup.passphrase):
                raise CredentialError("Replacement CLOB credentials are incomplete")
            if backup.key == creds.key:
                raise CredentialError("Replacement API key matches the key to revoke")
            stage = "save"
            save_credentials(backup, path=DEFAULT_PATH)
            out.update(rotated=True, rotated_to_tail=backup.key[-4:])
        stage = "delete"
        await client.delete_api_key()
        return {**out, "status": "revoked", "deleted_current_api_key": True,
                "api_key_tail": creds.key[-4:]}
    except Exception as exc:
        # Remote response bodies (including error codes) may echo credentials.
        error = {"error": type(exc).__name__}
        if isinstance(exc, CredentialError):
            error["message"] = str(exc)
        if isinstance(exc, RequestRejectedError):
            error.update(status=exc.status, retry_after=exc.retry_after)
        return {**out, "status": "revoke_failed", "failed_stage": stage, "error": error}
    finally:
        if client is not None:
            await client.close()


async def _derive_only(settings: Settings, nonce: int):
    """Derive credentials only (no client hand-off) via the SDK crypto path."""
    import time as _time

    from eth_account import Account
    from polymarket._internal.actions import auth as _auth_actions
    from polymarket._internal.environment import get_environment_config
    from polymarket._internal.l1_auth import sign_api_key_auth
    from polymarket.clients._transport import AsyncTransport
    from polymarket.environments import PRODUCTION

    signer = Account.from_key(settings.private_key)
    config = get_environment_config(PRODUCTION)
    clob = AsyncTransport(base_url=config.clob_url)
    try:
        sig = sign_api_key_auth(signer, chain_id=config.chain_id, timestamp=int(_time.time()), nonce=nonce)
        return await _auth_actions.create_or_derive_api_key(clob, sig)
    finally:
        await clob.close()


# ---- Builder / Relayer scaffold (no secrets minted) -----------------------
def builder_scaffold(settings: Settings) -> dict:
    return {
        "category": "builder",
        "note": (
            "Builder API keys are created in polymarket.com -> Settings -> "
            "Builders. This scaffold does not mint or store a Builder key. "
            "Pass an existing BuilderApiKey to AsyncSecureClient(api_key=...) "
            "per the SDK. revoke_builder_api_key deletes the builder key the "
            "client was created with (DELETE /auth/builder-api-key)."
        ),
        "has_builder_env": bool(settings.builder_code),
    }


def relayer_scaffold(settings: Settings) -> dict:
    return {
        "category": "relayer",
        "note": (
            "Relayer API keys are created in polymarket.com -> Settings -> "
            "API Keys -> Relayer API Keys. With the key+address, create a "
            "secure client via AsyncSecureClient(api_key=RelayerApiKey(...)) "
            "and drive gasless wallet ops (approvals, transfers) from there."
        ),
    }


# ---- simple exports for tests --------------------------------------------
def public_summary(settings: Settings) -> dict:
    return settings.public_summary()
