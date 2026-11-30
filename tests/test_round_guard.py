import asyncio
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from decimal import Decimal
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock

import pytest
from polymarket.models.clob.order_response import AcceptedOrder, RejectedOrder

from polymarket_mcp import client, halt, ledger_admin, round_guard, safety, server
from polymarket_mcp.config import Settings
from polymarket_mcp.round_guard import BuyLedger, loss_report

ROUND = 1_794_029_100
CONDITION = "0x" + "ab" * 32
DAY_END_ROUND = 86_100


def _ledger(tmp_path):
    return BuyLedger(tmp_path / "buy-ledger.sqlite3")


def test_rejection_returns_budget_not_round_claim(tmp_path):
    ledger = _ledger(tmp_path)
    ledger.reserve(ROUND, Decimal(3), Decimal(5), now=ROUND)
    ledger.finish(ROUND, RejectedOrder(code="unmatched", message="not stored"))
    assert ledger.claim(ROUND) == "no_fill"
    with pytest.raises(safety.ValidationError, match="already claimed"):
        ledger.reserve(ROUND, Decimal(1), Decimal(5), now=ROUND)
    ledger.reserve(ROUND + 300, Decimal(5), Decimal(5), now=ROUND + 300)


@pytest.mark.parametrize("response", [None, RejectedOrder(code="unknown", message="ambiguous")])
def test_uncertain_result_retains_budget_across_instances(tmp_path, response):
    ledger = _ledger(tmp_path)
    ledger.reserve(ROUND, Decimal("3.25"), Decimal(5), now=ROUND)
    ledger.finish(ROUND, response)
    assert _ledger(tmp_path).claim(ROUND) == "unknown"
    with pytest.raises(safety.ValidationError, match="daily"):
        _ledger(tmp_path).reserve(ROUND + 300, Decimal(2), Decimal(5), now=ROUND + 300)


def test_unfinished_claim_is_unknown_and_budget_rolls_at_utc_midnight(tmp_path):
    ledger = _ledger(tmp_path)
    ledger.reserve(DAY_END_ROUND, Decimal(5), Decimal(5), now=DAY_END_ROUND)
    assert _ledger(tmp_path).claim(DAY_END_ROUND) == "unknown"
    ledger.reserve(86_400, Decimal(5), Decimal(5), now=86_400)


def test_same_round_can_only_be_reserved_once_concurrently(tmp_path):
    def reserve(_):
        try:
            _ledger(tmp_path).reserve(ROUND, Decimal(2), Decimal(5), now=ROUND)
        except safety.ValidationError as exc:
            assert "already claimed" in str(exc)
            return False
        return True

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(reserve, range(2))) == [False, True]


def test_reconcile_filters_account_evidence_and_never_resolves_unknown(tmp_path, monkeypatch):
    ledger = _ledger(tmp_path)
    ledger.reserve(ROUND, Decimal(3), Decimal(5), now=ROUND)
    monkeypatch.setattr(server, "_buy_ledger", lambda: ledger, raising=False)
    monkeypatch.setattr(server, "_settings", lambda: Settings())
    public = Mock(get_market=AsyncMock(return_value=NS(slug=f"btc-updown-5m-{ROUND}", condition_id=CONDITION)),
                  close=AsyncMock())

    async def pages():
        yield NS(items=[NS(condition_id=CONDITION, model_dump=lambda **_: {"condition_id": CONDITION}),
                        NS(condition_id="other")])

    account = Mock(list_open_orders=Mock(side_effect=lambda **_: pages()),
                   list_positions=Mock(side_effect=lambda **_: pages()), close=AsyncMock())
    monkeypatch.setattr(server.clientmod, "build_public_client", lambda: public)
    monkeypatch.setattr(server.clientmod, "build_readonly_account_client", AsyncMock(return_value=account), raising=False)
    report = asyncio.run(server.reconcile_round(ROUND))
    assert report["claim_status"] == "unknown"
    assert report["open_orders"] == report["positions"] == [{"condition_id": CONDITION}]
    account.list_open_orders.assert_called_once_with(market=CONDITION)
    account.list_positions.assert_called_once_with(condition_id=CONDITION, full_history=True)
    assert ledger.claim(ROUND) == "unknown"
    public.close.assert_awaited_once()
    account.close.assert_awaited_once()


def test_readonly_account_never_bootstraps_missing_credentials(monkeypatch):
    create = AsyncMock(side_effect=AssertionError)
    monkeypatch.setattr(client.AsyncSecureClient, "_create", create)
    with pytest.raises(client.PreflightError, match="existing CLOB credentials"):
        asyncio.run(client.build_readonly_account_client(Settings()))
    create.assert_not_awaited()


def test_readonly_account_disables_sdk_credential_recovery(monkeypatch):
    monkeypatch.setattr(client, "assert_proxy_wallet", lambda _settings: {"wallet_type": "POLY_PROXY"})
    account = Mock(wallet_type="POLY_PROXY")
    create = AsyncMock(return_value=account)
    monkeypatch.setattr(client.AsyncSecureClient, "_create", create)
    result = asyncio.run(client.build_readonly_account_client(Settings(
        private_key="dummy-key", wallet="dummy-wallet", api_key="dummy", api_secret="dummy", api_passphrase="dummy",
    )))
    assert result is account
    assert create.await_args.kwargs["validate_credentials"] is False
    assert create.await_args.kwargs["credentials"] is not None


def _report(ledger, *, day=None, max_daily_loss="5", max_streak=2):
    return loss_report(list(reversed(ledger.all_rows())), {}, day=day,
                       max_daily_loss=Decimal(max_daily_loss), max_consecutive_losses=max_streak)


def _matched(ledger, start, *, winner="DOWN", making="0.40"):
    ledger.reserve(start, Decimal("1.10"), Decimal(15), now=start,
                   outcome="UP", notional="1.00")
    ledger.finish(start, AcceptedOrder(order_id="oid", status="matched",
                                       making_amount=Decimal(making), taking_amount=Decimal("0.65"),
                                       trade_ids=(), transactions_hashes=()))
    if winner is not None:
        ledger.cache_winner(start, winner)


def test_buy_loss_streak_crosses_utc_midnight_and_skips_no_fill(tmp_path):
    ledger = _ledger(tmp_path)
    _matched(ledger, 85_800)
    ledger.reserve(DAY_END_ROUND, Decimal(1), Decimal(3), now=DAY_END_ROUND)
    ledger.finish(DAY_END_ROUND, RejectedOrder(code="unmatched", message="no match"))
    _matched(ledger, 86_400)

    report = _report(ledger, day=1)
    assert report["worst_case_daily_loss_usd"] == report["confirmed_daily_loss_usd"] == "0.40"
    assert report["worst_case_consecutive_losses"] == report["confirmed_consecutive_losses"] == 2
    assert report["last_loss_round"] == 86_400
    assert report["reasons"] == ["consecutive_loss_limit"]
    assert _report(ledger)["daily_loss_usd"] == "0.80"  # compatibility: no day filter


def test_buy_loss_streak_is_only_the_suffix_since_last_win():
    rows = [{"round": start, "day": start // 86_400, "amount": "0.40",
             "status": "matched", "outcome": "UP"}
            for start in (86_700, 86_100, 86_400, 85_800)]
    winners = {85_800: "DOWN", 86_100: "DOWN", 86_400: "UP", 86_700: "DOWN"}
    report = loss_report(rows, winners, max_daily_loss=Decimal(5), max_consecutive_losses=2)
    assert report["consecutive_losses"] == 1
    assert report["last_loss_round"] == 86_700
    assert report["reasons"] == []


def test_buy_loss_possible_exposure_includes_pending_unknown_and_unsettled_match(tmp_path):
    ledger = _ledger(tmp_path)
    _matched(ledger, 86_400, making="0")  # confirmed: fallback to intended notional
    _matched(ledger, 86_700, winner=None, making="0.25")
    for start in (87_000, 87_300):
        ledger.reserve(start, Decimal("1.10"), Decimal(10), now=start, outcome="UP", notional="1.00")
    ledger.finish(87_000, None)
    ledger.cache_winner(87_000, "UP")  # unresolved order: never a confirmed win or loss

    report = _report(ledger, day=1, max_daily_loss="3", max_streak=4)
    assert report["daily_loss_usd"] == report["worst_case_daily_loss_usd"] == "3.25"
    assert report["consecutive_losses"] == report["worst_case_consecutive_losses"] == 4
    assert report["confirmed_daily_loss_usd"] == "1.00"
    assert report["confirmed_consecutive_losses"] == 0
    assert report["last_loss_round"] == 86_400
    assert report["reasons"] == ["daily_loss_limit", "consecutive_loss_limit"]


def test_marked_loss_resets_streak_without_resetting_daily_loss(tmp_path):
    ledger = _ledger(tmp_path)
    _matched(ledger, 86_400)
    _matched(ledger, 86_700)
    assert _report(ledger, day=1)["reasons"] == ["consecutive_loss_limit"]

    ledger.mark_streak(86_700)
    restarted = _ledger(tmp_path)
    restarted.mark_streak(86_700)  # marking is idempotent
    report = _report(restarted, day=1, max_daily_loss="0.70")
    assert report["daily_loss_usd"] == report["confirmed_daily_loss_usd"] == "0.80"
    assert report["consecutive_losses"] == report["confirmed_consecutive_losses"] == 0
    assert report["last_loss_round"] is None
    assert report["reasons"] == ["daily_loss_limit"]

    _matched(restarted, 87_000)
    assert _report(restarted, day=1)["consecutive_losses"] == 1
    _matched(restarted, 87_300)
    assert _report(restarted, day=1)["reasons"] == ["consecutive_loss_limit"]


def test_winner_cache_migrates_old_ledger_and_keeps_first_write(tmp_path):
    ledger = _ledger(tmp_path)
    with closing(sqlite3.connect(ledger.path)) as db, db:
        db.execute("CREATE TABLE claims (round INTEGER PRIMARY KEY, day INTEGER NOT NULL, "
                   "amount TEXT NOT NULL, status TEXT NOT NULL, outcome TEXT NOT NULL)")
        db.execute("INSERT INTO claims VALUES (?, 1, '1.10', 'matched', 'YES')", (86_400,))
    ledger.path.chmod(0o600)

    assert ledger.cached_winner(86_400) is None
    assert ledger.cache_winner(86_400, "DOWN") == "DOWN"
    restarted = _ledger(tmp_path)
    assert restarted.cache_winner(86_400, "UP") == "DOWN"
    assert restarted.cached_winner(86_400) == "DOWN"
    with pytest.raises(safety.ValidationError):
        restarted.cache_winner(86_400, "INVALID")

    rows = restarted.all_rows()
    assert rows[0]["outcome"] == "UP"
    report = loss_report(rows, {86_400: "UP"}, max_daily_loss=Decimal(5), max_consecutive_losses=2)
    assert report["confirmed_daily_loss_usd"] == "1.10"


def test_concurrent_winner_writes_observe_one_persisted_value(tmp_path):
    ledger = _ledger(tmp_path)
    _matched(ledger, 86_400, winner=None)

    def cache(winner):
        return _ledger(tmp_path).cache_winner(86_400, winner)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(cache, ("UP", "DOWN")))
    assert results == [ledger.cached_winner(86_400)] * 2
    assert results[0] in {"UP", "DOWN"}


def test_operator_settle_only_completed_claim_and_cannot_override_cache(monkeypatch, tmp_path):
    ledger = _ledger(tmp_path)
    _matched(ledger, 86_400, winner=None)
    monkeypatch.setenv("POLY_GUARD_STATE_DIR", str(tmp_path))
    monkeypatch.setattr(round_guard, "now_seconds", lambda: 86_699.9)
    assert ledger_admin.main(["settle", "86400", "DOWN"]) == 1
    assert ledger.cached_winner(86_400) is None

    monkeypatch.setattr(round_guard, "now_seconds", lambda: 86_700)
    assert ledger_admin.main(["settle", "86400", "DOWN"]) == 0
    assert ledger_admin.main(["settle", "86400", "DOWN"]) == 0
    assert ledger_admin.main(["settle", "86400", "UP"]) == 1
    assert ledger_admin.main(["settle", "86100", "DOWN"]) == 1
    assert ledger.cached_winner(86_400) == "DOWN"


def test_abort_submitted_requires_prepost_guarantee_and_keeps_finalized_claims(tmp_path):
    ledger = _ledger(tmp_path)
    ledger.reserve(ROUND, Decimal(3), Decimal(5), now=ROUND)
    ledger.mark_submitted(ROUND)
    ledger.abort(ROUND)
    assert ledger.claim(ROUND) == "unknown"

    ledger.abort(ROUND, before_post=True)
    assert ledger.claim(ROUND) is None
    ledger.reserve(ROUND, Decimal(5), Decimal(5), now=ROUND)
    ledger.finish(ROUND, None)
    ledger.abort(ROUND, before_post=True)
    assert ledger.claim(ROUND) == "unknown"


def test_buy_reservation_check_validates_without_creating_or_claiming_ledger(tmp_path):
    ledger = _ledger(tmp_path)
    ledger.check_reservation(ROUND, Decimal(3), Decimal(5), now=ROUND)
    assert not ledger.path.exists()
    with pytest.raises(safety.ValidationError, match="daily budget"):
        ledger.check_reservation(ROUND, Decimal(3), Decimal(2), now=ROUND)

    ledger.reserve(ROUND, Decimal(3), Decimal(5), now=ROUND)
    with pytest.raises(safety.ValidationError, match="already claimed"):
        ledger.check_reservation(ROUND, Decimal(1), Decimal(5), now=ROUND)
    with pytest.raises(safety.ValidationError, match="daily budget"):
        ledger.check_reservation(ROUND + 300, Decimal(3), Decimal(5), now=ROUND + 300)
    ledger.check_reservation(ROUND + 300, Decimal(2), Decimal(5), now=ROUND + 300)
    assert ledger.claim(ROUND + 300) is None


def test_preflight_budget_reads_legacy_schema_without_migrating(tmp_path):
    ledger = _ledger(tmp_path)
    with closing(sqlite3.connect(ledger.path)) as db, db:
        db.execute("CREATE TABLE claims (round INTEGER PRIMARY KEY, day INTEGER NOT NULL, "
                   "amount TEXT NOT NULL, status TEXT NOT NULL)")
        db.execute("INSERT INTO claims VALUES (86400, 1, '4', 'matched')")
    ledger.path.chmod(0o600)

    with pytest.raises(safety.ValidationError, match="daily budget"):
        ledger.check_reservation(86_700, Decimal(2), Decimal(5), now=86_700)
    ledger.check_reservation(86_700, Decimal(1), Decimal(5), now=86_700)
    with closing(sqlite3.connect(ledger.path)) as db, db:
        assert [column[1] for column in db.execute("PRAGMA table_info(claims)")] == [
            "round", "day", "amount", "status",
        ]


@pytest.mark.parametrize("kind", ["public", "symlink", "dangling", "directory", "fifo", "malformed"])
def test_halt_read_fails_closed_on_untrusted_latch(tmp_path, monkeypatch, kind):
    monkeypatch.setenv("POLY_GUARD_STATE_DIR", str(tmp_path))
    target = tmp_path / "HALT"
    if kind in {"public", "malformed"}:
        target.write_text('{"reason":"test"}' if kind == "public" else "not-json")
        target.chmod(0o644 if kind == "public" else 0o600)
    elif kind == "directory":
        target.mkdir()
    elif kind == "fifo":
        os.mkfifo(target, 0o600)
    else:
        other = tmp_path / "other"
        if kind == "symlink":
            other.touch(mode=0o600)
        target.symlink_to(other)
    assert halt.read() == {"reason": "unreadable_halt_file"}


def test_operator_halt_and_unhalt_do_not_create_ledger(tmp_path, monkeypatch):
    monkeypatch.setenv("POLY_GUARD_STATE_DIR", str(tmp_path))
    assert halt.read() is None
    assert ledger_admin.main(["halt", "operator request"]) == 0
    assert halt.read()["reason"] == "operator request"
    assert (halt.path().stat().st_mode & 0o777) == 0o600
    assert ledger_admin.main(["unhalt"]) == 0
    assert ledger_admin.main(["unhalt"]) == 0
    assert halt.read() is None
    assert not _ledger(tmp_path).path.exists()
