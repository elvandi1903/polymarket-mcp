"""Operator CLI for BUY claims. Never exposed as an MCP tool.

Usage:
    python -m polymarket_mcp.ledger_admin resolve <round> <matched|no_fill>
    python -m polymarket_mcp.ledger_admin settle <round> <UP|DOWN>
    python -m polymarket_mcp.ledger_admin halt <reason>
    python -m polymarket_mcp.ledger_admin unhalt
    python -m polymarket_mcp.ledger_admin show
"""
from __future__ import annotations

import argparse
import json
import sqlite3

from . import halt, round_guard, safety


def _ledger():
    from .observability import _state_dir
    from .round_guard import BuyLedger

    return BuyLedger(_state_dir() / "buy-ledger.sqlite3")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="polymarket-ledger-admin")
    sub = parser.add_subparsers(dest="command", required=True)
    resolve = sub.add_parser("resolve", help="finalize one pending round")
    resolve.add_argument("round", type=int)
    resolve.add_argument("status", choices=["matched", "no_fill"])
    settle = sub.add_parser("settle", help="cache the winning side for a completed round")
    settle.add_argument("round", type=int)
    settle.add_argument("winner", choices=["UP", "DOWN"])
    latch = sub.add_parser("halt", help="halt new BUYs")
    latch.add_argument("reason")
    sub.add_parser("unhalt", help="clear the HALT latch")
    sub.add_parser("show", help="print every claim")
    args = parser.parse_args(argv)

    try:
        if args.command == "halt":
            halt.write(args.reason)
            print("halted")
        elif args.command == "unhalt":
            halt.clear()
            print("unhalted")
        elif args.command == "resolve":
            _ledger().resolve(args.round, args.status)
            print(f"resolved {args.round} as {args.status}")
        elif args.command == "settle":
            if args.round <= 0 or args.round % 300 or args.round + 300 > round_guard.now_seconds():
                raise safety.ValidationError("settle requires a completed BTC 5m round")
            winner = _ledger().cache_winner(args.round, args.winner)
            if winner != args.winner:
                raise safety.ValidationError(f"round already settled as {winner}")
            print(f"settled {args.round} as {winner}")
        else:
            print(json.dumps(_ledger().all_rows(), indent=2, default=str))
    except (safety.ValidationError, OSError, sqlite3.Error) as exc:
        print(f"rejected: {exc or type(exc).__name__}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
