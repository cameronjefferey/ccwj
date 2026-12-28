#!/usr/bin/env python
"""Backfill SnapTrade order execution timestamps into the raw side table.

Pulls executed orders for every connected account, including a frozen
trial or a connection marked broken, over the longest window SnapTrade
allows (90 days on ``get_user_account_orders``) and upserts them into
``order_executions``. An account with no ``tenant_id`` is skipped
because the merge key needs it. Does not read or write
``trade_history``.

The live sync already writes this table going forward. This script is
for history already sitting on the orders endpoint.

Usage (from the repo root, with the app env loaded):

    python scripts/backfill_order_executions.py --dry-run --env dev
    python scripts/backfill_order_executions.py --env dev
    python scripts/backfill_order_executions.py --dataset analytics_raw_dev

``--env dev`` writes ``analytics_raw_dev``. ``--env prod`` writes
``analytics_raw`` and is refused unless ``--allow-prod`` is also set.
A dry run names the dataset and does not write, including when the
target is production. With neither flag, ``BQ_RAW_DATASET`` is used
(``analytics_raw`` when unset), and a production write still requires
``--allow-prod``.

The line it prints is counts and the dataset name. It does not print
account ids, symbols, prices, or timestamps.
"""
from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def backfill_failed(summary) -> bool:
    """True when any account was only partially read or failed to write."""
    return bool(summary.get("fetch_errors") or summary.get("write_errors"))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Upsert SnapTrade order execution times into the raw "
            "order_executions side table."
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch and count rows. Do not write BigQuery.",
    )
    parser.add_argument(
        "--env",
        choices=("dev", "prod"),
        help="dev = analytics_raw_dev, prod = analytics_raw.",
    )
    parser.add_argument(
        "--dataset",
        help="Raw dataset name. Mutually exclusive with --env.",
    )
    parser.add_argument(
        "--allow-prod",
        action="store_true",
        help="Required to write analytics_raw. Not required for --dry-run.",
    )
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    from app.order_executions import (
        ProdWriteRefused,
        format_backfill_summary,
        load_order_history,
        resolve_dataset,
        run_backfill,
        upsert_order_executions,
    )
    try:
        dataset = resolve_dataset(
            env=args.env,
            dataset=args.dataset,
            allow_prod=args.allow_prod,
            dry_run=args.dry_run,
        )
    except (ProdWriteRefused, ValueError) as exc:
        print(str(exc), file=sys.stderr)
        return 2

    os.environ.setdefault("FLASK_APP", "app:app")
    from app.models import (
        get_snaptrade_user,
        init_db,
        list_all_snaptrade_accounts,
    )
    from app.snaptrade import _get_snaptrade_client

    init_db()
    client = _get_snaptrade_client()
    if client is None:
        print("Could not build SnapTrade client.", file=sys.stderr)
        return 1
    secrets = {}

    def fetch_orders(row):
        user_id = row.get("user_id")
        if user_id not in secrets:
            secrets[user_id] = get_snaptrade_user(user_id)
        snap = secrets[user_id]
        if not snap:
            raise RuntimeError("SnapTrade user credentials are unavailable")
        return load_order_history(
            client,
            snap["snaptrade_user_id"],
            snap["snaptrade_secret"],
            row.get("snaptrade_account_id"),
        )

    def upsert(rows):
        return upsert_order_executions(rows, dataset=dataset)

    summary = run_backfill(
        list_all_snaptrade_accounts() or [],
        dataset=dataset,
        dry_run=args.dry_run,
        fetch_orders=fetch_orders,
        upsert=upsert,
    )
    print(format_backfill_summary(summary, dataset=dataset, dry_run=args.dry_run))
    if backfill_failed(summary):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
