"""Two identical fills from distinct orders must both survive.

Made-up numbers only. Two buys of 2 contracts at $1.00 with the same
$0.50 fee are two orders when the broker ids differ, and one fill when
the same activity is imported twice.
"""
from pathlib import Path

import pandas as pd

from app.history_fill_identity import activity_source_id, order_source_id
from app.snaptrade_normalize import activities_to_history_df, orders_to_history_df
from app.upload import HISTORY_SEED_COLUMNS, _dedup_history_rows
from app.weekly_digest import grouped_option_trades
from app.weekly_review import _dedupe_lot_fills


TENANT = "snaptrade:made-up-account"
SYMBOL = "SPXW  261231P05000000"


def _history_row(*, action, source_id, desc, amount, fees="0.50"):
    return {
        "Account": "Schwab Account",
        "user_id": "1",
        "tenant_id": TENANT,
        "Date": "12/31/2026",
        "Action": action,
        "Symbol": SYMBOL,
        "Description": desc,
        "Quantity": 2,
        "Price": 1.00 if action.startswith("Buy") else 1.50,
        "fees_and_comm": fees,
        "Amount": amount,
        "source_id": source_id,
    }


def test_two_distinct_identical_orders_are_both_kept():
    rows = [
        _history_row(
            action="Buy to Open",
            source_id="activity:order-a",
            desc="Bought 2 SPXW puts",
            amount=-200.50,
        ),
        _history_row(
            action="Buy to Open",
            source_id="activity:order-b",
            desc="Bought 2 SPXW puts",
            amount=-200.50,
        ),
    ]
    out = _dedup_history_rows(pd.DataFrame(rows), HISTORY_SEED_COLUMNS)
    assert len(out) == 2
    assert set(out["source_id"]) == {"activity:order-a", "activity:order-b"}


def test_true_duplicate_reimport_still_dedupes():
    row = _history_row(
        action="Buy to Open",
        source_id="activity:same-fill",
        desc="Bought 2 SPXW puts",
        amount=-200.50,
    )
    again = dict(row)
    again["Amount"] = -200.5000001
    out = _dedup_history_rows(pd.DataFrame([row, again]), HISTORY_SEED_COLUMNS)
    assert len(out) == 1
    assert out.iloc[0]["source_id"] == "activity:same-fill"


def test_blank_id_identical_csv_rows_still_collapse():
    row = _history_row(
        action="Buy to Open",
        source_id="",
        desc="Bought 2 SPXW puts",
        amount=-200.50,
    )
    out = _dedup_history_rows(pd.DataFrame([row, dict(row)]), HISTORY_SEED_COLUMNS)
    assert len(out) == 1


def test_order_and_blank_id_statement_still_collapse():
    order = _history_row(
        action="Buy to Open",
        source_id="order:abc",
        desc=SYMBOL,
        amount=-200.00,
        fees="",
    )
    activity = _history_row(
        action="Buy to Open",
        source_id="",
        desc="Bought 2 SPXW puts",
        amount=-200.50,
    )
    out = _dedup_history_rows(
        pd.DataFrame([order, activity]), HISTORY_SEED_COLUMNS,
    )
    assert len(out) == 1
    assert "Bought" in str(out.iloc[0]["Description"])


def test_order_and_activity_copies_of_one_fill_still_collapse():
    order = _history_row(
        action="Buy to Open",
        source_id="order:abc",
        desc=SYMBOL,
        amount=-200.00,
        fees="",
    )
    activity = _history_row(
        action="Buy to Open",
        source_id="activity:xyz",
        desc="Bought 2 SPXW puts",
        amount=-200.50,
    )
    out = _dedup_history_rows(
        pd.DataFrame([order, activity]), HISTORY_SEED_COLUMNS,
    )
    assert len(out) == 1
    assert "Bought" in str(out.iloc[0]["Description"])


def test_activities_stamp_distinct_source_ids():
    acts = [
        {
            "id": "fill-1",
            "type": "BUY",
            "option_type": "BUY_TO_OPEN",
            "option_symbol": {
                "ticker": SYMBOL,
                "option_type": "PUT",
                "strike_price": 5000.0,
                "expiration_date": "2026-12-31",
                "underlying_symbol": {"symbol": "SPXW", "raw_symbol": "SPXW"},
            },
            "description": "Bought 2 SPXW puts",
            "trade_date": "2026-12-31",
            "units": 2,
            "price": 1.00,
            "amount": -200.50,
            "fee": 0.50,
        },
        {
            "id": "fill-2",
            "type": "BUY",
            "option_type": "BUY_TO_OPEN",
            "option_symbol": {
                "ticker": SYMBOL,
                "option_type": "PUT",
                "strike_price": 5000.0,
                "expiration_date": "2026-12-31",
                "underlying_symbol": {"symbol": "SPXW", "raw_symbol": "SPXW"},
            },
            "description": "Bought 2 SPXW puts",
            "trade_date": "2026-12-31",
            "units": 2,
            "price": 1.00,
            "amount": -200.50,
            "fee": 0.50,
        },
    ]
    df = activities_to_history_df(
        acts, account_name="Schwab Account", user_id=1, tenant_id=TENANT,
    )
    assert list(df["source_id"]) == [
        activity_source_id("fill-1"),
        activity_source_id("fill-2"),
    ]
    kept = _dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(kept) == 2


def test_non_fill_activities_do_not_stamp_unstable_source_ids():
    activities = [
        {
            "id": "first-read-id",
            "type": "DEPOSIT",
            "description": "ACH deposit",
            "amount": 1000,
            "trade_date": "2026-12-31",
        },
        {
            "id": "second-read-id",
            "type": "DEPOSIT",
            "description": "ACH deposit",
            "amount": 1000,
            "trade_date": "2026-12-31",
        },
    ]
    df = activities_to_history_df(
        activities, account_name="Schwab Account", user_id=1, tenant_id=TENANT,
    )
    assert set(df["source_id"]) == {""}
    kept = _dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(kept) == 1


def test_existing_non_fill_activity_ids_are_repaired_by_dedup():
    first = _fee_row(source_id="activity:first-read-id", desc="ACH deposit")
    first["Action"] = "Deposit"
    first["Amount"] = 1000
    second = dict(first, source_id="activity:second-read-id")
    out = _dedup_history_rows(
        pd.DataFrame([first, second]), HISTORY_SEED_COLUMNS,
    )
    assert len(out) == 1
    assert out.iloc[0]["source_id"] == ""


def test_existing_reinvest_activity_ids_are_repaired_by_dedup():
    first = _history_row(
        action="Buy",
        source_id="activity:first-read-id:reinvest",
        desc="Dividend reinvestment",
        amount=-200.00,
        fees="",
    )
    second = dict(first, source_id="activity:second-read-id:reinvest")
    out = _dedup_history_rows(
        pd.DataFrame([first, second]), HISTORY_SEED_COLUMNS,
    )
    assert len(out) == 1
    assert out.iloc[0]["source_id"] == ""


def test_orders_stamp_brokerage_order_id():
    order = {
        "brokerage_order_id": "ord-9",
        "status": "EXECUTED",
        "action": "BUY_OPEN",
        "option_symbol": {
            "ticker": SYMBOL,
            "option_type": "PUT",
            "strike_price": 5000.0,
            "expiration_date": "2026-12-31",
        },
        "filled_quantity": 2,
        "execution_price": 1.00,
        "time_executed": "2026-12-31T15:00:00Z",
        "fee": 0.50,
    }
    df = orders_to_history_df(
        [order], account_name="Schwab Account", user_id=1, tenant_id=TENANT,
    )
    assert df.iloc[0]["source_id"] == order_source_id("ord-9")


def test_lot_dedupe_keeps_distinct_source_ids_and_drops_join_copies():
    base = {
        "tenant_id": TENANT,
        "account": "Schwab Account",
        "trade_symbol": SYMBOL,
        "action": "option_buy_to_open",
        "trade_date": "2026-12-31",
        "quantity": 2,
        "price": 1.00,
        "amount": -200.50,
        "fees": 0.50,
    }
    first = dict(base, source_id="activity:order-a")
    second = dict(base, source_id="activity:order-b")
    join_copy = dict(first)
    kept = _dedupe_lot_fills([first, join_copy, second])
    assert len(kept) == 2
    assert {row["source_id"] for row in kept} == {
        "activity:order-a", "activity:order-b",
    }


def test_weekly_email_total_includes_both_buys_and_both_sales():
    fills = []
    for sid, action, price, amount in (
        ("activity:buy-a", "option_buy_to_open", 1.00, -200.50),
        ("activity:buy-b", "option_buy_to_open", 1.00, -200.50),
        ("activity:sell-a", "option_sell_to_close", 1.50, 299.50),
        ("activity:sell-b", "option_sell_to_close", 1.50, 299.50),
    ):
        fills.append({
            "tenant_id": TENANT,
            "account": "Schwab Account",
            "trade_date": "2026-12-31",
            "action": action,
            "trade_symbol": SYMBOL,
            "quantity": 2,
            "price": price,
            "fees": 0.50,
            "amount": amount,
            "source_id": sid,
        })
    trades = grouped_option_trades(pd.DataFrame(fills), "2026-12-28", "2027-01-03")
    assert trades, "closed identical lots should produce a digest trade"
    total = round(sum(t["pnl"] for t in trades), 2)
    # Two buys at -200.50 and two sales at +299.50.
    assert total == 198.00


def _fee_row(*, source_id, desc="ADR MGMT FEE"):
    return {
        "Account": "Schwab Account",
        "user_id": "1",
        "tenant_id": TENANT,
        "Date": "12/31/2026",
        "Action": "ADR Mgmt Fee",
        "Symbol": "",
        "Description": desc,
        "Quantity": "",
        "Price": "",
        "fees_and_comm": "",
        "Amount": -1.25,
        "source_id": source_id,
    }


def test_legacy_blank_symbol_fee_collapses_with_resynced_source_id():
    legacy = _fee_row(source_id="")
    synced = _fee_row(source_id="activity:fee-1")
    out = _dedup_history_rows(
        pd.DataFrame([legacy, synced]), HISTORY_SEED_COLUMNS,
    )
    assert len(out) == 1
    assert out.iloc[0]["source_id"] == ""


def test_legacy_blank_symbol_interest_collapses_with_resynced_source_id():
    legacy = _fee_row(source_id="", desc="CREDIT INTEREST")
    legacy["Action"] = "Credit Interest"
    legacy["Amount"] = 0.42
    synced = dict(legacy)
    synced["source_id"] = "activity:int-1"
    out = _dedup_history_rows(
        pd.DataFrame([legacy, synced]), HISTORY_SEED_COLUMNS,
    )
    assert len(out) == 1
    assert out.iloc[0]["source_id"] == ""


def test_legacy_fill_plus_two_synced_ids_keeps_two_rows():
    legacy = _history_row(
        action="Buy to Open",
        source_id="",
        desc="Bought 20 SPXW puts",
        amount=-800.00,
    )
    legacy["Quantity"] = 20
    legacy["Price"] = 4.00
    first = dict(legacy)
    first["source_id"] = "activity:buy-a"
    second = dict(legacy)
    second["source_id"] = "activity:buy-b"
    out = _dedup_history_rows(
        pd.DataFrame([legacy, first, second]), HISTORY_SEED_COLUMNS,
    )
    assert len(out) == 2
    assert set(out["source_id"]) == {"activity:buy-a", "activity:buy-b"}


def test_repair_legacy_blank_symbol_fee_collapses_with_source_id():
    import importlib.util
    from pathlib import Path

    spec = importlib.util.spec_from_file_location(
        "repair_history_fill_dedup",
        Path(__file__).resolve().parents[1] / "scripts" / "repair_history_fill_dedup.py",
    )
    repair = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(repair)
    legacy = _fee_row(source_id="")
    synced = _fee_row(source_id="activity:fee-1")
    out = repair._dedup_history_rows(
        pd.DataFrame([legacy, synced]), repair.HISTORY_SEED_COLUMNS,
    )
    assert len(out) == 1
    assert out.iloc[0]["source_id"] == ""


def test_alpaca_duplicate_fill_drop_still_keys_on_fill_wording():
    sql = (
        Path(__file__).resolve().parents[1]
        / "dbt" / "models" / "staging" / "brokers" / "stg_broker_alpaca_history.sql"
    ).read_text()
    assert "(PARTIAL_)?FILL at " in sql
    assert "_n_aggregate >= 1 and not _is_partial_fill" in sql
    assert "source_id" in sql
