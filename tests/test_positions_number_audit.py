"""Positions and position-detail numbers that must match grouped trades."""

from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]


def test_date_filtered_win_rate_pairs_verticals_like_the_mart():
    from app.outcome_units import outcome_win_loss

    sql = (ROOT / "dbt/models/marts/positions_summary.sql").read_text()
    runtime = (ROOT / "app/positions_page.py").read_text()
    for text in (sql, runtime):
        assert "vertical_pair_key" in text
        assert "n_mutual" in text
    # The old date filter collapsed every same-day spread into one result.
    assert "Diagonal Put Spread',\n                'Straddle', 'Strangle'" not in runtime
    rows = [
        {"strategy": "Put Spread", "status": "Closed", "total_pnl": 55,
         "tenant_id": "t", "account": "a", "user_id": 1, "symbol": "XYZ",
         "open_date": "2026-04-02", "option_expiry": "2026-04-17",
         "direction": "Sold", "option_strike": 90, "option_type": "P",
         "trade_symbol": "XYZ-P90"},
        {"strategy": "Put Spread", "status": "Closed", "total_pnl": -15,
         "tenant_id": "t", "account": "a", "user_id": 1, "symbol": "XYZ",
         "open_date": "2026-04-02", "option_expiry": "2026-04-17",
         "direction": "Bought", "option_strike": 85, "option_type": "P",
         "trade_symbol": "XYZ-P85"},
        {"strategy": "Put Spread", "status": "Closed", "total_pnl": -40,
         "tenant_id": "t", "account": "a", "user_id": 1, "symbol": "XYZ",
         "open_date": "2026-04-02", "option_expiry": "2026-04-17",
         "direction": "Sold", "option_strike": 80, "option_type": "P",
         "trade_symbol": "XYZ-P80"},
        {"strategy": "Put Spread", "status": "Closed", "total_pnl": 10,
         "tenant_id": "t", "account": "a", "user_id": 1, "symbol": "XYZ",
         "open_date": "2026-04-02", "option_expiry": "2026-04-17",
         "direction": "Bought", "option_strike": 75, "option_type": "P",
         "trade_symbol": "XYZ-P75"},
    ]
    # 90/85 nets +40. 80/75 nets -30. Two results, not one +10 day.
    assert outcome_win_loss(rows) == (1, 1)


def test_two_same_day_verticals_are_two_closed_results():
    from app.outcome_units import outcome_win_loss

    rows = [
        {"strategy": "Call Spread", "status": "Closed", "total_pnl": 180,
         "tenant_id": "t", "account": "a", "user_id": 1, "symbol": "XYZ",
         "open_date": "2026-04-02", "option_expiry": "2026-04-02",
         "direction": "Sold", "option_strike": 100, "option_type": "C",
         "trade_symbol": "XYZ-C100"},
        {"strategy": "Call Spread", "status": "Closed", "total_pnl": -40,
         "tenant_id": "t", "account": "a", "user_id": 1, "symbol": "XYZ",
         "open_date": "2026-04-02", "option_expiry": "2026-04-02",
         "direction": "Bought", "option_strike": 105, "option_type": "C",
         "trade_symbol": "XYZ-C105"},
        {"strategy": "Call Spread", "status": "Closed", "total_pnl": -90,
         "tenant_id": "t", "account": "a", "user_id": 1, "symbol": "XYZ",
         "open_date": "2026-04-02", "option_expiry": "2026-04-02",
         "direction": "Sold", "option_strike": 110, "option_type": "C",
         "trade_symbol": "XYZ-C110"},
        {"strategy": "Call Spread", "status": "Closed", "total_pnl": 20,
         "tenant_id": "t", "account": "a", "user_id": 1, "symbol": "XYZ",
         "open_date": "2026-04-02", "option_expiry": "2026-04-02",
         "direction": "Bought", "option_strike": 115, "option_type": "C",
         "trade_symbol": "XYZ-C115"},
    ]
    # 100/105 nets +140. 110/115 nets -70. Two results, not one +70 day.
    assert outcome_win_loss(rows) == (1, 1)


def test_closed_trade_average_uses_one_unit_per_spread():
    sql = (ROOT / "dbt/models/marts/positions_summary.sql").read_text()
    runtime = (ROOT / "app/positions_page.py").read_text()
    assert "num_closed_units" in sql
    assert "closed_unit_pnl" in sql
    assert "countif(c.status = 'Closed')" not in sql
    assert "num_closed_units" in runtime
    assert "closed_unit_pnl" in runtime
    assert "COUNTIF(c.status = 'Closed')" not in runtime


def test_strategy_table_weights_average_pnl_by_closed_trades():
    from app.positions_page import strategy_rollup_frame

    frame = pd.DataFrame([
        _row(avg=200, units=1, days=10, groups=2, pnl=200),
        _row(avg=0, units=9, days=30, groups=1, pnl=0),
    ])
    rolled = strategy_rollup_frame(frame)
    assert float(rolled.iloc[0]["avg_pnl_per_trade"]) == 20
    assert abs(float(rolled.iloc[0]["avg_days_in_trade"]) - (10 * 2 + 30) / 3) < 1e-9

    bare = frame.drop(columns=["num_closed_units"])
    fallback = strategy_rollup_frame(bare)
    assert float(fallback.iloc[0]["avg_pnl_per_trade"]) == 100


def test_raw_trade_log_keeps_the_year_and_totals_its_cash():
    """Dates outside this year stay readable, and the cash total is the rows."""
    detail = (ROOT / "app/templates/position_detail.html").read_text()
    raw = detail.split('id="pd-raw"', 1)[1].split("htShareModal", 1)[0]
    assert "t.trade_date|compact_date" in raw
    assert "trade_cash" in raw
    assert ">Total</td>" in raw
    positions = (ROOT / "app/templates/positions.html").read_text()
    table = positions.split('id="symbolTable"', 1)[1].split("positionsTable", 1)[0]
    assert "shown_total" in table
    assert ">Total</td>" in table
    assert "kpis.total_return" in table


def test_symbol_and_strategy_rows_add_to_the_hero():
    """Whole-dollar rows add down to the headline and across each row."""
    from app.book_totals import hero_book
    from app.positions_page import reconcile_position_rows

    frame = pd.DataFrame([
        {
            "realized_pnl": 10.4, "unrealized_pnl": 0.4, "total_dividend_income": 0.4,
            "total_pnl": 11.2,
        },
        {
            "realized_pnl": 0.4, "unrealized_pnl": -0.2, "total_dividend_income": 0.2,
            "total_pnl": 0.4,
        },
    ])
    book = hero_book(frame)
    symbols = [
        {
            "symbol": "AAA",
            "realized_pnl": 10.4, "unrealized_pnl": 0.4, "total_dividend_income": 0.4,
        },
        {
            "symbol": "BBB",
            "realized_pnl": 0.4, "unrealized_pnl": -0.2, "total_dividend_income": 0.2,
        },
    ]
    strategies = [
        {
            "strategy": "Covered Call",
            "realized_pnl": 10.8, "unrealized_pnl": 0.2, "total_dividend_income": 0.6,
        },
    ]
    kpis = {
        "realized_pnl": book["realized"],
        "unrealized_pnl": book["unrealized"],
        "dividend_income": book["dividends"],
        "total_return": book["total"],
    }
    reconcile_position_rows(symbols, strategies, kpis)

    assert sum(row["shown_total"] for row in symbols) == book["total"]
    assert sum(row["shown_realized_pnl"] for row in symbols) == book["realized"]
    assert sum(row["shown_unrealized_pnl"] for row in symbols) == book["unrealized"]
    assert sum(row["shown_total_dividend_income"] for row in symbols) == book["dividends"]
    for row in symbols:
        assert (
            row["shown_realized_pnl"]
            + row["shown_unrealized_pnl"]
            + row["shown_total_dividend_income"]
        ) == row["shown_total"]
    assert sum(row["shown_total"] for row in strategies) == book["total"]


def test_tag_rollup_counts_a_spread_as_one_outcome():
    from app.positions_page import _rollup_classification_rows

    rows = pd.DataFrame([
        _leg(pnl=300, expiry="2026-01-02", symbol_id="short"),
        _leg(pnl=-100, expiry="2026-01-02", symbol_id="long"),
        _leg(pnl=0, expiry="2026-02-20", symbol_id="other-short"),
        _leg(pnl=0, expiry="2026-02-20", symbol_id="other-long"),
    ])
    rolled = _rollup_classification_rows(rows)
    assert int(rolled.iloc[0]["num_winners"]) == 1
    assert int(rolled.iloc[0]["num_losers"]) == 0
    assert int(rolled.iloc[0]["num_closed_units"]) == 2
    assert float(rolled.iloc[0]["avg_pnl_per_trade"]) == 100


def test_tag_rollup_keeps_unequal_condor_sides_separate():
    from app.positions_page import (
        POSITIONS_TAG_STRAT_QUERY,
        _rollup_classification_rows,
    )

    assert "END AS quantity" in POSITIONS_TAG_STRAT_QUERY
    assert "c.tenant_id IS NOT DISTINCT FROM s.tenant_id" in POSITIONS_TAG_STRAT_QUERY

    call_short = _leg(pnl=250, expiry="2027-01-15", symbol_id="call-short")
    call_long = _leg(pnl=-50, expiry="2027-01-15", symbol_id="call-long")
    put_short = _leg(pnl=-200, expiry="2027-01-15", symbol_id="put-short")
    put_long = _leg(pnl=-50, expiry="2027-01-15", symbol_id="put-long")
    for row in (call_short, call_long):
        row.update(strategy="Iron Condor", quantity=1)
    for row in (put_short, put_long):
        row.update(strategy="Iron Condor", quantity=2)

    rolled = _rollup_classification_rows(pd.DataFrame([
        call_short, call_long, put_short, put_long,
    ]))

    assert int(rolled.iloc[0]["num_winners"]) == 1
    assert int(rolled.iloc[0]["num_losers"]) == 1
    assert int(rolled.iloc[0]["num_closed_units"]) == 2
    assert float(rolled.iloc[0]["avg_pnl_per_trade"]) == -25


def _row(*, avg, units, days, groups, pnl):
    return {
        "tenant_id": "snaptrade:one",
        "account": "Schwab Account",
        "strategy": "Call Spread",
        "status": "Closed",
        "total_pnl": pnl,
        "realized_pnl": pnl,
        "unrealized_pnl": 0,
        "total_premium_received": 0,
        "total_dividend_income": 0,
        "total_return": pnl,
        "num_individual_trades": 1,
        "num_winners": 1 if pnl > 0 else 0,
        "num_losers": 1 if pnl < 0 else 0,
        "avg_pnl_per_trade": avg,
        "num_closed_units": units,
        "avg_days_in_trade": days,
        "num_trade_groups": groups,
    }


def _leg(*, pnl, expiry, symbol_id):
    return {
        "tenant_id": "snaptrade:one",
        "account": "Schwab Account",
        "user_id": 1,
        "symbol": "SPX",
        "strategy": "Call Spread",
        "status": "Closed",
        "open_date": "2026-01-02",
        "close_date": expiry,
        "option_expiry": expiry,
        "trade_symbol": symbol_id,
        "days_in_trade": 1,
        "total_pnl": pnl,
        "realized_pnl": pnl,
        "unrealized_pnl": 0,
        "num_trades": 1,
        "premium_received": max(pnl, 0),
        "premium_paid": abs(min(pnl, 0)),
        "is_winner": pnl > 0,
    }
