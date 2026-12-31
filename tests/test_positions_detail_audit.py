"""Positions and Position Detail defects from the December 2026 audit.

Made-up figures only. These pin the date-filter grain, the strategy
filter on the raw log, the chart cliff, and the Positions links that
used to carry a date window the detail page only applied to fills.
"""

from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]


def test_positions_symbol_links_do_not_carry_a_date_window():
    html = (ROOT / "app/templates/positions.html").read_text()
    links = [
        line for line in html.splitlines()
        if "position_detail" in line and "scoped_url" in line
    ]
    assert links
    for line in links:
        assert "start_date" not in line
        assert "end_date" not in line


def test_position_detail_does_not_filter_only_the_raw_log_by_date():
    source = (ROOT / "app/position_detail.py").read_text()
    assert 'trades_df["trade_date"] >= start_date' not in source
    assert 'trades_df["trade_date"] <= end_date' not in source


def _classes():
    return pd.DataFrame([
        {
            "tenant_id": "t1", "account": "Paper", "symbol": "XYZ",
            "trade_symbol": "XYZ_session_1", "trade_group_type": "equity_session",
            "strategy": "Buy and Hold",
            "open_date": "2026-01-05", "close_date": "2026-06-30",
        },
        {
            "tenant_id": "t1", "account": "Paper", "symbol": "XYZ",
            "trade_symbol": "XYZ   260320C00100000", "trade_group_type": "option_contract",
            "strategy": "Covered Call",
            "open_date": "2026-02-02", "close_date": "2026-03-20",
        },
        {
            "tenant_id": "t1", "account": "Paper", "symbol": "XYZ",
            "trade_symbol": "XYZ   260417C00105000", "trade_group_type": "option_contract",
            "strategy": "Call Spread",
            "open_date": "2026-04-01", "close_date": "2026-04-10",
        },
        {
            "tenant_id": "t1", "account": "Paper", "symbol": "XYZ",
            "trade_symbol": "XYZ   260417C00110000", "trade_group_type": "option_contract",
            "strategy": "Call Spread",
            "open_date": "2026-04-01", "close_date": "2026-04-10",
        },
        {
            "tenant_id": "t1", "account": "Paper", "symbol": "XYZ",
            "trade_symbol": "XYZ   260515C00100000", "trade_group_type": "option_contract",
            "strategy": "Covered Call",
            "open_date": "2026-03-02", "close_date": "2026-03-20",
        },
        {
            "tenant_id": "t1", "account": "Paper", "symbol": "XYZ",
            "trade_symbol": "XYZ   260515C00100000", "trade_group_type": "option_contract",
            "strategy": "Naked Call",
            "open_date": "2026-05-01", "close_date": "2026-05-15",
        },
        {
            "tenant_id": "t1", "account": "Paper", "symbol": "STK",
            "trade_symbol": "STK_session_1", "trade_group_type": "equity_session",
            "strategy": "Buy and Hold",
            "open_date": "2026-01-08", "close_date": None,
        },
    ])


def _fill(**kwargs):
    row = {
        "tenant_id": "t1", "account": "Paper", "symbol": "XYZ",
        "trade_date": "2026-02-02", "action": "equity_buy",
        "instrument_type": "Equity", "trade_symbol": "XYZ",
        "quantity": 100, "amount": -4000, "fees": 0,
    }
    row.update(kwargs)
    return row


def test_covered_call_view_keeps_shares_from_a_buy_and_hold_session():
    from app.position_detail import filter_trades_for_strategy

    trades = pd.DataFrame([
        _fill(trade_date="2026-01-05", amount=-4000),
        _fill(trade_date="2026-02-02", action="option_sell_to_open",
              instrument_type="Call", trade_symbol="XYZ   260320C00100000",
              quantity=-1, amount=250),
        _fill(trade_date="2026-03-20", action="option_expired",
              instrument_type="Call", trade_symbol="XYZ   260320C00100000",
              quantity=1, amount=0),
        _fill(trade_date="2026-02-10", action="dividend",
              instrument_type="Dividend", trade_symbol="XYZ",
              quantity=0, amount=12.5),
        _fill(trade_date="2026-04-01", action="option_sell_to_open",
              instrument_type="Call", trade_symbol="XYZ   260417C00105000",
              quantity=-1, amount=180),
    ])
    kept, excluded = filter_trades_for_strategy(trades, _classes(), "Covered Call")
    actions = set(kept["action"])
    assert "equity_buy" in actions
    assert "dividend" in actions
    assert "option_sell_to_open" in actions
    assert set(kept.loc[kept["instrument_type"] == "Call", "trade_symbol"]) == {
        "XYZ   260320C00100000"
    }
    assert excluded == 1


def test_stock_only_symbol_and_dividends_stay_on_buy_and_hold():
    from app.position_detail import filter_trades_for_strategy

    trades = pd.DataFrame([
        _fill(symbol="STK", trade_symbol="STK", trade_date="2026-01-08", amount=-900),
        _fill(symbol="STK", trade_symbol="STK", trade_date="2026-03-01",
              action="dividend", instrument_type="Dividend", quantity=0, amount=8),
    ])
    kept, excluded = filter_trades_for_strategy(trades, _classes(), "Buy and Hold")
    assert excluded == 0
    assert list(kept["action"]) == ["equity_buy", "dividend"]


def test_call_spread_view_drops_share_fills():
    from app.position_detail import filter_trades_for_strategy

    trades = pd.DataFrame([
        _fill(trade_date="2026-01-05"),
        _fill(trade_date="2026-04-01", action="option_sell_to_open",
              instrument_type="Call", trade_symbol="XYZ260417C00105000",
              quantity=-1, amount=180),
        _fill(trade_date="2026-04-01", action="option_buy_to_open",
              instrument_type="Call", trade_symbol="XYZ   260417C00110000",
              quantity=1, amount=-60),
    ])
    kept, excluded = filter_trades_for_strategy(trades, _classes(), "Call Spread")
    assert excluded == 1
    assert set(kept["action"]) == {"option_sell_to_open", "option_buy_to_open"}
    assert "equity_buy" not in set(kept["action"])


def test_reopened_contract_keeps_each_episode_on_its_own_strategy():
    from app.position_detail import assign_fill_strategies, filter_trades_for_strategy

    trades = pd.DataFrame([
        _fill(trade_date="2026-03-02", action="option_sell_to_open",
              instrument_type="Call", trade_symbol="XYZ   260515C00100000",
              quantity=-1, amount=140),
        _fill(trade_date="2026-05-01", action="option_sell_to_open",
              instrument_type="Call", trade_symbol="XYZ   260515C00100000",
              quantity=-1, amount=90),
    ])
    labeled = assign_fill_strategies(trades, _classes())
    assert list(labeled["strategy"]) == ["Covered Call", "Naked Call"]
    covered, _ = filter_trades_for_strategy(trades, _classes(), "Covered Call")
    naked, _ = filter_trades_for_strategy(trades, _classes(), "Naked Call")
    assert list(covered["trade_date"].astype(str)) == ["2026-03-02"]
    assert list(naked["trade_date"].astype(str)) == ["2026-05-01"]


def test_strategy_chart_matches_the_unfiltered_series():
    from app.position_detail import select_position_chart

    mart = {
        "dates": [f"2026-01-{day:02d}" for day in range(1, 29)] + ["2026-02-02", "2026-02-03"],
        "total": [float(i) for i in range(30)],
        "equity": [float(i) for i in range(30)],
        "options": [0.0] * 30,
        "dividends": [0.0] * 30,
        "underlying_price": [40.0 + i for i in range(30)],
        "has_underlying_price": True,
    }
    fallback = {
        "dates": mart["dates"][:12],
        "total": [5.0] * 12,
        "equity": [5.0] * 12,
        "options": [0.0] * 12,
        "dividends": [0.0] * 12,
        "underlying_price": [],
        "has_underlying_price": False,
    }
    chosen = select_position_chart(mart, fallback, strategy_filtered=True)
    assert chosen["dates"] == mart["dates"]
    assert chosen["total"] == mart["total"]
    assert chosen["underlying_price"] == mart["underlying_price"]
    assert len(chosen["dates"]) == 30
    # The unfiltered page may still prefer a fallback; the strategy view may not.
    assert select_position_chart(mart, fallback, strategy_filtered=False) is fallback


def test_reopened_short_does_not_merge_two_spread_results():
    from app.outcome_units import outcome_win_loss

    def leg(open_date, direction, strike, pnl, symbol):
        return {
            "strategy": "Call Spread", "status": "Closed", "total_pnl": pnl,
            "tenant_id": "t", "account": "a", "user_id": 1, "symbol": "XYZ",
            "open_date": open_date, "option_expiry": "2026-06-19",
            "direction": direction, "option_strike": strike, "option_type": "C",
            "trade_symbol": symbol,
        }

    rows = [
        leg("2026-03-02", "Sold", 100, 80, "XYZ-C100"),
        leg("2026-03-02", "Bought", 105, -20, "XYZ-C105"),
        leg("2026-05-01", "Sold", 100, -50, "XYZ-C100"),
        leg("2026-05-01", "Bought", 105, 10, "XYZ-C105"),
    ]
    # Same short symbol, two open dates: +60 and -40, not one +20 result.
    assert outcome_win_loss(rows) == (1, 1)
