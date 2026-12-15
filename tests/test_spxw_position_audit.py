"""Position-page audit: 0DTE scalps vs the other books.

Numbers are made up. Totals stay put; win rate and labels move only
where a same-day structure was collapsed or a 0DTE buy was called a strangle.
"""

from datetime import date

import pytest
from werkzeug.exceptions import NotFound

from app.outcome_units import group_vertical_spreads, split_option_lots
from app.position_detail import _count_placed_fills, _sync_headline_with_legs
from app.position_story import build_position_story
from app.symbol_sql import canonical_symbol

import pandas as pd


def test_symbol_rejects_a_breakout_and_canonicalizes_case():
    assert canonical_symbol("spxw") == "SPXW"
    assert canonical_symbol("BRK.B") == "BRK.B"
    assert canonical_symbol("ZZZ\\')) OR TRUE --") is None
    assert canonical_symbol("SPX W") is None
    assert canonical_symbol("") is None
    assert canonical_symbol("A" * 17) is None


def test_bad_symbol_404s_and_lowercase_redirects(monkeypatch):
    from flask_login import login_user

    from app import app
    from app.position_detail import position_detail

    class _Viewer:
        is_authenticated = True
        is_active = True
        is_anonymous = False
        id = 3

        def get_id(self):
            return "3"

    monkeypatch.setattr("app.position_detail._redirect_if_no_accounts", lambda: None)
    monkeypatch.setattr(
        "app.position_detail.get_bigquery_client",
        lambda: (_ for _ in ()).throw(AssertionError("warehouse must not run")),
    )
    with app.test_request_context("/position/ZZZ%5C%27%29%29%20OR%20TRUE%20--"):
        login_user(_Viewer())
        with pytest.raises(NotFound):
            position_detail("ZZZ\\')) OR TRUE --")
    with app.test_request_context("/position/spxw?tenants=snaptrade%3Aabc"):
        login_user(_Viewer())
        resp = position_detail("spxw")
    assert resp.status_code == 302
    assert resp.location.endswith("/position/SPXW?tenants=snaptrade%3Aabc") or (
        "/position/SPXW" in resp.location and "tenants=" in resp.location
    )


_STRUCTURES = {
    "Call Spread", "Put Spread", "Iron Condor",
    "Diagonal Call Spread", "Diagonal Put Spread",
    "Straddle", "Strangle",
}


def _old_units(rows):
    """The previous rule: every same-day structure of one strategy is one result."""
    groups = {}
    for row in rows:
        if row["strategy"] in _STRUCTURES:
            key = (row["strategy"], f"{row['open']}|{row['expiry']}")
        else:
            key = (row["strategy"], row["trade_symbol"])
        groups.setdefault(key, 0.0)
        groups[key] += row["pnl"]
    return groups


def _new_units(rows):
    """Pair by strike order inside one open date and expiry. Singles stay singles."""
    buckets = {}
    for row in rows:
        if row["strategy"] in ("Straddle", "Strangle"):
            role = row.get("option_type") or ""
        elif row["strategy"] == "Iron Condor":
            role = (row.get("option_type") or "") + (row.get("direction") or "")
        else:
            role = row.get("direction") or ""
        part = (
            row["strategy"], row["open"], row["expiry"], role,
        )
        buckets.setdefault(part, []).append(row)
    keyed = []
    for part, members in buckets.items():
        members = sorted(members, key=lambda r: (r.get("strike") or 0, r["trade_symbol"]))
        for index, row in enumerate(members, start=1):
            if row["strategy"] in _STRUCTURES:
                key = (row["strategy"], f"{row['open']}|{row['expiry']}|{index}")
            else:
                key = (row["strategy"], row["trade_symbol"])
            keyed.append((key, row["pnl"]))
    groups = {}
    for key, pnl in keyed:
        groups[key] = groups.get(key, 0.0) + pnl
    return groups


def _wins(groups):
    vals = [round(v, 2) for v in groups.values()]
    return (
        sum(1 for v in vals if v > 0),
        sum(1 for v in vals if v < 0),
        round(sum(vals), 2),
    )


def test_before_and_after_keeps_pnl_and_names_the_win_rate_changes():
    # 0DTE scalps. Old label collapsed the day into one Strangle.
    # New label is one Long Call / Long Put each. Total is +140 either way.
    scalps = [
        {"strategy": "Long Call", "open": "2026-03-02", "expiry": "2026-03-02",
         "trade_symbol": "SPXW-C1", "pnl": 200, "direction": "Bought",
         "option_type": "C", "strike": 6000},
        {"strategy": "Long Call", "open": "2026-03-02", "expiry": "2026-03-02",
         "trade_symbol": "SPXW-C2", "pnl": -80, "direction": "Bought",
         "option_type": "C", "strike": 6010},
        {"strategy": "Long Call", "open": "2026-03-02", "expiry": "2026-03-02",
         "trade_symbol": "SPXW-C3", "pnl": 50, "direction": "Bought",
         "option_type": "C", "strike": 6020},
        {"strategy": "Long Put", "open": "2026-03-02", "expiry": "2026-03-02",
         "trade_symbol": "SPXW-P1", "pnl": -30, "direction": "Bought",
         "option_type": "P", "strike": 5900},
    ]
    old_scalps = [dict(row, strategy="Strangle") for row in scalps]
    assert _wins(_old_units(old_scalps)) == (1, 0, 140)
    assert _wins(_new_units(scalps)) == (2, 2, 140)

    # A real strangle opened two weeks before expiry stays one result.
    strangle = [
        {"strategy": "Strangle", "open": "2026-03-02", "expiry": "2026-03-20",
         "trade_symbol": "IWM-C", "pnl": 400, "direction": "Sold",
         "option_type": "C", "strike": 220},
        {"strategy": "Strangle", "open": "2026-03-02", "expiry": "2026-03-20",
         "trade_symbol": "IWM-P", "pnl": -50, "direction": "Sold",
         "option_type": "P", "strike": 200},
    ]
    assert _wins(_old_units(strangle)) == _wins(_new_units(strangle)) == (1, 0, 350)

    # One credit spread held for days: still one result.
    one_spread = [
        {"strategy": "Call Spread", "open": "2026-04-01", "expiry": "2026-04-17",
         "trade_symbol": "AAPL-S", "pnl": 180, "direction": "Sold",
         "option_type": "C", "strike": 200},
        {"strategy": "Call Spread", "open": "2026-04-01", "expiry": "2026-04-17",
         "trade_symbol": "AAPL-L", "pnl": -40, "direction": "Bought",
         "option_type": "C", "strike": 205},
    ]
    assert _wins(_old_units(one_spread)) == _wins(_new_units(one_spread)) == (1, 0, 140)

    # Two call spreads the same day were one win. They are two trades.
    two_spreads = one_spread + [
        {"strategy": "Call Spread", "open": "2026-04-01", "expiry": "2026-04-17",
         "trade_symbol": "AAPL-S2", "pnl": -90, "direction": "Sold",
         "option_type": "C", "strike": 210},
        {"strategy": "Call Spread", "open": "2026-04-01", "expiry": "2026-04-17",
         "trade_symbol": "AAPL-L2", "pnl": -20, "direction": "Bought",
         "option_type": "C", "strike": 215},
    ]
    assert _wins(_old_units(two_spreads)) == (1, 0, 30)
    assert _wins(_new_units(two_spreads)) == (1, 1, 30)

    # Covered call, wheel put, and two stock sessions are not re-bucketed.
    other = [
        {"strategy": "Covered Call", "open": "2026-01-06", "expiry": "2026-01-17",
         "trade_symbol": "BE-C", "pnl": 220, "direction": "Sold",
         "option_type": "C", "strike": 30},
        {"strategy": "Cash-Secured Put", "open": "2026-02-02", "expiry": "2026-02-20",
         "trade_symbol": "BE-P", "pnl": 80, "direction": "Sold",
         "option_type": "P", "strike": 25},
        {"strategy": "Buy and Hold", "open": "2025-06-01", "expiry": "",
         "trade_symbol": "JEPI_session_1", "pnl": 500, "direction": "",
         "option_type": "", "strike": 0},
        {"strategy": "Buy and Hold", "open": "2026-01-15", "expiry": "",
         "trade_symbol": "JEPI_session_2", "pnl": -40, "direction": "",
         "option_type": "", "strike": 0},
    ]
    assert _wins(_old_units(other)) == _wins(_new_units(other)) == (3, 1, 760)


def test_credit_spread_kept_uses_the_net_credit():
    short = {
        "type": "option",
        "strategy": "Call Spread",
        "direction": "Sold",
        "trade_symbol": "SPXW  260417C06000000",
        "quantity": 1,
        "pnl": 380,
        "premium_received": 500,
        "premium_paid": 0,
        "open_date": "2026-04-01",
        "close_date": "2026-04-17",
        "close_type": "Expired",
        "raw_trades": [],
    }
    long = {
        **short,
        "direction": "Bought",
        "trade_symbol": "SPXW  260417C06005000",
        "pnl": 0,
        "premium_received": 0,
        "premium_paid": 120,
        "close_type": "Expired",
    }
    # Worthless expiry: the short kept 500 and the long paid 120.
    # Net credit is 380, and that whole credit was kept.
    short["pnl"] = 500
    long["pnl"] = -120
    grouped = group_vertical_spreads([short, long])
    assert len(grouped) == 1
    assert grouped[0]["net_credit"] == 380
    assert grouped[0]["return_pct"] == 100.0
    assert grouped[0]["direction"] == "Sold"


def test_same_day_reentry_pairs_in_a_stable_order_and_is_marked_estimated():
    symbol = "SPXW  260302C06000000"
    fills_a = [
        {"action": "option_buy_to_open", "trade_date": "2026-03-02",
         "quantity": 1, "price": 2.0, "amount": -200, "description": "open-a"},
        {"action": "option_sell_to_close", "trade_date": "2026-03-02",
         "quantity": 1, "price": 4.0, "amount": 400, "description": "close-a"},
        {"action": "option_buy_to_open", "trade_date": "2026-03-02",
         "quantity": 1, "price": 3.0, "amount": -300, "description": "open-b"},
        {"action": "option_sell_to_close", "trade_date": "2026-03-02",
         "quantity": 1, "price": 2.5, "amount": 250, "description": "close-b"},
    ]
    parent = {
        "type": "option",
        "direction": "Bought",
        "trade_symbol": symbol,
        "quantity": 2,
        "pnl": 150,
        "premium_paid": 500,
        "premium_received": 0,
        "open_date": "2026-03-02",
        "close_date": "2026-03-02",
        "close_type": "Closed",
    }
    first = split_option_lots({**parent, "raw_trades": list(fills_a)})
    second = split_option_lots({**parent, "raw_trades": list(reversed(fills_a))})
    # No clock on the fills, so each open pairs with the closest close
    # price. Reversing the warehouse order does not change the pairs.
    # 2.00 with 2.50 is +50; 3.00 with 4.00 is +100. The sum stays +150.
    assert [round(row["pnl"], 2) for row in first] == [50.0, 100.0]
    assert [round(row["pnl"], 2) for row in second] == [50.0, 100.0]
    assert all(row.get("pairing_estimated") for row in first)
    assert round(sum(row["pnl"] for row in first), 2) == 150


def test_headline_win_rate_matches_the_leg_rows():
    rows = [
        {"is_winner": True, "pnl": 10},
        {"is_winner": False, "pnl": -4},
        {"is_winner": True, "pnl": 3},
        {"is_winner": None, "pnl": 0},
    ]
    kpis = {"total_return": 9}
    _sync_headline_with_legs(kpis, rows)
    assert kpis["num_winners"] == 2
    assert kpis["num_losers"] == 1
    assert kpis["win_rate"] == pytest.approx(2 / 3)
    empty = {}
    _sync_headline_with_legs(empty, rows)
    assert empty == {}


def test_expirations_are_not_trades():
    frame = pd.DataFrame([
        {"action": "option_buy_to_open"},
        {"action": "option_sell_to_close"},
        {"action": "option_expired"},
        {"action": "dividend"},
    ])
    assert _count_placed_fills(frame) == 2


def test_directional_tile_counts_a_close_listed_before_its_open():
    # The warehouse can return the sell above the buy. It is still one win.
    rows = [
        {"trade_date": "2026-03-02", "action": "option_sell_to_close",
         "instrument_type": "Call", "trade_symbol": "SPXW  260302C06000000",
         "quantity": 1, "price": 4, "amount": 400, "tenant_id": "t", "account": "A"},
        {"trade_date": "2026-03-02", "action": "option_buy_to_open",
         "instrument_type": "Call", "trade_symbol": "SPXW  260302C06000000",
         "quantity": 1, "price": 2, "amount": -200, "tenant_id": "t", "account": "A"},
    ]
    _items, _markers, stats = build_position_story(pd.DataFrame(rows), None, None)
    assert stats["long_opens"] == 1
    assert stats["long_wins"] == 1
    assert stats["long_win_total"] == pytest.approx(200)


def test_named_spread_hedge_is_not_a_directional_trade():
    from app.position_story import _AccountState, _apply_option_open_state, _new_stats

    stats = _new_stats()
    state = _AccountState()
    _apply_option_open_state({
        "action": "option_buy_to_open",
        "quantity": 1,
        "amount": -100,
        "trade_symbol": "SPXW  260302C06015000",
        "occ": {"option_type": "call"},
    }, state, stats)
    assert stats["long_opens"] == 0
    assert stats["long_risk"] == 0


def test_models_keep_the_0dte_guards():
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    classify = (root / "dbt/models/intermediate/int_strategy_classification.sql").read_text()
    quality = (root / "dbt/models/intermediate/int_option_exit_quality.sql").read_text()
    contracts = (root / "dbt/models/intermediate/int_option_contracts.sql").read_text()
    summary = (root / "dbt/models/marts/positions_summary.sql").read_text()
    assert "a.open_date = a.option_expiry" in classify
    assert "direction = 'Bought'" in classify
    assert "16:15:00" in quality
    assert "close_date = g.option_expiry" in quality
    assert "option_expired" in contracts
    assert "side_rn" in summary
