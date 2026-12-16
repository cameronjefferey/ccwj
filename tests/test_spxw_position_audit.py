"""Position-page audit: 0DTE scalps vs the other books.

Numbers are made up. Totals stay put; win rate and labels move only
where a same-day structure was collapsed or a 0DTE buy was called a strangle.
"""

from datetime import date

import pytest
from werkzeug.exceptions import NotFound

from app.held_chart import expand_held_round_trips, stamp_held_column
from app.outcome_units import group_vertical_spreads, split_option_lots
from app.position_detail import (
    _count_placed_fills,
    _resolve_win_loss,
    _split_trade_outcomes_for_held,
)
from app.position_story import build_position_story
from app.symbol_sql import canonical_symbol

import pandas as pd


def test_symbol_rejects_a_breakout_and_canonicalizes_case():
    assert canonical_symbol("spxw") == "SPXW"
    assert canonical_symbol("BRK.B") == "BRK.B"
    assert canonical_symbol("BRK+") == "BRK+"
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


_VERTICALS = {
    "Call Spread", "Put Spread",
    "Diagonal Call Spread", "Diagonal Put Spread",
}


def _mutual_vertical_keys(members):
    """Shorts pair with a mutually nearest long, or the day is one result."""
    shorts = [r for r in members if r.get("direction") == "Sold"]
    longs = [r for r in members if r.get("direction") == "Bought"]
    day = f"{members[0]['open']}|{members[0]['expiry']}|day"
    if not shorts or not longs or len(shorts) != len(longs):
        return {id(r): day for r in members}

    def nearest(left, rights):
        return min(
            rights,
            key=lambda r: (abs((left.get("strike") or 0) - (r.get("strike") or 0)), r["trade_symbol"]),
        )

    pairs = []
    for short in shorts:
        long = nearest(short, longs)
        if nearest(long, shorts) is short:
            pairs.append((short, long))
    if len(pairs) != len(shorts):
        return {id(r): day for r in members}
    keys = {}
    for short, long in pairs:
        keys[id(short)] = short["trade_symbol"]
        keys[id(long)] = short["trade_symbol"]
    return keys


def _new_units(rows):
    """Nearest-strike verticals when the match is mutual. Uneven days are one result."""
    by_day = {}
    singles = []
    for row in rows:
        if row["strategy"] in _VERTICALS:
            part = (row["strategy"], row["open"], row["expiry"])
            by_day.setdefault(part, []).append(row)
        else:
            singles.append(row)
    groups = {}
    for (strategy, _open, _expiry), members in by_day.items():
        keys = _mutual_vertical_keys(members)
        for row in members:
            key = (strategy, keys[id(row)])
            groups[key] = groups.get(key, 0.0) + row["pnl"]
    for row in singles:
        if row["strategy"] in ("Straddle", "Strangle", "Iron Condor"):
            key = (row["strategy"], f"{row['open']}|{row['expiry']}|day")
        else:
            key = (row["strategy"], row["trade_symbol"])
        groups[key] = groups.get(key, 0.0) + row["pnl"]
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

    # Two call spreads the same day, each short nearest its own long.
    # They were one win. They are two trades. Total stays +30.
    two_spreads = one_spread + [
        {"strategy": "Call Spread", "open": "2026-04-01", "expiry": "2026-04-17",
         "trade_symbol": "AAPL-S2", "pnl": -90, "direction": "Sold",
         "option_type": "C", "strike": 220},
        {"strategy": "Call Spread", "open": "2026-04-01", "expiry": "2026-04-17",
         "trade_symbol": "AAPL-L2", "pnl": -20, "direction": "Bought",
         "option_type": "C", "strike": 225},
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
    # Net credit of $10 on $500 gross is 2% of the premium. That is
    # too small to be the basis, so the percent uses the gross.
    dust_short = {**short, "pnl": 500, "premium_received": 500}
    dust_long = {**long, "pnl": -490, "premium_paid": 490}
    dust = group_vertical_spreads([dust_short, dust_long])
    assert dust[0]["net_credit"] == 10
    assert dust[0]["return_pct"] == 2.0
    assert dust[0]["direction"] == "Sold"
    # A net debit that is tiny next to the gross stays a debit.
    # The percent uses the gross; the label does not flip to Sold.
    debit_short = {**short, "pnl": 500, "premium_received": 500}
    debit_long = {**long, "pnl": -540, "premium_paid": 540}
    debit = group_vertical_spreads([debit_short, debit_long])
    assert debit[0]["net_credit"] == -40
    assert debit[0]["direction"] == "Bought"
    assert debit[0]["return_pct"] == -8.0


def test_display_spreads_require_mutually_nearest_legs():
    """The UI must not greedily consume a long preferred by another short."""
    base = {
        "type": "option",
        "strategy": "Call Spread",
        "quantity": 10,
        "open_date": "2026-11-25",
        "close_date": "2026-11-25",
        "close_type": "Closed",
        "premium_paid": 0,
        "premium_received": 0,
        "raw_trades": [],
        "tenant_id": "t",
        "account": "A",
    }
    rows = [
        {**base, "direction": "Sold",
         "trade_symbol": "SPXW  261125C07740000", "pnl": 100,
         "premium_received": 500},
        {**base, "direction": "Bought",
         "trade_symbol": "SPXW  261125C07745000", "pnl": -10,
         "premium_paid": 100},
        {**base, "direction": "Sold",
         "trade_symbol": "SPXW  261125C07748000", "pnl": 200,
         "premium_received": 500},
        {**base, "direction": "Bought",
         "trade_symbol": "SPXW  261125C07755000", "pnl": -20,
         "premium_paid": 100},
    ]

    grouped = group_vertical_spreads(list(reversed(rows)))
    verticals = [row for row in grouped if row.get("vertical")]
    assert len(verticals) == 1
    assert {
        leg["trade_symbol"] for leg in verticals[0]["legs"]
    } == {
        "SPXW  261125C07745000",
        "SPXW  261125C07748000",
    }
    assert sum(not row.get("vertical") for row in grouped) == 2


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


def test_position_flow_splits_round_trips_before_stamping_if_held():
    symbol = "SPXW  260302C06000000"
    fills = [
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
        "tenant_id": "t",
        "direction": "Bought",
        "trade_symbol": symbol,
        "quantity": 2,
        "pnl": 150,
        "premium_paid": 500,
        "premium_received": 0,
        "open_date": "2026-03-02",
        "close_date": "2026-03-02",
        "close_type": "Closed",
        "raw_trades": fills,
    }
    chart = {
        "tenant_id": "t",
        "trade_symbol": symbol,
        "open_date": "2026-03-02",
        "contracts": 2,
        "direction": "Bought",
        "expiry_price": 2.0,
        "pnl_if_held": -100.0,
        "difference": 250.0,
        "dom_id": "held-parent",
    }

    outcomes = _split_trade_outcomes_for_held([parent])
    assert len(outcomes) == 2
    stamp_held_column([chart], outcomes)
    cards = expand_held_round_trips([chart], outcomes)

    assert [row["pnl_if_held"] for row in outcomes] == [0.0, -100.0]
    assert [row["pnl_if_held"] for row in cards] == [0.0, -100.0]
    assert len({row["held_id"] for row in outcomes}) == 2


def test_uneven_spread_day_stays_one_result():
    # One short and two longs. Ranking 7045 with 7010 invented a huge
    # loss and an offsetting win. The day is the sum, about -5,000.
    rows = [
        {"strategy": "Call Spread", "open": "2026-06-01", "expiry": "2026-06-01",
         "trade_symbol": "SPXW-S", "pnl": -94900, "direction": "Sold",
         "option_type": "C", "strike": 7045},
        {"strategy": "Call Spread", "open": "2026-06-01", "expiry": "2026-06-01",
         "trade_symbol": "SPXW-L-FAR", "pnl": 80000, "direction": "Bought",
         "option_type": "C", "strike": 7010},
        {"strategy": "Call Spread", "open": "2026-06-01", "expiry": "2026-06-01",
         "trade_symbol": "SPXW-L-NEAR", "pnl": 9900, "direction": "Bought",
         "option_type": "C", "strike": 7050},
    ]
    assert _wins(_new_units(rows)) == (0, 1, -5000)
    # Equal counts, but both shorts are nearest the same long.
    tied = [
        {"strategy": "Call Spread", "open": "2026-06-02", "expiry": "2026-06-02",
         "trade_symbol": "S1", "pnl": -4000, "direction": "Sold", "strike": 100},
        {"strategy": "Call Spread", "open": "2026-06-02", "expiry": "2026-06-02",
         "trade_symbol": "S2", "pnl": -1000, "direction": "Sold", "strike": 105},
        {"strategy": "Call Spread", "open": "2026-06-02", "expiry": "2026-06-02",
         "trade_symbol": "L-NEAR", "pnl": 3000, "direction": "Bought", "strike": 106},
        {"strategy": "Call Spread", "open": "2026-06-02", "expiry": "2026-06-02",
         "trade_symbol": "L-FAR", "pnl": 500, "direction": "Bought", "strike": 200},
    ]
    assert _wins(_new_units(tied)) == (0, 1, -1500)


def test_headline_win_rate_is_the_positions_list():
    import app.position_detail as page

    assert not hasattr(page, "_sync_headline_with_legs")
    winners, losers = _resolve_win_loss(
        79, 21,
        leg_filtered=False,
        summary_empty=False,
        closed_legs_df=None,
        closed_equity_df=None,
    )
    assert (winners, losers) == (79, 21)
    assert winners / (winners + losers) == pytest.approx(0.79)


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
    assert "close_is_final" in quality
    assert "current_time" not in quality
    assert "close_date = g.option_expiry" in quality
    assert "option_expired" in contracts
    assert "n_mutual" in summary
    assert "side_rn" not in summary
    assert "a.open_date = a.option_expiry" in classify
    assert "rn_short = 1 and rn_long = 1" in classify
    assert "order by dist, wing_penalty, qty_gap, long_symbol" in classify
    assert "order by dist, wing_penalty, long_symbol" in summary


def test_same_day_extra_longs_are_not_the_spread():
    """One short and five longs. Only the nearest same-size long is the spread."""
    day = "2026-11-25"
    rows = [
        {"trade_symbol": "SHORT", "direction": "Sold", "strike": 7045, "qty": 1,
         "open": day, "expiry": day, "option_type": "C"},
        {"trade_symbol": "WING", "direction": "Bought", "strike": 7050, "qty": 1,
         "open": day, "expiry": day, "option_type": "C"},
        {"trade_symbol": "FAR1", "direction": "Bought", "strike": 7010, "qty": 1,
         "open": day, "expiry": day, "option_type": "C"},
        {"trade_symbol": "FAR2", "direction": "Bought", "strike": 7100, "qty": 1,
         "open": day, "expiry": day, "option_type": "C"},
        {"trade_symbol": "FAR3", "direction": "Bought", "strike": 7200, "qty": 1,
         "open": day, "expiry": day, "option_type": "C"},
        {"trade_symbol": "FAR4", "direction": "Bought", "strike": 7300, "qty": 1,
         "open": day, "expiry": day, "option_type": "C"},
    ]
    matched = _same_day_spread_symbols(rows)
    assert matched == {"SHORT", "WING"}
    # A long opened before expiry still pairs with the short. Multi-day
    # detection is unchanged by this helper: it only looks at 0DTE rows.
    later = {
        "trade_symbol": "LEAP", "direction": "Bought", "strike": 8000, "qty": 1,
        "open": "2026-11-01", "expiry": "2026-12-18", "option_type": "C",
    }
    assert later["trade_symbol"] not in _same_day_spread_symbols(rows + [later])


def _wing_penalty(short, long):
    """0 when the long is the credit wing of this short."""
    if str(short.get("option_type") or "C").upper().startswith("P"):
        return 0 if long["strike"] < short["strike"] else 1
    return 0 if long["strike"] > short["strike"] else 1


def _best_long(short, longs):
    return min(
        longs,
        key=lambda long: (
            abs(short["strike"] - long["strike"]),
            _wing_penalty(short, long),
            0 if abs(short["qty"] - long["qty"]) < 0.01 else 1,
            long["trade_symbol"],
        ),
    )


def _best_short(long, shorts):
    return min(
        shorts,
        key=lambda short: (
            abs(short["strike"] - long["strike"]),
            _wing_penalty(short, long),
            0 if abs(short["qty"] - long["qty"]) < 0.01 else 1,
            short["trade_symbol"],
        ),
    )


def _same_day_spread_symbols(rows):
    """Mirror of same_day_spread_legs.

    Distance, then the credit wing, then quantity. Every short that has
    a same-day long stays. Only the matched long stays; surplus longs do not.
    """
    shorts = [r for r in rows if r["direction"] == "Sold" and r["open"] == r["expiry"]]
    longs = [r for r in rows if r["direction"] == "Bought" and r["open"] == r["expiry"]]
    matched = set()
    for short in shorts:
        same = [long for long in longs if long["option_type"] == short["option_type"]]
        if not same:
            continue
        matched.add(short["trade_symbol"])
        long = _best_long(short, same)
        same_shorts = [s for s in shorts if s["option_type"] == long["option_type"]]
        if _best_short(long, same_shorts) is short:
            matched.add(long["trade_symbol"])
    return matched


def test_adjacent_same_day_spreads_keep_both_shorts():
    """Tied distances must not leave the upper short as a Naked Call.

    Symbol order would pair 7750 with A7745. The credit wing pairs it
    with Z7755. Both shorts stay spreads.
    """
    day = "2026-11-25"
    rows = [
        {"trade_symbol": "S7740", "direction": "Sold", "strike": 7740, "qty": 10,
         "open": day, "expiry": day, "option_type": "C"},
        {"trade_symbol": "A7745", "direction": "Bought", "strike": 7745, "qty": 10,
         "open": day, "expiry": day, "option_type": "C"},
        {"trade_symbol": "S7750", "direction": "Sold", "strike": 7750, "qty": 10,
         "open": day, "expiry": day, "option_type": "C"},
        {"trade_symbol": "Z7755", "direction": "Bought", "strike": 7755, "qty": 10,
         "open": day, "expiry": day, "option_type": "C"},
    ]
    assert _same_day_spread_symbols(rows) == {"S7740", "A7745", "S7750", "Z7755"}


def test_one_long_covers_two_shorts_and_a_middle_strike_is_not_a_wing():
    day = "2026-11-25"
    covered = [
        {"trade_symbol": "S15A", "direction": "Sold", "strike": 7740, "qty": 15,
         "open": day, "expiry": day, "option_type": "C"},
        {"trade_symbol": "S15B", "direction": "Sold", "strike": 7750, "qty": 15,
         "open": day, "expiry": day, "option_type": "C"},
        {"trade_symbol": "L30", "direction": "Bought", "strike": 7760, "qty": 30,
         "open": day, "expiry": day, "option_type": "C"},
    ]
    assert _same_day_spread_symbols(covered) == {"S15A", "S15B", "L30"}
    between = [
        {"trade_symbol": "S7740", "direction": "Sold", "strike": 7740, "qty": 10,
         "open": day, "expiry": day, "option_type": "C"},
        {"trade_symbol": "W7745", "direction": "Bought", "strike": 7745, "qty": 10,
         "open": day, "expiry": day, "option_type": "C"},
        {"trade_symbol": "MID", "direction": "Bought", "strike": 7750, "qty": 10,
         "open": day, "expiry": day, "option_type": "C"},
        {"trade_symbol": "S7760", "direction": "Sold", "strike": 7760, "qty": 10,
         "open": day, "expiry": day, "option_type": "C"},
        {"trade_symbol": "W7765", "direction": "Bought", "strike": 7765, "qty": 10,
         "open": day, "expiry": day, "option_type": "C"},
    ]
    assert _same_day_spread_symbols(between) == {"S7740", "W7745", "S7760", "W7765"}
    assert "MID" not in _same_day_spread_symbols(between)


def test_sum_stats_mixes_symbols_with_and_without_income_net():
    from app.trader_story import _sum_stats

    book = {
        "JEPI": {"stats": {"premium_collected": 10.0, "rolls": 1, "accounts": ["A"]}},
        "SPXW": {"stats": {
            "premium_collected": 4.0, "rolls": 0,
            "income_net": -50.0, "closed_shorts": 1, "accounts": ["B"],
        }},
    }
    totals = _sum_stats(book)
    assert totals["premium_collected"] == 14
    assert totals["rolls"] == 1
    assert totals["income_net"] == -50
    assert totals["accounts"] == ["A", "B"]
    # The other order: the first symbol has the key, the second does not.
    flipped = {
        "SPXW": book["SPXW"],
        "JEPI": book["JEPI"],
    }
    again = _sum_stats(flipped)
    assert again["income_net"] == -50
    assert again["premium_collected"] == 14


def test_close_is_final_follows_the_price_row():
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from current_position_stock_price import close_is_final

    ny = ZoneInfo("America/New_York")
    morning = datetime(2026, 6, 1, 10, 0, tzinfo=ny)
    settled = datetime(2026, 6, 1, 16, 15, tzinfo=ny)
    assert close_is_final(date(2026, 5, 29), morning) is True
    assert close_is_final(date(2026, 6, 1), morning) is False
    assert close_is_final(date(2026, 6, 1), settled) is True


def test_round_trip_if_held_uses_its_own_quantity():
    from app.held_chart import stamp_held_column

    chart = {
        "tenant_id": "t",
        "trade_symbol": "SPXW  260302C06000000",
        "open_date": "2026-03-02",
        "contracts": 9,
        "direction": "Bought",
        "expiry_price": 2.0,
        "pnl_if_held": 900.0,
        "difference": -900.0,
        "dom_id": "h1",
    }
    trip = {
        "type": "option",
        "tenant_id": "t",
        "trade_symbol": "SPXW  260302C06000000",
        "open_date": "2026-03-02",
        "direction": "Bought",
        "quantity": 1,
        "premium_paid": 100,
        "pnl": 50,
    }
    stamp_held_column([chart], [trip])
    # $2 intrinsic × 100 × 1 contract, minus $100 paid.
    assert trip["pnl_if_held"] == 100
    other = dict(trip, pnl=80, premium_paid=120)
    from app.held_chart import expand_held_round_trips
    stamp_held_column([chart], [trip, other])
    cards = expand_held_round_trips([chart], [trip, other])
    assert [c["contracts"] for c in cards] == [1, 1]
    assert cards[0]["pnl_if_held"] == 100
    assert cards[1]["pnl_if_held"] == 80


def test_phone_chart_ticks_and_more_target():
    from pathlib import Path

    html = (Path(__file__).resolve().parents[1] / "app/templates/position_detail.html").read_text()
    assert "min-width: 44px" in html
    assert "raw.slice(5, 10)" in html
    assert "budget = narrow ? 3 : 8" in html
    assert "closed leg" in html
    assert "won (" in html
    assert "?&show=all" not in html
    assert "show_all_href" in html
    assert "height: 40px" in html
    assert ".pd-sector-chip" in html
    assert "pd-show-earlier" in html
    root = Path(__file__).resolve().parents[1]
    base = (root / "app/templates/base.html").read_text()
    strip = (root / "app/templates/_symbol_tabstrip.html").read_text()
    assert "min-height: 40px" in base
    assert "height: 40px" in base
    assert "min-height: 40px" in strip


def test_tight_strike_bins_are_index_only_and_the_0dte_row_stays():
    from pathlib import Path

    sql = (
        Path(__file__).resolve().parents[1]
        / "dbt/models/marts/mart_option_win_matrix.sql"
    ).read_text()
    assert "when dte_at_open = 0 then '0DTE'" in sql
    assert "dte_at_open = 0\n              or underlying_symbol" not in sql
    assert "dte_at_open = 0 or" not in sql
    # Equities, including a same-day trade, stay on the wide header.
    wide = sql.split("else '>+1%'")[-1]
    assert "ATM ±2%" in wide
