"""P&L if an option had been held to expiration, and the price path around it.

The dollar identity is the one ``int_option_exit_quality`` already
publishes: realized minus ``early_close_vs_expiry_delta``. These tests
pin that for long and short, calls and puts, and the chart series that
hangs off it (fill prices at the open and close, intrinsic after).
"""

import json
from datetime import date

import pandas as pd
import pytest

from app.held_chart import (
    OPTION_MARKS_QUERY,
    UNDERLYING_CLOSES_QUERY,
    build_held_charts,
    fetch_held_series,
    held_page_summary,
    intrinsic_per_share,
    option_mark_per_share,
    outcome_pill,
    peek_held_summary,
    pnl_if_held,
    stamp_held_column,
)


def _row(**kw):
    base = {
        "tenant_id": "snaptrade:abc",
        "account": "Schwab Account",
        "trade_symbol": "ONON  250912C00041000",
        "option_type": "C",
        "option_strike": 41.0,
        "option_expiry": date(2025, 9, 12),
        "direction": "Bought",
        "open_date": date(2025, 8, 12),
        "close_date": date(2025, 8, 13),
        "close_type": "Closed",
        "contracts": 25,
        "realized_pnl": -3333.0,
        "cost_to_close": 0.0,
        "proceeds_from_close": 3825.0,
        "intrinsic_at_expiry": 7.6364,
        "early_close_vs_expiry_delta": -15266.0,
        "gradeable_early_close": True,
        "underlying_close_at_expiry": 48.6364,
    }
    base.update(kw)
    return base


def _prices(pairs):
    return pd.DataFrame(
        [{"date": d, "close_price": px} for d, px in pairs]
    )


def _kinds(chart):
    return [p["kind"] for p in chart["points"]]


def test_pnl_if_held_is_realized_minus_expiry_delta():
    # Long 25-lot: bought about $2.86, sold $1.53, expiry intrinsic
    # $7.6364. Warehouse delta is closing cash minus settlement.
    assert pnl_if_held(-3333.0, -15266.0) == 11933.0
    assert pnl_if_held(120.0, -180.0) == 300.0
    assert pnl_if_held(-500.0, 1200.0) == -1700.0
    assert pnl_if_held(None, -10.0) is None
    assert pnl_if_held(10.0, None) is None


def test_held_chart_audits_legacy_share_quantity_before_displaying_dollars():
    """If-held must use the same multiplier audit as execution review."""
    row = _row(
        option_strike=1000.0,
        contracts=100.0,
        realized_pnl=55.0,
        cost_to_close=0.0,
        proceeds_from_close=3267.0,
        close_price=32.67,
        underlying_close_at_expiry=1074.89,
        intrinsic_at_expiry=74.89,
        early_close_vs_expiry_delta=-745633.0,
    )
    chart = build_held_charts(
        pd.DataFrame([row]),
        _prices([
            (row["open_date"], 1050.0),
            (row["close_date"], 1060.0),
            (row["option_expiry"], 1074.89),
        ]),
    )[0]

    assert chart["contracts"] == 1
    assert chart["difference"] == -4222.0
    assert chart["pnl_if_held"] == 4277.0
    assert chart["close_price"] == 32.67


def test_rklb_seven_call_difference_is_close_cash_versus_settlement():
    """One RKLB $7 call, expiry intrinsic $17, warehouse delta −$61,637.

    The panel does not recompute that dollar. For a short, settlement
    cash is −intrinsic × 100 × contracts, and the delta is closing cash
    minus that settlement. Those inputs imply a $633.37/share buyback
    against a $17 finish: paying $63,337 to close, versus $1,700 to
    settle, is exactly $61,637. The chart divides that cash by
    contracts × 100, so the marker is $633.37, not a second multiplier.
    """
    intrinsic = 17.0
    contracts = 1
    delta = -61637.0
    settlement = -intrinsic * 100 * contracts
    closing = delta + settlement
    assert settlement == -1700.0
    assert closing == -63337.0
    realized = 200.0 + closing
    charts = build_held_charts(pd.DataFrame([_row(
        trade_symbol="RKLB  250912C00007000",
        option_strike=7.0,
        option_expiry=date(2025, 9, 12),
        direction="Sold",
        contracts=contracts,
        realized_pnl=realized,
        cost_to_close=closing,
        proceeds_from_close=0.0,
        intrinsic_at_expiry=intrinsic,
        early_close_vs_expiry_delta=delta,
        underlying_close_at_expiry=24.0,
    )]), _prices([
        (date(2025, 8, 12), 20.0),
        (date(2025, 8, 13), 22.0),
        (date(2025, 9, 12), 24.0),
    ]))
    assert len(charts) == 1
    c = charts[0]
    assert c["label"] == "$7 call"
    assert c["contracts"] == 1
    assert c["expiry_price"] == pytest.approx(17.0)
    assert c["close_price"] == pytest.approx(633.37)
    assert c["difference"] == -61637.0
    assert c["pnl_if_held"] == pytest.approx(realized - delta)
    assert c["difference_display"] == "$61,637 more if held"
    assert outcome_pill(c["difference"]) == c["difference_display"]


def test_intrinsic_calls_and_puts():
    assert intrinsic_per_share("C", 41, 48.5) == pytest.approx(7.5)
    assert intrinsic_per_share("Call", 41, 40) == 0
    assert intrinsic_per_share("P", 50, 40) == pytest.approx(10)
    assert intrinsic_per_share("Put", 50, 55) == 0
    assert intrinsic_per_share("C", 41, None) is None
    assert intrinsic_per_share("", 41, 50) is None


def test_long_call_chart_matches_hindsight_dollars_and_fills():
    charts = build_held_charts(pd.DataFrame([_row()]), _prices([
        (date(2025, 8, 12), 40.0),
        (date(2025, 8, 13), 39.0),
        (date(2025, 8, 14), 42.0),
        (date(2025, 9, 12), 48.6364),
    ]))
    assert len(charts) == 1
    c = charts[0]
    assert c["label"] == "$41 call"
    assert c["direction_label"] == "Bought to open"
    assert c["realized_pnl"] == -3333.0
    assert c["pnl_if_held"] == 11933.0
    assert c["difference"] == -15266.0
    # Fill prices: |opening cash| / (25 × 100), |closing cash| / (25 × 100).
    # opening = -3333 - 3825 = -7158.
    assert c["open_price"] == pytest.approx(7158 / 2500)
    assert c["close_price"] == pytest.approx(1.53)
    assert c["expiry_price"] == pytest.approx(7.6364)
    assert c["points"][0]["kind"] == "open"
    assert c["points"][0]["source"] == "fill"
    assert c["points"][0]["price"] == pytest.approx(c["open_price"])
    close = next(p for p in c["points"] if p["kind"] == "close")
    assert close["price"] == pytest.approx(1.53)
    assert close["source"] == "fill"
    after = [p for p in c["points"] if p["kind"] in ("if_held", "expiry")]
    assert after
    assert all(p["source"] == "intrinsic" for p in after)
    # Aug 14 spot 42, strike 41 → $1 intrinsic, not the close fill.
    aug14 = next(p for p in c["points"] if p["date"] == "2025-08-14")
    assert aug14["kind"] == "if_held"
    assert aug14["price"] == pytest.approx(1.0)
    expiry = c["points"][-1]
    assert expiry["kind"] == "expiry"
    assert expiry["price"] == pytest.approx(7.6364)
    # Contract dollars = price × 100 × quantity.
    assert close["total"] == pytest.approx(1.53 * 100 * 25)
    assert "Fees aren't included." in c["path_note"]
    assert "estimate" in c["path_note"].lower()
    assert c["if_held_estimated"] is True
    json.dumps(c)


def test_short_call_bought_back_then_worthless():
    # Sold 1 call at $3, bought back at $1.80, expired worthless.
    # realized 120, delta -180, if held keeps the full $300 credit.
    row = _row(
        direction="Sold",
        option_type="C",
        option_strike=100,
        contracts=1,
        trade_symbol="XYZ   250815C00100000",
        open_date=date(2025, 8, 11),
        close_date=date(2025, 8, 12),
        option_expiry=date(2025, 8, 15),
        realized_pnl=120.0,
        cost_to_close=-180.0,
        proceeds_from_close=0.0,
        intrinsic_at_expiry=0.0,
        early_close_vs_expiry_delta=-180.0,
    )
    charts = build_held_charts(pd.DataFrame([row]), _prices([
        (date(2025, 8, 11), 90.0),
        (date(2025, 8, 12), 91.0),
        (date(2025, 8, 13), 92.0),
        (date(2025, 8, 14), 93.0),
        (date(2025, 8, 15), 94.0),
    ]))
    c = charts[0]
    assert c["direction_label"] == "Sold to open"
    assert c["open_price"] == pytest.approx(3.0)
    assert c["close_price"] == pytest.approx(1.8)
    assert c["realized_pnl"] == 120.0
    assert c["pnl_if_held"] == 300.0
    assert c["difference"] == -180.0
    assert all(p["price"] >= 0 for p in c["points"])
    assert c["points"][-1]["price"] == 0
    assert c["points"][-1]["kind"] == "expiry"


def test_short_put_itm_at_expiry_and_long_put():
    # Short put: sold $2, bought back $0.50, finished $10 intrinsic.
    # settlement for the short is -$1,000. delta = -50 - (-1000) = 950.
    short = _row(
        direction="Sold",
        option_type="P",
        option_strike=50,
        contracts=1,
        trade_symbol="XYZ   250815P00050000",
        open_date=date(2025, 8, 11),
        close_date=date(2025, 8, 12),
        option_expiry=date(2025, 8, 15),
        realized_pnl=150.0,
        cost_to_close=-50.0,
        proceeds_from_close=0.0,
        intrinsic_at_expiry=10.0,
        early_close_vs_expiry_delta=950.0,
    )
    # Long put: bought $4, sold $6, same $10 intrinsic.
    # delta = 600 - 1000 = -400. if held = 200 - (-400) = 600.
    long = _row(
        direction="Bought",
        option_type="P",
        option_strike=50,
        contracts=1,
        trade_symbol="XYZ   250815P00050000",
        tenant_id="snaptrade:other",
        open_date=date(2025, 8, 11),
        close_date=date(2025, 8, 12),
        option_expiry=date(2025, 8, 15),
        realized_pnl=200.0,
        cost_to_close=0.0,
        proceeds_from_close=600.0,
        intrinsic_at_expiry=10.0,
        early_close_vs_expiry_delta=-400.0,
    )
    prices = _prices([
        (date(2025, 8, 11), 55.0),
        (date(2025, 8, 12), 54.0),
        (date(2025, 8, 13), 48.0),
        (date(2025, 8, 15), 40.0),
    ])
    charts = build_held_charts(pd.DataFrame([short, long]), prices)
    by_dir = {c["direction"]: c for c in charts}
    assert by_dir["Sold"]["label"] == "$50 put"
    assert by_dir["Sold"]["pnl_if_held"] == -800.0
    assert by_dir["Sold"]["difference"] == 950.0
    assert by_dir["Sold"]["open_price"] == pytest.approx(2.0)
    assert by_dir["Sold"]["close_price"] == pytest.approx(0.5)
    assert by_dir["Bought"]["pnl_if_held"] == 600.0
    assert by_dir["Bought"]["difference"] == -400.0
    assert by_dir["Bought"]["open_price"] == pytest.approx(4.0)
    assert by_dir["Bought"]["close_price"] == pytest.approx(6.0)
    # Aug 13 spot 48, strike 50 → $2 intrinsic on the dashed segment.
    mid = next(p for p in by_dir["Sold"]["points"] if p["date"] == "2025-08-13")
    assert mid["kind"] == "if_held"
    assert mid["price"] == pytest.approx(2.0)
    # Largest |difference| is the short (950), so it is first and expanded.
    assert charts[0]["direction"] == "Sold"
    assert charts[0]["collapsed"] is False


def test_marks_fill_the_held_segment_and_not_the_dashed_tail():
    row = _row(
        contracts=1,
        open_date=date(2025, 8, 11),
        close_date=date(2025, 8, 14),
        option_expiry=date(2025, 8, 15),
        realized_pnl=-50.0,
        cost_to_close=0.0,
        proceeds_from_close=50.0,
        intrinsic_at_expiry=0.0,
        early_close_vs_expiry_delta=50.0,
        option_strike=100,
    )
    # opening = -50 - 50 = -100 → $1.00 open. close = $0.50.
    prices = _prices([
        (date(2025, 8, 11), 90.0),
        (date(2025, 8, 12), 90.0),
        (date(2025, 8, 13), 90.0),
        (date(2025, 8, 14), 90.0),
        (date(2025, 8, 15), 90.0),
    ])
    marks = pd.DataFrame([
        {
            "tenant_id": "snaptrade:abc",
            "trade_symbol": row["trade_symbol"],
            "date": date(2025, 8, 12),
            "current_price": 4.25,
            "market_value": 425.0,
            "quantity": 1,
        },
    ])
    c = build_held_charts(pd.DataFrame([row]), prices, marks)[0]
    by_date = {p["date"]: p for p in c["points"]}
    assert by_date["2025-08-12"]["source"] == "mark"
    assert by_date["2025-08-12"]["price"] == pytest.approx(4.25)
    # Carried to the next session; the close day stays the fill.
    assert by_date["2025-08-13"]["source"] == "mark"
    assert by_date["2025-08-13"]["price"] == pytest.approx(4.25)
    assert by_date["2025-08-14"]["kind"] == "close"
    assert by_date["2025-08-14"]["source"] == "fill"
    assert by_date["2025-08-15"]["source"] == "intrinsic"
    assert c["held_from_marks"] is True
    # Spot 90 vs strike 100 is $0 intrinsic — the mark must not leak past the close.
    assert by_date["2025-08-15"]["price"] == 0


def test_mark_stored_as_contract_dollars_is_normalized_per_share():
    # current_price 285 with market value $285 on 1 contract is $2.85/share.
    assert option_mark_per_share(285, -285, -1) == pytest.approx(2.85)
    assert option_mark_per_share(2.85, -285, -1) == pytest.approx(2.85)
    assert option_mark_per_share(0, 0, -1) == 0


def test_if_held_table_groups_a_spread_into_one_row():
    short = {
        "tenant_id": "t",
        "trade_symbol": "SPXW261125C07740000",
        "direction": "Sold",
        "option_type": "call",
        "strike": 7740,
        "expiry_date": "2026-11-25",
        "close_date_label": "Nov 25",
        "label": "$7740 call",
        "contracts": 10,
        "realized_pnl": 4000,
        "pnl_if_held": -215794,
        "difference": 219794,
        "realized_display": "$4,000",
        "if_held_display": "-$215,794",
        "dom_id": "held-short",
    }
    long = {
        "tenant_id": "t",
        "trade_symbol": "SPXW261125C07745000",
        "direction": "Bought",
        "option_type": "call",
        "strike": 7745,
        "expiry_date": "2026-11-25",
        "close_date_label": "Nov 25",
        "label": "$7745 call",
        "contracts": 10,
        "realized_pnl": -3800,
        "pnl_if_held": 212180,
        "difference": -215980,
        "realized_display": "-$3,800",
        "if_held_display": "$212,180",
        "dom_id": "held-long",
    }
    summary = held_page_summary([short, long])
    assert summary["count"] == 1
    assert len(summary["rows"]) == 1
    row = summary["rows"][0]
    assert "call spread" in row["contract"]
    assert row["contracts"] == 10
    assert row["pill"] == "$3,814 less if held"
    assert summary["total"]["contracts"] == 10


def test_unspaced_occ_symbols_group_as_one_spread():
    """Warehouse OCC has no space. A spaced test symbol is not enough."""
    from app.held_chart import _held_root

    assert _held_root({"trade_symbol": "SPXW261125C07045000"}) == "SPXW"
    assert _held_root({"trade_symbol": "SPXW  261125C07045000"}) == "SPXW"
    assert _held_root({
        "trade_symbol": "SPXW261125C07045000",
        "symbol": "SPXW",
    }) == "SPXW"
    day = date(2026, 11, 25)
    prices = _prices([(day, 7742.0)])
    common = dict(
        option_expiry=day,
        open_date=day,
        close_date=day,
        contracts=1,
        gradeable_early_close=True,
        underlying_close_at_expiry=7742.0,
        intrinsic_at_expiry=0.0,
    )
    charts = build_held_charts(pd.DataFrame([
        _row(
            **common,
            symbol="SPXW",
            trade_symbol="SPXW261125C07740000",
            option_type="C",
            option_strike=7740.0,
            direction="Sold",
            realized_pnl=200.0,
            cost_to_close=-50.0,
            proceeds_from_close=0.0,
            early_close_vs_expiry_delta=150.0,
        ),
        _row(
            **common,
            symbol="SPXW",
            trade_symbol="SPXW261125C07745000",
            option_type="C",
            option_strike=7745.0,
            direction="Bought",
            realized_pnl=-80.0,
            cost_to_close=0.0,
            proceeds_from_close=40.0,
            early_close_vs_expiry_delta=-40.0,
        ),
        _row(
            **common,
            symbol="QQQ",
            trade_symbol="QQQ261125C00600000",
            option_type="C",
            option_strike=600.0,
            direction="Sold",
            realized_pnl=10.0,
            cost_to_close=-5.0,
            proceeds_from_close=0.0,
            early_close_vs_expiry_delta=5.0,
        ),
    ]), prices)
    assert [c["symbol"] for c in charts if c["trade_symbol"].startswith("SPXW")] == ["SPXW", "SPXW"]
    summary = held_page_summary(charts)
    spreads = [row for row in summary["rows"] if "spread" in row["contract"]]
    assert len(spreads) == 1
    assert len(summary["rows"]) == 2


def test_expiry_day_close_matches_the_story_card():
    """A multi-day option closed on its expiry day is in both totals."""
    from app.execution_quality import symbol_execution_callout

    opened = date(2025, 9, 5)
    expiry = date(2025, 9, 12)
    row = _row(
        open_date=opened,
        close_date=expiry,
        option_expiry=expiry,
        realized_pnl=100.0,
        cost_to_close=-40.0,
        proceeds_from_close=0.0,
        early_close_vs_expiry_delta=-500.0,
        intrinsic_at_expiry=1.0,
        underlying_close_at_expiry=48.0,
        expired_worthless=False,
    )
    charts = build_held_charts(pd.DataFrame([row]), _prices([
        (opened, 40.0),
        (expiry, 48.0),
    ]))
    assert len(charts) == 1
    summary = held_page_summary(charts)
    callout = symbol_execution_callout(pd.DataFrame([row]), min_graded=1)
    assert callout["amount_label"] == "$500"
    assert summary["total"]["net_cost"] == 500.0


def test_spread_pairing_requires_the_same_open_and_size():
    base = {
        "tenant_id": "t",
        "symbol": "SPXW",
        "direction": "Sold",
        "option_type": "call",
        "strike": 7740,
        "open_date": "2026-11-20",
        "expiry_date": "2026-11-25",
        "close_date_label": "Nov 25",
        "label": "$7740 call",
        "contracts": 10,
        "realized_pnl": 100,
        "pnl_if_held": 0,
        "difference": 100,
        "realized_display": "$100",
        "if_held_display": "$0",
        "dom_id": "s",
        "trade_symbol": "SPXW261125C07740000",
    }
    other_day = {**base, "direction": "Bought", "strike": 7745,
                 "open_date": "2026-11-18", "trade_symbol": "SPXW261125C07745000",
                 "difference": -40, "dom_id": "l"}
    other_size = {**base, "direction": "Bought", "strike": 7745,
                  "contracts": 1, "trade_symbol": "SPXW261125C07745000",
                  "difference": -40, "dom_id": "q"}
    assert held_page_summary([base, other_day])["count"] == 2
    assert held_page_summary([base, other_size])["count"] == 2


def test_same_day_round_trip_shows_if_held_on_the_leg_row():
    """A 0DTE close is one calendar date. The legs column still shows
    the If-held dollar, and a re-entry uses that trip's quantity."""
    day = date(2026, 3, 2)
    intrinsic = 2.0
    contracts = 9
    realized = 9 * (-100 + 50)
    closing = 9 * 50
    settlement = intrinsic * 100 * contracts
    delta = closing - settlement
    row = _row(
        trade_symbol="SPXW  260302C06000000",
        option_strike=6000.0,
        option_expiry=day,
        open_date=day,
        close_date=day,
        contracts=contracts,
        realized_pnl=realized,
        cost_to_close=0.0,
        proceeds_from_close=float(closing),
        intrinsic_at_expiry=intrinsic,
        early_close_vs_expiry_delta=delta,
        underlying_close_at_expiry=5990.0,
    )
    charts = build_held_charts(
        pd.DataFrame([row]), _prices([(day, 5990.0)])
    )
    assert len(charts) == 1
    assert charts[0]["pnl_if_held"] == pytest.approx(realized - delta)
    assert "expiry" in [p["kind"] for p in charts[0]["points"]]
    trips = [
        {
            "type": "option",
            "tenant_id": "snaptrade:abc",
            "trade_symbol": row["trade_symbol"],
            "open_date": day.isoformat(),
            "direction": "Bought",
            "quantity": 1,
            "premium_paid": 100,
            "pnl": -50,
        }
        for _ in range(2)
    ]
    stamp_held_column(charts, trips)
    # Paid $100, settlement $2 × 100 × 1 contract. Not the 9-lot dollar.
    assert trips[0]["pnl_if_held"] == 100
    assert trips[1]["pnl_if_held"] == 100
    assert trips[0]["pnl_if_held"] != pytest.approx(charts[0]["pnl_if_held"])


def test_open_and_ungraded_contracts_are_omitted():
    prices = _prices([
        (date(2025, 8, 12), 40.0),
        (date(2025, 8, 13), 40.0),
        (date(2025, 9, 12), 50.0),
    ])
    rows = [
        _row(gradeable_early_close=False),
        _row(early_close_vs_expiry_delta=None),
        _row(contracts=0),
    ]
    assert build_held_charts(pd.DataFrame(rows), prices) == []
    assert build_held_charts(pd.DataFrame(), prices) == []
    assert build_held_charts(None, prices) == []


def test_missing_daily_prices_still_marks_open_close_and_expiry():
    c = build_held_charts(pd.DataFrame([_row()]), pd.DataFrame())[0]
    assert _kinds(c) == ["open", "close", "expiry"]
    assert c["points"][-1]["price"] == pytest.approx(7.6364)
    assert c["held_estimated"] is False
    assert "fill prices" in c["path_note"]


def test_intrinsic_between_open_and_close_is_labeled_estimated():
    c = build_held_charts(pd.DataFrame([_row(
        open_date=date(2025, 8, 11),
        close_date=date(2025, 8, 13),
    )]), _prices([
        (date(2025, 8, 11), 50.0),
        (date(2025, 8, 12), 50.0),
        (date(2025, 8, 13), 50.0),
        (date(2025, 9, 12), 48.6364),
    ]))[0]
    mid = next(p for p in c["points"] if p["date"] == "2025-08-12")
    assert mid["kind"] == "held"
    assert mid["source"] == "intrinsic"
    # Spot 50, strike 41 → $9, not a made-up option premium.
    assert mid["price"] == pytest.approx(9.0)
    assert c["held_estimated"] is True
    assert c["held_legend"] == "While held (estimated)"


def test_leg_filter_keeps_only_the_selected_open_date():
    early = _row(open_date=date(2025, 8, 12), trade_symbol="A")
    later = _row(open_date=date(2025, 9, 1), close_date=date(2025, 9, 2),
                 trade_symbol="B")
    prices = _prices([
        (date(2025, 8, 12), 40),
        (date(2025, 8, 13), 40),
        (date(2025, 9, 1), 40),
        (date(2025, 9, 2), 40),
        (date(2025, 9, 12), 48),
    ])
    charts = build_held_charts(
        pd.DataFrame([early, later]),
        prices,
        keep=lambda d: d < date(2025, 8, 20),
    )
    assert [c["trade_symbol"] for c in charts] == ["A"]


def test_expiry_endpoint_prefers_warehouse_intrinsic_over_the_daily_close():
    # Daily close would imply $9 intrinsic (50 − 41). The warehouse row
    # says 7.6364 — the dot and the P&L have to agree with that.
    c = build_held_charts(pd.DataFrame([_row()]), _prices([
        (date(2025, 8, 12), 40.0),
        (date(2025, 8, 13), 40.0),
        (date(2025, 9, 12), 50.0),
    ]))[0]
    assert c["points"][-1]["price"] == pytest.approx(7.6364)


def test_same_day_round_trip_before_expiry():
    c = build_held_charts(pd.DataFrame([_row(
        open_date=date(2025, 8, 12),
        close_date=date(2025, 8, 12),
    )]), _prices([
        (date(2025, 8, 12), 40.0),
        (date(2025, 8, 13), 45.0),
        (date(2025, 9, 12), 48.6364),
    ]))[0]
    assert c["points"][0]["kind"] == "open_close"
    assert "if_held" in _kinds(c) or c["points"][-1]["kind"] == "expiry"


def test_peek_summary_is_the_largest_difference():
    small = _row(early_close_vs_expiry_delta=-20.0, realized_pnl=10.0,
                 trade_symbol="SMALL", contracts=1,
                 cost_to_close=-30.0, proceeds_from_close=0.0,
                 intrinsic_at_expiry=0.0)
    big = _row()
    charts = build_held_charts(pd.DataFrame([small, big]), _prices([
        (date(2025, 8, 12), 40),
        (date(2025, 8, 13), 40),
        (date(2025, 9, 12), 48),
    ]))
    peek = peek_held_summary(charts)
    assert peek["difference"] == -15266.0
    assert peek["pnl_if_held"] == 11933.0
    assert peek["fees_note"] == "Fees aren't included."
    assert peek["points"][0]["kind"] == "open"
    assert peek_held_summary([]) is None


def test_account_label_and_multi_account_flag():
    rows = [
        _row(tenant_id="snaptrade:a", account="Schwab Account"),
        _row(tenant_id="snaptrade:b", account="Schwab Account",
             trade_symbol="OTHER"),
    ]
    charts = build_held_charts(
        pd.DataFrame(rows),
        _prices([
            (date(2025, 8, 12), 40),
            (date(2025, 8, 13), 40),
            (date(2025, 9, 12), 48),
        ]),
        label_for=lambda tid, acct: {"snaptrade:a": "Sara"}.get(tid, acct),
    )
    labels = {c["tenant_id"]: c["account"] for c in charts}
    assert labels["snaptrade:a"] == "Sara"
    assert labels["snaptrade:b"] == "Schwab Account"
    assert all(c["show_account"] for c in charts)


def test_underlying_query_is_public_and_marks_query_is_scoped():
    assert "tenant" not in UNDERLYING_CLOSES_QUERY.lower()
    assert "ANY_VALUE" in UNDERLYING_CLOSES_QUERY
    assert "tenant_id" in OPTION_MARKS_QUERY
    assert "{tenant_filter}" in OPTION_MARKS_QUERY


def test_held_series_are_outside_the_shared_position_batch():
    """A marks or price failure must not be a key in the batch that
    blanks Position Detail when the runner raises."""
    from app.position_detail import position_detail_query_batch
    batch = position_detail_query_batch(
        "ONON", ["snaptrade:abc"], ["snaptrade:abc"])
    assert "underlying_closes" not in batch
    assert "option_marks" not in batch


def test_marks_model_and_daily_prices_project_the_chart_columns():
    """int_option_marks_daily is a real dbt model (not a name we invented).
    The chart selects these columns; stg_daily_prices supplies the rest."""
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    marks = (root / "dbt/models/intermediate/int_option_marks_daily.sql").read_text()
    prices = (root / "dbt/models/staging/stg_daily_prices.sql").read_text()
    for col in (
        "tenant_id", "trade_symbol", "underlying_symbol", "date",
        "current_price", "market_value", "quantity",
    ):
        assert col in marks
    assert "int_option_marks_daily" in OPTION_MARKS_QUERY
    for col in ("tenant_id", "trade_symbol", "date", "current_price",
                "market_value", "quantity", "underlying_symbol"):
        assert col in OPTION_MARKS_QUERY
    assert "cast(date as date)" in prices
    assert "as close_price" in prices
    assert "as symbol" in prices
    assert "stg_daily_prices" in UNDERLYING_CLOSES_QUERY
    for col in ("date", "close_price", "symbol"):
        assert col in UNDERLYING_CLOSES_QUERY


def test_fetch_held_series_returns_empty_frames_when_queries_raise():
    def boom(*_a, **_k):
        raise RuntimeError("unrecognized name: int_option_marks_daily")

    import app.query_cache as query_cache
    original = query_cache.cached_query_df
    query_cache.cached_query_df = boom
    try:
        closes, marks = fetch_held_series(object(), "ONON", "AND tenant_id IN ('snaptrade:abc')")
    finally:
        query_cache.cached_query_df = original
    assert closes.empty
    assert marks.empty


def test_fetch_held_series_keeps_closes_when_only_marks_raise():
    def query(_client, sql, label=None, job_config=None):
        if label == "option_marks":
            raise RuntimeError("marks table missing")
        return pd.DataFrame([{"date": date(2025, 8, 12), "close_price": 40.0}])

    import app.query_cache as query_cache
    original = query_cache.cached_query_df
    query_cache.cached_query_df = query
    try:
        closes, marks = fetch_held_series(object(), "ONON", "")
    finally:
        query_cache.cached_query_df = original
    assert list(closes["close_price"]) == [40.0]
    assert marks.empty


def _onon_prices():
    return _prices([
        (date(2025, 8, 12), 40.0),
        (date(2025, 8, 13), 39.0),
        (date(2025, 9, 12), 48.6364),
    ])


def test_headline_for_one_early_close_names_the_cost():
    charts = build_held_charts(pd.DataFrame([_row()]), _onon_prices())
    summary = held_page_summary(charts)
    assert summary["headline"] == (
        "Closing early cost you $15,266 across 1 trade vs holding to expiration"
    )
    assert summary["count"] == 1
    assert summary["rows"][0]["contract"] == "$41 call Sep 12 '25"
    assert summary["rows"][0]["contracts"] == 25
    assert summary["rows"][0]["closed"] == "Aug 13 '25"
    assert summary["rows"][0]["pill"] == "$15,266 more if held"
    assert summary["total"]["contracts"] == 25
    assert summary["total"]["realized_display"] == "-$3,333"
    assert summary["total"]["if_held_display"] == "+$11,933"
    assert summary["total"]["pill"] == "$15,266 more if held"
    assert summary["total"]["net_cost"] == 15266.0
    assert "$15,266" in summary["headline"]
    assert summary["rows"][0]["dom_id"] == "held-0"
    assert charts[0]["difference_display"] == "$15,266 more if held"
    assert outcome_pill(charts[0]["difference"]) == "$15,266 more if held"


def test_headline_sums_several_exits_and_opens_the_largest():
    rows = [
        _row(),
        _row(
            trade_symbol="ONON  251017C00045000",
            option_strike=45.0,
            option_expiry=date(2025, 10, 17),
            open_date=date(2025, 9, 1),
            close_date=date(2025, 9, 2),
            contracts=1,
            realized_pnl=-100.0,
            proceeds_from_close=50.0,
            early_close_vs_expiry_delta=-1168.0,
            intrinsic_at_expiry=12.0,
        ),
    ]
    charts = build_held_charts(pd.DataFrame(rows), _prices([
        (date(2025, 8, 12), 40.0),
        (date(2025, 8, 13), 39.0),
        (date(2025, 9, 1), 44.0),
        (date(2025, 9, 2), 44.0),
        (date(2025, 9, 12), 48.6364),
        (date(2025, 10, 17), 57.0),
    ]))
    assert len(charts) == 2
    assert charts[0]["dom_id"] == "held-0"
    assert abs(charts[0]["difference"]) >= abs(charts[1]["difference"])
    summary = held_page_summary(charts)
    assert summary["headline"] == (
        "Closing early cost you $16,434 across 2 trades vs holding to expiration"
    )
    assert summary["count"] == 2
    assert len(summary["rows"]) == 2
    assert summary["open_id"] == charts[0]["dom_id"]


def test_headline_says_saved_when_early_exits_came_out_ahead():
    charts = build_held_charts(pd.DataFrame([
        _row(early_close_vs_expiry_delta=400.0, realized_pnl=250.0,
             proceeds_from_close=500.0),
    ]), _onon_prices())
    summary = held_page_summary(charts)
    assert summary["headline"] == "Closing early saved you $400 across 1 trade vs holding"
    assert summary["total"]["pill"] == "$400 less if held"
    assert summary["total"]["net_cost"] == -400.0
    assert outcome_pill(400) == "$400 less if held"
    assert charts[0]["difference_display"] == "$400 less if held"
    assert outcome_pill(0) == "Same"


def test_total_matches_headline_and_dates_keep_the_year():
    """Made-up contracts in two different years. The total pill and the
    headline are one gap (If held minus Actual), so the dollar and the
    sign cannot drift apart.
    """
    rows = [
        _row(
            trade_symbol="ZZZ   230317C00010000",
            option_type="C",
            option_strike=10.0,
            option_expiry=date(2023, 3, 17),
            open_date=date(2023, 1, 9),
            close_date=date(2023, 2, 4),
            contracts=4,
            realized_pnl=400.0,
            cost_to_close=0.0,
            proceeds_from_close=120.0,
            early_close_vs_expiry_delta=-1250.0,
            intrinsic_at_expiry=3.0,
        ),
        _row(
            trade_symbol="ZZZ   261120P00040000",
            option_type="P",
            option_strike=40.0,
            option_expiry=date(2026, 11, 20),
            open_date=date(2026, 9, 1),
            close_date=date(2026, 10, 2),
            contracts=2,
            realized_pnl=-80.0,
            cost_to_close=-30.0,
            proceeds_from_close=0.0,
            early_close_vs_expiry_delta=30.25,
            intrinsic_at_expiry=0.0,
        ),
    ]
    charts = build_held_charts(pd.DataFrame(rows), _prices([
        (date(2023, 1, 9), 12.0),
        (date(2023, 2, 4), 11.0),
        (date(2023, 3, 17), 13.0),
        (date(2026, 9, 1), 42.0),
        (date(2026, 10, 2), 41.0),
        (date(2026, 11, 20), 44.0),
    ]))
    assert len(charts) == 2
    summary = held_page_summary(charts)
    by_contract = {row["contract"]: row for row in summary["rows"]}
    assert by_contract["$10 call Mar 17 '23"]["closed"] == "Feb 4 '23"
    assert by_contract["$40 put Nov 20 '26"]["closed"] == "Oct 2 '26"
    total = summary["total"]
    assert total["contracts"] == 6
    assert total["contracts_label"] == "6 contracts"
    assert total["realized_pnl"] == 320.0
    assert total["pnl_if_held"] == 1539.75
    assert total["net_cost"] == round(total["pnl_if_held"] - total["realized_pnl"], 2)
    assert total["net_cost"] == summary["net_cost"]
    # Holding finished higher, so the sentence and the pill agree on the cost.
    assert summary["headline"] == (
        "Closing early cost you $1,220 across 2 trades vs holding to expiration"
    )
    assert total["pill"] == "$1,220 more if held"
    assert "$1,220" in summary["headline"]
    assert total["held_better"] is True

    # Flip the gap so the early exits come out ahead overall.
    ahead = [
        _row(
            trade_symbol="ZZZ   230315C00008000",
            option_strike=8.0,
            option_expiry=date(2023, 3, 15),
            open_date=date(2023, 1, 9),
            close_date=date(2023, 2, 1),
            contracts=2,
            realized_pnl=250.0,
            cost_to_close=0.0,
            proceeds_from_close=80.0,
            early_close_vs_expiry_delta=600.0,
            intrinsic_at_expiry=1.0,
        ),
        _row(
            trade_symbol="ZZZ   251121P00015000",
            option_type="P",
            option_strike=15.0,
            option_expiry=date(2025, 11, 21),
            open_date=date(2025, 10, 1),
            close_date=date(2025, 11, 3),
            contracts=1,
            realized_pnl=40.0,
            cost_to_close=-15.0,
            proceeds_from_close=0.0,
            early_close_vs_expiry_delta=25.5,
            intrinsic_at_expiry=0.0,
        ),
    ]
    saved = held_page_summary(build_held_charts(pd.DataFrame(ahead), _prices([
        (date(2023, 1, 9), 9.0),
        (date(2023, 2, 1), 10.0),
        (date(2023, 3, 15), 11.0),
        (date(2025, 10, 1), 16.0),
        (date(2025, 11, 3), 15.0),
        (date(2025, 11, 21), 18.0),
    ])))
    assert saved["total"]["net_cost"] == -625.5
    assert saved["headline"] == (
        "Closing early saved you $626 across 2 trades vs holding"
    )
    assert saved["total"]["pill"] == "$626 less if held"
    assert saved["total"]["contracts"] == 3
    assert any(row["contract"] == "$8 call Mar 15 '23" for row in saved["rows"])
    assert any(row["contract"] == "$15 put Nov 21 '25" for row in saved["rows"])
    assert any(row["closed"] == "Nov 3 '25" for row in saved["rows"])


def test_stamp_marks_only_the_matching_option_row():
    charts = build_held_charts(pd.DataFrame([_row()]), _onon_prices())
    outcomes = [
        {
            "type": "option",
            "tenant_id": "snaptrade:abc",
            "trade_symbol": "ONON  250912C00041000",
            "open_date": "2025-08-12",
        },
        {
            "type": "option",
            "tenant_id": "snaptrade:abc",
            "trade_symbol": "ONON  251017P00040000",
            "open_date": "2025-09-01",
        },
        {"type": "equity", "trade_symbol": "ONON", "open_date": "2025-08-12"},
    ]
    stamp_held_column(charts, outcomes)
    assert outcomes[0]["held_pill"] == "$15,266 more if held"
    assert outcomes[0]["pnl_if_held"] == 11933.0
    assert outcomes[0]["held_better"] is True
    assert outcomes[0]["held_id"] == "held-0"
    assert "held_pill" not in outcomes[1]
    assert "pnl_if_held" not in outcomes[1]
    assert "held_pill" not in outcomes[2]


def test_template_renders_the_headline_and_keeps_the_chart_card():
    from pathlib import Path
    from app import app
    charts = build_held_charts(pd.DataFrame([_row()]), _onon_prices())
    summary = held_page_summary(charts)
    with app.app_context():
        html = app.jinja_env.get_template("_held_to_expiry.html").render(
            held_charts=charts,
            held_summary=summary,
        )
    assert summary["headline"] in html
    assert "$41 call Sep 12 &#39;25" in html
    assert "Aug 13 &#39;25" in html
    assert '<tr class="held-fold-total">' in html
    assert 'class="held-fold-card held-fold-total"' in html
    total_row = html[html.find('<tr class="held-fold-total">'):html.find("</tfoot>")]
    assert "data-held-open" not in total_row
    assert "Total" in total_row
    assert "$15,266 more if held" in total_row
    assert "See chart" not in html
    assert 'data-held-open="held-0"' in html
    assert "If held to expiration" in html
    assert 'class="held-fold"' in html
    assert "held-fold-row" in html
    assert "+$11,933" in html
    assert "-$3,333" in html
    assert "$15,266 more if held" in html
    assert "Opening cash plus intrinsic" not in html
    assert "What you paid or received to open it" in html
    assert "min-width: 34rem" not in html
    assert "overflow: clip" in html
    assert "100dvw" in html
    assert "held-fold-card" in html
    assert "incomingFromAbove" in html
    assert "seriesCrosses" in html
    assert "Fees aren" in html and "t included." in html
    assert "Per share" in html
    assert "Contract $" in html
    assert 'id="if-held"' in html
    assert "held-section" not in html
    assert "hindsight notes" not in html
    assert "Previous trade" not in html
    page = Path("app/templates/position_detail.html").read_text()
    held_at = page.find('{% include "_held_to_expiry.html" %}')
    runs_at = page.find('{% include "_covered_call_runs.html" %}')
    legs_at = page.find('id="pd-legs"')
    mirror_at = page.find("<!-- MIRROR-END -->")
    assert mirror_at < legs_at < runs_at < held_at
    assert page.count('{% include "_held_to_expiry.html" %}') == 1
    if_held = page.find(">If held<")
    assert if_held > legs_at
    header_start = page.rfind("<th", legs_at, if_held)
    assert 'data-m="hide"' not in page[header_start:if_held]
    assert 'colspan="14"' in page
    assert "held-pill" in page
    with app.app_context():
        empty = app.jinja_env.get_template("_held_to_expiry.html").render(
            held_charts=[], held_summary=None)
    assert empty.strip() == ""


def test_several_charts_render_a_stepper():
    from app import app
    rows = [
        _row(),
        _row(
            trade_symbol="ONON  251017C00045000",
            option_strike=45.0,
            option_expiry=date(2025, 10, 17),
            open_date=date(2025, 9, 1),
            close_date=date(2025, 9, 2),
            early_close_vs_expiry_delta=-200.0,
        ),
    ]
    charts = build_held_charts(pd.DataFrame(rows), _prices([
        (date(2025, 8, 12), 40.0),
        (date(2025, 8, 13), 39.0),
        (date(2025, 9, 1), 44.0),
        (date(2025, 9, 2), 44.0),
        (date(2025, 9, 12), 48.6364),
        (date(2025, 10, 17), 50.0),
    ]))
    summary = held_page_summary(charts)
    with app.app_context():
        html = app.jinja_env.get_template("_held_to_expiry.html").render(
            held_charts=charts, held_summary=summary)
    assert "across 2 trades" in html
    # The class name also appears in the fold CSS and the keydown handler.
    # Count the table rows themselves; one per early exit.
    assert html.count('<tr class="held-fold-row"') == len(charts)
    assert html.count('class="held-fold-card held-fold-row"') == len(charts)
    assert summary["count"] == len(charts) == len(summary["rows"])
    assert "data-held-prev" in html
    assert "data-held-next" in html
    assert 'data-held-pane="held-0"' in html
    assert 'data-held-pane="held-1"' in html


def _logged_in_user():
    from unittest.mock import MagicMock
    user = MagicMock()
    user.is_authenticated = True
    user.is_active = True
    user.is_anonymous = False
    user.id = 42
    user.username = "acme"
    user.get_id = lambda: "42"
    return user


def _summary_frame():
    return pd.DataFrame([{
        "tenant_id": "snaptrade:abc",
        "account": "Schwab Account",
        "symbol": "ONON",
        "strategy": "Long Call",
        "status": "Closed",
        "total_pnl": -3333.0,
        "realized_pnl": -3333.0,
        "unrealized_pnl": 0.0,
        "total_premium_received": 0.0,
        "total_premium_paid": 7158.0,
        "num_trade_groups": 1,
        "num_individual_trades": 2,
        "num_winners": 0,
        "num_losers": 1,
        "win_rate": 0.0,
        "avg_pnl_per_trade": -3333.0,
        "avg_days_in_trade": 1.0,
        "total_dividend_income": 0.0,
        "dividend_count": 0,
        "total_return": -3333.0,
        "first_trade_date": date(2025, 8, 12),
        "last_trade_date": date(2025, 8, 13),
        "company_name": "On Holding AG",
    }])


def test_position_page_and_peek_render_when_held_queries_raise():
    """The marks and underlying-close queries raising must not blank
    Position Detail or 503 the peek drawer."""
    from unittest.mock import patch
    import app.position_detail as detail
    import app.query_cache as query_cache

    def boom(*_a, **_k):
        raise RuntimeError("int_option_marks_daily is not a real table")

    def page_batch(_client, queries):
        assert "underlying_closes" not in queries
        assert "option_marks" not in queries
        return {
            name: (_summary_frame() if name == "summary" else pd.DataFrame())
            for name in queries
        }

    def peek_batch(_client, queries):
        assert "underlying_closes" not in queries
        assert "option_marks" not in queries
        return {
            "summary": _summary_frame(),
            "current": pd.DataFrame([{
                "tenant_id": "snaptrade:abc",
                "account": "Schwab Account",
                "symbol": "ONON",
                "instrument_type": "Equity",
                "trade_symbol": "ONON",
                "quantity": 0.0,
                "current_price": 48.0,
                "market_value": 0.0,
                "cost_basis": 0.0,
                "unrealized_pnl": 0.0,
                "option_expiry": None,
            }]),
            "execution": pd.DataFrame(),
        }

    user = _logged_in_user()
    original = query_cache.cached_query_df
    query_cache.cached_query_df = boom
    try:
        with patch.object(detail, "current_user", user), \
             patch("flask_login.utils._get_user", lambda: user), \
             patch.object(detail, "_redirect_if_no_accounts", lambda: None), \
             patch.object(detail, "_user_account_list", lambda: ["Schwab Account"]), \
             patch.object(detail, "_user_tenant_list", lambda: ["snaptrade:abc"]), \
             patch.object(detail, "_tenants_for_scope", lambda *_a, **_k: ["snaptrade:abc"]), \
             patch.object(detail, "_tenant_label_map_for_user", lambda *_a, **_k: {}), \
             patch.object(detail, "_account_label_map", lambda *_a, **_k: {}), \
             patch.object(detail, "get_bigquery_client", lambda: object()), \
             patch.object(detail, "cached_query_df", boom), \
             patch.object(detail, "_bq_parallel", page_batch):
            page = detail.app.test_client().get("/position/ONON")
        with patch.object(detail, "current_user", user), \
             patch("flask_login.utils._get_user", lambda: user), \
             patch.object(detail, "_redirect_if_no_accounts", lambda: None), \
             patch.object(detail, "_tenants_for_scope", lambda *_a, **_k: ["snaptrade:abc"]), \
             patch.object(detail, "_tenant_label_map_for_user", lambda *_a, **_k: {}), \
             patch.object(detail, "get_bigquery_client", lambda: object()), \
             patch.object(detail, "cached_query_df", boom), \
             patch.object(detail, "_bq_parallel", peek_batch):
            peek = detail.app.test_client().get("/api/position/ONON/peek")
    finally:
        query_cache.cached_query_df = original

    assert page.status_code == 200, page.data[:800]
    html = page.data.decode()
    assert "We're having trouble loading this position" not in html
    assert "ONON" in html
    assert "Realized" in html

    assert peek.status_code == 200, peek.data[:800]
    body = peek.get_json()
    assert body["symbol"] == "ONON"
    assert body["total_pnl"] == -3333.0
    assert body.get("error") is None
    assert body.get("held") is None


def test_peek_masks_the_account_and_links_the_chart():
    from unittest.mock import patch
    import app.position_detail as detail
    from pathlib import Path

    prices = _onon_prices()
    second = _row(
        tenant_id="snaptrade:def",
        account="Fidelity Account",
        trade_symbol="ONON  251017C00045000",
        option_strike=45.0,
        option_expiry=date(2025, 10, 17),
        open_date=date(2025, 9, 1),
        close_date=date(2025, 9, 2),
        early_close_vs_expiry_delta=-200.0,
    )
    execution = pd.DataFrame([_row(), second])

    def peek_batch(_client, queries):
        return {
            "summary": _summary_frame(),
            "current": pd.DataFrame([{
                "tenant_id": "snaptrade:abc",
                "account": "Schwab Account",
                "symbol": "ONON",
                "instrument_type": "Equity",
                "trade_symbol": "ONON",
                "quantity": 0.0,
                "current_price": 48.0,
                "market_value": 0.0,
                "cost_basis": 0.0,
                "unrealized_pnl": 0.0,
                "option_expiry": None,
            }]),
            "execution": execution,
        }

    user = _logged_in_user()
    slots = (
        {"snaptrade:abc": "Account 1", "snaptrade:def": "Account 2"},
        {"Schwab Account": "Account 1", "Fidelity Account": "Account 2"},
    )
    with patch.object(detail, "current_user", user), \
         patch("flask_login.utils._get_user", lambda: user), \
         patch.object(detail, "_redirect_if_no_accounts", lambda: None), \
         patch.object(detail, "_tenants_for_scope", lambda *_a, **_k: [
             "snaptrade:abc", "snaptrade:def"]), \
         patch.object(detail, "_tenant_label_map_for_user", lambda *_a, **_k: {
             "snaptrade:abc": "Schwab Account",
             "snaptrade:def": "Fidelity Account",
         }), \
         patch.object(detail, "get_bigquery_client", lambda: object()), \
         patch.object(detail, "fetch_held_series", lambda *_a, **_k: (prices, pd.DataFrame())), \
         patch.object(detail, "_bq_parallel", peek_batch), \
         patch("app.privacy.privacy_mode_on", lambda: True), \
         patch("app.privacy.viewer_slots", lambda: slots):
        peek = detail.app.test_client().get("/api/position/ONON/peek")
    assert peek.status_code == 200, peek.data[:800]
    held = peek.get_json()["held"]
    assert held["show_account"] is True
    assert held["account"] == "Account 1"
    assert "Schwab" not in held["account"]
    assert held["chart_url"].endswith("#if-held")
    peek_js = Path("app/templates/_position_peek.html").read_text()
    assert "data.held.show_account && data.held.account" in peek_js
    assert "See the chart" in peek_js
