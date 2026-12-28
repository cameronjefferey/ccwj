"""This-week / last-week loop on the Trader Profile (app/story_loop.py)."""

from datetime import date, timedelta

import pandas as pd

from app.story_loop import (
    MIN_BASELINE_WEEKS,
    MIN_LEFTOVER_SAMPLE,
    build_last_week,
    build_this_week,
    compose_story_loop,
    week_bounds,
)


_TODAY = date(2026, 8, 25)  # Tuesday
_THIS_MON, _LAST_MON, _LAST_SUN = week_bounds(_TODAY)
assert _THIS_MON == date(2026, 8, 24)
assert _LAST_MON == date(2026, 8, 17)
assert _LAST_SUN == date(2026, 8, 23)


def _open(**kw):
    base = {
        "tenant_id": "snaptrade:t1",
        "account": "Schwab Account",
        "symbol": "VICR",
        "trade_symbol": "VICR  260828P00210000",
        "option_type": "P",
        "option_strike": 210.0,
        "option_expiry": _TODAY + timedelta(days=5),
        "direction": "Sold",
        "open_date": _TODAY - timedelta(days=20),
        "premium_received": 800.0,
        "premium_paid": 0.0,
        "current_market_value": -200.0,
        "current_unrealized_pnl": 600.0,
    }
    base.update(kw)
    return base


def _exec(**kw):
    base = {
        "tenant_id": "snaptrade:t1",
        "symbol": "AAA",
        "direction": "Sold",
        "was_rolled": True,
        "close_type": "Closed",
        "gradeable_early_close": True,
        "dte_at_close": 12,
        "early_close_vs_expiry_delta": -40.0,
        "option_type": "C",
    }
    base.update(kw)
    return base


def _trade(d, symbol="JPM", action="option_sell_to_open", amount=100.0,
           tsym=None, tenant="snaptrade:t1", quantity=1):
    return {
        "tenant_id": tenant,
        "account": "Schwab Account",
        "symbol": symbol,
        "trade_date": d,
        "action": action,
        "instrument_type": "Call",
        "trade_symbol": tsym or f"{symbol} X",
        "quantity": quantity,
        "price": 1.0,
        "amount": amount,
    }


def _habit_rolls(n=8):
    """Lifetime shorts that almost always roll, typical DTE 12."""
    return pd.DataFrame([
        _exec(symbol=f"S{i}", was_rolled=True, dte_at_close=12)
        for i in range(n)
    ])


def _otm_rolls_at_dte(n=8, dte=3, premium=400.0, leftover=60.0):
    """Gradeable OTM rolls: leftover / premium is the % left on the table."""
    return pd.DataFrame([
        _exec(symbol=f"S{i}", was_rolled=True, dte_at_close=dte,
              premium_received=premium,
              early_close_vs_expiry_delta=-leftover,
              expired_worthless=True, gradeable_early_close=True)
        for i in range(n)
    ])


def test_week_bounds_monday_start():
    mon, last_mon, last_sun = week_bounds(date(2026, 8, 24))
    assert mon == date(2026, 8, 24)
    assert last_mon == date(2026, 8, 17)
    assert last_sun == date(2026, 8, 23)


def test_this_week_groups_put_spread_and_asks_roll_question():
    open_df = pd.DataFrame([
        _open(trade_symbol="VICR  260828P00210000", option_strike=210.0,
              direction="Sold", option_expiry=_TODAY + timedelta(days=5)),
        _open(trade_symbol="VICR  260828P00190000", option_strike=190.0,
              direction="Bought", option_expiry=_TODAY + timedelta(days=5),
              premium_received=0.0, premium_paid=-300.0,
              current_unrealized_pnl=-80.0),
        _open(symbol="LITE", trade_symbol="LITE  260918C01100000",
              option_type="C", option_strike=1100.0, direction="Sold",
              option_expiry=_TODAY + timedelta(days=20)),  # outside 14d
    ])
    out = build_this_week(open_df, _habit_rolls(), today=_TODAY)
    assert len(out["watches"]) == 1
    item = out["watches"][0]
    assert item["symbol"] == "VICR"
    assert item["structure"] == "Put Spread"
    assert item["days_left"] == 5
    assert "roll it, or let this one expire?" in item["prompt"]
    assert "Currently +$520" in item["prompt"]
    assert "usual roll window" in out["headline"]
    assert item["pnl"] == 520.0
    assert item["pnl_text"] == "+$520"


def test_this_week_groups_equal_sized_verticals_as_one_iron_condor():
    expiry = _TODAY + timedelta(days=5)
    open_df = pd.DataFrame([
        _open(
            symbol="SPX", trade_symbol="SPXW 260830C05000000",
            option_type="C", option_strike=5000.0, direction="Sold",
            option_expiry=expiry, current_unrealized_pnl=120.0,
        ),
        _open(
            symbol="SPX", trade_symbol="SPXW 260830C05010000",
            option_type="C", option_strike=5010.0, direction="Bought",
            option_expiry=expiry, current_unrealized_pnl=-30.0,
        ),
        _open(
            symbol="SPX", trade_symbol="SPXW 260830P04800000",
            option_type="P", option_strike=4800.0, direction="Sold",
            option_expiry=expiry, current_unrealized_pnl=100.0,
        ),
        _open(
            symbol="SPX", trade_symbol="SPXW 260830P04790000",
            option_type="P", option_strike=4790.0, direction="Bought",
            option_expiry=expiry, current_unrealized_pnl=-20.0,
        ),
    ])

    out = build_this_week(open_df, None, today=_TODAY)

    assert len(out["watches"]) == 1
    assert out["watches"][0]["structure"] == "Iron Condor"
    assert out["watches"][0]["pnl"] == 170.0


def test_this_week_keeps_unequal_condor_sides_as_two_watches():
    expiry = _TODAY + timedelta(days=5)
    open_df = pd.DataFrame([
        _open(
            symbol="SPX", trade_symbol="SPXW 260830C05000000",
            option_type="C", option_strike=5000.0, direction="Sold",
            option_expiry=expiry, contracts_sold_to_open=1,
        ),
        _open(
            symbol="SPX", trade_symbol="SPXW 260830C05010000",
            option_type="C", option_strike=5010.0, direction="Bought",
            option_expiry=expiry, contracts_bought_to_open=1,
        ),
        _open(
            symbol="SPX", trade_symbol="SPXW 260830P04800000",
            option_type="P", option_strike=4800.0, direction="Sold",
            option_expiry=expiry, contracts_sold_to_open=2,
        ),
        _open(
            symbol="SPX", trade_symbol="SPXW 260830P04790000",
            option_type="P", option_strike=4790.0, direction="Bought",
            option_expiry=expiry, contracts_bought_to_open=2,
        ),
    ])

    out = build_this_week(open_df, None, today=_TODAY)

    assert len(out["watches"]) == 2


def test_this_week_does_not_fuse_verticals_opened_on_different_days():
    expiry = _TODAY + timedelta(days=5)
    monday = _TODAY - timedelta(days=8)
    thursday = _TODAY - timedelta(days=5)
    open_df = pd.DataFrame([
        _open(
            symbol="SPX", trade_symbol="SPXW 260830C05000000",
            option_type="C", option_strike=5000.0, direction="Sold",
            option_expiry=expiry, open_date=monday,
        ),
        _open(
            symbol="SPX", trade_symbol="SPXW 260830C05010000",
            option_type="C", option_strike=5010.0, direction="Bought",
            option_expiry=expiry, open_date=monday,
        ),
        _open(
            symbol="SPX", trade_symbol="SPXW 260830P04800000",
            option_type="P", option_strike=4800.0, direction="Sold",
            option_expiry=expiry, open_date=thursday,
        ),
        _open(
            symbol="SPX", trade_symbol="SPXW 260830P04790000",
            option_type="P", option_strike=4790.0, direction="Bought",
            option_expiry=expiry, open_date=thursday,
        ),
    ])

    out = build_this_week(open_df, None, today=_TODAY)

    assert len(out["watches"]) == 2


def test_this_week_standalone_stays_one_row():
    open_df = pd.DataFrame([
        _open(symbol="FN", trade_symbol="FN    260828C00600000",
              option_type="C", option_strike=600.0, direction="Sold",
              option_expiry=_TODAY + timedelta(days=3)),
    ])
    out = build_this_week(open_df, None, today=_TODAY)
    assert len(out["watches"]) == 1
    assert out["watches"][0]["structure"] is None
    assert out["watches"][0]["pnl"] == 600.0
    assert "Currently +$600" in out["watches"][0]["prompt"]
    assert "3 days left" in out["watches"][0]["prompt"]


def test_this_week_empty_when_nothing_in_horizon():
    open_df = pd.DataFrame([
        _open(option_expiry=_TODAY + timedelta(days=40)),
    ])
    out = build_this_week(open_df, None, today=_TODAY)
    assert out["watches"] == []
    assert "Nothing on the clock" in out["headline"]


def test_this_week_expire_habit_does_not_nudge_a_roll():
    open_df = pd.DataFrame([_open(option_expiry=_TODAY + timedelta(days=4))])
    exec_df = pd.DataFrame([
        _exec(was_rolled=False, close_type="ExpiredOTM",
              gradeable_early_close=False, dte_at_close=0)
        for _ in range(8)
    ])
    out = build_this_week(open_df, exec_df, today=_TODAY)
    prompt = out["watches"][0]["prompt"]
    assert "usually hold to expiry" in prompt
    assert "Roll it" not in prompt
    assert "Currently +" in prompt


def test_this_week_leftover_pct_from_otm_rolls_at_same_dte():
    """The NVDA-shaped punch: live P&L + leftover % at this DTE."""
    assert MIN_LEFTOVER_SAMPLE <= 8
    open_df = pd.DataFrame([
        _open(symbol="NVDA", trade_symbol="NVDA  260828C00230000",
              option_type="C", option_strike=230.0, direction="Sold",
              option_expiry=_TODAY + timedelta(days=3),
              current_unrealized_pnl=450.0, premium_received=800.0),
    ])
    out = build_this_week(open_df, _otm_rolls_at_dte(), today=_TODAY)
    item = out["watches"][0]
    assert item["pnl"] == 450.0
    assert item["pnl_text"] == "+$450"
    assert item["leftover"]["pct"] == 15
    assert "Currently +$450 with 3 days left" in item["prompt"]
    assert "short call" in item["prompt"]
    assert "instead of expiry" in item["prompt"]
    assert "costs you 15% of the credit" in item["prompt"]
    assert "at 3 DTE" in item["prompt"]
    assert "should" not in item["prompt"].lower()


def test_this_week_leftover_needs_a_real_sample():
    open_df = pd.DataFrame([_open(option_expiry=_TODAY + timedelta(days=3))])
    thin = _otm_rolls_at_dte(n=MIN_LEFTOVER_SAMPLE - 1)
    out = build_this_week(open_df, thin, today=_TODAY)
    assert out["watches"][0]["leftover"] is None
    assert "on the table" not in out["watches"][0]["prompt"]


def test_this_week_far_watch_does_not_reuse_near_dte_leftover():
    """PL at 10d must not inherit the 2-DTE leftover stamped on NVDA."""
    exec_df = _otm_rolls_at_dte(dte=2, leftover=148.0, premium=400.0)
    open_df = pd.DataFrame([
        _open(symbol="NVDA", trade_symbol="NVDA  260828C00230000",
              option_type="C", option_strike=230.0, direction="Sold",
              option_expiry=_TODAY + timedelta(days=3),
              current_unrealized_pnl=513.0, premium_received=800.0),
        _open(symbol="PL", trade_symbol="PL    260904C00024000",
              option_type="C", option_strike=24.0, direction="Sold",
              option_expiry=_TODAY + timedelta(days=10),
              current_unrealized_pnl=-5079.0, premium_received=420.0),
    ])
    out = build_this_week(open_df, exec_df, today=_TODAY)
    by_sym = {w["symbol"]: w for w in out["watches"]}
    nvda, pl = by_sym["NVDA"], by_sym["PL"]
    assert nvda["leftover"] is not None
    assert "costs you 37% of the credit" in nvda["prompt"]
    assert pl["leftover"] is None
    assert "leaves 37%" not in pl["prompt"]
    assert "instead of expiry" not in pl["prompt"]
    assert "costs you 37%" not in pl["prompt"]
    assert "rarely held a short call this far" in pl["prompt"]
    assert nvda["prompt"] != pl["prompt"]
    assert nvda["insight"] != pl["insight"]


def test_this_week_short_call_at_10d_uses_horizon_leftover():
    """PL-shaped: leftover at ~10 DTE on short calls, not the 2-DTE number."""
    near = _otm_rolls_at_dte(dte=2, leftover=148.0, premium=400.0)  # 37%
    far = _otm_rolls_at_dte(dte=10, leftover=72.0, premium=400.0)   # 18%
    exec_df = pd.concat([near, far], ignore_index=True)
    open_df = pd.DataFrame([
        _open(symbol="NVDA", option_type="C", option_strike=230.0,
              direction="Sold", option_expiry=_TODAY + timedelta(days=3),
              current_unrealized_pnl=513.0, premium_received=800.0),
        _open(symbol="PL", option_type="C", option_strike=24.0,
              direction="Sold", option_expiry=_TODAY + timedelta(days=10),
              current_unrealized_pnl=-5079.0, premium_received=420.0),
    ])
    out = build_this_week(open_df, exec_df, today=_TODAY)
    by_sym = {w["symbol"]: w for w in out["watches"]}
    nvda, pl = by_sym["NVDA"], by_sym["PL"]
    assert nvda["leftover"]["pct"] == 37
    assert pl["leftover"]["pct"] == 18
    assert "costs you 37% of the credit" in nvda["prompt"]
    assert "costs you 18% of the credit" in pl["prompt"]
    assert "at 10 DTE instead of expiry" in pl["prompt"]
    assert "37%" not in pl["prompt"]
    assert "18%" not in nvda["prompt"]


def test_this_week_hold_longer_on_short_calls():
    calls = _otm_rolls_at_dte(dte=10, leftover=72.0, premium=400.0)
    puts = pd.DataFrame([
        _exec(symbol=f"P{i}", option_type="P", was_rolled=False,
              dte_at_close=2, premium_received=400.0,
              early_close_vs_expiry_delta=-40.0, expired_worthless=True)
        for i in range(8)
    ])
    exec_df = pd.concat([calls, puts], ignore_index=True)
    open_df = pd.DataFrame([
        _open(symbol="PL", option_type="C", direction="Sold",
              option_expiry=_TODAY + timedelta(days=10),
              current_unrealized_pnl=-5079.0, premium_received=420.0),
    ])
    out = build_this_week(open_df, exec_df, today=_TODAY)
    prompt = out["watches"][0]["prompt"]
    assert "You hold short calls too long" in prompt
    assert "at 10 DTE instead of expiry" in prompt
    assert "costs you 18% of the credit" in prompt
    assert "naked" not in prompt.lower()


def test_this_week_naked_call_hold_too_long_costs_pct():
    """PL-shaped punch: hold-too-long + 10-DTE leftover, named naked
    only because classification says so."""
    calls = _otm_rolls_at_dte(dte=10, leftover=72.0, premium=400.0)
    puts = pd.DataFrame([
        _exec(symbol=f"P{i}", option_type="P", was_rolled=False,
              dte_at_close=2, premium_received=400.0,
              early_close_vs_expiry_delta=-40.0, expired_worthless=True)
        for i in range(8)
    ])
    exec_df = pd.concat([calls, puts], ignore_index=True)
    open_df = pd.DataFrame([
        _open(symbol="PL", option_type="C", direction="Sold",
              option_expiry=_TODAY + timedelta(days=10),
              current_unrealized_pnl=-5079.0, premium_received=420.0),
    ])
    strategies = pd.DataFrame([
        {"tenant_id": "snaptrade:t1", "symbol": "PL", "strategy": "Naked Call"},
    ])
    out = build_this_week(open_df, exec_df, today=_TODAY,
                          strategies_df=strategies)
    prompt = out["watches"][0]["prompt"]
    assert prompt.startswith("Currently −$5,079 with 10 days left.")
    assert "You hold naked calls too long" in prompt
    assert ("an exit at 10 DTE instead of expiry typically costs you "
            "18% of the credit") in prompt
    assert "short call" not in prompt


def test_this_week_covered_call_does_not_say_naked():
    calls = _otm_rolls_at_dte(dte=10, leftover=72.0, premium=400.0)
    open_df = pd.DataFrame([
        _open(symbol="PL", option_type="C", direction="Sold",
              option_expiry=_TODAY + timedelta(days=10),
              current_unrealized_pnl=-200.0, premium_received=420.0),
    ])
    strategies = pd.DataFrame([
        {"tenant_id": "snaptrade:t1", "symbol": "PL",
         "strategy": "Covered Call"},
    ])
    out = build_this_week(open_df, calls, today=_TODAY,
                          strategies_df=strategies)
    prompt = out["watches"][0]["prompt"]
    assert "naked" not in prompt.lower()
    assert "costs you 18% of the credit" in prompt


def test_this_week_mixed_call_labels_stay_short_call():
    """Naked + Covered on the same symbol — don't guess."""
    calls = _otm_rolls_at_dte(dte=10, leftover=72.0, premium=400.0)
    open_df = pd.DataFrame([
        _open(symbol="PL", option_type="C", direction="Sold",
              option_expiry=_TODAY + timedelta(days=10),
              current_unrealized_pnl=-200.0, premium_received=420.0),
    ])
    strategies = pd.DataFrame([
        {"tenant_id": "snaptrade:t1", "symbol": "PL", "strategy": "Naked Call"},
        {"tenant_id": "snaptrade:t1", "symbol": "PL",
         "strategy": "Covered Call"},
    ])
    out = build_this_week(open_df, calls, today=_TODAY,
                          strategies_df=strategies)
    prompt = out["watches"][0]["prompt"]
    assert "naked" not in prompt.lower()
    assert "short call" in prompt or "costs you 18%" in prompt


def test_this_week_put_leftover_is_not_call_leftover():
    """Same DTE, opposite structure — the picker must not mix them."""
    calls = _otm_rolls_at_dte(dte=5, leftover=148.0, premium=400.0)  # 37%
    puts = pd.DataFrame([
        _exec(symbol=f"P{i}", option_type="P", was_rolled=False,
              dte_at_close=5, premium_received=400.0,
              early_close_vs_expiry_delta=-48.0, expired_worthless=True)
        for i in range(8)
    ])  # 12%
    exec_df = pd.concat([calls, puts], ignore_index=True)
    open_df = pd.DataFrame([
        _open(symbol="IWM", option_type="P", option_strike=220.0,
              direction="Sold", option_expiry=_TODAY + timedelta(days=5),
              current_unrealized_pnl=120.0, premium_received=400.0),
    ])
    out = build_this_week(open_df, exec_df, today=_TODAY)
    prompt = out["watches"][0]["prompt"]
    assert out["watches"][0]["leftover"]["pct"] == 12
    assert "costs you 12% of the credit" in prompt
    assert "37%" not in prompt
    assert "short put" in prompt or "cash-secured put" in prompt


def test_this_week_spread_does_not_inherit_call_leftover():
    calls = _otm_rolls_at_dte(dte=5, leftover=148.0, premium=400.0)
    open_df = pd.DataFrame([
        _open(trade_symbol="VICR  260828P00210000", option_strike=210.0,
              direction="Sold", option_expiry=_TODAY + timedelta(days=5)),
        _open(trade_symbol="VICR  260828P00190000", option_strike=190.0,
              direction="Bought", option_expiry=_TODAY + timedelta(days=5),
              premium_received=0.0, premium_paid=-300.0,
              current_unrealized_pnl=-80.0),
    ])
    out = build_this_week(open_df, calls, today=_TODAY)
    prompt = out["watches"][0]["prompt"]
    assert out["watches"][0]["leftover"] is None
    assert "37%" not in prompt
    assert "instead of expiry" not in prompt


def test_this_week_close_earlier_on_puts():
    calls = _otm_rolls_at_dte(dte=10, leftover=72.0, premium=400.0)
    puts = pd.DataFrame([
        _exec(symbol=f"P{i}", option_type="P", was_rolled=False,
              dte_at_close=2, premium_received=400.0,
              early_close_vs_expiry_delta=-12.0, expired_worthless=True)
        for i in range(8)
    ])
    exec_df = pd.concat([calls, puts], ignore_index=True)
    open_df = pd.DataFrame([
        _open(symbol="IWM", option_type="P", direction="Sold",
              option_expiry=_TODAY + timedelta(days=3),
              current_unrealized_pnl=80.0, premium_received=400.0),
    ])
    out = build_this_week(open_df, exec_df, today=_TODAY)
    item = out["watches"][0]
    assert item["insight"] == "close_earlier"
    assert "close short puts earlier" in item["prompt"]
    assert "median 2 DTE vs 10" in item["prompt"]


def test_this_week_expire_habit_at_horizon():
    exec_df = pd.DataFrame([
        _exec(symbol=f"P{i}", option_type="P", was_rolled=False,
              close_type="ExpiredOTM", gradeable_early_close=False,
              dte_at_close=5, expired_worthless=True)
        for i in range(8)
    ])
    open_df = pd.DataFrame([
        _open(symbol="IWM", option_type="P", direction="Sold",
              option_expiry=_TODAY + timedelta(days=5),
              current_unrealized_pnl=90.0, premium_received=400.0),
    ])
    out = build_this_week(open_df, exec_df, today=_TODAY)
    item = out["watches"][0]
    assert item["insight"] == "expire_at_horizon"
    assert "usually let it expire" in item["prompt"]
    assert "short put" in item["prompt"]


def test_this_week_symbol_leftover_beats_book():
    book = _otm_rolls_at_dte(dte=3, leftover=40.0, premium=400.0)  # 10%
    own = pd.DataFrame([
        _exec(symbol="NVDA", option_type="C", was_rolled=True,
              dte_at_close=3, premium_received=400.0,
              early_close_vs_expiry_delta=-160.0, expired_worthless=True)
        for _ in range(8)
    ])  # 40%
    exec_df = pd.concat([book, own], ignore_index=True)
    open_df = pd.DataFrame([
        _open(symbol="NVDA", option_type="C", direction="Sold",
              option_expiry=_TODAY + timedelta(days=3),
              current_unrealized_pnl=200.0, premium_received=800.0),
    ])
    out = build_this_week(open_df, exec_df, today=_TODAY)
    item = out["watches"][0]
    assert item["insight"] == "leftover_symbol"
    assert "On NVDA" in item["prompt"]
    assert "costs you 40% of the credit" in item["prompt"]
    assert "10%" not in item["prompt"]


def test_this_week_picks_different_insights_across_watches():
    """Same picker, four watches, four claims — not two hardcoded stories."""
    near_calls = _otm_rolls_at_dte(dte=3, leftover=148.0, premium=400.0)
    far_calls = _otm_rolls_at_dte(dte=10, leftover=72.0, premium=400.0)
    expired_puts = pd.DataFrame([
        _exec(symbol=f"P{i}", option_type="P", was_rolled=False,
              close_type="ExpiredOTM", gradeable_early_close=False,
              dte_at_close=5, expired_worthless=True)
        for i in range(8)
    ])
    exec_df = pd.concat([near_calls, far_calls, expired_puts],
                        ignore_index=True)
    open_df = pd.DataFrame([
        _open(symbol="NVDA", option_type="C", direction="Sold",
              option_expiry=_TODAY + timedelta(days=3),
              current_unrealized_pnl=513.0, premium_received=800.0),
        _open(symbol="PL", option_type="C", direction="Sold",
              option_expiry=_TODAY + timedelta(days=10),
              current_unrealized_pnl=-5079.0, premium_received=420.0),
        _open(symbol="IWM", option_type="P", direction="Sold",
              option_expiry=_TODAY + timedelta(days=5),
              current_unrealized_pnl=90.0, premium_received=400.0),
        _open(symbol="XYZ", option_type="P", direction="Sold",
              option_expiry=_TODAY + timedelta(days=13),
              current_unrealized_pnl=40.0, premium_received=400.0),
    ])
    out = build_this_week(open_df, exec_df, today=_TODAY)
    by_sym = {w["symbol"]: w for w in out["watches"]}
    kinds = {w["insight"] for w in out["watches"]}
    assert len(out["watches"]) == 4
    assert len(kinds) >= 4
    assert by_sym["NVDA"]["insight"] != by_sym["PL"]["insight"]
    assert by_sym["IWM"]["insight"] != by_sym["XYZ"]["insight"]
    assert "37%" in by_sym["NVDA"]["prompt"]
    assert "18%" in by_sym["PL"]["prompt"] or "too long" in by_sym["PL"]["prompt"]
    assert "37%" not in by_sym["PL"]["prompt"]
    assert "usually let it expire" in by_sym["IWM"]["prompt"]
    assert "rarely held" in by_sym["XYZ"]["prompt"]


def _history_with_last_week(*, last_fills, typical_fills=6, weeks=6):
    """`weeks` prior completed weeks of `typical_fills`, plus last week."""
    rows = []
    for w in range(weeks):
        start = _LAST_MON - timedelta(days=7 * (w + 1))
        for i in range(typical_fills):
            rows.append(_trade(start + timedelta(days=i % 5),
                               symbol=f"W{w}", tsym=f"W{w} {i}"))
    for i in range(last_fills):
        rows.append(_trade(_LAST_MON + timedelta(days=min(i, 4)),
                           symbol="NOW", tsym=f"NOW {i}"))
    return pd.DataFrame(rows)


def test_clock_headline_counts_rows_outside_the_usual_window():
    exec_df = pd.DataFrame([
        _exec(symbol=f"S{i}", was_rolled=True, dte_at_close=3,
              gradeable_early_close=True)
        for i in range(8)
    ])
    open_df = pd.DataFrame([
        _open(symbol="NEAR", trade_symbol="NEAR  260827P00210000",
              option_expiry=_TODAY + timedelta(days=2)),
        _open(symbol="FAR", trade_symbol="FAR   260906P00210000",
              option_expiry=_TODAY + timedelta(days=12)),
    ])
    out = build_this_week(open_df, exec_df, today=_TODAY)
    assert len(out["watches"]) == 2
    assert out["headline"] == (
        "1 of 2 open options is inside your usual roll window."
    )


def test_clock_headline_names_options_past_the_cap():
    rows = [
        _open(symbol=f"S{i}", trade_symbol=f"S{i}   260828P00210000",
              option_expiry=_TODAY + timedelta(days=i + 1))
        for i in range(9)
    ]
    out = build_this_week(pd.DataFrame(rows), None, today=_TODAY)
    assert len(out["watches"]) == 8
    assert out["headline"] == (
        "8 of 9 open options expiring in the next 14 days."
    )


def test_last_week_ignores_reinvested_dividends():
    trades = _history_with_last_week(last_fills=2, typical_fills=6, weeks=6)
    drips = pd.DataFrame([
        _trade(_LAST_MON + timedelta(days=d), symbol="JEPI",
               action="dividend_reinvest", amount=-6.0, tsym="JEPI")
        for d in range(4)
    ])
    mixed = pd.concat([trades, drips], ignore_index=True)
    out = build_last_week(mixed, today=_TODAY)
    fills = next(f for f in out["facts"] if f["label"] == "Fills")
    assert fills["value"] == "2"
    quiet = build_last_week(drips, today=_TODAY)
    assert quiet["activity"]["fills"] == 0


def test_last_week_quiet_is_unlike_when_they_usually_trade():
    assert MIN_BASELINE_WEEKS <= 6
    trades = _history_with_last_week(last_fills=0, typical_fills=6, weeks=6)
    out = build_last_week(trades, today=_TODAY)
    assert out["tone"] == "unlike"
    assert "sat last week" in out["headline"]
    fills = next(f for f in out["facts"] if f["label"] == "Fills")
    assert fills["value"] == "0"


def test_last_week_typical_activity_looks_like_them():
    trades = _history_with_last_week(last_fills=6, typical_fills=6, weeks=6)
    out = build_last_week(trades, today=_TODAY)
    assert out["tone"] == "like"
    assert "looked like you" in out["headline"]
    fills = next(f for f in out["facts"] if f["label"] == "Fills")
    assert fills["value"] == "6"


def test_last_week_counts_a_same_day_roll():
    rows = []
    for w in range(6):
        start = _LAST_MON - timedelta(days=7 * (w + 1))
        rows.append(_trade(start, symbol="AAA", tsym="AAA A"))
    # One roll last Tuesday: BTC + STO different strikes.
    rows.append(_trade(_LAST_MON + timedelta(days=1), symbol="JPM",
                       action="option_buy_to_close", amount=-80.0,
                       tsym="JPM   260821C00300000"))
    rows.append(_trade(_LAST_MON + timedelta(days=1), symbol="JPM",
                       action="option_sell_to_open", amount=120.0,
                       tsym="JPM   260828C00305000"))
    out = build_last_week(pd.DataFrame(rows), today=_TODAY)
    assert out["activity"]["rolls"] == 1
    assert any(f["label"] == "Rolls" and f["value"] == "1" for f in out["facts"])
    assert out["label"] == "Aug 17–23"


def test_last_week_expired_long_is_not_called_a_short_contract():
    day = _LAST_MON + timedelta(days=1)
    expiry = _LAST_MON + timedelta(days=4)
    rows = [
        _trade(day, symbol="XYZ", action="option_buy_to_open", amount=-200.0,
               tsym="XYZ   260821C00100000"),
        _trade(expiry, symbol="XYZ", action="option_expired", amount=0.0,
               tsym="XYZ   260821C00100000"),
    ]
    out = build_last_week(pd.DataFrame(rows), today=_TODAY)
    assert out["activity"]["expired"] == 0
    assert not any(f["label"] == "Expired" for f in out["facts"])


def test_last_week_expired_short_still_counts():
    day = _LAST_MON
    expiry = _LAST_MON + timedelta(days=4)
    rows = [
        _trade(day, symbol="XYZ", action="option_sell_to_open", amount=200.0,
               tsym="XYZ   260821C00100000"),
        _trade(expiry, symbol="XYZ", action="option_expired", amount=0.0,
               tsym="XYZ   260821C00100000"),
    ]
    out = build_last_week(pd.DataFrame(rows), today=_TODAY)
    expired = next(f for f in out["facts"] if f["label"] == "Expired")
    assert out["activity"]["expired"] == 1
    assert expired["value"] == "1"
    assert expired["detail"] == "short contracts that went to expiry last week"


def test_same_day_spread_open_and_close_is_not_a_roll():
    day = _LAST_MON + timedelta(days=1)
    rows = [
        _trade(day, symbol="JPM", action="option_sell_to_open", amount=120.0,
               tsym="JPM   260828C00300000"),
        _trade(day, symbol="JPM", action="option_buy_to_open", amount=-40.0,
               tsym="JPM   260828C00305000"),
        _trade(day, symbol="JPM", action="option_buy_to_close", amount=-50.0,
               tsym="JPM   260828C00300000"),
        _trade(day, symbol="JPM", action="option_sell_to_close", amount=10.0,
               tsym="JPM   260828C00305000"),
    ]
    out = build_last_week(pd.DataFrame(rows), today=_TODAY)
    assert out["activity"]["rolls"] == 0


def test_short_buyback_plus_unrelated_long_buy_is_not_a_roll():
    day = _LAST_MON + timedelta(days=1)
    rows = [
        _trade(day, symbol="JPM", action="option_buy_to_close", amount=-80.0,
               tsym="JPM   260821C00300000"),
        _trade(day, symbol="JPM", action="option_buy_to_open", amount=-90.0,
               tsym="JPM   260828C00310000"),
    ]
    out = build_last_week(pd.DataFrame(rows), today=_TODAY)
    assert out["activity"]["rolls"] == 0


def test_mismatched_contract_size_is_not_a_roll():
    day = _LAST_MON + timedelta(days=1)
    rows = [
        _trade(day, symbol="JPM", action="option_buy_to_close", amount=-80.0,
               tsym="JPM   260821C00300000", quantity=20),
        _trade(day, symbol="JPM", action="option_sell_to_open", amount=120.0,
               tsym="JPM   260828C00305000", quantity=10),
    ]
    out = build_last_week(pd.DataFrame(rows), today=_TODAY)
    assert out["activity"]["rolls"] == 0


def test_last_week_label_names_the_prior_year():
    from app.story_loop import _week_label
    today = date(2026, 1, 6)
    assert _week_label(date(2025, 12, 29), date(2026, 1, 4), today=today) == "Dec 29, 2025–Jan 4"
    assert _week_label(date(2025, 12, 22), date(2025, 12, 28), today=today) == "Dec 22–28, 2025"
    assert _week_label(date(2026, 10, 19), date(2026, 10, 25), today=date(2026, 10, 27)) == "Oct 19–25"
    out = build_last_week(
        pd.DataFrame([_trade(date(2025, 12, 30))]), today=today)
    assert out["label"] == "Dec 29, 2025–Jan 4"


def test_compose_story_loop_none_when_empty():
    assert compose_story_loop(pd.DataFrame(), pd.DataFrame(),
                              today=_TODAY) is None


def test_compose_story_loop_returns_both_cards():
    open_df = pd.DataFrame([_open()])
    trades = _history_with_last_week(last_fills=4, typical_fills=4, weeks=5)
    out = compose_story_loop(trades, open_df, _habit_rolls(), today=_TODAY)
    assert out["this_week"]["watches"]
    assert out["last_week"]["facts"]


def test_story_query_batch_includes_open_options():
    from app.trader_story import story_query_batch
    batch = story_query_batch(["snaptrade:t1"])
    assert "story_open_options" in batch
    assert "int_option_contracts" in batch["story_open_options"]
    assert "tenant_id" in batch["story_open_options"]
    assert "story_open_strategies" in batch
    assert "positions_summary" in batch["story_open_strategies"]
    assert "tenant_id" in batch["story_open_strategies"]


def test_template_never_uses_this_week_items():
    """Jinja2 prefers attributes over keys. `this_week.items` is
    dict.items(), not the watch list — that 500'd /story in prod."""
    from pathlib import Path
    html = (Path(__file__).resolve().parents[1]
            / "app" / "templates" / "trader_story.html").read_text()
    assert "this_week.items" not in html
    assert "this_week.watches" in html
    assert "On the clock" in html
    assert "Last week" in html
    assert "trader-story-loop" in html or "ts-loop-kicker" in html


def test_jinja_items_attr_is_the_dict_method():
    """Reproduce the /story 500. Jinja prefers attributes over keys, so
    `this_week.items` is dict.items the method — not iterable. The
    `{% if this_week.items %}` is also always true (a method is truthy),
    so the for-loop 500s even when the watch list is empty."""
    from jinja2 import Environment
    env = Environment()
    this_week = {
        "headline": "1 open option",
        "sub": "A question, not a recommendation.",
        "items": [{"symbol": "FN", "days_left": 3, "prompt": "p",
                   "structure": None}],
        "watches": [{"symbol": "FN", "days_left": 3, "prompt": "p",
                     "structure": None}],
    }
    gate = env.from_string(
        "{% if this_week.items %}entered{% endif %}"
    )
    assert gate.render(this_week={"items": []}) == "entered"
    empty_ok = env.from_string(
        "{% if this_week.watches %}entered{% endif %}"
    )
    assert empty_ok.render(this_week={"watches": []}) == ""
    bad = env.from_string(
        "{% for w in this_week.items %}{{ w.symbol }}{% endfor %}"
    )
    try:
        bad.render(this_week=this_week)
        raise AssertionError("expected Jinja to fail on dict.items()")
    except TypeError as exc:
        assert "not iterable" in str(exc)
    good = env.from_string(
        "{% for w in this_week.watches %}{{ w.symbol }}{% endfor %}"
    )
    assert good.render(this_week=this_week) == "FN"
