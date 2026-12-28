"""Position story engine (app/position_story.py).

Pins the semantic maneuver detection — rolls, wheels, defined-risk
structures (iron condor / vertical / strangle), covered calls, kept
premium, scale-in/out — and the interlude narration built from the
daily-mark chart series. All synthetic frames; no BigQuery.
"""

from datetime import date

import pandas as pd

from app.position_story import build_position_story, parse_occ


def _trades(rows):
    """rows: date/action/type/symbol/qty/price/amount[/account/tenant_id]."""
    return pd.DataFrame([
        {
            "trade_date": r[0], "action": r[1], "instrument_type": r[2],
            "trade_symbol": r[3], "quantity": r[4], "price": r[5],
            "amount": r[6], "account": r[7] if len(r) > 7 else "Schwab",
            "tenant_id": r[8] if len(r) > 8 else None,
        }
        for r in rows
    ])


def _headlines(items):
    out = []
    for it in items:
        if it["type"] == "day":
            out.extend(it["headlines"])
    return " | ".join(out)


def test_parse_occ():
    occ = parse_occ("RKLB 250117C00037000")
    assert occ == {"expiry": date(2025, 1, 17), "option_type": "call", "strike": 37.0}
    assert parse_occ("RKLB") is None
    assert parse_occ(None) is None
    assert parse_occ("BRK B 250117P00300500")["strike"] == 300.5
    # Warehouse canonical form has no space before the date block.
    compact = parse_occ("SPXW251022C06700000")
    assert compact["expiry"] == date(2025, 10, 22)
    assert compact["option_type"] == "call"
    assert compact["strike"] == 6700.0
    equity = parse_occ("AAPL260117C00200000")
    assert equity["expiry"] == date(2026, 1, 17)
    assert equity["strike"] == 200.0
    # Schwab long form (demo seed, before stg_history canonicalizes it).
    long_form = parse_occ("NVDA 09/18/2026 220 C")
    assert long_form == {
        "expiry": date(2026, 9, 18), "option_type": "call", "strike": 220.0,
    }
    assert parse_occ("NVDA 09/18/2026 200 P")["option_type"] == "put"


def test_posted_expiry_settlement_is_not_a_roll():
    """A buy-to-close dated after its own expiry is a settlement, not a roll."""
    df = _trades([
        (date(2026, 10, 1), "option_sell_to_open", "Call",
         "SPXW  261001C07650000", 10, 7.77, 7757.78),
        (date(2026, 10, 2), "option_buy_to_close", "Call",
         "SPXW  261001C07650000", 10, 16.45, -16450.0),
        (date(2026, 10, 2), "option_sell_to_open", "Call",
         "SPXW  261002C07730000", 20, 6.85, 13675.56),
    ])
    df.loc[df["action"] == "option_buy_to_close", "description"] = (
        "CALL S & P 500 INDEX $7650 EXP 10/01/26 as of 10/01/2026"
    )
    items, _, stats = build_position_story(df, None)
    text = _headlines(items)
    assert "Rolled" not in text
    assert stats["rolls"] == 0


def test_spread_wing_close_is_not_a_directional_result():
    """A named spread's long is a hedge. Only the standalone long counts."""
    df = _trades([
        (date(2025, 1, 2), "option_sell_to_open", "Call",
         "RKLB 250117C00037000", 1, 5.0, 500.0),
        (date(2025, 1, 2), "option_buy_to_open", "Call",
         "RKLB 250117C00040000", 1, 2.0, -200.0),
        (date(2025, 1, 2), "option_buy_to_open", "Call",
         "RKLB 250221C00045000", 1, 3.0, -300.0),
        (date(2025, 1, 10), "option_sell_to_close", "Call",
         "RKLB 250117C00040000", 1, 0.5, 50.0),
        (date(2025, 1, 10), "option_sell_to_close", "Call",
         "RKLB 250221C00045000", 1, 8.0, 800.0),
    ])
    _, _, stats = build_position_story(df, None)
    # Wing: paid 200, received 50. Standalone: paid 300, received 800.
    assert stats["long_opens"] == 1
    assert stats["long_wins"] == 1
    assert stats["long_losses"] == 0
    assert stats["long_win_total"] == 500
    assert stats["long_loss_total"] == 0


def test_long_strangle_stays_directional_in_the_profile_stats():
    """Two bought legs are directional risk, not protective spread wings."""
    df = _trades([
        (date(2025, 1, 2), "option_buy_to_open", "Call",
         "RKLB 250117C00040000", 1, 2.0, -200.0),
        (date(2025, 1, 2), "option_buy_to_open", "Put",
         "RKLB 250117P00035000", 1, 3.0, -300.0),
        (date(2025, 1, 10), "option_sell_to_close", "Call",
         "RKLB 250117C00040000", 1, 4.0, 400.0),
        (date(2025, 1, 10), "option_sell_to_close", "Put",
         "RKLB 250117P00035000", 1, 1.0, 100.0),
    ])
    _, _, stats = build_position_story(df, None)

    assert stats["long_opens"] == 2
    assert stats["long_risk"] == 500
    assert stats["long_wins"] == 1
    assert stats["long_losses"] == 1
    assert stats["long_win_total"] == 200
    assert stats["long_loss_total"] == 200

    from app.trader_story import classify_style
    assert classify_style(stats) == "directional"


def test_income_net_includes_a_defined_risk_wing():
    """The net tile must not report only the profitable short leg."""
    df = _trades([
        (date(2025, 1, 2), "option_sell_to_open", "Call",
         "RKLB 250117C00037000", 1, 5.0, 500.0),
        (date(2025, 1, 2), "option_buy_to_open", "Call",
         "RKLB 250117C00040000", 1, 4.5, -450.0),
        (date(2025, 1, 10), "option_buy_to_close", "Call",
         "RKLB 250117C00037000", 1, 4.0, -400.0),
        (date(2025, 1, 17), "option_expired", "Call",
         "RKLB 250117C00040000", 1, None, 0.0),
    ])
    _, _, stats = build_position_story(df, None)

    assert stats["premium_collected"] == 500
    assert stats["income_net"] == -350
    assert stats["closed_shorts"] == 1
    assert stats["income_short_contracts"] == 1


def test_income_net_tile_keeps_its_place_when_the_net_is_small():
    from app.position_story import _new_stats, _story_tiles

    stats = _new_stats()
    stats["premium_collected"] = 5000
    stats["income_net"] = 40
    stats["closed_shorts"] = 2
    stats["income_short_contracts"] = 2
    stats["covered_calls"] = 2
    stats["dividend_total"] = 3000
    stats["long_opens"] = 1
    stats["long_risk"] = 4000
    labels = [tile["label"] for tile in _story_tiles(stats)]
    assert "Income, net" in labels


def test_same_day_expiry_is_not_a_roll():
    df = _trades([
        (date(2026, 3, 2), "option_buy_to_open", "Call",
         "SPXW260302C06000000", 1, 2.0, -200.0),
        (date(2026, 3, 2), "option_sell_to_close", "Call",
         "SPXW260302C06000000", 1, 3.0, 300.0),
        (date(2026, 3, 2), "option_buy_to_open", "Call",
         "SPXW260302C06010000", 1, 1.0, -100.0),
        (date(2026, 3, 3), "option_buy_to_open", "Call",
         "SPXW260303C06000000", 1, 1.5, -150.0),
    ])
    items, _, stats = build_position_story(df, None)
    assert stats["rolls"] == 0
    assert "Rolled" not in _headlines(items)
    from pathlib import Path
    rolls = Path("dbt/models/intermediate/int_option_rolls.sql").read_text()
    assert "old_open_date is distinct from c.old_expiry" in rolls
    assert "new_open_date is distinct from o.new_expiry" in rolls


def test_roll_up_and_out_detected():
    df = _trades([
        (date(2024, 11, 1), "option_sell_to_open", "Call", "RKLB 241115C00011000", 1, 0.52, 52.0),
        (date(2024, 11, 12), "option_buy_to_close", "Call", "RKLB 241115C00011000", 1, 2.10, -210.0),
        (date(2024, 11, 12), "option_sell_to_open", "Call", "RKLB 241220C00013000", 1, 2.80, 280.0),
    ])
    items, markers, stats = build_position_story(df, None)
    text = _headlines(items)
    assert "Rolled the short $11 call up and out" in text
    assert "$11 Nov 15 → $13 Dec 20" in text
    assert "collecting a net $70 credit" in text
    # The roll day is one chapter with one headline, not two fills narrated
    # separately.
    roll_day = [i for i in items if i["type"] == "day" and i["date_iso"] == "2024-11-12"][0]
    assert len(roll_day["headlines"]) == 1
    assert len(roll_day["events"]) == 2  # raw fills still listed underneath


def test_roll_into_spread_does_not_apply_replacement_short_twice():
    """The replacement short is both a roll leg and a possible spread leg.

    Its credit and state belong to the roll once. The long wing remains a
    separate fill because the tape has no order id proving one combined order.
    """
    df = _trades([
        (date(2024, 11, 1), "option_sell_to_open", "Call",
         "RKLB 241115C00011000", 1, 1.00, 100.0),
        (date(2024, 11, 12), "option_buy_to_close", "Call",
         "RKLB 241115C00011000", 1, 1.50, -150.0),
        (date(2024, 11, 12), "option_sell_to_open", "Call",
         "RKLB 241220C00013000", 1, 3.00, 300.0),
        (date(2024, 11, 12), "option_buy_to_open", "Call",
         "RKLB 241220C00015000", 1, 1.00, -100.0),
    ])

    items, markers, stats = build_position_story(df, None)
    text = _headlines(items)
    roll_day = next(marker for marker in markers if marker["d"] == "2024-11-12")

    assert stats["rolls"] == 1
    assert stats["premium_collected"] == 400.0
    assert stats["long_risk"] == 100.0
    assert "Rolled the short $11 call up and out" in text
    assert "Bought 1 contract of the $15 call" in text
    assert "Opened a call spread" not in text
    assert [tip["amt"] for tip in roll_day["tips"]] == ["+$150", "−$100"]
    assert not any("spread" in tip["label"].lower() for tip in roll_day["tips"])


def test_legged_wing_before_roll_keeps_its_own_cash_and_narrative():
    """A wing bought first must not disappear into the later roll."""
    df = _trades([
        (date(2024, 11, 1), "option_sell_to_open", "Call",
         "RKLB 241115C00011000", 1, 1.00, 100.0),
        (date(2024, 11, 11), "option_buy_to_open", "Call",
         "RKLB 241220C00015000", 1, 1.00, -100.0),
        (date(2024, 11, 12), "option_buy_to_close", "Call",
         "RKLB 241115C00011000", 1, 1.50, -150.0),
        (date(2024, 11, 12), "option_sell_to_open", "Call",
         "RKLB 241220C00013000", 1, 3.00, 300.0),
    ])

    items, markers, stats = build_position_story(df, None)
    text = _headlines(items)
    tips_by_day = {
        marker["d"]: marker["tips"]
        for marker in markers
    }

    assert stats["premium_collected"] == 400.0
    assert stats["long_risk"] == 100.0
    assert "Bought 1 contract of the $15 call" in text
    assert "Rolled the short $11 call up and out" in text
    assert "Opened a call spread" not in text
    assert [tip["amt"] for tip in tips_by_day["2024-11-11"]] == ["−$100"]
    assert [tip["amt"] for tip in tips_by_day["2024-11-12"]] == ["+$150"]


def test_wheel_full_cycle_narrated():
    df = _trades([
        # No shares -> short put = wheel opening.
        (date(2024, 6, 3), "option_sell_to_open", "Put", "F 240621P00012000", 1, 0.60, 60.0),
        # Assigned: option row + mechanical equity fill at the strike.
        (date(2024, 6, 21), "option_assigned", "Put", "F 240621P00012000", 1, None, 0.0),
        (date(2024, 6, 21), "equity_buy", "Equity", "F", 100, 12.0, -1200.0),
        # Covered call against the assigned shares.
        (date(2024, 6, 24), "option_sell_to_open", "Call", "F 240719C00013000", 1, 0.45, 45.0),
        # Called away: option row + mechanical equity sell.
        (date(2024, 7, 19), "option_assigned", "Call", "F 240719C00013000", 1, None, 0.0),
        (date(2024, 7, 19), "equity_sell", "Equity", "F", 100, 13.0, 1300.0),
    ])
    items, _, _stats = build_position_story(df, None)
    text = _headlines(items)
    assert "Opened a wheel" not in text
    assert "Sold 1 contract of the $12 put" in text
    assert "starting a wheel" in text
    assert "lowers your effective cost basis" in text
    assert "$60 of premium already collected" in text
    assert "covered call" in text
    assert "called away at $13" in text
    assert "Wheel complete: $105 of premium collected" in text
    # The mechanical equity fills are swallowed by the assignment sentences.
    assert "Started the stock position" not in text
    assert "Sold the last" not in text


def test_iron_condor_open_is_not_a_wheel():
    """DAL-shaped tape: four same-expiry wings. Strategy Breakdown
    correctly says Iron Condor; the review must not call the short put
    a wheel (it used to, because any STO put with <100 shares got that
    lead-in)."""
    df = _trades([
        (date(2026, 7, 8), "option_buy_to_open", "Call",
         "DAL 260717C00095000", 10, 0.82, -817.0),
        (date(2026, 7, 8), "option_buy_to_open", "Put",
         "DAL 260717P00083000", 10, 1.75, -1747.0),
        (date(2026, 7, 8), "option_sell_to_open", "Call",
         "DAL 260717C00093000", 10, 1.14, 1143.0),
        (date(2026, 7, 8), "option_sell_to_open", "Put",
         "DAL 260717P00086000", 10, 2.90, 2903.0),
        (date(2026, 7, 10), "option_sell_to_close", "Call",
         "DAL 260717C00095000", 10, 0.40, 400.0),
        (date(2026, 7, 10), "option_sell_to_close", "Put",
         "DAL 260717P00083000", 10, 0.80, 800.0),
        (date(2026, 7, 10), "option_buy_to_close", "Call",
         "DAL 260717C00093000", 10, 0.50, -500.0),
        (date(2026, 7, 10), "option_buy_to_close", "Put",
         "DAL 260717P00086000", 10, 1.20, -1200.0),
    ])
    items, _, stats = build_position_story(df, None)
    text = _headlines(items)
    assert "Opened a wheel" not in text
    assert "bullish" not in text
    assert "bearish" not in text
    assert "Opened an iron condor, 10 contracts expiring Jul 17" in text
    assert "$86 put / $93 call" in text
    assert "$83 / $95 wings" in text
    open_day = [i for i in items if i["type"] == "day"
                and i["date_iso"] == "2026-07-08"][0]
    assert len(open_day["headlines"]) == 1
    assert stats["wheels_opened"] == 0


def test_put_spread_open_is_not_a_wheel():
    df = _trades([
        (date(2024, 6, 3), "option_sell_to_open", "Put",
         "F 240621P00012000", 1, 0.60, 60.0),
        (date(2024, 6, 3), "option_buy_to_open", "Put",
         "F 240621P00011000", 1, 0.25, -25.0),
    ])
    items, _, stats = build_position_story(df, None)
    text = _headlines(items)
    assert "Opened a wheel" not in text
    assert "Opened a put spread, 1 contract expiring Jun 21" in text
    assert stats["wheels_opened"] == 0


def test_short_strangle_open_is_not_a_wheel():
    df = _trades([
        (date(2024, 6, 3), "option_sell_to_open", "Put",
         "F 240621P00012000", 1, 0.60, 60.0),
        (date(2024, 6, 3), "option_sell_to_open", "Call",
         "F 240621C00014000", 1, 0.45, 45.0),
    ])
    items, _, stats = build_position_story(df, None)
    text = _headlines(items)
    assert "Opened a wheel" not in text
    assert "Opened a short strangle, 1 contract expiring Jun 21" in text
    assert "$12 put / $14 call" in text
    assert stats["wheels_opened"] == 0


def test_iron_condor_legged_in_over_two_days_is_not_a_wheel():
    """Classification window is ±7d; the review must name the condor when
    the last wing lands, not call the first day's short put a wheel."""
    df = _trades([
        (date(2026, 7, 8), "option_sell_to_open", "Put",
         "DAL 260717P00086000", 10, 2.90, 2903.0),
        (date(2026, 7, 10), "option_buy_to_open", "Call",
         "DAL 260717C00095000", 10, 0.82, -817.0),
        (date(2026, 7, 10), "option_buy_to_open", "Put",
         "DAL 260717P00083000", 10, 1.75, -1747.0),
        (date(2026, 7, 10), "option_sell_to_open", "Call",
         "DAL 260717C00093000", 10, 1.14, 1143.0),
    ])
    items, _, stats = build_position_story(df, None)
    text = _headlines(items)
    assert "Opened a wheel" not in text
    assert "starting a wheel" not in text
    assert "Opened an iron condor over 2 sessions, 10 contracts expiring Jul 17" in text
    complete = [i for i in items if i["type"] == "day"
                and i["date_iso"] == "2026-07-10"][0]
    assert any("iron condor" in h for h in complete["headlines"])
    assert stats["wheels_opened"] == 0


def test_put_spread_legged_in_over_two_days():
    df = _trades([
        (date(2024, 6, 3), "option_sell_to_open", "Put",
         "F 240621P00012000", 1, 0.60, 60.0),
        (date(2024, 6, 5), "option_buy_to_open", "Put",
         "F 240621P00011000", 1, 0.25, -25.0),
    ])
    items, _, stats = build_position_story(df, None)
    text = _headlines(items)
    assert "Opened a wheel" not in text
    assert "Opened a put spread over 2 sessions, 1 contract expiring Jun 21" in text
    assert stats["wheels_opened"] == 0


def test_sequential_compact_occ_trades_are_not_grouped_as_a_spread():
    """A closed covered call cannot become a spread with a later long call."""
    df = _trades([
        (date(2026, 1, 2), "equity_buy", "Equity",
         "XYZ", 100, 100.0, -10000.0),
        (date(2026, 1, 2), "option_sell_to_open", "Call",
         "XYZ260116C00110000", 1, 2.0, 200.0),
        (date(2026, 1, 5), "option_buy_to_close", "Call",
         "XYZ260116C00110000", 1, 0.5, -50.0),
        (date(2026, 1, 7), "option_buy_to_open", "Call",
         "XYZ260116C00120000", 1, 1.5, -150.0),
    ])

    items, markers, stats = build_position_story(df, None)
    text = _headlines(items)
    tips = {
        marker["d"]: [tip["label"] for tip in marker["tips"]]
        for marker in markers
    }

    assert "Opened a call spread" not in text
    assert "covered call" in text
    assert "Bought 1 contract of the $120 call" in text
    assert tips["2026-01-02"][-1] == "Sold 1 × $110C · Jan 16"
    assert tips["2026-01-07"] == ["Bought 1 × $120C · Jan 16"]
    assert stats["covered_calls"] == 1
    assert stats["short_calls"] == 0


def test_same_day_close_still_allows_a_real_legged_spread():
    """The fill tape has no clock, so a close on the completion day stays grouped."""
    df = _trades([
        (date(2024, 6, 3), "option_sell_to_open", "Put",
         "F 240621P00012000", 1, 0.60, 60.0),
        (date(2024, 6, 5), "option_buy_to_open", "Put",
         "F 240621P00011000", 1, 0.25, -25.0),
        (date(2024, 6, 5), "option_buy_to_close", "Put",
         "F 240621P00012000", 1, 0.10, -10.0),
    ])
    text = _headlines(build_position_story(df, None)[0])
    assert "Opened a put spread over 2 sessions, 1 contract expiring Jun 21" in text


def test_mismatched_open_sizes_are_not_a_spread():
    df = _trades([
        (date(2024, 6, 3), "option_sell_to_open", "Call",
         "F 240621C00012000", 2, 1.00, 200.0),
        (date(2024, 6, 3), "option_buy_to_open", "Call",
         "F 240621C00013000", 1, 0.40, -40.0),
    ])
    text = _headlines(build_position_story(df, None)[0])
    assert "spread" not in text
    assert "Sold 2 contracts of the $12 call" in text
    assert "Bought 1 contract of the $13 call" in text


def test_uneven_wings_are_two_spreads_not_one_condor():
    df = _trades([
        (date(2026, 7, 8), "option_sell_to_open", "Put",
         "DAL 260717P00090000", 2, 1.0, 200.0),
        (date(2026, 7, 8), "option_buy_to_open", "Put",
         "DAL 260717P00085000", 2, 0.4, -80.0),
        (date(2026, 7, 10), "option_sell_to_open", "Call",
         "DAL 260717C00093000", 1, 1.14, 114.0),
        (date(2026, 7, 10), "option_buy_to_open", "Call",
         "DAL 260717C00098000", 1, 0.4, -40.0),
    ])
    text = _headlines(build_position_story(df, None)[0])
    assert "iron condor" not in text
    assert "put spread" in text
    assert "call spread" in text


def test_structure_not_grouped_beyond_seven_days():
    df = _trades([
        (date(2024, 6, 3), "option_sell_to_open", "Put",
         "F 240621P00012000", 1, 0.60, 60.0),
        (date(2024, 6, 11), "option_buy_to_open", "Put",
         "F 240621P00011000", 1, 0.25, -25.0),
    ])
    items, _, stats = build_position_story(df, None)
    text = _headlines(items)
    assert "Opened a put spread" not in text
    assert "Sold 1 contract of the $12 put" in text
    assert stats["wheels_opened"] == 0
    df = _trades([
        (date(2024, 3, 1), "option_sell_to_open", "Put", "T 240315P00016000", 2, 1.15, 230.0),
        (date(2024, 3, 15), "option_expired", "Put", "T 240315P00016000", 2, None, 0.0),
    ])
    items, _, _stats = build_position_story(df, None)
    text = _headlines(items)
    assert "expired worthless" in text
    assert "kept the full $230 premium" in text
    assert "Opened a wheel" not in text
    assert "starting a wheel" not in text
    assert _stats["wheels_opened"] == 0


def test_long_option_expiry_loses_premium():
    df = _trades([
        (date(2024, 3, 1), "option_buy_to_open", "Call", "T 240315C00020000", 1, 0.80, -80.0),
        (date(2024, 3, 15), "option_expired", "Call", "T 240315C00020000", 1, None, 0.0),
    ])
    items, _, _stats = build_position_story(df, None)
    text = _headlines(items)
    assert "$80 at risk (bullish)" in text
    assert "$80 paid for it was lost" in text


def test_equity_lifecycle_phrasing():
    df = _trades([
        (date(2024, 1, 2), "equity_buy", "Equity", "AAPL", 100, 10.37, -1037.0),
        (date(2024, 1, 9), "equity_buy", "Equity", "AAPL", 50, 11.00, -550.0),
        (date(2024, 1, 16), "equity_sell", "Equity", "AAPL", 50, 13.50, 675.0),
        (date(2024, 1, 23), "equity_sell", "Equity", "AAPL", 100, 14.00, 1400.0),
    ])
    items, _, _stats = build_position_story(df, None)
    text = _headlines(items)
    assert "Started the stock position: 100 shares at $10.37" in text
    assert "Added 50 shares at $11.00 — now holding 150" in text
    assert "Trimmed 50 shares at $13.50 — 100 remaining" in text
    assert "Sold the last 100 shares at $14.00 — stock position closed" in text


def test_dividends_and_marker_alignment():
    df = _trades([
        (date(2024, 5, 1), "equity_buy", "Equity", "JEPI", 200, 55.0, -11000.0),
    ])
    div = pd.DataFrame([
        {"trade_date": "2024-06-03", "amount": 54.12},
    ])
    items, markers, stats = build_position_story(df, div)
    text = _headlines(items)
    assert "Collected $54.12 in dividends" in text
    days = [i for i in items if i["type"] == "day"]
    assert [d["date_iso"] for d in days] == ["2024-05-01", "2024-06-03"]
    assert [m["d"] for m in markers] == ["2024-05-01", "2024-06-03"]
    assert all(m["t"] for m in markers)  # tooltips lead with the headlines
    assert days[1]["kind"] == "income"


def test_interlude_from_daily_marks():
    df = _trades([
        (date(2024, 1, 2), "option_sell_to_open", "Call", "X 240315C00020000", 1, 3.00, 300.0),
        (date(2024, 2, 20), "option_buy_to_close", "Call", "X 240315C00020000", 1, 0.50, -50.0),
    ])
    # Daily chart: options decay steadily in the seller's favor.
    dates = [f"2024-01-{d:02d}" for d in range(2, 32)] + [f"2024-02-{d:02d}" for d in range(1, 21)]
    n = len(dates)
    total = [round(i * 300.0 / (n - 1), 2) for i in range(n)]
    chart = {"dates": dates, "total": total, "options": total, "underlying_price": []}
    items, _, _stats = build_position_story(df, None, chart)
    interludes = [i for i in items if i["type"] == "interlude"]
    assert len(interludes) == 1
    assert "time decay added" in interludes[0]["text"]
    assert "no trades placed" in interludes[0]["text"]
    # Interlude sits between the two trade days.
    kinds = [i["type"] for i in items]
    assert kinds == ["day", "interlude", "day"]


def test_no_interlude_for_small_moves_or_short_gaps():
    df = _trades([
        (date(2024, 1, 2), "equity_buy", "Equity", "X", 10, 10.0, -100.0),
        (date(2024, 1, 10), "equity_sell", "Equity", "X", 10, 11.0, 110.0),
    ])
    dates = [f"2024-01-{d:02d}" for d in range(2, 11)]
    chart = {"dates": dates, "total": [0, 1, 2, 3, 4, 5, 6, 7, 8], "options": [], "underlying_price": []}
    items, _, _stats = build_position_story(df, None, chart)
    assert all(i["type"] == "day" for i in items)


def test_multi_account_sentences_are_tagged():
    df = _trades([
        (date(2024, 1, 2), "equity_buy", "Equity", "X", 10, 10.0, -100.0, "Cameron 401k"),
        (date(2024, 1, 3), "equity_buy", "Equity", "X", 10, 10.0, -100.0, "Sara IRA"),
    ])
    items, _, _stats = build_position_story(df, None)
    text = _headlines(items)
    assert "— Cameron 401k." in text
    assert "— Sara IRA." in text


def test_colliding_schwab_labels_use_tenant_nicknames():
    """SnapTrade ships every Schwab tenant as 'Schwab Account'. The review
    must tag sentences with the disambiguated nickname, not that base label."""
    label = "Schwab Account"
    df = _trades([
        (date(2024, 6, 10), "option_buy_to_open", "Call",
         "X 240719C00124000", 5, 6.45, -3228.30, label, "snaptrade:cam"),
        (date(2024, 7, 8), "option_sell_to_close", "Call",
         "X 240719C00124000", 5, 6.77, 3386.60, label, "snaptrade:cam"),
        (date(2024, 8, 15), "option_buy_to_open", "Call",
         "X 240920C00130000", 2, 4.10, -820.0, label, "snaptrade:emm"),
    ])
    items, _, _stats = build_position_story(df, None, label_map={
        "snaptrade:cam": "Cameron Investment",
        "snaptrade:emm": "Emmory",
    })
    text = _headlines(items)
    assert "— Cameron Investment." in text
    assert "— Emmory." in text
    assert "— Schwab Account." not in text


def test_colliding_account_labels_keep_tenant_state_separate():
    label = "Schwab Account"
    tenant_a = "snaptrade:tenant-a"
    tenant_b = "snaptrade:tenant-b"
    df = _trades([
        # Tenant A owns the shares and writes one genuinely covered call.
        (date(2024, 1, 2), "equity_buy", "Equity", "X", 100, 10.0, -1000.0, label, tenant_a),
        (date(2024, 1, 3), "option_sell_to_open", "Call", "X 240216C00011000", 1, 0.50, 50.0, label, tenant_a),
        # Closing A while opening B on the same day is not a roll: these are
        # different physical accounts despite their identical broker labels.
        (date(2024, 2, 1), "option_buy_to_close", "Call", "X 240216C00011000", 1, 0.80, -80.0, label, tenant_a),
        (date(2024, 2, 1), "option_sell_to_open", "Call", "X 240419C00013000", 1, 1.10, 110.0, label, tenant_b),
        # Tenant B still owns no shares, so another call there is also naked.
        (date(2024, 2, 2), "option_sell_to_open", "Call", "X 240419C00014000", 1, 0.60, 60.0, label, tenant_b),
    ])

    _, _, stats = build_position_story(df, None)

    assert stats["rolls"] == 0
    assert stats["covered_calls"] == 1


def test_break_interlude_for_long_flat_gap():
    df = _trades([
        (date(2024, 1, 2), "equity_buy", "Equity", "X", 100, 10.0, -1000.0),
        (date(2024, 2, 1), "equity_sell", "Equity", "X", 100, 12.0, 1200.0),
        # 8 months flat, then re-entry.
        (date(2024, 10, 1), "equity_buy", "Equity", "X", 50, 15.0, -750.0),
    ])
    items, _, _stats = build_position_story(df, None)
    interludes = [i for i in items if i["type"] == "interlude"]
    assert len(interludes) == 1
    assert "fully out of the position" in interludes[0]["text"]
    assert "October 2024" in interludes[0]["text"]


def test_no_break_interlude_while_position_open():
    df = _trades([
        (date(2024, 1, 2), "equity_buy", "Equity", "X", 100, 10.0, -1000.0),
        # Long silence but still holding: not a "walked away" break.
        (date(2024, 10, 1), "equity_sell", "Equity", "X", 100, 15.0, 1500.0),
    ])
    items, _, _stats = build_position_story(df, None)
    assert all(i["type"] == "day" for i in items)


def test_split_is_narrated_and_fixes_share_units():
    df = _trades([
        # 100 pre-split shares, then a 3:1 split, then sell 300 post-split.
        (date(2024, 9, 2), "equity_buy", "Equity", "SCHD", 100, 82.38, -8238.0),
        (date(2024, 11, 1), "equity_sell", "Equity", "SCHD", 300, 28.33, 8499.0),
    ])
    splits = pd.DataFrame([
        {"symbol": "SCHD", "split_date": "2024-10-10", "split_ratio": 3.0},
    ])
    items, markers, stats = build_position_story(df, None, splits_df=splits)
    text = _headlines(items)
    assert "3-for-1 split: your 100 shares became 300" in text
    # Post-split sell of 300 closes the position — NOT an oversell.
    assert "more than you held" not in text
    assert "Sold the last 300 shares" in text
    # The split is its own chapter with a chart marker.
    split_days = [i for i in items if i["type"] == "day" and i["date_iso"] == "2024-10-10"]
    assert len(split_days) == 1 and split_days[0]["kind"] == "lifecycle"
    assert any(m["d"] == "2024-10-10" for m in markers)


def test_filtered_post_split_story_replays_prior_state_silently():
    full_history = _trades([
        # Full context has the pre-split open; the filtered story does not.
        (date(2024, 9, 2), "equity_buy", "Equity", "SCHD", 100, 82.38, -8238.0),
        (date(2024, 10, 15), "equity_sell", "Equity", "SCHD", 300, 28.33, 8499.0),
    ])
    visible = full_history[full_history["trade_date"] >= date(2024, 10, 15)]
    splits = pd.DataFrame([
        {"symbol": "SCHD", "split_date": "2024-10-10", "split_ratio": 3.0},
    ])

    items, markers, stats = build_position_story(
        visible,
        None,
        splits_df=splits,
        seed_trades_df=full_history,
    )
    text = _headlines(items)

    assert "Sold the last 300 shares" in text
    assert "more than you held" not in text
    # Prior buy + split establish state only; the filtered story stays one
    # chapter and does not claim the hidden split as a visible maneuver.
    assert stats["chapters"] == 1
    assert stats["stock_opens"] == 0
    assert stats["splits"] == 0
    assert [m["d"] for m in markers] == ["2024-10-15"]


def test_filtered_non_split_story_replays_prior_state_without_unit_change():
    full_history = _trades([
        (date(2024, 1, 2), "equity_buy", "Equity", "JEPI", 100, 55.0, -5500.0),
        (date(2024, 2, 2), "equity_sell", "Equity", "JEPI", 100, 56.0, 5600.0),
    ])
    visible = full_history[full_history["trade_date"] >= date(2024, 2, 1)]

    items, _, stats = build_position_story(
        visible,
        None,
        seed_trades_df=full_history,
    )

    assert "Sold the last 100 shares" in _headlines(items)
    assert stats["chapters"] == 1
    assert stats["splits"] == 0


def test_split_while_flat_is_silent():
    df = _trades([
        (date(2024, 9, 2), "equity_buy", "Equity", "X", 100, 10.0, -1000.0),
        (date(2024, 9, 20), "equity_sell", "Equity", "X", 100, 11.0, 1100.0),
        (date(2024, 12, 1), "equity_buy", "Equity", "X", 50, 4.0, -200.0),
    ])
    splits = pd.DataFrame([
        {"symbol": "X", "split_date": "2024-10-15", "split_ratio": 3.0},
    ])
    items, _, _stats = build_position_story(df, None, splits_df=splits)
    assert "split" not in _headlines(items)
    assert all(i["date_iso"] != "2024-10-15" for i in items if i["type"] == "day")


def test_drip_fills_aggregate_to_one_sentence():
    df = _trades([
        (date(2024, 5, 1), "equity_buy", "Equity", "SCHD", 100, 80.0, -8000.0),
        # Broker ships a 0-qty stub plus the real fractional fill.
        (date(2024, 6, 3), "dividend_reinvest", "Equity", "SCHD", 0, None, 0.0),
        (date(2024, 6, 3), "dividend_reinvest", "Equity", "SCHD", 0.8926, 82.0, -73.19),
    ])
    items, _, _stats = build_position_story(df, None)
    text = _headlines(items)
    assert text.count("Dividend reinvested") == 1
    assert "0.89 more share" in text


# ── The mirror ───────────────────────────────────────────────────────────

from app.position_story import compose_mirror  # noqa: E402


def test_stats_record_the_maneuvers_the_story_narrates():
    df = _trades([
        (date(2024, 6, 3), "option_sell_to_open", "Put", "F 240621P00012000", 1, 0.60, 60.0),
        (date(2024, 6, 21), "option_assigned", "Put", "F 240621P00012000", 1, None, 0.0),
        (date(2024, 6, 21), "equity_buy", "Equity", "F", 100, 12.0, -1200.0),
        (date(2024, 6, 24), "option_sell_to_open", "Call", "F 240719C00013000", 1, 0.45, 45.0),
        (date(2024, 7, 1), "option_buy_to_close", "Call", "F 240719C00013000", 1, 0.10, -10.0),
        (date(2024, 7, 2), "option_sell_to_open", "Call", "F 240802C00013500", 1, 0.50, 50.0),
        (date(2024, 8, 2), "option_expired", "Call", "F 240802C00013500", 1, None, 0.0),
    ])
    _, _, stats = build_position_story(df, None)
    assert stats["wheels_opened"] == 1
    assert stats["assignments"] == 1
    assert stats["puts_sold"] == 1
    assert stats["covered_calls"] == 2
    assert stats["premium_collected"] == 155.0
    assert stats["expired_kept"] == 1
    assert stats["expired_premium"] == 50.0
    assert stats["contract_wins"] == 2  # buyback win + expiry keep
    assert stats["chapters"] == 6
    assert stats["span_days"] == 60


def test_compose_mirror_reads_like_a_reflection():
    df = _trades([
        (date(2024, 1, 2), "equity_buy", "Equity", "RKLB", 1000, 19.71, -19710.0),
        (date(2024, 1, 3), "option_sell_to_open", "Call", "RKLB 240216C00022000", 10, 0.47, 473.0),
        (date(2024, 2, 16), "option_expired", "Call", "RKLB 240216C00022000", 10, None, 0.0),
        (date(2024, 3, 1), "option_sell_to_open", "Call", "RKLB 240419C00025000", 10, 0.60, 600.0),
        (date(2024, 4, 19), "option_expired", "Call", "RKLB 240419C00025000", 10, None, 0.0),
    ])
    _, _, stats = build_position_story(df, None)
    mirror = compose_mirror(stats, "RKLB", book_rank=2, book_size=94)
    text = " ".join(mirror)
    assert text.startswith("RKLB: ")
    assert "trade day" in text
    assert "primarily for income" in text
    assert "$1,073 of option premium" in text
    assert "#2 of 94 symbols" in text
    # Cognitive-noise cap: shape + at most 2 behaviors + book rank.
    assert len(mirror) <= 4


def test_compose_mirror_empty_for_empty_story():
    _, _, stats = build_position_story(pd.DataFrame(), None)
    assert compose_mirror(stats, "X") == []
    assert compose_mirror(None, "X") == []


def test_story_summary_income_kept_and_rank():
    """The card's two tiles are the same dollars the prose mirror names."""
    from app.position_story import compose_story_summary

    df = _trades([
        (date(2024, 1, 2), "equity_buy", "Equity", "RKLB", 1000, 19.71, -19710.0),
        (date(2024, 1, 3), "option_sell_to_open", "Call", "RKLB 240216C00022000", 10, 0.47, 473.0),
        (date(2024, 2, 16), "option_expired", "Call", "RKLB 240216C00022000", 10, None, 0.0),
        (date(2024, 3, 1), "option_sell_to_open", "Call", "RKLB 240419C00025000", 10, 0.60, 600.0),
        (date(2024, 4, 19), "option_expired", "Call", "RKLB 240419C00025000", 10, None, 0.0),
    ])
    _, _, stats = build_position_story(df, None)
    summary = compose_story_summary(stats, book_rank=14, book_size=141)
    labels = [t["label"] for t in summary["tiles"]]
    assert labels == ["Income strategy", "Kept at expiry"]
    income, kept = summary["tiles"]
    assert income["value"] == "$1,073"
    assert income["tone"] == "pos"
    assert income["sub"] == "collected across 2 covered calls"
    assert "premium" not in income["sub"]
    assert "net" not in income["sub"]
    assert kept["value"] == "$1,073"
    assert kept["sub"] == "2 short contracts expired worthless"
    assert summary["rank"]["rank"] == 14
    assert summary["rank"]["label"] == "of 141 symbols by total P&L"
    # #14 of 141 sits near the top, so the bar is mostly full.
    assert summary["rank"]["fill"] == 90.8


def test_story_summary_directional_net_is_not_called_premium():
    from app.position_story import compose_story_summary

    df = _trades([
        (date(2024, 1, 2), "option_buy_to_open", "Call",
         "AMD 240216C00100000", 2, 5.0, -1000.0),
        (date(2024, 2, 1), "option_sell_to_close", "Call",
         "AMD 240216C00100000", 2, 2.0, 400.0),
    ])
    _, _, stats = build_position_story(df, None)
    summary = compose_story_summary(stats, book_rank=2, book_size=3)
    assert summary["rank"] is None  # book of 3 is below the rank gate
    assert len(summary["tiles"]) == 1
    tile = summary["tiles"][0]
    assert tile["label"] == "Directional"
    assert tile["tone"] == "neg"
    assert tile["value"] == "-$600"
    assert tile["sub"] == "net across 1 long-option purchase"
    assert "premium" not in tile["sub"]
    assert "premium" not in tile["label"]


def test_story_summary_directional_gain_and_open_risk():
    from app.position_story import compose_story_summary

    closed = _trades([
        (date(2024, 1, 2), "option_buy_to_open", "Call",
         "AMD 240216C00100000", 1, 5.0, -500.0),
        (date(2024, 2, 1), "option_sell_to_close", "Call",
         "AMD 240216C00100000", 1, 8.0, 800.0),
    ])
    _, _, stats = build_position_story(closed, None)
    tile = compose_story_summary(stats)["tiles"][0]
    assert tile["tone"] == "pos"
    assert tile["value"] == "$300"
    assert tile["value"].startswith("$")

    still_open = _trades([
        (date(2024, 1, 2), "option_buy_to_open", "Call",
         "AMD 240216C00100000", 1, 5.0, -500.0),
    ])
    _, _, stats = build_position_story(still_open, None)
    tile = compose_story_summary(stats)["tiles"][0]
    assert tile["label"] == "Directional"
    assert tile["tone"] == "neutral"
    assert tile["sub"].startswith("at risk across")
    assert "premium" not in tile["sub"]


def test_story_summary_omits_absent_tiles_and_caps_at_two():
    from app.position_story import compose_story_summary

    _, _, empty = build_position_story(pd.DataFrame(), None)
    assert compose_story_summary(empty, book_rank=1, book_size=10) is None
    assert compose_story_summary(None) is None

    # Dividends outrank the smaller kept-at-expiry fact, same as the
    # prose mirror's top-two cap. Kept is omitted; income stays.
    df = _trades([
        (date(2024, 1, 2), "equity_buy", "Equity", "JEPI", 100, 50.0, -5000.0),
        (date(2024, 1, 3), "option_sell_to_open", "Call",
         "JEPI 240216C00055000", 1, 1.0, 100.0),
        (date(2024, 2, 16), "option_expired", "Call",
         "JEPI 240216C00055000", 1, None, 0.0),
    ])
    _, _, stats = build_position_story(df, None)
    # Dividend dollars outrank kept-at-expiry. The cap is what we test,
    # so the fingerprint is stamped directly.
    stats = dict(stats)
    stats["dividend_total"] = 5000.0
    summary = compose_story_summary(stats)
    labels = [t["label"] for t in summary["tiles"]]
    assert labels == ["Dividends", "Income strategy"]
    assert "Kept at expiry" not in labels
    assert len(summary["tiles"]) == 2


def test_story_summary_template_with_and_without_early_exits():
    from jinja2 import Environment, FileSystemLoader, select_autoescape

    env = Environment(
        loader=FileSystemLoader("app/templates"),
        autoescape=select_autoescape(["html"]),
    )
    env.globals["scoped_url"] = lambda *args, **kwargs: "/story"
    summary = {
        "tiles": [
            {"label": "Income strategy", "value": "$19,888", "tone": "pos",
             "sub": "collected across 18 covered calls"},
            {"label": "Kept at expiry", "value": "$9,744", "tone": "pos",
             "sub": "12 short contracts expired worthless"},
        ],
        "rank": {"rank": 14, "size": 141, "fill": 90.8,
                 "label": "of 141 symbols by total P&L"},
    }
    header = {"days": 35, "span": "5 months", "accounts": ["Sara Investment"]}
    callout = {
        "tone": "cost",
        "title": "Early exits cost you",
        "lead": ("Both contracts you closed early here would have "
                 "expired worthless anyway."),
        "tail_before": "Closing early gave up ",
        "amount_label": "$9,387",
        "tail_after": " versus holding.",
        "roll_line": "",
    }
    html = env.get_template("_story_summary.html").render(
        symbol="BE", story_header=header, story_summary=summary,
        story_callout=callout,
    )
    quiet = env.get_template("_story_summary.html").render(
        symbol="BE", story_header=header, story_summary=summary,
        story_callout=None,
    )
    assert "BE" in html
    assert "Sara Investment" in html
    assert "35 trade days over 5 months" in html
    assert "Income strategy" in html
    assert "$19,888" in html
    assert "collected across 18 covered calls" in html
    assert "Kept at expiry" in html
    assert "$9,744" in html
    assert '>#14<' in html or ">#14<" in html
    assert "of 141 symbols by total P&amp;L" in html
    assert "width: 90.8%" in html
    assert "Early exits cost you" in html
    assert "story-callout-amt" in html and "$9,387" in html
    assert "See your full trader profile" in html
    simple = env.get_template("_story_summary.html").render(
        symbol="BE", story_header=header, story_summary=summary,
        story_callout=callout, simple_view=True,
    )
    assert "See your full trader profile" not in simple
    assert "story-mirror" not in html
    assert "Early exits" not in quiet
    assert "story-callout" not in quiet
    assert "Income strategy" in quiet


def test_roll_open_leg_counts_as_premium_collected():
    # Identity/eras consistency: the /story eras sum STO credits straight
    # from fills, so the fingerprint must count a roll's open leg too.
    df = _trades([
        (date(2024, 1, 2), "equity_buy", "Equity", "F", 100, 12.0, -1200.0),
        (date(2024, 1, 3), "option_sell_to_open", "Call", "F 240216C00013000", 1, 0.50, 50.0),
        (date(2024, 2, 1), "option_buy_to_close", "Call", "F 240216C00013000", 1, 0.80, -80.0),
        (date(2024, 2, 1), "option_sell_to_open", "Call", "F 240419C00014000", 1, 1.10, 110.0),
    ])
    _, _, stats = build_position_story(df, None)
    assert stats["rolls"] == 1
    assert stats["premium_collected"] == 160.0  # 50 STO + 110 roll open


def _day(items, iso):
    return next(i for i in items if i["type"] == "day" and i["date_iso"] == iso)


def test_review_cards_split_options_shares_and_cash():
    """The column layout covers the maneuvers the review actually names."""
    df = _trades([
        (date(2024, 8, 21), "option_buy_to_open", "Call",
         "LUNR 250117C00005000", 10, 2.14, -2136.61),
        (date(2024, 9, 18), "option_sell_to_close", "Call",
         "LUNR 250117C00005000", 10, 3.27, 3273.27),
        (date(2024, 11, 22), "equity_buy", "Equity", "LUNR", 1500, 15.36, -23040.0),
        (date(2024, 11, 22), "option_sell_to_open", "Call",
         "LUNR 241129C00018000", 15, 0.28, 425.0),
        (date(2024, 11, 29), "option_buy_to_close", "Call",
         "LUNR 241129C00018000", 15, 0.10, -150.0),
        (date(2024, 11, 29), "option_sell_to_open", "Call",
         "LUNR 241206C00018000", 15, 0.59, 890.0),
        (date(2024, 12, 16), "option_expired", "Call",
         "LUNR 241206C00018000", 15, None, 0.0),
        (date(2025, 1, 27), "option_exercised", "Call",
         "LUNR 250117C00023000", 15, None, 0.0),
        (date(2025, 1, 27), "equity_sell", "Equity", "LUNR", 1500, 23.0, 34500.0),
    ])
    items, _, stats = build_position_story(
        df, None,
        exit_notes={("Schwab", "LUNR 250117C00005000"):
                    "After the fact: by expiry this contract was worth $10,237 more than the exit price."},
    )
    opened = _day(items, "2024-08-21")
    assert opened["option_cards"][0]["title"].startswith("Bought 10 contracts")
    assert opened["option_cards"][0]["metric"] == "$2,137 at risk"
    assert opened["option_cards"][0]["pill"] == "Bullish"
    assert opened["share_cards"] == []
    assert opened["cash_mode"] == "fills"
    assert opened["fill_count"] == 1
    assert opened["label_day"] == "Aug 21"
    assert opened["label_year"] == "2024"

    closed = _day(items, "2024-09-18")
    assert closed["option_cards"][0]["tone"] == "pos"
    assert "on the contract" in closed["option_cards"][0]["metric"]
    assert closed["option_cards"][0]["note"].startswith("In hindsight:")
    assert "After the fact" not in closed["option_cards"][0]["note"]
    # The headline the chart tooltip uses keeps the original wording.
    assert any(h.startswith("After the fact:") for h in closed["headlines"])

    paired = _day(items, "2024-11-22")
    assert paired["option_cards"] and paired["share_cards"]
    assert paired["share_cards"][0]["title"].startswith("Started the position:")
    assert paired["share_cards"][0]["metric"] == "$23,040"
    assert "collected" in paired["option_cards"][0]["metric"]
    assert paired["fill_count"] == 2

    rolled = _day(items, "2024-11-29")
    roll = rolled["option_cards"][0]
    assert roll["title"].startswith("Rolled the short")
    assert "→" in roll["pill"]
    assert roll["tone"] == "pos"
    assert roll["metric"].endswith("net credit")

    expired = _day(items, "2024-12-16")
    assert "premium kept" in expired["option_cards"][0]["metric"]
    assert expired["cash_mode"] == "none"
    assert expired["share_cards"] == []

    settled = _day(items, "2025-01-27")
    assert settled["option_cards"][0]["title"].startswith("The short $23 call was exercised")
    assert settled["share_cards"][0]["title"].startswith("Shares called away")
    header = __import__("app.position_story", fromlist=["story_header"]).story_header(stats)
    assert header["days"] == 6
    assert header["span"]
    assert header["accounts"] == ["Schwab"]


def test_assignment_puts_shares_in_their_own_card():
    df = _trades([
        (date(2024, 6, 3), "option_sell_to_open", "Put", "F 240621P00012000", 1, 0.60, 60.0),
        (date(2024, 6, 21), "option_assigned", "Put", "F 240621P00012000", 1, None, 0.0),
        (date(2024, 6, 21), "equity_buy", "Equity", "F", 100, 12.0, -1200.0),
    ])
    items, _, _stats = build_position_story(df, None)
    day = _day(items, "2024-06-21")
    assert day["option_cards"][0]["title"] == "Assigned on the $12 put"
    assert "wheel" in (day["option_cards"][0]["detail"] or "").lower()
    assert day["share_cards"][0]["title"].startswith("Took delivery")
    assert day["share_cards"][0]["metric"] == "$1,200"


def test_legged_structure_day_stays_a_fill_not_a_wheel():
    df = _trades([
        (date(2026, 7, 8), "option_sell_to_open", "Put",
         "DAL 260717P00086000", 10, 2.90, 2903.0),
        (date(2026, 7, 10), "option_buy_to_open", "Call",
         "DAL 260717C00095000", 10, 0.82, -817.0),
        (date(2026, 7, 10), "option_buy_to_open", "Put",
         "DAL 260717P00083000", 10, 1.75, -1747.0),
        (date(2026, 7, 10), "option_sell_to_open", "Call",
         "DAL 260717C00093000", 10, 1.14, 1143.0),
    ])
    items, _, _stats = build_position_story(df, None)
    first = _day(items, "2026-07-08")
    blob = " ".join(c["title"] + " " + (c["detail"] or "") for c in first["option_cards"])
    assert "wheel" not in blob.lower()
    assert first["option_cards"]
    named = _day(items, "2026-07-10")
    assert "iron condor" in named["option_cards"][0]["title"]
    assert named["option_cards"][0]["metric"].endswith("net credit")


def test_loss_buyback_dividend_and_multi_account_cards():
    from app.position_story import _cards_for_sentence, attach_realized_pnl

    loss = _cards_for_sentence(
        "Sold the $5 calls (Jan 17 '25) for $800 — taking the $1,337 loss."
    )
    assert loss[0]["tone"] == "neg"
    assert loss[0]["metric"].startswith("-$")

    kept = _cards_for_sentence(
        "Bought back the $11 call (Nov 15) for $10 — locking in $40 of the premium."
    )
    assert kept[0]["tone"] == "pos"

    lost = _cards_for_sentence(
        "The $5 call expired worthless — the $2,137 paid for it was lost."
    )
    assert lost[0]["lane"] == "options"
    assert lost[0]["tone"] == "neg"

    div = _cards_for_sentence("Collected $54.12 in dividends.")
    assert div[0]["lane"] == "shares"
    assert div[0]["metric"] == "+$54.12"

    items, _, stats = build_position_story(_trades([
        (date(2024, 1, 2), "equity_buy", "Equity", "X", 10, 10.0, -100.0, "Cameron 401k"),
        (date(2024, 1, 3), "equity_sell", "Equity", "X", 10, 12.0, 120.0, "Cameron 401k"),
        (date(2024, 1, 4), "equity_buy", "Equity", "X", 5, 11.0, -55.0, "Sara IRA"),
    ]), None)
    assert _day(items, "2024-01-02")["share_cards"][0]["account"] == "Cameron 401k"
    assert _day(items, "2024-01-04")["share_cards"][0]["account"] == "Sara IRA"
    assert _day(items, "2024-01-03")["share_cards"][0]["metric"] == "Position closed"
    attach_realized_pnl(items, {}, {"2024-01-03": 20.0})
    sold = _day(items, "2024-01-03")["share_cards"][0]
    assert sold["metric"] == "+$20.00 realized"
    assert sold["detail"] == "Position closed"
    assert stats["accounts"] == ["Cameron 401k", "Sara IRA"]


def test_same_day_structure_is_one_options_card():
    df = _trades([
        (date(2026, 7, 8), "option_buy_to_open", "Call",
         "DAL 260717C00095000", 10, 0.82, -817.0),
        (date(2026, 7, 8), "option_buy_to_open", "Put",
         "DAL 260717P00083000", 10, 1.75, -1747.0),
        (date(2026, 7, 8), "option_sell_to_open", "Call",
         "DAL 260717C00093000", 10, 1.14, 1143.0),
        (date(2026, 7, 8), "option_sell_to_open", "Put",
         "DAL 260717P00086000", 10, 2.90, 2903.0),
    ])
    items, _, _stats = build_position_story(df, None)
    day = _day(items, "2026-07-08")
    assert len(day["option_cards"]) == 1
    assert "iron condor" in day["option_cards"][0]["title"]
    assert day["share_cards"] == []
    assert day["fill_count"] == 4


def test_exercise_realized_follows_a_later_broker_fill():
    """Warehouse close_date is expiry Friday; the fill often posts Monday."""
    from app.position_story import attach_realized_pnl

    items = [{
        "type": "day",
        "date_iso": "2025-01-27",
        "option_cards": [{
            "title": "The short $23 call was exercised",
            "metric": None, "tone": "", "detail": None,
        }],
        "share_cards": [{
            "title": "Shares called away at $23",
            "metric": None, "tone": "", "detail": None,
        }],
    }]
    attach_realized_pnl(
        items,
        {"2025-01-24": 3034.97},
        {"2025-01-27": 11459.75},
    )
    assert items[0]["option_cards"][0]["metric"] == "+$3,034.97 realized"
    assert items[0]["share_cards"][0]["metric"] == "+$11,459.75 realized"


def test_realized_is_not_stamped_when_two_contracts_closed_on_expiry_day():
    """A Monday assignment must not inherit Friday's multi-contract net."""
    from app.position_story import attach_realized_pnl, close_pnl_by_day

    closed = pd.DataFrame([
        {
            "tenant_id": "t-1",
            "account": "IRA",
            "trade_symbol": "XYZ 260918C00100000",
            "close_date": date(2026, 9, 18),
            "total_pnl": 12000.0,
        },
        {
            "tenant_id": "t-1",
            "account": "IRA",
            "trade_symbol": "XYZ 260918P00090000",
            "close_date": date(2026, 9, 18),
            "total_pnl": -9500.0,
        },
    ])
    by_day = close_pnl_by_day(
        closed,
        "close_date",
        "total_pnl",
        grain_cols=("tenant_id", "account", "trade_symbol"),
    )
    assert by_day == {"2026-09-18": None}

    items = [{
        "type": "day",
        "date_iso": "2026-09-21",
        "option_cards": [{
            "title": "The short $100 call was exercised",
            "metric": None,
            "tone": "",
            "detail": None,
        }],
        "share_cards": [],
    }]
    attach_realized_pnl(items, by_day, {})
    assert items[0]["option_cards"][0]["metric"] is None


def test_zero_close_does_not_stamp_a_realized_chip():
    from app.position_story import attach_realized_pnl

    items = [{
        "type": "day",
        "date_iso": "2024-10-18",
        "option_cards": [{
            "title": "The short $28 call was exercised",
            "metric": None, "tone": "", "detail": None,
        }],
        "share_cards": [],
    }]
    attach_realized_pnl(items, {"2024-10-18": 0.0}, {})
    assert items[0]["option_cards"][0]["metric"] is None


def test_share_counts_in_cards_use_thousands_separators():
    df = _trades([
        (date(2024, 11, 22), "equity_buy", "Equity", "LUNR", 1500, 15.36, -23040.0),
    ])
    items, _, _stats = build_position_story(df, None)
    assert _day(items, "2024-11-22")["share_cards"][0]["title"] == (
        "Started the position: 1,500 shares at $15.36"
    )
