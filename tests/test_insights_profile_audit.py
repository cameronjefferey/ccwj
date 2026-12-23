"""Insights and Trader Profile figures recomputed from fills and rows.

The warehouse already groups a same-day spread as one win or loss.
These tests pin the page readers that were still averaging or counting
each leg, and the labels that describe the resulting number.
"""

from datetime import date
from itertools import permutations

import pandas as pd

import app.insights as insights
from app.outcome_units import SPREAD_STRATEGIES, option_record_from_fills
from app.position_story import _money
from app.review_format import allocate_rounded, session_date, whole_dollars
from app.trader_story import _contract_record_fact, compose_novel, build_book


def _fill(day, symbol, action, occ, qty, amount, tenant="snaptrade:real",
         account="Real", price=1.0):
    return {
        "account": account,
        "tenant_id": tenant,
        "symbol": symbol,
        "trade_date": pd.Timestamp(day),
        "action": action,
        "instrument_type": "Call" if occ[-9] == "C" or "C0" in occ else "Put",
        "trade_symbol": occ,
        "quantity": qty,
        "price": price,
        "amount": amount,
    }


def test_recent_exit_brief_keeps_the_loss_sign():
    """A loss must not render as +$-400."""
    line = insights._format_recent_exit_line("BE", "Covered Call", 200, -400, 600, 4)
    assert "-$400" in line
    assert "+$-" not in line
    assert "+$200" in line
    assert "$600" in line


def test_exit_timing_headline_weights_by_scored_closes():
    """A 3-close strategy must not count the same as a 200-close one.

    Unweighted mean of 10% and 80% is 45%. Weighted by scored closes:
    (3 * 10 + 200 * 80) / 203 = 79%.
    """
    rows = [
        {"strategy": "Covered Call", "giveback_pct": 10.0, "days_past_peak": 1.0,
         "pnl_given_back": 30.0, "trades": 3, "total_closed": 10},
        {"strategy": "Cash-Secured Put", "giveback_pct": 80.0, "days_past_peak": 9.0,
         "pnl_given_back": 1600.0, "trades": 200, "total_closed": 250},
    ]
    headlines = insights._exit_timing_headlines(rows, 203, 400)
    weighted = (3 * 10 + 200 * 80) / 203
    assert round(headlines["avg_giveback"], 1) == round(weighted, 1)
    assert round(headlines["avg_giveback"]) == 79
    assert round(headlines["avg_days"], 1) == round((3 * 1 + 200 * 9) / 203, 1)
    assert headlines["total_given_back"] == 1630.0
    brief = insights._format_exit_timing_brief(headlines, rows)
    assert "79%" in brief
    assert "45%" not in brief
    assert "Given back:" in brief
    assert "Days after the high:" in brief
    assert "203 of 400" in brief
    assert "DTE WIN RATES" not in brief


def test_discovery_sequence_groups_spreads_and_skips_undecided():
    sql = insights._DISCOVERY_SQL.format(
        tenant_clause="",
        sequence_clause="",
        spread_list=insights._spread_strategy_sql(),
    )
    assert "int_trade_sequence" not in sql
    assert "is_winner IS NOT NULL" not in sql
    assert "PARTITION BY tenant_id" in sql
    assert "LOGICAL_AND(status = 'Closed')" in sql
    assert "ROUND(total_pnl, 2) > 0" in sql
    assert "ROUND(total_pnl, 2) < 0" in sql
    assert "contracts_sold_to_open" in sql
    assert "c.tenant_id IS NOT DISTINCT FROM s.tenant_id" in sql
    for name in SPREAD_STRATEGIES:
        assert f"'{name}'" in sql


def test_weekly_summary_groups_a_spread_and_picks_the_true_best():
    """ANY_VALUE on the weekly mart could name a $100 leg the best trade.

    The two call-spread legs are one +$60 result. The other account's
    +$500 long call is the best closed result.
    """
    rows = [
        {
            "week_start": date(2026, 9, 28), "tenant_id": "snaptrade:a",
            "account": "A", "user_id": "1", "symbol": "SPX",
            "strategy": "Call Spread", "trade_symbol": "SPXW  260930C07650000",
            "open_date": date(2026, 9, 28), "close_date": date(2026, 9, 30),
            "option_expiry": date(2026, 9, 30), "status": "Closed",
            "total_pnl": 100.0, "trades_opened": 4, "dividends_amount": 12.5,
        },
        {
            "week_start": date(2026, 9, 28), "tenant_id": "snaptrade:a",
            "account": "A", "user_id": "1", "symbol": "SPX",
            "strategy": "Call Spread", "trade_symbol": "SPXW  260930C07655000",
            "open_date": date(2026, 9, 28), "close_date": date(2026, 9, 30),
            "option_expiry": date(2026, 9, 30), "status": "Closed",
            "total_pnl": -40.0, "trades_opened": 4, "dividends_amount": 12.5,
        },
        {
            "week_start": date(2026, 9, 28), "tenant_id": "snaptrade:b",
            "account": "B", "user_id": "1", "symbol": "MU",
            "strategy": "Long Call", "trade_symbol": "MU    261016C00120000",
            "open_date": date(2026, 9, 29), "close_date": date(2026, 9, 30),
            "option_expiry": date(2026, 10, 16), "status": "Closed",
            "total_pnl": 500.0, "trades_opened": 4, "dividends_amount": 12.5,
        },
        {
            "week_start": date(2026, 9, 28), "tenant_id": "snaptrade:b",
            "account": "B", "user_id": "1", "symbol": "QQQ",
            "strategy": "Long Put", "trade_symbol": "QQQ   261016P00400000",
            "open_date": date(2026, 9, 29), "close_date": date(2026, 9, 30),
            "option_expiry": date(2026, 10, 16), "status": "Closed",
            "total_pnl": 0.0, "trades_opened": 4, "dividends_amount": 12.5,
        },
    ]
    summary = insights.summarize_weekly_closes(pd.DataFrame(rows))
    assert summary["winners"] == 2
    assert summary["losers"] == 0
    assert summary["zeros"] == 1
    assert summary["pnl"] == 560.0
    assert summary["best"]["symbol"] == "MU"
    assert summary["best"]["pnl"] == 500.0
    assert summary["worst"]["pnl"] == 60.0
    text = insights.format_weekly_context(summary)
    assert "WEEK STARTING 2026-09-28" in text
    assert "2 closed (2W/0L, 100%)" in text
    assert "1 closed at $0" in text
    assert "Dividends $12.50 are separate" in text
    assert "Best closed result: MU" in text
    assert "$100.00" not in text
    assert "a spread counts as one" in text
    assert "not included" in text


def test_weekly_query_projects_option_quantity_for_structure_grouping():
    assert "int_option_contracts` c" in insights.WEEKLY_QA_QUERY
    assert "END AS quantity" in insights.WEEKLY_QA_QUERY
    assert "c.tenant_id IS NOT DISTINCT FROM s.tenant_id" in insights.WEEKLY_QA_QUERY


def test_weekly_summary_keeps_unequal_condor_sides_separate():
    """Different-sized call and put spreads are two outcomes, not one condor."""
    rows = []
    for trade_symbol, quantity, pnl in [
        (_occ("SPXW", "270115", "C", 5000), 1, 250),
        (_occ("SPXW", "270115", "C", 5010), 1, -50),
        (_occ("SPXW", "270115", "P", 4800), 2, -200),
        (_occ("SPXW", "270115", "P", 4790), 2, -50),
    ]:
        rows.append({
            "week_start": date(2027, 1, 11),
            "tenant_id": "snaptrade:a",
            "account": "A",
            "user_id": "1",
            "symbol": "SPX",
            "strategy": "Iron Condor",
            "trade_symbol": trade_symbol,
            "open_date": date(2027, 1, 11),
            "close_date": date(2027, 1, 15),
            "option_expiry": date(2027, 1, 15),
            "status": "Closed",
            "total_pnl": pnl,
            "quantity": quantity,
            "trades_opened": 4,
            "dividends_amount": 0,
        })

    summary = insights.summarize_weekly_closes(pd.DataFrame(rows))

    assert summary["winners"] == 1
    assert summary["losers"] == 1
    assert summary["pnl"] == -50
    assert sorted([summary["best"]["pnl"], summary["worst"]["pnl"]]) == [-250, 200]


def test_weekly_all_losers_and_large_dollars_stay_literal():
    rows = [{
        "week_start": "2026-09-28", "tenant_id": "t", "account": "A",
        "symbol": "BE", "strategy": "Covered Call", "trade_symbol": "BE1",
        "open_date": "2026-09-01", "option_expiry": "2026-09-30",
        "status": "Closed", "total_pnl": -1234567.89,
        "trades_opened": 1, "dividends_amount": 0,
    }]
    summary = insights.summarize_weekly_closes(pd.DataFrame(rows))
    text = insights.format_weekly_context(summary)
    assert "0%" in text
    assert "1 closed (0W/1L, 0%)" in text
    assert "-$1,234,567.89" in text
    assert "$-1" not in text
    assert "1.2M" not in text
    assert _money(1234567) == "$1,234,567"


def test_prompt_uses_grouped_closes_and_spread_net_credit():
    df = pd.DataFrame([
        {
            "symbol": "SPX", "strategy": "Call Spread", "status": "Closed",
            "total_pnl": 60, "realized_pnl": 60, "unrealized_pnl": 0,
            "total_premium_received": 300, "total_premium_paid": 100,
            "num_individual_trades": 4, "num_winners": 1, "num_losers": 0,
            "win_rate": 1, "avg_pnl_per_trade": 60, "avg_days_in_trade": 2,
            "first_trade_date": "2026-09-28", "last_trade_date": "2026-09-30",
            "total_dividend_income": 0, "total_return": 60,
            "num_trade_groups": 2,
        },
        {
            "symbol": "AAA", "strategy": "Covered Call", "status": "Open",
            "total_pnl": 10, "realized_pnl": 0, "unrealized_pnl": 10,
            "total_premium_received": 50, "total_premium_paid": 0,
            "num_individual_trades": 2, "num_winners": 0, "num_losers": 0,
            "win_rate": 0, "avg_pnl_per_trade": 0, "avg_days_in_trade": 5,
            "first_trade_date": "2026-09-01", "last_trade_date": "2026-09-30",
            "total_dividend_income": 0, "total_return": 10,
            "num_trade_groups": 1,
        },
    ])
    text = insights._build_prompt_data(df)
    assert "Closed results: 1 (1W / 0L)" in text
    assert "Fills: 6" in text
    assert "Trades: 6" not in text
    assert "Net credit: $250.00" in text
    assert "Opens are not included" in text
    assert "includes positions still open" in text


def _occ(root, yymmdd, cp, strike):
    return f"{root}{yymmdd}{cp}{int(round(strike * 1000)):08d}"


def test_option_record_from_fills_groups_and_drops_edge_cases():
    short = _occ("SPXW", "260930", "C", 7650)
    long = _occ("SPXW", "260930", "C", 7655)
    lone = _occ("MU", "261016", "C", 120)
    zero = _occ("QQQ", "261016", "P", 400)
    orphan = _occ("KLAC", "260918", "C", 800)
    partial = _occ("NVO", "260918", "C", 50)
    rolled_old = _occ("AMD", "260918", "C", 150)
    rolled_new = _occ("AMD", "261016", "C", 155)
    assigned = _occ("T", "260918", "P", 20)
    loser = _occ("BE", "260918", "C", 30)
    loser2 = _occ("BE", "260925", "C", 31)
    day = date(2026, 9, 28)

    # Two sequential round-trips on the same strikes stay two verticals
    # because the prices differ. Same-price re-opens fuse into one lot.
    lots = [
        _fill(day, "SPXW", "option_sell_to_open", short, 20, 2000.0, price=1.0),
        _fill(day, "SPXW", "option_buy_to_open", long, 20, -800.0, price=0.4),
        _fill(date(2026, 9, 29), "SPXW", "option_buy_to_close", short, 20, -400.0, price=0.2),
        _fill(date(2026, 9, 29), "SPXW", "option_sell_to_close", long, 20, 200.0, price=0.1),
        _fill(date(2026, 9, 29), "SPXW", "option_sell_to_open", short, 10, 900.0, price=2.0),
        _fill(date(2026, 9, 29), "SPXW", "option_buy_to_open", long, 10, -400.0, price=0.8),
        _fill(date(2026, 9, 30), "SPXW", "option_expired", short, 10, 0.0, price=0.0),
        _fill(date(2026, 9, 30), "SPXW", "option_expired", long, 10, 0.0, price=0.0),
    ]
    condor = [
        _fill(day, "SPX", "option_sell_to_open", _occ("SPX", "261016", "C", 5000), 1, 150),
        _fill(day, "SPX", "option_buy_to_open", _occ("SPX", "261016", "C", 5010), 1, -40),
        _fill(day, "SPX", "option_sell_to_open", _occ("SPX", "261016", "P", 4800), 1, 120),
        _fill(day, "SPX", "option_buy_to_open", _occ("SPX", "261016", "P", 4790), 1, -30),
        _fill(date(2026, 10, 16), "SPX", "option_expired", _occ("SPX", "261016", "C", 5000), 1, 0),
        _fill(date(2026, 10, 16), "SPX", "option_expired", _occ("SPX", "261016", "C", 5010), 1, 0),
        _fill(date(2026, 10, 16), "SPX", "option_expired", _occ("SPX", "261016", "P", 4800), 1, 0),
        _fill(date(2026, 10, 16), "SPX", "option_expired", _occ("SPX", "261016", "P", 4790), 1, 0),
    ]
    other = [
        _fill(day, "MU", "option_buy_to_open", lone, 1, -500),
        _fill(date(2026, 10, 1), "MU", "option_sell_to_close", lone, 1, 800),
        _fill(day, "QQQ", "option_sell_to_open", zero, 1, 100),
        _fill(date(2026, 10, 1), "QQQ", "option_buy_to_close", zero, 1, -100),
        _fill(date(2026, 9, 18), "KLAC", "option_buy_to_close", orphan, 1, 400),
        _fill(day, "NVO", "option_sell_to_open", partial, 2, 200),
        _fill(date(2026, 9, 30), "NVO", "option_buy_to_close", partial, 1, -50),
        _fill(date(2026, 9, 1), "AMD", "option_sell_to_open", rolled_old, 1, 300),
        _fill(day, "AMD", "option_buy_to_close", rolled_old, 1, -80),
        _fill(day, "AMD", "option_sell_to_open", rolled_new, 1, 250),
        _fill(date(2026, 9, 1), "T", "option_sell_to_open", assigned, 1, 500),
        _fill(date(2026, 9, 18), "T", "option_assigned", assigned, 1, -200),
    ]
    fills = lots + condor + other
    record = option_record_from_fills(fills)
    # 2 vertical lots + 1 condor + MU win + AMD closed roll + assignment.
    # QQQ $0, KLAC no-open, NVO partial, and the new AMD open are out.
    assert record["winners"] == 6
    assert record["losers"] == 0
    assert record["zeros"] == 1
    assert record["decided"] == 6

    losers = [
        _fill(date(2026, 9, 1), "BE", "option_buy_to_open", loser, 1, -100),
        _fill(date(2026, 9, 18), "BE", "option_sell_to_close", loser, 1, 20),
        _fill(date(2026, 9, 1), "BE", "option_buy_to_open", loser2, 1, -80),
        _fill(date(2026, 9, 25), "BE", "option_expired", loser2, 1, 0),
    ]
    all_lose = option_record_from_fills(losers)
    assert all_lose == {"winners": 0, "losers": 2, "zeros": 0, "decided": 2}

    one = option_record_from_fills(losers[:2])
    fact = _contract_record_fact(one)
    assert fact["value"] == "0W / 1L"
    assert "One closed option trade" in fact["detail"]
    assert "no opening fill" in fact["detail"]

    assert option_record_from_fills([])["decided"] == 0
    assert _contract_record_fact(option_record_from_fills([])) is None

    paper_win = [
        _fill(date(2026, 9, 1), "AMD", "option_sell_to_open", rolled_old, 1, 999,
              tenant="snaptrade:paper", account="Paper"),
        _fill(date(2026, 9, 18), "AMD", "option_expired", rolled_old, 1, 0,
              tenant="snaptrade:paper", account="Paper"),
        _fill(date(2026, 9, 1), "BE", "option_buy_to_open", loser, 1, -100),
        _fill(date(2026, 9, 18), "BE", "option_sell_to_close", loser, 1, 20),
    ]
    scoped = option_record_from_fills(paper_win, tenant_ids=["snaptrade:real"])
    assert scoped["winners"] == 0
    assert scoped["losers"] == 1


def test_option_record_keeps_unequal_condor_sides_separate():
    """A one-lot call spread cannot consume a two-lot put spread."""
    opened = date(2027, 1, 11)
    closed = date(2027, 1, 15)
    fills = []
    for trade_symbol, quantity, open_amount, close_amount, open_action, close_action in [
        (
            _occ("SPXW", "270115", "C", 5000),
            1, 300, -50, "option_sell_to_open", "option_buy_to_close",
        ),
        (
            _occ("SPXW", "270115", "C", 5010),
            1, -100, 50, "option_buy_to_open", "option_sell_to_close",
        ),
        (
            _occ("SPXW", "270115", "P", 4800),
            2, 400, -600, "option_sell_to_open", "option_buy_to_close",
        ),
        (
            _occ("SPXW", "270115", "P", 4790),
            2, -100, 50, "option_buy_to_open", "option_sell_to_close",
        ),
    ]:
        fills.extend([
            _fill(
                opened, "SPX", open_action, trade_symbol,
                quantity, open_amount,
            ),
            _fill(
                closed, "SPX", close_action, trade_symbol,
                quantity, close_amount,
            ),
        ])

    assert option_record_from_fills(fills) == {
        "winners": 1,
        "losers": 1,
        "zeros": 0,
        "decided": 2,
    }


def test_partial_contract_does_not_drop_independent_completed_spread():
    day = date(2026, 9, 28)
    expiry = "261016"
    short = _occ("SPX", expiry, "C", 5000)
    long = _occ("SPX", expiry, "C", 5010)
    unrelated_partial = _occ("SPX", expiry, "C", 5200)
    fills = [
        _fill(day, "SPX", "option_sell_to_open", short, 1, 150),
        _fill(day, "SPX", "option_buy_to_open", long, 1, -40),
        _fill(date(2026, 10, 16), "SPX", "option_expired", short, 1, 0),
        _fill(date(2026, 10, 16), "SPX", "option_expired", long, 1, 0),
        _fill(day, "SPX", "option_sell_to_open", unrelated_partial, 2, 200),
        _fill(
            date(2026, 10, 1),
            "SPX",
            "option_buy_to_close",
            unrelated_partial,
            1,
            -50,
        ),
    ]

    assert option_record_from_fills(fills) == {
        "winners": 1,
        "losers": 0,
        "zeros": 0,
        "decided": 1,
    }


def test_reopened_contract_keeps_the_completed_prior_episode():
    """A new open OCC lifetime must not hide its already-closed result."""
    contract = _occ("AMD", "261016", "C", 155)
    fills = [
        _fill(date(2026, 9, 1), "AMD", "option_sell_to_open", contract, 1, 300),
        _fill(date(2026, 9, 18), "AMD", "option_buy_to_close", contract, 1, -80),
        _fill(date(2026, 9, 29), "AMD", "option_sell_to_open", contract, 1, 250),
    ]

    assert option_record_from_fills(fills) == {
        "winners": 1,
        "losers": 0,
        "zeros": 0,
        "decided": 1,
    }


def test_same_day_reopen_keeps_both_completed_episodes():
    contract = _occ("AMD", "261016", "C", 155)
    fills = [
        _fill(date(2026, 9, 1), "AMD", "option_sell_to_open", contract, 1, 300),
        _fill(date(2026, 9, 18), "AMD", "option_buy_to_close", contract, 1, -80),
        _fill(date(2026, 9, 18), "AMD", "option_sell_to_open", contract, 1, 250),
        _fill(date(2026, 9, 18), "AMD", "option_buy_to_close", contract, 1, -50),
    ]

    assert option_record_from_fills(fills) == {
        "winners": 2,
        "losers": 0,
        "zeros": 0,
        "decided": 2,
    }


def test_same_day_add_before_one_full_close_stays_one_episode():
    contract = _occ("AMD", "261016", "C", 155)
    fills = [
        _fill(date(2026, 9, 1), "AMD", "option_sell_to_open", contract, 1, 150),
        _fill(date(2026, 9, 18), "AMD", "option_sell_to_open", contract, 1, 150),
        _fill(date(2026, 9, 18), "AMD", "option_buy_to_close", contract, 2, -100),
    ]

    assert option_record_from_fills(fills) == {
        "winners": 1,
        "losers": 0,
        "zeros": 0,
        "decided": 1,
    }


def test_same_day_reopen_and_second_close_is_order_independent():
    """Largest-fit close ordering keeps the two episodes deterministic."""
    contract = _occ("AMD", "261016", "C", 155)
    opened = _fill(
        date(2026, 9, 1), "AMD", "option_sell_to_open",
        contract, 2, 200,
    )
    close_old = _fill(
        date(2026, 9, 18), "AMD", "option_buy_to_close",
        contract, 2, -300,
    )
    reopened = _fill(
        date(2026, 9, 18), "AMD", "option_sell_to_open",
        contract, 1, 200,
    )
    close_new = _fill(
        date(2026, 9, 18), "AMD", "option_buy_to_close",
        contract, 1, -100,
    )

    for ordered_day in permutations((close_old, reopened, close_new)):
        assert option_record_from_fills([opened, *ordered_day]) == {
            "winners": 1,
            "losers": 1,
            "zeros": 0,
            "decided": 2,
        }


def test_oversized_close_does_not_block_smaller_episode_boundary():
    contract = _occ("AMD", "261016", "C", 155)
    fills = [
        _fill(
            date(2026, 9, 1), "AMD", "option_sell_to_open",
            contract, 1, 200,
        ),
        # The larger close sorts first but needs the same-day reopen.
        _fill(
            date(2026, 9, 18), "AMD", "option_buy_to_close",
            contract, 2, -300,
        ),
        _fill(
            date(2026, 9, 18), "AMD", "option_sell_to_open",
            contract, 2, 100,
        ),
        _fill(
            date(2026, 9, 18), "AMD", "option_buy_to_close",
            contract, 1, -100,
        ),
    ]

    assert option_record_from_fills(fills) == {
        "winners": 1,
        "losers": 1,
        "zeros": 0,
        "decided": 2,
    }


def test_malformed_fill_date_does_not_invent_an_episode():
    contract = _occ("AMD", "261016", "C", 155)
    malformed_close = _fill(
        date(2026, 9, 18), "AMD", "option_buy_to_close", contract, 1, -80,
    )
    malformed_close["trade_date"] = "not-a-date"
    fills = [
        _fill(date(2026, 9, 1), "AMD", "option_sell_to_open", contract, 1, 300),
        malformed_close,
        _fill(date(2026, 9, 29), "AMD", "option_sell_to_open", contract, 1, 250),
    ]

    assert option_record_from_fills(fills)["decided"] == 0


def test_incomplete_nearer_leg_does_not_steal_completed_spread():
    day = date(2026, 9, 28)
    expiry = "261016"
    short = _occ("SPX", expiry, "C", 5000)
    completed_long = _occ("SPX", expiry, "C", 5010)
    incomplete_long = _occ("SPX", expiry, "C", 5005)
    fills = [
        _fill(day, "SPX", "option_sell_to_open", short, 1, 150),
        _fill(day, "SPX", "option_buy_to_open", completed_long, 1, -40),
        _fill(date(2026, 10, 16), "SPX", "option_expired", short, 1, 0),
        _fill(
            date(2026, 10, 16),
            "SPX",
            "option_expired",
            completed_long,
            1,
            0,
        ),
        _fill(day, "SPX", "option_buy_to_open", incomplete_long, 1, -20),
    ]

    assert option_record_from_fills(fills) == {
        "winners": 1,
        "losers": 0,
        "zeros": 0,
        "decided": 1,
    }


def test_contract_record_pairing_is_independent_of_fill_row_order():
    day = date(2026, 9, 28)
    expiry = date(2026, 10, 16)
    legs = [
        [
            _fill(day, "SPX", "option_sell_to_open",
                  _occ("SPX", "261016", "C", 5000), 1, 100),
            _fill(expiry, "SPX", "option_expired",
                  _occ("SPX", "261016", "C", 5000), 1, 0),
        ],
        [
            _fill(day, "SPX", "option_sell_to_open",
                  _occ("SPX", "261016", "C", 5010), 1, 60),
            _fill(expiry, "SPX", "option_expired",
                  _occ("SPX", "261016", "C", 5010), 1, 0),
        ],
        [
            _fill(day, "SPX", "option_buy_to_open",
                  _occ("SPX", "261016", "C", 5005), 1, -90),
            _fill(expiry, "SPX", "option_expired",
                  _occ("SPX", "261016", "C", 5005), 1, 0),
        ],
        [
            _fill(day, "SPX", "option_buy_to_open",
                  _occ("SPX", "261016", "C", 5015), 1, -50),
            _fill(expiry, "SPX", "option_expired",
                  _occ("SPX", "261016", "C", 5015), 1, 0),
        ],
    ]

    ordered = option_record_from_fills([fill for leg in legs for fill in leg])
    reordered = option_record_from_fills(
        [fill for leg in (legs[1], legs[0], legs[3], legs[2]) for fill in leg]
    )
    assert ordered == reordered == {
        "winners": 2,
        "losers": 0,
        "zeros": 0,
        "decided": 2,
    }


def test_contract_record_condor_pairing_ignores_call_put_row_order():
    day = date(2027, 1, 11)
    expiry = date(2027, 1, 15)
    contracts = [
        ("C", 5000, "option_sell_to_open", 200),
        ("C", 5010, "option_buy_to_open", -100),
        ("C", 5020, "option_sell_to_open", 100),
        ("C", 5030, "option_buy_to_open", -200),
        ("P", 4900, "option_sell_to_open", 200),
        ("P", 4890, "option_buy_to_open", -100),
        ("P", 4880, "option_sell_to_open", 100),
        ("P", 4870, "option_buy_to_open", -200),
    ]
    legs = []
    for cp, strike, action, amount in contracts:
        symbol = _occ("SPXW", "270115", cp, strike)
        legs.append([
            _fill(day, "SPX", action, symbol, 1, amount),
            _fill(expiry, "SPX", "option_expired", symbol, 1, 0),
        ])

    ordered = option_record_from_fills([fill for leg in legs for fill in leg])
    reordered = option_record_from_fills(
        [fill for index in (0, 1, 2, 3, 6, 7, 4, 5) for fill in legs[index]]
    )
    expected = {"winners": 1, "losers": 1, "zeros": 0, "decided": 2}
    assert ordered == reordered == expected


def test_option_record_keeps_unrelated_call_and_put_results_separate():
    """A long call and a short put on the same day are two results."""
    day = date(2026, 9, 1)
    expiry = date(2026, 9, 18)
    fills = [
        _fill(day, "XYZ", "option_buy_to_open",
              _occ("XYZ", "260918", "C", 100), 1, -150),
        _fill(expiry, "XYZ", "option_sell_to_close",
              _occ("XYZ", "260918", "C", 100), 1, 350),
        _fill(day, "XYZ", "option_sell_to_open",
              _occ("XYZ", "260918", "P", 90), 1, 80),
        _fill(expiry, "XYZ", "option_buy_to_close",
              _occ("XYZ", "260918", "P", 90), 1, -180),
    ]
    # Long call +$200, short put -$100.
    assert option_record_from_fills(fills) == {
        "winners": 1, "losers": 1, "zeros": 0, "decided": 2,
    }


def test_option_record_does_not_fuse_a_call_spread_with_a_naked_put():
    day = date(2026, 9, 1)
    expiry = date(2026, 9, 18)
    fills = [
        _fill(day, "XYZ", "option_sell_to_open",
              _occ("XYZ", "260918", "C", 100), 1, 200),
        _fill(day, "XYZ", "option_buy_to_open",
              _occ("XYZ", "260918", "C", 105), 1, -50),
        _fill(expiry, "XYZ", "option_buy_to_close",
              _occ("XYZ", "260918", "C", 100), 1, -700),
        _fill(expiry, "XYZ", "option_sell_to_close",
              _occ("XYZ", "260918", "C", 105), 1, 50),
        _fill(day, "XYZ", "option_sell_to_open",
              _occ("XYZ", "260918", "P", 90), 1, 300),
        _fill(expiry, "XYZ", "option_expired",
              _occ("XYZ", "260918", "P", 90), 1, 0),
    ]
    # Call spread about -$500, short put +$300.
    assert option_record_from_fills(fills) == {
        "winners": 1, "losers": 1, "zeros": 0, "decided": 2,
    }


def test_option_record_keeps_same_day_long_call_and_put_scalps_separate():
    day = date(2026, 9, 18)
    fills = [
        _fill(day, "XYZ", "option_buy_to_open",
              _occ("XYZ", "260918", "C", 100), 1, -100),
        _fill(day, "XYZ", "option_sell_to_close",
              _occ("XYZ", "260918", "C", 100), 1, 300),
        _fill(day, "XYZ", "option_buy_to_open",
              _occ("XYZ", "260918", "P", 90), 1, -250),
        _fill(day, "XYZ", "option_sell_to_close",
              _occ("XYZ", "260918", "P", 90), 1, 50),
    ]
    # 0DTE long call +$200 and 0DTE long put -$200.
    assert option_record_from_fills(fills) == {
        "winners": 1, "losers": 1, "zeros": 0, "decided": 2,
    }


def test_option_record_keeps_short_strangle_as_one_result():
    day = date(2026, 9, 1)
    expiry = date(2026, 9, 18)
    fills = [
        _fill(day, "XYZ", "option_sell_to_open",
              _occ("XYZ", "260918", "C", 110), 1, 120),
        _fill(expiry, "XYZ", "option_expired",
              _occ("XYZ", "260918", "C", 110), 1, 0),
        _fill(day, "XYZ", "option_sell_to_open",
              _occ("XYZ", "260918", "P", 90), 1, 80),
        _fill(expiry, "XYZ", "option_expired",
              _occ("XYZ", "260918", "P", 90), 1, 0),
    ]
    assert option_record_from_fills(fills) == {
        "winners": 1, "losers": 0, "zeros": 0, "decided": 1,
    }


def test_option_record_keeps_equal_iron_condor_as_one_result():
    day = date(2026, 9, 28)
    expiry = date(2026, 10, 16)
    fills = [
        _fill(day, "SPX", "option_sell_to_open",
              _occ("SPX", "261016", "C", 5000), 1, 150),
        _fill(day, "SPX", "option_buy_to_open",
              _occ("SPX", "261016", "C", 5010), 1, -40),
        _fill(day, "SPX", "option_sell_to_open",
              _occ("SPX", "261016", "P", 4800), 1, 120),
        _fill(day, "SPX", "option_buy_to_open",
              _occ("SPX", "261016", "P", 4790), 1, -30),
        _fill(expiry, "SPX", "option_expired",
              _occ("SPX", "261016", "C", 5000), 1, 0),
        _fill(expiry, "SPX", "option_expired",
              _occ("SPX", "261016", "C", 5010), 1, 0),
        _fill(expiry, "SPX", "option_expired",
              _occ("SPX", "261016", "P", 4800), 1, 0),
        _fill(expiry, "SPX", "option_expired",
              _occ("SPX", "261016", "P", 4790), 1, 0),
    ]
    assert option_record_from_fills(fills) == {
        "winners": 1, "losers": 0, "zeros": 0, "decided": 1,
    }


def test_option_record_keeps_multi_day_long_strangle_as_one_result():
    day = date(2026, 9, 1)
    expiry = date(2026, 9, 18)
    fills = [
        _fill(day, "XYZ", "option_buy_to_open",
              _occ("XYZ", "260918", "C", 110), 1, -200),
        _fill(expiry, "XYZ", "option_sell_to_close",
              _occ("XYZ", "260918", "C", 110), 1, 350),
        _fill(day, "XYZ", "option_buy_to_open",
              _occ("XYZ", "260918", "P", 90), 1, -180),
        _fill(expiry, "XYZ", "option_sell_to_close",
              _occ("XYZ", "260918", "P", 90), 1, 50),
    ]
    # Long call +$150 and long put -$130 net to one +$20 result.
    assert option_record_from_fills(fills) == {
        "winners": 1, "losers": 0, "zeros": 0, "decided": 1,
    }


def test_profile_contract_record_comes_from_fills_not_per_leg_fingerprint():
    from tests.test_trader_story import _BOOK_SUMMARY, _BOOK_TRADES, _book
    novel = compose_novel(_book(), _BOOK_TRADES)
    facts = {f["label"]: f for f in novel["profile"]["facts"]}
    assert facts["Closed option trades"]["value"] == "2W / 0L"
    assert "A spread counts as one" in facts["Closed option trades"]["detail"]
    # The story engine still counts per contract. This page does not
    # copy that fingerprint into the record.
    book = build_book(_BOOK_TRADES, None, None, _BOOK_SUMMARY)
    per_leg = sum(e["stats"]["contract_wins"] for e in book.values())
    assert per_leg == 2


def test_allocate_rounded_parks_the_leftover_dollar():
    shown = allocate_rounded([1.5, 1.5], 3.0)
    assert shown == [1, 2]
    assert sum(shown) == whole_dollars(3.0)
    shown = allocate_rounded([10.4, 10.4], 20.8)
    assert sum(shown) == whole_dollars(20.8)
    assert allocate_rounded([]) == []
    assert allocate_rounded([None, 4.2], 4.2) == [0, 4]


def test_strategy_rows_display_dollars_add_up_to_the_headline():
    named = [
        {"strategy": "Covered Call", "giveback_pct": 10.0, "days_past_peak": 2.0,
         "pnl_given_back": 10.4, "trades": 4, "total_closed": 8},
        {"strategy": "Cash-Secured Put", "giveback_pct": 40.0, "days_past_peak": 6.0,
         "pnl_given_back": 10.4, "trades": 5, "total_closed": 9},
    ]
    small = [{
        "strategy": "Long Call", "pnl_given_back": 80.0,
        "trades": 2, "total_closed": 6,
    }]
    rows, headlines = insights._assemble_exit_timing(
        named, small, 10.4 + 10.4 + 80.0, 11, 40)
    assert [r["strategy"] for r in rows] == [
        "Covered Call", "Cash-Secured Put", "Other strategies"]
    assert rows[-1]["is_other"] is True
    assert rows[-1]["trades"] == 2
    assert sum(r["display_given_back"] for r in rows) == headlines["display_total"]
    assert headlines["display_total"] == whole_dollars(100.8)
    # The percent still ignores the 2-close strategy.
    weight = 4 + 5
    assert round(headlines["avg_giveback"], 1) == round((4 * 10 + 5 * 40) / weight, 1)
    brief = insights._format_exit_timing_brief(headlines, rows)
    assert f"${headlines['display_total']:,.0f}" in brief
    assert "Other strategies:" in brief
    assert "Long Call" not in brief
    assert "not in the percent" in brief


def test_recent_exit_dates_and_totals_are_the_visible_rows():
    rows = [
        {"symbol": "AAA", "strategy": "Covered Call", "actual_pnl": 10.4,
         "peak_pnl": 20.4, "given_back": 10.4, "days_past_peak": 2,
         "close_date": "2024-12-29"},
        {"symbol": "BBB", "strategy": "Covered Call", "actual_pnl": 10.4,
         "peak_pnl": 20.4, "given_back": 10.4, "days_past_peak": 3,
         "close_date": "2026-10-22"},
        {"symbol": "CCC", "strategy": "Covered Call", "actual_pnl": 1.0,
         "peak_pnl": 2.0, "given_back": 4.0, "days_past_peak": 1,
         "close_date": "2024-01-02"},
    ]
    totals = insights.stamp_recent_exits(rows, anchor=date(2026, 10, 27))
    assert rows[0]["close_label"] == "Dec 29, 2024"
    assert "2026" not in rows[1]["close_label"]
    assert rows[1]["close_label"] == "Oct 22"
    visible = [r for r in rows if r["given_back"] > 10]
    assert totals["given_back"] == sum(r["display_given_back"] for r in visible)
    assert totals["actual"] == sum(r["display_actual"] for r in visible)
    assert totals["peak"] == sum(r["display_peak"] for r in visible)
    assert totals["given_back"] == whole_dollars(20.8)
    assert "display_given_back" not in rows[2]
    assert session_date("2024-12-29", anchor=date(2026, 10, 27)) == "Dec 29, 2024"


def test_concentration_uses_the_headline_dollar_when_it_matches():
    cards = [{
        "tag": "Concentration",
        "title": "One symbol accounts for a large share of giveback",
        "stat": "40% of $200",
        "body": "About **40%** of the dollars is on **AAA**.",
        "concentration_pct": 40.0,
        "total_dollars": 200.4,
        "top_symbol": "AAA",
        "muted": "",
    }]
    insights.align_giveback_concentration(cards, 200.4)
    assert cards[0]["stat"] == "40% of $200"
    assert "40%" in cards[0]["body"]
    insights.align_giveback_concentration(cards, 400)
    assert cards[0]["stat"] == "20% of $400"
    assert "20%" in cards[0]["body"]
    cards[0]["concentration_pct"] = 80.0
    cards[0]["total_dollars"] = 300.0
    insights.align_giveback_concentration(cards, 100)
    assert "headline is $100" in cards[0]["muted"]
    assert cards[0]["stat"].startswith("80% of $")
