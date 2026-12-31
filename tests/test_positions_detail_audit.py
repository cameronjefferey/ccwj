"""Positions and Position Detail defects from the December 2026 audit.

Made-up figures only. These pin date-filtered and tag-filtered win-rate
pairing, the reopened-spread key, sort-link escaping, and Positions
links that no longer carry a date window onto Position Detail.
"""

from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]


def _spread_leg(*, open_date, direction, strike, pnl, symbol, strategy="Call Spread", option_type="C"):
    return {
        "strategy": strategy,
        "status": "Closed",
        "total_pnl": pnl,
        "tenant_id": "t",
        "account": "Paper",
        "user_id": 1,
        "symbol": "XYZ",
        "open_date": open_date,
        "close_date": "2026-06-19",
        "option_expiry": "2026-06-19",
        "direction": direction,
        "option_strike": strike,
        "option_type": option_type,
        "trade_symbol": symbol,
        "days_in_trade": 4,
        "realized_pnl": pnl,
        "unrealized_pnl": 0,
        "num_trades": 1,
        "premium_received": max(pnl, 0),
        "premium_paid": abs(min(pnl, 0)),
        "is_winner": pnl > 0,
    }


def test_date_window_rows_pair_two_verticals_as_two_results():
    from app.outcome_units import outcome_win_loss
    from app.positions_page import _rollup_classification_rows

    # A date window that contains both spreads. +140 and -70 stay two
    # results, so the win rate is 50%, not one +70 day at 100%.
    rows = [
        _spread_leg(open_date="2026-04-02", direction="Sold", strike=100, pnl=180, symbol="XYZ-C100"),
        _spread_leg(open_date="2026-04-02", direction="Bought", strike=105, pnl=-40, symbol="XYZ-C105"),
        _spread_leg(open_date="2026-04-02", direction="Sold", strike=110, pnl=-90, symbol="XYZ-C110"),
        _spread_leg(open_date="2026-04-02", direction="Bought", strike=115, pnl=20, symbol="XYZ-C115"),
    ]
    assert outcome_win_loss(rows) == (1, 1)
    rolled = _rollup_classification_rows(pd.DataFrame(rows))
    assert int(rolled.iloc[0]["num_winners"]) == 1
    assert int(rolled.iloc[0]["num_losers"]) == 1
    assert int(rolled.iloc[0]["num_closed_units"]) == 2


def test_tag_rollup_pairs_a_put_spread_the_same_way():
    from app.positions_page import _rollup_classification_rows

    rows = pd.DataFrame([
        _spread_leg(
            open_date="2026-05-08", direction="Sold", strike=90, pnl=70,
            symbol="XYZ-P90", strategy="Put Spread", option_type="P",
        ),
        _spread_leg(
            open_date="2026-05-08", direction="Bought", strike=85, pnl=-20,
            symbol="XYZ-P85", strategy="Put Spread", option_type="P",
        ),
    ])
    rolled = _rollup_classification_rows(rows)
    assert int(rolled.iloc[0]["num_winners"]) == 1
    assert int(rolled.iloc[0]["num_losers"]) == 0
    assert int(rolled.iloc[0]["num_closed_units"]) == 1
    assert float(rolled.iloc[0]["avg_pnl_per_trade"]) == 50


def test_reopened_short_does_not_merge_two_spread_results():
    from app.outcome_units import outcome_win_loss
    from app.positions_page import _rollup_classification_rows

    rows = [
        _spread_leg(open_date="2026-03-02", direction="Sold", strike=100, pnl=80, symbol="XYZ-C100"),
        _spread_leg(open_date="2026-03-02", direction="Bought", strike=105, pnl=-20, symbol="XYZ-C105"),
        _spread_leg(open_date="2026-05-01", direction="Sold", strike=100, pnl=-50, symbol="XYZ-C100"),
        _spread_leg(open_date="2026-05-01", direction="Bought", strike=105, pnl=10, symbol="XYZ-C105"),
    ]
    # Same short symbol, two open dates: +60 and -40, not one +20 result.
    assert outcome_win_loss(rows) == (1, 1)
    rolled = _rollup_classification_rows(pd.DataFrame(rows))
    assert int(rolled.iloc[0]["num_closed_units"]) == 2
    assert int(rolled.iloc[0]["num_winners"]) == 1
    assert int(rolled.iloc[0]["num_losers"]) == 1


def test_sort_header_href_is_escaped_once_after_the_macro():
    from app import app

    with app.test_request_context(
        "/positions?sort=realized&dir=asc&start_date=2026-04-01&end_date=2026-04-30"
    ):
        html = app.jinja_env.from_string(
            "{% macro pos_sort(col) -%}"
            "{{ scoped_url('positions', page=1, sort=col, dir='desc',"
            " start_date='2026-04-01', end_date='2026-04-30') }}"
            "{%- endmacro %}"
            "{{ term_link('Realized', pos_sort('realized')) }}"
        ).render()
    assert 'href="/positions?' in html
    assert "sort=realized" in html
    assert "dir=desc" in html
    assert "&amp;amp;" not in html
    assert html.count("&amp;") >= 1
    assert 'class="ht-term-btn"' in html


def test_symbol_link_from_a_dated_positions_page_omits_the_window():
    from app import app

    with app.test_request_context(
        "/positions?strategy=Buy+and+Hold&start_date=2026-01-01&end_date=2026-01-31"
    ):
        href = app.jinja_env.from_string(
            "{{ scoped_url('position_detail', symbol='XYZ',"
            " strategy='Buy and Hold', status=[], subsector='',"
            " sector='', tag='') }}"
        ).render()
    assert href.startswith("/position/XYZ")
    assert "strategy=Buy" in href
    assert "start_date" not in href
    assert "end_date" not in href


def test_position_detail_does_not_filter_only_the_raw_log_by_date():
    source = (ROOT / "app/position_detail.py").read_text()
    assert 'trades_df["trade_date"] >= start_date' not in source
    assert 'trades_df["trade_date"] <= end_date' not in source
    assert 'request.args.get("start_date"' not in source
    assert 'request.args.get("end_date"' not in source
