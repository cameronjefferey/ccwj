"""Positions and Position Detail defects from the December 2026 audit.

Made-up figures only. These pin the date-filter grain, the strategy
filter on the raw log, the chart cliff, and the Positions links that
used to carry a date window the detail page only applied to fills.
"""

from pathlib import Path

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


def test_position_trades_query_carries_strategy_for_the_raw_log():
    source = (ROOT / "app/position_detail.py").read_text()
    query = source.split("POSITION_TRADES_QUERY", 1)[1].split(
        "POSITION_CURRENT_QUERY", 1
    )[0]
    assert "sc.strategy" in query
    assert "int_strategy_classification" in query
    assert "h.tenant_id" in query


def test_strategy_filter_does_not_snap_the_whole_symbol_chart():
    source = (ROOT / "app/position_detail.py").read_text()
    assert "if not selected_strategy:" in source
    assert "_snap_position_chart_terminal_to_breakdown" in source
    page = (ROOT / "app/templates/position_detail.html").read_text()
    assert "Chart is every strategy on this symbol" in page
    assert "selected_strategy=selected_strategy" in source
