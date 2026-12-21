"""Unmapped sectors display as Unclassified and sort last."""

import pandas as pd

from app.sector_labels import (
    UNCLASSIFIED,
    apply_sector_labels,
    canonical_sector_param,
    classify_symbol,
    is_unclassified,
    sort_unclassified_last,
)


def test_etf_and_crypto_fill_a_missing_sector_without_overriding_a_real_one():
    assert classify_symbol("JEPI", "Unknown", "Unknown") == ("Equity Income", "Equity Income")
    assert classify_symbol("QQQ", None, None) == ("Technology", "Nasdaq-100")
    assert classify_symbol("XLK", "", "")[0] == "Technology"
    assert classify_symbol("BTC", "Unknown", "Unknown") == ("Crypto", "Crypto")
    # A warehouse sector wins even when the ticker is in the fallback map.
    assert classify_symbol("SPY", "Financial Services", "Banks") == (
        "Financial Services",
        "Banks",
    )
    assert classify_symbol("AAPL", "Technology", "Unknown") == ("Technology", UNCLASSIFIED)
    assert classify_symbol("DWAC", "Unknown", None) == (UNCLASSIFIED, UNCLASSIFIED)
    assert classify_symbol("SPX", None, None) == ("Index", "Index")
    assert classify_symbol("SPXW", "Unknown", "Unknown") == ("Index", "Index")
    assert classify_symbol("QQQ", None, None) == ("Technology", "Nasdaq-100")
    assert classify_symbol("FB", None, None) == (
        "Communication Services",
        "Communication Services",
    )
    # A real warehouse sector wins over a renamed-ticker fallback.
    assert classify_symbol("FB", "Technology", "Internet") == ("Technology", "Internet")


def test_apply_sector_labels_and_sort_last():
    df = pd.DataFrame([
        {"symbol": "JEPI", "sector": "Unknown", "subsector": "Unknown"},
        {"symbol": "AAPL", "sector": "Technology", "subsector": "Consumer Electronics"},
        {"symbol": "ZZZ", "sector": None, "subsector": None},
    ])
    out = apply_sector_labels(df)
    assert out.loc[0, "sector"] == "Equity Income"
    assert out.loc[1, "sector"] == "Technology"
    assert out.loc[2, "sector"] == UNCLASSIFIED
    labels = sort_unclassified_last(["Unclassified", "Energy", "Technology", "Unknown"])
    assert labels[-2:] == ["Unclassified", "Unknown"]
    assert labels[0] == "Energy"
    assert is_unclassified("Unknown")
    assert is_unclassified(UNCLASSIFIED)
    assert not is_unclassified("Technology")


def test_crypto_strategy_overrides_a_colliding_stock_sector():
    """LINK / USDC inherit a listed stock's yfinance sector. Strategy wins."""
    assert classify_symbol(
        "LINK", "Technology", "Electronic Components", strategy="Crypto",
    ) == ("Crypto", "Crypto")
    assert classify_symbol(
        "USDC", "Communication Services", "Advertising Agencies", strategy="Crypto",
    ) == ("Crypto", "Crypto")
    # SEI on this book is Solaris Energy, not the Sei token.
    assert classify_symbol(
        "SEI", "Energy", "Oil & Gas Equipment & Services", strategy="Buy and Hold",
    ) == ("Energy", "Oil & Gas Equipment & Services")
    assert classify_symbol(
        "SEI", "Energy", "Oil & Gas Equipment & Services", strategy="Long Call",
    ) == ("Energy", "Oil & Gas Equipment & Services")
    # Ticker alone must not override a populated Energy sector.
    assert classify_symbol("SEI", "Energy", "Oil & Gas Equipment & Services") == (
        "Energy",
        "Oil & Gas Equipment & Services",
    )


def test_apply_sector_labels_uses_strategy_when_present():
    df = pd.DataFrame([
        {
            "symbol": "LINK", "strategy": "Crypto",
            "sector": "Technology", "subsector": "Electronic Components",
        },
        {
            "symbol": "USDC", "strategy": "Crypto",
            "sector": "Communication Services", "subsector": "Advertising Agencies",
        },
        {
            "symbol": "SEI", "strategy": "Buy and Hold",
            "sector": "Energy", "subsector": "Oil & Gas Equipment & Services",
        },
        {
            "symbol": "SEI", "strategy": "Long Call",
            "sector": "Energy", "subsector": "Oil & Gas Equipment & Services",
        },
    ])
    out = apply_sector_labels(df)
    assert list(out["sector"]) == ["Crypto", "Crypto", "Energy", "Energy"]
    assert list(out["subsector"]) == ["Crypto", "Crypto",
                                      "Oil & Gas Equipment & Services",
                                      "Oil & Gas Equipment & Services"]
    # Totals are a display remap only — the frame still has every row.
    assert len(out) == 4


def test_crypto_holding_does_not_keep_the_colliding_stock_name():
    from app.sector_labels import display_company_name

    assert display_company_name(
        "LINK", "Interlink Electronics, Inc.", strategy="Crypto",
    ) == "Chainlink"
    assert display_company_name(
        "USDC", "USDATA Corp.", strategy="Crypto",
    ) == "USD Coin (stablecoin)"
    assert display_company_name(
        "SEI", "Solaris Energy Infrastructure, Inc.", strategy="Buy and Hold",
    ) == "Solaris Energy Infrastructure, Inc."
    # A crypto ticker with no seed note omits the name rather than inventing one.
    assert display_company_name("ZZZCOIN", "Some Issuer Inc.", strategy="Crypto") == ""


def test_unknown_bookmark_selects_the_unclassified_bucket():
    assert canonical_sector_param("Unknown") == UNCLASSIFIED
    assert canonical_sector_param("") == ""
    assert canonical_sector_param("Energy") == "Energy"


def test_sector_rollups_move_crypto_strategy_rows_without_changing_totals():
    from app.sectors_page import _sector_rollups

    df = pd.DataFrame([
        {
            "account": "Ira", "symbol": "LINK", "strategy": "Crypto",
            "total_pnl": 9364, "realized_pnl": 9364, "unrealized_pnl": 0,
            "total_premium_received": 0, "total_dividend_income": 0,
            "total_return": 9364, "num_individual_trades": 2,
            "num_winners": 1, "num_losers": 0,
            "sector": "Technology", "subsector": "Electronic Components",
        },
        {
            "account": "Ira", "symbol": "USDC", "strategy": "Crypto",
            "total_pnl": -12, "realized_pnl": -12, "unrealized_pnl": 0,
            "total_premium_received": 0, "total_dividend_income": 0,
            "total_return": -12, "num_individual_trades": 1,
            "num_winners": 0, "num_losers": 1,
            "sector": "Communication Services", "subsector": "Advertising Agencies",
        },
        {
            "account": "Ira", "symbol": "SEI", "strategy": "Buy and Hold",
            "total_pnl": 40, "realized_pnl": 40, "unrealized_pnl": 0,
            "total_premium_received": 0, "total_dividend_income": 0,
            "total_return": 40, "num_individual_trades": 1,
            "num_winners": 1, "num_losers": 0,
            "sector": "Energy", "subsector": "Oil & Gas Equipment & Services",
        },
    ])
    roll = _sector_rollups(df)
    by_sector = {row["sector"]: row for row in roll["sector_rows"]}
    assert "Crypto" in by_sector
    assert by_sector["Crypto"]["num_symbols"] == 2
    assert float(by_sector["Crypto"]["total_pnl"]) == 9352
    assert "Technology" not in by_sector
    assert "Communication Services" not in by_sector
    assert by_sector["Energy"]["num_symbols"] == 1
    assert float(roll["kpis"]["total_pnl"]) == 9392
    assert int(roll["kpis"]["num_trades"]) == 4


def test_sector_cards_sort_unclassified_last():
    from app.sectors_page import _sector_rollups

    df = pd.DataFrame([
        {
            "account": "Ira", "symbol": "ZZZ", "strategy": "Buy and Hold",
            "total_pnl": 5000, "realized_pnl": 5000, "unrealized_pnl": 0,
            "total_premium_received": 0, "total_dividend_income": 0,
            "total_return": 5000, "num_individual_trades": 2,
            "num_winners": 1, "num_losers": 1,
            "sector": "Unknown", "subsector": "Unknown",
        },
        {
            "account": "Ira", "symbol": "AAPL", "strategy": "Buy and Hold",
            "total_pnl": 10, "realized_pnl": 10, "unrealized_pnl": 0,
            "total_premium_received": 0, "total_dividend_income": 0,
            "total_return": 10, "num_individual_trades": 1,
            "num_winners": 1, "num_losers": 0,
            "sector": "Technology", "subsector": "Consumer Electronics",
        },
    ])
    roll = _sector_rollups(df)
    names = [row["sector"] for row in roll["sector_rows"]]
    assert names[-1] == UNCLASSIFIED
    assert "Unknown" not in names
    assert names[0] == "Technology"


def test_discovery_lab_copy_is_plain():
    from pathlib import Path

    insights = Path("app/insights.py").read_text()
    template = Path("app/templates/insights.html").read_text()
    banned = [
        "curves other platforms",
        "broker blotter",
        "almost anyone",
        "Retail risk tools",
        "no other retail tool",
        "Evidence-backed, not adjectives",
    ]
    blob = insights + template
    for phrase in banned:
        assert phrase not in blob
