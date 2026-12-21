"""Display labels for sector / subsector.

The warehouse stores ``Unknown`` when yfinance has no sector. That string
shows up as a sector card and a fit-matrix column. Map symbols we can
identify (broad ETFs, sector ETFs, crypto) and label the rest
``Unclassified``, which sorts after every named sector.

A real sector from the warehouse is left alone, except when the row's
strategy is Crypto. yfinance keys off the ticker, so a crypto holding
whose ticker matches a listed stock (LINK, USDC) otherwise inherits that
stock's sector. The strategy is the holding's identity; the ticker alone
is not — SEI is Solaris Energy on this book, and those rows stay Energy.
This is a display remap, not a dbt change, so the page updates without a
warehouse rebuild.
"""

import csv
from pathlib import Path

UNCLASSIFIED = "Unclassified"

# Blank / sentinel values. "other" is included so an older label sorts
# with the unclassified bucket.
_SENTINELS = frozenset({
    "", "unknown", "unclassified", "other", "none", "null", "nan", "n/a", "na",
})

# Fallback only — used when the warehouse sector is missing. Values follow
# the labels yfinance already uses for single-name stocks (Technology,
# Financial Services, …) so a mapped ETF sits with those cards.
_ETF_SECTORS = {
    "XLK": ("Technology", "Technology"),
    "VGT": ("Technology", "Technology"),
    "XLF": ("Financial Services", "Financial Services"),
    "XLE": ("Energy", "Energy"),
    "XLV": ("Healthcare", "Healthcare"),
    "XLY": ("Consumer Cyclical", "Consumer Cyclical"),
    "XLP": ("Consumer Defensive", "Consumer Defensive"),
    "XLI": ("Industrials", "Industrials"),
    "XLB": ("Basic Materials", "Basic Materials"),
    "XLRE": ("Real Estate", "Real Estate"),
    "VNQ": ("Real Estate", "Real Estate"),
    "XLU": ("Utilities", "Utilities"),
    "XLC": ("Communication Services", "Communication Services"),
    "SMH": ("Technology", "Semiconductors"),
    "SOXX": ("Technology", "Semiconductors"),
    "QQQ": ("Technology", "Nasdaq-100"),
    "QQQM": ("Technology", "Nasdaq-100"),
    "SPY": ("Broad Market", "Broad Market"),
    "VOO": ("Broad Market", "Broad Market"),
    "IVV": ("Broad Market", "Broad Market"),
    "VTI": ("Broad Market", "Broad Market"),
    "ITOT": ("Broad Market", "Broad Market"),
    "IWM": ("Broad Market", "Small Cap"),
    "DIA": ("Broad Market", "Dow Jones"),
    "JEPI": ("Equity Income", "Equity Income"),
    "JEPQ": ("Equity Income", "Equity Income"),
    "SCHD": ("Equity Income", "Equity Income"),
    "VYM": ("Equity Income", "Equity Income"),
    "TLT": ("Fixed Income", "Fixed Income"),
    "IEF": ("Fixed Income", "Fixed Income"),
    "BND": ("Fixed Income", "Fixed Income"),
    "AGG": ("Fixed Income", "Fixed Income"),
    "GLD": ("Commodities", "Gold"),
    "IAU": ("Commodities", "Gold"),
    "SLV": ("Commodities", "Silver"),
    "IBIT": ("Crypto", "Crypto"),
    "FBTC": ("Crypto", "Crypto"),
    "BITO": ("Crypto", "Crypto"),
    # Cash-settled index roots have no yfinance sector. Weekly aliases
    # share the parent index so SPX and SPXW land on the same card.
    "SPX": ("Index", "Index"),
    "SPXW": ("Index", "Index"),
    "XSP": ("Index", "Index"),
    "NDX": ("Index", "Index"),
    "NDXP": ("Index", "Index"),
    "RUT": ("Index", "Index"),
    "RUTW": ("Index", "Index"),
    "VIX": ("Index", "Index"),
    "DJX": ("Index", "Index"),
    "OEX": ("Index", "Index"),
    "XEO": ("Index", "Index"),
    "RVX": ("Index", "Index"),
}

# A ticker that changed names. Used only when the warehouse has no sector.
_RENAMED_SYMBOLS = {
    "FB": ("Communication Services", "Communication Services"),
}


def _crypto_seed_path():
    return Path(__file__).resolve().parents[1] / "dbt" / "seeds" / "crypto_symbols.csv"


def _load_crypto_seed():
    """Return (symbols, notes) from the crypto seed. Notes are the asset names."""
    symbols = set()
    notes = {}
    path = _crypto_seed_path()
    try:
        with path.open(newline="") as handle:
            reader = csv.DictReader(handle)
            for row in reader:
                symbol = str(row.get("symbol") or "").strip().upper()
                if not symbol:
                    continue
                symbols.add(symbol)
                note = str(row.get("note") or "").strip()
                if note:
                    notes[symbol] = note
    except OSError:
        return frozenset(), {}
    return frozenset(symbols), notes


CRYPTO_SYMBOLS, CRYPTO_ASSET_NAMES = _load_crypto_seed()


def is_unclassified(value) -> bool:
    """True for blank, Unknown, Unclassified, and the same sentinels."""
    return str(value or "").strip().lower() in _SENTINELS


def _strategy_text(strategy) -> str:
    """Normalize a strategy cell. Blank and NaN are missing, not a label."""
    if strategy is None:
        return ""
    try:
        if strategy != strategy:  # NaN
            return ""
    except Exception:
        pass
    text = str(strategy).strip()
    if text.lower() in {"", "nan", "none", "null"}:
        return ""
    return text


def is_crypto_strategy(strategy) -> bool:
    """True when the row's strategy is Crypto. Ticker is not consulted."""
    return _strategy_text(strategy).lower() == "crypto"


def strategies_are_crypto(strategies) -> bool:
    """True when every named strategy is Crypto. Empty input is not crypto."""
    names = [_strategy_text(s) for s in (strategies or [])]
    names = [n for n in names if n]
    return bool(names) and all(is_crypto_strategy(n) for n in names)


def crypto_asset_name(symbol):
    """Seed note for a crypto ticker, or None. Does not invent a name."""
    return CRYPTO_ASSET_NAMES.get(str(symbol or "").strip().upper())


def display_company_name(symbol, company_name, strategy=None):
    """Company name for display.

    A Crypto-strategy holding must not show the colliding stock's issuer.
    Use the seed note when that ticker is on the crypto list; otherwise
    omit the name. Non-crypto rows keep the warehouse company name.
    """
    if is_crypto_strategy(strategy):
        return crypto_asset_name(symbol) or ""
    return company_name


def canonical_sector_param(value) -> str:
    """Map a ``?sector=`` bookmark of Unknown onto the display label.

    An empty query param stays empty (no filter). Unknown / Unclassified
    / Other all select the unclassified bucket.
    """
    text = str(value or "").strip()
    if not text:
        return ""
    if text.lower() in {"unknown", "unclassified", "other"}:
        return UNCLASSIFIED
    return text


def classify_symbol(symbol, sector, subsector=None, strategy=None):
    """Return ``(sector, subsector)`` for display.

    A Crypto strategy displays as Crypto even when the warehouse sector
    is populated. Otherwise a populated warehouse sector wins. Missing
    sectors fall through to the ETF map, then the crypto list, then
    Unclassified. The ticker crypto list only fills a missing sector
    when the caller has no strategy; a non-Crypto strategy is not
    remapped from the ticker.
    """
    if is_crypto_strategy(strategy):
        return "Crypto", "Crypto"
    sym = str(symbol or "").strip().upper()
    sec_missing = is_unclassified(sector)
    sub_missing = is_unclassified(subsector)
    if not sec_missing:
        sub = UNCLASSIFIED if sub_missing else str(subsector).strip()
        return str(sector).strip(), sub
    mapped = _ETF_SECTORS.get(sym) or _RENAMED_SYMBOLS.get(sym)
    if mapped:
        return mapped
    if not _strategy_text(strategy) and sym in CRYPTO_SYMBOLS:
        return "Crypto", "Crypto"
    sub = UNCLASSIFIED if sub_missing else str(subsector).strip()
    return UNCLASSIFIED, sub


def apply_sector_labels(
    df,
    symbol_col="symbol",
    sector_col="sector",
    subsector_col="subsector",
    strategy_col="strategy",
):
    """Relabel sector / subsector columns in place-safe copy. No-op without a symbol column.

    When ``strategy_col`` is present, a Crypto strategy remaps that row
    to Crypto. Frames with no strategy column keep the previous rule:
    a populated warehouse sector wins, and the ticker list only fills a
    missing sector.
    """
    if df is None or getattr(df, "empty", True):
        return df
    if symbol_col not in getattr(df, "columns", []):
        return df
    if sector_col not in df.columns and subsector_col not in df.columns:
        return df
    out = df.copy()
    symbols = out[symbol_col].tolist()
    sectors = out[sector_col].tolist() if sector_col in out.columns else [None] * len(out)
    subs = out[subsector_col].tolist() if subsector_col in out.columns else [None] * len(out)
    strategies = (
        out[strategy_col].tolist() if strategy_col in out.columns else [None] * len(out)
    )
    new_sec = []
    new_sub = []
    for sym, sec, sub, strat in zip(symbols, sectors, subs, strategies):
        ns, nsub = classify_symbol(sym, sec, sub, strategy=strat)
        new_sec.append(ns)
        new_sub.append(nsub)
    if sector_col in out.columns:
        out[sector_col] = new_sec
    if subsector_col in out.columns:
        out[subsector_col] = new_sub
    return out


def sort_unclassified_last(labels):
    """Named sectors keep their incoming order. Unclassified goes last."""
    head = []
    tail = []
    for label in labels:
        if is_unclassified(label):
            tail.append(label)
        else:
            head.append(label)
    return head + tail
