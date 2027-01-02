#!/usr/bin/env python
"""Collapse already-landed history fills that the merge key missed.

Warehouse run 33132317666 / 33140422151 (2026-08-28) failed
``stg_history_no_duplicate_fills_per_tenant`` with 153 groups after a
Schwab CSV upload landed on a SnapTrade tenant. Date-padding dropped 0;
Qualified vs Cash Dividend dropped 1 of 11,274. Leftover pairs still
differ in the raw seed by CSV ``--`` / ``N/A`` Quantity-Price (BQ
``safe_cast`` → NULL) and Amount ``""`` vs ``0`` (``coalesce`` → 0).
A later pass also collapses Schwab CSV cent-rounded Price (``$58.97``)
vs SnapTrade fill Price (``58.965``) when Amount proceeds match
(jefflsmith JEPQ IRA, Aug 2026).

This script re-runs the same per-tenant fill grain as
``app.upload._dedup_history_rows`` (date pad + staging action + CHECK 1
amount) against the raw ``trade_history`` seed and WRITE_TRUNCATEs if
anything changed. The warehouse workflow calls it before the first dbt
build so the test sees a clean seed. No-op when already clean.

Flask-free: the warehouse job has BigQuery credentials but not
SECRET_KEY / Postgres. Helpers are inlined from ``app/upload.py`` and
pinned by ``tests/test_repair_history_fill_dedup.py``.

Usage:
    python scripts/repair_history_fill_dedup.py
    python scripts/repair_history_fill_dedup.py --dry-run
"""
from __future__ import annotations

import argparse
import os
import sys

import pandas as pd
from google.cloud import bigquery

# Inlined from app.upload so this script can run in the warehouse job
# without booting Flask (SECRET_KEY / Postgres are not set there).
from datetime import date, datetime
import re

_DATE_MDY_RE = re.compile(r"(\d{1,2})/(\d{1,2})/(\d{4})")
_DATE_ISO_RE = re.compile(r"(\d{4})-(\d{2})-(\d{2})")
_DATE_ISO_SLASH_RE = re.compile(r"^(\d{4})/(\d{2})/(\d{2})")
_DATE_MDY_YY_RE = re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{2})(?:\s|$)")
_CROSS_SOURCE_PRICE_DP = 4
_CROSS_SOURCE_AMOUNT_DP = 2

PROJECT = os.environ.get("BQ_RAW_PROJECT", "ccwj-dbt").strip()
DATASET = (os.environ.get("BQ_RAW_DATASET") or "analytics_raw").strip()
TABLE = f"{PROJECT}.{DATASET}.trade_history"
_ROW_SEQ = "_row_seq"
# Refuse to write if we'd drop more than this fraction — a grain bug
# that collapsed unrelated rows is worse than a red dbt test.
_MAX_DROP_FRACTION = 0.25

HISTORY_SEED_COLUMNS = [
    "Account", "user_id", "tenant_id",
    "Date", "Action", "Symbol", "Description",
    "Quantity", "Price", "fees_and_comm", "Amount",
    "source_id",
]


def _load_fill_identity():
    """Load the Flask-free identity helper without importing ``app``."""
    import importlib.util
    from pathlib import Path
    path = Path(__file__).resolve().parents[1] / "app" / "history_fill_identity.py"
    spec = importlib.util.spec_from_file_location("history_fill_identity", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


_fill_identity = _load_fill_identity()


# Mirrors app.upload._BLANK_NUMERIC_SENTINELS (run 33140422151).
_BLANK_NUMERIC_SENTINELS = frozenset({
    "--", "---", "—", "–", "n/a", "#n/a", "na", "#na", "null",
})


def _canonicalize_seed_cell(value):
    if value is None:
        return ""
    if isinstance(value, float) and pd.isna(value):
        return ""
    s = str(value).strip()
    if not s or s.lower() in ("nan", "none", "<na>"):
        return ""
    if s.lower() in _BLANK_NUMERIC_SENTINELS:
        return ""
    # Strip every ``$`` (not just a leading one). Schwab debits write
    # ``-$4,600.00``; leading-only strip left those cells non-numeric
    # (warehouse run 33141412571).
    s_num = s.replace(",", "").replace("$", "").strip()
    if len(s_num) >= 2 and s_num[0] == "(" and s_num[-1] == ")":
        s_num = "-" + s_num[1:-1].strip()
    try:
        f = float(s_num)
    except (TypeError, ValueError):
        return s
    if pd.isna(f):
        return ""
    out = f"{f:.6f}".rstrip("0").rstrip(".")
    if out in ("", "-"):
        return "0"
    if out == "-0":
        return "0"
    return out


def _canonicalize_date_mdy(value):
    if value is None:
        return ""
    if isinstance(value, float) and pd.isna(value):
        return ""
    if isinstance(value, datetime):
        return value.strftime("%m/%d/%Y")
    if isinstance(value, date):
        return value.strftime("%m/%d/%Y")
    s = str(value).strip()
    if not s or s.lower() in ("nan", "none", "<na>"):
        return ""
    m = _DATE_MDY_RE.search(s)
    if m:
        month, day, year = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            return date(year, month, day).strftime("%m/%d/%Y")
        except ValueError:
            return s
    m = _DATE_ISO_RE.search(s)
    if m:
        year, month, day = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            return date(year, month, day).strftime("%m/%d/%Y")
        except ValueError:
            return s
    m = _DATE_ISO_SLASH_RE.search(s)
    if m:
        year, month, day = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            return date(year, month, day).strftime("%m/%d/%Y")
        except ValueError:
            return s
    m = _DATE_MDY_YY_RE.search(s)
    if m:
        month, day, year = int(m.group(1)), int(m.group(2)), int(m.group(3))
        year += 2000 if year < 100 else 0
        try:
            return date(year, month, day).strftime("%m/%d/%Y")
        except ValueError:
            return s
    return s


def _canonicalize_key_cell(col, value):
    if str(col).lower() == "date":
        return _canonicalize_date_mdy(value)
    return _canonicalize_seed_cell(value)


# Mirrors stg_history.sql cleaned.action — must stay in lockstep with
# app.upload._STG_HISTORY_ACTION (run 33139304912: date-padding repair
# dropped 0 because CSV Qualified Dividend ≠ SnapTrade Cash Dividend).
_STG_HISTORY_ACTION = {
    "buy": "equity_buy",
    "sell": "equity_sell",
    "sell short": "equity_sell_short",
    "sell to open": "option_sell_to_open",
    "buy to close": "option_buy_to_close",
    "buy to open": "option_buy_to_open",
    "sell to close": "option_sell_to_close",
    "expired": "option_expired",
    "assigned": "option_assigned",
    "exchange or exercise": "option_exercised",
    "qualified dividend": "dividend",
    "cash dividend": "dividend",
    "special dividend": "dividend",
    "special qual div": "dividend",
    "pr yr cash div": "dividend",
    "margin interest": "margin_interest",
    "credit interest": "credit_interest",
    "adr mgmt fee": "adr_fee",
    "deposit": "cash_transfer",
    "withdrawal": "cash_transfer",
    "cash transfer": "cash_transfer",
    "funds received": "cash_transfer",
    "moneylink transfer": "cash_transfer",
    "journal": "cash_transfer",
}
_STG_CASH_OUT_ACTIONS = {
    "equity_buy", "option_buy_to_open", "option_buy_to_close",
    "margin_interest", "adr_fee",
}
_STG_CASH_IN_ACTIONS = {
    "equity_sell", "equity_sell_short", "option_sell_to_open",
    "option_sell_to_close", "dividend", "credit_interest",
}
_SOURCE_ID_FILL_ACTIONS = frozenset({
    "equity_buy", "equity_sell", "equity_sell_short",
    "option_buy_to_open", "option_buy_to_close",
    "option_sell_to_open", "option_sell_to_close",
})


def _normalize_history_action(value):
    if value is None:
        return ""
    if isinstance(value, float) and pd.isna(value):
        return ""
    s = str(value).strip()
    if not s or s.lower() in ("nan", "none", "<na>"):
        return ""
    return _STG_HISTORY_ACTION.get(s.lower(), "other")


def _canonicalize_stg_amount(action, amount):
    base = _canonicalize_seed_cell(amount)
    if base == "":
        return "0"
    try:
        f = float(base)
    except (TypeError, ValueError):
        return "0"
    norm = _normalize_history_action(action)
    if norm in _STG_CASH_OUT_ACTIONS:
        f = -abs(f)
    elif norm in _STG_CASH_IN_ACTIONS:
        f = abs(f)
    return _canonicalize_seed_cell(f)


def _canonicalize_cross_source_price(value):
    base = _canonicalize_seed_cell(value)
    if base == "":
        return ""
    try:
        f = round(float(base), _CROSS_SOURCE_PRICE_DP)
    except (TypeError, ValueError):
        return base
    out = f"{f:.{_CROSS_SOURCE_PRICE_DP}f}".rstrip("0").rstrip(".")
    if out in ("", "-", "-0"):
        return "0"
    return out


def _canonicalize_cross_source_amount(action, amount):
    base = _canonicalize_stg_amount(action, amount)
    try:
        f = round(float(base), _CROSS_SOURCE_AMOUNT_DP)
    except (TypeError, ValueError):
        return base
    return _canonicalize_seed_cell(f)


# Keep in lockstep with app.upload._cross_source_fill_date. stg_history
# caps a close at the contract expiry; the seed date stays the posting
# day. Run 37090194526 failed CHECK 2 on that cap (BE 03/06/26).
_CROSS_SOURCE_CLOSE_ACTIONS = frozenset({
    "option_buy_to_close", "option_sell_to_close",
    "option_expired", "option_assigned", "option_exercised",
})
_AS_OF_MDY4_RE = re.compile(
    r"(?i)\bas of\s+(\d{1,2})/(\d{1,2})/(\d{4})\b"
)
_AS_OF_MDY2_RE = re.compile(
    r"(?i)\bas of\s+(\d{1,2})/(\d{1,2})/(\d{2})\b"
)
_OCC_EXPIRY_RE = re.compile(
    r"([A-Z][A-Z0-9.\-]{0,5})\s*(\d{2})(\d{2})(\d{2})[CP]\d{8}",
    re.IGNORECASE,
)
_LONG_EXPIRY_RE = re.compile(
    r"([A-Z][A-Z0-9.\-]{0,5})\s+(\d{1,2})/(\d{1,2})/(\d{4})\s+"
    r"\d+(?:\.\d+)?\s+[CP]\b",
    re.IGNORECASE,
)


def _parse_mdy_date(month, day, year):
    try:
        return date(int(year), int(month), int(day))
    except (TypeError, ValueError):
        return None


def _as_of_date_from_text(text):
    if text is None:
        return None
    s = str(text)
    match = _AS_OF_MDY4_RE.search(s)
    if match:
        return _parse_mdy_date(match.group(1), match.group(2), match.group(3))
    match = _AS_OF_MDY2_RE.search(s)
    if not match:
        return None
    year = int(match.group(3))
    year += 2000 if year < 80 else 1900
    return _parse_mdy_date(match.group(1), match.group(2), year)


def _option_expiry_from_symbol(symbol):
    if symbol is None:
        return None
    text = str(symbol).upper()
    match = _OCC_EXPIRY_RE.search(text)
    if match:
        return _parse_mdy_date(
            match.group(3), match.group(4), 2000 + int(match.group(2)),
        )
    match = _LONG_EXPIRY_RE.search(text)
    if not match:
        return None
    return _parse_mdy_date(match.group(2), match.group(3), match.group(4))


def _cross_source_fill_date(action, symbol, raw_date, description=""):
    posted = _canonicalize_date_mdy(raw_date)
    if _normalize_history_action(action) not in _CROSS_SOURCE_CLOSE_ACTIONS:
        return posted
    posted_d = None
    if posted:
        try:
            posted_d = datetime.strptime(posted, "%m/%d/%Y").date()
        except ValueError:
            posted_d = None
    candidate = _as_of_date_from_text(description) or posted_d
    if candidate is None:
        return posted
    expiry = _option_expiry_from_symbol(symbol)
    chosen = candidate
    if expiry is not None and candidate > expiry:
        chosen = expiry
    return chosen.strftime("%m/%d/%Y")


def _dedup_history_rows(df, seed_columns):
    """Same grain as ``app.upload._dedup_history_rows`` (staging action)."""
    if df is None or df.empty:
        return df
    if "source_id" not in df.columns:
        df = df.copy()
        df["source_id"] = ""
    # SnapTrade activity ids are not stable for non-fill events. Preserve
    # broker identity only where a priced trade fill needs it to distinguish
    # two otherwise-identical orders; repair any already-stamped non-fills.
    action_col = next(
        (c for c in df.columns if str(c).lower() == "action"), None,
    )
    symbol_col = next(
        (c for c in df.columns if str(c).lower() == "symbol"), None,
    )
    price_col = next(
        (c for c in df.columns if str(c).lower() == "price"), None,
    )
    if all((action_col, symbol_col, price_col)):
        eligible_source_id = (
            df[action_col].map(_normalize_history_action).isin(
                _SOURCE_ID_FILL_ACTIONS
            )
            & df[symbol_col].map(lambda v: _canonicalize_seed_cell(v) != "")
            & df[price_col].map(lambda v: _canonicalize_seed_cell(v) != "")
            & ~df["source_id"].map(
                _fill_identity.normalize_source_id
            ).str.endswith(":reinvest")
        )
        if bool((~eligible_source_id).any()):
            df = df.copy()
            df["source_id"] = df["source_id"].astype("object")
            df.loc[~eligible_source_id, "source_id"] = ""
    sid = df["source_id"].map(_fill_identity.normalize_source_id)
    identified = sid != ""
    if bool(identified.any()):
        keyed = df.loc[identified].copy()
        keyed["_sid"] = sid.loc[identified]
        keyed["_tid"] = (
            df.loc[identified, "tenant_id"].map(lambda v: str(v or "").strip())
            if "tenant_id" in df.columns
            else ""
        )
        keep_ids = ~keyed.duplicated(subset=["_tid", "_sid"], keep="last")
        drop_ids = set(keyed.index[~keep_ids])
        if drop_ids:
            df = df.drop(index=list(drop_ids)).reset_index(drop=True)
    key_cols = [
        c for c in seed_columns
        if str(c).lower() not in ("account", "user_id", "source_id")
    ]
    if not key_cols:
        return df
    canon = df[key_cols].copy()
    for c in key_cols:
        if c in canon.columns:
            canon[c] = canon[c].map(lambda v, _c=c: _canonicalize_key_cell(_c, v))
    groups = {}
    for pos in range(len(df)):
        key = tuple(canon.iloc[pos][c] for c in key_cols)
        groups.setdefault(key, []).append(pos)
    drop_exact = set()
    for positions in groups.values():
        drop_exact |= _fill_identity.collapse_positions_by_identity(
            positions,
            lambda pos: _fill_identity.normalize_source_id(df.iloc[pos]["source_id"]),
            lambda pos: (
                0 if _fill_identity.normalize_source_id(df.iloc[pos]["source_id"]) else 1,
                -pos,
            ),
        )
    if drop_exact:
        df = df.loc[[i not in drop_exact for i in range(len(df))]].reset_index(drop=True)

    cross_key_lower = {"date", "action", "symbol", "quantity", "price"}
    cross_key_cols = [
        c for c in seed_columns
        if str(c).lower() in cross_key_lower
    ]
    if len(cross_key_cols) < len(cross_key_lower) or "Description" not in df.columns:
        return df

    df = df.reset_index(drop=True)
    sym_col = next((c for c in df.columns if str(c).lower() == "symbol"), None)
    price_col = next((c for c in cross_key_cols if str(c).lower() == "price"), None)
    sym_blank = df[sym_col].map(lambda v: _canonicalize_seed_cell(v) == "")
    price_blank = df[price_col].map(lambda v: _canonicalize_seed_cell(v) == "")
    eligible = ~(sym_blank | price_blank)

    canon2 = df[cross_key_cols].copy()
    for c in cross_key_cols:
        if c == price_col:
            canon2[c] = canon2[c].map(_canonicalize_cross_source_price)
        elif str(c).lower() == "action":
            canon2[c] = df[c].map(_normalize_history_action)
        elif str(c).lower() == "date":
            action_name = next(
                (k for k in cross_key_cols if str(k).lower() == "action"),
                None,
            )
            canon2[c] = [
                _cross_source_fill_date(
                    df.iloc[i][action_name] if action_name else "",
                    df.iloc[i][sym_col] if sym_col else "",
                    df.iloc[i][c],
                    df.iloc[i]["Description"],
                )
                for i in range(len(df))
            ]
        else:
            canon2[c] = canon2[c].map(lambda v, _c=c: _canonicalize_key_cell(_c, v))
    groups = {}
    for pos in range(len(df)):
        if not bool(eligible.iloc[pos]):
            continue
        key = tuple(canon2.iloc[pos][c] for c in cross_key_cols)
        groups.setdefault(key, []).append(pos)
    drop_positions = set()
    for positions in groups.values():
        drop_positions |= _fill_identity.collapse_positions_by_identity(
            positions,
            lambda pos: _fill_identity.normalize_source_id(
                df.iloc[pos]["source_id"] if "source_id" in df.columns else ""
            ),
            lambda pos: (-len(str(df.at[pos, "Description"] or "")), pos),
        )
    if drop_positions:
        keep_mask2 = [i not in drop_positions for i in range(len(df))]
        df = df.loc[keep_mask2].reset_index(drop=True)

    amount_col = next((c for c in seed_columns if str(c).lower() == "amount"), None)
    date_col = next((c for c in seed_columns if str(c).lower() == "date"), None)
    action_col = next((c for c in seed_columns if str(c).lower() == "action"), None)
    qty_col = next((c for c in seed_columns if str(c).lower() == "quantity"), None)
    if not all([amount_col, date_col, action_col, qty_col, sym_col, price_col]):
        return df

    df = df.reset_index(drop=True)
    # Match app.upload pass 3 exactly. Cash transfers often have no symbol
    # (SnapTrade Deposit vs CSV Funds Received / cash-only Journal), but are
    # still cross-source aliases at the same date+amount grain.
    eligible3 = (
        df[sym_col].map(lambda v: _canonicalize_seed_cell(v) != "")
        | df[action_col].map(
            lambda v: _normalize_history_action(v) == "cash_transfer"
        )
    )
    groups3 = {}
    for pos in range(len(df)):
        if not bool(eligible3.iloc[pos]):
            continue
        key3 = (
            _canonicalize_date_mdy(df.iloc[pos][date_col]),
            _normalize_history_action(df.iloc[pos][action_col]),
            _canonicalize_seed_cell(df.iloc[pos][sym_col]),
            _canonicalize_seed_cell(df.iloc[pos][qty_col]),
            _canonicalize_seed_cell(df.iloc[pos][price_col]),
            _canonicalize_stg_amount(
                df.iloc[pos][action_col], df.iloc[pos][amount_col],
            ),
        )
        groups3.setdefault(key3, []).append(pos)
    drop3 = set()
    for positions in groups3.values():
        drop3 |= _fill_identity.collapse_positions_by_identity(
            positions,
            lambda pos: _fill_identity.normalize_source_id(df.iloc[pos]["source_id"]),
            lambda pos: (-len(str(df.at[pos, "Description"] or "")), pos),
        )
    if drop3:
        keep_mask3 = [i not in drop3 for i in range(len(df))]
        df = df.loc[keep_mask3].reset_index(drop=True)

    df = df.reset_index(drop=True)
    qty_blank = df[qty_col].map(lambda v: _canonicalize_seed_cell(v) == "")
    eligible4 = (
        df[sym_col].map(lambda v: _canonicalize_seed_cell(v) != "")
        & ~qty_blank
    )
    groups4 = {}
    for pos in range(len(df)):
        if not bool(eligible4.iloc[pos]):
            continue
        key4 = (
            _canonicalize_date_mdy(df.iloc[pos][date_col]),
            _normalize_history_action(df.iloc[pos][action_col]),
            _canonicalize_seed_cell(df.iloc[pos][sym_col]),
            _canonicalize_seed_cell(df.iloc[pos][qty_col]),
            _canonicalize_cross_source_amount(
                df.iloc[pos][action_col], df.iloc[pos][amount_col],
            ),
        )
        groups4.setdefault(key4, []).append(pos)
    drop4 = set()
    for positions in groups4.values():
        drop4 |= _fill_identity.collapse_positions_by_identity(
            positions,
            lambda pos: _fill_identity.normalize_source_id(df.iloc[pos]["source_id"]),
            lambda pos: (-len(str(df.at[pos, "Description"] or "")), pos),
        )
    if not drop4:
        return df
    keep_mask4 = [i not in drop4 for i in range(len(df))]
    return df.loc[keep_mask4].reset_index(drop=True)


def dedup_history_by_tenant(df: pd.DataFrame) -> pd.DataFrame:
    """Run fill dedup independently per tenant_id (never across tenants)."""
    if df is None or df.empty:
        return df
    for col in HISTORY_SEED_COLUMNS:
        if col not in df.columns:
            df[col] = ""
    parts = []
    work = df.copy()
    work["__tid"] = work["tenant_id"].fillna("").astype(str)
    for _, grp in work.groupby("__tid", sort=False, dropna=False):
        grp = grp.drop(columns=["__tid"])
        cleaned = _dedup_history_rows(grp.copy(), HISTORY_SEED_COLUMNS)
        # Persist the padded Date so the next SnapTrade/CSV merge keys match.
        if "Date" in cleaned.columns:
            cleaned["Date"] = cleaned["Date"].map(
                lambda v: _canonicalize_date_mdy(v) or v
            )
        # Persist stripped numerics so stg_history safe_cast sees 42.5
        # not ``$42.50`` (which becomes NULL then coalesce 0).
        for col in ("Quantity", "Price", "Amount", "fees_and_comm"):
            if col in cleaned.columns:
                cleaned[col] = cleaned[col].map(_canonicalize_seed_cell)
        parts.append(cleaned)
    if not parts:
        return df
    return pd.concat(parts, ignore_index=True)[HISTORY_SEED_COLUMNS]


def _log_remaining_staging_dups(df: pd.DataFrame, limit: int = 8) -> None:
    """If the Python grain still misses a stg_history collision, print it."""
    if df is None or df.empty:
        return
    work = df.copy()
    work["__k"] = list(zip(
        work["tenant_id"].map(lambda v: str(v).strip()),
        work["Date"].map(_canonicalize_date_mdy),
        work["Action"].map(_normalize_history_action),
        work["Symbol"].map(_canonicalize_seed_cell),
        work["Quantity"].map(_canonicalize_seed_cell),
        work["Price"].map(_canonicalize_seed_cell),
        [
            _canonicalize_stg_amount(a, amt)
            for a, amt in zip(work["Action"], work["Amount"])
        ],
    ))
    sized = work.groupby("__k").size()
    dups = sized[sized > 1]
    if dups.empty:
        return
    print(f"WARNING: {len(dups)} staging-grain groups still collide after repair")
    for key, n in list(dups.items())[:limit]:
        print(f"  n={int(n)} key={key}")
        sample = work[work["__k"] == key][
            ["Action", "Symbol", "Quantity", "Price", "Amount", "Description"]
        ].head(4)
        print(sample.to_string(index=False))


def _client():
    return bigquery.Client(project=PROJECT)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Print counts and do not write.",
    )
    args = parser.parse_args(argv)

    client = _client()
    try:
        raw = client.query(
            f"SELECT * FROM `{TABLE}` ORDER BY {_ROW_SEQ}"
        ).to_dataframe()
    except Exception as exc:
        print(f"ERROR: failed to read {TABLE}: {exc}", file=sys.stderr)
        return 1

    if raw.empty:
        print(f"{TABLE} is empty — nothing to repair.")
        return 0

    if _ROW_SEQ in raw.columns:
        raw = raw.drop(columns=[_ROW_SEQ])
    raw = raw.astype(object).where(pd.notna(raw), "")

    before = len(raw)
    cleaned = dedup_history_by_tenant(raw)
    after = len(cleaned)
    dropped = before - after
    print(f"{TABLE}: {before} rows → {after} rows (dropped {dropped})")

    if dropped < 0:
        print("ERROR: dedup grew the table — aborting.", file=sys.stderr)
        return 1
    if before and dropped / before > _MAX_DROP_FRACTION:
        print(
            f"ERROR: would drop {dropped}/{before} rows "
            f"(> {_MAX_DROP_FRACTION:.0%} cap) — aborting.",
            file=sys.stderr,
        )
        return 1
    _log_remaining_staging_dups(cleaned)
    if dropped == 0:
        print("Already clean — no write.")
        return 0
    if args.dry_run:
        print("Dry run — not writing.")
        return 0

    cleaned = cleaned.astype(object).where(cleaned != "", None)
    cleaned[_ROW_SEQ] = range(len(cleaned))
    schema = [
        bigquery.SchemaField(col, "STRING")
        for col in cleaned.columns
        if col != _ROW_SEQ
    ] + [bigquery.SchemaField(_ROW_SEQ, "INT64")]
    job = client.load_table_from_dataframe(
        cleaned,
        TABLE,
        job_config=bigquery.LoadJobConfig(
            schema=schema,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        ),
    )
    job.result()
    print(f"Wrote {after} rows to {TABLE}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
