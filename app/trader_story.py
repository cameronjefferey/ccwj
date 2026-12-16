"""Your Story (/story) — the trader novel.

Runs the position-story engine (app/position_story.py) across EVERY symbol
the user has ever traded, collects each position's behavioral fingerprint,
and composes the cross-position narrative the mirror concept has been
building toward: "here you are as a trader" — identity, eras, standout
stories, and how each style of trading has actually paid.

Every sentence is evidence the position pages can prove: the fingerprints
are recorded by the exact code branches that write the per-position
chapters (see `_new_stats` in app/position_story.py), and every standout
card links to the position page whose story backs the claim. No
psychological labeling — behaviors, counts, and dollars only (AGENTS.md
pattern-detection rules).
"""

from datetime import date

import pandas as pd
from flask import render_template, request
from flask_login import login_required, current_user  # noqa: F401

from app import app
from app.bigquery_client import get_bigquery_client
from app.skeleton import skeleton_page
from app.tenant_scope import (
    filter_df_by_tenant_ids as _filter_df_by_tenant_ids,
    tenant_sql_and as _tenant_sql_and,
)
from app.execution_quality import (
    EXECUTION_REVIEW_QUERY,
    OPEN_OPTION_RECORD_QUERY,
    summarize_execution,
)
from app.story_loop import (
    NOT_PLACED_TRADE_ACTIONS,
    compose_story_loop,
    today_for_user,
)
from app.position_story import (
    _behavior_candidates,
    _money,
    _span_text,
    build_position_story,
)
from app.outcome_units import option_record_from_fills
from app.routes import (
    _bq_parallel,
    _redirect_if_no_accounts,
    _tenants_for_scope,
    _user_account_list,
)

# ── Queries ──────────────────────────────────────────────────────────────
# All-symbol versions of the Position Detail story inputs. Same DRIP
# detection join as POSITION_TRADES_QUERY so reinvestments narrate
# identically to the per-position page. Fill *counts* on the profile
# (eras / busiest day) exclude them — they are not trades placed.
# Tenant-scoped in SQL via {tenant_filter} AND DataFrame-filtered after
# fetch — both queries project tenant_id (pinned by
# tests/test_tenant_filtered_queries_carry_tenant_id.py).

STORY_TRADES_QUERY = """
    SELECT
        h.account,
        h.tenant_id,
        h.underlying_symbol AS symbol,
        -- Capped at expiry in stg_history. A posting-dated settlement
        -- is not narrated on the post date.
        h.trade_date,
        CASE WHEN d.matched_ex_div_date IS NOT NULL
             THEN 'dividend_reinvest'
             ELSE h.action
        END AS action,
        h.trade_symbol,
        h.instrument_type,
        h.quantity,
        h.price,
        h.amount
    FROM `ccwj-dbt.analytics.stg_history` h
    LEFT JOIN `ccwj-dbt.analytics.int_drip_fills` d
        ON  (d.tenant_id IS NOT DISTINCT FROM h.tenant_id)
        AND d.account            = h.account
        AND (d.user_id IS NOT DISTINCT FROM h.user_id)
        AND d.trade_date         = h.trade_date
        AND d.underlying_symbol  = h.underlying_symbol
        AND ABS(COALESCE(h.quantity, 0) - COALESCE(d.quantity, 0)) < 1e-9
    WHERE h.trade_date IS NOT NULL
      AND h.underlying_symbol IS NOT NULL
    {tenant_filter}
    ORDER BY h.trade_date
"""

STORY_DIVIDENDS_QUERY = """
    SELECT account, tenant_id, symbol, trade_date, amount
    FROM `ccwj-dbt.analytics.int_dividend_events`
    WHERE symbol IS NOT NULL
    {tenant_filter}
"""

# Per-symbol lifetime rollup for P&L ranks / open-story counts. Reuses the
# positions_summary grain the tab strip uses so the novel's ranks agree
# with the per-position mirror's "#4 of 94 symbols".
STORY_SUMMARY_QUERY = """
    SELECT
        tenant_id,
        symbol,
        SUM(COALESCE(total_return, 0)) AS total_return,
        MAX(IF(LOWER(TRIM(COALESCE(status, ''))) = 'open', 1, 0)) AS has_open_leg
    FROM `ccwj-dbt.analytics.positions_summary`
    WHERE symbol IS NOT NULL
      {tenant_filter}
    GROUP BY tenant_id, symbol
"""

# Open strategy labels so this-week watches can say "naked call" only
# when classification proves it. Grain is (tenant, symbol, strategy);
# tenant_id is projected for the fail-closed DataFrame filter.
STORY_OPEN_STRATEGIES_QUERY = """
    SELECT
        tenant_id,
        symbol,
        strategy
    FROM `ccwj-dbt.analytics.positions_summary`
    WHERE symbol IS NOT NULL
      AND LOWER(TRIM(COALESCE(status, ''))) = 'open'
      {tenant_filter}
"""

# Symbol-grain public market data (same class as POSITION_SPLITS_QUERY):
# no tenant column exists and none is needed. Do NOT run through
# _filter_df_by_tenant_ids (it would fail-closed to empty for non-admins).
STORY_SPLITS_QUERY = """
    SELECT symbol, split_date, split_ratio
    FROM `ccwj-dbt.analytics.stg_split_events`
    ORDER BY split_date
"""


# ── The book: one fingerprint per symbol ─────────────────────────────────

def build_book(trades_df, div_df, splits_df, summary_df):
    """Run the story engine per symbol → {SYMBOL: entry} where entry has
    the behavioral fingerprint plus the lifetime P&L / open flag from
    positions_summary.

    Interlude stats (quiet_gain/quiet_loss) stay zero here: they need the
    per-day chart series, which is a per-position build too heavy to run
    94 times per page load. The novel narrates from fills + dividends;
    the quiet-stretch voice stays a Position Detail feature.
    """
    book = {}

    def _sym_frames(df, col="symbol"):
        out = {}
        if df is None or df.empty or col not in df.columns:
            return out
        for sym, g in df.groupby(df[col].astype(str).str.strip().str.upper()):
            if sym:
                out[sym] = g
        return out

    trades_by_sym = _sym_frames(trades_df)
    divs_by_sym = _sym_frames(div_df)
    splits_by_sym = _sym_frames(splits_df)

    pnl_by_sym, open_by_sym = {}, {}
    if summary_df is not None and not summary_df.empty:
        for _, r in summary_df.iterrows():
            sym = str(r.get("symbol") or "").strip().upper()
            if not sym:
                continue
            pnl = pd.to_numeric(pd.Series([r.get("total_return")]), errors="coerce").iloc[0]
            pnl_by_sym[sym] = pnl_by_sym.get(sym, 0.0) + (0.0 if pd.isna(pnl) else float(pnl))
            if int(r.get("has_open_leg") or 0):
                open_by_sym[sym] = True

    for sym, sym_trades in trades_by_sym.items():
        try:
            _, _, stats = build_position_story(
                sym_trades,
                divs_by_sym.get(sym),
                None,
                splits_df=splits_by_sym.get(sym),
            )
        except Exception as exc:  # one bad symbol must not sink the book
            app.logger.warning("trader story: engine failed for %s: %s", sym, exc)
            continue
        if not stats["chapters"]:
            continue
        dates = pd.to_datetime(sym_trades["trade_date"], errors="coerce").dropna()
        book[sym] = {
            "stats": stats,
            "pnl": pnl_by_sym.get(sym, 0.0),
            "open": open_by_sym.get(sym, False),
            "first": dates.min().date() if not dates.empty else None,
            "last": dates.max().date() if not dates.empty else None,
        }
    return book


def classify_style(stats):
    """income / directional / stock, by where the dollars went."""
    premium = stats["premium_collected"]
    risk = stats["long_risk"]
    if premium <= 1 and risk <= 1:
        return "stock"
    return "income" if premium >= risk else "directional"


# ── The novel ────────────────────────────────────────────────────────────

_STYLE_LABELS = {
    "income": "Income trades",
    "directional": "Directional trades",
    "stock": "Stock positions",
}

_STYLE_DESC = {
    "income": "positions where you mostly sold premium",
    "directional": "positions where you mostly bought options",
    "stock": "pure stock positions — no options",
}


def _is_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _sum_stats(book):
    """Add numeric fingerprint fields across symbols.

    A key present on only some symbols (``income_net``) counts as 0 on
    the others. Non-numeric fields stay on the first symbol that has them.
    """
    totals = None
    for entry in book.values():
        stats = entry["stats"]
        if totals is None:
            totals = {k: v for k, v in stats.items()}
            continue
        for key, value in stats.items():
            if key not in totals:
                totals[key] = 0 if _is_number(value) else value
                if _is_number(value):
                    totals[key] += value
                continue
            if _is_number(value) and _is_number(totals.get(key)):
                totals[key] += value
            elif not _is_number(value):
                try:
                    totals[key] += value
                except TypeError:
                    totals[key] = value
    return totals or {}


def _contract_record_fact(record):
    """Grouped closed option results. One decided trade is still shown.

    The detail names the rule so a single win is not read as a habit.
    """
    if not record:
        return None
    winners = int(record.get("winners") or 0)
    losses = int(record.get("losers") or 0)
    decided = winners + losses
    if decided < 1:
        return None
    pct = round(100.0 * winners / decided)
    if decided == 1:
        detail = (
            "One closed option trade. A spread counts as one. "
            "Opens are excluded, and a close with no opening fill is left out."
        )
    else:
        detail = (
            f"{pct}% of closed option trades finished ahead. "
            "A spread counts as one. Opens are excluded, and a close "
            "with no opening fill is left out."
        )
    return {
        "label": "Closed option trades",
        "value": f"{winners}W / {losses}L",
        "tone": "pos" if winners >= losses else "neg",
        "detail": detail,
        "meter": winners / decided,
    }


def _has_option_activity(totals) -> bool:
    """True when the fingerprint recorded an option, even under a dollar.

    The income and directional headlines need more than $1 before they
    claim a book. A cheaper contract is still an option, so the stock
    headline must not say there were none.
    """
    keys = (
        "covered_calls", "puts_sold", "rolls", "long_opens",
        "contract_wins", "contract_losses", "expired_kept",
    )
    return any(int(totals.get(key) or 0) > 0 for key in keys)


def _compose_profile(totals, busiest, option_record=None):
    """The profile summary, takeaway-first (READABILITY REGISTER).

    One identity HEADLINE (what kind of trader the fills show) plus
    scannable fact rows — {label, value, tone, detail}, one bold number
    per row, no number repeated in prose. The old form (six sentences +
    a chip strip repeating the same numbers, opening with a line that
    duplicated the hero) read as "a lot of words, not informative".
    Symbols / trade days / since stay in the hero ONLY.
    """
    premium = totals.get("premium_collected", 0.0)
    risk = totals.get("long_risk", 0.0)
    n_long = totals.get("long_opens", 0)

    short_bits = []
    if totals.get("covered_calls"):
        short_bits.append(f"{totals['covered_calls']} covered call"
                          f"{'s' if totals['covered_calls'] != 1 else ''}")
    if totals.get("puts_sold"):
        short_bits.append(f"{totals['puts_sold']} short put"
                          f"{'s' if totals['puts_sold'] != 1 else ''}")
    if totals.get("rolls"):
        short_bits.append(f"{totals['rolls']} roll"
                          f"{'s' if totals['rolls'] != 1 else ''}")
    income_detail = "Premium received"
    if short_bits:
        income_detail += " · " + " · ".join(short_bits)
    long_detail = (f"placed at risk buying options · {n_long} "
                   f"purchase{'s' if n_long != 1 else ''}")

    if premium > 1 and risk > 1 and max(premium, risk) < 2 * min(premium, risk):
        headline = ("You run two books at similar size — selling premium "
                    "for income, and buying options directionally.")
    elif premium > 1 and premium >= risk:
        headline = ("You're an income trader first — most of your options "
                    "work sells premium.")
    elif risk > 1:
        headline = ("You're a directional trader first — most of your "
                    "options work buys options outright.")
    elif _has_option_activity(totals):
        headline = ("Options are in this record. Premium received and "
                    "the cost of long options are both under a dollar.")
    else:
        adds = totals.get("adds", 0) + totals.get("stock_opens", 0)
        if adds:
            headline = (f"You build stock positions incrementally — "
                        f"{adds} separate buy{'s' if adds != 1 else ''}.")
        else:
            headline = "This record has no option fills and no stock buys."

    facts = []
    if premium > 1:
        facts.append({
            "label": "Income book", "value": _money(premium),
            "tone": "pos", "detail": income_detail,
            "chips": list(short_bits),
            "lead": "Premium received.",
        })
    if risk > 1:
        buy_chip = (f"{n_long} purchase{'s' if n_long != 1 else ''}"
                    if n_long else "")
        facts.append({
            "label": "Directional book", "value": _money(risk),
            "tone": "", "detail": long_detail,
            "chips": [buy_chip] if buy_chip else [],
            "lead": "placed at risk buying options",
        })

    record_fact = _contract_record_fact(option_record) if option_record is not None else None
    if record_fact is None and option_record is None:
        w = totals.get("contract_wins", 0)
        losses = totals.get("contract_losses", 0)
        if w + losses >= 5:
            pct = round(100.0 * w / (w + losses))
            record_fact = {
                "label": "Closed option trades", "value": f"{w}W / {losses}L",
                "tone": "pos" if w >= losses else "neg",
                "detail": f"{pct}% of the contracts you closed finished profitable.",
                "meter": w / (w + losses),
            }
    if record_fact:
        facts.append(record_fact)
    if totals.get("expired_kept", 0) >= 3:
        facts.append({
            "label": "Kept at expiry",
            "value": _money(totals.get("expired_premium", 0.0)),
            "tone": "pos",
            "detail": (f"{totals['expired_kept']} short contracts rode to "
                       f"worthless expiry. You kept every dollar."),
        })
    if totals.get("wheels_completed"):
        facts.append({
            "label": "Wheels completed",
            "value": f"{totals['wheels_completed']}", "tone": "",
            "detail": "put premium → assignment → call premium → called away",
        })
    if totals.get("dividend_total", 0.0) > 100:
        facts.append({
            "label": "Dividends", "value": _money(totals["dividend_total"]),
            "tone": "pos", "detail": "collected on top of trading P&L",
        })
    if busiest:
        facts.append({
            "label": "Busiest day", "value": busiest["value"], "tone": "",
            "detail": busiest["detail"],
        })
    return {"headline": headline, "facts": facts[:6]}


# Fills the trader placed. DRIPs still narrate on Position Detail; they
# must not inflate profile fill counts, busiest day, or last week.
_NOT_PLACED_TRADE_ACTIONS = NOT_PLACED_TRADE_ACTIONS


def _placed_trades_df(trades_df):
    if trades_df is None or trades_df.empty or "action" not in trades_df.columns:
        return trades_df
    return trades_df[~trades_df["action"].astype(str).isin(_NOT_PLACED_TRADE_ACTIONS)]


def _build_eras(trades_df, book=None):
    """One narrative row per calendar year, computed straight from fills.

    ``book`` is the narrated symbol universe. New-symbol counts add up
    to that book, not to the header. The header is every symbol on
    Positions, including names with no fills to narrate. Fills the
    story engine does not narrate (a journal with no chapters) must
    not add a year-row symbol either.

    "Calendar days" is each date once. The header's "trade days" add up
    each symbol's active days, so three names on one session are three
    trade days and one calendar day.
    """
    df = _placed_trades_df(trades_df)
    new_by_year = {}
    if book:
        allowed = {str(sym).strip().upper() for sym in book if str(sym).strip()}
        for entry in book.values():
            first = entry.get("first")
            if not first:
                continue
            new_by_year[first.year] = new_by_year.get(first.year, 0) + 1
    else:
        allowed = None

    if df is None or df.empty:
        df = pd.DataFrame(columns=["trade_date", "symbol", "action", "amount"])
    else:
        df = df.copy()
    df["_d"] = pd.to_datetime(df["trade_date"], errors="coerce") if "trade_date" in df.columns else pd.Series(dtype="datetime64[ns]")
    df = df.dropna(subset=["_d"])
    if not df.empty:
        df["_year"] = df["_d"].dt.year
        df["_sym"] = df["symbol"].astype(str).str.strip().str.upper()
        if allowed is not None:
            df = df[df["_sym"].isin(allowed)]
        df["_amt"] = pd.to_numeric(df["amount"], errors="coerce").fillna(0.0)
    else:
        df["_year"] = pd.Series(dtype="int64")
        df["_sym"] = pd.Series(dtype="object")
        df["_amt"] = pd.Series(dtype="float64")

    if df.empty and not new_by_year:
        return []

    if not book:
        first_year_by_sym = (
            df.groupby("_sym")["_year"].min() if not df.empty else {}
        )
        new_by_year = {}
        if len(getattr(first_year_by_sym, "index", [])):
            for _sym, y in first_year_by_sym.items():
                new_by_year[int(y)] = new_by_year.get(int(y), 0) + 1

    years = sorted(set(df["_year"].unique() if not df.empty else []) | set(new_by_year))
    per_year = {}
    for y in years:
        g = df[df["_year"] == y]
        premium = float(g.loc[
            (g["action"] == "option_sell_to_open") & (g["_amt"] > 0), "_amt"
        ].sum())
        risk = float(-g.loc[
            (g["action"] == "option_buy_to_open") & (g["_amt"] < 0), "_amt"
        ].sum())
        top = g["_sym"].value_counts()
        per_year[y] = {
            "fills": len(g),
            "trade_days": int(g["_d"].dt.date.nunique()) if len(g) else 0,
            "new_symbols": int(new_by_year.get(y, 0)),
            "premium": premium,
            "risk": risk,
            "top_symbol": top.index[0] if len(top) else "",
        }

    max_premium_year = max(years, key=lambda y: per_year[y]["premium"])
    max_new_year = max(years, key=lambda y: per_year[y]["new_symbols"])
    max_fills_year = max(years, key=lambda y: per_year[y]["fills"])
    this_year = date.today().year

    eras = []
    for y in years:
        p = per_year[y]
        if y == years[0]:
            title = "First year of activity"
        elif y == this_year:
            title = "Year to date"
        elif y == max_premium_year and p["premium"] > 1:
            title = "Highest premium received"
        elif y == max_new_year and p["new_symbols"] > 2:
            title = "Most new symbols"
        elif y == max_fills_year:
            title = "Most active year"
        else:
            title = "Steady activity"
        bits = [
            f"{p['fills']:,} fills over {p['trade_days']} calendar days",
            f"{p['new_symbols']} new symbol{'s' if p['new_symbols'] != 1 else ''}",
        ]
        if p["premium"] > 1:
            bits.append(f"{_money(p['premium'])} premium received")
        if p["risk"] > 1:
            bits.append(f"{_money(p['risk'])} placed on long options")
        if p["top_symbol"]:
            bits.append(f"most-traded: {p['top_symbol']}")
        eras.append({
            "year": y,
            "title": title,
            "line": " · ".join(bits),
            "premium": p["premium"],
            "risk": p["risk"],
        })
    return eras


def _drop_phrase(line, phrase):
    for chunk in (f" · {phrase}", f"{phrase} · ", phrase):
        if chunk in line:
            return line.replace(chunk, "", 1).strip(" ·")
    return line


def _align_era_phrases(eras, key, noun, fingerprint):
    """Make the year figures add up when they are the same money as the book.

    A year line only prints a dollar above $1. Those visible dollars are
    allocated to the book when the raw year sum matches it, and to their
    own sum when the raw tape and the book are different money.
    """
    from app.review_format import allocate_rounded

    if not eras:
        return
    visible = [era for era in eras if float(era.get(key) or 0) > 1]
    if not visible:
        return
    all_raw = sum(float(era.get(key) or 0) for era in eras)
    visible_raw = [float(era.get(key) or 0) for era in visible]
    try:
        book = float(fingerprint or 0)
    except (TypeError, ValueError):
        book = 0.0
    target = book if abs(all_raw - book) <= 0.5 else sum(visible_raw)
    shown = allocate_rounded(visible_raw, target)
    for era, dollars in zip(visible, shown):
        old = f"{_money(era[key])} {noun}"
        new = f"{_money(dollars)} {noun}" if dollars else ""
        line = era.get("line") or ""
        if old in line:
            era["line"] = line.replace(old, new, 1) if new else _drop_phrase(line, old)
        era[f"display_{key}"] = dollars


def _hook_for(sym, entry):
    """One-line evidence hook for a standout card: the position's single
    most load-bearing behavior, falling back to its shape."""
    cands = _behavior_candidates(entry["stats"], sym)
    if cands:
        return cands[0][1]
    s = entry["stats"]
    shape = f"{s['chapters']} trade day{'s' if s['chapters'] != 1 else ''}"
    if s["span_days"] >= 14:
        shape += f" across {_span_text(s['span_days'])}"
    return shape + "."


def _build_standouts(book):
    """The stories worth pulling off the shelf, each linking to the
    position page whose chapters prove the claim."""
    if not book:
        return []
    used = set()
    cards = []

    def _pick(label, key, predicate=lambda e: True, note=None):
        best_sym, best_entry = None, None
        for sym, entry in book.items():
            if sym in used or not predicate(entry):
                continue
            if best_entry is None or key(entry) > key(best_entry):
                best_sym, best_entry = sym, entry
        if best_sym is None:
            return
        used.add(best_sym)
        pnl = best_entry["pnl"]
        cards.append({
            "label": label,
            "symbol": best_sym,
            "pnl": pnl,
            "pnl_text": ("+" if pnl >= 0 else "\u2212") + _money(pnl),
            "open": best_entry["open"],
            "hook": note(best_entry) if note else _hook_for(best_sym, best_entry),
        })

    _pick("Top performer", key=lambda e: e["pnl"],
          predicate=lambda e: e["pnl"] > 0)
    _pick("Largest loss", key=lambda e: -e["pnl"],
          predicate=lambda e: e["pnl"] < 0)
    _pick("Most active", key=lambda e: e["stats"]["chapters"],
          predicate=lambda e: e["stats"]["chapters"] >= 5)
    _pick("Longest held", key=lambda e: e["stats"]["span_days"],
          predicate=lambda e: e["stats"]["span_days"] >= 90,
          note=lambda e: (f"{e['stats']['chapters']} trade days across "
                          f"{_span_text(e['stats']['span_days'])} — "
                          f"your longest-running position."))
    _pick("Most re-entered",
          key=lambda e: e["stats"]["away_breaks"],
          predicate=lambda e: e["stats"]["away_breaks"] >= 2,
          note=lambda e: (f"Fully closed and re-entered "
                          f"{e['stats']['away_breaks']} times."))
    peak = max((abs(c["pnl"]) for c in cards), default=0.0) or 1.0
    for card in cards:
        share = abs(card["pnl"]) / peak
        card["bar"] = 0 if share <= 0 else max(3, round(100 * share))
    return cards


def _build_scoreboard(book):
    """How each style of trading has actually paid, by position outcome."""
    rows = {}
    for sym, entry in book.items():
        style = classify_style(entry["stats"])
        row = rows.setdefault(style, {
            "style": style,
            "label": _STYLE_LABELS[style],
            "desc": _STYLE_DESC[style],
            "symbols": 0, "green": 0, "pnl": 0.0,
            "best_symbol": None, "best_pnl": None,
        })
        row["symbols"] += 1
        if entry["pnl"] > 0:
            row["green"] += 1
        row["pnl"] += entry["pnl"]
        if row["best_pnl"] is None or entry["pnl"] > row["best_pnl"]:
            row["best_symbol"], row["best_pnl"] = sym, entry["pnl"]
    out = sorted(rows.values(), key=lambda r: r["pnl"], reverse=True)
    from app.review_format import allocate_rounded

    shown = allocate_rounded([r["pnl"] for r in out], sum(r["pnl"] for r in out))
    for r, dollars in zip(out, shown):
        r["display_pnl"] = dollars
        r["pnl_text"] = _signed_profile_money(dollars)
        if r["best_pnl"] is not None:
            r["best_text"] = ("+" if r["best_pnl"] >= 0 else "\u2212") + _money(r["best_pnl"])
    return out


def _signed_profile_money(dollars):
    if dollars > 0:
        return "+" + _money(dollars)
    if dollars < 0:
        return "\u2212" + _money(dollars)
    return "$0"


def scoreboard_total(rows):
    """Symbols, ahead count, and the P&L the style rows already display."""
    if not rows:
        return None
    symbols = sum(int(r.get("symbols") or 0) for r in rows)
    green = sum(int(r.get("green") or 0) for r in rows)
    dollars = sum(int(r.get("display_pnl") or 0) for r in rows)
    return {
        "symbols": symbols,
        "green": green,
        "display_pnl": dollars,
        "pnl_text": _signed_profile_money(dollars),
    }


def _busiest_day(trades_df):
    """The single heaviest fill day, as a {value, detail} fact row
    (None when no day clears the 5-fill bar)."""
    df = _placed_trades_df(trades_df)
    if df is None or df.empty:
        return None
    df = df.copy()
    df["_d"] = pd.to_datetime(df["trade_date"], errors="coerce").dt.date
    df = df.dropna(subset=["_d"])
    if df.empty:
        return None
    counts = df.groupby("_d").agg(
        fills=("_d", "size"),
        syms=("symbol", lambda s: s.astype(str).str.upper().nunique()),
    )
    day = counts["fills"].idxmax()
    row = counts.loc[day]
    if int(row["fills"]) < 5:
        return None
    return {
        "value": day.strftime("%b %-d, %Y"),
        "detail": (f"{int(row['fills'])} fills across {int(row['syms'])} "
                   f"symbol{'s' if int(row['syms']) != 1 else ''}"),
    }


def _profile_symbol_count(summary_df, fallback=0):
    """Distinct symbols in ``positions_summary``.

    The position tab strip, Get Started, and Sectors count this grain.
    The review book only includes symbols with a narratable chapter, so
    ``len(book)`` under-counts the same trader (131 vs 140).
    """
    if summary_df is not None and not getattr(summary_df, "empty", True):
        if "symbol" in summary_df.columns:
            syms = summary_df["symbol"].astype(str).str.strip()
            syms = syms[syms.str.len() > 0]
            n = int(syms.str.upper().nunique())
            if n:
                return n
    try:
        return int(fallback or 0)
    except (TypeError, ValueError):
        return 0


def _kept_fact(dollars, contracts):
    return {
        "label": "Kept at expiry",
        "value": _money(dollars),
        "tone": "pos",
        "detail": (
            f"{contracts} short contracts rode to "
            f"worthless expiry. You kept every dollar."
        ),
    }


def _upsert_kept(facts, fact):
    facts = list(facts or [])
    for i, row in enumerate(facts):
        if row.get("label") == "Kept at expiry":
            facts[i] = fact
            return facts
    for i, row in enumerate(facts):
        if row.get("label") == "Closed option trades":
            facts.insert(i + 1, fact)
            return facts
    facts.append(fact)
    return facts


def _strip_kept(facts):
    return [row for row in (facts or []) if row.get("label") != "Kept at expiry"]


def align_kept_at_expiry(profile_or_novel, execution):
    """Make "Kept at expiry" match the execution-review ledger.

    A dataframe is the contract list (profile fact is updated from
    ``held_to_expiry_kept``). A summary dict is the already-graded
    execution card (``kept_at_expiry`` dollars and count).

    A missing ledger (None, or an empty frame) leaves a fingerprint
    dollar in place. A card that is on the page and omits the row
    removes that dollar. Two or more short contracts that expired
    worthless are enough for both surfaces; the fact is not dropped
    to keep the list at six.
    """
    if isinstance(execution, dict):
        novel = profile_or_novel
        if not novel:
            return novel
        profile = novel.get("profile") or {}
        facts = list(profile.get("facts") or [])
        kept = execution.get("kept_at_expiry")
        if not kept:
            profile["facts"] = _strip_kept(facts)
            novel["profile"] = profile
            return novel
        try:
            dollars = float(kept.get("dollars") or 0)
            contracts = int(kept.get("contracts") or 0)
        except (TypeError, ValueError):
            return novel
        if contracts < 2 or dollars <= 0:
            profile["facts"] = _strip_kept(facts)
        else:
            profile["facts"] = _upsert_kept(facts, _kept_fact(dollars, contracts))
        novel["profile"] = profile
        return novel

    profile = profile_or_novel
    if not profile or execution is None or not hasattr(execution, "columns"):
        return profile
    needed = {"close_type", "realized_pnl", "direction"}
    if getattr(execution, "empty", True) or not needed.issubset(set(execution.columns)):
        return profile
    from app.execution_quality import held_to_expiry_kept

    n, kept = held_to_expiry_kept(execution)
    facts = list(profile.get("facts") or [])
    if n < 2 or not kept or kept <= 0:
        profile["facts"] = _strip_kept(facts)
        return profile
    profile["facts"] = _upsert_kept(facts, _kept_fact(kept, n))
    return profile


def _open_held_symbol_count(summary_df):
    """Unique currently-held symbols from the story summary rollup.

    Distinct from ``open_stories`` in the review engine, which only
    counts symbols that also have a fingerprint. Overview's strip and
    Positions' symbol chip use this grain (Open rows in
    ``positions_summary``). The story query projects ``has_open_leg``
    rather than raw ``status``.
    """
    if summary_df is None or summary_df.empty:
        return 0
    if "symbol" not in summary_df.columns:
        return 0
    if "has_open_leg" in summary_df.columns:
        flag = pd.to_numeric(summary_df["has_open_leg"], errors="coerce").fillna(0)
        open_ = summary_df[flag.astype(int) > 0]
    elif "status" in summary_df.columns:
        open_ = summary_df[summary_df["status"].astype(str).eq("Open")]
    else:
        return 0
    if open_.empty:
        return 0
    return int(open_["symbol"].astype(str).str.upper().nunique())


def compose_novel(book, trades_df):
    """Assemble the full template context from the per-symbol book."""
    if not book:
        return None
    totals = _sum_stats(book)
    firsts = [e["first"] for e in book.values() if e["first"]]
    first_day = min(firsts) if firsts else None
    open_stories = sum(1 for e in book.values() if e["open"])

    eras = _build_eras(trades_df, book)
    _align_era_phrases(
        eras, "premium", "premium received", totals.get("premium_collected", 0))
    _align_era_phrases(
        eras, "risk", "placed on long options", totals.get("long_risk", 0))
    board = _build_scoreboard(book)
    return {
        "hero_counts": {
            "stories": len(book),
            "chapters": totals.get("chapters", 0),
            "open_stories": open_stories,
            "since": first_day.strftime("%B %Y") if first_day else "",
        },
        "profile": _compose_profile(
            totals,
            _busiest_day(trades_df),
            option_record=option_record_from_fills(trades_df),
        ),
        "eras": eras,
        "standouts": _build_standouts(book),
        "scoreboard": board,
        "scoreboard_total": scoreboard_total(board),
        "open_stories": open_stories,
    }


# ── Route ────────────────────────────────────────────────────────────────

def story_query_batch(tenant_ids):
    """The /story page's query set, keyed for `_bq_parallel`. Shared with
    the cache warmer (app/cache_ops.py) so warmed keys are EXACTLY the keys
    a request looks up — same discipline as build_daily_review_batch."""
    return {
        "story_trades": STORY_TRADES_QUERY.format(
            tenant_filter=_tenant_sql_and(tenant_ids, col="h.tenant_id")),
        "story_divs": STORY_DIVIDENDS_QUERY.format(
            tenant_filter=_tenant_sql_and(tenant_ids)),
        "story_summary": STORY_SUMMARY_QUERY.format(
            tenant_filter=_tenant_sql_and(tenant_ids)),
        "story_open_strategies": STORY_OPEN_STRATEGIES_QUERY.format(
            tenant_filter=_tenant_sql_and(tenant_ids)),
        # Execution review rows (int_option_exit_quality): decisions graded
        # against the market's subsequent record. Tenant-scoped + projects
        # tenant_id like the other frames.
        "story_execution": EXECUTION_REVIEW_QUERY.format(
            tenant_filter=_tenant_sql_and(tenant_ids)),
        # Live open contracts for the this-week watch. Same query Daily
        # Review uses for the open-option record — tenant-scoped +
        # projects tenant_id (already pinned on OPEN_OPTION_RECORD_QUERY).
        "story_open_options": OPEN_OPTION_RECORD_QUERY.format(
            tenant_filter=_tenant_sql_and(tenant_ids)),
        # Public symbol-grain market data — NOT tenant filtered (see
        # STORY_SPLITS_QUERY comment).
        "story_splits": STORY_SPLITS_QUERY,
    }


@app.route("/story")
@login_required
@skeleton_page
def trader_story():
    """The trader novel: every position's story, folded into one book."""
    from app.paper_accounts import simple_view_hold
    held = simple_view_hold()
    if held:
        return held
    bounce = _redirect_if_no_accounts()
    if bounce:
        return bounce

    user_accounts = _user_account_list()
    selected_account = request.args.get("account", "").strip()
    tenant_scope = _tenants_for_scope(selected_account)

    paper_only = False
    try:
        from app.paper_accounts import paper_scope_note
        paper_only = bool(paper_scope_note(
            getattr(current_user, "id", None), tenant_scope,
        ).get("paper_only"))
    except Exception:
        paper_only = False

    context = {
        "title": "Trader Profile",
        "novel": None,
        "accounts": sorted(user_accounts) if user_accounts else [],
        "selected_account": selected_account,
        "error": None,
        "paper_only": paper_only,
    }

    try:
        client = get_bigquery_client()
        dfs = _bq_parallel(client, story_query_batch(tenant_scope))
        trades_df = _filter_df_by_tenant_ids(
            dfs.get("story_trades", pd.DataFrame()), tenant_scope)
        div_df = _filter_df_by_tenant_ids(
            dfs.get("story_divs", pd.DataFrame()), tenant_scope)
        summary_df = _filter_df_by_tenant_ids(
            dfs.get("story_summary", pd.DataFrame()), tenant_scope)
        splits_df = dfs.get("story_splits", pd.DataFrame())
        execution_df = _filter_df_by_tenant_ids(
            dfs.get("story_execution", pd.DataFrame()), tenant_scope)
        open_df = _filter_df_by_tenant_ids(
            dfs.get("story_open_options", pd.DataFrame()), tenant_scope)
        strategies_df = _filter_df_by_tenant_ids(
            dfs.get("story_open_strategies", pd.DataFrame()), tenant_scope)

        book = build_book(trades_df, div_df, splits_df, summary_df)
        context["novel"] = compose_novel(book, trades_df)
        if context["novel"] is not None:
            held = _open_held_symbol_count(summary_df)
            context["novel"]["hero_counts"]["open_held"] = held
            context["novel"]["open_held"] = held
            context["novel"]["hero_counts"]["stories"] = _profile_symbol_count(
                summary_df, context["novel"]["hero_counts"].get("stories"))
            align_kept_at_expiry(context["novel"].get("profile"), execution_df)
            # Execution review: the same record, graded. None until the
            # account clears the data-sufficiency gate (>= 5 contracts
            # with a known expiry outcome), so young accounts see the
            # profile without half-baked grades.
            context["novel"]["execution"] = summarize_execution(execution_df)
            align_kept_at_expiry(
                context["novel"], context["novel"]["execution"])
            tz_name = None
            try:
                from app.models import get_user_profile
                tz_name = (get_user_profile(current_user.id) or {}).get(
                    "timezone")
            except Exception:
                tz_name = None
            context["novel"]["loop"] = compose_story_loop(
                trades_df, open_df, execution_df,
                today=today_for_user(tz_name), tz_name=tz_name,
                strategies_df=strategies_df)
    except Exception as e:
        if app.debug:
            raise
        app.logger.warning("trader story page failed: %s", e)
        context["error"] = "Couldn't load your trader profile right now."

    return render_template("trader_story.html", **context)
