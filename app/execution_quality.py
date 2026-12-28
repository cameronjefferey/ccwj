"""Execution review — grading decisions against everything the data knows.

The warehouse doesn't just have the trade log; it has the underlying's
daily closes for every option's expiry date and (accumulating since Aug
2026) daily option marks. That lets us grade each resolved contract
against the record of what happened AFTER the decision:

  * an early buyback of a short option that went on to expire worthless
    paid real money to close risk that never materialized;
  * a roll away from a strike that was never breached was insurance that
    wasn't tested; a roll away from a strike that finished deep in the
    money genuinely sidestepped that settlement;
  * a long option sold months before expiry either banked value the
    market later took back, or left the rest of the move on the table.

All math lives in dbt (`int_option_exit_quality`); this module only
aggregates and phrases. Copy stays neutral evidence — counts and dollars,
"the record shows", never advice or psychological labels (AGENTS.md
pattern-detection rules). Holding to expiry carried risk the trader chose
not to take, and the sentences must not pretend otherwise.

DATA-SUFFICIENCY GATES (the "after X days" promise): the profile card
renders only with >= MIN_GRADED_PROFILE graded contracts; per-symbol
sentences need >= MIN_GRADED_SYMBOL; marks-based (peak-capture) claims
switch on per-contract via ``data_reliable`` and need
>= MIN_MARKED_CONTRACTS qualifying contracts. Surfaces strengthen
automatically as history accrues — no flag day.
"""

from datetime import date, timedelta

import pandas as pd

from app.expiry_settlement import ESTIMATE_LABEL
from app.position_story import _money
from app.review_format import allocate_rounded

# Both queries are tenant-scoped in SQL AND project tenant_id so the
# fail-closed DataFrame filter works (pinned by
# tests/test_tenant_filtered_queries_carry_tenant_id.py).
# Close price is the per-share premium on the buy-to-close / sell-to-close
# fill. The verdict dollar is recomputed from that price so a legacy
# 100-share quantity, or cash that already multiplied by 100 twice, does
# not inflate Overview, the profile, or the position page. The weekly
# email uses the same join (_VERDICTS_SQL). Both CTEs are tenant-scoped;
# the outer select still projects tenant_id.
_EXECUTION_CLOSE_PRICE_CTE = """
    closes AS (
        SELECT
            tenant_id,
            trade_symbol,
            SAFE_DIVIDE(
                SUM(ABS(price) * ABS(quantity)),
                NULLIF(SUM(ABS(quantity)), 0)
            ) AS close_price
        FROM `ccwj-dbt.analytics.stg_history`
        WHERE action IN ('option_buy_to_close', 'option_sell_to_close')
        {tenant_filter}
        GROUP BY tenant_id, trade_symbol
    )
"""

_EXECUTION_COLUMNS = """
        q.tenant_id, q.account, q.symbol, q.trade_symbol, q.option_type,
        q.option_strike, q.option_expiry, q.direction, q.open_date,
        q.close_date, q.close_type, q.days_held, q.dte_at_close, q.contracts,
        q.premium_received, q.cost_to_close, q.proceeds_from_close,
        q.realized_pnl, q.underlying_close_at_expiry, q.intrinsic_at_expiry,
        q.expiry_settlement_value, q.expired_worthless,
        q.gradeable_early_close, q.early_close_vs_expiry_delta,
        q.was_rolled, q.roll_new_strike, q.roll_new_expiry,
        q.net_roll_credit, q.peak_unrealized_pnl, q.snapshot_count,
        q.snapshot_density, q.data_reliable, q.pnl_given_back,
        q.giveback_pct, c.close_price, s.strategy
"""

_EXECUTION_STRATEGY_CTE = """
    strategies AS (
        SELECT tenant_id, trade_symbol, ANY_VALUE(strategy) AS strategy
        FROM `ccwj-dbt.analytics.int_strategy_classification`
        WHERE 1=1
        {tenant_filter}
        GROUP BY tenant_id, trade_symbol
    )
"""

EXECUTION_REVIEW_QUERY = """
    WITH quality AS (
        SELECT *
        FROM `ccwj-dbt.analytics.int_option_exit_quality`
        WHERE 1=1
        {tenant_filter}
    ),
""" + _EXECUTION_CLOSE_PRICE_CTE + """,
""" + _EXECUTION_STRATEGY_CTE + """
    SELECT
""" + _EXECUTION_COLUMNS + """
    FROM quality q
    LEFT JOIN closes c
      ON q.tenant_id = c.tenant_id
     AND q.trade_symbol = c.trade_symbol
    LEFT JOIN strategies s
      ON q.tenant_id = s.tenant_id
     AND q.trade_symbol = s.trade_symbol
"""

POSITION_EXECUTION_QUERY = """
    WITH quality AS (
        SELECT *
        FROM `ccwj-dbt.analytics.int_option_exit_quality`
        WHERE UPPER(TRIM(symbol)) = UPPER(TRIM(@symbol))
        {tenant_filter}
    ),
""" + _EXECUTION_CLOSE_PRICE_CTE + """,
""" + _EXECUTION_STRATEGY_CTE + """
    SELECT
""" + _EXECUTION_COLUMNS + """
    FROM quality q
    LEFT JOIN closes c
      ON q.tenant_id = c.tenant_id
     AND q.trade_symbol = c.trade_symbol
    LEFT JOIN strategies s
      ON q.tenant_id = s.tenant_id
     AND q.trade_symbol = s.trade_symbol
"""

# Live open-option record for the Daily Review "right now" block. Reads
# int_option_contracts directly (no new mart needed): premium collected /
# paid is fills-truth, the current mark is the live broker snapshot.
# Tenant-scoped + projects tenant_id (pinned by
# tests/test_tenant_filtered_queries_carry_tenant_id.py).
OPEN_OPTION_RECORD_QUERY = """
    SELECT
        tenant_id, account,
        underlying_symbol AS symbol,
        trade_symbol, option_type, option_strike, option_expiry,
        direction, open_date,
        contracts_sold_to_open, contracts_bought_to_open,
        premium_received, premium_paid,
        current_market_value, current_unrealized_pnl
    FROM `ccwj-dbt.analytics.int_option_contracts`
    WHERE status = 'Open'
      AND option_expiry IS NOT NULL
    {tenant_filter}
"""

MIN_GRADED_PROFILE = 5
MIN_GRADED_SYMBOL = 2
MIN_MARKED_CONTRACTS = 3
# Below this the verdict is rounding noise, not evidence.
MIN_NOTE_DELTA = 20.0
# Rolling self-comparison window (days) and the minimum recent sample.
TREND_WINDOW_DAYS = 90
MIN_TREND_RECENT = 3


def _prep(df):
    """Coerce the numeric/bool columns once; return a clean copy."""
    if df is None or df.empty:
        return pd.DataFrame()
    out = df.copy()
    for col in ("early_close_vs_expiry_delta", "realized_pnl", "contracts",
                "intrinsic_at_expiry", "expiry_settlement_value",
                "peak_unrealized_pnl", "dte_at_close", "days_held",
                "premium_received"):
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce")
    for col in ("gradeable_early_close", "expired_worthless", "was_rolled",
                "data_reliable"):
        if col in out.columns:
            # map() instead of fillna().astype(bool): object-dtype columns
            # with None trip pandas' downcasting FutureWarning.
            out[col] = out[col].map(
                lambda v: bool(v) if pd.notna(v) else False)
    for col in ("open_date", "close_date", "option_expiry"):
        if col in out.columns:
            out[col] = pd.to_datetime(out[col], errors="coerce").dt.date
    if "symbol" in out.columns:
        out["symbol"] = out["symbol"].astype(str).str.strip().str.upper()
    if "trade_symbol" in out.columns:
        out["trade_symbol"] = out["trade_symbol"].astype(str).str.strip()
    return out


def held_to_expiry_kept(df):
    """Short contracts carried to a worthless expiry.

    ``(count, dollars_kept)`` from warehouse ``realized_pnl`` (net cash).
    The profile "Kept at expiry" fact and the execution-review
    "Held to expiry" finding both read this so the same contracts cannot
    show two dollar amounts (fill cash vs net cash differed by fees).
    """
    df = _prep(df)
    if df.empty or "close_type" not in df.columns or "realized_pnl" not in df.columns:
        return 0, 0.0
    if "direction" not in df.columns:
        return 0, 0.0
    worthless = df["close_type"].isin(["Expired", "ExpiredOTM"])
    if "expired_worthless" in df.columns:
        worthless = worthless | (
            (df["close_type"] == ESTIMATE_LABEL) & df["expired_worthless"]
        )
    expired = df[
        worthless
        & (df["direction"] == "Sold")
        & (df["realized_pnl"] > 0)
    ]
    if expired.empty:
        return 0, 0.0
    return int(len(expired)), float(expired["realized_pnl"].sum())


def _contract_label(row):
    """"$200 call (exp Jun 18 '26)" — display handle for one contract."""
    try:
        strike = float(row.get("option_strike"))
        strike_txt = f"${int(strike)}" if strike == int(strike) else f"${strike:g}"
    except (TypeError, ValueError):
        strike_txt = ""
    ot = str(row.get("option_type") or "").upper()
    otype = "call" if ot.startswith("C") else "put" if ot.startswith("P") else "option"
    exp = row.get("option_expiry")
    exp_txt = ""
    try:
        exp_txt = f" (exp {pd.Timestamp(exp).strftime('%b %-d %Y')})"
    except (TypeError, ValueError):
        pass
    return f"{strike_txt} {otype}{exp_txt}".strip()


def _signed(v):
    return ("+" if v >= 0 else "\u2212") + _money(v)


# ── Profile card ─────────────────────────────────────────────────────────

def summarize_execution(df, min_graded=MIN_GRADED_PROFILE, today=None):
    """Fold the exit-quality rows into the Trader Profile card context.

    Returns None when there isn't enough graded evidence yet (the
    sufficiency gate), else a TAKEAWAY-FIRST dict (Aug 2026 readability
    pass — the old shape was paragraphs of prose plus chips repeating
    the same numbers, and users couldn't find the takeaway):

      headline  — the one number that answers "are my exits good?":
                  net of every graded early close vs the expiry outcome.
      findings  — scannable rows {label, value, tone, detail}: one bold
                  number per row, one short muted clause of context.
      examples  — largest verdicts, each provable on its position page.
      pending_note — set while daily-mark coverage is still accumulating.

    ``today`` anchors the rolling self-comparison (recent
    TREND_WINDOW_DAYS of early exits vs the lifetime baseline) — the
    part of this card that MOVES week to week. Defaults to the wall
    clock; tests pin it.
    """
    df = _prep(df)
    df = audit_verdict_frame(df)
    if df.empty or "gradeable_early_close" not in df.columns:
        return None
    graded = df[df["gradeable_early_close"]
                & df["early_close_vs_expiry_delta"].notna()]
    if len(graded) < min_graded:
        return None

    today = today or date.today()
    net_all = float(graded["early_close_vs_expiry_delta"].sum())
    if net_all > 1:
        headline_text = "more by exiting early than holding to expiry"
    elif net_all < -1:
        headline_text = "less by exiting early than holding to expiry"
    else:
        headline_text = "about the same as holding every contract to expiry"
    headline = {
        "value": _signed(net_all),
        "tone": "pos" if net_all >= 0 else "neg",
        "text": headline_text,
        "sub": (f"Every early buyback, roll, and long sale — "
                f"{len(graded)} contracts graded against what each one "
                f"actually did at expiry."),
    }

    findings = []

    # 1. Long options sold before expiry — usually the biggest number,
    #    so it leads.
    longs = graded[(graded["direction"] == "Bought") & ~graded["was_rolled"]]
    if len(longs) >= 2:
        n_better = int((longs["early_close_vs_expiry_delta"] > 0).sum())
        net = float(longs["early_close_vs_expiry_delta"].sum())
        findings.append({
            "label": "Long exits",
            "value": _signed(net),
            "tone": "pos" if net >= 0 else "neg",
            "detail": (f"{len(longs)} sales before expiry. The exit beat "
                       f"holding in {n_better} of them."),
            "meter": n_better / len(longs),
        })

    # 2. Early buybacks on short options (rolls handled separately).
    shorts = graded[(graded["direction"] == "Sold") & ~graded["was_rolled"]]
    if len(shorts) >= 2:
        n_worthless = int(shorts["expired_worthless"].sum())
        saved = float(shorts.loc[
            shorts["early_close_vs_expiry_delta"] > 0,
            "early_close_vs_expiry_delta"].sum())
        net = float(shorts["early_close_vs_expiry_delta"].sum())
        detail = _worthless_detail(
            shorts, n_worthless, noun="buybacks",
        )
        if saved > 1 and n_worthless == 0:
            n_saved = int((shorts["early_close_vs_expiry_delta"] > 0).sum())
            detail += (f" Closing dodged {_money(saved)} on the {n_saved} "
                       f"that finished in the money.")
        findings.append({
            "label": "Short buybacks",
            "value": _signed(net),
            "tone": "pos" if net >= 0 else "neg",
            "detail": detail,
        })

    # 3. Roll necessity — the closed leg's own expiry answers whether the
    #    strike ever got run over.
    rolls = graded[graded["was_rolled"]]
    if len(rolls) >= 2:
        untested = int(rolls["expired_worthless"].sum())
        sidestepped = float(rolls.loc[
            rolls["early_close_vs_expiry_delta"] > 0,
            "early_close_vs_expiry_delta"].sum())
        n_rolls = len(rolls)
        if n_rolls == 1:
            all_of = "It"
        elif n_rolls == 2:
            all_of = "Both"
        else:
            all_of = f"All {n_rolls}"
        if untested <= 0:
            detail = f"{all_of} finished in the money."
            if sidestepped > 1:
                detail = (
                    f"{all_of} finished in the money — rolling sidestepped "
                    f"{_money(sidestepped)}."
                )
        elif sidestepped > 1:
            detail = (
                f"The rest finished in the money — rolling sidestepped "
                f"{_money(sidestepped)}."
            )
        else:
            detail = "The old strike expired worthless — insurance, not rescue."
        findings.append({
            "label": "Rolls never tested",
            "value": f"{untested} of {len(rolls)}",
            "tone": "neutral",
            "detail": detail,
            "dots": untested,
            "dots_total": len(rolls),
        })

    # 4. Expiry discipline (no counterfactual needed — it happened).
    # Same ledger as the profile "Kept at expiry" fact (held_to_expiry_kept).
    n_expired, kept = held_to_expiry_kept(df)
    kept_at_expiry = None
    if n_expired >= 2:
        kept_at_expiry = {"dollars": kept, "contracts": n_expired}
        findings.append({
            "label": "Held to expiry",
            "value": f"{_money(kept)} kept",
            "tone": "pos",
            "detail": (f"{n_expired} short contracts carried all the "
                       f"way to worthless expiry."),
        })

    # 5. Rolling self-comparison — the mirror compares you to you, and
    #    this is the number that moves week to week. Per-contract average
    #    (not total) so a different recent trade count doesn't masquerade
    #    as a behavior change.
    trend = execution_trend(graded, today=today)
    if trend:
        findings.append({
            "label": f"Last {TREND_WINDOW_DAYS} days",
            "value": f"{_signed(trend['recent_avg'])}/exit",
            "tone": "pos" if trend["recent_avg"] >= 0 else "neg",
            "detail": (f"Average early-exit result across "
                       f"{trend['n_recent']} recent exits, vs "
                       f"{_signed(trend['baseline_avg'])}/exit before "
                       f"the window."),
        })

    # 6. Marks record — unlocks as daily-mark coverage accumulates.
    pending_note = None
    marked = df[df["data_reliable"] & (df["peak_unrealized_pnl"] > 50)
                & (df["realized_pnl"] > 0)]
    if len(marked) >= MIN_MARKED_CONTRACTS:
        capture = (marked["realized_pnl"] / marked["peak_unrealized_pnl"]) \
            .clip(0, 1)
        med = float(capture.median()) * 100
        findings.append({
            "label": "Peak capture",
            "value": f"{med:.0f}%",
            "tone": "neutral",
            "detail": (
                f"Median share of the best mark you kept at the exit, "
                f"across {len(marked)} winners. "
                f"100% means the exit matched the best daily mark on record."
            ),
        })
    else:
        pending_note = ("Daily option marks are still accumulating — "
                        "peak-capture grading unlocks as coverage builds.")

    _align_exit_parts(graded, findings, headline)
    adds_up = _exit_parts_sentence(findings)

    # Examples: the largest verdicts, each provable on its position page.
    # A spread is one swing. Ranking the legs separately surfaces a
    # bought-back short and its long wing as two huge offsetting numbers.
    examples = []
    swing_groups = _cluster_structure_groups(graded.to_dict("records"))
    swing_groups.sort(
        key=lambda members: abs(sum(
            float(m["early_close_vs_expiry_delta"]) for m in members
        )),
        reverse=True,
    )
    for members in swing_groups[:3]:
        if len(members) >= 2:
            delta = sum(float(m["early_close_vs_expiry_delta"]) for m in members)
            title = _structure_action(members).rstrip(".")
            caption = ("vs holding to expiry" if delta < 0
                       else "better than expiry")
            closed = ""
            try:
                closed = _date_label(members[0].get("close_date"), today)
            except (TypeError, ValueError):
                closed = ""
            if closed:
                title = f"{title} · {closed}"
            examples.append({
                "symbol": members[0]["symbol"],
                "desc": title,
                "caption": caption,
                "delta": round(delta, 2),
                "delta_text": _signed(delta),
                "tone": "pos" if delta >= 0 else "neg",
                "close_label": closed,
            })
            continue
        row = members[0]
        delta = float(row["early_close_vs_expiry_delta"])
        label = _contract_label(row)
        if row["was_rolled"]:
            title = f"Rolled away from the {label}"
            caption = ("strike was never tested" if row["expired_worthless"]
                       else "roll sidestepped a finish in the money")
        elif row["direction"] == "Sold":
            title = f"Bought back the {label}"
            caption = ("vs holding to expiry" if delta < 0
                       else "better than expiry")
        else:
            title = (f"Sold to close the {label} early" if delta < 0
                     else f"Sold to close the {label} near the highs")
            caption = ("vs holding to expiry" if delta < 0
                       else "better than expiry")
        closed = ""
        try:
            closed = _date_label(row.get("close_date"), today)
        except (TypeError, ValueError):
            closed = ""
        if closed:
            title = f"{title} · {closed}"
        examples.append({
            "symbol": row["symbol"],
            "desc": title,
            "caption": caption,
            "delta": round(delta, 2),
            "delta_text": _signed(delta),
            "tone": "pos" if delta >= 0 else "neg",
            "close_label": closed,
        })

    return {
        "n_graded": int(len(graded)),
        "headline": headline,
        "findings": findings,
        "examples": examples,
        "pending_note": pending_note,
        "kept_at_expiry": kept_at_expiry,
        "adds_up": adds_up,
    }


def _bucket_net(frame):
    if frame is None or len(frame) == 0:
        return 0.0
    return float(frame["early_close_vs_expiry_delta"].sum())


def _align_exit_parts(graded, findings, headline):
    """Show the dollars that add up to the headline.

    Rolls already print a count. Their net is a second figure. A bucket
    with a single close stays out of its own row and lands in Other early
    closes, so the headline is still the sum of the dollar rows.
    """
    longs = graded[(graded["direction"] == "Bought") & ~graded["was_rolled"]]
    shorts = graded[(graded["direction"] == "Sold") & ~graded["was_rolled"]]
    rolls = graded[graded["was_rolled"]]
    known = graded.index.isin(longs.index) | graded.index.isin(shorts.index) | graded.index.isin(rolls.index)
    rest = graded.loc[~known]
    buckets = []
    if len(longs):
        buckets.append(("long", _bucket_net(longs), int(len(longs))))
    if len(shorts):
        buckets.append(("short", _bucket_net(shorts), int(len(shorts))))
    if len(rolls):
        buckets.append(("roll", _bucket_net(rolls), int(len(rolls))))
    if len(rest):
        buckets.append(("rest", _bucket_net(rest), int(len(rest))))
    if not buckets:
        return
    net_all = _bucket_net(graded)
    shown = allocate_rounded([item[1] for item in buckets], net_all)
    by_key = {
        item[0]: (dollars, item[2])
        for item, dollars in zip(buckets, shown)
    }

    def _rewrite(label, dollars):
        for finding in findings:
            if finding.get("label") == label:
                finding["value"] = _signed(dollars)
                finding["tone"] = "pos" if dollars >= 0 else "neg"
                return

    other_dollars = 0
    other_n = 0
    named = (
        ("long", "Long exits"),
        ("short", "Short buybacks"),
    )
    for key, label in named:
        if key not in by_key:
            continue
        dollars, count = by_key[key]
        if count >= 2:
            _rewrite(label, dollars)
        else:
            other_dollars += dollars
            other_n += count
    if "roll" in by_key:
        dollars, count = by_key["roll"]
        if count >= 2:
            for finding in findings:
                if finding.get("label") == "Rolls never tested":
                    finding["net_text"] = _signed(dollars)
                    finding["net_tone"] = "pos" if dollars >= 0 else "neg"
        else:
            other_dollars += dollars
            other_n += count
    if "rest" in by_key:
        dollars, count = by_key["rest"]
        other_dollars += dollars
        other_n += count
    if other_n:
        findings.append({
            "label": "Other early closes",
            "value": _signed(other_dollars),
            "tone": "pos" if other_dollars >= 0 else "neg",
            "detail": (
                f"{other_n} early close{'s' if other_n != 1 else ''} "
                "outside the rows above. Included in the headline."
            ),
        })
    total = sum(shown)
    if total > 1:
        headline["text"] = "more by exiting early than holding to expiry"
    elif total < -1:
        headline["text"] = "less by exiting early than holding to expiry"
    else:
        headline["text"] = "about the same as holding every contract to expiry"
    headline["value"] = _signed(total)
    headline["tone"] = "pos" if total >= 0 else "neg"


def _exit_parts_sentence(findings):
    labels = {finding.get("label") for finding in findings}
    parts = []
    if "Long exits" in labels:
        parts.append("long exits")
    if "Short buybacks" in labels:
        parts.append("short buybacks")
    if "Rolls never tested" in labels:
        parts.append("rolls")
    if "Other early closes" in labels:
        parts.append("other early closes")
    if len(parts) < 2:
        return ""
    if len(parts) == 2:
        joined = f"{parts[0]} and {parts[1]}"
    else:
        joined = ", ".join(parts[:-1]) + f", and {parts[-1]}"
    return f"{joined[:1].upper()}{joined[1:]} add up to the headline."


# ── Rolling self-comparison ──────────────────────────────────────────────

def execution_trend(graded, today=None, window_days=TREND_WINDOW_DAYS):
    """Recent early-exit record vs the lifetime baseline.

    ``graded`` — already-_prep'd rows with a non-null delta (the caller
    filters). Returns None until there are MIN_TREND_RECENT recent exits
    AND an out-of-window baseline to compare against; else
    {recent_avg, baseline_avg, n_recent} (the profile card phrases it).
    """
    if graded is None or len(graded) == 0 or "close_date" not in graded.columns:
        return None
    today = today or date.today()
    cutoff = today - timedelta(days=window_days)
    recent = graded[graded["close_date"] >= cutoff]
    baseline = graded[graded["close_date"] < cutoff]
    if len(recent) < MIN_TREND_RECENT or len(baseline) < MIN_TREND_RECENT:
        return None
    recent_avg = float(recent["early_close_vs_expiry_delta"].mean())
    baseline_avg = float(baseline["early_close_vs_expiry_delta"].mean())
    return {
        "recent_avg": round(recent_avg, 2),
        "baseline_avg": round(baseline_avg, 2),
        "n_recent": int(len(recent)),
    }


# ── Verdict maturation (Daily Review) ────────────────────────────────────

def _short_label(row):
    """"$200 call" — the compact handle for feed rows where the expiry is
    already carried by an adjacent badge or days-left figure."""
    try:
        strike = float(row.get("option_strike"))
        strike_txt = f"${int(strike)}" if strike == int(strike) else f"${strike:g}"
    except (TypeError, ValueError):
        strike_txt = ""
    ot = str(row.get("option_type") or "").upper()
    otype = "call" if ot.startswith("C") else "put" if ot.startswith("P") else "option"
    return f"{strike_txt} {otype}".strip()


def _verdict_action(row):
    """The SHORT action line for a landed verdict in the Daily Review feed.

    The row already leads with the signed dollar delta in its own column,
    so this line only says WHAT HAPPENED — no numbers repeated (Aug 2026
    readability pass; the full sentence form lives on in
    _verdict_sentence for the email digest, which has no layout to lean
    on)."""
    delta = float(row["early_close_vs_expiry_delta"])
    short = _short_label(row)
    if row["was_rolled"]:
        if row["expired_worthless"]:
            return f"Rolled off the {short} — the old strike was never tested."
        return f"Rolled off the {short} — the old strike finished in the money."
    if str(row["direction"]) == "Sold":
        if delta < 0:
            if row["expired_worthless"]:
                return f"Bought back the {short}; it expired worthless anyway."
            return f"Bought back the {short}; holding would have paid more."
        return f"Bought back the {short} before it finished in the money."
    if delta < 0:
        return f"Sold to close the {short} early; it was worth more at expiry."
    return f"Sold to close the {short}; the exit beat the expiry outcome."


def _verdict_money(v) -> str:
    """$820 when the dollar is whole, $24,171.17 when it is not."""
    try:
        n = float(v)
    except (TypeError, ValueError):
        return _money(0)
    if abs(n - round(n)) < 0.005:
        return _money(n, 0)
    return _money(n, 2)


def _close_on(row) -> str:
    closed = row.get("close_date")
    try:
        ts = pd.Timestamp(closed)
        label = ts.strftime("%b %-d")
        if int(ts.year) != date.today().year:
            label = f"{label}, {int(ts.year)}"
        return f" on {label}"
    except (TypeError, ValueError):
        return ""


def _verdict_sentence(row):
    """One landed verdict as a full sentence for the weekly email.

    Plain result: who closed, whether the option expired worthless or
    finished in the money, and how many dollars the exit made or gave
    up compared with holding to expiry. The dollar is a magnitude; the
    words carry the direction. A long option is sold to close; a short
    option is bought back.
    """
    delta = float(row["early_close_vs_expiry_delta"])
    label = _contract_label(row)
    when = _close_on(row)
    money = _verdict_money(delta)
    worthless = bool(row.get("expired_worthless"))
    if row.get("was_rolled"):
        if worthless:
            return (f"You rolled out of the {label}{when}. It expired "
                    f"worthless, so the old strike was never tested.")
        return (f"You rolled out of the {label}{when}. It finished in "
                f"the money, so the roll avoided {money}.")
    if str(row.get("direction")) == "Sold":
        if delta < 0 and worthless:
            return (f"You bought back the {label}{when}. It expired "
                    f"worthless, so that close gave up {money}.")
        if delta < 0:
            return (f"You bought back the {label}{when}. Holding to "
                    f"expiry would have been {money} better.")
        if worthless:
            return (f"You bought back the {label}{when}. It expired "
                    f"worthless, and that close beat holding by {money}.")
        return (f"You bought back the {label}{when}. It finished in "
                f"the money, so that close beat holding by {money}.")
    if delta < 0 and worthless:
        return (f"You sold to close the {label}{when}. It expired worthless, "
                f"so that close gave up {money}.")
    if delta < 0:
        return (f"You sold to close the {label}{when}. Holding to expiry would "
                f"have been {money} better.")
    if worthless:
        return (f"You sold to close the {label}{when}. It expired worthless, "
                f"so that close beat holding by {money}.")
    return (f"You sold to close the {label}{when}. That close beat holding to "
            f"expiry by {money}.")


# Multi-leg labels from int_strategy_classification. Used when the
# warehouse already tagged the legs; the structural fallback below
# matches the same pairing rule (opposite direction or call+put on one
# expiry) so Daily Review still groups a VICR-style put spread even if
# the strategy column is not on the frame.
_MULTI_LEG_STRATEGIES = {
    "Call Spread", "Put Spread", "Iron Condor",
    "Straddle", "Strangle",
    "Diagonal Call Spread", "Diagonal Put Spread",
}


def _tenant_key(row):
    """Broker-stable grouping key — tenant_id first, account only for
    legacy rows. Same physical VICR spread in two users' tenants must
    stay two verdicts."""
    raw = row.get("tenant_id")
    if raw is None or (isinstance(raw, float) and pd.isna(raw)):
        raw = row.get("account") or ""
    return str(raw).strip()


def _option_side(row):
    ot = str(row.get("option_type") or "").upper()
    if ot.startswith("C"):
        return "C"
    if ot.startswith("P"):
        return "P"
    return ""


def _structure_bucket(row):
    return (_tenant_key(row), str(row.get("symbol") or "").upper(),
            row.get("option_expiry"))


def _is_multi_leg_structure(members):
    """True when these same-expiry legs are one strategy, not N unrelated
    contracts. Opposite directions → vertical / condor; both call and
    put → straddle / strangle / condor. A warehouse strategy tag wins
    when present."""
    if len(members) < 2:
        return False
    strategies = {str(m.get("strategy") or "") for m in members}
    if strategies & _MULTI_LEG_STRATEGIES:
        return True
    dirs = {str(m.get("direction") or "") for m in members}
    sides = {_option_side(m) for m in members} - {""}
    if "Bought" in dirs and "Sold" in dirs:
        return True
    if sides >= {"C", "P"}:
        return True
    return False


def _fmt_strikes(members):
    strikes = []
    for m in members:
        try:
            s = float(m.get("option_strike"))
        except (TypeError, ValueError):
            continue
        if s not in strikes:
            strikes.append(s)
    strikes.sort()
    bits = []
    for s in strikes:
        bits.append(f"${int(s)}" if s == int(s) else f"${s:g}")
    return " / ".join(bits)


def _is_same_day_long_buy(row):
    """Bought contract that expires the day it was opened."""
    if str(row.get("direction") or "") != "Bought":
        return False
    opened = str(row.get("open_date") or "")[:10]
    expiry = str(row.get("option_expiry") or "")[:10]
    return bool(opened) and opened == expiry


def _structure_kind(members):
    sides = {_option_side(m) for m in members} - {""}
    dirs = {str(m.get("direction") or "") for m in members}
    tagged = {str(m.get("strategy") or "") for m in members} & _MULTI_LEG_STRATEGIES
    if len(tagged) == 1:
        return tagged.pop()
    if sides == {"P"}:
        return "Put Spread"
    if sides == {"C"}:
        return "Call Spread"
    if sides >= {"C", "P"} and dirs in ({"Bought"}, {"Sold"}):
        strikes = {m.get("option_strike") for m in members}
        return "Straddle" if len(strikes) == 1 else "Strangle"
    if sides >= {"C", "P"}:
        return "Iron Condor"
    return "Spread"


def _structure_name(members):
    kind = _structure_kind(members)
    strikes = _fmt_strikes(members)
    if kind == "Iron Condor":
        puts = [m for m in members if _option_side(m) == "P"]
        calls = [m for m in members if _option_side(m) == "C"]
        put_s = _fmt_strikes(puts) if puts else ""
        call_s = _fmt_strikes(calls) if calls else ""
        if put_s and call_s:
            return f"{put_s} / {call_s} iron condor"
        return f"{strikes} iron condor".strip()
    if kind in ("Straddle", "Strangle"):
        return f"{strikes} {kind.lower()}"
    if kind == "Put Spread":
        return f"{strikes} put spread"
    if kind == "Call Spread":
        return f"{strikes} call spread"
    return f"{strikes} {kind.lower()}".strip()


def _structure_action(members):
    return f"Closed the {_structure_name(members)}."


def _structure_sentence(members):
    """One sentence for a whole spread. The dollar is the net of the legs."""
    name = _structure_name(members)
    delta = sum(float(m["early_close_vs_expiry_delta"]) for m in members)
    n = len(members)
    legs = "both legs" if n == 2 else "all legs"
    money = _verdict_money(delta)
    if delta < 0:
        return (f"You closed the {name}. Holding {legs} to expiry "
                f"would have been {money} better.")
    if delta > 0:
        return (f"You closed the {name}. That close beat holding "
                f"{legs} to expiry by {money}.")
    return (f"You closed the {name}. That close came out even with "
            f"holding {legs} to expiry.")


def _leg_qty(row) -> float:
    qty = _num(row.get("contracts"))
    if qty is None or qty <= 0:
        direction = str(row.get("direction") or "")
        if direction == "Sold":
            qty = _num(row.get("contracts_sold_to_open"))
        elif direction == "Bought":
            qty = _num(row.get("contracts_bought_to_open"))
        else:
            qty = max(
                _num(row.get("contracts_sold_to_open")) or 0,
                _num(row.get("contracts_bought_to_open")) or 0,
            )
    if qty is None or qty <= 0:
        return 1.0
    return abs(qty)


def _leg_strike(row) -> float:
    strike = _num(row.get("option_strike"))
    return strike if strike is not None else 0.0


def _pair_vertical_legs(members):
    """Pair one short with one long of the same type.

    Same size first, then the nearest strike — the same rule as a
    vertical on the position page. A second spread on that expiry is
    its own verdict. A leftover leg (two shorts, no long) stays alone.
    """
    groups = []
    by_side = {}
    for member in members:
        by_side.setdefault(_option_side(member) or "", []).append(member)
    used = set()
    for legs in by_side.values():
        shorts = [m for m in legs if str(m.get("direction") or "") == "Sold"]
        longs = [m for m in legs if str(m.get("direction") or "") == "Bought"]
        unused = list(longs)
        for short in shorts:
            if not unused:
                break
            short_qty = _leg_qty(short)
            short_strike = _leg_strike(short)

            def _key(leg, _qty=short_qty, _strike=short_strike):
                qty_gap = 0 if abs(_leg_qty(leg) - _qty) < 1e-6 else 1
                return (qty_gap, abs(_leg_strike(leg) - _strike))

            match = min(unused, key=_key)
            unused.remove(match)
            groups.append([short, match])
            used.add(id(short))
            used.add(id(match))
        for leg in legs:
            if id(leg) not in used:
                groups.append([leg])
    return groups


def _vertical_group_qty(members):
    """Contract count for a complete vertical, else ``None``."""
    if len(members) < 2:
        return None
    quantities = [_leg_qty(member) for member in members]
    if max(quantities) - min(quantities) > 1e-6:
        return None
    return quantities[0]


def _condor_episodes_match(call, put):
    """True when two verticals have evidence they belong to one condor."""
    members = list(call) + list(put)
    tagged = {
        str(member.get("strategy") or "").strip() for member in members
    }
    if tagged == {"Iron Condor"}:
        return True
    opened = {
        str(member.get("open_date") or "")[:10] for member in members
    } - {""}
    return len(opened) == 1


def _combine_condor_verticals(verticals):
    """Recombine same-size call and put verticals into iron condors.

    ``_pair_vertical_legs`` has to run first so unrelated same-day long
    call/put scalps stay standalone. Once both sides have a defined-risk
    vertical, equal contract counts are the structural evidence that the
    four legs are one condor. Unequal sides remain two vertical groups.
    """
    calls = [
        group for group in verticals
        if {_option_side(member) for member in group} == {"C"}
    ]
    puts = [
        group for group in verticals
        if {_option_side(member) for member in group} == {"P"}
    ]
    others = [
        group for group in verticals
        if {_option_side(member) for member in group} not in ({"C"}, {"P"})
    ]
    unused_puts = set(range(len(puts)))
    combined = []
    used_calls = set()
    for call_index, call in enumerate(calls):
        call_qty = _vertical_group_qty(call)
        if call_qty is None:
            continue
        same_size = [
            put_index for put_index in unused_puts
            if (
                _vertical_group_qty(puts[put_index]) is not None
                and abs(_vertical_group_qty(puts[put_index]) - call_qty) < 1e-6
                and _condor_episodes_match(call, puts[put_index])
            )
        ]
        if not same_size:
            continue
        put_index = min(same_size)
        unused_puts.remove(put_index)
        used_calls.add(call_index)
        combined.append(call + puts[put_index])
    combined.extend(
        call for call_index, call in enumerate(calls)
        if call_index not in used_calls
    )
    combined.extend(puts[put_index] for put_index in sorted(unused_puts))
    combined.extend(others)
    return combined


def _cluster_structure_groups(records):
    """Partition same-(tenant, symbol, expiry) rows into spreads or
    standalone contracts.

    A call and a put on that expiry (a condor, straddle, or strangle)
    stay one verdict. One option type with both a short and a long is
    paired into verticals, one spread at a time. Two longs, or two
    shorts, stay separate trades.
    """
    buckets = {}
    for rec in records:
        buckets.setdefault(_structure_bucket(rec), []).append(rec)
    groups = []
    for members in buckets.values():
        if len(members) < 2 or not _is_multi_leg_structure(members):
            groups.extend([[m] for m in members])
            continue
        sides = {_option_side(m) for m in members} - {""}
        if sides >= {"C", "P"}:
            # Pair a short with its long wing first. A same-day long that
            # is not that wing (Long Call / Long Put) stays a scalp. A
            # spread's long leg stays with the short.
            paired = _pair_vertical_legs(members)
            verticals = [group for group in paired if len(group) >= 2]
            groups.extend(_combine_condor_verticals(verticals))
            loose = []
            for group in paired:
                if len(group) >= 2:
                    continue
                # Not the matched wing. A same-day long buy stays a
                # single even if a stale Call Spread tag is still on it.
                if _is_same_day_long_buy(group[0]):
                    groups.append(group)
                else:
                    loose.append(group[0])
            if len(loose) >= 2 and _is_multi_leg_structure(loose):
                groups.append(loose)
            else:
                groups.extend([[m] for m in loose])
            continue
        groups.extend(_pair_vertical_legs(members))
    return groups


def _num(value):
    try:
        if value is None or (isinstance(value, float) and pd.isna(value)):
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


def normalize_option_multiplier(contracts, fill_price, cash):
    """Contract count and closing cash with the 100-share factor applied once.

    Option quantity in this warehouse is a contract count. Closing cash
    is ``price × contracts × 100`` (fees can move it by a dollar or two
    per contract). Two bad shapes double that 100:

    * Cash equals ``price × contracts × 100 × 100`` while the contract
      count itself is a real lot (under 100). Divide the cash by 100.
      That is a synthetic bad shape: one contract at about $2.42
      stored as $24,171 instead of $241.71. The live MU $1100 call is
      not this shape — 5 contracts sold at $48.35 for $24,171.17
      (bought Sep 22 for $23,828.31, sold Sep 23, expired worthless).
      That cash already is price × contracts × 100, and it stays.
    * Quantity is a share count (a multiple of 100) and the cash equals
      ``price × quantity`` with no ×100. The settlement must use
      ``quantity / 100`` contracts. The cash is already the dollar premium.

    A real 100-contract trade whose cash equals ``price × 100 × 100``
    is left alone. Ten contracts at $24.17 ($24,171) are also left alone.
    """
    qty = _num(contracts)
    price = _num(fill_price)
    amount = _num(cash)
    if qty is None or qty <= 0 or amount is None:
        return qty, amount
    qty = abs(qty)
    if price is None or price <= 0:
        return qty, amount
    price = abs(price)
    once = price * qty * 100.0
    fee_room = max(2.0, 1.5 * qty)

    def _same(left, right):
        return abs(abs(left) - abs(right)) <= fee_room

    if _same(amount, once):
        return qty, amount
    if qty < 100 and _same(amount, once * 100.0):
        signed = -abs(amount) / 100.0 if amount < 0 else abs(amount) / 100.0
        return qty, round(signed, 2)
    if qty >= 100 and abs(qty % 100) < 1e-6 and _same(amount, price * qty):
        return qty / 100.0, amount
    return qty, amount


def early_close_delta(row):
    """Dollars the early close made (+) or gave up (−) versus expiry.

    ``closing cash − settlement``. Settlement is intrinsic per share
    × 100 × contracts, once. A long receives that intrinsic; a short
    pays it. Equity options use the same intrinsic (the share assignment
    is a different line; this is only the option's leftover value).
    Out of the money, intrinsic is $0, so the dollar is the exit cash.

    Returns None when the expiry close or the exit cash is missing.
    """
    from app.expiry_settlement import intrinsic_per_share

    close = _num(row.get("underlying_close_at_expiry"))
    strike = _num(row.get("option_strike"))
    if close is None or strike is None:
        return None
    price = row.get("close_price")
    if price is None:
        price = row.get("fill_price")
    cash = (_num(row.get("cost_to_close")) or 0.0) + (
        _num(row.get("proceeds_from_close")) or 0.0
    )
    if row.get("cost_to_close") is None and row.get("proceeds_from_close") is None:
        return None
    qty, cash = normalize_option_multiplier(row.get("contracts"), price, cash)
    if qty is None or qty <= 0:
        return None
    per = intrinsic_per_share(row.get("option_type"), strike, close)
    settlement = per * 100.0 * qty
    if str(row.get("direction") or "") == "Sold":
        settlement = -settlement
    elif str(row.get("direction") or "") != "Bought":
        return None
    return round(cash - settlement, 2)


def audit_verdict_frame(df):
    """Replace a stored verdict dollar when the close price shows a bad ×100.

    Rows with no close price keep the warehouse dollar, so existing
    page fixtures are unchanged. When the close price is present, the
    dollar is recomputed from the exit cash and the underlying close
    on the expiry date. A second ×100 on that cash is removed first.
    """
    if df is None or getattr(df, "empty", True):
        return df
    if "close_price" not in df.columns and "fill_price" not in df.columns:
        return df
    out = df.copy()
    deltas = []
    worthless = []
    contracts = []
    for _, row in out.iterrows():
        raw = row.to_dict()
        price = raw.get("close_price")
        if price is None or (isinstance(price, float) and pd.isna(price)):
            price = raw.get("fill_price")
        if price is None or (isinstance(price, float) and pd.isna(price)):
            deltas.append(raw.get("early_close_vs_expiry_delta"))
            worthless.append(raw.get("expired_worthless"))
            contracts.append(raw.get("contracts"))
            continue
        fresh = early_close_delta(raw)
        if fresh is None:
            deltas.append(raw.get("early_close_vs_expiry_delta"))
            worthless.append(raw.get("expired_worthless"))
            contracts.append(raw.get("contracts"))
            continue
        from app.expiry_settlement import intrinsic_per_share
        per = intrinsic_per_share(
            raw.get("option_type"), raw.get("option_strike"),
            raw.get("underlying_close_at_expiry"),
        )
        qty, _cash = normalize_option_multiplier(
            raw.get("contracts"), price,
            (_num(raw.get("cost_to_close")) or 0.0)
            + (_num(raw.get("proceeds_from_close")) or 0.0),
        )
        deltas.append(fresh)
        worthless.append(per <= 0)
        contracts.append(qty if qty is not None else raw.get("contracts"))
    out["early_close_vs_expiry_delta"] = deltas
    if "expired_worthless" in out.columns:
        out["expired_worthless"] = worthless
    if "contracts" in out.columns:
        out["contracts"] = contracts
    return out


def _date_label(d, today):
    """Weekday and date. The year is included when it is not ``today``'s year."""
    ts = pd.Timestamp(d)
    anchor = today
    try:
        if anchor is not None and int(ts.year) != int(pd.Timestamp(anchor).year):
            return ts.strftime("%a %b %-d, %Y")
    except (TypeError, ValueError):
        pass
    return ts.strftime("%a %b %-d")


def _leg_fill_price(row):
    price = _num(row.get("close_price"))
    if price is None:
        price = _num(row.get("fill_price"))
    return price


def _leg_close_cash(row):
    """Signed cash of the closing fills. Negative means paid to close.

    When the per-share close price is present, a second ×100 on that
    cash (or a share-count quantity) is removed before the page prints
    "Paid $X to close". Rows with no close price keep the warehouse cash.
    """
    cost = _num(row.get("cost_to_close"))
    proceeds = _num(row.get("proceeds_from_close"))
    if cost is None and proceeds is None:
        return None
    cash = (cost or 0.0) + (proceeds or 0.0)
    _qty, normalized = normalize_option_multiplier(
        row.get("contracts"), _leg_fill_price(row), cash,
    )
    return normalized


def _leg_expiry_cash(row):
    """Signed cash holding to expiry would have paid the trader.

    Recompute from per-share intrinsic and the audited contract count
    when the close fill price is present. ``expiry_settlement_value``
    was calculated with the warehouse quantity, which can be 100× high
    when one contract was stored as 100 shares. A short pays that
    value; a long receives it. Worthless is $0.
    """
    intrinsic = _num(row.get("intrinsic_at_expiry"))
    price = _leg_fill_price(row)
    cash = (_num(row.get("cost_to_close")) or 0.0) + (
        _num(row.get("proceeds_from_close")) or 0.0
    )
    qty = _num(row.get("contracts"))
    if price is not None and qty is not None:
        qty, _normalized = normalize_option_multiplier(
            row.get("contracts"), price, cash,
        )
    if price is not None and intrinsic is not None and qty is not None:
        settlement = intrinsic * 100.0 * abs(qty)
    else:
        settlement = _num(row.get("expiry_settlement_value"))
        if settlement is None:
            if intrinsic is None or qty is None:
                return None
            settlement = intrinsic * 100.0 * abs(qty)
    direction = str(row.get("direction") or "")
    if direction == "Sold":
        return -abs(settlement)
    if direction == "Bought":
        return abs(settlement)
    return None


def _sum_known(values):
    if not any(v is not None for v in values):
        return None
    return round(sum(v or 0.0 for v in values), 2)


def _close_phrase(cash):
    if cash is None:
        return None
    if abs(cash) < 0.005:
        return "Closed at $0"
    if cash < 0:
        return f"Paid {_verdict_money(cash)} to close"
    return f"Received {_verdict_money(cash)} to close"


def _worth_phrase(expiry_cash):
    """What the option (or the net spread) was worth at expiry.

    A negative settlement is a cost (a short finished in the money).
    Saying it was "worth" that amount reads as a credit.
    """
    if expiry_cash is None:
        return None
    if abs(expiry_cash) < 0.005:
        return "Worth $0 at expiry"
    if expiry_cash < 0:
        return f"Would have cost {_verdict_money(expiry_cash)} at expiry"
    return f"Worth {_verdict_money(expiry_cash)} at expiry"


def _outcome_phrase(delta):
    if abs(delta) < 0.005:
        return "Even with holding"
    if delta > 0:
        return f"Saved {_verdict_money(delta)}"
    return f"Cost {_verdict_money(delta)}"


def _verdict_amounts(members):
    close_cash = _sum_known([_leg_close_cash(m) for m in members])
    expiry_cash = _sum_known([_leg_expiry_cash(m) for m in members])
    return {
        "closed_cash": close_cash,
        "expiry_cash": expiry_cash,
        "closed_label": _close_phrase(close_cash),
        "worth_label": _worth_phrase(expiry_cash),
    }


def verdicts_landed(df, start, end, today=None):
    """Verdicts that MATURED in [start, end] — early closes whose expiry
    date arrived in the window, making the counterfactual knowable.

    The weekly email passes the last 7 days. Overview passes every expiry
    through today: a 7-day window hid the whole graded book whenever
    nothing had expired that week.

    Complementary legs of one structure (put/call spread, iron condor,
    straddle/strangle) on the same tenant + expiry collapse to ONE row
    whose delta is the net vs holding every leg. A standalone option
    stays its own verdict — pairing two unrelated VICR-sized numbers as
    if they were independent trades is the failure this grouping stops.

    When a row carries the per-share exit price, the dollar is recomputed
    (×100 once, against the underlying close on the expiry date) before
    the legs are grouped.

    ``today`` decides whether the expiry date prints a year. It defaults
    to ``end``.
    """
    df = _prep(df)
    df = audit_verdict_frame(df)
    if df.empty or "gradeable_early_close" not in df.columns:
        return []
    rows = df[df["gradeable_early_close"]
              & df["early_close_vs_expiry_delta"].notna()
              & df["option_expiry"].notna()
              & (df["option_expiry"] >= start)
              & (df["option_expiry"] <= end)]
    if rows.empty:
        return []
    anchor = today or end
    groups = _cluster_structure_groups(
        [r.to_dict() for _, r in rows.iterrows()])
    out = []
    for members in groups:
        amounts = _verdict_amounts(members)
        if len(members) == 1:
            r = members[0]
            delta = round(float(r["early_close_vs_expiry_delta"]), 2)
            out.append({
                "symbol": r["symbol"],
                "label": _short_label(r),
                "landed": r["option_expiry"].isoformat(),
                "landed_label": _date_label(r["option_expiry"], anchor),
                # action → the page feed (delta rendered separately);
                # sentence → the email digest (self-contained prose).
                "action": _verdict_action(r),
                "sentence": _verdict_sentence(r),
                "delta": delta,
                "outcome_label": _outcome_phrase(delta),
                "structure": None,
                **amounts,
            })
            continue
        delta = round(sum(
            float(m["early_close_vs_expiry_delta"]) for m in members), 2)
        exp = members[0]["option_expiry"]
        out.append({
            "symbol": members[0]["symbol"],
            "label": _structure_name(members),
            "landed": exp.isoformat(),
            "landed_label": _date_label(exp, anchor),
            "action": _structure_action(members),
            "sentence": _structure_sentence(members),
            "delta": delta,
            "outcome_label": _outcome_phrase(delta),
            "structure": _structure_kind(members),
            **amounts,
        })
    out.sort(key=lambda v: abs(v["delta"]), reverse=True)
    return out


def verdict_totals(items):
    """Net of graded verdicts: saved, cost, or even, across the list."""
    if not items:
        return None
    delta = round(sum(float(v["delta"]) for v in items), 2)
    n = len(items)
    noun = "verdict" if n == 1 else "verdicts"
    if abs(delta) < 0.005:
        label = f"Closing early came out even across {n} {noun}"
        short = "Even"
    elif delta > 0:
        money = _verdict_money(delta)
        label = f"Closing early saved {money} across {n} {noun}"
        short = f"Saved {money}"
    else:
        money = _verdict_money(delta)
        label = f"Closing early cost {money} across {n} {noun}"
        short = f"Cost {money}"
    return {"n": n, "delta": delta, "label": label, "short": short}


def overview_graded_verdicts(df, today):
    """Every early close whose expiry has arrived, through ``today``.

    Overview used to ask only for the last 7 days. Pending rows have no
    such window, so a book whose recent expiries are still ahead showed
    "N waiting" and the next contract, and every graded close older than
    a week disappeared.
    """
    items = verdicts_landed(df, date.min, today, today=today)
    return items, verdict_totals(items)


def verdicts_pending(df, today):
    """The open loop: early closes whose expiry hasn't arrived yet. Each
    one is a verdict already in the mail — {n, next_date_label, items}.
    Multi-leg structures count as one pending verdict.

    A close that is already graded (expiry price is in, delta is known)
    stays off this list even when the expiry date is today, so it is not
    both a verdict and a wait.
    """
    df = _prep(df)
    if df.empty or "close_type" not in df.columns:
        return None
    rows = df[(df["close_type"] == "Closed")
              & df["close_date"].notna()
              & df["option_expiry"].notna()
              & (df["close_date"] < df["option_expiry"])
              & (df["option_expiry"] >= today)]
    if "gradeable_early_close" in rows.columns and "early_close_vs_expiry_delta" in rows.columns:
        graded = rows["gradeable_early_close"] & rows["early_close_vs_expiry_delta"].notna()
        rows = rows[~graded]
    if rows.empty:
        return None
    groups = _cluster_structure_groups(
        [r.to_dict() for _, r in rows.iterrows()])
    groups.sort(key=lambda g: g[0]["option_expiry"])
    items = []
    for members in groups:
        r = members[0]
        expiry_label = _date_label(r["option_expiry"], today)
        if len(members) == 1:
            items.append({
                "symbol": r["symbol"],
                "label": _contract_label(r),
                "short_label": _short_label(r),
                "expiry": r["option_expiry"].isoformat(),
                "expiry_label": expiry_label,
                "days_away": int((r["option_expiry"] - today).days),
            })
        else:
            name = _structure_name(members)
            items.append({
                "symbol": r["symbol"],
                "label": name,
                "short_label": name,
                "expiry": r["option_expiry"].isoformat(),
                "expiry_label": expiry_label,
                "days_away": int((r["option_expiry"] - today).days),
            })
    nxt = items[0]
    return {
        "n": len(items),
        "next_date_label": nxt["expiry_label"],
        "next_symbol": nxt["symbol"],
        "next_label": nxt["label"],
        "next_short_label": nxt["short_label"],
        "items": items,
    }


# ── Live open-option record (Daily Review) ───────────────────────────────

def open_option_record(df, today):
    """The record so far on OPEN contracts — the number a premium seller
    checks daily. Strictly observational: premium captured / mark vs cost
    and days left; never a suggestion.

    Returns {"shorts": [...], "longs": [...]} or None. Only contracts the
    live broker snapshot actually carries (a never-snapshotted open
    contract has no mark to report)."""
    if df is None or df.empty:
        return None
    out = df.copy()
    for col in ("premium_received", "premium_paid", "current_market_value",
                "current_unrealized_pnl", "option_strike",
                "contracts_sold_to_open", "contracts_bought_to_open"):
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").fillna(0.0)
    out["option_expiry"] = pd.to_datetime(
        out["option_expiry"], errors="coerce").dt.date
    out = out[out["option_expiry"].notna()
              & (out["option_expiry"] >= today)
              & ((out["current_market_value"].abs() > 0.004)
                 | (out["current_unrealized_pnl"].abs() > 0.004))]
    if out.empty:
        return None

    shorts, longs = [], []
    for _, r in out.iterrows():
        days_left = int((r["option_expiry"] - today).days)
        base = {
            "symbol": str(r.get("symbol") or "").upper(),
            "label": _contract_label(r),
            "days_left": days_left,
            "unrealized": round(float(r["current_unrealized_pnl"]), 2),
        }
        if str(r.get("direction")) == "Sold" and r["premium_received"] > 0.004:
            pct = float(r["current_unrealized_pnl"]) / float(r["premium_received"])
            shorts.append({
                **base,
                "premium": round(float(r["premium_received"]), 2),
                "captured_pct": max(-999, min(999, round(pct * 100))),
            })
        elif str(r.get("direction")) == "Bought" and r["premium_paid"] < -0.004:
            paid = -float(r["premium_paid"])
            longs.append({
                **base,
                "paid": round(paid, 2),
                "mark": round(float(r["current_market_value"]), 2),
                "change_pct": max(-999, min(999, round(
                    float(r["current_unrealized_pnl"]) / paid * 100))),
            })
    if not shorts and not longs:
        return None
    shorts.sort(key=lambda x: x["days_left"])
    longs.sort(key=lambda x: x["days_left"])
    return {"shorts": shorts, "longs": longs}


# ── Position review integration ──────────────────────────────────────────

def _graded_early_closes(df, min_graded):
    """Graded early closes, or None when the symbol gate is not met."""
    df = _prep(df)
    df = audit_verdict_frame(df)
    if df.empty or "gradeable_early_close" not in df.columns:
        return None
    graded = df[df["gradeable_early_close"]
                & df["early_close_vs_expiry_delta"].notna()]
    if len(graded) < min_graded:
        return None
    return graded


def _group_early_sums(graded):
    """(n, n_worthless, worthless_sum, n_other, other_sum)."""
    mask = graded["expired_worthless"].fillna(False).astype(bool)
    worthless = graded[mask]
    other = graded[~mask]

    def _sum(part):
        if part.empty:
            return 0.0
        return float(part["early_close_vs_expiry_delta"].sum())

    return len(graded), len(worthless), _sum(worthless), len(other), _sum(other)


def _worthless_detail(frame, n_worthless, noun="option series"):
    """Split worthless-cost and in-the-money-save so a net save is not
    described as if the worthless closes were the reason."""
    n, n_w, w_sum, n_o, o_sum = _group_early_sums(frame)
    if n_worthless <= 0:
        return ""
    if n_w == n:
        if n == 1:
            return f"The {noun[:-1] if noun.endswith('s') else noun} you closed early would have expired worthless."
        if n == 2 and noun == "option series":
            return ("Both option series you closed early here would have "
                    "expired worthless anyway.")
        if noun == "buybacks":
            return f"All {n} buybacks would have expired worthless."
        return (f"All {n} option series you closed early here would have "
                f"expired worthless anyway.")
    bits = [
        f"{n_w} of {n} {noun} would have expired worthless.",
    ]
    if w_sum < -1:
        bits.append(f"Closing those gave up {_money(w_sum)} versus holding.")
    elif w_sum > 1:
        bits.append(f"Closing those came out {_money(w_sum)} ahead of holding.")
    if n_o and o_sum > 1:
        bits.append(
            f"The {n_o} that finished in the money saved {_money(o_sum)}."
        )
    elif n_o and o_sum < -1:
        bits.append(
            f"The {n_o} that finished in the money cost {_money(o_sum)} versus holding."
        )
    return " ".join(bits)


def _worthless_lead(worthless, n, graded=None):
    """Counterfactual lead. Only claims 'worthless' for contracts that were.

    When some finished in the money, the lead states both sides. Gluing
    "expired worthless anyway" to a net save is not true of those contracts.
    """
    if graded is not None and worthless > 0 and worthless < n:
        return _worthless_detail(graded, worthless)
    if worthless <= 0:
        return ""
    if worthless == n:
        if n == 1:
            return ("The option series you closed early here would have "
                    "expired worthless anyway.")
        if n == 2:
            return ("Both option series you closed early here would have "
                    "expired worthless anyway.")
        return (f"All {n} option series you closed early here would have "
                f"expired worthless anyway.")
    return (f"{worthless} of {n} option series you closed early here "
            f"expired worthless anyway.")


def symbol_execution_callout(df, min_graded=MIN_GRADED_SYMBOL):
    """Early-exit callout for the position summary card.

    Same gate and same dollars as ``symbol_execution_sentences``.
    Returns None when there were no graded early exits (or fewer than
    the gate). ``tone`` is ``cost`` / ``saved`` / ``even`` so the card
    can color a loss and a gain differently. The highlighted amount is
    the absolute dollar; the words around it carry the sign.
    """
    graded = _graded_early_closes(df, min_graded)
    if graded is None:
        return None
    net = float(graded["early_close_vs_expiry_delta"].sum())
    worthless = int(graded["expired_worthless"].sum())
    n = len(graded)
    if net < -1:
        tone = "cost"
        title = "Early exits cost you"
        tail_before = "Closing early gave up "
        amount_label = _money(net)
        tail_after = " versus holding."
    elif net > 1:
        tone = "saved"
        title = "Early exits saved you"
        tail_before = "Closing early came out "
        amount_label = _money(net)
        tail_after = " ahead versus holding."
    else:
        tone = "even"
        title = "Early exits came out even"
        tail_before = "Closing early came out about even."
        amount_label = ""
        tail_after = ""
    roll_line = ""
    if "was_rolled" in graded.columns:
        rolls = graded[graded["was_rolled"]]
        if len(rolls) >= 2:
            untested = int(rolls["expired_worthless"].sum())
            roll_line = (f"{untested} of {len(rolls)} rolls were never "
                         f"tested — the original strike expired worthless.")
    return {
        "tone": tone,
        "title": title,
        "lead": _worthless_lead(worthless, n, graded=graded),
        "tail_before": tail_before,
        "amount_label": amount_label,
        "tail_after": tail_after,
        "roll_line": roll_line,
    }


def symbol_execution_sentences(df, min_graded=MIN_GRADED_SYMBOL):
    """0-2 mirror sentences for one symbol's Position review card."""
    graded = _graded_early_closes(df, min_graded)
    if graded is None:
        return []
    out = []
    net = float(graded["early_close_vs_expiry_delta"].sum())
    worthless = int(graded["expired_worthless"].sum())
    if net < -1:
        verdict = f"closing early gave up {_money(net)} vs holding"
    elif net > 1:
        verdict = f"closing early came out {_money(net)} ahead"
    else:
        verdict = "closing early came out about even"
    if worthless <= 0:
        out.append(f"Early exits here: {verdict}.")
    elif worthless < len(graded):
        out.append(
            f"Early exits here: {_worthless_detail(graded, worthless)} "
            f"Net, {verdict}."
        )
    else:
        out.append(f"Early exits here: {worthless} of {len(graded)} expired "
                   f"worthless anyway — {verdict}.")
    if "was_rolled" in graded.columns:
        rolls = graded[graded["was_rolled"]]
        if len(rolls) >= 2:
            untested = int(rolls["expired_worthless"].sum())
            out.append(f"{untested} of {len(rolls)} rolls were never tested — "
                       f"the original strike expired worthless.")
    return out


def exit_notes(df):
    """{(tenant/account key, trade_symbol): verdict sentence} for the review.

    The same OCC contract can be traded in multiple physical accounts, so
    ``trade_symbol`` alone is not unique.  Keys mirror
    ``position_story._normalize_fills``: broker-stable ``tenant_id`` first,
    account display label only for legacy rows without a tenant id.
    """
    df = _prep(df)
    df = audit_verdict_frame(df)
    if df.empty or "gradeable_early_close" not in df.columns:
        return {}
    notes = {}
    graded = df[df["gradeable_early_close"]
                & df["early_close_vs_expiry_delta"].notna()
                & (df["early_close_vs_expiry_delta"].abs() >= MIN_NOTE_DELTA)]
    for _, row in graded.iterrows():
        delta = float(row["early_close_vs_expiry_delta"])
        tsym = row["trade_symbol"]
        if not tsym:
            continue
        raw_tenant_id = row.get("tenant_id")
        tenant_id = (
            ""
            if raw_tenant_id is None or pd.isna(raw_tenant_id)
            else str(raw_tenant_id).strip()
        )
        state_key = tenant_id or str(row.get("account") or "")
        if row["was_rolled"]:
            if row["expired_worthless"]:
                note = ("After the fact: the strike you rolled "
                        "away from expired worthless — the roll was never "
                        "tested.")
            else:
                note = (f"After the fact: the original strike "
                        f"finished in the money — rolling sidestepped "
                        f"{_money(delta)} of settlement value.")
        elif str(row["direction"]) == "Sold":
            if delta < 0:
                note = (f"After the fact: this contract expired "
                        f"worthless — the early close gave up {_money(delta)} "
                        f"vs holding."
                        if row["expired_worthless"] else
                        f"After the fact: holding to expiry would "
                        f"have come out {_money(delta)} better.")
            else:
                note = (f"After the fact: the strike finished in "
                        f"the money — closing early avoided {_money(delta)}.")
        else:
            if delta < 0:
                note = (f"After the fact: by expiry this contract "
                        f"was worth {_money(delta)} more than the exit "
                        f"price.")
            else:
                note = (f"After the fact: this exit beat the "
                        f"expiry outcome by {_money(delta)}.")
        notes[(state_key, tsym)] = note
    return notes
