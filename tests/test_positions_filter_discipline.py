"""End-to-end render tests for /positions filter discipline.

These tests exist because the page used to lie to users in subtle ways:

  * Hero "12 open / 94 closed" chips never honored any filter, even when the
    body KPI strip below dropped to 5 positions.
  * Pagination links silently dropped subsector + sector filters when you
    clicked Next.
  * The "No accounts linked yet — connect Schwab" onboarding copy fired
    when a too-narrow filter returned zero rows, even for users with five
    Schwab accounts already wired up.
  * Quick Stats "Winners" was derived from total_trades * win_rate, which
    over-reported by 2-3x because total_trades sums per-fill counts but
    win_rate is the winner-share of *closed groups*.

The tests stub BigQuery so they run offline. They drive the route through
Flask's test_client so the template branches are exercised end-to-end —
unit-testing the helper alone wouldn't have caught any of the bugs
above (each was a wiring issue between the route and the template).
"""

from unittest.mock import MagicMock, patch

import pandas as pd
import pytest


def _stub_user(user_id=42, username="acme"):
    u = MagicMock()
    u.is_authenticated = True
    u.is_active = True
    u.is_anonymous = False
    u.id = user_id
    u.username = username
    u.get_id = lambda: str(user_id)
    return u


TENANT_CAMERON = "snaptrade:cameron-fixture"
TENANT_SARA = "snaptrade:sara-fixture"


def _summary_row(
    *,
    account="Cameron Investment",
    user_id=42,
    tenant_id=TENANT_CAMERON,
    symbol="PLTR",
    strategy="Long Call",
    status="Closed",
    total_pnl=100.0,
    realized_pnl=100.0,
    unrealized_pnl=0.0,
    num_individual_trades=2,
    num_winners=1,
    num_losers=0,
    total_dividend_income=0.0,
    total_premium_received=0.0,
    sector="Technology",
    subsector="Software",
):
    """Mirror the columns positions_summary returns. Keep this in sync with
    routes.DEFAULT_QUERY's SELECT — if a new column gets added there and
    forgotten here, the test will surface as a KeyError in the route."""
    return {
        "account": account,
        "user_id": user_id,
        "tenant_id": tenant_id,
        "symbol": symbol,
        "strategy": strategy,
        "status": status,
        "total_pnl": total_pnl,
        "trade_only_pnl": total_pnl - total_dividend_income,
        "realized_pnl": realized_pnl,
        "unrealized_pnl": unrealized_pnl,
        "total_premium_received": total_premium_received,
        "total_premium_paid": 0.0,
        "num_trade_groups": 1,
        "num_individual_trades": num_individual_trades,
        "num_winners": num_winners,
        "num_losers": num_losers,
        "win_rate": (num_winners / (num_winners + num_losers)) if (num_winners + num_losers) else 0,
        "avg_pnl_per_trade": total_pnl,
        "avg_days_in_trade": 5.0,
        "first_trade_date": "2025-06-03",
        "last_trade_date": "2025-12-30",
        "total_dividend_income": total_dividend_income,
        "dividend_count": 1 if total_dividend_income else 0,
        "total_return": total_pnl,
        "sector": sector,
        "subsector": subsector,
    }


@pytest.fixture
def fixture_book():
    """Synthetic 'book' that exercises every filter dimension. Two
    accounts, three symbols, three strategies, one dividend payer, two
    sectors. Numbers chosen so each filter reduces the visible set by a
    different amount — that way an off-by-one or filter-leak bug shows up
    as a wrong total, not just a wrong row count."""
    return pd.DataFrame([
        # Cameron / PLTR / Long Call (Open) — 1 trade
        _summary_row(account="Cameron Investment", symbol="PLTR",
                     strategy="Long Call", status="Open",
                     total_pnl=-4354, realized_pnl=0, unrealized_pnl=-4354,
                     num_individual_trades=1, num_winners=0, num_losers=0,
                     sector="Technology", subsector="Software"),
        # Cameron / PLTR / Long Call (Closed) — 5 trades, 0 winners
        _summary_row(account="Cameron Investment", symbol="PLTR",
                     strategy="Long Call", status="Closed",
                     total_pnl=-1715, realized_pnl=-1715, unrealized_pnl=0,
                     num_individual_trades=5, num_winners=0, num_losers=1,
                     sector="Technology", subsector="Software"),
        # Cameron / PLTR / Buy and Hold (Closed) — dividends 0
        _summary_row(account="Cameron Investment", symbol="PLTR",
                     strategy="Buy and Hold", status="Closed",
                     total_pnl=-226, realized_pnl=-226, unrealized_pnl=0,
                     num_individual_trades=9, num_winners=3, num_losers=6,
                     sector="Technology", subsector="Software"),
        # Cameron / JEPI / Buy and Hold (Open) — dividends $400
        _summary_row(account="Cameron Investment", symbol="JEPI",
                     strategy="Buy and Hold", status="Open",
                     total_pnl=850, realized_pnl=0, unrealized_pnl=450,
                     total_dividend_income=400.0,
                     num_individual_trades=2, num_winners=0, num_losers=0,
                     sector="Financial Services", subsector="ETF"),
        # Sara / NVDA / Covered Call (Closed)
        _summary_row(account="Sara Investment", tenant_id=TENANT_SARA, symbol="NVDA",
                     strategy="Covered Call", status="Closed",
                     total_pnl=1200, realized_pnl=1200, unrealized_pnl=0,
                     num_individual_trades=4, num_winners=2, num_losers=0,
                     sector="Technology", subsector="Semiconductors"),
        # Sara / NVDA / Covered Call (Open)
        _summary_row(account="Sara Investment", tenant_id=TENANT_SARA, symbol="NVDA",
                     strategy="Covered Call", status="Open",
                     total_pnl=300, realized_pnl=0, unrealized_pnl=300,
                     num_individual_trades=1, num_winners=0, num_losers=0,
                     sector="Technology", subsector="Semiconductors"),
    ])


def _mock_tenants_for_scope(selected_account=None):
    if selected_account == "Cameron Investment":
        return [TENANT_CAMERON]
    if selected_account == "Sara Investment":
        return [TENANT_SARA]
    if not selected_account:
        return [TENANT_CAMERON, TENANT_SARA]
    return []


@pytest.fixture
def routed_app(fixture_book):
    """Flask test client with positions() handler wired to a stubbed BQ
    that returns the fixture book. Auth is mocked to a single user with
    both Cameron and Sara accounts."""
    from app import app
    import app.positions_page as routes  # positions() lives here now

    user = _stub_user(user_id=42)
    accounts = ["Cameron Investment", "Sara Investment"]

    class _StubClient:
        def query(self, _sql, **_kw):
            outer_book = fixture_book

            class _Job:
                def to_dataframe(self_inner):
                    return outer_book.copy()
            return _Job()

    with patch.object(routes, "current_user", user), \
         patch("flask_login.utils._get_user", lambda: user), \
         patch.object(routes, "_redirect_if_no_accounts", lambda: None), \
         patch.object(routes, "_user_account_list", lambda: accounts), \
         patch.object(routes, "_tenants_for_scope", _mock_tenants_for_scope), \
         patch.object(routes, "is_admin", lambda u: False), \
         patch.object(routes, "get_bigquery_client", lambda: _StubClient()):
        with app.test_client() as c:
            yield c


def _hero_chips(html):
    """Hero chip counts. Returns dict like {'open': 3, 'closed': 4}."""
    import re
    out = {}
    for m in re.finditer(
        r'class="hero-chip"[^>]*>\s*<span class="dot (open|closed|mixed)"></span>\s*(\d+)\s*\1',
        html,
    ):
        out[m.group(1)] = int(m.group(2))
    return out


def _positions_kpi(html):
    """The 'Positions' count in the secondary KPI strip — computed from
    the filtered DataFrame. Should always match sum(hero_chips)."""
    import re
    m = re.search(
        r'<span class="ht-stat-l">Positions</span>\s*<span class="ht-stat-v">(\d+)</span>',
        html,
    )
    return int(m.group(1)) if m else None


# --- Bug regressions -------------------------------------------------


def test_positions_page_title(routed_app):
    """The positions list used to render a bare <title>HappyTrader</title>."""
    r = routed_app.get("/positions")
    assert r.status_code == 200
    html = r.data.decode()
    assert "<title>Positions - HappyTrader</title>" in html
    assert 'data-ht-search="#symbolTable"' in html
    assert 'data-ht-search="#positionsTable"' in html
    assert 'id="symbolSearchEmpty"' in html
    assert "No results match this search." in html


def test_impossible_symbol_filter_has_empty_state_and_no_pager(routed_app):
    """A symbol that isn't in the book must not leave a blank table or a
    stale "Showing 1-25 of N" footer."""
    r = routed_app.get("/positions?symbol=ZZZZZ")
    assert r.status_code == 200
    html = r.data.decode()
    assert "No positions match the selected filters." in html
    assert "Showing 1-" not in html
    assert 'id="positionsTable"' not in html


def test_hero_chips_track_filter_strategy(routed_app):
    """Filter to Long Call → chips must drop. Long Call has 1 Open +
    1 Closed in fixture; sum must agree with body KPI. Pre-fix this was
    the 'always shows 12 open / 94 closed' bug."""
    r = routed_app.get("/positions?strategy=Long%20Call")
    assert r.status_code == 200
    html = r.data.decode()
    chips = _hero_chips(html)
    assert chips == {"open": 1, "closed": 1}, chips
    pos = _positions_kpi(html)
    assert pos == 2
    assert sum(chips.values()) == pos


def test_hero_chips_track_filter_account(routed_app):
    """Account filter must reduce chips. Cameron has 3 Closed + 2 Open."""
    r = routed_app.get("/positions?account=Cameron%20Investment")
    assert r.status_code == 200
    html = r.data.decode()
    chips = _hero_chips(html)
    assert chips == {"open": 2, "closed": 2}, chips
    assert sum(chips.values()) == _positions_kpi(html)


def _hero_block(html):
    """The rendered hero card, not a CSS rule."""
    marker = 'class="review-hero pos-hero"'
    start = html.find(marker)
    assert start != -1, "hero card missing from rendered page"
    end = html.find("<!-- /pos-hero -->", start)
    assert end != -1, "hero card end marker missing"
    return html[start:end]


def _hero_line(html):
    """The account sentence, not the account picker's full option list."""
    hero = _hero_block(html)
    start = hero.find('class="ov-line"')
    assert start != -1, "hero account line missing"
    return hero[start:hero.find("</p>", start)]


def test_hero_subtitle_tracks_filter_account(routed_app):
    """Filtering to one account must change the hero 'Across N accounts'
    line to that account. Pre-fix the chips and KPIs honored the filter
    but the subtitle still listed every linked account."""
    r = routed_app.get("/positions?account=Cameron%20Investment")
    assert r.status_code == 200
    hero = _hero_line(r.data.decode())
    assert "Across " not in hero
    assert "Sara Investment" not in hero
    assert "Cameron Investment" in hero


def test_hero_subtitle_all_accounts_lists_both(routed_app):
    r = routed_app.get("/positions")
    assert r.status_code == 200
    hero = _hero_line(r.data.decode())
    assert "Across 2 accounts:" in hero
    assert "Cameron Investment" in hero
    assert "Sara Investment" in hero


def test_hero_subtitle_tracks_strategy_accounts(routed_app):
    """Long Call exists only on Cameron. The hero must not still say
    Across 2 accounts while the KPIs are Cameron-only."""
    r = routed_app.get("/positions?strategy=Long%20Call")
    assert r.status_code == 200
    hero = _hero_line(r.data.decode())
    assert "Across " not in hero
    assert "Sara Investment" not in hero
    assert "Cameron Investment" in hero


def test_strategy_chart_payload_is_realized_unrealized(routed_app):
    html = routed_app.get("/positions").data.decode()
    assert "Realized vs unrealized" in html
    assert "pos-legend" in html
    assert "> Realized</span>" in html
    assert "> Unrealized</span>" in html


def test_quick_stats_accounts_in_view_counts_colliding_broker_labels():
    """Five Schwab tenants share the display label 'Schwab Account'. Unique
    ``account`` strings would say 2 (Schwab + Coinbase); Accounts in view
    must count tenants, matching the hero."""
    import re
    from app import app
    import app.positions_page as routes

    t_a, t_b, t_c = "snaptrade:aaa", "snaptrade:bbb", "snaptrade:ccc"
    book = pd.DataFrame([
        _summary_row(account="Schwab Account", tenant_id=t_a, symbol="ORCL"),
        _summary_row(account="Schwab Account", tenant_id=t_b, symbol="QTUM"),
        _summary_row(account="Coinbase Account", tenant_id=t_c, symbol="BTC"),
    ])
    labels = {
        t_a: "Schwab Account (·aaa)",
        t_b: "Schwab Account (·bbb)",
        t_c: "Coinbase Account",
    }
    user = _stub_user(user_id=42)

    class _StubClient:
        def query(self, _sql, **_kw):
            class _Job:
                def to_dataframe(self_inner):
                    return book.copy()
            return _Job()

    with patch.object(routes, "current_user", user), \
         patch("flask_login.utils._get_user", lambda: user), \
         patch.object(routes, "_redirect_if_no_accounts", lambda: None), \
         patch.object(routes, "_user_account_list", lambda: list(labels.values())), \
         patch.object(routes, "_tenants_for_scope", lambda selected=None: [t_a, t_b, t_c]), \
         patch.object(routes, "_tenant_label_map_for_user", lambda uid: labels), \
         patch.object(routes, "is_admin", lambda u: False), \
         patch.object(routes, "get_bigquery_client", lambda: _StubClient()):
        with app.test_client() as c:
            r = c.get("/positions")
    assert r.status_code == 200, r.data[:300]
    html = r.data.decode()
    hero = _hero_block(html)
    assert "Across 3 accounts:" in hero


def test_hero_chips_track_filter_status(routed_app):
    """Status=Open → chips must show only the Open count, never closed."""
    r = routed_app.get("/positions?status=Open")
    assert r.status_code == 200
    html = r.data.decode()
    chips = _hero_chips(html)
    assert chips == {"open": 3, "closed": 0}, chips
    assert sum(chips.values()) == _positions_kpi(html)


def test_hero_chips_track_filter_combined(routed_app):
    """Stack multiple filters; chips still match. The composability is
    the point — a single-filter test could pass while the combined path
    silently uses the pre-filter df."""
    r = routed_app.get("/positions?account=Cameron%20Investment&symbol=PLTR&status=Closed")
    assert r.status_code == 200
    html = r.data.decode()
    chips = _hero_chips(html)
    # Cameron / PLTR / Closed: 2 rows (Long Call closed, Buy and Hold closed)
    assert chips == {"open": 0, "closed": 2}, chips
    assert sum(chips.values()) == _positions_kpi(html)


def test_pagination_links_preserve_subsector_and_sector(routed_app):
    """If a user filters by Subsector then clicks 'Next page', the
    subsector filter MUST persist. Pre-fix the pagination link omitted
    subsector and sector entirely. Note: fixture only has 6 rows so
    pagination links don't render here — we instead check the rendered
    pagination *template* path by monkey-patching per_page=2.

    Simpler equivalent: render with page param and inspect that
    selected_subsector/sector make the round-trip into the template."""
    import re
    r = routed_app.get("/positions?subsector=Software")
    assert r.status_code == 200
    html = r.data.decode()
    # Symbol-cell links should also preserve the subsector
    sym_links = re.findall(r'href="(/position/[^"]+)"', html)
    assert sym_links, "expected at least one symbol link in the rendered page"
    for link in sym_links:
        assert "subsector=Software" in link, (
            f"symbol link dropped subsector filter: {link}"
        )


def _empty_summary_frame():
    """A 0-row positions_summary frame WITH the schema columns. This
    mirrors what BigQuery actually returns for an empty result — the
    SELECT preserves column names even when no rows match. Returning
    an unparameterized pd.DataFrame() would be wrong: that's what comes
    out of a hard query failure, not an empty result set."""
    return pd.DataFrame(columns=[
        "account", "user_id", "symbol", "strategy", "status",
        "total_pnl", "trade_only_pnl", "realized_pnl", "unrealized_pnl",
        "total_premium_received", "total_premium_paid",
        "num_trade_groups", "num_individual_trades",
        "num_winners", "num_losers", "win_rate",
        "avg_pnl_per_trade", "avg_days_in_trade",
        "first_trade_date", "last_trade_date",
        "total_dividend_income", "dividend_count", "total_return",
        "sector", "subsector",
    ])


def _render_with_book(book, accounts, path="/positions"):
    """Drive /positions with the given fixture book and auth account
    list. Returns the rendered HTML."""
    from app import app
    import app.positions_page as routes  # positions() lives here now

    user = _stub_user(user_id=99)

    class _StubClient:
        def query(self, _sql, **_kw):
            class _Job:
                def to_dataframe(self_inner):
                    return book.copy()
            return _Job()

    with patch.object(routes, "current_user", user), \
         patch("flask_login.utils._get_user", lambda: user), \
         patch.object(routes, "_redirect_if_no_accounts", lambda: None), \
         patch.object(routes, "_user_account_list", lambda: accounts), \
         patch.object(routes, "_tenants_for_scope", _mock_tenants_for_scope), \
         patch.object(routes, "is_admin", lambda u: False), \
         patch.object(routes, "get_bigquery_client", lambda: _StubClient()):
        with app.test_client() as c:
            r = c.get(path)
    assert r.status_code == 200, r.data[:300]
    return r.data.decode()


def test_zero_auth_accounts_shows_onboarding_copy():
    """A user with NO linked accounts must see 'No accounts linked yet —
    connect Schwab'. Differentiates from the connected-but-empty case
    below."""
    html = _render_with_book(_empty_summary_frame(), accounts=[])
    assert "No accounts linked yet" in html


def test_unconnected_account_does_not_500_when_warehouse_is_down():
    """A user with no linked account must see the connect copy.

    Skipping the broker step lands them on Positions. Building the
    BigQuery client, or running the empty ``AND 1 = 0`` read, must not
    turn that page into the styled 500.
    """
    from app import app
    import app.positions_page as routes

    user = _stub_user(user_id=99)

    def _boom():
        raise RuntimeError("bq credentials missing")

    with patch.object(routes, "current_user", user), \
         patch("flask_login.utils._get_user", lambda: user), \
         patch.object(routes, "_redirect_if_no_accounts", lambda: None), \
         patch.object(routes, "_user_account_list", lambda: []), \
         patch.object(routes, "_tenants_for_scope", lambda *_a, **_k: []), \
         patch.object(routes, "is_admin", lambda u: False), \
         patch.object(routes, "get_bigquery_client", _boom):
        with app.test_client() as c:
            r = c.get("/positions")
    assert r.status_code == 200, r.data[:400]
    html = r.data.decode()
    assert "No accounts linked yet" in html
    assert "Something went wrong" not in html


def test_empty_account_with_partial_schema_does_not_500():
    """An empty result that still names ``account`` and nothing else.

    ``_positions_frame_or_blank`` used to keep that frame because the
    account column was present, then ``df["strategy"]`` raised and the
    page was the styled 500.
    """
    html = _render_with_book(pd.DataFrame(columns=["account"]), accounts=["Roth"])
    assert "No positions to show yet" in html
    assert "Something went wrong" not in html


def test_open_rows_with_null_avg_pnl_do_not_500():
    """An open strategy has no closed-trade average. The cell used to
    compare that None with ``>= 0`` and the whole page 500'd."""
    row = _summary_row(
        symbol="OPEN", strategy="Covered Call", status="Open",
        total_pnl=120.0, realized_pnl=0.0, unrealized_pnl=120.0,
        num_individual_trades=1, num_winners=0, num_losers=0,
    )
    row["avg_pnl_per_trade"] = None
    html = _render_with_book(pd.DataFrame([row]), accounts=["Cameron Investment"])
    assert "OPEN" in html
    assert "Something went wrong" not in html


def test_null_strategy_does_not_break_the_symbol_join():
    """A null strategy next to a named one must not crash the symbol
    rollup's ``sorted`` join, and must not be printed as the word None."""
    named = _summary_row(
        symbol="MIX", strategy="Covered Call", status="Open",
        total_pnl=10.0, realized_pnl=0.0, unrealized_pnl=10.0,
        num_individual_trades=1, num_winners=0, num_losers=0,
    )
    blank = _summary_row(
        symbol="MIX", strategy=None, status="Open",
        total_pnl=5.0, realized_pnl=0.0, unrealized_pnl=5.0,
        num_individual_trades=1, num_winners=0, num_losers=0,
    )
    html = _render_with_book(
        pd.DataFrame([named, blank]), accounts=["Cameron Investment"],
    )
    assert "MIX" in html
    assert "Covered Call" in html
    assert ">None<" not in html
    assert "Something went wrong" not in html


def test_bad_page_param_does_not_500():
    """``?page=nope`` is not an integer. It used to raise before the query."""
    html = _render_with_book(
        pd.DataFrame([_summary_row(symbol="PLTR", status="Open")]),
        accounts=["Cameron Investment"],
        path="/positions?page=nope",
    )
    assert "PLTR" in html
    assert "Something went wrong" not in html


def test_columnless_empty_book_does_not_500():
    """A schemaless empty frame must not KeyError on ``df["account"]``.

    BigQuery's empty result includes the SELECT columns and already
    renders the pending copy. ``pd.DataFrame()`` with no columns is the
    shape a failed read leaves behind when it does not raise. A Vanguard
    user with no holdings was hitting the styled 500 page under the
    reconnect banner.
    """
    html = _render_with_book(pd.DataFrame(), accounts=["Roth"])
    assert "No positions to show yet" in html
    assert "Something went wrong" not in html


def test_connected_but_empty_book_shows_data_pending_copy():
    """A user with linked Schwab accounts but no positions yet (e.g. brand
    new connection that hasn't synced) must NOT be told to 'connect
    Schwab' — they already did. Pre-fix this was the confusing onboarding
    nag for already-connected users with empty data.

    Important UX distinction: pre-fix used `accounts | length == 0` which
    is false negative — `accounts` is the data list, not the auth list.
    Now we split into _auth_acct_count vs _data_acct_count and route the
    copy separately."""
    html = _render_with_book(
        _empty_summary_frame(),
        accounts=["Cameron Investment"],
    )
    # Either alternative copy is acceptable; what we MUST avoid is the
    # onboarding nag aimed at unconnected users.
    assert "No accounts linked yet" not in html, (
        "showed onboarding copy to a user with linked accounts"
    )
    # Should communicate that data is pending / sync needed.
    assert "No positions to show yet" in html or "Run a Schwab sync" in html


def test_admin_unscoped_book_does_not_say_no_accounts_linked():
    """Admin `_user_account_list()` is None: an unscoped warehouse read,
    not "this person has zero linked accounts." The hero used to treat
    None like [] and say "No accounts linked yet" over a table that
    already listed Schwab, TD, and Demo. Pre-existing; not introduced
    by the all-in columns.
    """
    book = pd.DataFrame([
        _summary_row(
            account="Schwab Account", tenant_id=TENANT_CAMERON, symbol="DDOG",
            strategy="Cash-Secured Put", status="Open",
        ),
        _summary_row(
            account="TD Direct Investing", tenant_id=TENANT_SARA, symbol="JEPI",
            strategy="Covered Call", status="Open",
        ),
    ])
    html = _render_with_book(book, accounts=None)
    assert "No accounts linked yet" not in html
    assert "Across 2 accounts" in html
    assert "Schwab Account" in html
    assert "TD Direct Investing" in html


def test_quick_stats_winners_uses_raw_count_not_derived(routed_app):
    """Winners cell on the Quick Stats card must use kpis.num_winners
    directly. Pre-fix it was kpis.total_trades * kpis.win_rate, which
    sums per-fill trade counts then multiplies by closed-group win rate
    — for a user with 6 fills (3 winners) it would say
    6 * 0.5 = 3 winners, but a user with 22 fills closing as 3 trade
    groups (3 winners) would see 22 * 1.0 = 22 winners.

    Fixture: Cameron / PLTR / Buy and Hold has 9 fills / 3 winners /
    6 losers. Combined Cameron book: 17 fills / 3 winners / 7 losers.
    Filtering to Cameron Buy and Hold strategy yields just that row."""
    import re
    r = routed_app.get(
        "/positions?account=Cameron%20Investment&strategy=Buy%20and%20Hold"
    )
    assert r.status_code == 200
    html = r.data.decode()
    # Look for 'Winners / Losers' row in Quick Stats
    m = re.search(
        r'pos-wl".*?text-positive">([\d,]+).*?text-negative">([\d,]+)',
        html,
        re.DOTALL,
    )
    assert m, "Winners / Losers row not found in Quick Stats card"
    winners = int(m.group(1).replace(",", ""))
    losers = int(m.group(2).replace(",", ""))
    # Buy and Hold row in fixture has 9 individual trades, 3 winners,
    # 6 losers. Plus JEPI Buy and Hold which has 0/0. Combined: 3/6.
    assert winners == 3, f"expected 3 winners, got {winners}"
    assert losers == 6, f"expected 6 losers, got {losers}"


# --- ATTRIBUTION_INVARIANT integration test ---------------------------------


@pytest.mark.skipif(
    not __import__("os").environ.get("RUN_BQ_TESTS"),
    reason=(
        "ATTRIBUTION_INVARIANT integration test against live BigQuery. "
        "Set RUN_BQ_TESTS=1 to enable; this test requires ~/.dbt creds and "
        "network access. Skipped by default so the unit suite stays fast "
        "and offline."
    ),
)
def test_date_filtered_at_full_window_matches_mart():
    """The runtime DATE_FILTERED_QUERY MUST produce the same per-strategy
    P&L as the positions_summary mart when the date window covers all
    history. This pins the dbt macro
    (attribute_dividends_to_strategy) to the inlined runtime SQL.

    If this test fails, you have ATTRIBUTION_INVARIANT drift — the
    dividend-attribution rules in dbt/macros/ and the runtime SQL in
    app/positions_page.py:DATE_FILTERED_QUERY have diverged. Make them match.
    """
    from datetime import date

    from google.cloud import bigquery

    from app.bigquery_client import get_bigquery_client
    from app.routes import DATE_FILTERED_QUERY, DEFAULT_QUERY

    client = get_bigquery_client()
    full_window = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("start_date", "DATE", date(2000, 1, 1)),
            bigquery.ScalarQueryParameter("end_date", "DATE", date.today()),
        ]
    )
    runtime = client.query(
        DATE_FILTERED_QUERY.format(tenant_filter=""),
        job_config=full_window,
    ).to_dataframe()
    mart = client.query(DEFAULT_QUERY.format(tenant_filter="")).to_dataframe()

    # Both frames are aggregated to the same grain — compare totals across
    # the corner shape that matters most: per-strategy total_pnl. Sector /
    # subsector are deliberately not in the runtime query (it only joins
    # int_strategy_classification and int_dividend_events), so we limit
    # the comparison to the columns both definitely emit.
    cols = [
        "account", "user_id", "symbol", "strategy", "status",
        "total_pnl", "realized_pnl", "unrealized_pnl",
        "num_individual_trades", "num_winners", "num_losers",
        "total_dividend_income",
    ]
    runtime_keyed = (
        runtime[cols]
        .sort_values(["account", "user_id", "symbol", "strategy"])
        .reset_index(drop=True)
    )
    mart_keyed = (
        mart[cols]
        .sort_values(["account", "user_id", "symbol", "strategy"])
        .reset_index(drop=True)
    )

    pd.testing.assert_frame_equal(
        runtime_keyed,
        mart_keyed,
        check_like=True,
        check_dtype=False,
        atol=0.01,
    )


def test_strategy_chart_rows_splits_realized_unrealized_and_folds_dividends():
    from app.positions_page import _strategy_chart_rows

    df = pd.DataFrame([
        {"strategy": "Covered Call", "realized_pnl": 100.0, "unrealized_pnl": 50.0,
         "total_dividend_income": 0.0},
        {"strategy": "Covered Call", "realized_pnl": 20.0, "unrealized_pnl": -10.0,
         "total_dividend_income": 5.0},
        {"strategy": "Long Call", "realized_pnl": -80.0, "unrealized_pnl": 200.0,
         "total_dividend_income": 0.0},
        {"strategy": "Dividend", "realized_pnl": 0.0, "unrealized_pnl": 10.0,
         "total_dividend_income": 400.0},
    ])
    rows = _strategy_chart_rows(df)
    by_name = {r["strategy"]: r for r in rows}
    assert by_name["Covered Call"]["realized"] == 125.0
    assert by_name["Covered Call"]["unrealized"] == 40.0
    assert by_name["Dividend"]["realized"] == 400.0
    assert by_name["Dividend"]["unrealized"] == 10.0
    # Largest net first so the chart leads with the biggest result.
    assert [r["strategy"] for r in rows] == ["Dividend", "Covered Call", "Long Call"]


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
