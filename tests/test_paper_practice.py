"""Alpaca Paper practice ticket.

The read-only Connection Portal must stay read-only. The practice
session is a separate login: Alpaca Paper, connectionType=trade, one
BUY_TO_OPEN contract. No order is sent without the confirm ticket.
"""
from __future__ import annotations

import os

os.environ.setdefault("HAPPYTRADER_SKIP_DB_INIT", "1")

from datetime import date

from app.paper_practice import (
    SENT_KEY,
    TICKET_KEY,
    contract_cost,
    expiry_choices,
    limit_from_quote,
    occ_symbol,
    option_root,
    practice_receipt,
    practice_sentence,
    strike_choices,
    trade_views,
)
from app.snaptrade import (
    option_quote_request_path,
    practice_portal_login_kwargs,
    read_only_portal_login_kwargs,
    single_leg_buy_to_open,
)


_SNAP = {"snaptrade_user_id": "user-1", "snaptrade_secret": "secret-1"}


def test_read_only_portal_does_not_request_trading():
    kwargs = read_only_portal_login_kwargs(_SNAP, "https://app.example/callback")
    assert kwargs["user_id"] == "user-1"
    assert kwargs["custom_redirect"] == "https://app.example/callback"
    assert "broker" not in kwargs
    assert "connection_type" not in kwargs
    assert "immediate_redirect" not in kwargs

    reconnect = read_only_portal_login_kwargs(
        _SNAP, "https://app.example/callback", reconnect="auth-1",
    )
    assert reconnect["reconnect"] == "auth-1"
    assert "connection_type" not in reconnect
    assert "broker" not in reconnect


def test_practice_portal_is_alpaca_paper_trade_only():
    kwargs = practice_portal_login_kwargs(_SNAP, "https://app.example/callback")
    assert kwargs["broker"] == "ALPACA-PAPER"
    assert kwargs["connection_type"] == "trade"
    assert kwargs["immediate_redirect"] is True
    assert kwargs["custom_redirect"] == "https://app.example/callback"
    assert "reconnect" not in kwargs


def test_option_quote_logs_snaptrade_status_and_code(monkeypatch, caplog):
    import io
    import json
    import logging
    import urllib.error
    import urllib.request

    from app import snaptrade as snap

    monkeypatch.setattr(snap, "get_snaptrade_user", lambda user_id: {
        "snaptrade_user_id": "su", "snaptrade_secret": "ss",
    })
    monkeypatch.setattr(snap, "_snaptrade_config", lambda: ("cid", "ckey", "redir"))
    body = json.dumps({"code": 1087, "detail": "too many requests"}).encode()
    err = urllib.error.HTTPError(
        "https://api.snaptrade.com/accounts/acct/quotes/options",
        429, "Too Many Requests", hdrs=None, fp=io.BytesIO(body),
    )

    def _urlopen(req, timeout=20):
        raise err

    monkeypatch.setattr(urllib.request, "urlopen", _urlopen)
    with caplog.at_level(logging.WARNING, logger="app.snaptrade"):
        try:
            snap.quote_option_premium(1, "acct-1", "SPY   261002C00763000")
        except RuntimeError as exc:
            assert "429" in str(exc)
        else:
            raise AssertionError("quote should raise")
    assert "status=429" in caplog.text
    assert "code=1087" in caplog.text
    assert "acct-1" in caplog.text


def test_option_quote_encodes_occ_spaces_as_plus():
    # SnapTrade rejects a signature that encodes those spaces as %20.
    path = option_quote_request_path(
        "user-1", "secret-1", "acct-1",
        "SPY   260930C00769000", "client-1", 1700000000,
    )
    assert path.startswith("/accounts/acct-1/quotes/options?")
    assert "symbol=SPY+++260930C00769000" in path
    assert "%20" not in path


def test_occ_symbol_is_21_characters():
    symbol = occ_symbol("AAPL", date(2026, 10, 16), "call", 230)
    assert symbol == "AAPL  261016C00230000"
    assert len(symbol) == 21
    put = occ_symbol("SPY", date(2026, 10, 2), "put", 565)
    assert put == "SPY   261002P00565000"
    assert len(put) == 21
    spx = occ_symbol(option_root("SPX"), date(2026, 9, 30), "call", 7600)
    assert spx == "SPXW  260930C07600000"
    assert len(spx) == 21


def test_expiries_match_what_each_symbol_lists():
    # Tuesday, Sep 29, 2026, session still open. SPY, QQQ, and SPX
    # all expire that day.
    spy = expiry_choices(date(2026, 9, 29), "SPY", session_open=True)
    assert spy["soon"]["date"] == date(2026, 9, 29)
    assert spy["soon"]["label"] == "Daily"
    assert spy["weekly"]["date"] == date(2026, 10, 2)
    spx = expiry_choices(date(2026, 9, 29), "SPX", session_open=True)
    assert spx["soon"]["label"] == "Daily"
    assert spx["soon"]["date"] == date(2026, 9, 29)

    # Friday after the close. The next daily is Monday.
    after = expiry_choices(date(2026, 10, 2), "SPX", session_open=False)
    assert after["soon"]["date"] == date(2026, 10, 5)
    assert after["soon"]["label"] == "Daily"
    assert after["weekly"]["date"] == date(2026, 10, 9)

    strikes = strike_choices(228.4, 5)
    assert strikes == {"below": 225, "at": 230, "above": 235}


def test_sentence_is_the_trade_they_picked():
    text = practice_sentence("SPY", "call", 760, "at", date(2026, 10, 2))
    assert text.startswith("Buy 1 SPY call, strike $760, about the latest close.")
    assert "at $760" not in text
    assert "One contract is 100 shares." in text
    assert "right to buy the shares" in text
    assert "recommendation" not in text.lower()
    spx = practice_sentence("SPX", "put", 7600, "at", date(2026, 9, 30))
    assert "pays cash" in spx
    assert "$100 per point" in spx
    assert "100 shares" in spx
    assert "not 100 shares" in spx
    from app.paper_practice import spx_level_from_spy
    assert spx_level_from_spy(759.89) == 7598.9


def test_dates_name_the_year_when_it_is_not_this_year(monkeypatch):
    from app import paper_practice as practice
    monkeypatch.setattr(practice, "market_today", lambda now=None: date(2026, 10, 21))
    assert practice._close_label(date(2026, 9, 29)) == "the Sep 29 close"
    assert practice._close_label(date(2025, 12, 31)) == "the Dec 31, 2025 close"
    same_year = practice.practice_sentence("SPY", "call", 500, "at", date(2026, 10, 2))
    assert "Expires: Fri Oct 2." in same_year
    assert "2026" not in same_year
    later = practice.practice_sentence("SPY", "call", 500, "at", date(2027, 1, 8))
    assert "Expires: Fri Jan 8, 2027." in later
    text = practice.beginner_trade_sentence({
        "direction": "Bought",
        "contracts_bought_to_open": 1,
        "premium_paid": -18,
        "option_strike": 770,
        "option_type": "C",
        "underlying_symbol": "SPY",
        "option_expiry": date(2025, 9, 30),
        "status": "Closed",
        "finish_price": 766.44,
        "net_cash_flow": -18,
    })
    assert "Expires: Tue Sep 30, 2025." in text
    monkeypatch.setattr(practice, "market_today", lambda now=None: date(2026, 12, 28))
    choices = practice.expiry_choices(date(2026, 12, 28), "SPY", session_open=True)
    assert choices["soon"]["pill"] == "Daily · Mon Dec 28"
    assert "2026" not in choices["soon"]["pill"]
    assert choices["weekly"]["pill"] == "Weekly · Fri Jan 1, 2027"


def test_quote_triplet_puts_the_mid_between_bid_and_ask():
    from app.paper_practice import quote_triplet
    assert quote_triplet(0.05, 0.06) == {"bid": "0.05", "mid": "0.055", "ask": "0.06"}
    thin = quote_triplet(0, 0.01)
    assert thin["bid"] is None
    assert thin["mid"] is None
    assert thin["ask"] == "0.01"


def test_beginner_readout_says_where_the_stock_had_to_go(monkeypatch):
    from datetime import date
    from app import paper_practice as practice
    from app.paper_practice import beginner_trade_sentence
    monkeypatch.setattr(practice, "market_today", lambda now=None: date(2026, 9, 30))
    text = beginner_trade_sentence({
        "direction": "Bought",
        "contracts_bought_to_open": 1,
        "premium_paid": -18,
        "option_strike": 770,
        "option_type": "C",
        "underlying_symbol": "SPY",
        "option_expiry": date(2026, 9, 30),
        "status": "Closed",
        "finish_price": 766.44,
        "net_cash_flow": -18,
    })
    assert "strike $770" in text
    assert "paid $18" in text
    assert "at $770" not in text
    assert "You made money if SPY finished above $770.18" in text
    assert "SPY finished at $766.44" in text
    assert "Therefore the call expired, and the $18 is gone" in text
    assert "Expires: Wed Sep 30" in text

    early = beginner_trade_sentence({
        "direction": "Bought",
        "contracts_bought_to_open": 1,
        "premium_paid": -18,
        "option_strike": 770,
        "option_type": "C",
        "underlying_symbol": "SPY",
        "option_expiry": date(2026, 9, 30),
        "status": "Closed",
        "close_type": "Closed",
        "finish_price": 766.44,
        "net_cash_flow": -8,
    })
    assert "Therefore this trade lost $8" in early
    assert "expired" not in early

    from app.paper_practice import beginner_spread_sentence, group_readout_trades
    long_leg = {
        "tenant_id": "snaptrade:paper",
        "direction": "Bought",
        "contracts_bought_to_open": 1,
        "contracts_sold_to_open": 0,
        "premium_paid": -250,
        "premium_received": 0,
        "option_strike": 770,
        "option_type": "C",
        "underlying_symbol": "SPY",
        "option_expiry": date(2026, 10, 16),
        "open_date": date(2026, 10, 7),
        "status": "Closed",
        "close_type": "Closed",
        "finish_price": 772,
        "net_cash_flow": -40,
    }
    short_leg = {
        "tenant_id": "snaptrade:paper",
        "direction": "Sold",
        "contracts_bought_to_open": 0,
        "contracts_sold_to_open": 1,
        "premium_paid": 0,
        "premium_received": 150,
        "option_strike": 775,
        "option_type": "C",
        "underlying_symbol": "SPY",
        "option_expiry": date(2026, 10, 16),
        "open_date": date(2026, 10, 7),
        "status": "Closed",
        "close_type": "Closed",
        "finish_price": 772,
        "net_cash_flow": 90,
    }
    spread = beginner_spread_sentence(long_leg, short_leg)
    assert "1 SPY call spread, strikes $770 and $775" in spread
    assert "Expires: Fri Oct 16" in spread
    assert "You paid $100" in spread
    assert "You made money if SPY finished above $771" in spread
    assert "Therefore this trade made $50" in spread
    assert "expired" not in spread
    grouped = group_readout_trades([long_leg, short_leg])
    assert len(grouped) == 1
    assert grouped[0]["kind"] == "spread"


def test_chain_strikes_sit_around_the_price():
    from app.paper_practice import chain_strikes
    assert chain_strikes(768.4, 1, width=2) == [766, 767, 768, 769, 770]
    assert chain_strikes(7688, 5, width=1) == [7685, 7690, 7695]


def test_brokerage_view_is_a_chain_header_not_a_lesson():
    occ = occ_symbol("SPY", date(2026, 9, 30), "call", 770)
    views = trade_views(
        "SPY", "call", 770, "above", date(2026, 9, 30),
        "$0.60", "$60.00", occ, False,
    )
    assert "right to buy the shares" in views["beginner"]["headline"]
    assert views["brokerage"]["headline"] == "SPY  30 SEP 26"
    assert "right to buy" not in views["brokerage"]["headline"]
    brokerage = {row["label"]: row["value"] for row in views["brokerage"]["rows"]}
    assert brokerage["Order"] == "Buy to open 1 Call"
    assert brokerage["Bid"] == "—"
    assert brokerage["Mid"] == "—"
    assert brokerage["Ask"] == "—"
    assert brokerage["Limit"] == "$0.60"
    assert "Mid is halfway" in views["brokerage"]["note"]


def test_closed_market_review_uses_the_last_price():
    from app.paper_practice import quote_from_chain_row, review_limit

    quote = quote_from_chain_row(0, 0, last=1.154, previous=0.90)
    limit, note, err = review_limit(None, quote, "SPY", session_open=False)
    assert err is None
    assert limit == "1.15"
    assert note == "last price at close"
    # A missing last trade uses the previous close.
    previous = quote_from_chain_row(0, 0, last=None, previous=2.4)
    limit, note, err = review_limit(None, previous, "SPY", session_open=False)
    assert limit == "2.40" and note == "last price at close" and err is None
    # Nothing to price is a closed-market message, not a retry prompt.
    empty = quote_from_chain_row(0, 0, last=float("nan"), previous=None)
    limit, note, err = review_limit(None, empty, "SPY", session_open=False)
    assert limit is None and note is None
    assert "last price" in err
    assert "Pick it again in a moment" not in err


def test_closed_market_prices_weekly_and_multi_week_from_the_last_trade(monkeypatch):
    """After the close, bid and ask are 0 and yfinance has no previousClose.

    That shape still prices the daily, the weekly, and the multi-week ticket.
    """
    from types import SimpleNamespace

    from app import app
    from app import paper_practice as practice

    monkeypatch.setattr(practice, "regular_session_open", lambda now=None: False)
    monkeypatch.setattr(practice, "_chain_from_cache", lambda *_a, **_k: None)
    monkeypatch.setattr(practice, "current_user", SimpleNamespace(id=1))
    monkeypatch.setattr(practice, "quote_option_premium", lambda *_a, **_k: None)

    def fake_chain(_symbol, _expiry, strikes):
        return [
            {
                "strike": strike,
                "call": practice.quote_from_chain_row(0, 0, last=6.57),
                "put": practice.quote_from_chain_row(0, 0, last=4.2),
            }
            for strike in strikes
        ]

    monkeypatch.setattr(practice, "load_option_chain", fake_chain)
    account = {"snaptrade_account_id": "learner-acct"}
    with app.test_request_context("/practice"):
        for tenor in ("soon", "weekly", "multi"):
            ticket, err = practice._build_ticket(
                {"symbol": "SPY", "side": "call", "tenor": tenor, "distance": "at"},
                {"SPY": 760.0},
                account,
                today=date(2026, 10, 2),
            )
            assert err is None, (tenor, err)
            assert ticket["tenor"] == tenor
            assert ticket["limit_price"] == "6.57"
            assert ticket["price_note"] == "This limit is the last price at close."


def test_open_session_review_falls_back_to_the_live_chain():
    """A missing per-contract quote uses the chain bid/ask and says so.

    The live SnapTrade quote still wins the label: when it is present the
    ticket does not call the limit a fallback.
    """
    from app.paper_practice import quote_from_chain_row, review_limit, trade_views

    quote = quote_from_chain_row(6.22, 6.23, last=6.20, previous=6.00)
    limit, note, err = review_limit(None, quote, "SPY", session_open=True)
    assert err is None
    assert limit == "6.23"
    assert note == "live bid/ask"
    views = trade_views(
        "SPY", "call", 763, "above", date(2026, 10, 2),
        "$6.23", "$623.00", "SPY   261002C00763000", False,
        price_note=note,
    )
    assert views["beginner"]["rows"][0]["label"] == "Live bid/ask"
    # Bid and ask both missing still asks the learner to pick again.
    empty = quote_from_chain_row(0, 0, last=1.15, previous=1.00)
    limit, note, err = review_limit(None, empty, "SPY", session_open=True)
    assert limit is None and note is None
    assert "Pick it again in a moment" in err
    # A live quote keeps the chain mid and does not wear the fallback label.
    priced = quote_from_chain_row(1.10, 1.20, last=1.15, previous=1.00)
    limit, note, err = review_limit(1.16, priced, "SPY", session_open=True)
    assert err is None and note is None
    assert limit == "1.15"


def test_open_session_ticket_uses_the_chain_when_the_quote_fails(monkeypatch):
    from types import SimpleNamespace

    from app import app
    from app import paper_practice as practice

    monkeypatch.setattr(practice, "regular_session_open", lambda now=None: True)
    monkeypatch.setattr(practice, "_chain_from_cache", lambda *_a, **_k: None)
    monkeypatch.setattr(practice, "current_user", SimpleNamespace(id=1))

    def _fail(*_a, **_k):
        raise RuntimeError("option quote 429: {\"code\": 1087}")

    monkeypatch.setattr(practice, "quote_option_premium", _fail)

    def fake_chain(_symbol, _expiry, strikes):
        return [
            {
                "strike": strike,
                "call": practice.quote_from_chain_row(6.22, 6.23),
                "put": practice.quote_from_chain_row(4.10, 4.12),
            }
            for strike in strikes
        ]

    monkeypatch.setattr(practice, "load_option_chain", fake_chain)
    account = {"snaptrade_account_id": "learner-acct"}
    with app.test_request_context("/practice"):
        for tenor in ("soon", "weekly", "multi"):
            ticket, err = practice._build_ticket(
                {"symbol": "SPY", "side": "call", "tenor": tenor, "distance": "at"},
                {"SPY": 763.0},
                account,
                today=date(2026, 10, 2),
            )
            assert err is None, (tenor, err)
            assert ticket["limit_price"] == "6.23"
            assert ticket["price_note"] == "Based on the live bid/ask."
            assert ticket["views"]["beginner"]["rows"][0]["label"] == "Live bid/ask"


def test_limit_matches_the_quoted_premium_in_cents():
    assert limit_from_quote(1.154) == "1.15"
    assert limit_from_quote(1.155) == "1.16"
    assert limit_from_quote(None) is None
    assert limit_from_quote(0) is None
    assert contract_cost("1.16") == __import__("decimal").Decimal("116.00")


def test_single_leg_order_is_buy_to_open_one_contract():
    order = single_leg_buy_to_open("AAPL  261016C00230000", "1.16")
    assert order["order_type"] == "LIMIT"
    assert order["limit_price"] == "1.16"
    assert order["price_effect"] == "DEBIT"
    assert order["legs"] == [{
        "instrument": {
            "symbol": "AAPL  261016C00230000",
            "instrument_type": "OPTION",
        },
        "action": "BUY_TO_OPEN",
        "units": 1,
    }]


def test_pick_page_uses_lesson_words(monkeypatch):
    from app import app
    from app.models import User
    from app import paper_practice as practice

    class _SessionUser:
        is_active = True
        is_anonymous = False
        id = 7
        username = "ada"

        @property
        def is_authenticated(self):
            return True

        def get_id(self):
            return "7"

    user = _SessionUser()
    monkeypatch.setattr(
        User, "get_by_id", staticmethod(lambda user_id: user if str(user_id) == "7" else None),
    )
    monkeypatch.setattr(practice, "latest_spots", lambda: {
        "SPY": 759.89, "QQQ": 706.90, "SPX": 7598.9,
    })
    monkeypatch.setattr(practice, "snaptrade_enabled", lambda: True)
    monkeypatch.setattr(practice, "alpaca_paper_trade_account", lambda user_id: {
        "snaptrade_account_id": "learner-acct",
        "tenant_id": "snaptrade:learner",
        "account_name": "Practice",
        "row": {},
    })
    monkeypatch.setattr(practice, "market_today", lambda now=None: date(2026, 9, 29))
    monkeypatch.setattr(practice, "_session_open", lambda now=None: True)
    monkeypatch.setattr("app.plan.user_has_real_brokerage", lambda user_id: False)

    client = app.test_client()
    with client.session_transaction() as sess:
        sess["_user_id"] = "7"
        sess["_fresh"] = True
    html = client.get("/practice").get_data(as_text=True)
    assert "Practice a trade" in html
    assert "Paper money" in html
    assert "not a recommendation" in html
    assert "Call · right to buy" in html
    assert "Beginner" in html and "Intermediate" in html and "Brokerage" in html
    assert "Put · right to sell" in html
    assert "One contract is 100 shares" in html
    assert "Review this paper trade" in html
    filled = client.get(
        "/practice?symbol=SPY&side=put&tenor=weekly&distance=above"
    ).get_data(as_text=True)
    assert "Filled in from the lesson" in filled
    assert 'name="side" value="put" checked' in filled
    assert 'name="tenor" value="weekly" checked' in filled
    assert 'name="distance" value="above" checked' in filled
    assert 'name="tenor" value="soon" checked' not in filled
    assert "BUY_TO_OPEN" not in html
    assert "ALPACA-PAPER" not in html
    assert "SPY" in html and "QQQ" in html and "SPX" in html
    assert "AAPL" not in html
    assert 'data-soon="Daily · Tue Sep 29"' in html
    assert ">Daily · Tue Sep 29<" in html
    assert 'data-contract="SPX pays cash. One contract is $100 per point, not 100 shares."' in html
    assert 'href="/positions?tenant=snaptrade:learner"' in html
    assert 'href="/snaptrade/connect"' in html
    assert "Your 30-day trial starts when you connect a real brokerage." in html
    assert 'class="col-12"' in html
    assert "col-lg-8" not in html
    assert ".pp-card { padding: 1.75rem 2rem 2rem; }" in html
    assert "Weekly" in html
    assert "Multi-week" in html
    assert "In 3 months" not in html
    assert "Below" in html


def test_placed_trade_is_the_thing_to_look_at_until_the_value_arrives(monkeypatch):
    from app import app
    from app.models import User
    from app import paper_practice as practice
    from flask import render_template, session

    class _SessionUser:
        is_active = True
        is_anonymous = False
        id = 7
        username = "ada"

        @property
        def is_authenticated(self):
            return True

        def get_id(self):
            return "7"

    user = _SessionUser()
    monkeypatch.setattr(
        User, "get_by_id", staticmethod(lambda user_id: user if str(user_id) == "7" else None),
    )
    monkeypatch.setattr(practice, "latest_spots", lambda: {})
    monkeypatch.setattr(practice, "market_today", lambda now=None: date(2026, 9, 30))
    receipt = practice_receipt({
        "sentence": "You are buying a call on SPY.",
        "symbol": "SPY",
        "side": "call",
        "strike": 770,
        "expiry": "2026-09-30",
        "expiry_label": "Daily",
        "limit_label": "$0.60",
        "cost_label": "$60.00",
        "cash_settled": False,
    })
    assert receipt["expiry_label"] == "Daily · Wed Sep 30"
    assert receipt["strike_label"] == "$770"

    client = app.test_client()
    with client.session_transaction() as sess:
        sess["_user_id"] = "7"
        sess["_fresh"] = True
        sess[SENT_KEY] = receipt
    html = client.get("/practice?placed=1").get_data(as_text=True)
    assert "Here's your trade" in html
    assert "You are buying a call on SPY." in html
    assert "$60.00" in html
    assert "was sent to the paper account" in html
    assert "No data found" not in html

    with app.test_request_context("/position/SPY"):
        session[SENT_KEY] = receipt
        empty = render_template(
            "position_detail.html",
            symbol="SPY",
            tabs=None,
            invariant_warning=None,
            viewer_is_admin=False,
            opening_balances=None,
            accounts=[],
            account_toggles=None,
            account_groups=None,
            symbol_company=None,
            symbol_subsector=None,
            symbol_next_earnings=None,
            symbol_sector=None,
            kpis=None,
            error=None,
            title="SPY",
        )
    assert "Here's your trade" in empty
    assert "You are buying a call on SPY." in empty
    assert "No data found" not in empty


def test_intro_is_for_learning_and_links_to_options_101(monkeypatch):
    from app import app
    from app.models import User
    from app import paper_practice as practice

    class _SessionUser:
        is_active = True
        is_anonymous = False
        id = 7
        username = "ada"

        @property
        def is_authenticated(self):
            return True

        def get_id(self):
            return "7"

    user = _SessionUser()
    monkeypatch.setattr(
        User, "get_by_id", staticmethod(lambda user_id: user if str(user_id) == "7" else None),
    )
    monkeypatch.setattr(practice, "snaptrade_enabled", lambda: True)
    monkeypatch.setattr(practice, "alpaca_paper_trade_account", lambda user_id: None)

    client = app.test_client()
    with client.session_transaction() as sess:
        sess["_user_id"] = "7"
        sess["_fresh"] = True
    html = client.get("/practice").get_data(as_text=True)
    assert "here to learn" in html
    assert "buying power" in html
    assert "$100,000" not in html
    assert 'href="/learn"' in html
    assert "Learn Options 101" in html
    assert "Alpaca" not in html
    assert "limit premium" not in html
    assert "and the premium" not in html
    assert "what it costs" in html


def test_unquoted_ticket_does_not_send_an_order(monkeypatch):
    from flask import session
    from flask_login import login_user

    from app import app
    from app.paper_practice import SENT_KEY, TICKET_KEY, paper_practice_place

    sent = []
    monkeypatch.setattr(
        "app.paper_practice.place_single_leg_option_order",
        lambda *a, **k: sent.append(1),
    )
    monkeypatch.setattr(
        "app.paper_practice.alpaca_paper_trade_account",
        lambda user_id: None,
    )

    class _Viewer:
        is_authenticated = True
        is_active = True
        is_anonymous = False
        id = 7

        def get_id(self):
            return "7"

    with app.test_request_context(
        "/practice/place", method="POST", data={"nonce": "look-1"},
    ):
        login_user(_Viewer())
        session[TICKET_KEY] = {
            "nonce": "look-1",
            "look": True,
            "sentence": "Buy 1 SPY call at $764, about today's price.",
            "side": "call",
            "symbol": "SPY",
        }
        resp = paper_practice_place.__wrapped__()
        saved = session.get(SENT_KEY)

    assert resp.status_code == 302
    assert sent == []
    assert saved is None


def test_place_without_confirm_does_not_send(monkeypatch):
    from flask import session
    from flask_login import login_user

    from app import app
    from app.paper_practice import paper_practice_place

    sent = []
    monkeypatch.setattr(
        "app.paper_practice.place_single_leg_option_order",
        lambda *a, **k: sent.append(1),
    )

    class _Viewer:
        is_authenticated = True
        is_active = True
        is_anonymous = False
        id = 7

        def get_id(self):
            return "7"

    with app.test_request_context("/practice/place", method="POST", data={"nonce": "nope"}):
        login_user(_Viewer())
        resp = paper_practice_place.__wrapped__()
        assert TICKET_KEY not in session

    assert resp.status_code == 302
    assert sent == []


def test_trade_account_ignores_read_only_and_the_demo_mirror(monkeypatch):
    from app import snaptrade as snap

    class _Resp:
        def __init__(self, body):
            self.body = body

    class _Connections:
        def list_brokerage_authorizations(self, **kwargs):
            return _Resp([
                {
                    "id": "read-auth",
                    "type": "read",
                    "brokerage": {"slug": "ALPACA-PAPER", "name": "Alpaca Paper"},
                },
                {
                    "id": "trade-auth",
                    "type": "trade",
                    "disabled": False,
                    "brokerage": {"slug": "ALPACA-PAPER", "name": "Alpaca Paper"},
                },
            ])

        def list_brokerage_authorization_accounts(self, **kwargs):
            assert kwargs["authorization_id"] == "trade-auth"
            return _Resp([
                {"id": "demo-acct"},
                {"id": "learner-acct"},
            ])

    class _Client:
        connections = _Connections()

    monkeypatch.setattr(
        snap, "get_snaptrade_user",
        lambda uid: {"snaptrade_user_id": "u", "snaptrade_secret": "s"},
    )
    monkeypatch.setattr(snap, "_get_snaptrade_client", lambda: _Client())
    monkeypatch.setattr(
        snap, "get_snaptrade_accounts",
        lambda uid: [
            {
                "snaptrade_account_id": "demo-acct",
                "tenant_id": "demo:demo-account",
                "account_name": "Demo Account",
            },
            {
                "snaptrade_account_id": "learner-acct",
                "tenant_id": "snaptrade:learner",
                "account_name": "Alpaca Paper",
                "display_nickname": "Practice",
            },
        ],
    )

    found = snap.alpaca_paper_trade_account(7)
    assert found["snaptrade_account_id"] == "learner-acct"
    assert found["tenant_id"] == "snaptrade:learner"
    assert found["account_name"] == "Practice"


def test_confirmed_place_sends_the_shown_limit_and_does_not_refresh(monkeypatch):
    from flask import session
    from flask_login import login_user

    from app import app
    from app import snaptrade as snap
    from app.paper_practice import TICKET_KEY, paper_practice_place

    class _Resp:
        def __init__(self, body):
            self.body = body

    calls = []

    class _Trading:
        def place_mleg_order(self, **kwargs):
            calls.append(kwargs)
            return _Resp({"brokerage_order_id": "ord-1", "status": "ACCEPTED"})

    class _Client:
        trading = _Trading()

    syncs = []

    class _Viewer:
        is_authenticated = True
        is_active = True
        is_anonymous = False
        id = 7

        def get_id(self):
            return "7"

    monkeypatch.setattr(
        snap, "get_snaptrade_user",
        lambda uid: {"snaptrade_user_id": "u", "snaptrade_secret": "s"},
    )
    monkeypatch.setattr(snap, "_get_snaptrade_client", lambda: _Client())
    monkeypatch.setattr(
        "app.paper_practice.alpaca_paper_trade_account",
        lambda user_id: {
            "snaptrade_account_id": "learner-acct",
            "tenant_id": "snaptrade:learner",
            "account_name": "Practice",
            "row": {"snaptrade_account_id": "learner-acct"},
        },
    )
    monkeypatch.setattr(
        "app.paper_practice.queue_account_read_sync",
        lambda user_id, row: syncs.append((user_id, row)),
    )

    ticket = {
        "nonce": "nonce-1",
        "occ": "AAPL  261016C00230000",
        "limit_price": "1.16",
        "cost": "116.00",
        "sentence": "Buy 1 AAPL call at $230, about today's price.",
        "side": "call",
        "symbol": "AAPL",
        "strike": 230,
        "expiry": "2026-10-16",
        "expiry_label": "Weekly",
        "limit_label": "$1.16",
        "cost_label": "$116.00",
        "account_id": "learner-acct",
    }
    with app.test_request_context(
        "/practice/place", method="POST", data={"nonce": "nonce-1"},
    ):
        login_user(_Viewer())
        session[TICKET_KEY] = ticket
        resp = paper_practice_place.__wrapped__()
        assert TICKET_KEY not in session

    assert resp.status_code == 302
    assert calls[0]["order_type"] == "LIMIT"
    assert calls[0]["limit_price"] == "1.16"
    assert calls[0]["legs"][0]["action"] == "BUY_TO_OPEN"
    assert calls[0]["legs"][0]["units"] == 1
    assert calls[0]["legs"][0]["instrument"]["symbol"] == "AAPL  261016C00230000"
    assert calls[0]["account_id"] == "learner-acct"
    assert "force_refresh" not in calls[0]
    assert syncs == [(7, {"snaptrade_account_id": "learner-acct"})]


def test_practice_callback_returns_to_the_ticket(monkeypatch):
    import types

    from flask import session

    from app import app
    from app import snaptrade as snap

    monkeypatch.setattr(snap, "current_user", types.SimpleNamespace(id=7))
    monkeypatch.setattr(
        snap, "get_snaptrade_user",
        lambda uid: {"snaptrade_user_id": "u", "snaptrade_secret": "s"},
    )
    monkeypatch.setattr(snap, "_get_snaptrade_client", lambda: object())
    monkeypatch.setattr(
        snap, "_list_snaptrade_accounts",
        lambda client, creds: ([{
            "id": "paper-acc",
            "institution_name": "Alpaca Paper",
            "number": "1111",
            "brokerage_authorization": "auth-paper",
        }], True),
    )

    def _accounts(uid):
        if not _accounts.calls:
            _accounts.calls += 1
            return []
        return [{
            "snaptrade_account_id": "paper-acc",
            "first_sync_completed": False,
            "account_name": "Alpaca Paper",
        }]

    _accounts.calls = 0
    monkeypatch.setattr(snap, "get_snaptrade_accounts", _accounts)
    monkeypatch.setattr(
        snap, "_ensure_snaptrade_tenant_id", lambda **kwargs: "snaptrade:paper-acc",
    )
    monkeypatch.setattr(
        snap, "get_broker_tenant",
        lambda tid: {"account_name": "Alpaca Paper", "display_nickname": None},
    )
    monkeypatch.setattr(snap, "upsert_snaptrade_account", lambda *a, **k: None)
    monkeypatch.setattr(snap, "clear_snaptrade_connection_broken", lambda *a, **k: None)
    monkeypatch.setattr(snap, "add_account_for_user", lambda *a, **k: None)
    monkeypatch.setattr(
        snap, "set_snaptrade_brokerage_authorization_id", lambda *a, **k: None,
    )
    monkeypatch.setattr(
        "app.early_broker.maybe_stamp_early_broker_cohort", lambda *a, **k: None,
    )
    kicked = []
    monkeypatch.setattr(snap, "_kick_post_connect_sync", lambda uid: kicked.append(uid))

    with app.test_request_context("/snaptrade/callback"):
        session["snaptrade_callback_user_id"] = 7
        session["snaptrade_practice_return"] = "1"
        resp = snap.snaptrade_callback.__wrapped__()
        flashes = session.get("_flashes") or []

    assert resp.status_code == 302
    location = resp.location or ""
    # First paper connect shows the same survey as a first real brokerage.
    # The account name is still generic, so nicknames come first; paper
    # and first both survive onto that step.
    assert "name-now" in location
    assert "first=1" in location
    assert "paper=1" in location
    assert kicked == [7]
    messages = " ".join(str(item) for item in flashes)
    assert "Paper account connected" in messages
    assert "Connected 1 account" not in messages
    assert "pulling your trade history" not in messages.lower()


def test_practice_recovery_keeps_paper_landing_while_quiz_is_pending(monkeypatch):
    import types

    from flask import session

    from app import app
    from app import snaptrade as snap

    paper_row = {
        "snaptrade_account_id": "paper-acc",
        "tenant_id": "snaptrade:paper-acc",
        "first_sync_completed": False,
        "account_name": "Alpaca Paper",
        "broker_slug": "Alpaca Paper",
    }
    monkeypatch.setattr(snap, "current_user", types.SimpleNamespace(id=7))
    monkeypatch.setattr(
        snap, "get_snaptrade_user",
        lambda uid: {"snaptrade_user_id": "u", "snaptrade_secret": "s"},
    )
    monkeypatch.setattr(snap, "_get_snaptrade_client", lambda: object())
    monkeypatch.setattr(
        snap,
        "_list_snaptrade_accounts",
        lambda client, creds: ([{
            "id": "paper-acc",
            "institution_name": "Alpaca Paper",
            "number": "1111",
            "brokerage_authorization": "auth-paper",
        }], True),
    )
    monkeypatch.setattr(snap, "get_snaptrade_accounts", lambda uid: [paper_row])
    monkeypatch.setattr(
        "app.models.get_tenant_ids_for_user",
        lambda uid: ["snaptrade:paper-acc"],
    )
    monkeypatch.setattr(
        snap, "_ensure_snaptrade_tenant_id", lambda **kwargs: "snaptrade:paper-acc",
    )
    monkeypatch.setattr(
        snap, "get_broker_tenant",
        lambda tid: {"account_name": "Alpaca Paper", "display_nickname": None},
    )
    monkeypatch.setattr(snap, "upsert_snaptrade_account", lambda *a, **k: None)
    monkeypatch.setattr(snap, "clear_snaptrade_connection_broken", lambda *a, **k: None)
    monkeypatch.setattr(snap, "add_account_for_user", lambda *a, **k: None)
    monkeypatch.setattr(
        snap, "set_snaptrade_brokerage_authorization_id", lambda *a, **k: None,
    )
    monkeypatch.setattr(snap, "_kick_post_connect_sync", lambda uid: None)

    with app.test_request_context("/snaptrade/callback"):
        session["snaptrade_callback_user_id"] = 7
        session["snaptrade_practice_return"] = "1"
        resp = snap.snaptrade_callback.__wrapped__()

    location = resp.location or ""
    assert resp.status_code == 302
    assert "first=1" in location
    assert "paper=1" in location


def test_practice_callback_skips_the_quiz_after_it_was_saved(monkeypatch):
    import types

    from flask import session

    from app import app
    from app import snaptrade as snap

    monkeypatch.setattr(snap, "current_user", types.SimpleNamespace(id=7))
    monkeypatch.setattr(
        snap, "get_snaptrade_user",
        lambda uid: {"snaptrade_user_id": "u", "snaptrade_secret": "s"},
    )
    monkeypatch.setattr(snap, "_get_snaptrade_client", lambda: object())
    monkeypatch.setattr(
        snap, "_list_snaptrade_accounts",
        lambda client, creds: ([{
            "id": "paper-acc",
            "institution_name": "Alpaca Paper",
            "number": "1111",
            "brokerage_authorization": "auth-paper",
        }], True),
    )

    def _accounts(uid):
        if not _accounts.calls:
            _accounts.calls += 1
            return []
        return [{
            "snaptrade_account_id": "paper-acc",
            "first_sync_completed": False,
            "account_name": "Alpaca Paper",
        }]

    _accounts.calls = 0
    monkeypatch.setattr(snap, "get_snaptrade_accounts", _accounts)
    monkeypatch.setattr(
        snap, "_ensure_snaptrade_tenant_id", lambda **kwargs: "snaptrade:paper-acc",
    )
    monkeypatch.setattr(
        snap, "get_broker_tenant",
        lambda tid: {"account_name": "Alpaca Paper", "display_nickname": None},
    )
    monkeypatch.setattr(snap, "upsert_snaptrade_account", lambda *a, **k: None)
    monkeypatch.setattr(snap, "clear_snaptrade_connection_broken", lambda *a, **k: None)
    monkeypatch.setattr(snap, "add_account_for_user", lambda *a, **k: None)
    monkeypatch.setattr(
        snap, "set_snaptrade_brokerage_authorization_id", lambda *a, **k: None,
    )
    monkeypatch.setattr(
        "app.early_broker.maybe_stamp_early_broker_cohort", lambda *a, **k: None,
    )
    monkeypatch.setattr(
        "app.models.get_onboarding_response",
        lambda uid: {"answers": {"skipped": True}},
    )
    monkeypatch.setattr("app.models.get_tenant_ids_for_user", lambda uid: [])
    monkeypatch.setattr(snap, "_kick_post_connect_sync", lambda uid: None)

    with app.test_request_context("/snaptrade/callback"):
        session["snaptrade_callback_user_id"] = 7
        session["snaptrade_practice_return"] = "1"
        resp = snap.snaptrade_callback.__wrapped__()
        flashes = session.get("_flashes") or []

    assert resp.status_code == 302
    assert (resp.location or "").rstrip("/").endswith("/practice")
    assert "first=1" not in (resp.location or "")
    messages = " ".join(str(item) for item in flashes)
    assert "Pick a call or a put" in messages


def test_logged_out_practice_explains_the_next_step():
    from app import app

    html = app.test_client().get("/practice").get_data(as_text=True)
    assert "Practice a trade" in html
    assert "Nothing is placed until you confirm." in html
    assert 'href="/login?next=/practice"' in html
    assert ">Sign in<" in html
    assert ">Create a free account<" in html
    assert 'href="/signup"' in html
    assert "Review this paper trade" not in html

    lesson = app.test_client().get(
        "/practice?symbol=SPY&side=put&tenor=soon&distance=at"
    ).get_data(as_text=True)
    assert "next=" in lesson
    assert "symbol" in lesson and "put" in lesson
    assert "/signup?next=" in lesson


def test_lesson_ticket_survives_until_the_paper_account_can_show_it(monkeypatch):
    from app import app
    from app.models import User
    from app import paper_practice as practice

    class _SessionUser:
        is_active = True
        is_anonymous = False
        id = 7
        username = "ada"

        @property
        def is_authenticated(self):
            return True

        def get_id(self):
            return "7"

    user = _SessionUser()
    monkeypatch.setattr(
        User, "get_by_id", staticmethod(lambda user_id: user if str(user_id) == "7" else None),
    )
    monkeypatch.setattr(practice, "latest_spots", lambda: {"SPY": 500.0, "QQQ": 400.0, "SPX": 5000.0})
    monkeypatch.setattr(practice, "snaptrade_enabled", lambda: True)
    monkeypatch.setattr(practice, "alpaca_paper_trade_account", lambda user_id: {
        "snaptrade_account_id": "learner-acct",
        "tenant_id": "snaptrade:learner",
        "account_name": "Practice",
        "row": {},
    })
    monkeypatch.setattr("app.plan.user_has_real_brokerage", lambda user_id: False)
    client = app.test_client()
    with client.session_transaction() as sess:
        sess["_user_id"] = "7"
        sess["_fresh"] = True
        sess[practice.PREFILL_KEY] = {
            "symbol": "SPY",
            "side": "put",
            "tenor": "weekly",
            "distance": "above",
            "voice": "intermediate",
        }
    bounced = client.get("/practice")
    assert bounced.status_code == 302
    assert "side=put" in (bounced.location or "")
    assert "voice=intermediate" in (bounced.location or "")
    html = client.get(bounced.location).get_data(as_text=True)
    assert 'name="side" value="put" checked' in html
    assert 'name="voice" value="intermediate" checked' in html
    assert "Filled in from the lesson" in html
    again = client.get("/practice")
    assert again.status_code == 200
    assert 'name="side" value="put" checked' not in again.get_data(as_text=True)


def test_real_brokerage_practice_does_not_restart_the_trial(monkeypatch):
    from app import app
    from app.models import User
    from app import paper_practice as practice

    class _SessionUser:
        is_active = True
        is_anonymous = False
        id = 7
        username = "ada"

        @property
        def is_authenticated(self):
            return True

        def get_id(self):
            return "7"

    user = _SessionUser()
    monkeypatch.setattr(
        User, "get_by_id", staticmethod(lambda user_id: user if str(user_id) == "7" else None),
    )
    monkeypatch.setattr(practice, "latest_spots", lambda: {"SPY": 500.0, "QQQ": 400.0, "SPX": 5000.0})
    monkeypatch.setattr(practice, "snaptrade_enabled", lambda: True)
    monkeypatch.setattr(practice, "alpaca_paper_trade_account", lambda user_id: None)
    monkeypatch.setattr("app.plan.user_has_real_brokerage", lambda user_id: True)
    client = app.test_client()
    with client.session_transaction() as sess:
        sess["_user_id"] = "7"
        sess["_fresh"] = True
    html = client.get(
        "/practice?symbol=QQQ&side=call&tenor=weekly&distance=at"
    ).get_data(as_text=True)
    assert "separate from your real brokerage" in html
    assert "Your 30-day trial starts when you connect a real brokerage." not in html
    assert "The lesson picked a QQQ call" in html
    monkeypatch.setattr(practice, "alpaca_paper_trade_account", lambda user_id: {
        "snaptrade_account_id": "learner-acct",
        "tenant_id": "snaptrade:learner",
        "account_name": "Practice",
        "row": {},
    })
    with_account = client.get("/practice", follow_redirects=True).get_data(as_text=True)
    assert "separate from your real brokerage" in with_account
    assert "Your 30-day trial starts when you connect a real brokerage." not in with_account
    assert 'href="/positions?tenant=snaptrade:learner"' in with_account
    assert "Filled in from the lesson" in with_account


def test_signup_from_a_lesson_returns_to_that_practice_ticket(monkeypatch):
    from urllib.parse import urlparse, parse_qs

    from app import app
    from app.auth import _practice_signup_next

    assert _practice_signup_next("https://evil.example/practice") is None
    assert _practice_signup_next("/practice/place") is None
    assert _practice_signup_next("/practice?symbol=SPY&next=https://evil.example") is None
    kept = _practice_signup_next("/practice?symbol=SPY&side=put&tenor=soon&distance=at")
    assert kept.startswith("/practice?")
    assert "side=put" in kept

    monkeypatch.setitem(app.config, "WTF_CSRF_ENABLED", False)
    monkeypatch.setitem(app.config, "SIGNUP_ENABLED", True)
    monkeypatch.setitem(app.config, "SIGNUP_INVITE_CODE", "")
    created = {}

    class _User:
        id = 5150
        username = "lessonuser"

    monkeypatch.setattr(
        "app.auth.User.create",
        staticmethod(lambda username, password, email=None: created.setdefault("user", _User())),
    )
    monkeypatch.setattr("app.auth.User.get_by_email", staticmethod(lambda email: None))
    monkeypatch.setattr(
        "app.auth.User.get_by_username",
        staticmethod(lambda name: created.get("user")),
    )
    monkeypatch.setattr("app.auth.login_user", lambda *a, **k: None)
    monkeypatch.setattr("app.auth._username_taken_ignoring_case", lambda name: False)
    monkeypatch.setattr("app.auth.get_accounts_for_user", lambda uid: [])
    monkeypatch.setattr("app.auth._send_welcome_verification", lambda user: None)
    monkeypatch.setattr("app.funnel.on_signup", lambda uid: None)
    monkeypatch.setattr("app.campaign.stamp_signup", lambda uid: None)
    monkeypatch.setattr("app.ops_notify.notify_event", lambda *a, **k: None)

    client = app.test_client()
    ticket = "/practice?symbol=SPY&side=put&tenor=soon&distance=at"
    page = client.get("/signup", query_string={"next": ticket}).get_data(as_text=True)
    assert 'name="next"' in page
    assert "side=put" in page
    resp = client.post("/signup", data={
        "username": "lessonuser",
        "email": "lessonuser@example.com",
        "password": "Secret1pass",
        "confirm": "Secret1pass",
        "next": ticket,
    }, follow_redirects=False)
    assert resp.status_code in (302, 303)
    landed = urlparse(resp.headers["Location"])
    assert landed.path == "/practice"
    query = parse_qs(landed.query)
    assert query["side"] == ["put"]
    assert query["symbol"] == ["SPY"]


def _login_ada(monkeypatch, client):
    from app.models import User

    class _SessionUser:
        is_active = True
        is_anonymous = False
        id = 7
        username = "ada"

        @property
        def is_authenticated(self):
            return True

        def get_id(self):
            return "7"

    user = _SessionUser()
    monkeypatch.setattr(
        User, "get_by_id", staticmethod(lambda user_id: user if str(user_id) == "7" else None),
    )
    with client.session_transaction() as sess:
        sess["_user_id"] = "7"
        sess["_fresh"] = True
    return user


def test_missing_lesson_price_does_not_claim_the_ticket_was_filled(monkeypatch):
    from app import app
    from app import paper_practice as practice

    monkeypatch.setattr(practice, "latest_spots", lambda: {"QQQ": 400.0, "SPX": 5000.0})
    monkeypatch.setattr(practice, "snaptrade_enabled", lambda: True)
    monkeypatch.setattr(practice, "alpaca_paper_trade_account", lambda user_id: {
        "snaptrade_account_id": "learner-acct",
        "tenant_id": "snaptrade:learner",
        "account_name": "Practice",
        "row": {},
    })
    monkeypatch.setattr("app.plan.user_has_real_brokerage", lambda user_id: False)
    client = app.test_client()
    _login_ada(monkeypatch, client)
    html = client.get(
        "/practice?symbol=SPY&side=put&tenor=soon&distance=at"
    ).get_data(as_text=True)
    assert "Filled in from the lesson" not in html
    assert "don't have its price yet" in html
    assert 'id="pp-review" disabled' in html
    assert "SPY · price unavailable" in html
    assert 'name="symbol" value="QQQ"' in html
    assert "review.disabled = !(selected && !selected.disabled)" in html


def test_change_it_keeps_the_reviewed_ticket(monkeypatch):
    from app import app
    from app import paper_practice as practice

    monkeypatch.setattr(practice, "latest_spots", lambda: {"SPY": 500.0, "QQQ": 400.0, "SPX": 5000.0})
    monkeypatch.setattr(practice, "snaptrade_enabled", lambda: False)
    monkeypatch.setattr("app.plan.user_has_real_brokerage", lambda user_id: False)
    client = app.test_client()
    _login_ada(monkeypatch, client)
    with client.session_transaction() as sess:
        sess[practice.VOICE_KEY] = "intermediate"
        sess[practice.TICKET_KEY] = {
            "nonce": "n",
            "symbol": "SPY",
            "side": "put",
            "tenor": "weekly",
            "distance": "above",
            "voice": "intermediate",
            "sentence": "Buy 1 SPY put, strike $510, a bit above the latest close.",
            "look": False,
        }
    html = client.get("/practice?confirm=1").get_data(as_text=True)
    assert "Change it" in html
    assert "symbol=SPY" in html
    assert "side=put" in html
    assert "tenor=weekly" in html
    assert "distance=above" in html
    assert "voice=intermediate" in html


def test_pending_check_does_not_say_there_are_no_orders(monkeypatch):
    from app import app
    from app import paper_practice as practice

    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr(practice, "snaptrade_enabled", lambda: True)
    monkeypatch.setattr(practice, "latest_spots", lambda: {"SPY": 500.0, "QQQ": 400.0, "SPX": 5000.0})
    monkeypatch.setattr(practice, "practice_broker_snapshot", lambda user_id, fetch: None)
    monkeypatch.setattr("app.plan.user_has_real_brokerage", lambda user_id: False)
    client = app.test_client()
    _login_ada(monkeypatch, client)
    html = client.get("/practice").get_data(as_text=True)
    assert "Checking the paper account" in html
    assert "No open orders" not in html
    assert "JavaScript is off" in html
    script = open("app/static/js/paper-orders.js", encoding="utf-8").read()
    catch = script.split('pending.textContent = "We couldn\'t reach the paper account.', 1)[1]
    catch = catch.split("})();", 1)[0]
    assert "pp-connect" not in catch
    assert 'ordersRoot.hidden = false' in script


def test_broker_check_releases_the_lesson_only_when_connected(monkeypatch):
    from app import app
    from app import paper_practice as practice

    client = app.test_client()
    _login_ada(monkeypatch, client)
    monkeypatch.setattr(practice, "snaptrade_enabled", lambda: False)
    monkeypatch.setattr(practice, "latest_spots", lambda: {"SPY": 500.0, "QQQ": 400.0, "SPX": 5000.0})
    monkeypatch.setattr("app.plan.user_has_real_brokerage", lambda user_id: False)
    monkeypatch.setattr(practice, "practice_broker_snapshot", lambda user_id, fetch: {
        "account": None,
        "power": None,
        "orders": [],
        "error": None,
    })
    with client.session_transaction() as sess:
        sess[practice.PREFILL_KEY] = {
            "symbol": "SPY", "side": "put", "tenor": "soon", "distance": "at",
        }
    missed = client.get("/practice/broker")
    assert missed.status_code == 200
    assert missed.get_json()["connected"] is False
    with client.session_transaction() as sess:
        assert sess[practice.PREFILL_KEY]["side"] == "put"

    monkeypatch.setattr(practice, "practice_broker_snapshot", lambda user_id, fetch: {
        "account": {"snaptrade_account_id": "acct", "tenant_id": "snaptrade:learner"},
        "power": 1000,
        "orders": [],
        "error": None,
    })
    found = client.get("/practice/broker")
    assert found.get_json()["connected"] is True
    with client.session_transaction() as sess:
        assert practice.PREFILL_KEY not in sess
    again = client.get("/practice")
    assert again.status_code == 200
