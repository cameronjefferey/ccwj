"""Chart point links: one day, or one trade, and a way back to the chart.

Invalid dates and ids render a friendly page. They do not 500, and they
do not ask the warehouse. Numbers here are synthetic.
"""

from datetime import date
from pathlib import Path
from unittest.mock import patch

import pandas as pd

from app.chart_links import stable_trade_id

ROOT = Path(__file__).resolve().parents[1]
PAGE = (ROOT / "app/templates/position_detail.html").read_text()


def _stub_user():
    from unittest.mock import MagicMock

    user = MagicMock()
    user.is_authenticated = True
    user.is_active = True
    user.is_anonymous = False
    user.id = 42
    user.username = "acme"
    user.get_id = lambda: "42"
    return user


def _client():
    from app import app
    return app.test_client()


def _trades():
    return pd.DataFrame([
        {
            "trade_date": date(2026, 5, 1),
            "action": "option_sell_to_open",
            "instrument_type": "Call",
            "trade_symbol": "QQQ260515C00480000",
            "quantity": 1,
            "price": 2.0,
            "amount": 200.0,
            "account": "Demo Account",
            "tenant_id": "demo:demo-account",
            "description": "",
        },
        {
            "trade_date": date(2026, 5, 1),
            "action": "option_sell_to_open",
            "instrument_type": "Put",
            "trade_symbol": "QQQ260501P00470000",
            "quantity": 1,
            "price": 1.0,
            "amount": 100.0,
            "account": "Demo Account",
            "tenant_id": "demo:demo-account",
            "description": "",
        },
        {
            "trade_date": date(2026, 5, 1),
            "action": "option_expired",
            "instrument_type": "Put",
            "trade_symbol": "QQQ260501P00470000",
            "quantity": 1,
            "price": 0.0,
            "amount": 0.0,
            "account": "Demo Account",
            "tenant_id": "demo:demo-account",
            "description": "",
        },
        {
            "trade_date": date(2026, 5, 8),
            "action": "option_buy_to_close",
            "instrument_type": "Call",
            "trade_symbol": "QQQ260515C00480000",
            "quantity": 1,
            "price": 0.4,
            "amount": -40.0,
            "account": "Demo Account",
            "tenant_id": "demo:demo-account",
            "description": "",
        },
    ])


def _story_days():
    return [
        {
            "type": "day",
            "date_iso": "2026-04-01",
            "headlines": ["Older day that the review would have clipped."],
            "events": [{"verb": "Sold", "kind": "sell", "detail": "1× call", "amount": 50.0}],
        },
        {
            "type": "day",
            "date_iso": "2026-05-01",
            "headlines": ["Sold the $480 call and a same-day put."],
            "events": [
                {"verb": "Sold", "kind": "sell", "detail": "1× call", "amount": 200.0},
                {"verb": "Sold", "kind": "sell", "detail": "1× put", "amount": 100.0},
            ],
        },
    ]


def _render(focus, **kwargs):
    import app.position_detail as detail
    from app import app

    with app.test_request_context("/position/QQQ?tenants=demo:demo-account&show=all"):
        resp = detail._render_position_focus(
            "QQQ",
            focus,
            story_days=kwargs.get("story_days", _story_days()),
            chart_data=kwargs.get("chart_data", {
                "dates": ["2026-05-01", "2026-05-02"],
                "total": [300.0, 280.0],
            }),
            trades_df=kwargs.get("trades_df", _trades()),
        )
    return resp.get_data(as_text=True)


def test_chart_caption_describes_the_pin_and_keeps_the_chart_anchor():
    assert "jump to that day in the review" not in PAGE
    assert "Tap a point to pin" in PAGE
    assert 'id="pnl-chart"' in PAGE
    canvas = PAGE.find('id="pnlChart"')
    slot = PAGE.find('id="pnl-pin-slot"')
    legend = PAGE.find('id="pnl-legend"')
    caption = PAGE.find("Tap a point to pin")
    assert 0 < canvas < slot < legend < caption
    assert "display: false" in PAGE
    assert "function stickyCover()" in PAGE
    assert "Math.ceil(stickyCover()) + 9" in PAGE
    assert "function placeCard()" in PAGE
    assert "ht-pnl-tip-x" in PAGE
    assert "htPnlTooltip.onClose = clearPin" in PAGE
    assert "function samePinSpot(" in PAGE
    assert "(Date.now() - pinnedAt) > 1200" in PAGE
    assert "chartEventPoint(evt, true)" in PAGE
    assert "if (!peek) lastTouch = null" in PAGE
    assert "addEventListener('touchend'" in PAGE
    assert "canvas.width / dpr" in PAGE
    assert "ev.key !== 'Escape'" in PAGE
    assert "addEventListener('click'" in PAGE
    assert "addEventListener('pointerdown'" not in PAGE
    assert "body:has(.ht-pnl-tip.is-pinned) .ht-feedback-fab { display: none; }" in PAGE
    tip = (ROOT / "app/static/js/pnl-tooltip.js").read_text()
    assert "htPnlTooltip.onClose" in tip
    assert 'closest(".ht-pnl-tip-x")' in tip
    focus = (ROOT / "app/templates/position_focus.html").read_text()
    assert "body:has(.focus-page) .ht-feedback-fab { display: none; }" in focus
    assert "var TRADE_CAP = 3" in PAGE
    assert '"+" + extra + " more"' in PAGE
    assert "story-flash" not in PAGE
    src = (ROOT / "app/position_detail.py").read_text()
    focus = src.find("story_days=story_days")
    clip = src.find('_show_all = request.args.get("show")')
    assert 0 < focus < clip


def test_day_page_links_each_overnight_trade():
    from app.chart_links import parse_chart_focus

    trade_id = stable_trade_id(
        "o", "demo:demo-account", "QQQ260515C00480000", date(2026, 5, 1),
    )
    html = _render(parse_chart_focus({"day": "2026-05-01"}))
    assert f"trade={trade_id}" in html
    assert "480 call" in html
    assert "#pnl-chart" in html


def test_day_view_shows_that_day_and_links_back_to_the_chart():
    from app.chart_links import parse_chart_focus

    html = _render(parse_chart_focus({"day": "2026-05-01"}))
    assert "Sold the $480 call and a same-day put." in html
    assert "Older day that the review would have clipped." not in html
    assert "That day" in html
    assert "+$300" in html
    assert "Back to chart" in html
    assert "#pnl-chart" in html
    assert "tenants=demo" in html or "tenants=demo%3Ademo-account" in html
    assert "show=all" in html
    assert "/today" not in html


def test_old_day_and_today_render_without_sending_the_reader_away():
    from app.chart_links import parse_chart_focus

    older = _render(parse_chart_focus({"day": "2026-04-01"}))
    assert "Older day that the review would have clipped." in older
    assert "Back to chart" in older

    today = date.today().isoformat()
    html = _render(
        parse_chart_focus({"day": today}),
        story_days=[{
            "type": "day",
            "date_iso": today,
            "headlines": ["Filled today."],
            "events": [{"verb": "Bought", "kind": "buy", "detail": "1× call", "amount": -25.0}],
        }],
        chart_data={"dates": [today], "total": [25.0]},
        trades_df=pd.DataFrame(),
    )
    assert "Filled today." in html
    assert "Back to chart" in html
    assert "/today" not in html


def test_quiet_date_shows_the_change_and_no_trades():
    from app.chart_links import parse_chart_focus

    html = _render(parse_chart_focus({"day": "2026-05-02"}))
    assert "No trades on this date." in html
    assert "−$20" in html or "-$20" in html
    assert "Sold the $480 call" not in html


def test_reinvested_fractions_are_not_rounded_to_whole_shares():
    from app.position_story import _raw_event

    def event(qty):
        return _raw_event({
            "action": "dividend_reinvest",
            "quantity": qty,
            "is_option": False,
            "trade_symbol": "SCHD",
            "price": 28.26,
            "amount": -25.0,
        })

    assert event(0.8926)["detail"].startswith("0.8926 sh")
    assert event(0.07)["detail"].startswith("0.07 sh")
    assert "0 sh" not in event(0.07)["detail"]
    assert event(35)["detail"].startswith("35 sh")
    option = _raw_event({
        "action": "option_buy_to_open",
        "quantity": 1,
        "is_option": True,
        "trade_symbol": "QQQ260515C00480000",
        "price": 2.0,
        "amount": -200.0,
    })
    assert option["detail"].startswith("1×")


def test_trade_page_lists_fills_in_history_order():
    """A later 35-share buy stays after the 17-share buy that preceded it.

    Same-day sells are applied smallest-first so a large sell cannot drop
    a smaller one. The page still lists the fills in the order they were
    read, not that allocation order.
    """
    from app.chart_links import classify_chart_book, parse_chart_focus
    from app.position_story import _normalize_fills

    frame = pd.DataFrame([
        {
            "trade_date": date(2026, 5, 1), "action": "equity_buy",
            "instrument_type": "Equity", "trade_symbol": "SCHG",
            "quantity": qty, "price": 10.0, "amount": -10.0 * qty,
            "account": "Demo Account", "tenant_id": "demo:demo-account",
            "description": "",
        }
        for qty in (17, 35)
    ] + [
        {
            "trade_date": date(2026, 6, 1), "action": "equity_sell",
            "instrument_type": "Equity", "trade_symbol": "SCHG",
            "quantity": qty, "price": 12.0, "amount": 12.0 * qty,
            "account": "Demo Account", "tenant_id": "demo:demo-account",
            "description": "",
        }
        for qty in (40, 12)
    ])
    book = classify_chart_book(_normalize_fills(frame))
    trade_id = book.by_date["2026-05-01"]["trades"][0]["id"]
    html = _render(parse_chart_focus({"trade": trade_id}), trades_df=frame)
    assert html.find("17 sh") < html.find("35 sh") < html.find("40 sh") < html.find("12 sh")


def test_trade_view_is_that_contract_and_an_unknown_id_is_friendly():
    from app.chart_links import parse_chart_focus

    trade_id = stable_trade_id(
        "o", "demo:demo-account", "QQQ260515C00480000", date(2026, 5, 1),
    )
    html = _render(parse_chart_focus({"trade": trade_id}))
    assert "480 call" in html
    assert "May 1" in html
    assert "May 8" in html
    assert "Net" in html
    assert "$160.00" in html
    assert "same-day put" not in html
    assert "Back to chart" in html
    assert f"trade={trade_id}" not in html or "#pnl-chart" in html

    missing = _render(parse_chart_focus({"trade": "0123456789abcdef"}))
    assert "isn&#39;t on QQQ" in missing or "isn't on QQQ" in missing
    assert "Back to chart" in missing
    assert "Traceback" not in missing


def test_bad_focus_urls_are_friendly_and_skip_the_warehouse():
    import app.position_detail as detail

    user = _stub_user()
    client = _client()

    def _boom():
        raise AssertionError("warehouse should not be read")

    with patch.object(detail, "current_user", user), \
         patch("flask_login.utils._get_user", lambda: user), \
         patch.object(detail, "_redirect_if_no_accounts", lambda: None), \
         patch.object(detail, "get_bigquery_client", _boom):
        bad_day = client.get("/position/QQQ?day=yesterday&tenants=demo:demo-account")
        bad_trade = client.get("/position/QQQ?trade=nope&account=Demo+Account")
        plus = client.get("/position/BRK+B?day=not-a-date")

    for resp in (bad_day, bad_trade, plus):
        assert resp.status_code == 200, resp.status_code
        body = resp.get_data(as_text=True)
        assert "Traceback" not in body
        assert "Back to chart" in body
        assert "#pnl-chart" in body
    bad_body = bad_day.get_data(as_text=True)
    assert "isn&#39;t one we can open" in bad_body or "isn't one we can open" in bad_body
    assert "trade link" in bad_trade.get_data(as_text=True)
    assert "account=Demo" in bad_trade.get_data(as_text=True) or "account=Demo+Account" in bad_trade.get_data(as_text=True)
    assert "BRK+B" in plus.get_data(as_text=True) or "BRK%2BB" in plus.get_data(as_text=True)


def test_a_real_day_survives_a_warehouse_error():
    import app.position_detail as detail

    user = _stub_user()
    with patch.object(detail, "current_user", user), \
         patch("flask_login.utils._get_user", lambda: user), \
         patch.object(detail, "_redirect_if_no_accounts", lambda: None), \
         patch.object(detail, "_user_account_list", lambda: ["Demo Account"]), \
         patch.object(detail, "_user_tenant_list", lambda: ["demo:demo-account"]), \
         patch.object(detail, "_tenants_for_scope", lambda *_a, **_k: ["demo:demo-account"]), \
         patch.object(detail, "get_bigquery_client", lambda: object()), \
         patch.object(detail, "_bq_parallel", side_effect=RuntimeError("warehouse down")):
        resp = _client().get("/position/QQQ?day=2026-05-01&tenants=demo:demo-account")
    assert resp.status_code == 200, resp.get_data(as_text=True)[:400]
    body = resp.get_data(as_text=True)
    assert "couldn&#39;t load" in body or "couldn't load" in body
    assert "Back to chart" in body
    assert "Traceback" not in body
    assert "#pnl-chart" in body
