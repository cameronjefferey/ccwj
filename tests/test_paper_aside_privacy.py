"""Unscoped paper asides must not name a private-from-admin paper book."""

from unittest.mock import patch

import pandas as pd
from flask import render_template

from app.paper_accounts import paper_scope_note
from app.weekly_review import _paper_book_aside


ADMIN_PAPER = "snaptrade:admin-paper"
HIDDEN_PAPER = "snaptrade:hidden-paper"
USER_PAPER = "snaptrade:user-paper"
USER_REAL = "snaptrade:user-real"

# Made-up dollars. The hidden book is large so a leak would change the total.
ADMIN_VALUE = 1200.0
HIDDEN_VALUE = 8800.0


def _paper_frame():
    return pd.DataFrame([
        {"tenant_id": ADMIN_PAPER, "account_value": ADMIN_VALUE},
        {"tenant_id": HIDDEN_PAPER, "account_value": HIDDEN_VALUE},
    ])


def _open_paper_href(html):
    marker = ">Open paper</a>"
    assert marker in html
    before = html.split(marker, 1)[0]
    return before.rsplit('href="', 1)[1].split('"', 1)[0]


def _aside_for_admin():
    with patch(
        "app.paper_accounts.all_paper_tenant_ids",
        return_value=[ADMIN_PAPER, HIDDEN_PAPER],
    ), patch(
        "app.admin_privacy.hidden_tenant_id_set",
        return_value={HIDDEN_PAPER},
    ), patch(
        "app.weekly_review.get_bigquery_client",
        return_value=object(),
    ), patch(
        "app.weekly_review.cached_query_df",
        return_value=_paper_frame(),
    ):
        return _paper_book_aside(1, None)


def test_admin_unfiltered_paper_aside_drops_a_hidden_paper_tenant():
    paper_only, aside = _aside_for_admin()
    assert paper_only is False
    assert aside["tenants"] == ADMIN_PAPER
    assert HIDDEN_PAPER not in aside["tenants"]
    assert aside["value"] == ADMIN_VALUE
    assert aside["n"] == 1

    from app import app

    pages = (
        ("/overview", "weekly_review.html", {
            "paper_aside": aside,
            "paper_only": False,
            "today_snapshots_by_account": [],
            "today_snapshots_total": None,
            "hero_account_value": 5000,
            "hero_display_value": 5000,
            "review_date": None,
            "today": None,
            "benchmark_snapshot": [],
            "simple_view": False,
            "scope_account_choices": [],
            "account_groups": [],
        }),
        ("/accounts", "accounts.html", {
            "paper_aside": aside,
            "paper_only": False,
            "error": "skip-body",
            "selected_range": "ALL",
            "selected_account": "",
            "accounts": [],
            "kpis": None,
        }),
        ("/accounts?view=value", "wealth.html", {
            "paper_aside": aside,
            "paper_only": False,
            "error": "skip-body",
            "selected_range": "180",
            "selected_account": "",
            "exclude_transfers": False,
            "wealth_no_match": False,
            "summary": None,
        }),
    )
    for path, template, ctx in pages:
        with app.test_request_context(path):
            html = render_template(template, **ctx)
        href = _open_paper_href(html)
        assert ADMIN_PAPER in href
        assert HIDDEN_PAPER not in href
        assert HIDDEN_PAPER not in html
        assert "$8,800" not in html
        assert "$1,200" in html


def test_paper_aside_fails_closed_when_the_privacy_list_cannot_be_read():
    with patch(
        "app.paper_accounts.all_paper_tenant_ids",
        return_value=[ADMIN_PAPER, HIDDEN_PAPER],
    ), patch(
        "app.admin_privacy.hidden_tenant_id_set",
        side_effect=RuntimeError("Private-account list unavailable, try again"),
    ), patch(
        "app.admin_privacy.fail_closed_allow_tenant_ids",
        return_value=[ADMIN_PAPER, "demo:demo-account"],
    ):
        note = paper_scope_note(1, None)
    assert note["aside_ids"] == [ADMIN_PAPER]
    assert HIDDEN_PAPER not in note["aside_ids"]


def test_regular_user_paper_aside_stays_on_their_own_paper_book():
    rows = [
        {
            "tenant_id": USER_REAL,
            "account_name": "Schwab Account",
            "display_nickname": "Brokerage",
        },
        {
            "tenant_id": USER_PAPER,
            "account_name": "Alpaca Paper Account",
            "display_nickname": "Paper",
        },
    ]
    with patch(
        "app.models.get_broker_tenants_for_user",
        return_value=rows,
    ), patch(
        "app.admin_privacy.hidden_tenant_id_set",
        side_effect=AssertionError("regular users must not read the admin hide list"),
    ):
        note = paper_scope_note(9, [USER_REAL])
    assert note["paper_only"] is False
    assert note["aside_ids"] == [USER_PAPER]
