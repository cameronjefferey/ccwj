"""Accounts & linking follow-up: CSV rows, fees, paper aside, broker slugs."""

from pathlib import Path

from flask import render_template

from app.account_scope import picker_nickname_choices
from app.linked_accounts import profile_account_rows


ROOT = Path(__file__).resolve().parents[1]
ACCOUNTS_PAGE = (ROOT / "app/templates/snaptrade_accounts.html").read_text()
PERFORMANCE = (ROOT / "app/templates/accounts.html").read_text()
VALUE = (ROOT / "app/templates/wealth.html").read_text()
SLUG_MACRO = (ROOT / "dbt/macros/broker_slug_from_account.sql").read_text()


def test_connected_accounts_lists_csv_only_books_and_counts_them():
    from app import app

    csv_accounts = [{
        "tenant_id": "manual:manual:7:family",
        "label": "Family CSV IRA",
        "removable": True,
    }]
    with app.test_request_context("/snaptrade/accounts"):
        html = render_template(
            "snaptrade_accounts.html",
            accounts=[],
            csv_accounts=csv_accounts,
            connection_groups=[],
            any_reconnect_needed=False,
            snaptrade_enabled=True,
        )
    assert "1 connected" in html
    assert "Family CSV IRA" in html
    assert "Uploaded CSV" in html
    assert "Connect a brokerage" not in html
    assert "Sync now" not in html
    assert "Disconnect" not in html
    assert "/upload?tenant=manual:manual:7:family" in html
    assert "No brokerages linked through SnapTrade yet." in html
    assert "No brokerages connected yet through SnapTrade." not in html


def test_connected_accounts_keeps_csv_beside_a_live_broker():
    from app import app

    account = {
        "snaptrade_account_id": "acct-1",
        "tenant_id": "snaptrade:acct-1",
        "account_name": "Schwab Account",
        "display_nickname": "Roth",
        "broker_slug": "Schwab",
        "account_number_masked": "1111",
        "first_sync_completed": True,
        "holdings_last_successful_sync": None,
        "connection_broken_at": None,
        "last_sync_error": None,
    }
    group = {
        "broker_label": "Schwab",
        "authorization_id": "auth-1",
        "needs_reconnect": False,
        "accounts": [account],
    }
    with app.test_request_context("/snaptrade/accounts"):
        html = render_template(
            "snaptrade_accounts.html",
            accounts=[account],
            csv_accounts=[{
                "tenant_id": "manual:manual:7:old",
                "label": "Old History Book",
                "removable": True,
            }],
            connection_groups=[group],
            any_reconnect_needed=False,
            snaptrade_enabled=True,
        )
    assert "2 connected" in html
    assert "Roth" in html
    assert "Old History Book" in html
    assert "Uploaded CSV" in html
    assert "Sync now" in html


def test_csv_inventory_stays_one_row_beside_snaptrade():
    rows = profile_account_rows(
        [{
            "snaptrade_account_id": "acct-1",
            "tenant_id": "snaptrade:acct-1",
            "broker_slug": "Schwab",
            "account_name": "Schwab Account",
            "display_nickname": "Roth",
        }],
        [
            {
                "tenant_id": "snaptrade:acct-1",
                "broker_slug": "snaptrade",
                "account_name": "Schwab Account",
                "display_nickname": "Roth",
            },
            {
                "tenant_id": "manual:manual:7:old",
                "broker_slug": "manual",
                "account_name": "Old book",
                "display_nickname": "Old History Book",
            },
        ],
    )
    manuals = [row for row in rows if row.get("removable")]
    assert [row["label"] for row in manuals] == ["Old History Book"]


def test_fees_are_not_painted_as_a_gain():
    assert "kpiFees" in PERFORMANCE
    assert "text-positive' if (period_kpis.fees" not in PERFORMANCE
    assert "cardId === 'kpiFees'" in PERFORMANCE
    assert "kpi-delta-pos" not in VALUE.split("income_panel.fees", 1)[1][:400]


def test_accounts_views_name_paper_left_out_of_the_real_total():
    assert "paper_aside" in PERFORMANCE
    assert "not in this total" in PERFORMANCE
    assert "paper_aside" in VALUE
    assert "Open paper" in VALUE
    assert "These figures are the paper account." in PERFORMANCE
    assert "These figures are the paper account." in VALUE


def _open_paper_href(html):
    marker = ">Open paper</a>"
    assert marker in html
    before = html.split(marker, 1)[0]
    return before.rsplit('href="', 1)[1].split('"', 1)[0]


def _render_accounts_hero(path, template, **extra):
    from app import app

    ctx = {
        "paper_aside": {
            "value": 1200,
            "tenants": "snaptrade:paper-1",
            "n": 1,
            "label": "Paper",
        },
        "paper_only": False,
        "error": "skip-body",
        "selected_range": "ALL",
        "selected_account": "",
        "exclude_transfers": False,
        "wealth_no_match": False,
        "summary": None,
        "accounts": [],
        "kpis": None,
    }
    ctx.update(extra)
    with app.test_request_context(path):
        return render_template(template, **ctx)


def test_open_paper_links_drop_the_current_group_and_tenant_scope():
    paper = "tenants=snaptrade:paper-1"
    cases = (
        ("/accounts?groups=7", "accounts.html"),
        ("/accounts?view=value&groups=7", "wealth.html"),
        ("/accounts?tenant=snaptrade:real-1", "accounts.html"),
        ("/accounts?view=value&tenant=snaptrade:real-1", "wealth.html"),
    )
    for path, template in cases:
        href = _open_paper_href(_render_accounts_hero(path, template))
        assert paper in href
        assert "groups=" not in href
        assert "tenant=" not in href


def test_paper_only_accounts_views_say_the_figures_are_paper():
    perf = _render_accounts_hero(
        "/accounts?tenants=snaptrade:paper-1",
        "accounts.html",
        paper_aside=None,
        paper_only=True,
    )
    value = _render_accounts_hero(
        "/accounts?view=value&tenants=snaptrade:paper-1",
        "wealth.html",
        paper_aside=None,
        paper_only=True,
    )
    assert "These figures are the paper account." in perf
    assert "These figures are the paper account." in value
    assert "Open paper" not in perf
    assert "Open paper" not in value


def test_performance_kpis_stack_on_a_phone():
    assert PERFORMANCE.count("col-6 col-md") >= 8
    assert 'class="col"' not in PERFORMANCE


def test_broker_slug_routes_hyphenated_alpaca_paper_and_keeps_null_accounts():
    assert "alpaca-paper" in SLUG_MACRO
    assert "alpaca paper" in SLUG_MACRO
    assert "coalesce(" in SLUG_MACRO
    # Empower-Retirement stays one token; only the paper slug is folded.
    assert "replace(replace(coalesce" not in SLUG_MACRO.replace(" ", "")
    assert "'-', ' '" not in SLUG_MACRO


def test_unnamed_empower_account_does_not_show_the_generic_broker_label():
    labels = [
        choice["label"]
        for choice in picker_nickname_choices([{
            "tenant_id": "snaptrade:emp",
            "account_name": "Empower Account",
            "display_nickname": "",
        }])
    ]
    assert labels == ["Unnamed account"]
    assert "Empower Account" not in labels


def test_cmdk_account_labels_use_the_picker_nickname_map():
    source = (ROOT / "app/symbols_page.py").read_text()
    block = source.split("def _nav_account_entries", 1)[1].split("\ndef ", 1)[0]
    assert "nickname_map" in block
    assert "_disambiguated_tenant_labels" not in block
