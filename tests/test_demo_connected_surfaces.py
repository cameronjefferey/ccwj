"""Demo sessions must not look like a brand-new signup with no brokerage.

The public demo identity is not a Postgres user, so snaptrade_accounts
has no row. Get started, Connected accounts, and Settings used that
empty list and asked the visitor to connect a broker.
"""
from app import app
from app.demo_guard import DEMO_ACCOUNT_NAME, DemoSessionUser
from app.models import get_snaptrade_account, get_snaptrade_accounts


def _start_demo(monkeypatch):
    monkeypatch.setitem(app.config, "WTF_CSRF_ENABLED", False)
    monkeypatch.delenv("TURNSTILE_SITE_KEY", raising=False)
    monkeypatch.delenv("TURNSTILE_SECRET_KEY", raising=False)
    client = app.test_client()
    started = client.post("/demo/start", follow_redirects=False)
    assert started.status_code == 302
    return client


def test_demo_session_exposes_the_mirror_account():
    rows = get_snaptrade_accounts("demo-session:surface-check")
    assert len(rows) == 1
    assert rows[0]["tenant_id"] == "demo:demo-account"
    assert rows[0]["account_name"] == DEMO_ACCOUNT_NAME
    assert get_snaptrade_account("demo-session:surface-check", "demo-account")
    assert get_snaptrade_account("demo-session:surface-check", "other") is None


def test_demo_get_started_returns_to_overview(monkeypatch):
    client = _start_demo(monkeypatch)
    resp = client.get("/get-started", follow_redirects=False)
    assert resp.status_code == 302
    assert "/overview" in (resp.headers.get("Location") or "")
    first = client.get("/first-look", follow_redirects=False)
    assert first.status_code == 301


def test_demo_connected_accounts_show_the_mirror_not_a_connect_prompt(monkeypatch):
    monkeypatch.setattr("app.snaptrade.snaptrade_enabled", lambda: True)
    client = _start_demo(monkeypatch)
    html = client.get("/snaptrade/accounts").get_data(as_text=True)
    assert "1 connected" in html
    assert DEMO_ACCOUNT_NAME in html
    assert "Connect a brokerage" not in html
    assert "No brokerages connected yet" not in html
    assert "Connect an account" not in html
    assert "Sync now" not in html
    assert "Disconnect" not in html
    overview = client.get("/overview?_full=1", headers={"X-HT-Full": "1"}).get_data(as_text=True)
    assert 'href="/get-started"' not in overview


def test_demo_settings_show_the_mirror_as_connected(monkeypatch):
    monkeypatch.setattr("app.snaptrade.snaptrade_enabled", lambda: True)
    client = _start_demo(monkeypatch)
    html = client.get("/profile?tab=overview").get_data(as_text=True)
    assert "Not connected" not in html
    assert DEMO_ACCOUNT_NAME in html
    assert "Connect an account" not in html
    assert "Sync all accounts" not in html
    account = client.get("/profile?tab=account").get_data(as_text=True)
    assert DEMO_ACCOUNT_NAME in account
    assert "Connect a brokerage" not in account
    assert "Sync all accounts" not in account


def test_demo_gate_and_logout_copy_match_the_session_limits(monkeypatch):
    monkeypatch.delenv("TURNSTILE_SITE_KEY", raising=False)
    monkeypatch.delenv("TURNSTILE_SECRET_KEY", raising=False)
    client = app.test_client()
    gate = client.get("/demo/start").get_data(as_text=True)
    assert "expires when you leave" not in gate
    assert "30 minutes" in gate
    assert "2 hours" in gate

    client = _start_demo(monkeypatch)
    logout = client.get("/logout").get_data(as_text=True)
    assert "ends the demo" in logout
    assert "broker connection and history stay" not in logout


def test_real_user_still_sees_get_started(monkeypatch):
    from tests.test_broker_first_onboarding import _login

    monkeypatch.setattr("app.marketing.get_tenant_ids_for_user", lambda uid: [])
    monkeypatch.setattr("app.snaptrade.snaptrade_enabled", lambda: True)
    monkeypatch.setattr("app.models.get_snaptrade_accounts", lambda uid: [])
    client = app.test_client()
    _login(client, monkeypatch)
    resp = client.get("/get-started")
    assert resp.status_code == 200
    assert "Where do you want to start?" in resp.get_data(as_text=True)
