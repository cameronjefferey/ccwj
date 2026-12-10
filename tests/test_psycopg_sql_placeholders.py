"""psycopg 3 placeholder bugs that failed the SnapTrade sync cron.

Two production errors:

* ``psycopg.errors.IndeterminateDatatype: could not determine data type of
  parameter $n`` from a bare ``%s IS NULL`` (NULL has no type).
* ``only '%s', '%b', '%t' are allowed as placeholders, got '%''`` from a
  literal ``LIKE 'manual:%'`` inside a statement that is executed with
  parameters.

The parser checks run without a database. When ``TEST_DATABASE_URL`` is set
(CI), the same statements are executed so Postgres itself accepts them.
"""
import os
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pytest

import app.models as models
import app.plan as plan_mod

_REPO = Path(__file__).resolve().parents[1]
_BARE_PARAM_IS_NULL = re.compile(r"%s\s+IS\s+NULL", re.IGNORECASE)
_needs_db = pytest.mark.skipif(
    not os.environ.get("TEST_DATABASE_URL"),
    reason="TEST_DATABASE_URL not set; skipping DB-dependent tests",
)


def _server_query(sql, params):
    """SQL text psycopg would send. Raises the placeholder ProgrammingError."""
    from psycopg._queries import PostgresQuery
    from psycopg.adapt import Transformer

    query = PostgresQuery(Transformer())
    query.convert(sql, tuple(params))
    return query.query.decode()


def _identity_statements(institution_account_id):
    captured = []

    def fake_returning(sql, params=None):
        captured.append((sql, params))
        if "broker_tenants" in sql:
            return {"tenant_id": "snaptrade:acc"}
        return {"id": 1}

    original = models.execute_returning
    models.execute_returning = fake_returning
    try:
        models.record_snaptrade_account_identity(
            1,
            "acc",
            tenant_id="snaptrade:acc",
            institution_account_id=institution_account_id,
        )
    finally:
        models.execute_returning = original
    return captured


def _stale_clock_statement():
    captured = {}

    def fake_execute(sql, params=None):
        captured["sql"] = sql
        captured["params"] = params

    original = plan_mod.execute
    plan_mod.execute = fake_execute
    try:
        plan_mod.clear_stale_trial_clocks()
    finally:
        plan_mod.execute = original
    return captured["sql"], captured["params"]


def test_parameterized_sql_has_no_bare_param_is_null():
    for path in (_REPO / "app").rglob("*.py"):
        rel = path.relative_to(_REPO)
        text = path.read_text()
        match = _BARE_PARAM_IS_NULL.search(text)
        assert match is None, f"{rel} has bare %s IS NULL: {match.group(0)!r}"


def test_identity_sql_types_a_null_parameter():
    for institution_account_id in (None, "inst-1"):
        statements = _identity_statements(institution_account_id)
        assert statements, institution_account_id
        for sql, params in statements:
            assert _BARE_PARAM_IS_NULL.search(sql) is None
            if "UPDATE snaptrade_accounts" in sql:
                assert "%s::text IS NULL" in sql
                assert "= %s::text" in sql
            _server_query(sql, params)


def test_stale_trial_clock_sql_escapes_like_percents():
    sql, params = _stale_clock_statement()
    assert "NOT LIKE 'manual:%%'" in sql
    assert "NOT LIKE 'demo:%%'" in sql
    server = _server_query(sql, params)
    assert "NOT LIKE 'manual:%'" in server
    assert "NOT LIKE 'demo:%'" in server
    assert "manual:%%" not in server
    assert "demo:%%" not in server
    assert params[0] == "trial"


@_needs_db
def test_identity_update_accepts_null_and_text(app):
    """The sync cron calls this with a real institution id, and with NULL
    when the field is absent. Both must run. A conflicting id still refuses.
    """
    from werkzeug.security import generate_password_hash

    from app.db import execute, fetch_one

    suffix = uuid.uuid4().hex[:12]
    username = f"psycopg_id_{suffix}"
    account_id = f"acc-{suffix}"
    tenant_id = f"snaptrade:{account_id}"
    user_id = None
    try:
        execute(
            "INSERT INTO users (username, password_hash, email) VALUES (%s, %s, %s)",
            (username, generate_password_hash("x"), f"{username}@example.com"),
        )
        user_id = fetch_one(
            "SELECT id FROM users WHERE username = %s", (username,)
        )["id"]
        execute(
            "INSERT INTO snaptrade_accounts "
            "(user_id, snaptrade_account_id, tenant_id, broker_slug, account_name) "
            "VALUES (%s, %s, %s, %s, %s)",
            (user_id, account_id, tenant_id, "broker", "Broker Account"),
        )
        models.record_snaptrade_account_identity(
            user_id,
            account_id,
            tenant_id=tenant_id,
            institution_account_id=None,
        )
        row = fetch_one(
            "SELECT tenant_id, institution_account_id FROM snaptrade_accounts "
            "WHERE user_id = %s AND snaptrade_account_id = %s",
            (user_id, account_id),
        )
        assert row["tenant_id"] == tenant_id
        assert row["institution_account_id"] is None

        execute(
            "INSERT INTO broker_tenants "
            "(tenant_id, user_id, broker_slug, broker_uuid, account_name) "
            "VALUES (%s, %s, 'snaptrade', %s, %s)",
            (tenant_id, user_id, account_id, "Broker Account"),
        )
        models.record_snaptrade_account_identity(
            user_id,
            account_id,
            tenant_id=tenant_id,
            institution_account_id="inst-9",
        )
        row = fetch_one(
            "SELECT institution_account_id FROM snaptrade_accounts "
            "WHERE user_id = %s AND snaptrade_account_id = %s",
            (user_id, account_id),
        )
        tenant = fetch_one(
            "SELECT institution_account_id FROM broker_tenants WHERE tenant_id = %s",
            (tenant_id,),
        )
        assert row["institution_account_id"] == "inst-9"
        assert tenant["institution_account_id"] == "inst-9"

        with pytest.raises(ValueError, match="conflicts with tenant"):
            models.record_snaptrade_account_identity(
                user_id,
                account_id,
                tenant_id=tenant_id,
                institution_account_id="inst-other",
            )
        row = fetch_one(
            "SELECT institution_account_id FROM snaptrade_accounts "
            "WHERE user_id = %s AND snaptrade_account_id = %s",
            (user_id, account_id),
        )
        assert row["institution_account_id"] == "inst-9"
    finally:
        if user_id is not None:
            execute("DELETE FROM users WHERE id = %s", (user_id,))


@_needs_db
def test_clear_stale_trial_clocks_sql_runs(app, db_conn):
    """Execute the exact statement. Manual, demo, and paper rows do not
    count as a real brokerage. An active or disconnected brokerage does.
    Rolled back so other rows in the test database are left alone.
    """
    sql, params = _stale_clock_statement()
    _server_query(sql, params)

    from werkzeug.security import generate_password_hash

    suffix = uuid.uuid4().hex[:12]
    started = datetime(2026, 1, 15, tzinfo=timezone.utc)
    password = generate_password_hash("x")

    def insert_user(cur, name, plan):
        cur.execute(
            "INSERT INTO users (username, password_hash, email, plan, trial_started_at) "
            "VALUES (%s, %s, %s, %s, %s) RETURNING id",
            (name, password, f"{name}@example.com", plan, started),
        )
        return cur.fetchone()["id"]

    def insert_tenant(cur, user_id, tenant_id, *, label, name, status="active"):
        cur.execute(
            "INSERT INTO broker_tenants "
            "(tenant_id, user_id, broker_slug, broker_uuid, account_name, "
            "broker_label, connection_status) "
            "VALUES (%s, %s, 'snaptrade', %s, %s, %s, %s)",
            (tenant_id, user_id, tenant_id, name, label, status),
        )

    try:
        with db_conn.cursor() as cur:
            none_id = insert_user(cur, f"clk_none_{suffix}", "trial")
            manual_id = insert_user(cur, f"clk_manual_{suffix}", "trial")
            demo_id = insert_user(cur, f"clk_demo_{suffix}", "trial")
            paper_id = insert_user(cur, f"clk_paper_{suffix}", "trial")
            real_id = insert_user(cur, f"clk_real_{suffix}", "trial")
            disc_id = insert_user(cur, f"clk_disc_{suffix}", "trial")
            both_id = insert_user(cur, f"clk_both_{suffix}", "trial")
            active_id = insert_user(cur, f"clk_active_{suffix}", "active")

            insert_tenant(
                cur, manual_id, f"manual:manual:{suffix}",
                label="", name="CSV",
            )
            insert_tenant(
                cur, demo_id, f"demo:demo-{suffix}",
                label="Demo", name="Demo Account",
            )
            insert_tenant(
                cur, paper_id, f"snaptrade:paper-{suffix}",
                label="Alpaca Paper", name="Alpaca Paper Account",
            )
            insert_tenant(
                cur, real_id, f"snaptrade:schwab-{suffix}",
                label="Schwab", name="Schwab Account",
            )
            insert_tenant(
                cur, disc_id, f"snaptrade:old-{suffix}",
                label="Fidelity", name="Fidelity Account", status="disconnected",
            )
            insert_tenant(
                cur, both_id, f"manual:manual:both-{suffix}",
                label="", name="CSV",
            )
            insert_tenant(
                cur, both_id, f"snaptrade:both-{suffix}",
                label="Schwab", name="Schwab Account",
            )

            cur.execute(sql, params)

            def clock(user_id):
                cur.execute(
                    "SELECT trial_started_at FROM users WHERE id = %s",
                    (user_id,),
                )
                return cur.fetchone()["trial_started_at"]

            assert clock(none_id) is None
            assert clock(manual_id) is None
            assert clock(demo_id) is None
            assert clock(paper_id) is None
            assert clock(real_id) is not None
            assert clock(disc_id) is not None
            assert clock(both_id) is not None
            assert clock(active_id) is not None
    finally:
        db_conn.rollback()
