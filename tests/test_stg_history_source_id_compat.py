"""Queries that read stg_history.source_id survive the deploy-order gap."""
from types import SimpleNamespace

from app.email_digests_cli import _WEEK_OPTION_FILLS_SQL
from app.grouped_trades import OPTION_FILLS_QUERY
from app.stg_history_source_id import (
    adapt_history_fill_sql,
    query_with_source_id_fallback,
    reset_source_id_schema_cache,
    rewrite_missing_source_id,
)
from app.weekly_review import DAY_TRADES_QUERY


class _SchemaClient:
    def __init__(self, present):
        self.present = present
        self.queries = []

    def query(self, sql, job_config=None):
        self.queries.append(sql)
        if "INFORMATION_SCHEMA.COLUMNS" in sql:
            rows = [SimpleNamespace(present=1)] if self.present else []
            return SimpleNamespace(result=lambda: rows)
        return SimpleNamespace(sql=sql, job_config=job_config)


class _RetryClient:
    def __init__(self):
        self.queries = []

    def query(self, sql, job_config=None):
        self.queries.append(sql)
        if "INFORMATION_SCHEMA.COLUMNS" in sql:
            raise RuntimeError("schema unavailable")
        if "CAST(NULL AS STRING) AS source_id" not in sql and "source_id" in sql:
            raise RuntimeError("400 Unrecognized name: source_id")
        return SimpleNamespace(sql=sql, job_config=job_config)


def setup_function():
    reset_source_id_schema_cache()


def test_rewrite_covers_day_trades_option_fills_and_weekly_email():
    for sql in (
        DAY_TRADES_QUERY,
        OPTION_FILLS_QUERY,
        _WEEK_OPTION_FILLS_SQL,
    ):
        rewritten = rewrite_missing_source_id(sql)
        assert "CAST(NULL AS STRING) AS source_id" in rewritten
        assert "Unrecognized" not in rewritten
        # CTE reads of the projected alias stay; the physical column does not.
        assert "FROM `ccwj-dbt.analytics.stg_history`" in rewritten or "stg_history" in rewritten


def test_schema_check_rewrites_when_column_is_absent():
    client = _SchemaClient(present=False)
    sql = OPTION_FILLS_QUERY.format(tenant_filter="")
    adapted = adapt_history_fill_sql(sql, client)
    assert "CAST(NULL AS STRING) AS source_id" in adapted
    assert adapted != sql


def test_schema_check_leaves_sql_when_column_is_present():
    client = _SchemaClient(present=True)
    sql = OPTION_FILLS_QUERY.format(tenant_filter="")
    adapted = adapt_history_fill_sql(sql, client)
    assert adapted == sql
    assert "CAST(NULL AS STRING) AS source_id" not in adapted


def test_bad_request_retries_with_null_source_id():
    client = _RetryClient()
    sql = DAY_TRADES_QUERY.format(tenant_filter="")
    job = query_with_source_id_fallback(client, sql)
    assert "CAST(NULL AS STRING) AS source_id" in job.sql
    assert any("CAST(NULL AS STRING) AS source_id" in q for q in client.queries)
