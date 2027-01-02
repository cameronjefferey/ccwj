"""Read ``stg_history.source_id`` only after the warehouse has the column.

Render can deploy the app a few minutes before ``bigquery_update.yml``
rebuilds ``stg_history``. Queries that select ``source_id`` then fail
with ``Unrecognized name: source_id``. This helper checks the table
schema on a short TTL and, if the column is still missing, projects
``CAST(NULL AS STRING) AS source_id`` so Overview, Strategies, and the
weekly email keep working. A 400 that names ``source_id`` retries the
same rewrite in case the schema check missed the gap.
"""
from __future__ import annotations

import logging
import threading
import time

_log = logging.getLogger(__name__)

_NULL_SOURCE_ID = "CAST(NULL AS STRING) AS source_id"
_SCHEMA_TTL_SECONDS = 60
_schema_lock = threading.Lock()
_schema_cache = {"checked_at": 0.0, "present": None}


def reset_source_id_schema_cache():
    with _schema_lock:
        _schema_cache["checked_at"] = 0.0
        _schema_cache["present"] = None


def rewrite_missing_source_id(sql: str) -> str:
    """Project a NULL source_id instead of reading the missing column."""
    if not sql or "source_id" not in sql:
        return sql
    out = sql.replace("h.source_id", _NULL_SOURCE_ID)
    out = out.replace("option_expiry, source_id", f"option_expiry, {_NULL_SOURCE_ID}")
    out = out.replace("trade_date,\n  source_id", f"trade_date,\n  {_NULL_SOURCE_ID}")
    return out


def _is_missing_source_id_error(exc) -> bool:
    text = str(exc or "")
    return "source_id" in text and (
        "Unrecognized name" in text or "Unrecognized" in text or "400" in text
    )


def stg_history_has_source_id(client) -> bool:
    """True when ``stg_history`` already exposes ``source_id``.

    Cached briefly so the first rebuild after deploy is picked up
    without waiting out the page-query TTL. A failed schema read
    returns True and lets the query retry path handle a 400.
    """
    now = time.monotonic()
    with _schema_lock:
        present = _schema_cache["present"]
        checked_at = _schema_cache["checked_at"]
        if present is not None and (now - checked_at) < _SCHEMA_TTL_SECONDS:
            return bool(present)
    present = True
    try:
        sql = """
        SELECT 1 AS present
        FROM `ccwj-dbt.analytics.INFORMATION_SCHEMA.COLUMNS`
        WHERE table_name = 'stg_history'
          AND column_name = 'source_id'
        LIMIT 1
        """
        rows = list(client.query(sql).result())
        present = bool(rows)
    except Exception as exc:
        _log.warning("stg_history source_id schema check failed: %s", exc)
        present = True
    with _schema_lock:
        _schema_cache["checked_at"] = time.monotonic()
        _schema_cache["present"] = present
    return present


def adapt_history_fill_sql(sql: str, client=None) -> str:
    if not sql or "source_id" not in sql or client is None:
        return sql
    if stg_history_has_source_id(client):
        return sql
    return rewrite_missing_source_id(sql)


def query_with_source_id_fallback(client, sql, job_config=None):
    """Run ``sql``, retrying without the physical ``source_id`` column."""
    adapted = adapt_history_fill_sql(sql, client)
    try:
        if job_config is None:
            return client.query(adapted)
        return client.query(adapted, job_config=job_config)
    except Exception as exc:
        if not _is_missing_source_id_error(exc):
            raise
        rewritten = rewrite_missing_source_id(sql)
        if rewritten == adapted:
            raise
        _log.warning("stg_history source_id missing; retrying with NULL source_id")
        with _schema_lock:
            _schema_cache["checked_at"] = time.monotonic()
            _schema_cache["present"] = False
        if job_config is None:
            return client.query(rewritten)
        return client.query(rewritten, job_config=job_config)
