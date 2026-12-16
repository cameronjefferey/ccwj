"""Position symbols as BigQuery parameters, never as quoted SQL text.

Doubling apostrophes does not close the literal. A backslash can escape
the quote that follows (``ZZZ\\')) OR TRUE --``), and the raw database
error used to be rendered on the page. Callers accept only
``SYMBOL_RE`` and compare with ``@symbol``.
"""

from __future__ import annotations

import re

from google.cloud import bigquery

# Same shape the position peek endpoint already required.
SYMBOL_RE = re.compile(r"^[A-Za-z0-9.+\-]{1,16}$")


def canonical_symbol(raw) -> str | None:
    """Uppercase ticker, or None when the path is not a symbol."""
    text = str(raw or "").strip()
    if not SYMBOL_RE.match(text):
        return None
    return text.upper()


def bind_symbol(sql: str, symbol: str):
    """``(sql, job_config)`` with ``@symbol`` bound.

    ``symbol`` must already be the canonical form. The SQL uses
    ``@symbol``; nothing about the value is concatenated into the text.
    """
    cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("symbol", "STRING", symbol),
    ])
    return sql, cfg
