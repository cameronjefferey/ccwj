"""Exact SnapTrade order execution times, beside trade_history.

``trade_history.Date`` is ``MM/DD/YYYY``. SnapTrade's orders feed also
returns ``time_executed`` as a UTC datetime. This module keeps that
clock in a raw side table so another tool can score entry timing.

The table is ``<project>.<BQ_RAW_DATASET>.order_executions``
(production ``ccwj-dbt.analytics_raw.order_executions``, local dev
``analytics_raw_dev``). It is created on first write. dbt does not
read it, and ``HISTORY_SEED_COLUMNS`` is unchanged.

Grain: one row per executed order leg. A single-leg order uses its
``brokerage_order_id``. A multi-leg order is one row per leg, and the
id is ``{parent}:{leg_id}`` (the same identity ``_leg_as_order``
already uses; the leg index is the fallback when ``leg_id`` is
missing). Repeated polls upsert on ``(tenant_id, brokerage_order_id)``.
``tenant_id`` is the account key because the display ``account`` label
collides across physical accounts.

Rows without a parseable ``time_executed`` are skipped. ``time_updated``
is not a substitute. Partially filled orders are kept only when the
broker explicitly reports a positive ``filled_quantity``. A write failure
is logged and never raised to the sync.
"""
from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Iterable, Mapping, Optional

from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from app.seed_store import _PRODUCTION_RAW_DATASET, raw_dataset, raw_project

_log = logging.getLogger(__name__)

TABLE_NAME = "order_executions"
DEV_RAW_DATASET = "analytics_raw_dev"
PRODUCTION_RAW_DATASET = _PRODUCTION_RAW_DATASET

# SnapTrade list-account-orders caps ``days`` at 90. Larger values are
# clamped by the API. There is no longer order-history window.
ORDER_HISTORY_MAX_DAYS = 90

UPSERT_CHUNK = 400

# (name, BigQuery type, mode). Order is the table schema.
ORDER_EXECUTION_COLUMNS = (
    ("brokerage_order_id", "STRING", "REQUIRED"),
    ("account", "STRING", "NULLABLE"),
    ("tenant_id", "STRING", "REQUIRED"),
    ("user_id", "INT64", "NULLABLE"),
    ("symbol", "STRING", "NULLABLE"),
    ("underlying", "STRING", "NULLABLE"),
    ("option_type", "STRING", "NULLABLE"),
    ("strike", "FLOAT64", "NULLABLE"),
    ("expiry", "DATE", "NULLABLE"),
    ("action", "STRING", "NULLABLE"),
    ("quantity", "FLOAT64", "NULLABLE"),
    ("fill_price", "FLOAT64", "NULLABLE"),
    ("time_executed", "TIMESTAMP", "REQUIRED"),
    ("time_placed", "TIMESTAMP", "NULLABLE"),
    ("status", "STRING", "NULLABLE"),
    ("fetched_at", "TIMESTAMP", "REQUIRED"),
)

_UPDATE_COLUMNS = tuple(
    name for name, _typ, _mode in ORDER_EXECUTION_COLUMNS
    if name not in ("tenant_id", "brokerage_order_id")
)
_INSERT_COLUMNS = tuple(name for name, _typ, _mode in ORDER_EXECUTION_COLUMNS)

# Project ids may contain hyphens (``ccwj-dbt``). Dots, spaces, and
# quotes stay out so a dataset flag cannot change the SQL shape.
_IDENTIFIER = re.compile(r"^[A-Za-z][A-Za-z0-9_-]{0,127}$")
# A trailing numeric offset with no colon (``-0400``). ``-04:00`` does
# not match because of the colon.
_COMPACT_OFFSET = re.compile(r"([+-])(\d{2})(\d{2})$")

EXECUTED_STATUS = "EXECUTED"


class ProdWriteRefused(RuntimeError):
    """A backfill would write the production raw dataset."""


@dataclass
class ExecutionBuild:
    rows: list = field(default_factory=list)
    skipped_missing_time: int = 0


def order_executions_schema():
    return [
        bigquery.SchemaField(name, typ, mode=mode)
        for name, typ, mode in ORDER_EXECUTION_COLUMNS
    ]


def _require_identifier(name: str, label: str) -> str:
    text = (name or "").strip()
    if not _IDENTIFIER.match(text):
        raise ValueError(f"Invalid BigQuery {label} {name!r}")
    return text


def order_executions_table_id(dataset: Optional[str] = None) -> str:
    """Fully qualified side-table id. ``dataset`` overrides ``BQ_RAW_DATASET``."""
    name = _require_identifier(dataset or raw_dataset(), "dataset")
    project = _require_identifier(raw_project(), "project")
    return f"{project}.{name}.{TABLE_NAME}"


def resolve_dataset(
    *,
    env: Optional[str] = None,
    dataset: Optional[str] = None,
    allow_prod: bool = False,
    dry_run: bool = False,
) -> str:
    """Pick the raw dataset for a backfill.

    ``--env dev`` is ``analytics_raw_dev``. ``--env prod`` is
    ``analytics_raw`` and refuses to write unless ``allow_prod`` is set.
    A dry run may name production because it does not write. With neither
    flag, the process ``BQ_RAW_DATASET`` is used (production when unset).
    """
    if env and dataset:
        raise ValueError("Pass only one of env and dataset.")
    if env == "dev":
        name = DEV_RAW_DATASET
    elif env == "prod":
        name = PRODUCTION_RAW_DATASET
    elif env:
        raise ValueError("env must be 'dev' or 'prod'.")
    elif dataset:
        name = str(dataset).strip()
    else:
        name = raw_dataset()
    name = _require_identifier(name, "dataset")
    if name == PRODUCTION_RAW_DATASET and not dry_run and not allow_prod:
        raise ProdWriteRefused(
            "Refusing to write analytics_raw. Re-run with --env dev, "
            "--dataset analytics_raw_dev, or --allow-prod."
        )
    return name


def parse_utc_timestamp(value):
    """Parse a SnapTrade datetime into an aware UTC ``datetime``.

    Accepts a ``Z`` suffix, numeric offsets (``-04:00`` and ``-0400``),
    and timezone-aware or naive ``datetime`` values. Naive values are
    treated as UTC, which is what SnapTrade documents for these fields.
    A date with no clock, or a missing / unparseable value, returns
    ``None`` so the caller can skip the row.
    """
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    if isinstance(value, date):
        return None
    if isinstance(value, (int, float)):
        return None
    text = str(value).strip()
    if not text or (":" not in text and "T" not in text):
        return None
    if text.endswith("Z") or text.endswith("z"):
        text = text[:-1] + "+00:00"
    text = _COMPACT_OFFSET.sub(r"\1\2:\3", text)
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def execution_key(row: Mapping) -> tuple:
    return (row.get("tenant_id"), row.get("brokerage_order_id"))


def collapse_execution_rows(rows: Iterable[Mapping]) -> list:
    """Last row wins for each ``(tenant_id, brokerage_order_id)``."""
    order = []
    by_key = {}
    for row in rows:
        key = execution_key(row)
        if key not in by_key:
            order.append(key)
        by_key[key] = dict(row)
    return [by_key[key] for key in order]


def apply_execution_upsert(existing: Iterable[Mapping], incoming: Iterable[Mapping]) -> list:
    """In-memory form of the BigQuery MERGE. Incoming replaces a key."""
    return collapse_execution_rows(list(existing) + list(incoming))


def execution_rows_from_orders(
    orders: Iterable[Mapping],
    *,
    account_name: str,
    user_id,
    tenant_id: str,
    fetched_at: Optional[datetime] = None,
) -> ExecutionBuild:
    """Build side-table rows from a SnapTrade orders payload.

    ``EXECUTED`` orders with a real ``time_executed`` are kept. Other
    statuses are kept only when the source explicitly reports a positive
    ``filled_quantity``; this preserves partially filled then cancelled
    orders without turning unfilled cancellations into trades.
    ``time_updated`` is ignored. Option rows are included even when the
    action is a bare BUY/SELL (history defers those to activities; the
    timestamp is still a fill clock).
    """
    tenant = str(tenant_id or "").strip()
    if not tenant:
        return ExecutionBuild()
    stamped = _as_utc(fetched_at) if fetched_at is not None else datetime.now(timezone.utc)
    account = str(account_name or "").strip() or None
    uid = _numeric_user_id(user_id)
    rows = []
    skipped = 0
    for flat, source, leg in _iter_flat_orders(orders):
        status = str(flat.get("status") or "").strip().upper()
        if (
            status != EXECUTED_STATUS
            and _explicit_filled_quantity(source, leg) <= 0
        ):
            continue
        order_id = str(flat.get("brokerage_order_id") or "").strip()
        if not order_id:
            continue
        symbol, underlying, option_type, strike, expiry = _symbol_fields(flat)
        if not symbol:
            continue
        executed = _executed_at(source, leg)
        if executed is None:
            skipped += 1
            continue
        action = str(flat.get("action") or "").strip().upper() or None
        rows.append({
            "brokerage_order_id": order_id,
            "account": account,
            "tenant_id": tenant,
            "user_id": uid,
            "symbol": symbol,
            "underlying": underlying,
            "option_type": option_type,
            "strike": strike,
            "expiry": expiry,
            "action": action,
            "quantity": _quantity(flat),
            "fill_price": _optional_float(flat.get("execution_price")),
            "time_executed": executed,
            "time_placed": _placed_at(source, leg),
            "status": status,
            "fetched_at": stamped,
        })
    return ExecutionBuild(rows=collapse_execution_rows(rows), skipped_missing_time=skipped)


def merge_sql(table: str) -> str:
    """MERGE that upserts on ``(tenant_id, brokerage_order_id)``."""
    updates = ",\n  ".join(f"{name} = S.{name}" for name in _UPDATE_COLUMNS)
    cols = ", ".join(_INSERT_COLUMNS)
    vals = ", ".join(f"S.{name}" for name in _INSERT_COLUMNS)
    return (
        f"MERGE `{table}` T\n"
        "USING (SELECT * FROM UNNEST(@rows)) S\n"
        "ON T.tenant_id = S.tenant_id\n"
        " AND T.brokerage_order_id = S.brokerage_order_id\n"
        "WHEN MATCHED THEN UPDATE SET\n"
        f"  {updates}\n"
        "WHEN NOT MATCHED THEN INSERT (\n"
        f"  {cols}\n"
        ") VALUES (\n"
        f"  {vals}\n"
        ")"
    )


def upsert_order_executions(rows, *, dataset: Optional[str] = None, client=None) -> int:
    """Create the side table if needed and MERGE ``rows`` into it.

    Raises on a BigQuery failure. Callers that must not break sync use
    ``record_order_executions_safe``.
    """
    collapsed = collapse_execution_rows(rows)
    if not collapsed:
        return 0
    client = client or _default_client()
    table = order_executions_table_id(dataset)
    _ensure_table(client, table, dataset)
    written = 0
    for start in range(0, len(collapsed), UPSERT_CHUNK):
        chunk = collapsed[start:start + UPSERT_CHUNK]
        job_config = bigquery.QueryJobConfig(
            query_parameters=[_rows_parameter(chunk)],
        )
        job = client.query(merge_sql(table), job_config=job_config)
        job.result()
        written += len(chunk)
    return written


def upsert_order_executions_for_account(
    rows,
    *,
    user_id,
    snaptrade_account_id,
    dataset: Optional[str] = None,
    client=None,
) -> int:
    """Write only while the fetched SnapTrade account still exists.

    Fetches happen outside the cluster-wide seed lock. Account deletion holds
    that lock from raw-data purge through the Postgres cascade, so this check
    runs on the winning side of the race and prevents a late sync or backfill
    from recreating deleted execution rows.
    """
    from app.upload import _snaptrade_write_target_exists, seed_write_lock

    with seed_write_lock():
        if not _snaptrade_write_target_exists(user_id, snaptrade_account_id):
            return 0
        return upsert_order_executions(rows, dataset=dataset, client=client)


def purge_order_executions(
    tenant_ids,
    *,
    dataset: Optional[str] = None,
    client=None,
) -> int:
    """Delete every execution row for the supplied canonical tenants.

    A missing side table is the legitimate first-write state. Other BigQuery
    errors propagate so account deletion fails closed instead of promising
    that retained trading data was removed.
    """
    wanted = sorted({
        str(tenant_id).strip()
        for tenant_id in (tenant_ids or ())
        if str(tenant_id or "").strip()
    })
    if not wanted:
        return 0
    client = client or _default_client()
    table = order_executions_table_id(dataset)
    job_config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ArrayQueryParameter("tenant_ids", "STRING", wanted),
    ])
    try:
        job = client.query(
            f"DELETE FROM `{table}` WHERE tenant_id IN UNNEST(@tenant_ids)",
            job_config=job_config,
        )
        job.result()
    except NotFound:
        return 0
    return int(getattr(job, "num_dml_affected_rows", 0) or 0)


def record_order_executions_safe(
    orders,
    *,
    account_name: str,
    user_id,
    tenant_id: str,
    snaptrade_account_id,
    dataset: Optional[str] = None,
    client=None,
) -> int:
    """Upsert execution rows. Log and return 0 on any failure.

    Logs counts only. The exception text is scrubbed before it is logged.
    """
    try:
        built = execution_rows_from_orders(
            orders,
            account_name=account_name,
            user_id=user_id,
            tenant_id=tenant_id,
        )
        if built.skipped_missing_time:
            _log.info(
                "order_executions: skipped %s executed orders with no time_executed",
                built.skipped_missing_time,
            )
        if not built.rows:
            return 0
        written = upsert_order_executions_for_account(
            built.rows,
            user_id=user_id,
            snaptrade_account_id=snaptrade_account_id,
            dataset=dataset,
            client=client,
        )
        _log.info("order_executions: upserted %s rows", written)
        return written
    except Exception as exc:
        from app.sync_log import redact_sync_log
        _log.error(
            "order_executions: side-table write failed (%s: %s); sync continues",
            type(exc).__name__,
            redact_sync_log(exc)[:300],
        )
        return 0


def load_order_history(client, snap_user_id, snap_secret, account_id):
    """Executed orders over SnapTrade's longest order-history window.

    Recent orders win when both feeds list the same brokerage order id,
    matching the live sync. A fetch error on either call is empty, the
    same way the sync treats an orders 403.
    """
    from app.snaptrade import (
        _fetch_account_orders,
        _fetch_recent_orders,
        _merge_order_rows,
    )
    recent = _fetch_recent_orders(
        client, snap_user_id, snap_secret, account_id,
        only_executed=False,
    )
    older = _fetch_account_orders(
        client, snap_user_id, snap_secret, account_id,
        state="all", days=ORDER_HISTORY_MAX_DAYS,
    )
    return _merge_order_rows(recent, older)


def run_backfill(
    accounts,
    *,
    dataset: str,
    dry_run: bool,
    fetch_orders,
    upsert,
    user_allowed=None,
    skip_broken: bool = False,
) -> dict:
    """Upsert order history for each connected account.

    ``fetch_orders(row)`` returns the SnapTrade payload.
    ``upsert(rows, account_row)`` writes one account's rows. A row with no
    ``tenant_id`` is skipped because the merge key needs it. Frozen and
    broken accounts are attempted unless the caller passes
    ``user_allowed`` or ``skip_broken=True``. Dry run builds rows and
    does not call ``upsert``. Counts only — this function does not log
    row values.
    """
    summary = {
        "dataset": dataset,
        "accounts": 0,
        "skipped_frozen": 0,
        "skipped_broken": 0,
        "skipped_no_tenant": 0,
        "fetch_errors": 0,
        "rows": 0,
        "skipped_missing_time": 0,
        "written": 0,
        "write_errors": 0,
    }
    for row in accounts or ():
        if not isinstance(row, Mapping):
            continue
        if user_allowed is not None:
            try:
                allowed = bool(user_allowed(row.get("user_id")))
            except Exception:
                allowed = True
            if not allowed:
                summary["skipped_frozen"] += 1
                continue
        if skip_broken and row.get("connection_broken_at"):
            summary["skipped_broken"] += 1
            continue
        tenant = str(row.get("tenant_id") or "").strip()
        if not tenant:
            summary["skipped_no_tenant"] += 1
            continue
        summary["accounts"] += 1
        try:
            orders = fetch_orders(row)
        except Exception:
            summary["fetch_errors"] += 1
            continue
        built = execution_rows_from_orders(
            orders,
            account_name=row.get("account_name") or "",
            user_id=row.get("user_id"),
            tenant_id=tenant,
        )
        summary["rows"] += len(built.rows)
        summary["skipped_missing_time"] += built.skipped_missing_time
        if dry_run or not built.rows:
            continue
        try:
            summary["written"] += int(upsert(built.rows, row) or 0)
        except Exception:
            summary["write_errors"] += 1
    return summary


def format_backfill_summary(summary: Mapping, *, dataset: str, dry_run: bool) -> str:
    """One log line. Counts and the dataset name only."""
    return (
        "order_executions backfill "
        f"dataset={dataset} dry_run={int(bool(dry_run))} "
        f"accounts={summary.get('accounts', 0)} "
        f"rows={summary.get('rows', 0)} "
        f"skipped_missing_time={summary.get('skipped_missing_time', 0)} "
        f"written={summary.get('written', 0)} "
        f"skipped_frozen={summary.get('skipped_frozen', 0)} "
        f"skipped_broken={summary.get('skipped_broken', 0)} "
        f"skipped_no_tenant={summary.get('skipped_no_tenant', 0)} "
        f"fetch_errors={summary.get('fetch_errors', 0)} "
        f"write_errors={summary.get('write_errors', 0)}"
    )


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _numeric_user_id(user_id):
    from app.snaptrade_normalize import _seed_user_id
    raw = _seed_user_id(user_id)
    return raw if isinstance(raw, int) else None


def _optional_float(value):
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _quantity(flat: Mapping):
    qty = flat.get("filled_quantity")
    if qty in (None, ""):
        qty = flat.get("total_quantity")
    number = _optional_float(qty)
    if number is None:
        return None
    return abs(number)


def _explicit_filled_quantity(order: Mapping, leg) -> float:
    """Positive quantity the broker explicitly identified as filled.

    ``_leg_as_order`` intentionally falls back from ``filled_quantity`` to
    ``total_quantity`` for fully executed history rows. That fallback cannot
    prove a partial/cancelled order actually traded, so inspect the original
    source object here.
    """
    source = leg if isinstance(leg, Mapping) else order
    number = _optional_float(source.get("filled_quantity"))
    return abs(number) if number is not None else 0.0


def _executed_at(order: Mapping, leg):
    if isinstance(leg, Mapping):
        parsed = parse_utc_timestamp(leg.get("time_executed"))
        if parsed is not None:
            return parsed
    return parse_utc_timestamp(order.get("time_executed"))


def _placed_at(order: Mapping, leg):
    if isinstance(leg, Mapping):
        parsed = parse_utc_timestamp(leg.get("time_placed"))
        if parsed is not None:
            return parsed
    return parse_utc_timestamp(order.get("time_placed"))


def _iter_flat_orders(orders):
    from app.snaptrade_normalize import _leg_as_order
    for order in orders or ():
        if not isinstance(order, Mapping):
            continue
        legs = order.get("legs")
        if isinstance(legs, (list, tuple)) and legs:
            for index, leg in enumerate(legs):
                if not isinstance(leg, Mapping):
                    continue
                flat = _leg_as_order(order, leg, index)
                if flat is not None:
                    yield flat, order, leg
            continue
        yield order, order, None


def _symbol_fields(flat: Mapping):
    from app.option_formatting import parse_occ
    from app.snaptrade_normalize import (
        _order_equity_symbol,
        snaptrade_symbol_to_osi,
    )
    option_symbol = flat.get("option_symbol")
    if isinstance(option_symbol, Mapping):
        symbol = snaptrade_symbol_to_osi({"option_symbol": option_symbol}) or ""
        if not symbol:
            symbol = str(option_symbol.get("ticker") or "").strip()
        underlying, option_type, strike, expiry = _option_parts(option_symbol)
        if symbol:
            parsed = parse_occ(symbol)
            if parsed:
                underlying = underlying or str(parsed.get("root") or "").upper() or None
                if option_type is None:
                    option_type = "CALL" if parsed.get("cp") == "C" else "PUT"
                if strike is None:
                    strike = _optional_float(parsed.get("strike"))
                if expiry is None:
                    try:
                        expiry = date(
                            2000 + int(parsed["yy"]),
                            int(parsed["mm"]),
                            int(parsed["dd"]),
                        )
                    except (TypeError, ValueError, KeyError):
                        expiry = None
        return symbol or None, underlying, option_type, strike, expiry
    ticker, _company = _order_equity_symbol(flat)
    ticker = ticker or None
    return ticker, ticker, None, None, None


def _option_parts(option_symbol: Mapping):
    raw_under = option_symbol.get("underlying_symbol")
    if isinstance(raw_under, Mapping):
        raw_under = raw_under.get("raw_symbol") or raw_under.get("symbol") or ""
    underlying = str(raw_under or "").strip().upper() or None
    kind = str(option_symbol.get("option_type") or "").strip().upper()
    if kind.startswith("C"):
        option_type = "CALL"
    elif kind.startswith("P"):
        option_type = "PUT"
    else:
        option_type = None
    strike = _optional_float(option_symbol.get("strike_price"))
    expiry = _expiry_date(option_symbol.get("expiration_date"))
    return underlying, option_type, strike, expiry


def _expiry_date(value):
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip().split("T", 1)[0].split(" ", 1)[0]
    for fmt in ("%Y-%m-%d", "%m/%d/%Y"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def _rows_parameter(rows):
    """ARRAY<STRUCT<...>> query parameter. One struct per row.

    The element type is declared on each struct so an empty chunk is not
    required. Callers do not send an empty array.
    """
    values = []
    for row in rows:
        fields = [
            bigquery.ScalarQueryParameter(name, typ, row.get(name))
            for name, typ, _mode in ORDER_EXECUTION_COLUMNS
        ]
        values.append(bigquery.StructQueryParameter(None, *fields))
    return bigquery.ArrayQueryParameter("rows", "STRUCT", values)


def _ensure_table(client, table: str, dataset: Optional[str]) -> None:
    from app.seed_store import _ensure_dataset
    _ensure_dataset(client, dataset)
    client.create_table(
        bigquery.Table(table, schema=order_executions_schema()),
        exists_ok=True,
    )


def _default_client():
    from app.bigquery_client import get_bigquery_client
    return get_bigquery_client()
