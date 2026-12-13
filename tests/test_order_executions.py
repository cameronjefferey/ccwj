"""Side table of SnapTrade order execution timestamps.

Synthetic orders only. These tests must not open a live BigQuery client
or call SnapTrade.
"""
from __future__ import annotations

import importlib.util
from contextlib import contextmanager
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from app.order_executions import (
    DEV_RAW_DATASET,
    ORDER_EXECUTION_COLUMNS,
    ORDER_HISTORY_MAX_DAYS,
    PRODUCTION_RAW_DATASET,
    UPSERT_CHUNK,
    ProdWriteRefused,
    apply_execution_upsert,
    execution_rows_from_orders,
    format_backfill_summary,
    load_order_history,
    merge_sql,
    order_executions_table_id,
    parse_utc_timestamp,
    purge_order_executions,
    record_order_executions_safe,
    resolve_dataset,
    run_backfill,
    upsert_order_executions,
    upsert_order_executions_for_account,
)
from app.upload import HISTORY_SEED_COLUMNS

UTC = timezone.utc
TENANT = "snaptrade:test-book"
OTHER_TENANT = "snaptrade:other-book"
FETCHED = datetime(2026, 5, 14, 19, 0, tzinfo=UTC)

_NVDA = {
    "brokerage_order_id": "order-nvda-buy",
    "status": "EXECUTED",
    "universal_symbol": {
        "raw_symbol": "NVDA",
        "description": "NVIDIA Corporation",
    },
    "option_symbol": None,
    "action": "BUY",
    "total_quantity": "98",
    "filled_quantity": "98",
    "execution_price": "234.026429",
    "time_executed": "2026-05-14T18:03:57.838061Z",
    "time_placed": "2026-05-14T18:03:50.000000Z",
}


def _option_order():
    return {
        "brokerage_order_id": "order-fbk",
        "status": "EXECUTED",
        "universal_symbol": None,
        "option_symbol": {
            "ticker": "FBK   260717C00060000",
            "option_type": "CALL",
            "strike_price": 60.0,
            "expiration_date": "2026-07-17",
            "underlying_symbol": {"symbol": "FBK", "raw_symbol": "FBK"},
        },
        "action": "SELL_TO_OPEN",
        "total_quantity": "3",
        "filled_quantity": "3",
        "execution_price": "0.70",
        "time_executed": "2026-07-08T14:30:00.100000-04:00",
        "time_placed": "2026-07-08T14:29:00-04:00",
    }


def _spread():
    return {
        "brokerage_order_id": "spxw-spread",
        "status": "EXECUTED",
        "time_executed": "2026-10-01T18:00:00Z",
        "time_updated": "2026-10-01T18:05:00Z",
        "execution_price": "1.45",
        "legs": [
            {
                "leg_id": "short",
                "action": "SELL_TO_OPEN",
                "filled_quantity": "10",
                "execution_price": "7.77",
                "instrument": {
                    "symbol": "SPXW  261001C07650000",
                    "asset_type": "OPTION",
                },
            },
            {
                "leg_id": "long",
                "action": "BUY_TO_OPEN",
                "filled_quantity": "10",
                "execution_price": "6.32",
                "instrument": {
                    "symbol": "SPXW  261001C07655000",
                    "asset_type": "OPTION",
                },
            },
        ],
    }


def _build(orders, **kwargs):
    params = dict(
        account_name="Paper Book",
        user_id=9,
        tenant_id=TENANT,
        fetched_at=FETCHED,
    )
    params.update(kwargs)
    return execution_rows_from_orders(orders, **params)


@pytest.fixture(autouse=True)
def _no_live_bigquery(monkeypatch):
    def _boom(*_args, **_kwargs):
        raise AssertionError("test tried to open a live BigQuery client")

    monkeypatch.setattr("app.bigquery_client.get_bigquery_client", _boom)


@pytest.fixture(autouse=True)
def _live_account_write_target(monkeypatch):
    @contextmanager
    def _lock():
        yield

    monkeypatch.setattr("app.upload.seed_write_lock", _lock)
    monkeypatch.setattr(
        "app.upload._snaptrade_write_target_exists",
        lambda *_args, **_kwargs: True,
    )


def test_history_columns_do_not_carry_the_execution_clock():
    assert "time_executed" not in HISTORY_SEED_COLUMNS
    assert HISTORY_SEED_COLUMNS[:3] == ["Account", "user_id", "tenant_id"]


def test_parse_z_suffix_keeps_microseconds_in_utc():
    parsed = parse_utc_timestamp("2026-05-14T18:03:57.838061Z")
    assert parsed == datetime(2026, 5, 14, 18, 3, 57, 838061, tzinfo=UTC)


def test_parse_offset_converts_to_utc():
    parsed = parse_utc_timestamp("2026-05-14T14:03:57.838061-04:00")
    assert parsed == datetime(2026, 5, 14, 18, 3, 57, 838061, tzinfo=UTC)
    compact = parse_utc_timestamp("2026-05-14T14:03:57-0400")
    assert compact == datetime(2026, 5, 14, 18, 3, 57, tzinfo=UTC)


def test_parse_naive_datetime_is_utc_and_aware_is_converted():
    from datetime import timedelta

    naive = parse_utc_timestamp(datetime(2026, 5, 14, 18, 3, 57))
    assert naive == datetime(2026, 5, 14, 18, 3, 57, tzinfo=UTC)
    eastern = datetime(2026, 5, 14, 14, 0, tzinfo=timezone(timedelta(hours=-4)))
    assert parse_utc_timestamp(eastern) == datetime(2026, 5, 14, 18, 0, tzinfo=UTC)


def test_missing_or_dateless_clock_is_none():
    assert parse_utc_timestamp(None) is None
    assert parse_utc_timestamp("") is None
    assert parse_utc_timestamp("2026-05-14") is None
    assert parse_utc_timestamp("not-a-time") is None
    assert parse_utc_timestamp(1715706237) is None


def test_equity_row_keeps_the_full_clock():
    built = _build([_NVDA])
    assert built.skipped_missing_time == 0
    assert len(built.rows) == 1
    row = built.rows[0]
    assert row["brokerage_order_id"] == "order-nvda-buy"
    assert row["account"] == "Paper Book"
    assert row["tenant_id"] == TENANT
    assert row["user_id"] == 9
    assert row["symbol"] == "NVDA"
    assert row["underlying"] == "NVDA"
    assert row["option_type"] is None
    assert row["strike"] is None
    assert row["expiry"] is None
    assert row["action"] == "BUY"
    assert row["quantity"] == pytest.approx(98)
    assert row["fill_price"] == pytest.approx(234.026429)
    assert row["time_executed"] == datetime(2026, 5, 14, 18, 3, 57, 838061, tzinfo=UTC)
    assert row["time_placed"] == datetime(2026, 5, 14, 18, 3, 50, tzinfo=UTC)
    assert row["status"] == "EXECUTED"
    assert row["fetched_at"] == FETCHED


def test_option_row_carries_contract_fields_and_utc_fill_time():
    built = _build([_option_order()])
    row = built.rows[0]
    assert row["symbol"] == "FBK   260717C00060000"
    assert row["underlying"] == "FBK"
    assert row["option_type"] == "CALL"
    assert row["strike"] == pytest.approx(60)
    assert row["expiry"] == date(2026, 7, 17)
    assert row["action"] == "SELL_TO_OPEN"
    assert row["time_executed"] == datetime(2026, 7, 8, 18, 30, 0, 100000, tzinfo=UTC)
    assert row["time_placed"] == datetime(2026, 7, 8, 18, 29, tzinfo=UTC)


def test_bare_buy_option_is_kept_for_timing():
    """History defers a bare BUY option to activities. The clock is still a fill."""
    order = _option_order()
    order["action"] = "BUY"
    built = _build([order])
    assert len(built.rows) == 1
    assert built.rows[0]["action"] == "BUY"
    assert built.rows[0]["symbol"] == "FBK   260717C00060000"


def test_spread_is_one_row_per_leg():
    built = _build([_spread()])
    assert len(built.rows) == 2
    by_id = {row["brokerage_order_id"]: row for row in built.rows}
    short = by_id["spxw-spread:short"]
    long = by_id["spxw-spread:long"]
    when = datetime(2026, 10, 1, 18, 0, tzinfo=UTC)
    assert short["time_executed"] == when
    assert long["time_executed"] == when
    assert short["action"] == "SELL_TO_OPEN"
    assert long["action"] == "BUY_TO_OPEN"
    assert short["fill_price"] == pytest.approx(7.77)
    assert long["fill_price"] == pytest.approx(6.32)
    assert short["symbol"] == "SPXW  261001C07650000"
    assert long["symbol"] == "SPXW  261001C07655000"
    assert short["underlying"] == "SPXW"
    assert short["option_type"] == "CALL"
    assert short["strike"] == pytest.approx(7650)
    assert short["expiry"] == date(2026, 10, 1)
    assert long["strike"] == pytest.approx(7655)


def test_leg_clock_wins_over_the_parent():
    order = _spread()
    order["legs"][0]["time_executed"] = "2026-10-01T17:00:00Z"
    built = _build([order])
    short = next(row for row in built.rows if row["brokerage_order_id"].endswith(":short"))
    long = next(row for row in built.rows if row["brokerage_order_id"].endswith(":long"))
    assert short["time_executed"] == datetime(2026, 10, 1, 17, 0, tzinfo=UTC)
    assert long["time_executed"] == datetime(2026, 10, 1, 18, 0, tzinfo=UTC)


def test_missing_time_executed_is_skipped_and_time_updated_is_not_a_fill():
    missing = dict(_NVDA, brokerage_order_id="no-clock", time_executed=None)
    updated_only = dict(
        _NVDA,
        brokerage_order_id="updated-only",
        time_executed=None,
        time_updated="2026-05-14T18:03:57.838061Z",
    )
    dated = dict(_NVDA, brokerage_order_id="date-only", time_executed="2026-05-14")
    pending = dict(
        _NVDA,
        brokerage_order_id="pending",
        status="PENDING",
        filled_quantity="0",
    )
    built = _build([_NVDA, missing, updated_only, dated, pending])
    assert [row["brokerage_order_id"] for row in built.rows] == ["order-nvda-buy"]
    assert built.skipped_missing_time == 3


@pytest.mark.parametrize(
    "status",
    ["PARTIAL", "PARTIALLY_EXECUTED", "PARTIAL_CANCELED"],
)
def test_partial_status_with_explicit_filled_quantity_keeps_execution(status):
    order = dict(
        _NVDA,
        brokerage_order_id=f"partial-{status.lower()}",
        status=status,
        total_quantity="100",
        filled_quantity="60",
    )
    row = _build([order]).rows[0]
    assert row["status"] == status
    assert row["quantity"] == pytest.approx(60)
    assert row["time_executed"] == datetime(
        2026, 5, 14, 18, 3, 57, 838061, tzinfo=UTC,
    )


@pytest.mark.parametrize("filled_quantity", [None, "", "0"])
def test_nonexecuted_status_needs_explicit_positive_filled_quantity(filled_quantity):
    order = dict(
        _NVDA,
        brokerage_order_id="unfilled-cancel",
        status="CANCELED",
        total_quantity="100",
        filled_quantity=filled_quantity,
    )
    assert _build([order]).rows == []


def test_missing_time_placed_stays_null():
    order = dict(_NVDA)
    order.pop("time_placed")
    row = _build([order]).rows[0]
    assert row["time_placed"] is None
    assert row["time_executed"] is not None


def test_blank_tenant_or_order_id_is_dropped():
    assert _build([_NVDA], tenant_id="").rows == []
    nameless = dict(_NVDA, brokerage_order_id="")
    assert _build([nameless]).rows == []


def test_demo_session_user_id_is_null():
    row = _build([_NVDA], user_id="demo-session:visitor").rows[0]
    assert row["user_id"] is None


def test_duplicate_keys_in_one_batch_collapse_and_a_second_poll_updates():
    later = dict(_NVDA, execution_price="240")
    built = _build([_NVDA, later])
    assert len(built.rows) == 1
    assert built.rows[0]["fill_price"] == pytest.approx(240)

    first = apply_execution_upsert([], built.rows)
    again = apply_execution_upsert(first, built.rows)
    assert len(again) == 1
    assert again[0]["fill_price"] == pytest.approx(240)
    assert again == first

    revised = _build([dict(_NVDA, execution_price="241")], fetched_at=datetime(2026, 5, 14, 19, 15, tzinfo=UTC))
    updated = apply_execution_upsert(again, revised.rows)
    assert len(updated) == 1
    assert updated[0]["fill_price"] == pytest.approx(241)
    assert updated[0]["fetched_at"] == datetime(2026, 5, 14, 19, 15, tzinfo=UTC)
    assert updated[0]["time_executed"] == datetime(2026, 5, 14, 18, 3, 57, 838061, tzinfo=UTC)


def test_same_broker_order_id_on_two_tenants_stays_two_rows():
    left = _build([_NVDA]).rows
    right = _build([_NVDA], tenant_id=OTHER_TENANT).rows
    merged = apply_execution_upsert(left, right)
    assert len(merged) == 2
    assert {row["tenant_id"] for row in merged} == {TENANT, OTHER_TENANT}


def test_schema_names_and_types():
    assert [name for name, _typ, _mode in ORDER_EXECUTION_COLUMNS] == [
        "brokerage_order_id",
        "account",
        "tenant_id",
        "user_id",
        "symbol",
        "underlying",
        "option_type",
        "strike",
        "expiry",
        "action",
        "quantity",
        "fill_price",
        "time_executed",
        "time_placed",
        "status",
        "fetched_at",
    ]
    types = {name: typ for name, typ, _mode in ORDER_EXECUTION_COLUMNS}
    assert types["user_id"] == "INT64"
    assert types["quantity"] == "FLOAT64"
    assert types["fill_price"] == "FLOAT64"
    assert types["strike"] == "FLOAT64"
    assert types["expiry"] == "DATE"
    assert types["time_executed"] == "TIMESTAMP"
    assert types["time_placed"] == "TIMESTAMP"
    assert types["fetched_at"] == "TIMESTAMP"
    assert types["brokerage_order_id"] == "STRING"


class _Job:
    def result(self):
        return None


class _Client:
    def __init__(self, fail=False):
        self.fail = fail
        self.queries = []
        self.tables = []
        self.datasets = []

    def create_dataset(self, ref, exists_ok=False):
        self.datasets.append(exists_ok)

    def create_table(self, table, exists_ok=False):
        self.tables.append((table, exists_ok))

    def query(self, sql, job_config=None):
        if self.fail:
            raise RuntimeError("balance 123456.78 secret=abc")
        self.queries.append((sql, job_config))
        return _Job()


def test_upsert_merges_on_tenant_and_order_id_and_collapses_dupes():
    client = _Client()
    rows = _build([_NVDA, dict(_NVDA, execution_price="240")]).rows
    # The builder already collapsed. Pass both generations so the writer
    # collapses again before the query.
    both = _build([_NVDA]).rows + rows
    written = upsert_order_executions(both, dataset=DEV_RAW_DATASET, client=client)
    assert written == 1
    assert client.datasets == [True]
    table, exists_ok = client.tables[0]
    assert exists_ok is True
    assert table.table_id == "order_executions" or str(table).endswith(
        "analytics_raw_dev.order_executions"
    )
    assert [field.name for field in table.schema] == [
        name for name, _typ, _mode in ORDER_EXECUTION_COLUMNS
    ]
    sql, job_config = client.queries[0]
    assert sql == merge_sql(f"ccwj-dbt.{DEV_RAW_DATASET}.order_executions")
    assert "ON T.tenant_id = S.tenant_id" in sql
    assert "T.brokerage_order_id = S.brokerage_order_id" in sql
    assert "INSERT INTO" not in sql.upper() or "WHEN NOT MATCHED THEN INSERT" in sql
    param = job_config.query_parameters[0]
    assert param.name == "rows"
    assert len(param.values) == 1
    stored = param.values[0].struct_values
    assert stored["fill_price"] == pytest.approx(240)
    assert stored["time_executed"] == datetime(
        2026, 5, 14, 18, 3, 57, 838061, tzinfo=UTC,
    )
    api = param.to_api_repr()
    sent = api["parameterValue"]["arrayValues"][0]["structValues"]
    assert sent["time_executed"]["value"].startswith("2026-05-14 18:03:57.838061")
    assert sent["option_type"]["value"] is None


def test_upsert_chunks_so_one_poll_is_several_merges():
    client = _Client()
    orders = [
        dict(_NVDA, brokerage_order_id=f"order-{index}")
        for index in range(UPSERT_CHUNK + 1)
    ]
    rows = _build(orders).rows
    written = upsert_order_executions(rows, dataset=DEV_RAW_DATASET, client=client)
    assert written == UPSERT_CHUNK + 1
    assert len(client.queries) == 2
    assert len(client.queries[0][1].query_parameters[0].values) == UPSERT_CHUNK
    assert len(client.queries[1][1].query_parameters[0].values) == 1
    # Building the API payload is what the client sends. It must succeed
    # for a full chunk, including null option fields.
    client.queries[0][1].query_parameters[0].to_api_repr()


def test_empty_upsert_does_not_touch_the_client():
    client = _Client(fail=True)
    assert upsert_order_executions([], dataset=DEV_RAW_DATASET, client=client) == 0


def test_removed_account_cannot_write_execution_rows(monkeypatch):
    client = _Client(fail=True)
    events = []

    @contextmanager
    def _lock():
        events.append("lock_enter")
        try:
            yield
        finally:
            events.append("lock_exit")

    def _missing_target(*_args, **_kwargs):
        events.append("ownership_check")
        assert events == ["lock_enter", "ownership_check"]
        return False

    monkeypatch.setattr("app.upload.seed_write_lock", _lock)
    monkeypatch.setattr(
        "app.upload._snaptrade_write_target_exists",
        _missing_target,
    )
    written = upsert_order_executions_for_account(
        _build([_NVDA]).rows,
        user_id=9,
        snaptrade_account_id="removed-account",
        dataset=DEV_RAW_DATASET,
        client=client,
    )
    assert written == 0
    assert client.datasets == []
    assert client.tables == []
    assert client.queries == []
    assert events == ["lock_enter", "ownership_check", "lock_exit"]


def test_purge_order_executions_deletes_only_named_tenants():
    class _DeleteJob(_Job):
        num_dml_affected_rows = 3

    class _DeleteClient(_Client):
        def query(self, sql, job_config=None):
            self.queries.append((sql, job_config))
            return _DeleteJob()

    client = _DeleteClient()
    removed = purge_order_executions(
        [TENANT, OTHER_TENANT, TENANT, ""],
        dataset=DEV_RAW_DATASET,
        client=client,
    )
    assert removed == 3
    sql, job_config = client.queries[0]
    assert sql == (
        "DELETE FROM `ccwj-dbt.analytics_raw_dev.order_executions` "
        "WHERE tenant_id IN UNNEST(@tenant_ids)"
    )
    param = job_config.query_parameters[0]
    assert param.name == "tenant_ids"
    assert param.values == sorted([TENANT, OTHER_TENANT])


def test_safe_recorder_logs_a_scrubbed_failure_and_returns_zero(caplog):
    client = _Client(fail=True)
    with caplog.at_level("ERROR"):
        written = record_order_executions_safe(
            [_NVDA],
            account_name="Paper Book",
            user_id=9,
            tenant_id=TENANT,
            snaptrade_account_id="account-1",
            dataset=DEV_RAW_DATASET,
            client=client,
        )
    assert written == 0
    text = caplog.text
    assert "sync continues" in text
    assert "123456" not in text
    assert "secret=abc" not in text
    assert "NVDA" not in text
    assert "Paper Book" not in text


def test_safe_recorder_skips_a_missing_clock_without_writing(caplog):
    client = _Client(fail=True)
    order = dict(_NVDA, time_executed=None, time_updated="2026-05-14T18:03:57Z")
    with caplog.at_level("INFO"):
        written = record_order_executions_safe(
            [order],
            account_name="Paper Book",
            user_id=9,
            tenant_id=TENANT,
            snaptrade_account_id="account-1",
            client=client,
        )
    assert written == 0
    assert "skipped 1 executed orders" in caplog.text
    assert "NVDA" not in caplog.text


def test_analytics_dataset_override_leaves_the_raw_table_alone(monkeypatch):
    """``BQ_DATASET`` rewrites ``ccwj-dbt.analytics.`` only. The raw
    side table must stay on ``analytics_raw`` / ``analytics_raw_dev``."""
    monkeypatch.setenv("BQ_DATASET", "analytics_dev")
    from app.bigquery_client import _apply_dataset_override

    prod = merge_sql(f"ccwj-dbt.{PRODUCTION_RAW_DATASET}.order_executions")
    dev = merge_sql(f"ccwj-dbt.{DEV_RAW_DATASET}.order_executions")
    assert _apply_dataset_override(prod) == prod
    assert _apply_dataset_override(dev) == dev


def test_table_id_follows_the_raw_dataset(monkeypatch):
    monkeypatch.setenv("BQ_RAW_DATASET", DEV_RAW_DATASET)
    assert order_executions_table_id() == f"ccwj-dbt.{DEV_RAW_DATASET}.order_executions"
    assert (
        order_executions_table_id(DEV_RAW_DATASET)
        == f"ccwj-dbt.{DEV_RAW_DATASET}.order_executions"
    )
    with pytest.raises(ValueError):
        order_executions_table_id("analytics_raw;drop")


def test_resolve_dataset_dev_prod_and_dry_run(monkeypatch):
    monkeypatch.delenv("BQ_RAW_DATASET", raising=False)
    assert resolve_dataset(env="dev") == DEV_RAW_DATASET
    assert resolve_dataset(dataset="analytics_raw_lab") == "analytics_raw_lab"
    with pytest.raises(ProdWriteRefused):
        resolve_dataset(env="prod")
    with pytest.raises(ProdWriteRefused):
        resolve_dataset()
    assert resolve_dataset(env="prod", dry_run=True) == PRODUCTION_RAW_DATASET
    assert resolve_dataset(env="prod", allow_prod=True) == PRODUCTION_RAW_DATASET
    monkeypatch.setenv("BQ_RAW_DATASET", DEV_RAW_DATASET)
    assert resolve_dataset() == DEV_RAW_DATASET
    with pytest.raises(ValueError):
        resolve_dataset(env="dev", dataset=DEV_RAW_DATASET)


def test_load_order_history_uses_the_api_max_lookback(monkeypatch):
    seen = {}

    def recent(*_args, **kwargs):
        seen["only_executed"] = kwargs.get("only_executed")
        return [{"brokerage_order_id": "recent", "status": "EXECUTED"}]

    def older(*_args, **kwargs):
        seen["state"] = kwargs.get("state")
        seen["days"] = kwargs.get("days")
        return [
            {"brokerage_order_id": "older", "status": "EXECUTED"},
            {"brokerage_order_id": "recent", "status": "EXECUTED"},
        ]

    monkeypatch.setattr("app.snaptrade._fetch_recent_orders", recent)
    monkeypatch.setattr("app.snaptrade._fetch_account_orders", older)
    rows = load_order_history(object(), "snap-user", "snap-secret", "account-1")
    assert ORDER_HISTORY_MAX_DAYS == 90
    assert seen == {"only_executed": False, "state": "all", "days": 90}
    assert [row["brokerage_order_id"] for row in rows] == ["recent", "older"]


def test_backfill_dry_run_counts_rows_and_does_not_write():
    accounts = [
        {"user_id": 9, "tenant_id": TENANT, "account_name": "Paper Book"},
        {"user_id": 4, "tenant_id": "", "account_name": "No Tenant"},
        {
            "user_id": 5,
            "tenant_id": OTHER_TENANT,
            "account_name": "Broken",
            "connection_broken_at": "2026-01-01",
        },
        {"user_id": 6, "tenant_id": "snaptrade:frozen", "account_name": "Frozen"},
    ]

    def fetch(row):
        if row["user_id"] == 9:
            return [_NVDA, dict(_NVDA, time_executed=None, brokerage_order_id="no-clock")]
        raise RuntimeError("fetch failed")

    def upsert(_rows, _row):
        raise AssertionError("dry run must not write")

    summary = run_backfill(
        accounts,
        dataset=DEV_RAW_DATASET,
        dry_run=True,
        fetch_orders=fetch,
        upsert=upsert,
        user_allowed=lambda user_id: user_id != 6,
        skip_broken=True,
    )
    assert summary["accounts"] == 1
    assert summary["rows"] == 1
    assert summary["skipped_missing_time"] == 1
    assert summary["written"] == 0
    assert summary["skipped_frozen"] == 1
    assert summary["skipped_broken"] == 1
    assert summary["skipped_no_tenant"] == 1
    line = format_backfill_summary(summary, dataset=DEV_RAW_DATASET, dry_run=True)
    assert "dataset=analytics_raw_dev" in line
    assert "dry_run=1" in line
    assert "NVDA" not in line
    assert "Paper Book" not in line
    assert TENANT not in line


def test_backfill_writes_each_account_and_keeps_going_after_a_write_error():
    accounts = [
        {"user_id": 9, "tenant_id": TENANT, "account_name": "Paper Book"},
        {"user_id": 8, "tenant_id": OTHER_TENANT, "account_name": "Other"},
    ]
    written = []

    def fetch(row):
        order = dict(_NVDA, brokerage_order_id=f"order-{row['user_id']}")
        return [order]

    def upsert(rows, _row):
        if rows[0]["tenant_id"] == TENANT:
            raise RuntimeError("write failed")
        written.append(rows)
        return len(rows)

    summary = run_backfill(
        accounts,
        dataset=DEV_RAW_DATASET,
        dry_run=False,
        fetch_orders=fetch,
        upsert=upsert,
        user_allowed=lambda _user_id: True,
    )
    assert summary["rows"] == 2
    assert summary["written"] == 1
    assert summary["write_errors"] == 1
    assert written[0][0]["tenant_id"] == OTHER_TENANT


def _script():
    path = Path(__file__).resolve().parents[1] / "scripts" / "backfill_order_executions.py"
    spec = importlib.util.spec_from_file_location("backfill_order_executions", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_backfill_cli_accepts_dry_run_and_env():
    parser = _script().build_parser()
    args = parser.parse_args(["--dry-run", "--env", "dev"])
    assert args.dry_run is True
    assert args.env == "dev"
    assert args.allow_prod is False
    prod = parser.parse_args(["--env", "prod", "--allow-prod"])
    assert prod.allow_prod is True
    named = parser.parse_args(["--dataset", "analytics_raw_dev", "--dry-run"])
    assert named.dataset == "analytics_raw_dev"


def test_run_sync_records_both_paths_and_keeps_history_dates(monkeypatch):
    """Intraday (skip activities) and nightly both record, and a side-table
    failure does not change the MM/DD/YYYY history row."""
    from datetime import date as date_cls

    from app import snaptrade as snap

    fresh = date_cls.today().strftime("%Y-%m-%dT12:00:00Z")
    monkeypatch.setattr(snap, "_ensure_snaptrade_tenant_id", lambda **_k: TENANT)
    monkeypatch.setattr(snap, "_brokerage_authorization_disabled", lambda *_a, **_k: False)
    monkeypatch.setattr(snap, "_fetch_activities", lambda *_a, **_k: [])
    monkeypatch.setattr(snap, "_fetch_sync_orders", lambda *_a, **_k: [_NVDA])
    monkeypatch.setattr(snap, "_fetch_positions", lambda *_a, **_k: [])
    monkeypatch.setattr(snap, "_fetch_option_holdings", lambda *_a, **_k: [])
    monkeypatch.setattr(snap, "_fetch_balances", lambda *_a, **_k: [])
    monkeypatch.setattr(snap, "_fetch_all_positions", lambda *_a, **_k: None)
    monkeypatch.setattr(
        snap, "_fetch_account_summary",
        lambda *_a, **_k: {"sync_status": {"holdings": {"last_successful_sync": fresh}}},
    )
    monkeypatch.setattr(snap, "record_snaptrade_account_identity", lambda *_a, **_k: None)
    seen = []

    def _boom(orders, **kwargs):
        seen.append((list(orders), kwargs))
        raise RuntimeError("side table down")

    monkeypatch.setattr("app.order_executions.record_order_executions_safe", _boom)

    for skip_activities in (False, True):
        seen.clear()
        result = snap._run_sync(
            9,
            object(),
            snap={"snaptrade_user_id": "snap-user", "snaptrade_secret": "snap-secret"},
            acc_row={
                "snaptrade_account_id": "acct-1",
                "account_name": "Paper Book",
                "tenant_id": TENANT,
            },
            lookback_days=60,
            defer_push=True,
            skip_activities=skip_activities,
        )
        assert result["deferred"] is True
        assert seen[0][0][0]["time_executed"].endswith("Z")
        assert seen[0][1]["tenant_id"] == TENANT
        assert seen[0][1]["account_name"] == "Paper Book"
        assert seen[0][1]["snaptrade_account_id"] == "acct-1"
        history = result["history_df"]
        assert list(history.columns) == HISTORY_SEED_COLUMNS
        assert history.iloc[0]["Date"] == "05/14/2026"
        assert "T" not in str(history.iloc[0]["Date"])
