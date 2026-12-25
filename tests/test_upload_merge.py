"""
Regression tests for ``_merge_seed_with_existing`` — the helper that turns
an existing seed CSV in GitHub plus a freshly-synced DataFrame into the
next CSV state to commit.

Two production-impacting bugs sit here. Both are exercised below:

1. **Dedup direction.** The original code marked rows ``"old"``/``"new"``
   and called ``sort_values("__src")`` ascending. ``"new"`` sorts before
   ``"old"`` alphabetically, so ``keep="last"`` retained the LEGACY row
   on every key collision. Multi-account users who had pre-tenancy seed
   rows (``user_id=""``) saw every freshly-synced trade silently
   discarded — only accounts with no legacy rows landed at all.

2. **Tenant scope.** ``account_mask`` was just ``Account == account_name``,
   so a sync touched every row under that account name regardless of
   owner. When two users legitimately share an account label (parent +
   child both saying ``"Schwab Account"`` per docs/USER_ID_TENANCY.md),
   user B's sync would dedup against user A's rows and either lose or
   steal them depending on the sort direction. The fix scopes the merge
   to (syncing user's rows | legacy unowned rows).

Tests use small in-memory CSV strings and monkeypatch ``_get_file_content``
so they stay unit-fast and don't touch GitHub or pandas IO machinery.
"""
import io
from contextlib import contextmanager

import pandas as pd
import pytest

from app import db as _db
from app import models as _models
from app import upload as _upload


HISTORY_PATH = _upload.HISTORY_PATH
HISTORY_SEED_COLUMNS = _upload.HISTORY_SEED_COLUMNS


@pytest.fixture(autouse=True)
def _stub_seed_write_lock(monkeypatch):
    """Unit tests use an in-memory lock instead of a Postgres connection."""
    @contextmanager
    def _lock(_key):
        yield

    monkeypatch.setattr(_db, "advisory_lock", _lock)
    _upload._seed_write_lock_state.depth = 0


def _stub_existing(monkeypatch, csv_text):
    """Make ``_get_file_content`` return a deterministic existing CSV."""
    monkeypatch.setattr(_upload, "_get_file_content", lambda path: csv_text)


def _row(account, user_id, date, action, symbol, qty, price, amount, *, tenant_id="", desc="", fees=""):
    """Build a dict shaped like a HISTORY_SEED_COLUMNS row.

    Numeric fields are coerced to ``float`` (or kept blank for non-trade
    actions like Bank Interest) so the CSV round-trip type inference is
    stable. Real seeds always end up float-typed because Bank Interest /
    dividend rows leave Quantity/Price blank — pandas coerces the whole
    column on read. Tests must match that to exercise dedup correctly.
    """
    def _f(v):
        if v == "" or v is None:
            return ""
        try:
            return float(v)
        except (TypeError, ValueError):
            return v
    return {
        "Account": account,
        "user_id": user_id,
        "tenant_id": tenant_id,
        "Date": date,
        "Action": action,
        "Symbol": symbol,
        "Description": desc,
        "Quantity": _f(qty),
        "Price": _f(price),
        "fees_and_comm": fees,
        "Amount": _f(amount),
    }


def _csv_from_rows(rows):
    df = pd.DataFrame(rows, columns=HISTORY_SEED_COLUMNS)
    return df.to_csv(index=False)


def test_purge_user_removes_owned_tenants_even_with_null_or_stale_user_id(
    monkeypatch,
):
    """Account deletion keys on canonical tenant_id, not informational uid."""
    owned_tenant = "snaptrade:owned-account"
    other_tenant = "snaptrade:other-account"
    existing = _csv_from_rows([
        # These are the exact pre-link/stale-uid shapes the old purge leaked.
        _row("Owned", "", "01/01/2026", "Buy", "AAPL", 1, 100, -100,
             tenant_id=owned_tenant),
        _row("Owned", 999, "01/02/2026", "Sell", "AAPL", 1, 110, 110,
             tenant_id=owned_tenant),
        # Canonical tenant ownership must beat a stale matching user_id.
        _row("Other", 42, "01/03/2026", "Buy", "MSFT", 1, 200, -200,
             tenant_id=other_tenant),
        # Truly pre-v2 rows still use normalized user_id as a narrow
        # fallback (pandas commonly round-trips integer ids as "42.0").
        _row("Legacy", "42.0", "01/04/2026", "Buy", "TSLA", 1, 300, -300),
        _row("Other", 7, "01/05/2026", "Buy", "NVDA", 1, 150, -150,
             tenant_id=other_tenant),
    ])
    monkeypatch.setattr(_upload, "_upload_github_config_ok", lambda: (True, None))
    monkeypatch.setattr(
        "app.models.get_broker_tenants_for_user",
        lambda user_id, include_inactive=False: (
            [{"tenant_id": owned_tenant}]
            if user_id == 42 and include_inactive
            else []
        ),
    )
    monkeypatch.setattr(
        _upload,
        "_get_file_content",
        lambda path: existing if path == HISTORY_PATH else None,
    )
    purged_execution_tenants = []
    monkeypatch.setattr(
        "app.order_executions.purge_order_executions",
        lambda tenant_ids: (
            purged_execution_tenants.append(set(tenant_ids)) or 2
        ),
    )
    committed = {}

    def _commit(path_contents, _message):
        committed.update(dict(path_contents))
        return True, None, "dispatch:123", False

    monkeypatch.setattr(_upload, "_commit_git_paths", _commit)

    ok, err, removed, marker = _upload.purge_user_id_from_seeds(
        42, commit_message="test tenant-scoped account deletion",
    )

    assert ok is True and err is None and marker == "dispatch:123"
    assert removed[HISTORY_PATH] == 3
    assert removed["order_executions"] == 2
    assert purged_execution_tenants == [{owned_tenant}]
    kept = pd.read_csv(
        io.StringIO(committed[HISTORY_PATH]), dtype=str, keep_default_na=False
    )
    assert set(kept["Symbol"]) == {"MSFT", "NVDA"}
    assert set(kept["tenant_id"]) == {other_tenant}


def test_purge_user_deletes_execution_rows_when_seed_tables_are_empty(monkeypatch):
    tenant_id = "snaptrade:execution-only"
    monkeypatch.setattr(_upload, "_upload_github_config_ok", lambda: (True, None))
    monkeypatch.setattr(
        "app.models.get_broker_tenants_for_user",
        lambda user_id, include_inactive=False: (
            [{"tenant_id": tenant_id}]
            if user_id == 42 and include_inactive
            else []
        ),
    )
    monkeypatch.setattr(_upload, "_get_file_content", lambda _path: None)
    seen = []
    monkeypatch.setattr(
        "app.order_executions.purge_order_executions",
        lambda tenant_ids: seen.append(set(tenant_ids)) or 4,
    )

    ok, err, removed, marker = _upload.purge_user_id_from_seeds(
        42, commit_message="delete execution-only user",
    )

    assert ok is True and err is None and marker is None
    assert removed["order_executions"] == 4
    assert seen == [{tenant_id}]


def test_purge_user_fails_closed_when_execution_delete_fails(monkeypatch):
    tenant_id = "snaptrade:execution-delete-fails"
    monkeypatch.setattr(_upload, "_upload_github_config_ok", lambda: (True, None))
    monkeypatch.setattr(
        "app.models.get_broker_tenants_for_user",
        lambda user_id, include_inactive=False: (
            [{"tenant_id": tenant_id}]
            if user_id == 42 and include_inactive
            else []
        ),
    )
    monkeypatch.setattr(_upload, "_get_file_content", lambda _path: None)

    def _fail(_tenant_ids):
        raise RuntimeError("side table unavailable")

    monkeypatch.setattr(
        "app.order_executions.purge_order_executions",
        _fail,
    )

    ok, err, removed, marker = _upload.purge_user_id_from_seeds(
        42, commit_message="delete must fail closed",
    )

    assert ok is False
    assert "Could not purge order_executions" in err
    assert marker is None
    assert "order_executions" not in removed


def test_purge_tenant_ids_drops_only_that_tenant(monkeypatch):
    """CSV-upload undo: drop one manual tenant, leave SnapTrade siblings."""
    stray = "manual:manual:Emmory Investment"
    keep = "snaptrade:emmory-uuid"
    existing = _csv_from_rows([
        _row("Emmory Investment", 9, "01/01/2026", "Buy", "IYW", 1, 100, -100,
             tenant_id=stray),
        _row("Schwab Account", 9, "01/02/2026", "Buy", "AAPL", 1, 110, -110,
             tenant_id=keep),
        _row("Other", 7, "01/03/2026", "Buy", "MSFT", 1, 200, -200,
             tenant_id="snaptrade:other"),
    ])
    monkeypatch.setattr(_upload, "_upload_github_config_ok", lambda: (True, None))
    monkeypatch.setattr(
        _upload,
        "_get_file_content",
        lambda path: existing if path == HISTORY_PATH else None,
    )
    committed = {}

    def _commit(path_contents, _message):
        committed.update(dict(path_contents))
        return True, None, "dispatch:123", False

    monkeypatch.setattr(_upload, "_commit_git_paths", _commit)

    ok, err, removed, marker = _upload.purge_tenant_ids_from_seeds(
        [stray], commit_message="purge stray Emmory Investment",
    )
    assert ok is True and err is None and marker == "dispatch:123"
    assert removed[HISTORY_PATH] == 1
    kept = pd.read_csv(
        io.StringIO(committed[HISTORY_PATH]), dtype=str, keep_default_na=False
    )
    assert set(kept["tenant_id"]) == {keep, "snaptrade:other"}
    assert "Emmory Investment" not in set(kept["Account"])


def _parse(csv_text):
    """Round-trip the merged CSV the way dbt reads it.

    ``user_id`` round-trips as the string ``"9.0"`` (not ``"9"``) because
    pandas reads the column as float — empty/legacy rows force float
    inference. Normalize on read so assertions can compare against the
    canonical integer-string form (``"9"``) regardless of how pandas
    chose to stringify the cell.
    """
    df = pd.read_csv(io.StringIO(csv_text), dtype=str, keep_default_na=False)
    if "user_id" in df.columns:
        df["user_id"] = df["user_id"].astype(str).str.replace(r"\.0$", "", regex=True).str.strip()
    return df


# ---------------------------------------------------------------------------
# Bug 1: legacy tenant_id="" rows must NOT win the dedup over fresh tenant_id
# rows. The new row carries the syncing tenant's id; without this, the
# user's BigQuery filter excludes their own data.
# ---------------------------------------------------------------------------

TENANT_SCHWAB_9437 = "snaptrade:bed78305-a764-4c4d-b4c7-fe59e391f661"
TENANT_SARA_2 = "snaptrade:tenant-sara-2"
TENANT_SARA_9 = "snaptrade:tenant-sara-9"
TENANT_CAMERON = "manual:Cameron Investment"
TENANT_SCHWAB_5989 = "snaptrade:tenant-schwab-5989"
TENANT_SCHWAB_5167 = "snaptrade:tenant-schwab-5167"
TENANT_ALPACA = "snaptrade:tenant-alpaca-paper"


def test_merge_keeps_new_row_when_legacy_empty_user_id_collides(monkeypatch):
    existing = _csv_from_rows([
        _row("Schwab ••••9437", "", "06/11/2025", "Buy to Close",
             "CRWV  250613C00170000", 1, 0.74, -74.0, desc="COREWEAVE 06/13/25 $170 Call"),
        _row("Schwab ••••9437", "", "06/16/2025", "Bank Interest",
             "", "", "", 0.77, desc="BANK INT 051625-061525"),
    ])
    _stub_existing(monkeypatch, existing)

    new_df = pd.DataFrame([
        _row("Schwab ••••9437", 9, "06/11/2025", "Buy to Close",
             "CRWV  250613C00170000", 1, 0.74, -74.0,
             tenant_id=TENANT_SCHWAB_9437,
             desc="COREWEAVE 06/13/25 $170 Call"),
        _row("Schwab ••••9437", 9, "06/16/2025", "Bank Interest",
             "", "", "", 0.77, tenant_id=TENANT_SCHWAB_9437,
             desc="BANK INT 051625-061525"),
    ])

    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Schwab ••••9437", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_SCHWAB_9437,
    )
    out = _parse(out_csv)

    assert len(out) == 2, "dedup should collapse two pairs to two unique trades"
    assert set(out["tenant_id"].tolist()) == {TENANT_SCHWAB_9437}
    assert set(out["Account"].tolist()) == {"Schwab ••••9437"}


def test_merge_adds_brand_new_trades_when_no_collision(monkeypatch):
    """Sanity: rows that aren't already present land cleanly."""
    existing = _csv_from_rows([
        _row("Schwab ••••9437", "", "01/01/2024", "Buy", "AAPL", 10, 100.0, -1000.0),
    ])
    _stub_existing(monkeypatch, existing)

    new_df = pd.DataFrame([
        _row("Schwab ••••9437", 9, "01/02/2024", "Sell", "AAPL", 10, 110.0, 1100.0,
             tenant_id=TENANT_SCHWAB_9437),
    ])

    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Schwab ••••9437", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_SCHWAB_9437,
    )
    out = _parse(out_csv)
    assert len(out) == 2
    # Existing legacy row stays attributed to user_id="" (no key match to
    # rewrite it); new row lands as user_id=9.
    assert sorted(out["Date"].tolist()) == ["01/01/2024", "01/02/2024"]


# ---------------------------------------------------------------------------
# Bug 2: tenancy scope — when two users share an account label, a sync MUST
# leave the other user's rows alone, even on identical trade keys. Account
# labels are allowed to collide per docs/USER_ID_TENANCY.md (parent+child
# scenario); row-level user_id is what the BQ filter trusts.
# ---------------------------------------------------------------------------


def test_merge_does_not_touch_other_users_rows_under_same_account_name(monkeypatch):
    # User 2 has a 'Sara Investment' account with two trades in the seed.
    # User 9 also has a 'Sara Investment' (label collision is legal) and
    # is now syncing two of their own trades.
    existing = _csv_from_rows([
        _row("Sara Investment", 2, "04/17/2026", "Buy", "ASML", 32, 1521.0, -48672.0,
             tenant_id=TENANT_SARA_2),
        _row("Sara Investment", 2, "04/17/2026", "Sell", "UFO", 2100, 50.0, 105000.0,
             tenant_id=TENANT_SARA_2),
        _row("Sara Investment", "", "04/14/2026", "Buy", "CURRENCY_USD", 2.57, "", -2.57),
    ])
    _stub_existing(monkeypatch, existing)

    new_df = pd.DataFrame([
        _row("Sara Investment", 9, "04/17/2026", "Buy", "ASML", 32, 1521.0, -48672.0,
             tenant_id=TENANT_SARA_9),
        _row("Sara Investment", 9, "05/01/2026", "Buy", "MSFT", 5, 400.0, -2000.0,
             tenant_id=TENANT_SARA_9),
    ])

    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Sara Investment", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_SARA_9,
    )
    out = _parse(out_csv)

    tenant2_rows = out[out["tenant_id"] == TENANT_SARA_2]
    tenant9_rows = out[out["tenant_id"] == TENANT_SARA_9]
    legacy_rows = out[out["tenant_id"] == ""]

    assert len(tenant2_rows) == 2
    assert set(zip(tenant2_rows["Date"], tenant2_rows["Symbol"])) == {
        ("04/17/2026", "ASML"),
        ("04/17/2026", "UFO"),
    }

    assert len(tenant9_rows) == 2
    assert set(zip(tenant9_rows["Date"], tenant9_rows["Symbol"])) == {
        ("04/17/2026", "ASML"),
        ("05/01/2026", "MSFT"),
    }

    assert len(legacy_rows) == 1


def test_merge_legacy_row_is_reclaimed_only_by_matching_user(monkeypatch):
    """Two users syncing the same legacy row don't both get to claim it.

    Only the syncing user's rows + truly unowned legacy rows are in the
    dedup window, so user 9's sync can re-tag a user_id="" row, but a
    later user 2 sync into a different account cannot reach across.
    """
    existing = _csv_from_rows([
        _row("Schwab ••••9437", "", "06/11/2025", "Buy", "CRWV", 1, 170.0, -170.0),
    ])
    _stub_existing(monkeypatch, existing)

    # User 9 syncs a different account ('Schwab ••••5167') with a
    # coincidentally identical trade key. The legacy row above is for a
    # DIFFERENT account label — account_mask excludes it from the dedup
    # window, so it survives untouched.
    new_df = pd.DataFrame([
        _row("Schwab ••••5167", 9, "06/11/2025", "Buy", "CRWV", 1, 170.0, -170.0,
             tenant_id=TENANT_SCHWAB_5167),
    ])

    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Schwab ••••5167", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_SCHWAB_5167,
    )
    out = _parse(out_csv)
    assert len(out) == 2
    legacy = out[(out["tenant_id"] == "") & (out["Account"] == "Schwab ••••9437")]
    fresh = out[(out["tenant_id"] == TENANT_SCHWAB_5167) & (out["Account"] == "Schwab ••••5167")]
    assert len(legacy) == 1, "legacy row in a different account is not in scope"
    assert len(fresh) == 1


# ---------------------------------------------------------------------------
# Re-syncing the same data must be idempotent — clicking "Sync now" twice
# in a row should not double-count trades or leave the file thrashing.
# ---------------------------------------------------------------------------


def test_merge_is_idempotent_for_repeated_sync(monkeypatch):
    existing = _csv_from_rows([
        _row("Schwab ••••9437", 9, "06/11/2025", "Buy", "CRWV", 1, 170.0, -170.0,
             tenant_id=TENANT_SCHWAB_9437),
        _row("Schwab ••••9437", 9, "06/12/2025", "Sell", "CRWV", 1, 175.0, 175.0,
             tenant_id=TENANT_SCHWAB_9437),
    ])
    _stub_existing(monkeypatch, existing)

    new_df = pd.DataFrame([
        _row("Schwab ••••9437", 9, "06/11/2025", "Buy", "CRWV", 1, 170.0, -170.0,
             tenant_id=TENANT_SCHWAB_9437),
        _row("Schwab ••••9437", 9, "06/12/2025", "Sell", "CRWV", 1, 175.0, 175.0,
             tenant_id=TENANT_SCHWAB_9437),
    ])

    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Schwab ••••9437", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_SCHWAB_9437,
    )
    out = _parse(out_csv)
    assert len(out) == 2
    assert set(out["tenant_id"].tolist()) == {TENANT_SCHWAB_9437}


# ---------------------------------------------------------------------------
# Bug (Jul 2026): the SAME fill reported by SnapTrade's real-time recent_orders
# feed and its slower activities feed differ ONLY in Description text (orders
# "FB Financial Corp" vs activities "FB FINL CORP"; option orders "…BUY FILL"
# vs Alpaca activities "…BUY PARTIAL_FILL"). They land in DIFFERENT sync
# cycles, so the strict-key dedup (which includes Description) keeps both and
# the warehouse test stg_history_no_duplicate_fills_per_tenant (grain excludes
# description) trips. The main merge path must run the cross-source pass over
# the combined existing+new frame, not just in the empty-seed branches.
# ---------------------------------------------------------------------------


def test_cross_source_dupe_collapses_across_sync_cycles(monkeypatch):
    """Cycle 1 wrote the orders-source row; cycle 2 brings the activities-source
    row for the SAME fill (same Date/Action/Symbol/Quantity/Price, different
    Description). Exactly one row must survive, keeping the richer description."""
    existing = _csv_from_rows([
        _row("Schwab Account", 9, "07/08/2026", "Buy", "FBK", 300, 55.95, -16785.0,
             tenant_id=TENANT_SCHWAB_9437, desc="FB Financial Corp"),
    ])
    _stub_existing(monkeypatch, existing)

    new_df = pd.DataFrame([
        _row("Schwab Account", 9, "07/08/2026", "Buy", "FBK", 300, 55.95, -16785.0,
             tenant_id=TENANT_SCHWAB_9437, desc="FB FINL CORP"),
    ])

    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Schwab Account", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_SCHWAB_9437,
    )
    out = _parse(out_csv)
    fbk = out[out["Symbol"] == "FBK"]
    assert len(fbk) == 1, out.to_dict("records")
    # richer (longer) description wins
    assert fbk.iloc[0]["Description"] == "FB Financial Corp"


def test_cross_source_option_fill_vs_partial_fill_collapses(monkeypatch):
    """Alpaca's activities feed reports one option fill as two records —
    "BUY FILL" and "BUY PARTIAL_FILL" — same grain, different description.
    Must collapse to a single row (this is the exact UAL 145C prod dupe)."""
    existing = _csv_from_rows([
        _row("Alpaca Paper Account", 20, "07/08/2026", "Buy to Open",
             "UAL   260717C00145000", 1, 0.96, -0.96,
             tenant_id=TENANT_ALPACA, desc="UAL260717C00145000 BUY FILL at 0.96"),
    ])
    _stub_existing(monkeypatch, existing)

    new_df = pd.DataFrame([
        _row("Alpaca Paper Account", 20, "07/08/2026", "Buy to Open",
             "UAL   260717C00145000", 1, 0.96, -0.96,
             tenant_id=TENANT_ALPACA, desc="UAL260717C00145000 BUY PARTIAL_FILL at 0.96"),
    ])

    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Alpaca Paper Account", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_ALPACA,
    )
    out = _parse(out_csv)
    assert len(out[out["Symbol"] == "UAL   260717C00145000"]) == 1, out.to_dict("records")


def test_distinct_option_fills_different_price_are_kept(monkeypatch):
    """Guardrail: two genuinely different fills (different Price) of the same
    contract on the same day must NOT be collapsed by the cross-source pass —
    Price is part of the identity key."""
    existing = _csv_from_rows([
        _row("Alpaca Paper Account", 20, "07/08/2026", "Sell to Open",
             "UAL   260717C00140000", 1, 1.15, 1.15,
             tenant_id=TENANT_ALPACA, desc="STO 1.15"),
    ])
    _stub_existing(monkeypatch, existing)

    new_df = pd.DataFrame([
        _row("Alpaca Paper Account", 20, "07/08/2026", "Sell to Open",
             "UAL   260717C00140000", 1, 1.25, 1.25,
             tenant_id=TENANT_ALPACA, desc="STO 1.25"),
    ])

    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Alpaca Paper Account", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_ALPACA,
    )
    out = _parse(out_csv)
    assert len(out[out["Symbol"] == "UAL   260717C00140000"]) == 2, out.to_dict("records")


def test_cross_source_never_collapses_blank_symbol_events(monkeypatch):
    """Non-fill events (Expired, fees, dividends) land with a BLANK Symbol
    and/or Price and are distinguished ONLY by Description/Amount. The
    cross-source pass drops Description AND Amount from its key, so it MUST
    skip these — else four different expired contracts on one day (all
    Symbol="", Price="", Qty=1) would fuse into one. This is the exact prod
    shape at trade_history.csv:2180-2183 (CRWV/QBTS/RKLB expiries)."""
    existing = _csv_from_rows([
        _row("Schwab Account", 9, "03/16/2026", "Expired", "", 1, "", 0.0,
             tenant_id=TENANT_SCHWAB_9437, desc="CALL COREWEAVE INC $85 EXP 03/13/26"),
        _row("Schwab Account", 9, "03/16/2026", "Expired", "", 1, "", 0.0,
             tenant_id=TENANT_SCHWAB_9437, desc="CALL D-WAVE QUANTUM INC $19.5 EXP 03/13/26"),
        _row("Schwab Account", 9, "03/16/2026", "Expired", "", 1, "", 0.0,
             tenant_id=TENANT_SCHWAB_9437, desc="CALL ROCKET LAB CORP $72 EXP 03/13/26"),
    ])
    _stub_existing(monkeypatch, existing)

    # Re-sync brings the same three expiries again (idempotent). Strict pass
    # collapses the exact re-lands; the cross-source pass must NOT further
    # fuse the three distinct contracts.
    new_df = pd.DataFrame([
        _row("Schwab Account", 9, "03/16/2026", "Expired", "", 1, "", 0.0,
             tenant_id=TENANT_SCHWAB_9437, desc="CALL COREWEAVE INC $85 EXP 03/13/26"),
        _row("Schwab Account", 9, "03/16/2026", "Expired", "", 1, "", 0.0,
             tenant_id=TENANT_SCHWAB_9437, desc="CALL D-WAVE QUANTUM INC $19.5 EXP 03/13/26"),
        _row("Schwab Account", 9, "03/16/2026", "Expired", "", 1, "", 0.0,
             tenant_id=TENANT_SCHWAB_9437, desc="CALL ROCKET LAB CORP $72 EXP 03/13/26"),
    ])

    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Schwab Account", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_SCHWAB_9437,
    )
    out = _parse(out_csv)
    expired = out[out["Action"] == "Expired"]
    assert len(expired) == 3, expired.to_dict("records")
    assert set(expired["Description"]) == {
        "CALL COREWEAVE INC $85 EXP 03/13/26",
        "CALL D-WAVE QUANTUM INC $19.5 EXP 03/13/26",
        "CALL ROCKET LAB CORP $72 EXP 03/13/26",
    }


def test_cross_source_never_collapses_blank_symbol_fees(monkeypatch):
    """ADR/regulatory fee lines: Symbol="" and Price="", distinct Amounts —
    two may even share Amount. Must all survive (prod shape :5524-5527)."""
    existing = _csv_from_rows([
        _row("Alpaca Paper Account", 20, "06/25/2026", "ADR Mgmt Fee", "", "", "", -0.11,
             tenant_id=TENANT_ALPACA, desc="ORF fee for proceed of 4 contracts"),
        _row("Alpaca Paper Account", 20, "06/25/2026", "ADR Mgmt Fee", "", "", "", -0.01,
             tenant_id=TENANT_ALPACA, desc="OPT TAF fee for proceed of 2 contracts"),
        _row("Alpaca Paper Account", 20, "06/25/2026", "ADR Mgmt Fee", "", "", "", -0.01,
             tenant_id=TENANT_ALPACA, desc="CAT fee for proceed of 4 trades"),
        _row("Alpaca Paper Account", 20, "06/25/2026", "ADR Mgmt Fee", "", "", "", -0.02,
             tenant_id=TENANT_ALPACA, desc="OCC Clearing Fee"),
    ])
    _stub_existing(monkeypatch, existing)
    # Idempotent re-sync of the same four fee lines.
    new_df = pd.DataFrame([
        _row("Alpaca Paper Account", 20, "06/25/2026", "ADR Mgmt Fee", "", "", "", -0.11,
             tenant_id=TENANT_ALPACA, desc="ORF fee for proceed of 4 contracts"),
        _row("Alpaca Paper Account", 20, "06/25/2026", "ADR Mgmt Fee", "", "", "", -0.01,
             tenant_id=TENANT_ALPACA, desc="OPT TAF fee for proceed of 2 contracts"),
        _row("Alpaca Paper Account", 20, "06/25/2026", "ADR Mgmt Fee", "", "", "", -0.01,
             tenant_id=TENANT_ALPACA, desc="CAT fee for proceed of 4 trades"),
        _row("Alpaca Paper Account", 20, "06/25/2026", "ADR Mgmt Fee", "", "", "", -0.02,
             tenant_id=TENANT_ALPACA, desc="OCC Clearing Fee"),
    ])

    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Alpaca Paper Account", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_ALPACA,
    )
    out = _parse(out_csv)
    assert len(out[out["Action"] == "ADR Mgmt Fee"]) == 4, out.to_dict("records")


# ---------------------------------------------------------------------------
# Defensive: when no user_id is plumbed through (legacy callers, tests),
# the merge falls back to the unscoped behavior. Pinning so the fallback
# stays explicit and future refactors don't drop the kwarg silently.
# ---------------------------------------------------------------------------


def test_merge_without_tenant_id_falls_back_to_account_only_scope(monkeypatch):
    existing = _csv_from_rows([
        _row("Schwab ••••9437", 2, "06/11/2025", "Buy", "CRWV", 1, 170.0, -170.0),
    ])
    _stub_existing(monkeypatch, existing)

    new_df = pd.DataFrame([
        _row("Schwab ••••9437", 9, "06/12/2025", "Sell", "CRWV", 1, 175.0, 175.0),
    ])

    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Schwab ••••9437", new_df, HISTORY_SEED_COLUMNS,
    )
    out = _parse(out_csv)
    # Without tenant_id scoping, both rows survive (no key collision); this
    # asserts the fallback path doesn't crash and still de-dups correctly.
    assert len(out) == 2


# ---------------------------------------------------------------------------
# Bug A (commit 3f4aecb): a transient GitHub fetch failure used to fall
# through to "treat existing seed as empty and write only the new account's
# rows", silently destroying every other tenant's history. Sara Investment's
# 408-row sync wiped 10,446 rows belonging to four other accounts and three
# other users. The merge MUST refuse to run unless the existing seed was
# definitively absent (HTTP 404).
# ---------------------------------------------------------------------------


def test_merge_raises_when_existing_fetch_blips_5xx(monkeypatch):
    """A 503 from GitHub must NOT be interpreted as 'no existing data'."""
    def _boom(path):
        raise _upload.SeedFetchError("HTTP 503 from GitHub")
    monkeypatch.setattr(_upload, "_get_file_content", _boom)

    new_df = pd.DataFrame([
        _row("Sara Investment", 9, "05/01/2026", "Buy", "AAPL", 1, 100.0, -100.0,
             tenant_id=TENANT_SARA_9),
    ])
    with pytest.raises(_upload.SeedFetchError):
        _upload._merge_seed_with_existing(
            HISTORY_PATH, "Sara Investment", new_df, HISTORY_SEED_COLUMNS,
            tenant_id=TENANT_SARA_9,
        )


def test_merge_treats_true_404_as_empty_seed(monkeypatch):
    """A real 404 (file does not exist yet) is the only safe overwrite signal."""
    monkeypatch.setattr(_upload, "_get_file_content", lambda path: None)

    new_df = pd.DataFrame([
        _row("Sara Investment", 9, "05/01/2026", "Buy", "AAPL", 1, 100.0, -100.0,
             tenant_id=TENANT_SARA_9),
    ])
    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Sara Investment", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_SARA_9,
    )
    out = _parse(out_csv)
    assert len(out) == 1
    assert out["Account"].tolist() == ["Sara Investment"]
    assert out["tenant_id"].tolist() == [TENANT_SARA_9]


def test_merge_refuses_to_overwrite_when_existing_unparseable(monkeypatch):
    """Garbage in the seed file must abort, not blank out other tenants."""
    monkeypatch.setattr(
        _upload, "_get_file_content",
        lambda path: "this,is,not,a,valid\nheader\x00row\nwith,bad,bytes",
    )
    new_df = pd.DataFrame([
        _row("Sara Investment", 9, "05/01/2026", "Buy", "AAPL", 1, 100.0, -100.0,
             tenant_id=TENANT_SARA_9),
    ])
    # Either parse raises or the no-Account-column branch raises. Both
    # land in SeedFetchError; either way the merge refuses to overwrite.
    with pytest.raises(_upload.SeedFetchError):
        _upload._merge_seed_with_existing(
            HISTORY_PATH, "Sara Investment", new_df, HISTORY_SEED_COLUMNS,
            tenant_id=TENANT_SARA_9,
        )


# ---------------------------------------------------------------------------
# Bug B (commit 05c5ae5): re-sync must replace existing tenant rows even when
# legacy rows in the same file force pandas float coercion on other columns.
# ---------------------------------------------------------------------------


def test_merge_dedupes_against_existing_user_rows_with_float_string_uid(monkeypatch):
    """Re-syncing must REPLACE existing user_9 rows even when pandas
    stringified them as '9.0' due to NaN-induced float coercion in the CSV."""
    # Force pandas to read user_id as float by mixing a NaN row in.
    existing = _csv_from_rows([
        _row("Cameron Investment", 9, "01/01/2025", "Buy", "AAPL", 10, 100.0, -1000.0,
             tenant_id=TENANT_CAMERON),
        _row("Cameron Investment", 9, "01/02/2025", "Sell", "AAPL", 10, 110.0, 1100.0,
             tenant_id=TENANT_CAMERON),
        _row("Schwab Account", "", "01/01/2024", "Buy", "MSFT", 5, 300.0, -1500.0),
    ])
    _stub_existing(monkeypatch, existing)

    new_df = pd.DataFrame([
        _row("Cameron Investment", 9, "01/01/2025", "Buy", "AAPL", 10, 100.0, -1000.0,
             tenant_id=TENANT_CAMERON),
        _row("Cameron Investment", 9, "01/02/2025", "Sell", "AAPL", 10, 110.0, 1100.0,
             tenant_id=TENANT_CAMERON),
    ])

    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Cameron Investment", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_CAMERON,
    )
    out = _parse(out_csv)

    cam = out[out["Account"] == "Cameron Investment"]
    # The two existing user_9 rows MUST dedup against the two new user_9
    # rows. Without the user_id normalization they end up in other_df and
    # we'd see 4 Cameron Investment rows (the production doubling bug).
    assert len(cam) == 2, (
        f"expected 2 Cameron rows after re-sync (dedup), got {len(cam)}: "
        f"{cam.to_dict('records')}"
    )
    assert set(cam["tenant_id"].tolist()) == {TENANT_CAMERON}
    # Other-account legacy row stays untouched.
    other = out[out["Account"] == "Schwab Account"]
    assert len(other) == 1


def test_merge_full_resync_does_not_double_count_after_three_runs(monkeypatch):
    """Run the same sync three times; row count must stay constant."""
    sync_rows = [
        _row("Cameron Investment", 9, "01/01/2025", "Buy", "AAPL", 10, 100.0, -1000.0,
             tenant_id=TENANT_CAMERON),
        _row("Cameron Investment", 9, "01/02/2025", "Sell", "AAPL", 10, 110.0, 1100.0,
             tenant_id=TENANT_CAMERON),
        _row("Cameron Investment", 9, "01/03/2025", "Buy", "MSFT", 5, 400.0, -2000.0,
             tenant_id=TENANT_CAMERON),
    ]
    # Force float-typed user_id column.
    base_with_legacy = _csv_from_rows(sync_rows + [
        _row("Schwab Account", "", "12/31/2023", "Buy", "TSLA", 1, 200.0, -200.0),
    ])
    state = {"csv": base_with_legacy}
    monkeypatch.setattr(_upload, "_get_file_content", lambda path: state["csv"])

    for _ in range(3):
        out_csv = _upload._merge_seed_with_existing(
            HISTORY_PATH, "Cameron Investment",
            pd.DataFrame(sync_rows), HISTORY_SEED_COLUMNS,
            tenant_id=TENANT_CAMERON,
        )
        state["csv"] = out_csv

    final = _parse(state["csv"])
    cam = final[final["Account"] == "Cameron Investment"]
    assert len(cam) == 3, (
        f"three identical re-syncs must remain 3 rows, got {len(cam)}: "
        f"{cam.to_dict('records')}"
    )
    other = final[final["Account"] == "Schwab Account"]
    assert len(other) == 1


def test_normalize_uid_collapses_known_pandas_string_forms():
    """Direct unit test for the helper that fixes Bug B."""
    n = _upload._normalize_uid
    assert n(9) == "9"
    assert n("9") == "9"
    assert n("9.0") == "9"
    assert n(" 9 ") == "9"
    assert n("9.0 ") == "9"
    assert n("") == ""
    assert n("nan") == ""
    assert n("None") == ""
    assert n(None) == ""
    assert n(float("nan")) == ""


# ---------------------------------------------------------------------------
# Bug C (May 2026, /position/BE Sara Investment): production showed
# ``user_id=7, account='Schwab ••••5989'`` with 213 rows in stg_history but
# only 158 unique trades — 55 dupes that the existing dedup did not catch.
# Sample seed rows:
#   ...11/14/2024,Buy,CURRENCY_USD,USD currency,26.44,,,-26.44   (5 copies)
#   ...12/04/2024,Buy,CURRENCY_USD,USD currency,26.990000000000002,,,
#                                              -26.990000000000002  (3 copies)
#   ...12/04/2024,Buy,CURRENCY_USD,USD currency,27.000000000000004,,,
#                                              -27.000000000000004  (1 copy)
# Same trade, different float-precision serializations across sync runs. The
# old dedup ran ``astype(str)`` on the Amount column, so ``"26.99"`` and
# ``"26.990000000000002"`` were treated as different rows and both survived.
# The fix canonicalizes numeric cells via ``_canonicalize_seed_cell`` before
# the dedup. Without the fix these tests fail; with it they pass.
# ---------------------------------------------------------------------------


def test_merge_dedupes_against_float_precision_drift_in_amount(monkeypatch):
    """Same trade re-landing with a JSON-round-trip float precision artifact
    (``26.99`` → ``26.990000000000002``) must collapse to a single row."""
    existing = _csv_from_rows([
        _row("Schwab ••••5989", 7, "12/04/2024", "Buy", "CURRENCY_USD",
             26.99, "", -26.99, tenant_id=TENANT_SCHWAB_5989, desc="USD currency"),
    ])
    _stub_existing(monkeypatch, existing)

    new_df = pd.DataFrame([
        _row("Schwab ••••5989", 7, "12/04/2024", "Buy", "CURRENCY_USD",
             26.990000000000002, "", -26.990000000000002,
             tenant_id=TENANT_SCHWAB_5989, desc="USD currency"),
    ])

    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Schwab ••••5989", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_SCHWAB_5989,
    )
    out = _parse(out_csv)
    assert len(out) == 1, (
        f"float precision drift must dedup; got {len(out)} rows: "
        f"{out.to_dict('records')}"
    )


def test_merge_dedupes_against_int_vs_float_seed_cells(monkeypatch):
    """Existing seed has ``Quantity=40`` (int), new sync has ``40.0`` (float).
    Same trade — must dedup to one row regardless of which side is which."""
    existing = _csv_from_rows([
        # Force int-shaped values into the seed so pandas reads them as ints
        # in the int column it can. We pass plain ints by side-stepping _row's
        # float coercion: mimic a hand-edited seed with bare int strings.
    ])
    int_seed_csv = (
        "Account,user_id,tenant_id,Date,Action,Symbol,Description,Quantity,Price,fees_and_comm,Amount\n"
        "Schwab ••••5989,7,,11/14/2024,Sell to Open,CFLT  241220C00030000,"
        "CONFLUENT INC 12/20/2024 $30 Call,40,1.15,,4600\n"
    )
    _stub_existing(monkeypatch, int_seed_csv)

    new_df = pd.DataFrame([
        _row("Schwab ••••5989", 7, "11/14/2024", "Sell to Open",
             "CFLT  241220C00030000", 40.0, 1.15, 4600.0,
             tenant_id=TENANT_SCHWAB_5989,
             desc="CONFLUENT INC 12/20/2024 $30 Call"),
    ])

    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Schwab ••••5989", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_SCHWAB_5989,
    )
    out = _parse(out_csv)
    assert len(out) == 1, (
        f"int-vs-float same-value cells must dedup; got {len(out)} rows: "
        f"{out.to_dict('records')}"
    )


def test_merge_collapses_byte_identical_quintuple_landing(monkeypatch):
    """The production seed has 5 byte-identical copies of the same option
    fill (CFLT 11/14/2024 Sell to Open). A single new sync of that trade
    must collapse all 5 + the new row down to one row, regardless of how
    they got there. Stronger than the existing 3-cycle resync test because
    it starts from a *seed already poisoned by historical dupes* — exactly
    the recovery state we'll be in after Phase 2 cleans the file."""
    existing_csv = (
        "Account,user_id,tenant_id,Date,Action,Symbol,Description,Quantity,Price,fees_and_comm,Amount\n"
        + ("Schwab ••••5989,7.0,,11/14/2024,Sell to Open,CFLT  241220C00030000,"
           "CONFLUENT INC 12/20/2024 $30 Call,40.0,1.15,,4600.0\n" * 5)
    )
    _stub_existing(monkeypatch, existing_csv)

    new_df = pd.DataFrame([
        _row("Schwab ••••5989", 7, "11/14/2024", "Sell to Open",
             "CFLT  241220C00030000", 40.0, 1.15, 4600.0,
             tenant_id=TENANT_SCHWAB_5989,
             desc="CONFLUENT INC 12/20/2024 $30 Call"),
    ])

    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Schwab ••••5989", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_SCHWAB_5989,
    )
    out = _parse(out_csv)
    assert len(out) == 1, (
        f"5 byte-identical legacy rows + 1 new sync row must collapse to 1, "
        f"got {len(out)}"
    )


def test_dedup_collapses_drift_within_new_df_even_when_existing_empty(monkeypatch):
    """Schwab's transactions API can return the SAME fill twice in a single
    sync response with float-text drift (``100`` vs ``100.0``,
    ``-7660`` vs ``-7660.0``). The old merge had three early-return paths
    that bypassed dedup entirely when the existing seed scope was empty:

      1. ``existing_content is None`` (HTTP 404 from GitHub Contents API)
      2. ``existing_content`` is whitespace-only (manually truncated)
      3. ``existing_df.empty`` (file exists but has only a header)

    AND a fourth subtle path inside the HISTORY_PATH branch:

      4. ``existing_account_df.empty`` — when the syncing user has no
         prior rows for this account (freshly-linked account, no legacy
         user_id="" rows for this account label, all existing rows owned
         by other tenants)

    All four paths shipped the broker's drift dupes verbatim. Bug
    landed May 2026 in commit ``cafc0713`` (Sara Investment ASTS x2 —
    both ``100`` and ``100.0`` forms ended up in
    ``dbt/seeds/trade_history.csv`` and tripped the warehouse-side
    ``stg_history_no_duplicate_fills_per_tenant`` test). The fix
    factors dedup into ``_dedup_history_rows`` and runs it on every
    HISTORY merge regardless of whether the existing scope is empty.

    Each parametrized scenario must collapse the broker's two fills
    into one canonical row. Last-write-wins picks the second form.
    """
    new_with_drift = pd.DataFrame([
        _row("Sara Investment", 9, "05/11/2026", "Buy", "ASTS", 100.0, 76.6, -7660.0,
             tenant_id=TENANT_SARA_9, desc="ASTS"),
        _row("Sara Investment", 9, "05/11/2026", "Buy", "ASTS", 100, 76.6, -7660,
             tenant_id=TENANT_SARA_9, desc="ASTS"),
    ])

    # Path 1: file does not exist (404).
    monkeypatch.setattr(_upload, "_get_file_content", lambda path: None)
    out = _parse(_upload._merge_seed_with_existing(
        HISTORY_PATH, "Sara Investment", new_with_drift.copy(),
        HISTORY_SEED_COLUMNS, tenant_id=TENANT_SARA_9,
    ))
    assert len(out) == 1, f"Path 1 (404) failed to dedup, got {len(out)} rows"

    # Path 2: file exists but content is whitespace-only.
    monkeypatch.setattr(_upload, "_get_file_content", lambda path: "   ")
    out = _parse(_upload._merge_seed_with_existing(
        HISTORY_PATH, "Sara Investment", new_with_drift.copy(),
        HISTORY_SEED_COLUMNS, tenant_id=TENANT_SARA_9,
    ))
    assert len(out) == 1, f"Path 2 (empty file) failed to dedup, got {len(out)} rows"

    # Path 3: parsed CSV is empty (header only, no rows).
    _stub_existing(monkeypatch, ",".join(HISTORY_SEED_COLUMNS) + "\n")
    out = _parse(_upload._merge_seed_with_existing(
        HISTORY_PATH, "Sara Investment", new_with_drift.copy(),
        HISTORY_SEED_COLUMNS, tenant_id=TENANT_SARA_9,
    ))
    assert len(out) == 1, f"Path 3 (header-only) failed to dedup, got {len(out)} rows"

    # Path 4: existing has rows BUT none for the syncing tenant under this
    # account label (all existing rows belong to a different tenant).
    _stub_existing(monkeypatch, _csv_from_rows([
        _row("Sara Investment", 2, "01/01/2025", "Buy", "SPY", 1, 500, -500,
             tenant_id=TENANT_SARA_2, desc="SPY ETF"),
    ]))
    out = _parse(_upload._merge_seed_with_existing(
        HISTORY_PATH, "Sara Investment", new_with_drift.copy(),
        HISTORY_SEED_COLUMNS, tenant_id=TENANT_SARA_9,
    ))
    asts = out.loc[out["Symbol"] == "ASTS"]
    assert len(asts) == 1, (
        f"Path 4 (other-tenant only, syncing user empty scope) failed to "
        f"dedup, got {len(asts)} ASTS rows: {asts.to_dict('records')}"
    )
    # Other tenant's row preserved.
    assert (out["Symbol"] == "SPY").sum() == 1, "other tenant's SPY row was dropped"


def test_dedup_helper_is_idempotent_and_preserves_distinct_trades():
    """``_dedup_history_rows`` must be a true idempotent dedup — running
    it twice gives the same result, and it never collapses rows that
    represent genuinely distinct trades (different symbols, different
    dates, or the same shape on different days).
    """
    df = pd.DataFrame([
        _row("A", 1, "01/01/2025", "Buy", "SPY", 1, 500, -500),
        _row("A", 1, "01/02/2025", "Buy", "SPY", 1, 500, -500),  # different date — distinct
        _row("A", 1, "01/01/2025", "Buy", "QQQ", 1, 500, -500),  # different symbol — distinct
        _row("A", 1, "01/01/2025", "Buy", "SPY", 1, 500, -500),  # exact dupe of row 0
    ])
    once = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    twice = _upload._dedup_history_rows(once, HISTORY_SEED_COLUMNS)
    assert len(once) == 3, f"expected 3 distinct trades, got {len(once)}"
    assert len(twice) == len(once), "dedup must be idempotent"
    syms = sorted(once["Symbol"].tolist())
    assert syms == ["QQQ", "SPY", "SPY"], f"unexpected symbol set: {syms}"


def test_canonicalize_seed_cell_collapses_known_drift_forms():
    """Direct unit test for the helper that fixes Bug C."""
    c = _upload._canonicalize_seed_cell
    # Float precision drift collapses to the same canonical form.
    assert c(26.99) == c(26.990000000000002) == "26.99"
    assert c(-16.189999999999998) == c(-16.19) == "-16.19"
    assert c(27.000000000000004) == c(27.0) == c(27) == "27"
    # Int-vs-float collapses.
    assert c(40) == c(40.0) == c("40") == c("40.0") == c("40.000000") == "40"
    # Empty-ish stays empty.
    assert c("") == ""
    assert c(None) == ""
    assert c("nan") == ""
    assert c(float("nan")) == ""
    # Negative zero collapses to zero (CSV serializers sometimes emit -0.0).
    assert c(-0.0) == "0"
    assert c("-0") == "0"
    # Non-numeric strings pass through unchanged (Date / Description / Action).
    assert c("Buy to Close") == "Buy to Close"
    assert c("CFLT  241220C00030000") == "CFLT  241220C00030000"
    assert c(" 11/14/2024 ") == "11/14/2024"
    # Schwab CSV currency formatting keys with SnapTrade's bare float.
    assert c("$1,150.00") == c(1150) == "1150"
    assert c("($26.99)") == c(-26.99) == "-26.99"
    # Minus-then-dollar (Schwab debit) — leading-only ``$`` strip missed these
    # (run 33141412571: Price parsed, Amount stayed 0 → option 100x test).
    assert c("-$4,600.00") == c(-4600) == "-4600"
    assert c("$-4,600.00") == c(-4600) == "-4600"
    # Schwab CSV blank sentinels (Quantity/Price on coupons / expiries).
    assert c("--") == c("N/A") == c("#N/A") == ""


def test_canonicalize_date_mdy_zero_pads_and_accepts_iso():
    """CSV ``5/14/2024`` and SnapTrade ``05/14/2024`` must be one key."""
    d = _upload._canonicalize_date_mdy
    assert d("5/14/2024") == d("05/14/2024") == "05/14/2024"
    assert d("8/5/2026") == d("08/05/2026") == "08/05/2026"
    assert d("2024-05-14") == "05/14/2024"
    assert d("2024-05-14 00:00:00") == "05/14/2024"
    assert d("05/14/2024 00:00:00") == "05/14/2024"
    assert d("2024/05/14") == "05/14/2024"
    assert d("5/14/24") == "05/14/2024"
    assert d("1/20/23") == "01/20/2023"
    assert d("11/18/22") == "11/18/2022"
    assert d("05/14/2024 as of 08:30 PM") == "05/14/2024"
    assert d("10/02/2026 as of 10/01/2026") == "10/01/2026"
    assert d("") == ""
    assert d(None) == ""


def test_dedup_collapses_csv_unpadded_date_vs_snaptrade_padded():
    """Run 33132317666: Schwab CSV Date ``5/14/2024`` + SnapTrade
    ``05/14/2024`` parsed to the same trade_date in stg_history and
    tripped stg_history_no_duplicate_fills_per_tenant (153 groups)
    because the merge key compared the raw strings."""
    df = pd.DataFrame([
        _row("Emmory", 9, "05/14/2024", "Buy", "IYW",
             20, 131.96, -2639.2,
             tenant_id="snaptrade:emmory",
             desc="ISHARES US TECHNOLOGY ETF"),
        _row("Emmory", 9, "5/14/2024", "Buy", "IYW",
             20, 131.96, -2639.2,
             tenant_id="snaptrade:emmory",
             desc="IYW"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 1, f"padded vs unpadded Date must collapse, got {len(out)}"
    assert str(out.iloc[0]["Description"]) == "ISHARES US TECHNOLOGY ETF"


def test_dedup_collapses_csv_qualified_dividend_vs_snaptrade_cash_dividend():
    """Run 33139304912: date-padding repair dropped 0 of 11219 raw rows.
    Schwab CSV writes ``Qualified Dividend``; SnapTrade type=DIVIDEND
    writes ``Cash Dividend``. stg_history maps both to ``dividend``, so
    the warehouse test saw 153 groups. Price is blank (not a fill), so
    the cross-source pass must not be the only path that collapses them.
    """
    df = pd.DataFrame([
        _row("Emmory", 9, "05/14/2024", "Cash Dividend", "JEPI",
             "", "", 42.50,
             tenant_id="snaptrade:emmory",
             desc="JPMorgan Equity Premium Income ETF"),
        _row("Emmory", 9, "5/14/2024", "Qualified Dividend", "JEPI",
             "", "", 42.50,
             tenant_id="snaptrade:emmory",
             desc="JEPI"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 1, f"dividend action aliases must collapse, got {len(out)}"
    assert str(out.iloc[0]["Description"]) == "JPMorgan Equity Premium Income ETF"


def test_dedup_collapses_csv_funds_received_vs_snaptrade_deposit():
    df = pd.DataFrame([
        _row("Emmory", 9, "01/06/2025", "Deposit", "",
             "", "", 1000.0,
             tenant_id="snaptrade:emmory",
             desc="FUNDS RECEIVED"),
        _row("Emmory", 9, "1/6/2025", "Funds Received", "",
             "", "", 1000.0,
             tenant_id="snaptrade:emmory",
             desc="FUNDS RECEIVED"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 1, f"Funds Received vs Deposit must collapse, got {len(out)}"


def test_dedup_collapses_csv_journal_vs_snaptrade_deposit():
    df = pd.DataFrame([
        _row("Emmory", 9, "01/06/2025", "Deposit", "",
             "", "", 500.0,
             tenant_id="snaptrade:emmory", desc="JOURNAL FRM ...852"),
        _row("Emmory", 9, "1/6/2025", "Journal", "",
             "", "", 500.0,
             tenant_id="snaptrade:emmory", desc="JOURNAL FRM ...852"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 1, f"Journal vs Deposit must collapse, got {len(out)}"


def test_dedup_keeps_distinct_funds_received_of_different_amounts():
    df = pd.DataFrame([
        _row("Emmory", 9, "07/10/2025", "Funds Received", "",
             "", "", 1000.0, tenant_id="snaptrade:emmory", desc="FUNDS RECEIVED"),
        _row("Emmory", 9, "07/10/2025", "Funds Received", "",
             "", "", 5000.0, tenant_id="snaptrade:emmory", desc="FUNDS RECEIVED"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 2, "same-day deposits of different amounts stay distinct"


def test_normalize_history_action_maps_schwab_csv_cash_ins():
    assert _upload._normalize_history_action("Funds Received") == "cash_transfer"
    assert _upload._normalize_history_action("MoneyLink Transfer") == "cash_transfer"
    assert _upload._normalize_history_action("Journal") == "cash_transfer"


def test_dedup_collapses_buy_vs_buy_case_on_same_fill():
    df = pd.DataFrame([
        _row("Emmory", 9, "05/14/2024", "Buy", "IYW",
             20, 131.96, -2639.2, tenant_id="snaptrade:emmory",
             desc="ISHARES US TECHNOLOGY ETF"),
        _row("Emmory", 9, "05/14/2024", "BUY", "IYW",
             20, 131.96, -2639.2, tenant_id="snaptrade:emmory",
             desc="IYW"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 1, f"Buy vs BUY must collapse, got {len(out)}"


def test_dedup_collapses_csv_dash_qty_vs_snaptrade_blank_on_dividend():
    """Run 33140422151: action-alias repair dropped 1 of 11274 and the
    warehouse test still saw 153 groups. Schwab CSV writes ``--`` in
    Quantity/Price on coupons; SnapTrade writes a true blank. stg_history
    ``safe_cast`` turns both into NULL, so CHECK 1 groups them."""
    df = pd.DataFrame([
        _row("Emmory", 9, "05/14/2024", "Cash Dividend", "JEPI",
             "", "", 42.50,
             tenant_id="snaptrade:emmory",
             desc="JPMorgan Equity Premium Income ETF"),
        _row("Emmory", 9, "5/14/2024", "Qualified Dividend", "JEPI",
             "--", "--", 42.50,
             tenant_id="snaptrade:emmory",
             desc="JEPI"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 1, f"-- vs blank qty/price must collapse, got {len(out)}"
    assert str(out.iloc[0]["Description"]) == "JPMorgan Equity Premium Income ETF"


def test_dedup_collapses_blank_amount_vs_zero_on_dividend():
    """stg_history ``coalesce(safe_cast(amount), 0)`` makes Amount ``""``
    and ``0`` the same CHECK 1 value."""
    df = pd.DataFrame([
        _row("Emmory", 9, "05/14/2024", "Cash Dividend", "SCHD",
             "", "", 0,
             tenant_id="snaptrade:emmory",
             desc="Schwab US Dividend Equity ETF"),
        _row("Emmory", 9, "05/14/2024", "Qualified Dividend", "SCHD",
             "", "", "",
             tenant_id="snaptrade:emmory",
             desc="SCHD"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 1, f"blank vs 0 Amount must collapse, got {len(out)}"


def test_dedup_keeps_distinct_dividends_of_different_amounts():
    df = pd.DataFrame([
        _row("Emmory", 9, "05/14/2024", "Cash Dividend", "JEPI",
             "", "", 42.50, tenant_id="snaptrade:emmory", desc="a"),
        _row("Emmory", 9, "05/14/2024", "Qualified Dividend", "JEPI",
             "", "", 17.00, tenant_id="snaptrade:emmory", desc="b"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 2, "different coupon amounts are distinct events"


def test_merge_collapses_csv_date_padding_across_existing_seed(monkeypatch):
    """Same grain as test_dedup_collapses_csv_unpadded_date_vs_snaptrade_padded
    but through the full merge path (existing SnapTrade row + new CSV row)."""
    existing = _csv_from_rows([
        _row("Emmory", 9, "05/14/2024", "Buy", "IYW", 20, 131.96, -2639.2,
             tenant_id="snaptrade:emmory", desc="ISHARES US TECHNOLOGY ETF"),
    ])
    _stub_existing(monkeypatch, existing)
    new_df = pd.DataFrame([
        _row("Emmory", 9, "5/14/2024", "Buy", "IYW", 20, 131.96, -2639.2,
             tenant_id="snaptrade:emmory", desc="IYW"),
    ])
    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Emmory", new_df, HISTORY_SEED_COLUMNS,
        tenant_id="snaptrade:emmory",
    )
    out = _parse(out_csv)
    iyw = out[out["Symbol"] == "IYW"]
    assert len(iyw) == 1, out.to_dict("records")


# ---------------------------------------------------------------------------
# Cross-source dedup — orders endpoint vs activities endpoint for the
# same trade. SnapTrade exposes both with hours-to-days lag between the
# two; our pipeline reads both. Without this dedup, every fresh trade
# would land twice (orders-row + later activities-row) once the
# activity feed catches up.
# ---------------------------------------------------------------------------


def test_dedup_collapses_orders_row_with_richer_activities_row():
    """orders_to_history_df emits Description = ``"NVIDIA Corporation"``
    (just the company name). When activities catches up later with the
    same fill but a richer Description (broker text — ``"Bought 98 NVDA
    at market"``), the dedup must collapse the two to ONE row and keep
    the activities row (richer Description).

    Same fill identity = (Date, Action, Symbol, Quantity, Price,
    Amount). Different cells: Description (thin vs rich) and
    fees_and_comm (orders-source has no fees; activities does).
    """
    df = pd.DataFrame([
        # orders-source row (sync 1, when activities lagged)
        _row(
            "Alpaca Paper Account", 6, "5/14/2026", "Buy", "NVDA",
            98, 234.026429, -22934.59,
            desc="NVIDIA Corporation",
            fees="",
        ),
        # activities-source row (sync 2, after SnapTrade indexed it)
        _row(
            "Alpaca Paper Account", 6, "5/14/2026", "Buy", "NVDA",
            98, 234.026429, -22934.59,
            desc="Bought 98 NVDA at market",  # richer broker text
            fees=0.0,
        ),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 1, f"expected 1 row after cross-source dedup, got {len(out)}"
    # Activities row wins — its Description is longer.
    kept_desc = str(out.iloc[0]["Description"])
    assert kept_desc == "Bought 98 NVDA at market", \
        f"expected activities Description to win, got {kept_desc!r}"


def test_dedup_collapses_crypto_pair_order_with_bare_activity_symbol():
    """An existing pair-symbol order must collapse when activity catches up.

    This also repairs rows written before order normalization shipped: dbt
    maps both ``BTC-USD`` and ``BTC`` to BTC, so retaining both raw rows
    would double the fill in every downstream model.
    """
    df = pd.DataFrame([
        _row(
            "Coinbase Account", 9, "9/21/2026", "Buy", "BTC-USD",
            0.01, 60000, -600,
            desc="Bitcoin / U.S. Dollar",
        ),
        _row(
            "Coinbase Account", 9, "9/21/2026", "Buy", "BTC",
            0.01, 60000, -600,
            desc="Bought 0.01 BTC at market",
        ),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 1
    assert str(out.iloc[0]["Description"]) == "Bought 0.01 BTC at market"


def test_dedup_keeps_orders_row_when_activities_not_yet_caught_up():
    """Sync 1: only the orders-source row exists (activities lag).
    The orders row must survive — it's the only signal we have."""
    df = pd.DataFrame([
        _row(
            "Alpaca Paper Account", 6, "5/14/2026", "Buy", "NVDA",
            98, 234.026429, -22934.59,
            desc="NVIDIA Corporation",
        ),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 1
    assert str(out.iloc[0]["Description"]) == "NVIDIA Corporation"


def test_dedup_does_not_collapse_distinct_trades_with_same_symbol():
    """Two BUYs of NVDA at different prices / quantities / dates are
    distinct trades — the cross-source dedup must NOT touch them.
    Identity is (Date, Action, Symbol, Quantity, Price); any of those
    five cells differing means different trades."""
    df = pd.DataFrame([
        # Same date, same action, same symbol — but different price → distinct
        _row("X", 6, "5/14/2026", "Buy", "NVDA", 98, 234.02, -22934.0, desc="Bought NVDA"),
        _row("X", 6, "5/14/2026", "Buy", "NVDA", 98, 235.50, -23079.0, desc="Bought NVDA later"),
        # Same shape but different date → distinct
        _row("X", 6, "5/15/2026", "Buy", "NVDA", 98, 234.02, -22934.0, desc="Bought NVDA Friday"),
        # Same shape but different action → distinct
        _row("X", 6, "5/14/2026", "Sell", "NVDA", 98, 234.02, 22934.0, desc="Sold NVDA"),
        # Same shape but different quantity → distinct (partial fill report)
        _row("X", 6, "5/14/2026", "Buy", "NVDA", 60, 234.02, -14041.2, desc="Partial fill 1"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 5, f"distinct trades collapsed; expected 5 rows, got {len(out)}"


def test_dedup_collapses_orders_vs_activities_under_float_precision_drift():
    """Real risk: orders-source derives Amount = qty * exec_price at
    full precision (-22934.589242), activities-source carries the
    broker's cent-rounded Amount (-22934.59). The two genuinely differ
    by sub-cent for the same trade. The cross-source dedup must
    collapse them anyway — Amount is intentionally omitted from the
    cross-source key BECAUSE of this rounding drift. Identity is
    (Date, Action, Symbol, Quantity, Price); any two rows agreeing on
    those five cells refer to the same fill."""
    df = pd.DataFrame([
        _row("X", 6, "5/14/2026", "Buy", "NVDA",
             98, 234.026429, -22934.589242,  # broker would never report this Amount
             desc="NVIDIA Corporation"),
        _row("X", 6, "5/14/2026", "Buy", "NVDA",
             98, 234.026429, -22934.59,
             desc="Bought 98 NVDA at market"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 1, "Amount FP drift must not defeat cross-source dedup"
    # Activities row wins — its Description is longer.
    assert str(out.iloc[0]["Description"]) == "Bought 98 NVDA at market"


def test_dedup_collapses_orders_vs_activities_under_price_precision_drift():
    """AAOI, Aug 2026. Price ITSELF drifts across sources: the orders feed
    derives it at full float precision (131.960622) while activities carries
    the broker's 4-decimal Price (131.9606). Because Price is IN the
    cross-source key and ``_canonicalize_seed_cell`` keeps 6 decimals, the two
    rows keyed differently and BOTH survived → 450 shares reported for a
    225-share fill (+$29.7k phantom equity, -$29.8k phantom unrealized on the
    position page). The cross-source key now rounds Price to 4dp so the same
    fill collides regardless of which feed delivered it."""
    df = pd.DataFrame([
        _row("Schwab Account", 9, "8/5/2026", "Buy", "AAOI",
             225, 131.960622, -29691.13995,
             desc="Applied Optoelectronics, Inc."),   # orders (full precision)
        _row("Schwab Account", 9, "8/5/2026", "Buy", "AAOI",
             225, 131.9606, -29691.14,
             desc="APPLIED OPTOELECTRONICS"),          # activities (4dp)
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 1, "Price FP drift across sources must not defeat dedup"
    # Longer Description wins the tie-break.
    assert str(out.iloc[0]["Description"]) == "Applied Optoelectronics, Inc."


def test_dedup_collapses_option_close_posted_after_expiry():
    """Run 37090194526. The same BE buy-to-close landed on the expiry
    and again on the next session, amounts −42.12 and −42.92. stg_history
    caps the later date at 2026-03-06, so CHECK 2 sees one fill twice.
    The cross-source key uses that cap. The stored Date stays the
    posting day (rewriting it made the next sync insert another twin).
    """
    symbol = "BE    260306C00165000"
    desc = "CALL BLOOM ENERGY CORP $165 EXP 03/06/26"
    df = pd.DataFrame([
        _row("Schwab Account", 9, "03/06/2026", "Buy to Close", symbol,
             10, 0.042, -42.12, desc=desc),
        _row("Schwab Account", 9, "03/09/2026", "Buy to Close", symbol,
             10, 0.042, -42.92, desc=desc + " posted"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 1
    assert str(out.iloc[0]["Date"]) == "03/09/2026"
    assert "posted" in str(out.iloc[0]["Description"])


def test_dedup_keeps_option_closes_on_different_days_before_expiry():
    """A close before expiry keeps its own date. Two real buy-to-closes
    of the same contract, a few days apart, must stay two rows."""
    symbol = "BE    260320C00165000"
    df = pd.DataFrame([
        _row("Schwab Account", 9, "03/04/2026", "Buy to Close", symbol,
             10, 0.042, -42.12, desc="early"),
        _row("Schwab Account", 9, "03/06/2026", "Buy to Close", symbol,
             10, 0.042, -42.92, desc="later"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 2


def test_dedup_collapses_close_on_as_of_date_in_the_description():
    """Warehouse trade_date prefers ``as of`` over the posting day, then
    caps at expiry. A 03/09 post marked as of 03/06 is the 03/06 fill."""
    symbol = "BE    260320C00165000"
    df = pd.DataFrame([
        _row("Schwab Account", 9, "03/06/2026", "Buy to Close", symbol,
             10, 0.042, -42.12, desc="CALL BLOOM ENERGY CORP $165 EXP 03/20/26"),
        _row("Schwab Account", 9, "03/09/2026", "Buy to Close", symbol,
             10, 0.042, -42.92,
             desc="CALL BLOOM ENERGY CORP $165 EXP 03/20/26 as of 03/06/2026"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 1
    assert str(out.iloc[0]["Date"]) == "03/09/2026"


def test_dedup_does_not_cap_option_opens_at_expiry():
    """Opens are untouched by the warehouse date cap."""
    symbol = "BE    260306C00165000"
    df = pd.DataFrame([
        _row("Schwab Account", 9, "03/06/2026", "Buy to Open", symbol,
             10, 0.042, -42.12, desc="open on expiry"),
        _row("Schwab Account", 9, "03/09/2026", "Buy to Open", symbol,
             10, 0.042, -42.92, desc="open after"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 2


def test_dedup_keeps_distinct_option_fills_priced_sub_penny():
    """Guard against the 4dp Price rounding over-collapsing. Two GENUINELY
    distinct option fills (same day/action/symbol/qty) priced a few tenths of
    a cent apart — 0.4867 vs 0.4900 — must stay TWO rows. 4dp is coarse enough
    to absorb orders-vs-activities precision drift but fine enough to keep
    real sub-penny option prices apart (rounding to 2dp would have fused
    these)."""
    df = pd.DataFrame([
        _row("Schwab Account", 18, "8/3/2026", "Sell to Open",
             "DXCM  260807C00091000", 3, 0.4867, 144.75,
             desc="fill A"),
        _row("Schwab Account", 18, "8/3/2026", "Sell to Open",
             "DXCM  260807C00091000", 3, 0.4900, 145.75,
             desc="fill B"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 2, "distinct sub-penny option prices must not collapse"


def test_dedup_collapses_csv_cent_price_vs_snaptrade_fill_price():
    """jefflsmith JEPQ IRA, Aug 2026. Schwab CSV prints Price at cents
    (``$58.97``) while SnapTrade keeps ``58.965``; Amount is the same
    ``-$5,896.50``. The 4dp Price key misses this pair and both survive
    → doubled shares / phantom unrealized. Amount@2dp collapses them.
    Two-digit CSV dates (``4/24/26``) must key with padded SnapTrade dates.
    """
    df = pd.DataFrame([
        _row("Schwab Account", 18, "04/24/2026", "Buy", "JEPQ",
             "100.0", "58.965", "-5896.5",
             desc="JPMORGAN NASDAQ EQUITY PREMIUM INCOME ETF"),
        _row("Schwab Account", 18, "4/24/26", "Buy", "JEPQ",
             "100", "$58.97 ", "($5,896.50)",
             desc="JPMORGAN NASDAQ EQUITY PREMIUM INCOME ETF"),
        _row("Schwab Account", 18, "05/01/2026", "Buy", "JEPQ",
             "1000.0", "58.835", "-58835.0",
             desc="JPMORGAN NASDAQ EQUITY PREMIUM INCOME ETF"),
        _row("Schwab Account", 18, "5/1/26", "Buy", "JEPQ",
             "1,000", "$58.84 ", "($58,835.00)",
             desc="JPMORGAN NASDAQ EQUITY PREMIUM INCOME ETF"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 2, f"CSV vs SnapTrade JEPQ fills must collapse, got {len(out)}"
    qtys = sorted(float(q) for q in out["Quantity"])
    assert qtys == [100.0, 1000.0]


def test_dedup_collapses_when_price_has_trailing_zero_drift():
    """Same trade, but orders-source string-parses Price as
    ``234.0264290000`` (10 chars from the broker) while activities
    delivers ``234.026429`` as a float. ``_canonicalize_seed_cell``
    normalizes both to ``"234.026429"`` so the cross-source key
    matches."""
    df = pd.DataFrame([
        _row("X", 6, "5/14/2026", "Buy", "NVDA",
             98, 234.0264290000, -22934.59,
             desc="NVIDIA Corporation"),
        _row("X", 6, "5/14/2026", "Buy", "NVDA",
             98, 234.026429, -22934.59,
             desc="Bought 98 NVDA at market"),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 1
    assert str(out.iloc[0]["Description"]) == "Bought 98 NVDA at market"


def test_dedup_orders_then_activities_then_resync_yields_one_row():
    """End-to-end-ish: simulate the real flow over three syncs.
    Sync 1: orders carries the trade, activities lags → 1 row.
    Sync 2: activities catches up; we re-sync; combined input has
            BOTH the existing orders-row AND the new activities-row.
    Sync 3: activities still there; orders also still there for ~30
            days; combined input has both again. Must still be 1 row.
    """
    orders_row = _row(
        "X", 6, "5/14/2026", "Buy", "NVDA",
        98, 234.026429, -22934.59,
        desc="NVIDIA Corporation",
    )
    activities_row = _row(
        "X", 6, "5/14/2026", "Buy", "NVDA",
        98, 234.026429, -22934.59,
        desc="Bought 98 NVDA at market",
        fees=0.0,
    )

    sync1 = _upload._dedup_history_rows(
        pd.DataFrame([orders_row]), HISTORY_SEED_COLUMNS,
    )
    assert len(sync1) == 1

    sync2 = _upload._dedup_history_rows(
        pd.DataFrame([orders_row, activities_row]), HISTORY_SEED_COLUMNS,
    )
    assert len(sync2) == 1
    assert str(sync2.iloc[0]["Description"]) == "Bought 98 NVDA at market"

    sync3 = _upload._dedup_history_rows(
        pd.DataFrame([orders_row, activities_row, orders_row]), HISTORY_SEED_COLUMNS,
    )
    assert len(sync3) == 1
    assert str(sync3.iloc[0]["Description"]) == "Bought 98 NVDA at market"


# ---------------------------------------------------------------------------
# v2: tenant_id tenancy (see docs/V2_TENANT_KEY_DESIGN.md)
# ---------------------------------------------------------------------------

TENANT_MYACCT = "manual:MyAcct"


def test_merge_and_push_seeds_requires_tenant_id():
    """Writer-boundary contract: refuse the push when tenant_id is missing."""
    current_df = pd.DataFrame([{
        "Symbol": "AAPL", "Description": "APPLE INC",
        "Quantity": 10.0, "Price": 200.0, "security_type": "Equity",
    }])
    ok, err, hr, cr, sha, no_changes = _upload.merge_and_push_seeds(
        "Acct",
        history_df=None,
        current_df=current_df,
        commit_message="test",
        user_id=9,
        tenant_id=None,
    )
    assert ok is False
    assert "tenant_id" in (err or "").lower()
    assert hr == 0 and cr == 0 and sha is None
    assert no_changes is False


def test_merge_and_push_seeds_still_requires_user_id_alongside_tenant_id():
    """Sanity: tenant_id alone doesn't bypass the user_id guard."""
    current_df = pd.DataFrame([{
        "Symbol": "AAPL", "Description": "APPLE INC",
        "Quantity": 10.0, "Price": 200.0, "security_type": "Equity",
    }])
    ok, err, _hr, _cr, _sha, _no_changes = _upload.merge_and_push_seeds(
        "Acct",
        history_df=None,
        current_df=current_df,
        commit_message="test",
        user_id=None,
        tenant_id=TENANT_MYACCT,
    )
    assert ok is False
    assert "user_id" in (err or "").lower()


def test_prepare_seed_df_stamps_tenant_id_on_every_row():
    """The third tenancy cell (after Account, user_id) must be tenant_id."""
    df = pd.DataFrame([
        {"Symbol": "AAPL", "Quantity": 10.0, "Price": 200.0},
        {"Symbol": "MSFT", "Quantity": 5.0, "Price": 400.0},
    ])
    out = _upload._prepare_seed_df(
        df, "MyAcct", _upload.CURRENT_SEED_COLUMNS,
        user_id=9, tenant_id=TENANT_MYACCT,
    )
    assert list(out.columns[:3]) == ["Account", "user_id", "tenant_id"]
    assert out["tenant_id"].tolist() == [TENANT_MYACCT, TENANT_MYACCT]
    assert out["user_id"].astype(int).tolist() == [9, 9]
    assert out["Account"].tolist() == ["MyAcct", "MyAcct"]


def test_prepare_seed_df_empty_tenant_id_when_none():
    """Defensive: passing None for tenant_id emits an empty cell."""
    df = pd.DataFrame([{"Symbol": "AAPL", "Quantity": 1.0, "Price": 200.0}])
    out = _upload._prepare_seed_df(
        df, "MyAcct", _upload.CURRENT_SEED_COLUMNS,
        user_id=9, tenant_id=None,
    )
    assert out["tenant_id"].tolist() == [""]


def test_merge_seed_with_existing_stamps_tenant_id_via_writer(monkeypatch):
    """End-to-end shape: a new sync against an empty existing seed
    produces a CSV where every NEW row has tenant_id populated."""
    monkeypatch.setattr(_upload, "_get_file_content", lambda path: None)
    new_df = pd.DataFrame([
        _row(
            "MyAcct", 9, "06/11/2025", "Buy", "AAPL", 10, 200.0, -2000.0,
            tenant_id=TENANT_MYACCT,
            desc="APPLE",
        ),
    ])
    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "MyAcct", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_MYACCT,
    )
    out = _parse(out_csv)
    assert len(out) == 1
    assert out["tenant_id"].tolist() == [TENANT_MYACCT]


def test_dedup_collapses_legacy_null_tenant_id_against_fresh_stamp(monkeypatch):
    """Same trade re-synced after tenant registration: legacy tenant_id=""
    row and fresh tenant_id-stamped row must collapse."""
    existing = _csv_from_rows([
        _row("MyAcct", 9, "06/11/2025", "Buy", "AAPL", 10, 200.0, -2000.0,
             desc="APPLE INC"),
    ])
    _stub_existing(monkeypatch, existing)

    new_df = pd.DataFrame([
        _row(
            "MyAcct", 9, "06/11/2025", "Buy", "AAPL", 10, 200.0, -2000.0,
            tenant_id=TENANT_MYACCT,
            desc="APPLE INC",
        ),
    ])

    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "MyAcct", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_MYACCT,
    )
    out = _parse(out_csv)
    assert len(out) == 1, "legacy NULL vs fresh stamp must collapse to 1 row"
    assert out["tenant_id"].tolist() == [TENANT_MYACCT]


def test_other_tenants_rows_preserve_their_tenant_id_on_resync(monkeypatch):
    """Tenant isolation: a sync by tenant B must NOT rewrite tenant A's rows."""
    existing = _csv_from_rows([
        _row("Sara Investment", 2, "01/01/2025", "Buy", "AAPL", 5, 150.0, -750.0,
             tenant_id=TENANT_SARA_2, desc="APPLE INC"),
        _row("Sara Investment", 9, "02/01/2025", "Buy", "SPY", 10, 500.0, -5000.0,
             tenant_id=TENANT_SARA_9, desc="SPY ETF"),
    ])
    _stub_existing(monkeypatch, existing)

    new_df = pd.DataFrame([
        _row("Sara Investment", 9, "02/01/2025", "Buy", "SPY", 10, 500.0, -5000.0,
             tenant_id=TENANT_SARA_9, desc="SPY ETF"),
        _row("Sara Investment", 9, "03/01/2025", "Buy", "QQQ", 7, 400.0, -2800.0,
             tenant_id=TENANT_SARA_9, desc="QQQ ETF"),
    ])

    out_csv = _upload._merge_seed_with_existing(
        HISTORY_PATH, "Sara Investment", new_df, HISTORY_SEED_COLUMNS,
        tenant_id=TENANT_SARA_9,
    )
    out = _parse(out_csv)

    tenant2 = out[out["tenant_id"] == TENANT_SARA_2]
    assert len(tenant2) == 1, "tenant 2's row must survive verbatim"
    assert tenant2["tenant_id"].tolist() == [TENANT_SARA_2]

    tenant9 = out[out["tenant_id"] == TENANT_SARA_9]
    assert len(tenant9) == 2, "tenant 9 keeps SPY (deduped) + adds QQQ"
    assert set(tenant9["Symbol"].tolist()) == {"SPY", "QQQ"}


def test_normalize_tid_collapses_known_empty_forms():
    """Direct unit test for tenant_id merge-scope normalization."""
    n = _upload._normalize_tid
    assert n("snaptrade:abc-123") == "snaptrade:abc-123"
    assert n("  manual:MyAcct  ") == "manual:MyAcct"
    assert n("") == ""
    assert n("nan") == ""
    assert n(None) == ""
    assert n(float("nan")) == ""


# ---------------------------------------------------------------------------
# No-op commit skip — don't trigger a dbt build when nothing changed.
# "I don't need to run the dbt models if no new data is going in."
# ---------------------------------------------------------------------------


def test_seed_contents_unchanged_true_when_all_match(monkeypatch):
    files = {"a.csv": "x\n1\n", "b.csv": "y\n2\n"}
    monkeypatch.setattr(_upload, "_get_file_content", lambda path: files.get(path))
    assert _upload._seed_contents_unchanged(
        [("a.csv", "x\n1\n"), ("b.csv", "y\n2\n")]
    ) is True


def test_seed_contents_unchanged_false_when_one_differs(monkeypatch):
    files = {"a.csv": "x\n1\n", "b.csv": "y\n2\n"}
    monkeypatch.setattr(_upload, "_get_file_content", lambda path: files.get(path))
    assert _upload._seed_contents_unchanged(
        [("a.csv", "x\n1\n"), ("b.csv", "y\n9\n")]
    ) is False


def test_seed_contents_unchanged_false_when_file_missing(monkeypatch):
    """A 404 (None) counts as a change so first-ever creation still commits."""
    monkeypatch.setattr(_upload, "_get_file_content", lambda path: None)
    assert _upload._seed_contents_unchanged([("new.csv", "x\n1\n")]) is False


def test_commit_git_paths_skips_commit_when_unchanged(monkeypatch):
    """Identical content → no_changes=True, marker=None, and NO seed-store
    write (and no rebuild dispatch) is made."""
    monkeypatch.setattr(_upload, "_get_file_content", lambda path: "same\n")

    def _boom(*a, **k):  # would be the actual seed-store write
        raise AssertionError("must not write when nothing changed")

    monkeypatch.setattr(_upload, "_seed_store_write", _boom)
    monkeypatch.setattr(_upload, "_dispatch_warehouse_rebuild", _boom)
    ok, err, sha, no_changes = _upload._commit_git_paths(
        [("dbt/seeds/x.csv", "same\n")], "msg",
    )
    assert ok is True and err is None and sha is None and no_changes is True


def test_commit_git_paths_commits_when_changed(monkeypatch):
    """Different content → falls through to the real seed-store write,
    dispatches a rebuild, and returns the dispatch marker."""
    monkeypatch.setattr(_upload, "_get_file_content", lambda path: "old\n")
    calls = {}

    def _fake_store_write(path_contents):
        calls["paths"] = [p for p, _c in path_contents]

    monkeypatch.setattr(_upload, "_seed_store_write", _fake_store_write)
    monkeypatch.setattr(
        _upload, "_dispatch_warehouse_rebuild", lambda reason: "dispatch:1700000000"
    )
    ok, err, sha, no_changes = _upload._commit_git_paths(
        [("dbt/seeds/x.csv", "new\n")], "msg",
    )
    assert ok is True and sha == "dispatch:1700000000" and no_changes is False
    assert calls["paths"] == ["dbt/seeds/x.csv"]


def test_commit_git_paths_write_failure_fails_closed(monkeypatch):
    """A seed-store write failure must surface as ok=False (sync aborts
    loudly) and must NOT dispatch a rebuild."""
    monkeypatch.setattr(_upload, "_get_file_content", lambda path: "old\n")

    def _fail_write(path_contents):
        raise _upload.SeedStoreError("load job failed")

    def _no_dispatch(reason):
        raise AssertionError("must not dispatch after a failed write")

    monkeypatch.setattr(_upload, "_seed_store_write", _fail_write)
    monkeypatch.setattr(_upload, "_dispatch_warehouse_rebuild", _no_dispatch)
    ok, err, sha, no_changes = _upload._commit_git_paths(
        [("dbt/seeds/x.csv", "new\n")], "msg",
    )
    assert ok is False and err.startswith("seed rollback failed:")
    assert "load job failed" in err
    assert sha is None and no_changes is False


def test_commit_git_paths_prewrite_read_failure_never_writes(monkeypatch):
    """Without a rollback image, a multi-table write must fail closed."""
    def _read_failed(_path):
        raise _upload.SeedFetchError("BigQuery raw seed read failed")

    def _must_not_run(*_args, **_kwargs):
        raise AssertionError("must not write or dispatch without rollback image")

    monkeypatch.setattr(_upload, "_get_file_content", _read_failed)
    monkeypatch.setattr(_upload, "_seed_store_write", _must_not_run)
    monkeypatch.setattr(_upload, "_dispatch_warehouse_rebuild", _must_not_run)

    ok, err, marker, no_changes = _upload._commit_git_paths(
        [(_upload.HISTORY_PATH, "Symbol\nNVDA\n")],
        "unsafe without baseline",
    )

    assert ok is False
    assert "BigQuery read" in err
    assert marker is None and no_changes is False


# ---------------------------------------------------------------------------
# Batched multi-account push (nightly backstop cron) — merge_and_push_seeds_batch.
# The CRITICAL property: folding N accounts into ONE commit must produce
# BYTE-IDENTICAL seeds to N sequential per-account pushes. If this ever drifts,
# the cron batching silently corrupts the monotonic merge.
# ---------------------------------------------------------------------------

CURRENT_SEED_COLUMNS = _upload.CURRENT_SEED_COLUMNS


def _cur_df(symbol, qty, price, *, sectype="Equity", desc="", source=""):
    return pd.DataFrame([{
        "Symbol": symbol, "Description": desc or symbol,
        "Quantity": float(qty), "Price": float(price),
        "security_type": sectype, "position_source": source,
    }])


def test_unavailable_supplemental_feeds_preserve_only_owned_rows(monkeypatch):
    """Optional-feed timeouts keep options and every positions/all-only row."""
    account = "Schwab Account"
    other_tenant = "snaptrade:other"
    existing = pd.concat([
        _upload._prepare_seed_df(
            _cur_df("AAPL", 10, 100),
            account,
            CURRENT_SEED_COLUMNS,
            user_id=9,
            tenant_id=TENANT_SCHWAB_5989,
        ),
        _upload._prepare_seed_df(
            _cur_df("AAPL261120C00200000", 2, 4, sectype="Option"),
            account,
            CURRENT_SEED_COLUMNS,
            user_id=9,
            tenant_id=TENANT_SCHWAB_5989,
        ),
        _upload._prepare_seed_df(
            _cur_df("912810TM0", 10, 980, sectype="Bond"),
            account,
            CURRENT_SEED_COLUMNS,
            user_id=9,
            tenant_id=TENANT_SCHWAB_5989,
        ),
        _upload._prepare_seed_df(
            _cur_df("ESZ6", 1, 6100, sectype="Future"),
            account,
            CURRENT_SEED_COLUMNS,
            user_id=9,
            tenant_id=TENANT_SCHWAB_5989,
        ),
        _upload._prepare_seed_df(
            _cur_df("EURUSD", 2, 1.2, sectype="CFD"),
            account,
            CURRENT_SEED_COLUMNS,
            user_id=9,
            tenant_id=TENANT_SCHWAB_5989,
        ),
        _upload._prepare_seed_df(
            _cur_df("ALT-1", 3, 25, sectype="Future API Kind"),
            account,
            CURRENT_SEED_COLUMNS,
            user_id=9,
            tenant_id=TENANT_SCHWAB_5989,
        ),
        _upload._prepare_seed_df(
            _cur_df("912810ZZ9", 2, 990, sectype="Bond"),
            account,
            CURRENT_SEED_COLUMNS,
            user_id=7,
            tenant_id=other_tenant,
        ),
    ], ignore_index=True).to_csv(index=False)
    fresh = _upload._prepare_seed_df(
        _cur_df("AAPL", 11, 101),
        account,
        CURRENT_SEED_COLUMNS,
        user_id=9,
        tenant_id=TENANT_SCHWAB_5989,
    )

    preserved_csv = _upload._merge_seed_with_existing(
        _upload.CURRENT_PATH,
        account,
        fresh,
        CURRENT_SEED_COLUMNS,
        tenant_id=TENANT_SCHWAB_5989,
        existing_content=existing,
        preserve_current_security_types=(
            "Option",
            _upload.PRESERVE_SUPPLEMENTAL_SECURITY_TYPES,
        ),
    )
    preserved = _parse(preserved_csv)
    owned = preserved[preserved["tenant_id"] == TENANT_SCHWAB_5989]
    other = preserved[preserved["tenant_id"] == other_tenant]
    assert set(owned["Symbol"]) == {
        "AAPL", "AAPL261120C00200000", "912810TM0",
        "ESZ6", "EURUSD", "ALT-1",
    }
    assert float(owned.loc[owned["Symbol"] == "AAPL", "Quantity"].iloc[0]) == 11
    assert set(other["Symbol"]) == {"912810ZZ9"}

    # A later successful positions/all response with no bond is authoritative.
    cleared_csv = _upload._merge_seed_with_existing(
        _upload.CURRENT_PATH,
        account,
        fresh,
        CURRENT_SEED_COLUMNS,
        tenant_id=TENANT_SCHWAB_5989,
        existing_content=preserved_csv,
    )
    cleared = _parse(cleared_csv)
    assert set(
        cleared.loc[
            cleared["tenant_id"] == TENANT_SCHWAB_5989, "Symbol"
        ]
    ) == {"AAPL"}
    assert set(
        cleared.loc[cleared["tenant_id"] == other_tenant, "Symbol"]
    ) == {"912810ZZ9"}


def test_positions_all_failure_preserves_classic_shaped_rows_by_source():
    """An all-only option survives without retaining closed classic options."""
    account = "Schwab Account"
    existing = pd.concat([
        _upload._prepare_seed_df(
            _cur_df("AAPL", 10, 100),
            account,
            CURRENT_SEED_COLUMNS,
            user_id=9,
            tenant_id=TENANT_SCHWAB_5989,
        ),
        _upload._prepare_seed_df(
            _cur_df(
                "ESZ6P06000000", 1, 4,
                sectype="Option", source=_upload.POSITIONS_ALL_SOURCE,
            ),
            account,
            CURRENT_SEED_COLUMNS,
            user_id=9,
            tenant_id=TENANT_SCHWAB_5989,
        ),
        _upload._prepare_seed_df(
            _cur_df(
                "AAPL261120C00200000", 1, 3,
                sectype="Option", source="classic",
            ),
            account,
            CURRENT_SEED_COLUMNS,
            user_id=9,
            tenant_id=TENANT_SCHWAB_5989,
        ),
    ], ignore_index=True).to_csv(index=False)
    fresh = _upload._prepare_seed_df(
        _cur_df("AAPL", 11, 101),
        account,
        CURRENT_SEED_COLUMNS,
        user_id=9,
        tenant_id=TENANT_SCHWAB_5989,
    )

    merged_csv = _upload._merge_seed_with_existing(
        _upload.CURRENT_PATH,
        account,
        fresh,
        CURRENT_SEED_COLUMNS,
        tenant_id=TENANT_SCHWAB_5989,
        existing_content=existing,
        preserve_current_security_types=(
            _upload.PRESERVE_SUPPLEMENTAL_SECURITY_TYPES,
        ),
    )
    merged = _parse(merged_csv)
    assert set(merged["Symbol"]) == {"AAPL", "ESZ6P06000000"}
    assert (
        merged.loc[
            merged["Symbol"] == "ESZ6P06000000", "position_source"
        ].iloc[0]
        == _upload.POSITIONS_ALL_SOURCE
    )

    # The inverse mixed failure: option holdings are unavailable, but
    # positions/all succeeds and reports the all-only option gone. Keep the
    # classic option while removing the positions/all-origin row.
    option_failed_csv = _upload._merge_seed_with_existing(
        _upload.CURRENT_PATH,
        account,
        fresh,
        CURRENT_SEED_COLUMNS,
        tenant_id=TENANT_SCHWAB_5989,
        existing_content=existing,
        preserve_current_security_types=("Option",),
    )
    option_failed = _parse(option_failed_csv)
    assert set(option_failed["Symbol"]) == {
        "AAPL", "AAPL261120C00200000",
    }


def test_positions_all_failures_preserve_unstamped_legacy_rows_until_success():
    """Repeated outages stay unknown; only a successful read may remove rows."""
    account = "Schwab Account"
    existing = pd.concat([
        _upload._prepare_seed_df(
            _cur_df("AAPL", 10, 100),
            account,
            CURRENT_SEED_COLUMNS,
            user_id=9,
            tenant_id=TENANT_SCHWAB_5989,
        ),
        _upload._prepare_seed_df(
            _cur_df("LEGACY-OPTION", 1, 4, sectype="Option"),
            account,
            CURRENT_SEED_COLUMNS,
            user_id=9,
            tenant_id=TENANT_SCHWAB_5989,
        ),
        _upload._prepare_seed_df(
            _cur_df("LEGACY-EQUITY", 5, 20),
            account,
            CURRENT_SEED_COLUMNS,
            user_id=9,
            tenant_id=TENANT_SCHWAB_5989,
        ),
    ], ignore_index=True).to_csv(index=False)
    fresh = _upload._prepare_seed_df(
        _cur_df("AAPL", 11, 101, source="classic"),
        account,
        CURRENT_SEED_COLUMNS,
        user_id=9,
        tenant_id=TENANT_SCHWAB_5989,
    )

    failed_csv = _upload._merge_seed_with_existing(
        _upload.CURRENT_PATH,
        account,
        fresh,
        CURRENT_SEED_COLUMNS,
        tenant_id=TENANT_SCHWAB_5989,
        existing_content=existing,
        preserve_current_security_types=(
            _upload.PRESERVE_SUPPLEMENTAL_SECURITY_TYPES,
        ),
    )
    failed = _parse(failed_csv)
    assert set(failed["Symbol"]) == {
        "AAPL", "LEGACY-OPTION", "LEGACY-EQUITY",
    }
    assert set(
        failed.loc[
            failed["Symbol"].str.startswith("LEGACY-"), "position_source"
        ]
    ) == {_upload.LEGACY_UNKNOWN_POSITION_SOURCE}

    repeated_failure_csv = _upload._merge_seed_with_existing(
        _upload.CURRENT_PATH,
        account,
        fresh,
        CURRENT_SEED_COLUMNS,
        tenant_id=TENANT_SCHWAB_5989,
        existing_content=failed_csv,
        preserve_current_security_types=(
            _upload.PRESERVE_SUPPLEMENTAL_SECURITY_TYPES,
        ),
    )
    repeated_failure = _parse(repeated_failure_csv)
    assert set(repeated_failure["Symbol"]) == {
        "AAPL", "LEGACY-OPTION", "LEGACY-EQUITY",
    }
    assert set(
        repeated_failure.loc[
            repeated_failure["Symbol"].str.startswith("LEGACY-"),
            "position_source",
        ]
    ) == {_upload.LEGACY_UNKNOWN_POSITION_SOURCE}

    recovered_csv = _upload._merge_seed_with_existing(
        _upload.CURRENT_PATH,
        account,
        fresh,
        CURRENT_SEED_COLUMNS,
        tenant_id=TENANT_SCHWAB_5989,
        existing_content=repeated_failure_csv,
    )
    assert set(_parse(recovered_csv)["Symbol"]) == {"AAPL"}


class _FakeSeedStore:
    """In-memory stand-in for the GitHub seed files. ``get`` mirrors
    ``_get_file_content`` (None == 404); ``commit`` mirrors
    ``_commit_git_paths`` (no-op when unchanged)."""

    def __init__(self):
        self.files = {}

    def get(self, path):
        return self.files.get(path)

    def commit(self, path_contents, message):
        no_changes = all(self.files.get(p) == c for p, c in path_contents)
        for p, c in path_contents:
            self.files[p] = c
        return True, None, "sha", no_changes


def _install_store(monkeypatch, store):
    monkeypatch.setattr(_upload, "_get_file_content", lambda path: store.get(path))
    monkeypatch.setattr(_upload, "_commit_git_paths",
                        lambda pc, msg: store.commit(pc, msg))
    monkeypatch.setattr(_upload, "add_account_for_user", lambda *a, **k: None)
    monkeypatch.setattr(_upload, "record_upload", lambda *a, **k: None)
    monkeypatch.setattr(
        _upload, "_snaptrade_write_target_exists", lambda *_args: True,
    )


def _sample_entries():
    """Three distinct tenants — two SHARING the generic 'Schwab Account'
    label (the exact collision the cron fan-out log showed) plus a separate
    Alpaca account — each with a couple of trades + a snapshot line."""
    return [
        {
            "account_name": "Schwab Account", "user_id": 9,
            "tenant_id": TENANT_SCHWAB_5989, "skip_history": False,
            "history_df": pd.DataFrame([
                _row("Schwab Account", 9, "01/02/2025", "Buy", "AAPL", 10, 200.0, -2000.0,
                     tenant_id=TENANT_SCHWAB_5989, desc="APPLE INC"),
            ]),
            "current_df": _cur_df("AAPL", 10, 205.0),
            "balances_df": None,
        },
        {
            "account_name": "Schwab Account", "user_id": 9,
            "tenant_id": TENANT_SCHWAB_5167, "skip_history": False,
            "history_df": pd.DataFrame([
                _row("Schwab Account", 9, "01/03/2025", "Buy", "MSFT", 5, 400.0, -2000.0,
                     tenant_id=TENANT_SCHWAB_5167, desc="MICROSOFT"),
            ]),
            "current_df": _cur_df("MSFT", 5, 410.0),
            "balances_df": None,
        },
        {
            "account_name": "Alpaca Paper Account", "user_id": 18,
            "tenant_id": TENANT_ALPACA, "skip_history": True,  # positions only
            "history_df": None,
            "current_df": _cur_df("TSLA", 3, 250.0),
            "balances_df": None,
        },
    ]


def _clone_entries(entries):
    out = []
    for e in entries:
        c = dict(e)
        if c.get("history_df") is not None:
            c["history_df"] = c["history_df"].copy()
        c["current_df"] = c["current_df"].copy()
        out.append(c)
    return out


def test_seed_writers_share_one_reentrant_cluster_lock(monkeypatch):
    """The seed fetch/merge/commit critical section must be serialized.

    An outer webhook lock and the decorated batch writer may nest in the same
    thread, but they must acquire Postgres only once.
    """
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)
    events = []

    @contextmanager
    def _recording_lock(key):
        events.append(("enter", key))
        yield
        events.append(("exit", key))

    monkeypatch.setattr(_db, "advisory_lock", _recording_lock)

    with _upload.seed_write_lock():
        ok, err, _sha, _no_changes, _n = _upload.merge_and_push_seeds_batch(
            _clone_entries(_sample_entries()), commit_message="nightly batch",
        )

    assert ok, err
    assert events == [
        ("enter", _upload.SEED_WRITE_LOCK_KEY),
        ("exit", _upload.SEED_WRITE_LOCK_KEY),
    ]


def test_removed_snaptrade_account_cannot_restore_purged_history(monkeypatch):
    """A fetch waiting behind account deletion must discard every frame."""
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)
    monkeypatch.setattr(
        _upload, "_snaptrade_write_target_exists", lambda *_args: False,
    )
    fetched_history = pd.DataFrame([
        _row(
            "Schwab Account", 9, "01/04/2025", "Buy", "MSFT",
            1, 400.0, -400.0, tenant_id=TENANT_SCHWAB_5989,
        ),
    ])

    ok, err, history_rows, current_rows, marker, no_changes = (
        _upload.merge_and_push_seeds(
            "Schwab Account",
            fetched_history,
            None,
            commit_message="late sync after deletion",
            user_id=9,
            tenant_id=TENANT_SCHWAB_5989,
            snapshot_account_id="acct-removed",
            snapshot_generation=None,
        )
    )

    assert ok, err
    assert (history_rows, current_rows, marker, no_changes) == (
        0, 0, None, True,
    )
    assert store.files == {}


def test_removed_csv_tenant_cannot_restore_purged_history(monkeypatch):
    """A parsed upload waiting behind deletion must re-check ownership."""
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)
    lock_depths = []

    def _ownership_after_lock(*_args):
        lock_depths.append(getattr(_upload._seed_write_lock_state, "depth", 0))
        return False

    monkeypatch.setattr(
        _upload, "_tenant_write_target_owned", _ownership_after_lock,
    )
    parsed_history = pd.DataFrame([
        _row(
            "Schwab Account", 9, "01/04/2025", "Buy", "MSFT",
            1, 400.0, -400.0, tenant_id=TENANT_SCHWAB_5989,
        ),
    ])

    ok, err, history_rows, current_rows, marker, no_changes = (
        _upload.merge_and_push_seeds(
            "Schwab Account",
            parsed_history,
            None,
            commit_message="late CSV upload after deletion",
            user_id=9,
            tenant_id=TENANT_SCHWAB_5989,
            verify_tenant_owner=True,
        )
    )

    assert not ok
    assert err == "The selected account no longer exists."
    assert (history_rows, current_rows, marker, no_changes) == (
        0, 0, None, False,
    )
    assert lock_depths == [1]
    assert store.files == {}


def test_deferred_removed_snaptrade_account_cannot_restore_history(monkeypatch):
    """The nightly batch applies the same deletion fence to history-only rows."""
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)
    monkeypatch.setattr(
        _upload, "_snaptrade_write_target_exists", lambda *_args: False,
    )
    entry = {
        "account_name": "Schwab Account",
        "user_id": 9,
        "tenant_id": TENANT_SCHWAB_5989,
        "skip_history": False,
        "history_df": pd.DataFrame([
            _row(
                "Schwab Account", 9, "01/04/2025", "Buy", "MSFT",
                1, 400.0, -400.0, tenant_id=TENANT_SCHWAB_5989,
            ),
        ]),
        "current_df": None,
        "balances_df": None,
        "snapshot_account_id": "acct-removed",
        "snapshot_generation": None,
    }

    ok, err, marker, no_changes, pushed = (
        _upload.merge_and_push_seeds_batch(
            [entry], commit_message="late batch after deletion",
        )
    )

    assert ok, err
    assert (marker, no_changes, pushed) == (None, True, 0)
    assert store.files == {}


def test_superseded_snapshot_cannot_replace_newer_positions_but_keeps_history(
    monkeypatch,
):
    """An older broker read that reaches the lock last must not regress the
    replace-in-full snapshot; its append-only trade history is still useful."""
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)
    monkeypatch.setattr(
        _models,
        "snaptrade_snapshot_generation_is_current",
        lambda _uid, _account_id, generation: generation == 2,
    )

    ok, err, *_ = _upload.merge_and_push_seeds(
        "Schwab Account",
        None,
        _cur_df("AAPL", 20, 205.0),
        commit_message="newer webhook snapshot",
        user_id=9,
        tenant_id=TENANT_SCHWAB_5989,
        skip_history=True,
        snapshot_account_id="acct-1",
        snapshot_generation=2,
    )
    assert ok, err

    older_history = pd.DataFrame([
        _row(
            "Schwab Account", 9, "01/04/2025", "Buy", "MSFT",
            1, 400.0, -400.0, tenant_id=TENANT_SCHWAB_5989,
        ),
    ])
    ok, err, *_ = _upload.merge_and_push_seeds(
        "Schwab Account",
        older_history,
        _cur_df("AAPL", 10, 200.0),
        commit_message="older slow sync",
        user_id=9,
        tenant_id=TENANT_SCHWAB_5989,
        snapshot_account_id="acct-1",
        snapshot_generation=1,
    )
    assert ok, err

    current = pd.read_csv(io.StringIO(store.files[_upload.CURRENT_PATH]))
    assert current["Quantity"].astype(float).tolist() == [20.0]
    history = pd.read_csv(io.StringIO(store.files[_upload.HISTORY_PATH]))
    assert history["Symbol"].tolist() == ["MSFT"]


def test_deferred_batch_discards_only_superseded_snapshot(monkeypatch):
    """The cron's stale in-memory positions/balances are dropped under the
    short write lock while its monotonic history still enters the batch."""
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)
    monkeypatch.setattr(
        _models,
        "snaptrade_snapshot_generation_is_current",
        lambda _uid, _account_id, generation: generation == 2,
    )
    fresh = {
        "account_name": "Schwab Account",
        "user_id": 9,
        "tenant_id": TENANT_SCHWAB_5989,
        "skip_history": True,
        "history_df": None,
        "current_df": _cur_df("AAPL", 20, 205.0),
        "balances_df": None,
        "snapshot_account_id": "acct-1",
        "snapshot_generation": 2,
    }
    stale = {
        **fresh,
        "skip_history": False,
        "history_df": pd.DataFrame([
            _row(
                "Schwab Account", 9, "01/04/2025", "Buy", "MSFT",
                1, 400.0, -400.0, tenant_id=TENANT_SCHWAB_5989,
            ),
        ]),
        "current_df": _cur_df("AAPL", 10, 200.0),
        "snapshot_generation": 1,
    }

    ok, err, *_ = _upload.merge_and_push_seeds_batch(
        [fresh], commit_message="newer webhook-equivalent batch",
    )
    assert ok, err
    ok, err, *_ = _upload.merge_and_push_seeds_batch(
        [stale], commit_message="older cron batch",
    )
    assert ok, err

    current = pd.read_csv(io.StringIO(store.files[_upload.CURRENT_PATH]))
    assert current["Quantity"].astype(float).tolist() == [20.0]
    history = pd.read_csv(io.StringIO(store.files[_upload.HISTORY_PATH]))
    assert history["Symbol"].tolist() == ["MSFT"]


def test_batch_push_is_byte_identical_to_sequential_pushes(monkeypatch):
    entries = _sample_entries()

    # Sequential: one merge_and_push_seeds per account, each seeing the prior
    # push's committed state (exactly what the per-account cron did).
    seq_store = _FakeSeedStore()
    _install_store(monkeypatch, seq_store)
    for e in _clone_entries(entries):
        ok, err, _hr, _cr, _sha, _nc = _upload.merge_and_push_seeds(
            e["account_name"], e["history_df"], e["current_df"],
            commit_message=f"sync {e['account_name']}",
            user_id=e["user_id"], tenant_id=e["tenant_id"],
            skip_history=e["skip_history"], balances_df=e["balances_df"],
        )
        assert ok, err

    # Batched: one commit for all accounts.
    batch_store = _FakeSeedStore()
    _install_store(monkeypatch, batch_store)
    ok, err, _sha, no_changes, n_pushed = _upload.merge_and_push_seeds_batch(
        _clone_entries(entries), commit_message="nightly batch",
    )
    assert ok, err
    assert no_changes is False
    assert n_pushed == 3

    assert set(seq_store.files.keys()) == set(batch_store.files.keys())
    for path in seq_store.files:
        assert batch_store.files[path] == seq_store.files[path], (
            f"batched seed for {path} diverged from sequential result"
        )


def test_failed_multi_table_write_restores_prewrite_raw_tables(monkeypatch):
    """A later-table load failure must not leave earlier tables updated.

    The cron isolates a failed account by retrying smaller subsets. Without
    this rollback, those retries read the partially-written history table,
    preserve the failed account's new rows, and dispatch dbt over a book whose
    history/current/balance snapshots came from different sync attempts.
    """
    store = {
        _upload.HISTORY_PATH: "Symbol\nAAPL\n",
        _upload.CURRENT_PATH: "Symbol\nAAPL\n",
    }
    baseline = dict(store)
    writes = 0

    monkeypatch.setattr(
        _upload, "_get_file_content", lambda path: store.get(path),
    )

    def _write(path_contents):
        nonlocal writes
        writes += 1
        rows = list(path_contents)
        if writes == 1:
            # BigQuery commits this first table, then rejects the next load.
            path, content = rows[0]
            store[path] = content
            raise _upload.SeedStoreError(
                "BigQuery load into current_positions failed"
            )
        store.update(dict(rows))

    monkeypatch.setattr(_upload, "_seed_store_write", _write)
    monkeypatch.setattr(
        _upload,
        "_dispatch_warehouse_rebuild",
        lambda _reason: pytest.fail("failed write must not dispatch"),
    )

    ok, err, marker, no_changes = _upload._commit_git_paths(
        [
            (_upload.HISTORY_PATH, "Symbol\nNVDA\n"),
            (_upload.CURRENT_PATH, "Symbol\nNVDA\n"),
        ],
        "failing multi-table update",
    )

    assert ok is False
    assert "current_positions" in err
    assert marker is None and no_changes is False
    assert writes == 2
    assert store == baseline


def test_batch_push_preserves_every_tenant(monkeypatch):
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)
    _upload.merge_and_push_seeds_batch(
        _clone_entries(_sample_entries()), commit_message="nightly batch",
    )
    hist = _parse(store.files[HISTORY_PATH])
    cur = _parse(store.files[_upload.CURRENT_PATH])
    # Both Schwab tenants' history survived (not clobbered by the other).
    assert set(hist["tenant_id"]) == {TENANT_SCHWAB_5989, TENANT_SCHWAB_5167}
    assert set(hist["Symbol"]) == {"AAPL", "MSFT"}
    # All three tenants' snapshot lines present.
    assert set(cur["tenant_id"]) == {TENANT_SCHWAB_5989, TENANT_SCHWAB_5167, TENANT_ALPACA}
    assert set(cur["Symbol"]) == {"AAPL", "MSFT", "TSLA"}


def test_batch_push_carries_positions_all_preservation(monkeypatch):
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)
    initial = pd.concat([
        _cur_df("AAPL", 10, 100),
        _cur_df("912810TM0", 10, 980, sectype="Bond"),
        _cur_df("ESZ6", 1, 6100, sectype="Future"),
    ], ignore_index=True)
    ok, err, *_ = _upload.merge_and_push_seeds(
        "Schwab Account",
        None,
        initial,
        commit_message="initial positions/all success",
        user_id=9,
        tenant_id=TENANT_SCHWAB_5989,
        skip_history=True,
    )
    assert ok, err

    entry = {
        "account_name": "Schwab Account",
        "user_id": 9,
        "tenant_id": TENANT_SCHWAB_5989,
        "history_df": None,
        "current_df": _cur_df("AAPL", 11, 101),
        "balances_df": None,
        "skip_history": True,
        "preserve_current_security_types": (
            _upload.PRESERVE_SUPPLEMENTAL_SECURITY_TYPES,
        ),
    }
    ok, err, *_ = _upload.merge_and_push_seeds_batch(
        [entry], commit_message="positions/all temporarily unavailable",
    )
    assert ok, err
    current = _parse(store.files[_upload.CURRENT_PATH])
    assert set(current["Symbol"]) == {"AAPL", "912810TM0", "ESZ6"}


def test_batch_push_skips_entries_missing_tenant_id(monkeypatch):
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)
    entries = _clone_entries(_sample_entries())
    entries[0]["tenant_id"] = None  # invalid → must be skipped, not crash
    ok, err, _sha, no_changes, n_pushed = _upload.merge_and_push_seeds_batch(
        entries, commit_message="nightly batch",
    )
    assert ok, err
    assert n_pushed == 2
    cur = _parse(store.files[_upload.CURRENT_PATH])
    assert TENANT_SCHWAB_5989 not in set(cur["tenant_id"])


def test_batch_push_empty_is_noop(monkeypatch):
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)
    ok, err, sha, no_changes, n_pushed = _upload.merge_and_push_seeds_batch(
        [], commit_message="nothing",
    )
    assert ok is True and no_changes is True and n_pushed == 0 and sha is None
    assert store.files == {}


def test_intraday_history_only_entry_writes_only_trade_history(monkeypatch):
    """The intraday poll emits history-only entries (current_df=None). The batch
    must write ONLY trade_history.csv — NEVER the positions/balances snapshots —
    so an intraday cadence can't rebuild the warehouse on snapshot drift."""
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)

    entry = {
        "account_name": "Schwab Account", "user_id": 9,
        "tenant_id": TENANT_SCHWAB_5989, "skip_history": False,
        "push_history_only": True,
        "history_df": pd.DataFrame([
            _row("Schwab Account", 9, "07/10/2026", "Buy", "DAL", 100, 48.0, -4800.0,
                 tenant_id=TENANT_SCHWAB_5989, desc="DELTA AIR LINES"),
        ]),
        "current_df": None,   # history-only — no snapshot carried
        "balances_df": None,
    }
    ok, err, _sha, no_changes, n_pushed = _upload.merge_and_push_seeds_batch(
        [entry], commit_message="SnapTrade intraday poll sync: 1 account",
    )
    assert ok, err
    assert n_pushed == 1
    # ONLY the trade-history seed was touched.
    assert set(store.files.keys()) == {HISTORY_PATH}
    assert _upload.CURRENT_PATH not in store.files
    assert _upload.BALANCE_SEED_PATH not in store.files
    hist = _parse(store.files[HISTORY_PATH])
    assert set(hist["Symbol"]) == {"DAL"}


def test_merge_and_push_history_only_writes_only_trade_history(monkeypatch):
    """The inline single-account push (webhook weekend auto-sync) with
    current_df=None writes ONLY trade_history.csv — never the snapshots."""
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)
    hist = pd.DataFrame([
        _row("Schwab Account", 9, "07/11/2026", "Sell", "DAL", 100, 50.0, 5000.0,
             tenant_id=TENANT_SCHWAB_5989, desc="DELTA AIR LINES"),
    ])
    ok, err, hr, cr, _sha, no_changes = _upload.merge_and_push_seeds(
        "Schwab Account", hist, None, commit_message="weekend orders-only",
        user_id=9, tenant_id=TENANT_SCHWAB_5989, skip_history=False,
        balances_df=None,
    )
    assert ok, err
    assert set(store.files.keys()) == {HISTORY_PATH}
    assert _upload.CURRENT_PATH not in store.files


def test_merge_and_push_history_only_rejects_when_no_history(monkeypatch):
    """current_df=None AND no history = nothing to push → explicit error, no
    commit (guards against a history-only call that would write nothing)."""
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)
    ok, err, _hr, _cr, _sha, _nc = _upload.merge_and_push_seeds(
        "Schwab Account", None, None, commit_message="noop", user_id=9,
        tenant_id=TENANT_SCHWAB_5989, skip_history=False, balances_df=None,
    )
    assert ok is False
    assert store.files == {}


def _balance_df(account="Vanguard Account", tenant_id="snaptrade:example"):
    return pd.DataFrame([{
        "account": account,
        "user_id": 21,
        "tenant_id": tenant_id,
        "row_type": "account_total",
        "market_value": 1000.0,
        "cost_basis": "",
        "unrealized_pnl": "",
        "unrealized_pnl_pct": "",
        "percent_of_account": "",
    }], columns=_upload.BALANCE_SEED_COLUMNS)


def test_merge_and_push_accepts_balance_only_when_holdings_unavailable(monkeypatch):
    """A broker can withhold holdings while still returning an account total.

    Do not treat that balance as an empty history-only push, and do not
    replace the tenant's last known current-position snapshot. A balance
    row is what lets a new account leave the processing screen.
    """
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)
    monkeypatch.setattr(
        _models, "snaptrade_snapshot_generation_is_current",
        lambda *_args: True,
    )
    ok, err, *_ = _upload.merge_and_push_seeds(
        "Vanguard Account", None, _cur_df("VTI", 10, 100.0),
        commit_message="initial holdings", user_id=21,
        tenant_id="snaptrade:example", skip_history=True,
    )
    assert ok, err
    prior_current = store.files[_upload.CURRENT_PATH]

    ok, err, _hr, _cr, _sha, _nc = _upload.merge_and_push_seeds(
        "Vanguard Account", None, None,
        commit_message="holdings unavailable, balance available", user_id=21,
        tenant_id="snaptrade:example", skip_history=True,
        balances_df=_balance_df(),
        snapshot_account_id="example-account", snapshot_generation=1,
    )

    assert ok, err
    assert store.files[_upload.CURRENT_PATH] == prior_current
    balance = _parse(store.files[_upload.BALANCE_SEED_PATH])
    assert balance["row_type"].tolist() == ["account_total"]
    assert balance["market_value"].astype(float).tolist() == [1000.0]


def test_batch_accepts_balance_only_when_holdings_unavailable(monkeypatch):
    """The nightly deferred writer must keep the same balance-only account."""
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)
    monkeypatch.setattr(
        _models, "snaptrade_snapshot_generation_is_current",
        lambda *_args: True,
    )
    entry = {
        "account_name": "Vanguard Account",
        "user_id": 21,
        "tenant_id": "snaptrade:example",
        "history_df": None,
        "current_df": None,
        "balances_df": _balance_df(),
        "skip_history": True,
        "snapshot_account_id": "example-account",
        "snapshot_generation": 1,
    }

    ok, err, _sha, _no_changes, pushed = _upload.merge_and_push_seeds_batch(
        [entry], commit_message="nightly balance-only account",
    )

    assert ok, err
    assert pushed == 1
    assert set(store.files) == {_upload.BALANCE_SEED_PATH}
    balance = _parse(store.files[_upload.BALANCE_SEED_PATH])
    assert balance["tenant_id"].tolist() == ["snaptrade:example"]


def test_batch_discards_superseded_balance_only_snapshot(monkeypatch):
    """A slow balance-only read cannot overwrite a newer account value."""
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)
    monkeypatch.setattr(
        _models, "snaptrade_snapshot_generation_is_current",
        lambda _uid, _account_id, generation: generation == 2,
    )
    fresh = {
        "account_name": "Vanguard Account",
        "user_id": 21,
        "tenant_id": "snaptrade:example",
        "history_df": None,
        "current_df": None,
        "balances_df": _balance_df(),
        "skip_history": True,
        "snapshot_account_id": "example-account",
        "snapshot_generation": 2,
    }
    ok, err, *_ = _upload.merge_and_push_seeds_batch(
        [fresh], commit_message="newer balance",
    )
    assert ok, err
    prior_balance = store.files[_upload.BALANCE_SEED_PATH]

    stale = {
        **fresh,
        "balances_df": _balance_df().assign(market_value=500.0),
        "snapshot_generation": 1,
    }
    ok, err, _sha, no_changes, pushed = _upload.merge_and_push_seeds_batch(
        [stale], commit_message="older balance",
    )

    assert ok, err
    assert no_changes is True
    assert pushed == 0
    assert store.files[_upload.BALANCE_SEED_PATH] == prior_balance


def test_intraday_history_only_reruns_are_noop_when_no_new_fills(monkeypatch):
    """Re-polling the SAME fill (every 15 min) must be byte-stable → no commit,
    so a quiet market produces no dbt builds."""
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)

    def _entry():
        return {
            "account_name": "Schwab Account", "user_id": 9,
            "tenant_id": TENANT_SCHWAB_5989, "skip_history": False,
            "push_history_only": True,
            "history_df": pd.DataFrame([
                _row("Schwab Account", 9, "07/10/2026", "Buy", "DAL", 100, 48.0, -4800.0,
                     tenant_id=TENANT_SCHWAB_5989, desc="DELTA AIR LINES"),
            ]),
            "current_df": None, "balances_df": None,
        }

    ok1, _e1, _s1, nc1, _n1 = _upload.merge_and_push_seeds_batch(
        [_entry()], commit_message="intraday 1",
    )
    assert ok1 and nc1 is False           # first push lands the fill
    ok2, _e2, _s2, nc2, _n2 = _upload.merge_and_push_seeds_batch(
        [_entry()], commit_message="intraday 2",
    )
    assert ok2 and nc2 is True            # identical re-poll → no change → no build


def test_batch_skips_one_poison_account_and_writes_the_rest(monkeypatch):
    """One account whose merge raises must not discard the other accounts
    or fail the batch. That was the intraday cron's exit-1 path: any
    exception inside the fold marked every account seed_write_failed.
    """
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)
    real = _upload._merge_seed_with_existing

    def _boom(path, account_name, new_df, seed_columns, **kwargs):
        if kwargs.get("tenant_id") == TENANT_SCHWAB_5167:
            raise RuntimeError("poison frame")
        return real(path, account_name, new_df, seed_columns, **kwargs)

    monkeypatch.setattr(_upload, "_merge_seed_with_existing", _boom)
    skipped = []
    ok, err, _sha, no_changes, n_pushed = _upload.merge_and_push_seeds_batch(
        _sample_entries(), commit_message="intraday", skipped=skipped,
    )
    assert ok, err
    assert no_changes is False
    assert n_pushed == 2
    assert len(skipped) == 1
    assert skipped[0]["tenant_id"] == TENANT_SCHWAB_5167
    current = pd.read_csv(io.StringIO(store.files[_upload.CURRENT_PATH]))
    symbols = set(current["Symbol"].astype(str))
    assert symbols == {"AAPL", "TSLA"}
    history = pd.read_csv(io.StringIO(store.files[_upload.HISTORY_PATH]))
    assert set(history["Symbol"].astype(str)) == {"AAPL"}


def test_batch_bad_user_id_does_not_abort_siblings(monkeypatch):
    store = _FakeSeedStore()
    _install_store(monkeypatch, store)
    entries = _sample_entries()
    entries[1]["user_id"] = "demo-session:not-a-user"
    entries[1]["snapshot_account_id"] = "bad"
    skipped = []
    ok, err, _sha, _no_changes, n_pushed = _upload.merge_and_push_seeds_batch(
        entries, commit_message="intraday", skipped=skipped,
    )
    assert ok, err
    assert n_pushed == 2
    assert len(skipped) == 1
    assert skipped[0]["snapshot_account_id"] == "bad"
    current = pd.read_csv(io.StringIO(store.files[_upload.CURRENT_PATH]))
    assert "MSFT" not in set(current["Symbol"].astype(str))
    assert "AAPL" in set(current["Symbol"].astype(str))


def test_asts_estimated_fee_close_collapses_onto_the_real_fill():
    """8 opened, one real buy-to-close, one estimated-fee buy-to-close.

    The order is 8 × $0.45, −$366.33, dated the day before, with
    different OCC spacing. Price, date, and symbol spacing are why the
    old key kept both. Closing quantity must stay 8, and the statement
    amount must win.
    """
    tenant = "snaptrade:asts"
    symbol_est = "ASTS  260918C00058000"
    symbol_real = "ASTS260918C00058000"
    df = pd.DataFrame([
        _row(
            "Schwab", 9, "09/10/2026", "Buy to Open", symbol_real,
            8, 1.20, -966.0, tenant_id=tenant,
            desc="Bought to open ASTS 58C",
        ),
        _row(
            "Schwab", 9, "09/18/2026", "Buy to Close", symbol_est,
            8, 0.45, -366.33, tenant_id=tenant,
            desc="ASTS  260918C00058000 est. fee",
        ),
        _row(
            "Schwab", 9, "09/19/2026", "Buy to Close", symbol_real,
            8, 0.22, -180.50, tenant_id=tenant,
            desc="Bought to close ASTS 58C",
        ),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    assert len(out) == 2
    closes = out[out["Action"].str.lower().str.contains("close")]
    assert len(closes) == 1
    assert float(closes.iloc[0]["Amount"]) == -180.50
    assert "est. fee" not in str(closes.iloc[0]["Description"]).lower()
    opened = float(out[out["Action"].str.lower().str.contains("open")]["Quantity"].sum())
    closed = float(closes["Quantity"].sum())
    assert opened == 8
    assert closed == 8


def test_estimated_fee_shadow_keeps_a_lone_row_a_later_fill_and_other_accounts():
    tenant = "snaptrade:asts"
    symbol = "ASTS  260918C00058000"
    lone = pd.DataFrame([
        _row(
            "Schwab", 9, "09/18/2026", "Buy to Close", symbol,
            8, 0.45, -366.33, tenant_id=tenant,
            desc="ASTS  260918C00058000 est. fee",
        ),
    ])
    assert len(_upload._dedup_history_rows(lone, HISTORY_SEED_COLUMNS)) == 1

    same_day = pd.DataFrame([
        _row(
            "Schwab", 9, "09/18/2026", "Buy to Close", symbol,
            8, 0.45, -366.33, tenant_id=tenant,
            desc="ASTS  260918C00058000 est. fee",
        ),
        _row(
            "Schwab", 9, "09/18/2026", "Buy to Close", symbol,
            8, 0.22, -180.50, tenant_id=tenant,
            desc="Bought to close ASTS 58C",
        ),
    ])
    same = _upload._dedup_history_rows(same_day, HISTORY_SEED_COLUMNS)
    assert len(same) == 1
    assert float(same.iloc[0]["Amount"]) == -180.50

    week = pd.DataFrame([
        _row(
            "Schwab", 9, "09/01/2026", "Buy to Close", symbol,
            8, 0.45, -366.33, tenant_id=tenant,
            desc="ASTS  260918C00058000 est. fee",
        ),
        _row(
            "Schwab", 9, "09/10/2026", "Buy to Close", symbol,
            8, 0.22, -180.50, tenant_id=tenant,
            desc="Bought to close ASTS 58C",
        ),
    ])
    assert len(_upload._dedup_history_rows(week, HISTORY_SEED_COLUMNS)) == 2

    other = pd.DataFrame([
        _row(
            "Schwab", 9, "09/18/2026", "Buy to Close", symbol,
            8, 0.45, -366.33, tenant_id="snaptrade:a",
            desc="ASTS  260918C00058000 est. fee",
        ),
        _row(
            "Schwab", 9, "09/18/2026", "Buy to Close", symbol,
            8, 0.22, -180.50, tenant_id="snaptrade:b",
            desc="Bought to close ASTS 58C",
        ),
    ])
    assert len(_upload._dedup_history_rows(other, HISTORY_SEED_COLUMNS)) == 2

    sized = pd.DataFrame([
        _row(
            "Schwab", 9, "09/18/2026", "Buy to Close", symbol,
            8, 0.45, -366.33, tenant_id=tenant,
            desc="ASTS  260918C00058000 est. fee",
        ),
        _row(
            "Schwab", 9, "09/18/2026", "Buy to Close", symbol,
            800, 0.22, -180.50, tenant_id=tenant,
            desc="Bought to close ASTS 58C",
        ),
    ])
    assert len(_upload._dedup_history_rows(sized, HISTORY_SEED_COLUMNS)) == 2


def test_consecutive_same_size_closes_keep_both_trades():
    """Close 8, reopen, close 8 the next day. Both trades stay.

    The first close exists only as the order fill (8 × $0.45,
    −$366.33, ``est. fee``). The next day is a different premium
    (8 × $1.10) with its own order fill and a statement whose amount
    matches that gross. Quantity and a one-day gap used to treat the
    first order as a shadow of the second statement and delete it.
    """
    tenant = "snaptrade:asts"
    symbol = "ASTS260918C00058000"
    df = pd.DataFrame([
        _row(
            "Schwab", 9, "09/10/2026", "Buy to Open", symbol,
            8, 1.20, -966.0, tenant_id=tenant,
            desc="Bought to open ASTS 58C",
        ),
        _row(
            "Schwab", 9, "09/18/2026", "Buy to Close", symbol,
            8, 0.45, -366.33, tenant_id=tenant,
            desc="ASTS  260918C00058000 est. fee",
        ),
        _row(
            "Schwab", 9, "09/18/2026", "Buy to Open", symbol,
            8, 0.50, -406.0, tenant_id=tenant,
            desc="Bought to open ASTS 58C",
        ),
        _row(
            "Schwab", 9, "09/19/2026", "Buy to Close", symbol,
            8, 1.10, -886.40, tenant_id=tenant,
            desc="ASTS  260918C00058000 est. fee",
        ),
        # Statement price differs, so the exact-price dedup leaves the
        # order row in place. Its amount is the order gross ($880).
        _row(
            "Schwab", 9, "09/19/2026", "Buy to Close", symbol,
            8, 1.05, -880.00, tenant_id=tenant,
            desc="Bought to close ASTS 58C",
        ),
    ])
    out = _upload._dedup_history_rows(df, HISTORY_SEED_COLUMNS)
    closes = out[out["Action"].str.lower().str.contains("close")]
    assert len(closes) == 2
    first = closes[closes["Date"] == "09/18/2026"]
    second = closes[closes["Date"] == "09/19/2026"]
    assert len(first) == 1
    assert "est. fee" in str(first.iloc[0]["Description"]).lower()
    assert float(first.iloc[0]["Amount"]) == -366.33
    assert len(second) == 1
    assert float(second.iloc[0]["Amount"]) == -880.00
    assert "est. fee" not in str(second.iloc[0]["Description"]).lower()
    opened = float(out[out["Action"].str.lower().str.contains("open")]["Quantity"].sum())
    closed = float(closes["Quantity"].sum())
    assert opened == 16
    assert closed == 16
