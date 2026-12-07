"""Gold marts: ตัวเลขใน mart / dashboard ต้องตรงกับการคำนวณจาก silver ตรงๆ."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from datetime import timedelta
from pathlib import Path

import pytest

from pipeline import report
from pipeline.marts import MART_TABLES, build_marts, split_sql
from pipeline.run_all import run_all
from tests.helpers import DAY_1, DAY_2, day_str, make_event, write_raw_file


def _q(db: Path, sql: str) -> list[tuple]:
    with closing(sqlite3.connect(db)) as conn:
        return conn.execute(sql).fetchall()


def _write_users(raw: Path, n: int = 3) -> None:
    import json

    lines = [
        json.dumps({
            "user_id": f"USR-{i:05d}", "account_id": f"ACC-{i:05d}", "device_id": f"DEV-{i:05d}",
            "channel": "iOS", "signup_date": day_str(DAY_1 - timedelta(days=30)),
            "upgrades_to_v24": True, "full_name": "สมชาย ใจดี",
            "national_id": "1234567890123", "phone": "0812345678",
        })
        for i in range(1, n + 1)
    ]
    (raw / "dim_users.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")


def _tx(day, user: int, minute: int, thb: int) -> dict:
    return make_event(
        day,
        user_id=f"USR-{user:05d}",
        account_id=f"ACC-{user:05d}",
        event_type="transfer_complete",
        amount_satang=thb * 100,
        event_ts_utc=(day + timedelta(hours=10, minutes=minute)).strftime("%Y-%m-%dT%H:%M:%SZ"),
    )


@pytest.fixture
def db(workdir: Path) -> Path:
    raw = workdir / "raw"
    rows = [
        # USR-1: 4 ครั้งใน 30 นาที ครั้งละ 48,000 = structuring + เกินวงเงินที่รายการที่ 2
        *[_tx(DAY_1, 1, m, 48_000) for m in (0, 10, 20, 30)],
        # USR-2: 2 ครั้ง 30,000 + 25,000 = เกินวงเงินที่รายการที่ 2 แต่ไม่ใช่ structuring
        _tx(DAY_1, 2, 0, 30_000),
        _tx(DAY_1, 2, 5, 25_000),
        # USR-3: โอนเล็กน้อย ไม่เกินอะไรเลย
        *[_tx(DAY_1, 3, m, 1_000) for m in (0, 1, 2, 3, 4)],
        *[make_event(DAY_1) for _ in range(20)],
    ]
    write_raw_file(raw, DAY_1, rows)
    write_raw_file(raw, DAY_2, [make_event(DAY_2) for _ in range(20)])
    _write_users(raw)
    path = workdir / "w.db"
    run_all(raw_dir=raw, db_path=path)
    build_marts(db_path=path, raw_dir=raw)
    return path


def test_all_marts_built_and_rerun_is_idempotent(db: Path, workdir: Path) -> None:
    first = {t: _q(db, f"SELECT COUNT(*) FROM {t}")[0][0] for t in MART_TABLES}
    second = build_marts(db_path=db, raw_dir=workdir / "raw")
    assert first == second


def test_over_limit_marks_first_crossing_transfer(db: Path) -> None:
    rows = _q(db, "SELECT account_id, crossing_amount_satang, running_satang_at_crossing "
                  "FROM mart_over_limit ORDER BY account_id")
    assert rows == [
        ("ACC-00001", 4_800_000, 9_600_000),
        ("ACC-00002", 2_500_000, 5_500_000),
    ]


def test_structuring_needs_four_transfers_in_60_minutes(db: Path) -> None:
    rows = _q(db, "SELECT account_id, max_tx_in_60min FROM mart_structuring_alerts")
    assert rows == [("ACC-00001", 4)]


def test_customer_daily_reconciles_with_silver(db: Path) -> None:
    mart = _q(db, "SELECT SUM(n_events), SUM(transfer_satang) FROM mart_customer_daily")[0]
    silver = _q(db, "SELECT COUNT(*), SUM(CASE WHEN event_type = 'transfer_complete' "
                    "THEN amount_satang ELSE 0 END) FROM silver_events")[0]
    assert mart == silver


def test_dashboard_numbers_match_sql(db: Path) -> None:
    """เกณฑ์จบ Day 3: ตัวเลขบน dashboard ตรงกับผลจาก SQL บน silver/pipeline_runs."""
    k = report.kpis(db)
    read, silver, quarantined = _q(
        db, "SELECT SUM(rows_read), SUM(rows_silver), SUM(rows_quarantined) FROM pipeline_runs"
    )[0]
    assert (k["rows_read"], k["rows_silver"], k["rows_quarantined"]) == (read, silver, quarantined)
    assert k["transfer_satang"] == _q(
        db, "SELECT SUM(amount_satang) FROM silver_events WHERE event_type = 'transfer_complete'"
    )[0][0]
    share = {r["channel"]: r["n_events"] for r in report.channel_share(db)}
    assert share == dict(_q(db, "SELECT channel, COUNT(*) FROM silver_events GROUP BY channel"))
    assert k["n_over_limit"] == 2 and k["n_structuring_alerts"] == 1


def test_split_sql_ignores_semicolon_inside_comment_line() -> None:
    script = "-- note\nSELECT 1;\n\nSELECT ';';\n-- end\n"
    assert split_sql(script) == ["-- note\nSELECT 1;", "SELECT ';';"]
