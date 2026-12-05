"""เทสต์จาก spec ของ `load_day()`: รันซ้ำได้, dedup, late arrival, DQ gate, reconciliation.

Pattern เดียวกับ financial-etl-pipeline/tests/test_rerun_indicators.py:
ทำงานใน tmp_path, เขียนไฟล์ raw ปลอมเอง, รัน pipeline จริง แล้วเปิด SQLite ดูผล

ทุกเทสต์จะ skip จนกว่าจะมี `pipeline/load.py` ที่มีฟังก์ชัน `load_day`
ถ้าคุณตั้งชื่อไฟล์หรือ signature ต่างจากนี้ ให้แก้แค่ `_run_day()` ข้างล่างที่เดียว
"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from pipeline.contracts import DQ_MAX_QUARANTINE_RATE, RejectReason
from tests.helpers import (
    DAY_1,
    DAY_2,
    call_or_skip,
    day_str,
    make_event,
    write_raw_file,
)


def _run_day(db_path: Path, raw_dir: Path, day: str) -> None:
    """จุดเดียวที่ผูกกับ signature ของคุณ."""
    load = pytest.importorskip("pipeline.load", reason="ยังไม่มี pipeline/load.py")
    if not hasattr(load, "load_day"):
        pytest.skip("pipeline/load.py ยังไม่มี load_day")
    call_or_skip(load.load_day, day, raw_dir=raw_dir, db_path=db_path)


def _q(db_path: Path, sql: str, params: tuple = ()) -> list[tuple]:
    with closing(sqlite3.connect(db_path)) as conn:
        return conn.execute(sql, params).fetchall()


def _count(db_path: Path, table: str) -> int:
    return _q(db_path, f"SELECT COUNT(*) FROM {table}")[0][0]


@pytest.fixture
def paths(workdir: Path) -> tuple[Path, Path]:
    return workdir / "warehouse.db", workdir / "data" / "raw"


def _good_rows(n: int, day=DAY_1) -> list[dict]:
    return [make_event(day) for _ in range(n)]


def test_rerun_same_day_changes_nothing(paths) -> None:
    db, raw = paths
    rows = _good_rows(20) + [make_event(user_id=None)]  # 1 แถวเสีย = 4.8% < 15%
    write_raw_file(raw, DAY_1, rows)

    _run_day(db, raw, day_str(DAY_1))
    first = (
        _count(db, "silver_events"),
        _count(db, "silver_quarantine"),
        _q(db, "SELECT SUM(amount_satang) FROM silver_events")[0][0],
    )
    _run_day(db, raw, day_str(DAY_1))
    second = (
        _count(db, "silver_events"),
        _count(db, "silver_quarantine"),
        _q(db, "SELECT SUM(amount_satang) FROM silver_events")[0][0],
    )

    assert first == (20, 1, 20 * 125_050)
    assert second == first, "รันซ้ำแล้ว silver หรือ quarantine เปลี่ยน แปลว่ายังไม่ idempotent"
    assert _count(db, "pipeline_runs") == 2, "ทุกการรันต้องมีบันทึกใน pipeline_runs"


def test_reconciliation_every_row_is_accounted_for(paths) -> None:
    """rows_read = rows_silver + rows_quarantined: ไม่มีแถวหายเงียบ."""
    db, raw = paths
    rows = _good_rows(30) + [make_event(amount_satang=-5)]
    write_raw_file(raw, DAY_1, rows)

    _run_day(db, raw, day_str(DAY_1))

    read, silver, quarantined = _q(
        db,
        "SELECT rows_read, rows_silver, rows_quarantined FROM pipeline_runs "
        "ORDER BY rowid DESC LIMIT 1",
    )[0]
    assert read == len(rows)
    assert read == silver + quarantined


def test_duplicate_event_id_kept_once_and_quarantined(paths) -> None:
    db, raw = paths
    rows = _good_rows(20)
    rows.append(dict(rows[0]))  # event_id ซ้ำ แบบที่ generator ใส่ไว้ 3%
    write_raw_file(raw, DAY_1, rows)

    _run_day(db, raw, day_str(DAY_1))

    assert _count(db, "silver_events") == 20
    reasons = [r[0] for r in _q(db, "SELECT reject_reason FROM silver_quarantine")]
    assert RejectReason.DUPLICATE_EVENT in ";".join(reasons)


def test_valid_row_not_lost_when_earlier_copy_is_bad(paths) -> None:
    """บทเรียนจาก financial-etl transform.py: เช็ก duplicate เฉพาะแถวที่ผ่านกฎอื่นแล้ว."""
    db, raw = paths
    good = make_event()
    bad_copy = dict(good, amount_satang=-1)  # event_id เดียวกัน แต่เสีย และมาก่อน
    write_raw_file(raw, DAY_1, [bad_copy, good] + _good_rows(20))

    _run_day(db, raw, day_str(DAY_1))

    ids = {r[0] for r in _q(db, "SELECT event_id FROM silver_events")}
    assert good["event_id"] in ids


def test_business_failures_reach_silver(paths) -> None:
    db, raw = paths
    failed = make_event(event_type="transfer_failed", status="FAILED", error_code="E503")
    write_raw_file(raw, DAY_1, _good_rows(20) + [failed])

    _run_day(db, raw, day_str(DAY_1))

    assert _q(db, "SELECT status FROM silver_events WHERE event_id = ?", (failed["event_id"],)) == [
        ("FAILED",)
    ]


def test_late_arrival_keeps_its_real_event_date(paths) -> None:
    """event ของวันที่ 1 ที่มาอยู่ในไฟล์วันที่ 2 ต้องได้ event_date ของวันที่ 1."""
    db, raw = paths
    late = make_event(DAY_1)
    write_raw_file(raw, DAY_1, _good_rows(20, DAY_1))
    write_raw_file(raw, DAY_2, _good_rows(20, DAY_2) + [late])

    _run_day(db, raw, day_str(DAY_1))
    _run_day(db, raw, day_str(DAY_2))

    assert _count(db, "silver_events") == 41
    (event_date,) = _q(
        db, "SELECT event_date FROM silver_events WHERE event_id = ?", (late["event_id"],)
    )[0]
    assert str(event_date) == day_str(DAY_1)


def test_dq_gate_halts_bad_batch(paths) -> None:
    db, raw = paths
    n_bad = 3
    n_good = 10  # 3/13 = 23% > 15%
    assert n_bad / (n_bad + n_good) > DQ_MAX_QUARANTINE_RATE
    rows = _good_rows(n_good) + [make_event(event_type="legacy_unknown_action") for _ in range(n_bad)]
    write_raw_file(raw, DAY_1, rows)

    try:
        _run_day(db, raw, day_str(DAY_1))
    except pytest.skip.Exception:
        raise
    except Exception:
        pass  # จะ raise หรือไม่ก็ได้ ขอแค่บันทึก HALTED และไม่ปล่อยแถวขึ้น silver

    assert _q(db, "SELECT dq_gate_status FROM pipeline_runs ORDER BY rowid DESC LIMIT 1") == [
        ("HALTED",)
    ]
    assert _count(db, "silver_events") == 0
