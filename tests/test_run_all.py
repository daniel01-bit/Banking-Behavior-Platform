"""เทสต์ run_all(): วนทุกไฟล์ตามลำดับวัน, รันซ้ำได้, วัน HALTED ไม่หยุดวันอื่น."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from tests.helpers import DAY_1, DAY_2, day_str, make_event, write_raw_file


def _run_all(raw_dir: Path, db_path: Path) -> dict[str, str]:
    mod = pytest.importorskip("pipeline.run_all", reason="ยังไม่มี pipeline/run_all.py")
    return mod.run_all(raw_dir=raw_dir, db_path=db_path)


def _count(db_path: Path, sql: str) -> int:
    with closing(sqlite3.connect(db_path)) as conn:
        return conn.execute(sql).fetchone()[0]


def test_run_all_loads_every_day_in_order(workdir: Path) -> None:
    raw, db = workdir / "raw", workdir / "w.db"
    write_raw_file(raw, DAY_2, [make_event(DAY_2) for _ in range(5)])
    write_raw_file(raw, DAY_1, [make_event(DAY_1) for _ in range(5)])

    results = _run_all(raw, db)

    assert list(results) == [day_str(DAY_1), day_str(DAY_2)]
    assert _count(db, "SELECT COUNT(*) FROM silver_events") == 10
    assert _count(db, "SELECT COUNT(*) FROM raw_events") == 10


def test_run_all_twice_is_idempotent(workdir: Path) -> None:
    raw, db = workdir / "raw", workdir / "w.db"
    write_raw_file(
        raw, DAY_1, [make_event(DAY_1) for _ in range(20)] + [make_event(DAY_1, user_id=None)]  # 1/21 = 4.8%
    )

    _run_all(raw, db)
    _run_all(raw, db)

    assert _count(db, "SELECT COUNT(*) FROM silver_events") == 20
    assert _count(db, "SELECT COUNT(*) FROM silver_quarantine") == 1
    assert _count(db, "SELECT COUNT(*) FROM raw_events") == 21
    assert _count(db, "SELECT COUNT(*) FROM pipeline_runs") == 2


def test_halted_day_does_not_stop_next_day(workdir: Path) -> None:
    raw, db = workdir / "raw", workdir / "w.db"
    write_raw_file(raw, DAY_1, [make_event(DAY_1, event_type="bad") for _ in range(5)])
    write_raw_file(raw, DAY_2, [make_event(DAY_2) for _ in range(5)])

    results = _run_all(raw, db)

    assert results == {day_str(DAY_1): "HALTED", day_str(DAY_2): "PASS"}
    assert _count(db, "SELECT COUNT(*) FROM silver_events") == 5
