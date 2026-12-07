"""Detectors: อ่านจาก Gold marts เท่านั้น (ห้ามอ่าน data/truth/truth.json เด็ดขาด).

แต่ละ detector คืนผลเป็นโครงสร้างง่ายๆ ให้ evaluate_truth.py เอาไปเทียบกับเฉลย
เกณฑ์ทั้งหมดเป็นค่าคงที่ด้านล่าง ตั้งจาก baseline ของข้อมูล ไม่ได้ตั้งจากไฟล์เฉลย
"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

# แอปล่ม: ชั่วโมงที่โอนพังเกิน 30% (ปกติ ~2%) และพังอย่างน้อย 3 รายการ (กันชั่วโมงที่มีโอนแค่ 1-2 รายการ)
OUTAGE_MIN_FAILURE_RATE = 0.30
OUTAGE_MIN_FAILED = 3

# release regression: confirm rate ต่ำกว่า 80% (ปกติ ~92%) ในวันที่มี start >= 30
# ต้องเป็นแบบนี้อย่างน้อย 3 วัน ถึงนับว่าเป็นปัญหาของเวอร์ชันนั้นจริง ไม่ใช่วันที่บังเอิญต่ำ
REGRESSION_MAX_CONFIRM_RATE = 0.80
REGRESSION_MIN_STARTS = 30
REGRESSION_MIN_BAD_DAYS = 3


def detect_outage_hours(conn: sqlite3.Connection) -> list[str]:
    rows = conn.execute(
        """
        SELECT hour_utc
        FROM mart_hourly_health
        WHERE failure_rate >= ? AND n_failed >= ?
        ORDER BY hour_utc
        """,
        (OUTAGE_MIN_FAILURE_RATE, OUTAGE_MIN_FAILED),
    ).fetchall()
    return [r[0] for r in rows]


def detect_release_regressions(conn: sqlite3.Connection) -> list[dict]:
    rows = conn.execute(
        """
        SELECT channel, app_version, MIN(event_date) AS first_bad_date,
               COUNT(*) AS n_bad_days, ROUND(AVG(confirm_rate), 4) AS avg_confirm_rate
        FROM mart_transfer_funnel_daily
        WHERE n_starts >= ? AND confirm_rate < ?
        GROUP BY channel, app_version
        HAVING COUNT(*) >= ?
        ORDER BY channel, app_version
        """,
        (REGRESSION_MIN_STARTS, REGRESSION_MAX_CONFIRM_RATE, REGRESSION_MIN_BAD_DAYS),
    ).fetchall()
    keys = ("channel", "app_version", "first_bad_date", "n_bad_days", "avg_confirm_rate")
    return [dict(zip(keys, r)) for r in rows]


def detect_structuring(conn: sqlite3.Connection) -> list[dict]:
    rows = conn.execute(
        """
        SELECT account_id, event_date, max_tx_in_60min, max_window_satang
        FROM mart_structuring_alerts
        ORDER BY event_date, account_id
        """
    ).fetchall()
    keys = ("account_id", "event_date", "max_tx_in_60min", "max_window_satang")
    return [dict(zip(keys, r)) for r in rows]


def run_detectors(db_path: Path = Path("warehouse.db")) -> dict:
    with closing(sqlite3.connect(db_path)) as conn:
        return {
            "app_outage": detect_outage_hours(conn),
            "release_regression": detect_release_regressions(conn),
            "structuring": detect_structuring(conn),
        }
