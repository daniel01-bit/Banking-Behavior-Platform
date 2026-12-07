"""Query ทั้งหมดที่ dashboard ใช้ (แยกจาก UI เพื่อเทสต์ได้โดยไม่ต้องเปิด Streamlit).

กฎ: อ่านจากตาราง mart_* เท่านั้น ห้ามแตะ silver_events / silver_quarantine ตรงๆ
คืนค่าเป็น list ของ dict ธรรมดา แล้วให้ app.py แปลงเป็นตาราง/กราฟเอง
"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path


def _rows(db_path: Path, sql: str, params: tuple = ()) -> list[dict]:
    with closing(sqlite3.connect(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute(sql, params).fetchall()]


def kpis(db_path: Path) -> dict:
    """ตัวเลขสรุปหัว dashboard."""
    dq = _rows(
        db_path,
        """
        SELECT SUM(rows_read) AS rows_read, SUM(rows_silver) AS rows_silver,
               SUM(rows_quarantined) AS rows_quarantined,
               SUM(dq_gate_status = 'HALTED') AS halted_days, COUNT(*) AS days_loaded
        FROM mart_dq_daily
        """,
    )[0]
    money = _rows(
        db_path,
        """
        SELECT SUM(transfer_satang) AS transfer_satang,
               SUM(n_transfers_completed) AS n_transfers_completed,
               COUNT(DISTINCT user_id) AS n_active_users
        FROM mart_customer_daily
        """,
    )[0]
    counts = _rows(
        db_path,
        """
        SELECT (SELECT COUNT(*) FROM mart_over_limit)         AS n_over_limit,
               (SELECT COUNT(*) FROM mart_structuring_alerts) AS n_structuring_alerts,
               (SELECT COUNT(*) FROM mart_dormant_customers)  AS n_dormant_customers
        """,
    )[0]
    return dq | money | counts


def channel_share(db_path: Path) -> list[dict]:
    return _rows(
        db_path,
        """
        SELECT channel, SUM(n_events) AS n_events,
               SUM(n_transfers_completed) AS n_transfers_completed,
               ROUND(100.0 * SUM(n_events) / SUM(SUM(n_events)) OVER (), 2) AS share_pct
        FROM mart_channel_daily
        GROUP BY channel
        ORDER BY channel
        """,
    )


def channel_daily(db_path: Path) -> list[dict]:
    return _rows(
        db_path,
        "SELECT event_date, channel, n_events, share_of_events_pct FROM mart_channel_daily "
        "ORDER BY event_date, channel",
    )


def over_limit(db_path: Path) -> list[dict]:
    return _rows(
        db_path,
        """
        SELECT event_date, account_id, crossing_event_id, crossing_ts_utc,
               crossing_amount_satang / 100.0 AS crossing_amount_thb,
               running_satang_at_crossing / 100.0 AS running_thb_at_crossing,
               day_total_satang / 100.0 AS day_total_thb, n_transfers_day
        FROM mart_over_limit
        ORDER BY event_date, account_id
        """,
    )


def structuring_alerts(db_path: Path) -> list[dict]:
    return _rows(
        db_path,
        """
        SELECT event_date, account_id, first_window_start_utc, max_tx_in_60min,
               max_window_satang / 100.0 AS max_window_thb
        FROM mart_structuring_alerts
        ORDER BY event_date, account_id
        """,
    )


def dormant_customers(db_path: Path) -> list[dict]:
    return _rows(
        db_path,
        """
        SELECT user_id, account_id, channel, last_transfer_date, days_since_last_transfer
        FROM mart_dormant_customers
        ORDER BY days_since_last_transfer DESC, user_id
        """,
    )


def dq_trend(db_path: Path) -> list[dict]:
    return _rows(
        db_path,
        """
        SELECT run_date, rows_read, rows_silver, rows_quarantined,
               ROUND(100.0 * quarantine_rate, 2) AS quarantine_pct, dq_gate_status,
               duration_ms, last_run_at_utc, n_runs
        FROM mart_dq_daily
        ORDER BY run_date
        """,
    )


def quarantine_reasons(db_path: Path) -> list[dict]:
    return _rows(
        db_path,
        """
        SELECT reject_reason, SUM(n_rows) AS n_rows
        FROM mart_quarantine_reasons
        GROUP BY reject_reason
        ORDER BY n_rows DESC
        """,
    )
