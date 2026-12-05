"""Data contracts, SQLite DDL schemas, and Data Quality (DQ) rules.

- ค่าคงที่ของ data contract (event_type, channel, ขอบเขตเงิน/เวลา, DQ gate)
- DDL ของ SQLite 4 ตาราง: raw_events, silver_events, silver_quarantine, pipeline_runs
- `validate_event_row()`: กฎ DQ ระดับแถว 5 ข้อ (กฎที่ 6 DUPLICATE_EVENT อยู่ใน pipeline/load.py)
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

# ---------------------------------------------------------------------------
# 1. Domain Constants & Data Contract Limits
# ---------------------------------------------------------------------------

VALID_EVENT_TYPES: frozenset[str] = frozenset(
    {
        "app_open",
        "transfer_start",
        "transfer_confirm",
        "transfer_complete",
        "transfer_failed",
    }
)

VALID_CHANNELS: frozenset[str] = frozenset({"Android", "iOS"})
VALID_APP_VERSIONS: frozenset[str] = frozenset({"2.3.0", "2.4.0"})
VALID_STATUSES: frozenset[str] = frozenset({"OK", "FAILED"})

# เก็บเงินเป็น INTEGER หน่วยสตางค์ (1 บาท = 100 สตางค์) ห้ามใช้ FLOAT
MIN_AMOUNT_SATANG: int = 0
MAX_AMOUNT_SATANG: int = 10_000_000_000  # 100,000,000.00 THB (100 ล้านบาท)

# เกณฑ์รายงานธุรกรรม (50,000 บาท = 5,000,000 สตางค์) สำหรับโจทย์ Structuring
STRUCTURING_REPORT_LIMIT_SATANG: int = 5_000_000

# เกณฑ์เวลาที่ยอมรับได้สำหรับ event_ts_utc เทียบกับ ingested_at_utc
FUTURE_TS_TOLERANCE_SECONDS: int = 300  # ยอมให้ clock skew ล้ำหน้าไม่เกิน 5 นาที
MAX_PAST_DAYS: int = 365

# ประตู DQ Circuit Breaker: ถ้าแถวเสียเกิน 15% ของรอบนั้น -> HALT ไม่ปล่อยขึ้น Gold
DQ_MAX_QUARANTINE_RATE: float = 0.15


class RejectReason:
    """เหตุผลมาตรฐานสำหรับตาราง silver_quarantine (ห้าม drop แถวเสียทิ้งเงียบๆ)."""

    MISSING_REQUIRED_FIELD = "MISSING_REQUIRED_FIELD"
    INVALID_EVENT_TYPE = "INVALID_EVENT_TYPE"
    INVALID_CHANNEL_OR_VERSION = "INVALID_CHANNEL_OR_VERSION"
    INVALID_AMOUNT = "INVALID_AMOUNT"
    INVALID_TIMESTAMP = "INVALID_TIMESTAMP"
    DUPLICATE_EVENT = "DUPLICATE_EVENT"


# ---------------------------------------------------------------------------
# 2. SQLite Table Schemas (4 Core Tables: Raw -> Silver + Quarantine + Runs)
#
# ชนิดข้อมูลของ SQLite มีแค่ TEXT / INTEGER / REAL / BLOB:
#   - id และข้อความ -> TEXT
#   - เวลา -> TEXT แบบ ISO-8601 UTC (เช่น '2026-11-12T14:05:00+00:00') เรียงตามตัวอักษรได้ถูกต้อง
#   - วันที่ -> TEXT 'YYYY-MM-DD'
#   - เงิน -> INTEGER หน่วยสตางค์ (SQLite INTEGER เก็บได้ถึง 8 ไบต์ = BIGINT)
#   - อัตราส่วน -> REAL
# ตาราง STRICT: ใส่ชนิดผิด (เช่น 100.5 หรือ 'abc' ลงคอลัมน์เงิน) จะ error ทันที ไม่เก็บเงียบๆ
# raw_events ไม่ STRICT โดยตั้งใจ: ชั้น raw ต้องรับค่าดิบได้ทุกแบบ แม้จะเสีย
# ---------------------------------------------------------------------------

RAW_EVENTS_DDL = """
CREATE TABLE IF NOT EXISTS raw_events (
    batch_id         TEXT NOT NULL,
    source_file      TEXT NOT NULL,
    ingested_at_utc  TEXT NOT NULL,
    event_id         TEXT,
    session_id       TEXT,
    user_id          TEXT,
    account_id       TEXT,
    device_id        TEXT,
    event_ts_utc     TEXT,
    event_type       TEXT,
    app_version      TEXT,
    channel          TEXT,
    amount_satang,                  -- ไม่ระบุชนิด: เก็บค่าดิบตามที่มา ไม่แปลง
    status           TEXT,
    error_code       TEXT
);
"""

SILVER_EVENTS_DDL = """
CREATE TABLE IF NOT EXISTS silver_events (
    event_id         TEXT PRIMARY KEY,
    session_id       TEXT NOT NULL,
    user_id          TEXT NOT NULL,
    account_id       TEXT NOT NULL,
    device_id        TEXT NOT NULL,
    event_ts_utc     TEXT NOT NULL,
    event_date       TEXT NOT NULL,
    event_type       TEXT NOT NULL,
    app_version      TEXT NOT NULL,
    channel          TEXT NOT NULL,
    amount_satang    INTEGER NOT NULL CHECK (amount_satang >= 0),
    status           TEXT NOT NULL CHECK (status IN ('OK', 'FAILED')),
    error_code       TEXT,
    batch_id         TEXT NOT NULL,
    ingested_at_utc  TEXT NOT NULL
) STRICT;
"""

SILVER_QUARANTINE_DDL = """
CREATE TABLE IF NOT EXISTS silver_quarantine (
    batch_id            TEXT NOT NULL,
    source_file         TEXT NOT NULL,
    event_id            TEXT,
    reject_reason       TEXT NOT NULL,
    raw_payload         TEXT NOT NULL,
    quarantined_at_utc  TEXT NOT NULL
) STRICT;
"""

PIPELINE_RUNS_DDL = """
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id            TEXT PRIMARY KEY,
    run_date          TEXT NOT NULL,
    rows_read         INTEGER NOT NULL,
    rows_silver       INTEGER NOT NULL,
    rows_quarantined  INTEGER NOT NULL,
    quarantine_rate   REAL NOT NULL,
    dq_gate_status    TEXT NOT NULL CHECK (dq_gate_status IN ('PASS', 'HALTED')),
    duration_ms       INTEGER NOT NULL,
    started_at_utc    TEXT NOT NULL
) STRICT;
"""

ALL_CORE_DDLS: tuple[str, ...] = (
    RAW_EVENTS_DDL,
    SILVER_EVENTS_DDL,
    SILVER_QUARANTINE_DDL,
    PIPELINE_RUNS_DDL,
)


# ---------------------------------------------------------------------------
# 3. Row-Level DQ Validator
# ---------------------------------------------------------------------------

def parse_utc_timestamp(raw_ts: Any) -> datetime | None:
    """แปลง ISO-8601 string (เช่น '2026-11-12T14:05:00Z') เป็น UTC datetime."""
    if not isinstance(raw_ts, str) or not raw_ts.strip():
        return None
    try:
        dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return None  # บังคับต้องมี timezone เสมอ กันบั๊ก local time ปน UTC
    return dt.astimezone(timezone.utc)


def validate_event_row(
    row: dict[str, Any],
    ingested_at_utc: datetime,
) -> tuple[bool, str | None]:
    """ตรวจแถว 1 แถวก่อนขึ้น silver ด้วยกฎ 5 ข้อ (คืนเหตุผลของกฎแรกที่ไม่ผ่าน).

    Returns:
        (True, None) ถ้าผ่านทุกกฎ, (False, RejectReason.*) ถ้าไม่ผ่าน
    ingested_at_utc คือเวลาอ้างอิงของกฎเวลา (ดู docs/decision_log.md) ไม่ใช่ datetime.now()
    status == 'FAILED' ไม่ถือว่าเสีย: เป็นเหตุการณ์จริงที่ต้องขึ้น silver
    """
    # กฎ 1: required fields
    for field in ("event_id","session_id","user_id","account_id","device_id") :
        value = row.get(field)
        if value is None or str(value).strip() =="":
            return False , RejectReason.MISSING_REQUIRED_FIELD
    # กฎ 2: event_type
    if row.get("event_type") not in VALID_EVENT_TYPES :
        return False, RejectReason.INVALID_EVENT_TYPE
    # กฎ 3 : valid_channel
    if (row.get("channel") not in VALID_CHANNELS or row.get("app_version") not in VALID_APP_VERSIONS ) :
        return False ,RejectReason.INVALID_CHANNEL_OR_VERSION
    # กฎ 4 : amount_satang
    amoung = row.get("amount_satang")
    if( not isinstance(amoung,int) or isinstance(amoung,bool) or not (MIN_AMOUNT_SATANG <= amoung <= MAX_AMOUNT_SATANG) ) :
        return False , RejectReason.INVALID_AMOUNT

    # rule 5 : event_ts_utc
    event_ts = parse_utc_timestamp(row.get("event_ts_utc"))
    if event_ts is None :
        return False,RejectReason.INVALID_TIMESTAMP
    if event_ts > ingested_at_utc + timedelta(seconds=FUTURE_TS_TOLERANCE_SECONDS):
        return False , RejectReason.INVALID_TIMESTAMP
    if event_ts < ingested_at_utc - timedelta(days=MAX_PAST_DAYS):
        return False,RejectReason.INVALID_TIMESTAMP


    return True,None
