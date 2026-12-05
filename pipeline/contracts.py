"""Data contracts, DuckDB DDL schemas, and Data Quality (DQ) rules.

Day 1: ตรวจสอบค่าคงที่และ DDL ด้านล่างให้เข้าใจครบทุกคอลัมน์
Day 2 (เขียนด้วยมือเอง): เติมตรรกะกฎ DQ 6 ข้อในฟังก์ชัน `validate_event_row()`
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

# เก็บเงินเป็น BIGINT หน่วยสตางค์ (1 บาท = 100 สตางค์) ห้ามใช้ FLOAT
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
# 2. DuckDB Table Schemas (4 Core Tables: Raw -> Silver + Quarantine + Runs)
# ---------------------------------------------------------------------------

RAW_EVENTS_DDL = """
CREATE TABLE IF NOT EXISTS raw_events (
    batch_id         VARCHAR NOT NULL,
    source_file      VARCHAR NOT NULL,
    ingested_at_utc  TIMESTAMPTZ NOT NULL,
    event_id         VARCHAR,
    session_id       VARCHAR,
    user_id          VARCHAR,
    account_id       VARCHAR,
    device_id        VARCHAR,
    event_ts_utc     VARCHAR,
    event_type       VARCHAR,
    app_version      VARCHAR,
    channel          VARCHAR,
    amount_satang    BIGINT,
    status           VARCHAR,
    error_code       VARCHAR
);
"""

SILVER_EVENTS_DDL = """
CREATE TABLE IF NOT EXISTS silver_events (
    event_id         VARCHAR PRIMARY KEY,
    session_id       VARCHAR NOT NULL,
    user_id          VARCHAR NOT NULL,
    account_id       VARCHAR NOT NULL,
    device_id        VARCHAR NOT NULL,
    event_ts_utc     TIMESTAMPTZ NOT NULL,
    event_date       DATE NOT NULL,
    event_type       VARCHAR NOT NULL,
    app_version      VARCHAR NOT NULL,
    channel          VARCHAR NOT NULL,
    amount_satang    BIGINT NOT NULL,
    status           VARCHAR NOT NULL,
    error_code       VARCHAR,
    batch_id         VARCHAR NOT NULL,
    ingested_at_utc  TIMESTAMPTZ NOT NULL
);
"""

SILVER_QUARANTINE_DDL = """
CREATE TABLE IF NOT EXISTS silver_quarantine (
    batch_id            VARCHAR NOT NULL,
    source_file         VARCHAR NOT NULL,
    event_id            VARCHAR,
    reject_reason       VARCHAR NOT NULL,
    raw_payload         VARCHAR NOT NULL,
    quarantined_at_utc  TIMESTAMPTZ NOT NULL
);
"""

PIPELINE_RUNS_DDL = """
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id            VARCHAR PRIMARY KEY,
    run_date          DATE NOT NULL,
    rows_read         INTEGER NOT NULL,
    rows_silver       INTEGER NOT NULL,
    rows_quarantined  INTEGER NOT NULL,
    quarantine_rate   DOUBLE NOT NULL,
    dq_gate_status    VARCHAR NOT NULL,  -- 'PASS' หรือ 'HALTED'
    duration_ms       INTEGER NOT NULL,
    started_at_utc    TIMESTAMPTZ NOT NULL
);
"""

ALL_CORE_DDLS: tuple[str, ...] = (
    RAW_EVENTS_DDL,
    SILVER_EVENTS_DDL,
    SILVER_QUARANTINE_DDL,
    PIPELINE_RUNS_DDL,
)


# ---------------------------------------------------------------------------
# 3. Row-Level DQ Validator (Day 2: ให้ Daniel เขียนเอง!)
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
