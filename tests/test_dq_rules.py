"""เทสต์จาก spec ของ `validate_event_row()` (docstring ใน pipeline/contracts.py).

ทุกเทสต์จะ skip จนกว่าคุณจะเขียนฟังก์ชันนี้เสร็จ (ตอนนี้ยัง raise NotImplementedError)
พอเขียนเสร็จ รัน `python -m pytest tests/test_dq_rules.py -v` แล้วไล่แก้ทีละข้อ
"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pytest

from generator.generate_data import generate_dataset
from pipeline.contracts import (
    MAX_AMOUNT_SATANG,
    MAX_PAST_DAYS,
    MIN_AMOUNT_SATANG,
    RejectReason,
    parse_utc_timestamp,
    validate_event_row,
)
from tests.helpers import DAY_1, call_or_skip, make_event, ts_str

# สมมติว่า ingest ตอนเที่ยงคืนหลังจบวันของไฟล์ (โหลดตรงเวลา)
INGESTED_AT = DAY_1 + timedelta(days=1)


def check(row: dict) -> tuple[bool, str | None]:
    return call_or_skip(validate_event_row, row, INGESTED_AT)


# --- แถวที่ต้องผ่าน -----------------------------------------------------------

def test_valid_row_passes() -> None:
    assert check(make_event()) == (True, None)


def test_business_failure_is_not_a_dq_failure() -> None:
    """status FAILED ตอนแอปล่มคือเหตุการณ์จริง ต้องขึ้น silver ให้ detector จับ."""
    row = make_event(event_type="transfer_failed", status="FAILED", error_code="E503")
    assert check(row) == (True, None)


@pytest.mark.parametrize("amount", [MIN_AMOUNT_SATANG, MAX_AMOUNT_SATANG])
def test_amount_boundaries_are_inclusive(amount: int) -> None:
    assert check(make_event(amount_satang=amount)) == (True, None)


def test_clock_skew_within_tolerance_passes() -> None:
    row = make_event(event_ts_utc=ts_str(INGESTED_AT + timedelta(minutes=4)))
    assert check(row) == (True, None)


# --- กฎ 1: required fields --------------------------------------------------

@pytest.mark.parametrize(
    "field", ["event_id", "session_id", "user_id", "account_id", "device_id"]
)
@pytest.mark.parametrize("bad_value", [None, "", "   "])
def test_missing_required_field(field: str, bad_value: str | None) -> None:
    ok, reason = check(make_event(**{field: bad_value}))
    assert (ok, reason) == (False, RejectReason.MISSING_REQUIRED_FIELD)


def test_required_field_key_absent() -> None:
    row = make_event()
    del row["user_id"]
    assert check(row) == (False, RejectReason.MISSING_REQUIRED_FIELD)


# --- กฎ 2: event_type -------------------------------------------------------

@pytest.mark.parametrize("event_type", ["legacy_unknown_action", "", None, "APP_OPEN"])
def test_invalid_event_type(event_type: str | None) -> None:
    assert check(make_event(event_type=event_type)) == (
        False,
        RejectReason.INVALID_EVENT_TYPE,
    )


# --- กฎ 3: channel + app_version --------------------------------------------

@pytest.mark.parametrize(
    "overrides",
    [{"channel": "Web"}, {"channel": None}, {"app_version": "9.9.9"}, {"app_version": None}],
)
def test_invalid_channel_or_version(overrides: dict) -> None:
    assert check(make_event(**overrides)) == (
        False,
        RejectReason.INVALID_CHANNEL_OR_VERSION,
    )


# --- กฎ 4: amount_satang ----------------------------------------------------

@pytest.mark.parametrize(
    "amount",
    [-1, -250_000, MAX_AMOUNT_SATANG + 1, None, True, 100.5, "125050"],
    ids=["neg1", "neg", "over_max", "none", "bool", "float", "string"],
)
def test_invalid_amount(amount: object) -> None:
    assert check(make_event(amount_satang=amount)) == (False, RejectReason.INVALID_AMOUNT)


# --- กฎ 5: event_ts_utc -----------------------------------------------------

@pytest.mark.parametrize(
    "ts",
    [
        None,
        "",
        "not-a-date",
        "2026-11-12T14:05:00",  # ไม่มี timezone
        ts_str(INGESTED_AT + timedelta(minutes=6)),  # ล้ำอนาคตเกิน 5 นาที
        ts_str(INGESTED_AT + timedelta(days=3)),
        ts_str(INGESTED_AT - timedelta(days=MAX_PAST_DAYS + 1)),  # เก่าเกิน 365 วัน
    ],
    ids=["none", "empty", "garbage", "naive", "future_6min", "future_3d", "too_old"],
)
def test_invalid_timestamp(ts: str | None) -> None:
    assert check(make_event(event_ts_utc=ts)) == (False, RejectReason.INVALID_TIMESTAMP)


# --- เทียบกับข้อมูลจริงจาก generator -------------------------------------------

def test_generator_bad_rows_rejected_and_good_rows_pass(tmp_path: Path) -> None:
    """แถว EVT-BAD-* ทุกแถวต้องโดน reject และแถวอื่นต้องผ่านทั้งหมด.

    ไม่ได้อ่าน truth.json: ใช้แค่ prefix ของ event_id ที่ generator ตั้งให้แถวเสีย
    ingested_at = เที่ยงคืนหลังวันของไฟล์ (ถ้าใช้ datetime.now() แถว "อนาคต" ในไฟล์เดือน พ.ย.
    จะกลายเป็นอดีตไปแล้ว ดู docs/reuse_from_financial_etl.md หัวข้อ ingested_at)
    """
    import json

    generate_dataset(seed=42, days=30, out_dir=tmp_path)
    wrong: list[str] = []
    for path in sorted((tmp_path / "raw").glob("events_*.jsonl")):
        file_day = parse_utc_timestamp(path.stem.removeprefix("events_") + "T00:00:00Z")
        assert file_day is not None
        ingested_at = file_day + timedelta(days=1)
        for line in path.read_text(encoding="utf-8").splitlines():
            row = json.loads(line)
            ok, _ = call_or_skip(validate_event_row, row, ingested_at)
            expected_ok = not str(row.get("event_id", "")).startswith("EVT-BAD-")
            if ok != expected_ok:
                wrong.append(f"{path.name}: {row.get('event_id')} ok={ok}")
    assert wrong == [], f"{len(wrong)} rows judged wrong, first: {wrong[:5]}"
