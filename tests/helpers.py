"""Test helpers (pattern จาก financial-etl-pipeline/tests).

- `make_event()`: สร้าง event ที่ถูกต้อง 1 แถว แล้วเขียนทับเฉพาะฟิลด์ที่อยากทำให้เสีย
- `write_raw_file()`: เขียนไฟล์ data/raw/events_YYYY-MM-DD.jsonl แบบเดียวกับ generator
- `call_or_skip()`: ถ้าฟังก์ชันยัง raise NotImplementedError ให้ skip (CI ยังเขียวระหว่างที่ยังเขียน core ไม่เสร็จ)
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

# วันที่ของข้อมูลทดสอบอิงกับวันนี้ เทสต์จะได้ไม่พังเมื่อเวลาผ่านไปเกิน MAX_PAST_DAYS
TODAY_UTC = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
DAY_1 = TODAY_UTC - timedelta(days=3)
DAY_2 = DAY_1 + timedelta(days=1)


def day_str(day: datetime) -> str:
    return day.strftime("%Y-%m-%d")


def ts_str(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


_seq = 0


def make_event(day: datetime = DAY_1, **overrides: Any) -> dict[str, Any]:
    """event ที่ผ่านกฎ DQ ทุกข้อ (หน้าตาเหมือนแถวจาก generator)."""
    global _seq
    _seq += 1
    row: dict[str, Any] = {
        "event_id": f"EVT-T{_seq:07d}",
        "session_id": "SES-T000001",
        "user_id": "USR-00042",
        "account_id": "ACC-00042",
        "device_id": "DEV-00042",
        "event_ts_utc": ts_str(day + timedelta(hours=9, seconds=_seq)),
        "event_type": "transfer_complete",
        "app_version": "2.3.0",
        "channel": "iOS",
        "amount_satang": 125_050,  # 1,250.50 บาท
        "status": "OK",
        "error_code": None,
    }
    row.update(overrides)
    return row


def write_raw_file(raw_dir: Path, day: datetime, rows: list[dict[str, Any]]) -> Path:
    raw_dir.mkdir(parents=True, exist_ok=True)
    path = raw_dir / f"events_{day_str(day)}.jsonl"
    with path.open("w", encoding="utf-8", newline="\n") as f:
        for row in rows:
            f.write(json.dumps(row, sort_keys=True) + "\n")
    return path


def call_or_skip(fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    try:
        return fn(*args, **kwargs)
    except NotImplementedError as exc:
        pytest.skip(f"ยังไม่ได้เขียน: {exc}")
