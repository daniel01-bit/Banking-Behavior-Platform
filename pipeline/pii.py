"""PDPA masking: ข้อมูลส่วนบุคคลใน dim_users.jsonl ห้ามลง warehouse แบบตัวจริง.

- national_id -> SHA-256 + salt (join/นับคนซ้ำได้ แต่ย้อนกลับเป็นเลขบัตรไม่ได้)
- phone       -> เหลือ 4 ตัวท้าย เช่น ******7727
- full_name   -> เหลือชื่อต้น + อักษรแรกของนามสกุล เช่น สมชาย ใ.
salt อ่านจาก env PII_SALT (ห้าม commit ค่าจริง) ถ้าไม่ตั้งจะใช้ค่าสำหรับ dev
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from pathlib import Path

DEV_SALT = "dev-only-salt-change-me"

DIM_USERS_DDL = """
CREATE TABLE IF NOT EXISTS dim_users (
    user_id           TEXT PRIMARY KEY,
    account_id        TEXT NOT NULL,
    device_id         TEXT NOT NULL,
    channel           TEXT NOT NULL,
    signup_date       TEXT NOT NULL,
    upgrades_to_v24   INTEGER NOT NULL,
    full_name_masked  TEXT,
    national_id_hash  TEXT,
    phone_masked      TEXT
) STRICT;
"""


def get_salt() -> str:
    return os.environ.get("PII_SALT", DEV_SALT)


def hash_national_id(national_id: str | None, salt: str) -> str | None:
    if not national_id:
        return None
    digits = "".join(ch for ch in str(national_id) if ch.isdigit())  # 1-2345-... กับ 12345... ได้ hash เดียวกัน
    return hashlib.sha256((salt + digits).encode("utf-8")).hexdigest()


def mask_phone(phone: str | None) -> str | None:
    if not phone:
        return None
    digits = "".join(ch for ch in str(phone) if ch.isdigit())
    if len(digits) <= 4:
        return "*" * len(digits)
    return "*" * (len(digits) - 4) + digits[-4:]


def mask_name(full_name: str | None) -> str | None:
    if not full_name or not str(full_name).strip():
        return None
    parts = str(full_name).split()
    if len(parts) == 1:
        return parts[0]
    return f"{parts[0]} {parts[-1][0]}."


def mask_user(row: dict, salt: str) -> tuple:
    """แปลง 1 แถวของ dim_users.jsonl เป็น tuple ที่ปลอดภัยสำหรับลงตาราง dim_users."""
    return (
        row["user_id"],
        row["account_id"],
        row["device_id"],
        row["channel"],
        row["signup_date"],
        int(bool(row.get("upgrades_to_v24"))),
        mask_name(row.get("full_name")),
        hash_national_id(row.get("national_id"), salt),
        mask_phone(row.get("phone")),
    )


def load_dim_users(conn: sqlite3.Connection, raw_dir: Path) -> int:
    """โหลด dim_users แบบ masked (ลบแล้วใส่ใหม่ทั้งตาราง = รันซ้ำได้) คืนจำนวนแถว.

    ต้องเรียกภายใน `with conn:` ของคนเรียก จะได้อยู่ใน transaction เดียวกับ mart
    """
    path = Path(raw_dir) / "dim_users.jsonl"
    salt = get_salt()
    with path.open(encoding="utf-8") as f:
        rows = [mask_user(json.loads(line), salt) for line in f if line.strip()]

    conn.execute(DIM_USERS_DDL)
    conn.execute("DELETE FROM dim_users")
    conn.executemany("INSERT INTO dim_users VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
    return len(rows)
