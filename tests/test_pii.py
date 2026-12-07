"""PDPA masking: ข้อมูลส่วนบุคคลตัวจริงต้องไม่หลุดลง warehouse."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

from generator.generate_data import generate_dataset
from pipeline.pii import hash_national_id, load_dim_users, mask_name, mask_phone


def test_mask_phone_keeps_last_four() -> None:
    assert mask_phone("0812345678") == "******5678"
    assert mask_phone("081-234-5678") == "******5678"
    assert mask_phone(None) is None


def test_hash_is_stable_salted_and_ignores_dashes() -> None:
    a = hash_national_id("1234567890123", "salt-a")
    assert a == hash_national_id("1-2345-67890-12-3", "salt-a")
    assert a != hash_national_id("1234567890123", "salt-b")
    assert len(a) == 64 and "1234567890123" not in a


def test_mask_name() -> None:
    assert mask_name("สมชาย ใจดี") == "สมชาย ใ."
    assert mask_name("") is None


def test_no_raw_pii_in_warehouse(tmp_path: Path) -> None:
    generate_dataset(seed=42, days=2, out_dir=tmp_path)
    raw = (tmp_path / "raw" / "dim_users.jsonl").read_text(encoding="utf-8")
    db = tmp_path / "w.db"
    with closing(sqlite3.connect(db)) as conn:
        with conn:
            n = load_dim_users(conn, tmp_path / "raw")
            load_dim_users(conn, tmp_path / "raw")  # รันซ้ำต้องไม่เบิ้ล
        assert conn.execute("SELECT COUNT(*) FROM dim_users").fetchone()[0] == n == 600
        dump = "\n".join(conn.iterdump())

    import json

    first = json.loads(raw.splitlines()[0])
    assert first["national_id"] not in dump
    assert first["phone"] not in dump
    assert first["full_name"] not in dump
