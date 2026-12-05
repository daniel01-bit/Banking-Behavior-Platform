"""Day 1 exit criteria tests: SQLite DDL validity & generator determinism."""

from __future__ import annotations

import hashlib
import sqlite3
from pathlib import Path

from generator.generate_data import generate_dataset
from pipeline.contracts import ALL_CORE_DDLS, parse_utc_timestamp


def test_core_ddls_execute_cleanly_in_sqlite() -> None:
    con = sqlite3.connect(":memory:")
    for ddl in ALL_CORE_DDLS:
        con.execute(ddl)
    tables = {
        row[0]
        for row in con.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
    }
    con.close()
    assert {"raw_events", "silver_events", "silver_quarantine", "pipeline_runs"} <= tables


def test_parse_utc_timestamp_enforces_timezone() -> None:
    assert parse_utc_timestamp("2026-11-12T14:05:00Z") is not None
    assert parse_utc_timestamp("2026-11-12T14:05:00") is None  # naive timestamp rejected
    assert parse_utc_timestamp("not-a-date") is None


def test_generator_is_byte_deterministic_and_embeds_all_incidents(tmp_path: Path) -> None:
    d1 = tmp_path / "run1"
    d2 = tmp_path / "run2"

    t1 = generate_dataset(seed=42, days=30, out_dir=d1)
    t2 = generate_dataset(seed=42, days=30, out_dir=d2)

    assert t1 == t2
    h1 = hashlib.sha256((d1 / "truth" / "truth.json").read_bytes()).hexdigest()
    h2 = hashlib.sha256((d2 / "truth" / "truth.json").read_bytes()).hexdigest()
    assert h1 == h2

    # 30 daily raw files + dim_users.jsonl
    raw_files = sorted((d1 / "raw").glob("events_*.jsonl"))
    assert len(raw_files) == 30
    assert (d1 / "raw" / "dim_users.jsonl").exists()

    # Reasonable volume & all 3 incidents present
    assert t1["metadata"]["total_raw_rows"] >= 20_000
    assert t1["incidents"]["app_outage"]["injected_failed_transfers"] > 0
    assert t1["incidents"]["release_regression"]["actual_regressed_rate"] < 0.75
    assert len(t1["incidents"]["structuring"]["suspect_account_ids"]) == 5

    # Controlled DQ injections & late arrivals present
    dq = t1["data_quality_injections"]
    assert dq["duplicates"] > 0
    assert dq["late_arrivals"] > 0
    assert dq["missing_required_field"] > 0
    assert dq["invalid_amount"] > 0
    assert dq["invalid_timestamp"] > 0
    assert dq["invalid_event_type"] > 0
