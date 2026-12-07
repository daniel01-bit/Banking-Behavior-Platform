"""สร้าง Gold marts จาก sql/marts.sql: python -m pipeline.marts

ลำดับ: โหลด dim_users แบบ masked (PDPA) -> รันทุก statement ใน sql/marts.sql
ทั้งหมดอยู่ใน transaction เดียว ถ้า statement ไหนพัง mart เดิมยังอยู่ครบ
"""

from __future__ import annotations

import argparse
import sqlite3
from contextlib import closing
from pathlib import Path

from pipeline.pii import load_dim_users

MARTS_SQL = Path(__file__).resolve().parent.parent / "sql" / "marts.sql"

MART_TABLES: tuple[str, ...] = (
    "mart_customer_daily",
    "mart_over_limit",
    "mart_structuring_alerts",
    "mart_dormant_customers",
    "mart_channel_daily",
    "mart_transfer_funnel_daily",
    "mart_hourly_health",
    "mart_dq_daily",
    "mart_quarantine_reasons",
)


def split_sql(script: str) -> list[str]:
    """แยกไฟล์ SQL เป็นทีละ statement (ใช้ sqlite3.complete_statement จะไม่ตัดผิดที่ ; ในข้อความ)."""
    statements: list[str] = []
    buffer = ""
    for line in script.splitlines(keepends=True):
        buffer += line
        if sqlite3.complete_statement(buffer):
            if buffer.strip():
                statements.append(buffer.strip())
            buffer = ""
    if buffer.strip() and not all(
        ln.strip().startswith("--") or not ln.strip() for ln in buffer.splitlines()
    ):
        raise ValueError("SQL ท้ายไฟล์ไม่จบด้วย ;")
    return statements


def build_marts(
    db_path: Path = Path("warehouse.db"),
    raw_dir: Path = Path("data/raw"),
    sql_path: Path = MARTS_SQL,
) -> dict[str, int]:
    """สร้าง dim_users + mart ทั้งหมดใหม่ แล้วคืนจำนวนแถวของแต่ละ mart."""
    statements = split_sql(Path(sql_path).read_text(encoding="utf-8"))
    with closing(sqlite3.connect(db_path)) as conn:
        with conn:
            load_dim_users(conn, raw_dir)
            for statement in statements:
                conn.execute(statement)
        return {
            table: conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in MART_TABLES
        }


def main() -> None:
    parser = argparse.ArgumentParser(description="Rebuild dim_users (masked) and all Gold marts.")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--db", type=Path, default=Path("warehouse.db"))
    args = parser.parse_args()

    counts = build_marts(db_path=args.db, raw_dir=args.raw_dir)
    for table, n in counts.items():
        print(f"  {table:<28} {n:>6,}")


if __name__ == "__main__":
    main()
