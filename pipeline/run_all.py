"""รัน load_day ทุกไฟล์ใน data/raw ตามลำดับวัน: python -m pipeline.run_all"""

from __future__ import annotations

import argparse
import sqlite3
from contextlib import closing
from pathlib import Path

from pipeline.load import load_day
from pipeline.marts import build_marts


def find_days(raw_dir : Path) -> list[str] :

    files = sorted(Path(raw_dir).glob("events_*.jsonl"))
    return [f.stem.removeprefix("events_")  for f in files ]


def run_all(raw_dir : Path = Path("data/raw") , db_path: Path = Path("warehouse.db")) -> dict[str,str] :

    results : dict[str,str] ={}
    for day in find_days(raw_dir) :
        results[day] = load_day(day,raw_dir=raw_dir,db_path=db_path)
    return results

def print_summary(db_path : Path) -> None :
    with closing(sqlite3.connect(db_path)) as conn :
        silver = conn.execute("SELECT COUNT(*) FROM silver_events").fetchone()[0]
        quarantine = conn.execute("SELECT COUNT(*) FROM silver_quarantine").fetchone()[0]
        reasons = conn.execute(
        """
        SELECT reject_reason , COUNT(*) FROM silver_quarantine GROUP BY reject_reason ORDER BY COUNT(*) DESC
        """
        ).fetchall()
    print(f"silver_events: {silver:,} silver_quarantine: {quarantine:,}")

    for reason , n in reasons :
        print(f"  {reason:<28}  {n:>6,}")


def main() -> None :
    parser = argparse.ArgumentParser(description="Load every raw event file into SQLite.")
    parser.add_argument("--raw-dir",type=Path,default=Path("data/raw"))
    parser.add_argument(
        "--db",type=Path,default=Path("warehouse.db")
    )
    args = parser.parse_args()

    results = run_all(raw_dir=args.raw_dir,db_path=args.db)

    for day , status in results.items() :
        print(f"{day} {status}")
    halted = [day for day,status in results.items() if status == "HALTED"]

    print(f"\n{len(results)} days loaded, {len(halted)} halted: {halted or '-'}")
    print_summary(args.db)

    # Gold: สร้าง dim_users (masked) + mart ทั้งหมดใหม่หลังโหลดครบทุกวัน
    print("\nGold marts:")
    for table, n in build_marts(db_path=args.db, raw_dir=args.raw_dir).items():
        print(f"  {table:<28} {n:>6,}")

if __name__ == "__main__" :
    main()