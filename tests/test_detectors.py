"""Detector บนข้อมูลจริงจาก generator ต้องจับเหตุการณ์ใน truth.json ได้ครบ."""

from __future__ import annotations

from pathlib import Path

from generator.generate_data import generate_dataset
from pipeline.evaluate_truth import evaluate
from pipeline.run_all import run_all


def test_detectors_find_all_seeded_incidents(tmp_path: Path) -> None:
    generate_dataset(seed=42, days=30, out_dir=tmp_path)
    db = tmp_path / "w.db"
    from pipeline.marts import build_marts

    run_all(raw_dir=tmp_path / "raw", db_path=db)
    build_marts(db_path=db, raw_dir=tmp_path / "raw")

    for row in evaluate(db, tmp_path / "truth" / "truth.json"):
        assert row["precision"] == 1.0, row
        assert row["recall"] == 1.0, row
