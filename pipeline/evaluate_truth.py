"""เทียบผล detector กับเฉลย data/truth/truth.json: python -m pipeline.evaluate_truth

ไฟล์นี้เป็นที่เดียวที่อ่าน truth.json ได้ (detector ห้ามอ่าน)
ถ้ารันใน GitHub Actions จะเขียนตาราง Precision/Recall ลง Step Summary ให้ด้วย
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timedelta
from pathlib import Path

from pipeline.detectors import run_detectors


def precision_recall(predicted: set, actual: set) -> tuple[float, float]:
    true_positive = len(predicted & actual)
    precision = true_positive / len(predicted) if predicted else 0.0
    recall = true_positive / len(actual) if actual else 0.0
    return precision, recall


def outage_hours_from_truth(outage: dict) -> set[str]:
    """ชั่วโมงที่ล่มจริง เช่น 14:00 ถึง 16:00 -> {'...T14:00:00Z', '...T15:00:00Z'}."""
    start = datetime.fromisoformat(outage["start_ts_utc"].replace("Z", "+00:00"))
    end = datetime.fromisoformat(outage["end_ts_utc"].replace("Z", "+00:00"))
    hours = set()
    while start < end:
        hours.add(start.strftime("%Y-%m-%dT%H:00:00Z"))
        start += timedelta(hours=1)
    return hours


def evaluate(db_path: Path, truth_path: Path) -> list[dict]:
    truth = json.loads(Path(truth_path).read_text(encoding="utf-8"))["incidents"]
    found = run_detectors(db_path)
    results = []

    actual = outage_hours_from_truth(truth["app_outage"])
    predicted = set(found["app_outage"])
    p, r = precision_recall(predicted, actual)
    results.append({"incident": "app_outage (ชั่วโมง)", "predicted": len(predicted),
                    "actual": len(actual), "precision": p, "recall": r})

    reg = truth["release_regression"]
    actual = {(reg["affected_channel"], reg["affected_version"])}
    predicted = {(d["channel"], d["app_version"]) for d in found["release_regression"]}
    p, r = precision_recall(predicted, actual)
    results.append({"incident": "release_regression (ช่องทาง+เวอร์ชัน)", "predicted": len(predicted),
                    "actual": len(actual), "precision": p, "recall": r})

    actual = {(c["account_id"], c["date"]) for c in truth["structuring"]["cases"]}
    predicted = {(d["account_id"], d["event_date"]) for d in found["structuring"]}
    p, r = precision_recall(predicted, actual)
    results.append({"incident": "structuring (บัญชี+วัน)", "predicted": len(predicted),
                    "actual": len(actual), "precision": p, "recall": r})
    return results


def to_markdown(results: list[dict]) -> str:
    lines = [
        "| Incident | Predicted | Actual | Precision | Recall |",
        "|---|---:|---:|---:|---:|",
    ]
    for row in results:
        lines.append(
            f"| {row['incident']} | {row['predicted']} | {row['actual']} "
            f"| {row['precision']:.0%} | {row['recall']:.0%} |"
        )
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Score detectors against truth.json")
    parser.add_argument("--db", type=Path, default=Path("warehouse.db"))
    parser.add_argument("--truth", type=Path, default=Path("data/truth/truth.json"))
    args = parser.parse_args()

    table = to_markdown(evaluate(args.db, args.truth))
    print(table)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as f:
            f.write("## Detector Precision / Recall\n\n" + table + "\n")


if __name__ == "__main__":
    main()
