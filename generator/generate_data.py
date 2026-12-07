"""Deterministic synthetic banking event generator + secret ground truth (truth.json).

สร้างข้อมูลพฤติกรรมแอปธนาคาร 30 วัน (~30,000 events) แบบ deterministic (seed คงที่)
พร้อมฝังเหตุการณ์ 3 แบบ + ข้อมูลเสียควบคุมได้ + late-arriving events ลงในไฟล์รายวัน
และบันทึกเฉลยลง data/truth/truth.json (ห้ามให้โค้ด pipeline/detector อ่านไฟล์นี้!)
"""

from __future__ import annotations

import argparse
import hashlib
import json
import random
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from pipeline.contracts import (
    STRUCTURING_REPORT_LIMIT_SATANG,
    VALID_CHANNELS,
)

# ---------------------------------------------------------------------------
# Incident & Injection Configuration (Fixed Blueprint)
# ---------------------------------------------------------------------------

OUTAGE_DAY_OFFSET = 11          # Day 12 (2026-11-12)
OUTAGE_START_HOUR_UTC = 14      # 14:00:00Z
OUTAGE_END_HOUR_UTC = 16        # 16:00:00Z (2 hours)
OUTAGE_TRAFFIC_DROP = 0.50      # drop 50% of sessions (users fail to load app)
OUTAGE_FAIL_RATE = 0.55         # remaining transfers fail at 55% (baseline ~2%)

RELEASE_DAY_OFFSET = 17         # Day 18 (2026-11-18)
REGRESSED_CHANNEL = "Android"
REGRESSED_VERSION = "2.4.0"
BASELINE_CONFIRM_RATE = 0.92
REGRESSED_CONFIRM_RATE = 0.65   # drop-off spikes from 8% -> 35%

STRUCTURING_DAYS = (6, 9, 14, 20, 25)  # 5 distinct accounts on 5 days
STRUCTURING_MIN_SATANG = 4_550_000     # 45,500.00 THB
STRUCTURING_MAX_SATANG = 4_980_000     # 49,800.00 THB (< 50,000 THB limit)

DUPLICATE_RATE = 0.03           # 3% duplicate event_id
MALFORMED_RATE = 0.02           # 2% bad rows (null user, negative amount, future ts, bad type)
LATE_ARRIVAL_RATE = 0.02        # 2% late-arriving events placed into next day's raw file


@dataclass(frozen=True)
class UserProfile:
    user_id: str
    account_id: str
    device_id: str
    channel: str
    upgrades_to_v24: bool
    signup_date: str


def _fmt_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _build_users(rng: random.Random, n_users: int, start_date: date) -> list[UserProfile]:
    users: list[UserProfile] = []
    channels = sorted(VALID_CHANNELS)  # ['Android', 'iOS']
    for i in range(1, n_users + 1):
        channel = channels[0] if rng.random() < 0.55 else channels[1]
        # 80% of users upgrade to v2.4.0 on release day; 20% stay on v2.3.0 as control
        upgrades = rng.random() < 0.80
        signup_offset = rng.randint(0, 6)  # spread initial cohorts across week 1
        users.append(
            UserProfile(
                user_id=f"USR-{i:05d}",
                account_id=f"ACC-{i:05d}",
                device_id=f"DEV-{i:05d}",
                channel=channel,
                upgrades_to_v24=upgrades,
                signup_date=(start_date + timedelta(days=signup_offset)).isoformat(),
            )
        )
    return users


_FIRST_NAMES = ("สมชาย", "สมหญิง", "วิชัย", "มาลี", "ประเสริฐ", "อรุณี", "ธนพล", "กนกวรรณ", "ณัฐวุฒิ", "พิมพ์ชนก")
_LAST_NAMES = ("ใจดี", "สุขสันต์", "ทองดี", "ศรีสุข", "แก้วมณี", "บุญมา", "รัตนชัย", "วงศ์ทอง")


def _fake_national_id(rng: random.Random) -> str:
    """เลขบัตรประชาชนปลอม 13 หลักที่ checksum ถูกต้อง (สูตรเดียวกับบัตรจริง)."""
    digits = [rng.randint(1, 8)] + [rng.randint(0, 9) for _ in range(11)]
    check = (11 - sum(d * (13 - i) for i, d in enumerate(digits)) % 11) % 10
    return "".join(str(d) for d in digits) + str(check)


def _fake_pii(rng: random.Random) -> dict[str, str]:
    """ข้อมูลส่วนบุคคลปลอมสำหรับฝึก PDPA masking (ใช้ rng แยก ไม่กระทบ event)."""
    return {
        "full_name": f"{rng.choice(_FIRST_NAMES)} {rng.choice(_LAST_NAMES)}",
        "national_id": _fake_national_id(rng),
        "phone": f"0{rng.choice((6, 8, 9))}{rng.randint(0, 99_999_999):08d}",
    }


def _version_for_user(user: UserProfile, day_offset: int) -> str:
    if day_offset >= RELEASE_DAY_OFFSET and user.upgrades_to_v24:
        return REGRESSED_VERSION
    return "2.3.0"


def _make_event(
    seq: int,
    session_id: str,
    user: UserProfile,
    ts: datetime,
    event_type: str,
    app_version: str,
    amount_satang: int = 0,
    status: str = "OK",
    error_code: str | None = None,
) -> dict[str, Any]:
    return {
        "event_id": f"EVT-{seq:08d}",
        "session_id": session_id,
        "user_id": user.user_id,
        "account_id": user.account_id,
        "device_id": user.device_id,
        "event_ts_utc": _fmt_utc(ts),
        "event_type": event_type,
        "app_version": app_version,
        "channel": user.channel,
        "amount_satang": amount_satang,
        "status": status,
        "error_code": error_code,
    }


def generate_dataset(
    seed: int = 42,
    days: int = 30,
    start_date_str: str = "2026-11-01",
    n_users: int = 600,
    out_dir: str | Path = "data",
) -> dict[str, Any]:
    """Generate daily raw JSONL files and data/truth/truth.json deterministically."""
    rng = random.Random(seed)
    start_date = date.fromisoformat(start_date_str)
    out_root = Path(out_dir)
    raw_dir = out_root / "raw"
    truth_dir = out_root / "truth"
    raw_dir.mkdir(parents=True, exist_ok=True)
    truth_dir.mkdir(parents=True, exist_ok=True)

    # Clear old generated files so re-runs never leave stale days behind
    for old_file in raw_dir.glob("events_*.jsonl"):
        old_file.unlink()

    users = _build_users(rng, n_users, start_date)
    # Reserve 5 suspect accounts for Incident 3 (structuring) and 2 near-miss accounts
    suspect_users = users[: len(STRUCTURING_DAYS)]
    suspect_ids = {u.account_id for u in suspect_users}
    near_miss_users = users[len(STRUCTURING_DAYS) : len(STRUCTURING_DAYS) + 2]

    # Bucket events by physical delivery file date (allows late-arriving events)
    file_buckets: dict[date, list[dict[str, Any]]] = {
        start_date + timedelta(days=d): [] for d in range(days)
    }

    seq = 0
    session_seq = 0
    outage_failed_count = 0
    outage_dropped_sessions = 0
    regressed_starts = 0
    regressed_confirms = 0
    structuring_truth: list[dict[str, Any]] = []
    dq_counts = {
        "duplicates": 0,
        "late_arrivals": 0,
        "missing_required_field": 0,
        "invalid_amount": 0,
        "invalid_timestamp": 0,
        "invalid_event_type": 0,
    }

    # --- 1. Generate normal baseline + Outage + Release Regression + Payday ---
    for d in range(days):
        curr_date = start_date + timedelta(days=d)
        is_payday = curr_date.day >= 25
        # Target ~360 sessions/day (~1,000 events/day); 1.6x transfer activity on payday
        n_sessions = int(360 * (1.35 if is_payday else 1.0))

        for _ in range(n_sessions):
            user = rng.choice(users)
            if curr_date.isoformat() < user.signup_date:
                continue

            # Weighted active hours (higher during daytime/evening)
            hour = rng.choices(
                range(24),
                weights=[1, 1, 1, 1, 1, 2, 4, 6, 8, 9, 9, 10, 10, 9, 9, 9, 10, 10, 9, 8, 6, 4, 3, 2],
                k=1,
            )[0]
            minute = rng.randint(0, 58)
            second = rng.randint(0, 55)
            base_ts = datetime(
                curr_date.year, curr_date.month, curr_date.day, hour, minute, second, tzinfo=timezone.utc
            )

            in_outage = (
                d == OUTAGE_DAY_OFFSET
                and OUTAGE_START_HOUR_UTC <= hour < OUTAGE_END_HOUR_UTC
            )
            if in_outage and rng.random() < OUTAGE_TRAFFIC_DROP:
                outage_dropped_sessions += 1
                continue

            session_seq += 1
            sid = f"SES-{session_seq:07d}"
            ver = _version_for_user(user, d)
            session_events: list[dict[str, Any]] = []

            # Step 1: app_open
            seq += 1
            session_events.append(_make_event(seq, sid, user, base_ts, "app_open", ver))

            # Step 2: transfer_start (higher share on payday)
            transfer_prob = 0.78 if is_payday else 0.62
            if rng.random() < transfer_prob:
                # Normal amounts capped below 35,000 THB so baseline never collides with structuring
                amount_satang = rng.randint(10_000, 3_500_000)
                ts_start = base_ts + timedelta(seconds=rng.randint(5, 25))
                seq += 1
                session_events.append(
                    _make_event(seq, sid, user, ts_start, "transfer_start", ver, amount_satang=amount_satang)
                )

                # Step 3: transfer_confirm (Incident 2: Android v2.4.0 regression)
                is_regressed = (
                    d >= RELEASE_DAY_OFFSET
                    and user.channel == REGRESSED_CHANNEL
                    and ver == REGRESSED_VERSION
                )
                confirm_prob = REGRESSED_CONFIRM_RATE if is_regressed else BASELINE_CONFIRM_RATE
                if is_regressed:
                    regressed_starts += 1

                if rng.random() < confirm_prob:
                    if is_regressed:
                        regressed_confirms += 1
                    ts_confirm = ts_start + timedelta(seconds=rng.randint(3, 18))
                    seq += 1
                    session_events.append(
                        _make_event(
                            seq, sid, user, ts_confirm, "transfer_confirm", ver, amount_satang=amount_satang
                        )
                    )

                    # Step 4: transfer_complete or transfer_failed (Incident 1: Outage fail spike)
                    fail_prob = OUTAGE_FAIL_RATE if in_outage else 0.02
                    ts_done = ts_confirm + timedelta(seconds=rng.randint(1, 10))
                    seq += 1
                    if rng.random() < fail_prob:
                        err = "ERR_CORE_TIMEOUT" if in_outage else rng.choice(
                            ["ERR_INSUFFICIENT_FUNDS", "ERR_BANK_BUSY"]
                        )
                        if in_outage:
                            outage_failed_count += 1
                        session_events.append(
                            _make_event(
                                seq,
                                sid,
                                user,
                                ts_done,
                                "transfer_failed",
                                ver,
                                amount_satang=amount_satang,
                                status="FAILED",
                                error_code=err,
                            )
                        )
                    else:
                        session_events.append(
                            _make_event(
                                seq,
                                sid,
                                user,
                                ts_done,
                                "transfer_complete",
                                ver,
                                amount_satang=amount_satang,
                                status="OK",
                            )
                        )

            # Decide file bucket: ~2% of late-night sessions arrive in next day's file
            is_late = (
                d < days - 1
                and hour >= 22
                and rng.random() < (LATE_ARRIVAL_RATE * 6)  # concentrated near midnight
            )
            target_file_date = curr_date + timedelta(days=1) if is_late else curr_date
            if is_late:
                dq_counts["late_arrivals"] += len(session_events)
            file_buckets[target_file_date].extend(session_events)

    # --- 2. Inject Incident 3: Structuring / Smurfing (5 suspect accounts) ---
    for user, day_offset in zip(suspect_users, STRUCTURING_DAYS):
        if day_offset >= days:
            continue
        curr_date = start_date + timedelta(days=day_offset)
        ver = _version_for_user(user, day_offset)
        start_dt = datetime(curr_date.year, curr_date.month, curr_date.day, 10, 5, 0, tzinfo=timezone.utc)
        n_tx = rng.randint(4, 6)
        tx_amounts: list[int] = []
        tx_event_ids: list[str] = []

        for k in range(n_tx):
            session_seq += 1
            sid = f"SES-{session_seq:07d}"
            amt = rng.randint(STRUCTURING_MIN_SATANG, STRUCTURING_MAX_SATANG)
            t0 = start_dt + timedelta(minutes=k * 8, seconds=rng.randint(0, 30))
            for step_offset, etype in enumerate(
                ("app_open", "transfer_start", "transfer_confirm", "transfer_complete")
            ):
                seq += 1
                ev = _make_event(
                    seq,
                    sid,
                    user,
                    t0 + timedelta(seconds=step_offset * 4),
                    etype,
                    ver,
                    amount_satang=0 if etype == "app_open" else amt,
                )
                file_buckets[curr_date].append(ev)
                if etype == "transfer_complete":
                    tx_event_ids.append(ev["event_id"])
            tx_amounts.append(amt)

        structuring_truth.append(
            {
                "account_id": user.account_id,
                "user_id": user.user_id,
                "date": curr_date.isoformat(),
                "window_start_utc": _fmt_utc(start_dt),
                "tx_count": n_tx,
                "total_amount_satang": sum(tx_amounts),
                "each_below_satang": STRUCTURING_REPORT_LIMIT_SATANG,
                "complete_event_ids": tx_event_ids,
            }
        )

    # Harmless near-miss accounts (only 2 transfers under 50k -> should NOT trigger >=4 rule)
    for idx, user in enumerate(near_miss_users):
        day_offset = min(12 + idx * 5, days - 1)
        curr_date = start_date + timedelta(days=day_offset)
        ver = _version_for_user(user, day_offset)
        t0 = datetime(curr_date.year, curr_date.month, curr_date.day, 9, 0, 0, tzinfo=timezone.utc)
        for k in range(2):
            session_seq += 1
            sid = f"SES-{session_seq:07d}"
            amt = rng.randint(STRUCTURING_MIN_SATANG, STRUCTURING_MAX_SATANG)
            for step_offset, etype in enumerate(
                ("app_open", "transfer_start", "transfer_confirm", "transfer_complete")
            ):
                seq += 1
                file_buckets[curr_date].append(
                    _make_event(
                        seq,
                        sid,
                        user,
                        t0 + timedelta(minutes=k * 15, seconds=step_offset * 4),
                        etype,
                        ver,
                        amount_satang=0 if etype == "app_open" else amt,
                    )
                )

    # --- 3. Inject Controlled Bad Data (Duplicates + 4 Malformed Types) ---
    for d in range(days):
        curr_date = start_date + timedelta(days=d)
        bucket = file_buckets[curr_date]
        clean_snapshot = list(bucket)

        # 3a) Duplicates (~3%)
        n_dups = int(len(clean_snapshot) * DUPLICATE_RATE)
        for ev in rng.sample(clean_snapshot, k=min(n_dups, len(clean_snapshot))):
            bucket.append(dict(ev))
            dq_counts["duplicates"] += 1

        # 3b) Malformed rows (~2%) — never pick suspect structuring accounts so truth stays clean
        n_bad = int(len(clean_snapshot) * MALFORMED_RATE)
        non_suspect = [e for e in clean_snapshot if e["account_id"] not in suspect_ids]
        for i in range(n_bad):
            base = dict(rng.choice(non_suspect))
            seq += 1
            base["event_id"] = f"EVT-BAD-{seq:08d}"
            kind = i % 4
            if kind == 0:
                base["user_id"] = None
                dq_counts["missing_required_field"] += 1
            elif kind == 1:
                base["amount_satang"] = -rng.randint(10_000, 500_000)
                dq_counts["invalid_amount"] += 1
            elif kind == 2:
                future_dt = datetime(curr_date.year, curr_date.month, curr_date.day, 12, 0, tzinfo=timezone.utc) + timedelta(days=3)
                base["event_ts_utc"] = _fmt_utc(future_dt)
                dq_counts["invalid_timestamp"] += 1
            else:
                base["event_type"] = "legacy_unknown_action"
                dq_counts["invalid_event_type"] += 1
            bucket.append(base)

        rng.shuffle(bucket)

    # --- 4. Write dim_users.jsonl, daily events JSONL, and truth.json ---
    users_path = raw_dir / "dim_users.jsonl"
    pii_rng = random.Random(seed * 1_000 + 7)  # rng แยก: เพิ่ม PII แล้ว event ทุกแถวยังเหมือนเดิม
    with users_path.open("w", encoding="utf-8", newline="\n") as f:
        for u in users:
            f.write(json.dumps(asdict(u) | _fake_pii(pii_rng), ensure_ascii=False, sort_keys=True) + "\n")

    total_written = 0
    file_hashes: dict[str, str] = {}
    for curr_date in sorted(file_buckets):
        fpath = raw_dir / f"events_{curr_date.isoformat()}.jsonl"
        lines = [json.dumps(ev, sort_keys=True) + "\n" for ev in file_buckets[curr_date]]
        content = "".join(lines)
        fpath.write_text(content, encoding="utf-8", newline="\n")
        total_written += len(lines)
        file_hashes[fpath.name] = hashlib.sha256(content.encode("utf-8")).hexdigest()[:16]

    outage_date = (start_date + timedelta(days=OUTAGE_DAY_OFFSET)).isoformat()
    release_date = (start_date + timedelta(days=RELEASE_DAY_OFFSET)).isoformat()

    truth = {
        "metadata": {
            "seed": seed,
            "days": days,
            "start_date": start_date.isoformat(),
            "end_date": (start_date + timedelta(days=days - 1)).isoformat(),
            "n_users": n_users,
            "total_raw_rows": total_written,
        },
        "incidents": {
            "app_outage": {
                "date": outage_date,
                "start_ts_utc": f"{outage_date}T{OUTAGE_START_HOUR_UTC:02d}:00:00Z",
                "end_ts_utc": f"{outage_date}T{OUTAGE_END_HOUR_UTC:02d}:00:00Z",
                "dropped_sessions": outage_dropped_sessions,
                "injected_failed_transfers": outage_failed_count,
            },
            "release_regression": {
                "release_date": release_date,
                "affected_channel": REGRESSED_CHANNEL,
                "affected_version": REGRESSED_VERSION,
                "expected_baseline_confirm_rate": BASELINE_CONFIRM_RATE,
                "expected_regressed_confirm_rate": REGRESSED_CONFIRM_RATE,
                "actual_regressed_starts": regressed_starts,
                "actual_regressed_confirms": regressed_confirms,
                "actual_regressed_rate": round(regressed_confirms / regressed_starts, 4)
                if regressed_starts
                else 0.0,
            },
            "structuring": {
                "rule_description": "4+ completed transfers within 60 minutes, each 45,500-49,800 THB (<50,000 THB limit)",
                "suspect_account_ids": [item["account_id"] for item in structuring_truth],
                "near_miss_account_ids": [u.account_id for u in near_miss_users],
                "cases": structuring_truth,
            },
        },
        "data_quality_injections": dq_counts,
        "raw_file_sha256_prefix": file_hashes,
    }

    truth_path = truth_dir / "truth.json"
    truth_path.write_text(json.dumps(truth, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n")
    return truth


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic banking behavior dataset + truth.json")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--start-date", default="2026-11-01")
    parser.add_argument("--users", type=int, default=600)
    parser.add_argument("--out-dir", default="data")
    args = parser.parse_args()

    truth = generate_dataset(
        seed=args.seed,
        days=args.days,
        start_date_str=args.start_date,
        n_users=args.users,
        out_dir=args.out_dir,
    )
    meta = truth["metadata"]
    print(
        f"Generated {meta['total_raw_rows']:,} raw events across {meta['days']} days "
        f"({meta['start_date']}..{meta['end_date']}, seed={meta['seed']})."
    )
    print("DQ injections:", json.dumps(truth["data_quality_injections"]))
    print("Structuring suspects:", truth["incidents"]["structuring"]["suspect_account_ids"])


if __name__ == "__main__":
    main()
