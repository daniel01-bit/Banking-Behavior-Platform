from __future__ import annotations

import json
import sqlite3
import time
import uuid
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pipeline.contracts import (
    ALL_CORE_DDLS,
    DQ_MAX_QUARANTINE_RATE,
    RejectReason,
    parse_utc_timestamp,
    validate_event_row,
)


def read_raw_file(path : Path) -> list[dict] :
    rows =[]
    with path.open(encoding="utf-8") as f :
        for line in f:
            if line.strip():
                rows.append(json.loads(line))

    return rows

   
def load_day(day: str ,raw_dir : Path =Path("data/raw"),db_path: Path = Path("warehouse.db")) -> str :

    batch_id = str(uuid.uuid4()) 
    started = time.perf_counter()               
    started_at = datetime.now(timezone.utc) 

    path = Path(raw_dir) / f"events_{day}.jsonl"
    rows = read_raw_file(path)

    ingested_at = parse_utc_timestamp(day + "T00:00:00Z" ) + timedelta(days=1)

    good : list[dict] = []
    bad  : list[tuple[dict,str]] = [] 

    for row in rows :
        ok, reason = validate_event_row(row, ingested_at)
        if ok :
            good.append(row)
        else :
            bad.append((row,reason))

    seen : set[str] = set()
    unique : list[dict] = []
    for row in good :
        event_id = row["event_id"]
        if event_id in seen :
            bad.append((row,RejectReason.DUPLICATE_EVENT))
        else :
            seen.add(event_id)
            unique.append(row)

    rows_read = len(rows)
    quarantine_rate = len(bad) / rows_read if rows_read else 0.0 
    dq_gate_status = "HALTED" if quarantine_rate > DQ_MAX_QUARANTINE_RATE else "PASS"
   
    with closing(sqlite3.connect(db_path)) as conn :
        with conn :
            for ddl in ALL_CORE_DDLS :
                conn.execute(ddl)

            rows_silver =0 
            if dq_gate_status == "PASS":
                silver_rows =[]
                for row in unique :
                    event_ts = parse_utc_timestamp(row["event_ts_utc"])
                    silver_rows.append((
                            row["event_id"], row["session_id"], row["user_id"],
                            row["account_id"], row["device_id"],
                            event_ts.isoformat(), event_ts.date().isoformat(),
                            row["event_type"], row["app_version"], row["channel"],
                            row["amount_satang"], row["status"], row.get("error_code"),
                            batch_id, ingested_at.isoformat(),
                        ))
                conn.executemany(
                    """
                    INSERT INTO silver_events(
                    event_id, session_id,user_id,account_id,device_id,event_ts_utc,event_date,event_type,app_version,channel,amount_satang,status,error_code,batch_id,ingested_at_utc
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)

                    ON CONFLICT(event_id) DO UPDATE SET  session_id = excluded.session_id,
                            user_id = excluded.user_id,
                            account_id = excluded.account_id,
                            device_id = excluded.device_id,
                            event_ts_utc = excluded.event_ts_utc,
                            event_date = excluded.event_date,
                            event_type = excluded.event_type,
                            app_version = excluded.app_version,
                            channel = excluded.channel,
                            amount_satang = excluded.amount_satang,
                            status = excluded.status,
                            error_code = excluded.error_code,
                            batch_id = excluded.batch_id,
                            ingested_at_utc = excluded.ingested_at_utc
                """,
                silver_rows,
                )
                rows_silver = len(silver_rows)
            source_file = path.name
            conn.execute(
            """
            DELETE FROM silver_quarantine WHERE source_file = ?
            """,(source_file,)
            )
            now = datetime.now(timezone.utc).isoformat()
            quarantine_rows = [
                (
                    batch_id,source_file,row.get("event_id"),reason,json.dumps(row,sort_keys=True),now
                )
                for row ,reason in bad
            ]
            conn.executemany(
            """INSERT INTO silver_quarantine (batch_id,source_file,event_id,
                reject_reason,raw_payload,quarantined_at_utc)
                VALUES(?,?,?,?,?,?)""",
                quarantine_rows,

            )

            duration_ms = int((time.perf_counter() - started) * 1000)
            conn.execute(
                "INSERT INTO pipeline_runs (run_id, run_date, rows_read, rows_silver,"
                " rows_quarantined, quarantine_rate, dq_gate_status, duration_ms,"
                " started_at_utc) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (batch_id, day, rows_read, rows_silver, len(bad), quarantine_rate,
                dq_gate_status, duration_ms, started_at.isoformat()),
            )

            source_file = path.name
            conn.execute(
                "DELETE FROM raw_events WHERE source_file = ?",(source_file,)
            )
            raw_rows = [
                (
                    batch_id,source_file,ingested_at.isoformat(),
                    row.get("event_id"),row.get("session_id"),row.get("user_id"),row.get("account_id"),row.get("device_id"),row.get("event_ts_utc"),row.get("event_type"),row.get("app_version"),row.get("channel"),row.get("amount_satang"),row.get("status"),row.get("error_code"),
                )
                for row in rows
            ]
            conn.executemany(
            """
                INSERT INTO raw_events (batch_id,source_file,ingested_at_utc,event_id,session_id,user_id,account_id,device_id,event_ts_utc,event_type,app_version,channel,amount_satang,status,error_code)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, raw_rows,
            )
    return dq_gate_status
