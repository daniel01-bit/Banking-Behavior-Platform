# ของที่ยกมาจาก financial-etl-pipeline

> อัปเดต 4 ธ.ค. 2026 · ไฟล์นี้คือแผนที่ว่า pattern ไหนจากโปรเจคเก่าไปอยู่ตรงไหนในโปรเจคนี้
> ส่วนที่เป็น core (ป้าย **คุณ**) ให้เปิดโค้ดเก่าของตัวเองดูเป็นแบบ แล้วพิมพ์ใหม่เองให้เข้ากับโปรเจคนี้

## สรุป

| # | Pattern | โค้ดเดิม (financial-etl-pipeline) | ไปอยู่ที่ไหนในโปรเจคนี้ | ใครทำ | สถานะ |
|---|---|---|---|---|---|
| 1 | Run log แยก SUCCESS / FAILED | `main.py` 50–92, `src/load.py` `log_etl_run` | `pipeline_runs` (+ `HALTED`) ใน `load_day` | คุณ | ยังไม่เริ่ม |
| 2 | โหลดทุกตารางใน `with conn:` เดียว | `main.py` 66–76 | `load_day`: raw + silver + quarantine + run | คุณ | ยังไม่เริ่ม |
| 3 | Upsert `ON CONFLICT DO UPDATE` | `src/load.py` `load_clean_prices` | `silver_events` key = `event_id` | คุณ | ยังไม่เริ่ม |
| 4 | เช็ก duplicate เฉพาะแถวที่ผ่านกฎอื่นแล้ว | `src/transform.py` 74–77 | กฎ `DUPLICATE_EVENT` | คุณ | ยังไม่เริ่ม |
| 5 | แถวเสียพร้อมเหตุผล | `src/transform.py` 80–92 (เขียน CSV) | ตาราง `silver_quarantine` | คุณ | ยังไม่เริ่ม |
| 6 | ดึงประวัติย้อนหลังก่อนคำนวณ | `src/load.py` `fetch_price_history` | lookback 2 วันของ late arrival | คุณ | ยังไม่เริ่ม |
| 7 | CI: pytest + ruff | `.github/workflows/ci.yml`, `ruff.toml` | `.github/workflows/ci.yml`, `ruff.toml` | AI | เสร็จ 4 ธ.ค. |
| 8 | เทสต์แบบ `workdir` + ไฟล์ปลอม | `tests/test_rerun_indicators.py`, `tests/test_no_data.py` | `tests/conftest.py`, `tests/helpers.py`, `tests/test_load_day.py`, `tests/test_dq_rules.py` | AI | เสร็จ 4 ธ.ค. |
| 9 | ตาราง run summary ในหน้า Actions | `.github/workflows/etl.yml` (`GITHUB_STEP_SUMMARY`) | ตาราง Precision/Recall ตอนทำ `evaluate_truth.py` | AI | รอ Day 5 |
| 10 | แยก query ออกจากหน้า UI | `src/report.py` + `app.py` | dashboard (ถ้ามีเวลา) | AI | รอมี mart |

เทสต์ทั้งหมดในข้อ 8 ตอนนี้ **skip** อยู่ เพราะ `validate_event_row` ยัง raise `NotImplementedError` และยังไม่มี `pipeline/load.py`
พอคุณเขียนเสร็จ เทสต์จะเริ่มรันเองและบอกว่าข้อไหนยังไม่ผ่าน

```powershell
python -m pytest -q -rs          # ดูว่าอะไร skip อยู่และเพราะอะไร
python -m pytest tests/test_dq_rules.py -v
ruff check .
```

---

## 1. Run log: บันทึกทั้งตอนสำเร็จและตอนพัง

โค้ดเดิมของคุณ (`main.py`):

```python
try:
    ...
    with closing(sqlite3.connect(db_path)) as conn:
        with conn:
            load_raw_prices(raw_df, conn)
            rows_loaded = load_clean_prices(clean_df, conn)
            log_etl_run(conn, ..., status="SUCCESS")
except Exception as e:
    with closing(sqlite3.connect(db_path)) as conn:
        with conn:
            log_etl_run(conn, ..., status="FAILED", error_message=str(e))
    raise
```

จุดที่ต้องคิดใหม่สำหรับโปรเจคนี้:
- `pipeline_runs` มี `dq_gate_status` (`PASS` / `HALTED`) แทน `status` แบบเดิม ถ้าแถวเสียเกิน 15% ต้องบันทึก `HALTED` และ **ไม่** เขียนอะไรลง `silver_events`
- ถ้าโหลดพังกลางทาง ควรบันทึกการรันที่พังด้วยไหม? คอลัมน์ตอนนี้ไม่มีที่ใส่ error message ตัดสินใจแล้วจดลง decision log
- `run_id` เป็น `VARCHAR PRIMARY KEY`: จะสร้างจากอะไร (`uuid4()` หรือ `วันที่ + เวลา`)

## 2. ทุกตารางใน transaction เดียว

`with conn:` ของ `sqlite3` = commit เมื่อจบ block สำเร็จ, rollback เมื่อมี exception
แต่ **ไม่ได้ปิด connection** จึงต้องครอบด้วย `closing(...)` เหมือนโค้ดเดิม

ลำดับใน `load_day` ที่ roadmap วางไว้ (เขียนเองทีละข้อ):
1. อ่าน `data/raw/events_YYYY-MM-DD.jsonl` เข้า `raw_events`
2. ตรวจทีละแถวด้วย `validate_event_row` แยก silver / quarantine พร้อมเหตุผล
3. dedup ตาม `event_id` (ข้อ 4)
4. คำนวณ quarantine rate แล้วตัดสิน DQ gate
5. upsert ลง `silver_events` (ข้อ 3) และบันทึก `pipeline_runs`

## 3. Upsert ตาม key

โค้ดเดิม (`src/load.py`):

```sql
INSERT INTO clean_prices (...) VALUES (...)
ON CONFLICT (ticker, trade_date) DO UPDATE SET
    close = excluded.close,
    ...
```

โปรเจคนี้ key คือ `event_id` (PRIMARY KEY ของ `silver_events`) คำถามที่ต้องตอบเอง:
ถ้า event เดิมถูกส่งมาซ้ำในไฟล์วันถัดไป จะ `DO UPDATE` คอลัมน์ไหน หรือ `DO NOTHING` ไปเลย

## 4. Duplicate: เช็กเฉพาะแถวที่ผ่านกฎอื่นแล้ว

โค้ดเดิม (`src/transform.py`):

```python
survivors = df[~hard_mask]
dup_flags = survivors.duplicated(subset=["ticker", "trade_date"], keep="first")
```

เหตุผลที่คุณเขียนไว้เอง: ถ้าแถวแรกเสีย แล้วเช็ก duplicate ก่อน แถวดีที่ตามมาจะโดนทิ้งไปด้วย
`tests/test_load_day.py::test_valid_row_not_lost_when_earlier_copy_is_bad` เทสต์เรื่องนี้ตรงๆ

## 5. แถวเสียลงตาราง ไม่ใช่ CSV

โปรเจคเก่าเขียน `data/rejected_rows.csv` แล้วไฟล์ถูกเขียนทับทุกรอบ ประวัติจึงหาย
โปรเจคนี้ใช้ `silver_quarantine` ที่มี `batch_id`, `source_file`, `raw_payload` จึง audit ย้อนหลังได้

กับดัก: ถ้ารันวันเดิมซ้ำแล้ว insert ลง quarantine ทุกรอบ แถวเสียจะเบิ้ล
`test_rerun_same_day_changes_nothing` จะจับได้ ลองคิดว่าจะกันด้วยวิธีไหน (ลบของ `source_file` เดิมก่อน หรือใช้ key)

## 6. Lookback: เอาข้อมูลที่เก็บไว้แล้วมาช่วย

โปรเจคเก่าดึงราคาปิด 19 วันย้อนหลังจาก DB มาต่อหน้า batch ก่อนคำนวณ SMA แล้วค่อยตัดทิ้ง
โปรเจคนี้ late arrival อยู่ในไฟล์ของวันถัดไป แต่ `event_ts_utc` ยังเป็นเวลาจริง
ดังนั้น `event_date` ต้องมาจาก `event_ts_utc` ไม่ใช่จากชื่อไฟล์ (`test_late_arrival_keeps_its_real_event_date`)
ส่วน mart ที่สรุปรายวัน ต้องคำนวณย้อนหลังอย่างน้อย 2 วันทุกรอบ ตัวเลขของเมื่อวานจะได้รวม event ที่มาสาย

## 7. บทเรียนจาก PR #20: อย่าเขียน NULL ทับค่าดี

`COALESCE(excluded.sma_20, clean_prices.sma_20)` ในโปรเจคเก่ามาจากบั๊กจริงที่รันซ้ำแล้ว indicator หาย
เป็นเรื่องเล่าตอนสัมภาษณ์ที่ดี ควรจดใน `docs/decision_log.md`

---

## ข้อควรระวังใหม่ที่โปรเจคเก่าไม่มี

### `ingested_at` ตอน backfill
กฎ timestamp เทียบ `event_ts_utc` กับ `ingested_at_utc`
ถ้าใช้ `datetime.now()` (ธ.ค.) ตอนโหลดไฟล์เดือน พ.ย. แถวที่ generator ตั้งใจใส่เวลา "อนาคต" (วันของไฟล์ + 3 วัน) จะกลายเป็นอดีตไปแล้ว และ **หลุดผ่านกฎ**
ทางเลือก: ใช้เวลาจบวันของไฟล์เป็นเวลาอ้างอิงตอนตรวจ หรือเก็บเวลาโหลดจริงไว้แต่ตรวจกับวันของไฟล์
`tests/test_dq_rules.py::test_generator_bad_rows_rejected_and_good_rows_pass` ใช้แบบแรก ตัดสินใจแล้วจดลง decision log

### DDL ยังเป็นชนิดของ DuckDB
`pipeline/contracts.py` ยังใช้ `VARCHAR`, `TIMESTAMPTZ`, `BIGINT`, `DOUBLE`
SQLite รับชื่อพวกนี้ได้ (เลยรันผ่าน) แต่ไม่ได้บังคับชนิดจริง ตอนแก้ schema ให้เป็นของ SQLite ลองดู:
- `TEXT` สำหรับ id และเวลา (เก็บ ISO-8601 UTC เช่น `2026-11-12T14:05:00Z`), `INTEGER` สำหรับ `amount_satang`, `REAL` สำหรับ `quarantine_rate`
- ตาราง `STRICT` (SQLite 3.37 ขึ้นไป) ทำให้ใส่ชนิดผิดแล้ว error ทันที เหมาะกับเงิน
- `CHECK (amount_satang >= 0)` แบบเดียวกับ `CHECK (close > 0 AND high >= low)` ในโปรเจคเก่า
