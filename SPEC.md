# SPEC: banking-behavior-platform

สเปก 1 หน้าที่ทุกส่วน (โค้ดที่เขียนเอง, เทสต์, dashboard, AI) ต้องยึดตาม ถ้าโค้ดกับไฟล์นี้ไม่ตรงกัน ให้แก้ที่ใดที่หนึ่งให้ตรงก่อนทำต่อ
แหล่งความจริงของค่าคงที่และ DDL คือ `pipeline/contracts.py`

## 1. ข้อมูลเข้า
- `data/raw/events_YYYY-MM-DD.jsonl` ไฟล์ละ 1 วัน 1 บรรทัด = 1 event (30 วัน, 1–30 พ.ย. 2026, ผู้ใช้ 600 คน)
- `data/raw/dim_users.jsonl` ข้อมูลผู้ใช้
- สร้างจาก `generator/generate_data.py` (seed คงที่) ใส่ข้อมูลเสีย ~2%, `event_id` ซ้ำ ~3%, event มาสาย ~2% (อยู่ในไฟล์ของวันถัดไป)
- `data/truth/truth.json` คือเฉลยของ detector **ห้ามโค้ด pipeline อ่าน**

| ฟิลด์ | ชนิด | ความหมาย |
|---|---|---|
| `event_id` | str | key ของ event (ไม่ซ้ำใน silver) |
| `session_id`, `user_id`, `account_id`, `device_id` | str | ต้องมีค่า |
| `event_ts_utc` | str ISO-8601 มี timezone | เวลาที่เกิดจริง |
| `event_type` | str | `app_open`, `transfer_start`, `transfer_confirm`, `transfer_complete`, `transfer_failed` |
| `channel` / `app_version` | str | `Android`, `iOS` / `2.3.0`, `2.4.0` |
| `amount_satang` | int | เงินหน่วยสตางค์ 0 ถึง 10,000,000,000 |
| `status` / `error_code` | str / str หรือ null | `OK` หรือ `FAILED` |

## 2. ตาราง (SQLite, ไฟล์ `warehouse.db`)
| ตาราง | key | เก็บอะไร |
|---|---|---|
| `raw_events` | – | ค่าดิบตามไฟล์ (ไม่ STRICT) |
| `silver_events` | `event_id` | แถวที่ผ่าน DQ แล้ว + `event_date` (จาก `event_ts_utc`), `batch_id`, `ingested_at_utc` |
| `silver_quarantine` | – | แถวเสีย + `reject_reason` + `raw_payload` (JSON ดิบ) + `source_file` |
| `pipeline_runs` | `run_id` | 1 แถวต่อการรัน 1 ครั้ง: rows_read / silver / quarantined, quarantine_rate, `PASS`/`HALTED`, duration_ms |

เวลาเก็บเป็น TEXT ISO-8601 UTC, เงินเป็น INTEGER สตางค์ (ห้าม REAL), silver/quarantine/runs เป็นตาราง `STRICT`

## 3. กฎ DQ
ระดับแถว ใน `validate_event_row(row, ingested_at_utc)` คืนเหตุผลของกฎแรกที่ไม่ผ่าน:
1. `MISSING_REQUIRED_FIELD`: id 5 ตัวต้องมีค่า (ไม่ใช่ None, "", ช่องว่าง)
2. `INVALID_EVENT_TYPE`: ไม่อยู่ในรายการ 5 ค่า (ตัวพิมพ์ต้องตรง)
3. `INVALID_CHANNEL_OR_VERSION`: channel หรือ app_version ไม่อยู่ในรายการ
4. `INVALID_AMOUNT`: ไม่ใช่ int (bool ไม่นับ) หรืออยู่นอกช่วง
5. `INVALID_TIMESTAMP`: แปลงไม่ได้ / ไม่มี timezone / ล้ำ `ingested_at` เกิน 5 นาที / เก่ากว่า 365 วัน

ระดับ batch ใน `load_day`:
6. `DUPLICATE_EVENT`: `event_id` ซ้ำ ตรวจเฉพาะแถวที่ผ่านกฎ 1–5 แล้ว เก็บตัวแรก
- **DQ gate:** ถ้าแถวเสีย > 15% ของไฟล์ → `HALTED` ไม่เขียน silver แต่ยังบันทึก quarantine และ run log
- `status = 'FAILED'` **ไม่ใช่** ข้อมูลเสีย เป็นเหตุการณ์ธุรกิจจริง ต้องขึ้น silver

## 4. สัญญาของ `load_day(day, raw_dir, db_path)`
- `ingested_at` = เที่ยงคืนหลังจบวันของไฟล์ (ไม่ใช้ `now()`) เพื่อให้ backfill ได้ผลเดิม
- เขียนทุกตารางใน transaction เดียว
- **รันซ้ำได้:** silver upsert ตาม `event_id`, quarantine ลบของ `source_file` เดิมก่อนใส่ใหม่, `pipeline_runs` เพิ่ม 1 แถวทุกครั้ง
- **Reconciliation:** `rows_read = rows_silver + rows_quarantined` เสมอ
- event มาสายได้ `event_date` จากเวลาจริง ไม่ใช่จากชื่อไฟล์

## 5. Gold marts, PDPA และ dashboard (วันที่ 3)
- `sql/marts.sql` สร้าง 9 ตาราง `mart_*` ใหม่ทั้งหมดทุกรอบ (DROP + CREATE ใน transaction เดียว) เรียกผ่าน `pipeline/marts.py` และท้าย `run_all`
- **เกณฑ์วงเงิน:** ยอด `transfer_complete` สะสมต่อบัญชีต่อวันเกิน 50,000 บาท (5,000,000 สตางค์) เก็บรายการแรกที่ทำให้เกิน
- **Structuring:** โอนสำเร็จ ≥ 4 ครั้งในหน้าต่าง 60 นาที ทุกครั้ง < 50,000 บาท รวม > 50,000 บาท
- **Dormant:** ไม่มี `transfer_complete` ≥ 14 วัน นับถึงวันล่าสุดที่มีข้อมูล (ไม่ใช้ `now()`)
- **PDPA:** `dim_users` เก็บแค่ `national_id_hash` (SHA-256 + salt จาก env `PII_SALT`), `phone_masked` (4 ตัวท้าย), `full_name_masked` ข้อมูลจริงไม่ลง DB
- detector (`pipeline/detectors.py`) และ dashboard (`pipeline/report.py`, `app.py`) อ่านจาก `mart_*` เท่านั้น มีเพียง `pipeline/evaluate_truth.py` ที่อ่าน `truth.json`
- **เกณฑ์จบ:** ตัวเลขบน dashboard ตรงกับ SQL บน silver (`tests/test_marts.py::test_dashboard_numbers_match_sql`)

## 6. วิธีเช็กว่าเป็นไปตามสเปก
```
python -m pytest -v
ruff check .
```
