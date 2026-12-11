# Banking Behavior Platform (Truth-Harness Data Engineering Pipeline)

> **สถานะ (11 ธ.ค. 2026): v1 เสร็จ** Pipeline ครบ Raw → Silver/Quarantine → Gold marts → Detectors → Dashboard เทสต์ 68 ข้อผ่าน, CI รัน end-to-end ทุก push และ detector จับเหตุการณ์ที่ฝังไว้ได้ครบ (Precision/Recall 100% ที่ seed 42)

**Live dashboard:** https://banking-behavior-platform-gujxv8kxynezhy6jnmvpjj.streamlit.app/

![Dashboard](docs/img/dashboard.png)

โปรเจกต์ Data Engineering แบบ Medallion (`Raw -> Silver + Quarantine -> DQ Gate -> Gold SQL Marts -> Detectors`) บน **SQLite** สำหรับจำลองและตรวจจับพฤติกรรมแอปธนาคาร

> **ข้อจำกัดสำคัญ (อ่านก่อน):** โปรเจกต์นี้ใช้ **ข้อมูลสังเคราะห์** ที่ฝังเหตุการณ์ไว้พร้อมไฟล์เฉลยลับ (`data/truth/truth.json`) ตัวเลข Precision/Recall ที่วัดได้ **พิสูจน์ว่า Pipeline และตัวตรวจจับทำงานถูกต้องตามที่ออกแบบ ไม่ได้พิสูจน์ว่าค้นพบพฤติกรรมลูกค้าธนาคารจริง**

---

## สถาปัตยกรรม

```mermaid
flowchart LR
    GEN["Generator (seed + truth.json)"] --> RAW["Raw / Bronze"]
    RAW --> DQ{"DQ Gate"}
    DQ -->|"Bad rows"| QUAR["Quarantine"]
    DQ -->|"Bad rate > 15%"| HALT["Circuit Breaker HALT"]
    DQ -->|"Pass"| SILVER["Silver (UTC, Deduped)"]
    SILVER --> GOLD["Gold SQL Marts"]
    GOLD --> DET["Detectors (ห้ามอ่าน truth.json)"]
    DET --> EVAL["Evaluator เทียบ truth.json"]
```

---

## ความคืบหน้า

- [x] **Day 1 (5 ธ.ค.):** SPEC.md, DDL SQLite (STRICT + CHECK), กฎ DQ 5 ข้อใน `validate_event_row()`
- [x] **Day 2 (5 ธ.ค.):** `load_day()` รันซ้ำได้ (upsert silver, quarantine พร้อมเหตุผล, raw_events, `pipeline_runs`, DQ gate 15%) + `run_all` 30 วัน
- [x] **Day 3 (7 ธ.ค.):** Gold marts 9 ตาราง (`sql/marts.sql`), PDPA masking, detectors + evaluator, Streamlit dashboard
- [x] **CI:** GitHub Actions (pytest + ruff)
- [x] **Day 4 (11 ธ.ค.):** dashboard สร้าง warehouse เองถ้ายังไม่มี (พร้อม deploy บน Streamlit Community Cloud), README ฉบับสมบูรณ์ + ภาพ dashboard, หัวข้อ "สิ่งที่ผมตัดสินใจ"

---

## วิธีรัน

```powershell
python -m pip install -r requirements.txt
python -m generator.generate_data --seed 42 --days 30   # สร้าง data/raw + data/truth (ไม่ได้อยู่ใน git)
python -m pipeline.run_all                              # โหลด 30 วัน + สร้าง Gold marts -> warehouse.db
python -m pipeline.evaluate_truth                       # Precision / Recall เทียบ truth.json
```

เปิด dashboard:

```powershell
python -m pip install -r requirements-app.txt
streamlit run app.py
```

ถ้ายังไม่มี `warehouse.db` ตัว app จะรัน generator (seed 42) → `run_all` → Gold marts ให้เองครั้งแรก (~10 วินาที) จึง deploy บน [Streamlit Community Cloud](https://share.streamlit.io) ได้ทันที: เลือก repo นี้, branch `main`, main file `app.py`, ใน Advanced settings เลือก Python 3.12 ขึ้นไป

รันเทสต์:

```powershell
python -m pytest -q
ruff check .
```

---

## สิ่งที่ผมตัดสินใจ

1. **เก็บเงินเป็น INTEGER หน่วยสตางค์ ไม่ใช่ REAL** โปรเจกต์ ETL ก่อนหน้าผมเก็บราคาเป็น REAL แล้วเจอปัญหาทศนิยมลอยตอนบวกยอด (`0.1 + 0.2 != 0.3`) เงินของธนาคารต้องบวกแล้วตรงทุกสตางค์ เลยเก็บ `amount_satang` เป็นจำนวนเต็ม แล้วค่อยหาร 100 ตอนแสดงผลเท่านั้น
2. **รันซ้ำกี่รอบข้อมูลก็ไม่ซ้ำ (idempotent)** silver ใช้ `event_id` เป็น primary key แล้ว upsert (`ON CONFLICT DO UPDATE`) ส่วน raw กับ quarantine ไม่มี key ที่ไม่ซ้ำ เลยลบของไฟล์นั้นแล้วใส่ใหม่ ทุกอย่างของหนึ่งวันอยู่ใน transaction เดียว ถ้าพังกลางทางของเดิมไม่หาย และ `ingested_at` ใช้เวลาเที่ยงคืนหลังวันของไฟล์ ไม่ใช่ `now()` ผลจึงเหมือนเดิมทุกครั้งที่ backfill
3. **แถวเสียไม่ทิ้ง แต่เก็บพร้อมเหตุผล** ทุกแถวที่ไม่ผ่านกฎลง `silver_quarantine` พร้อม `reject_reason` และตรวจได้ว่า `rows_read = silver + quarantine` ทุกวัน ถ้าวันไหนเสียเกิน 15% จะ HALTED วันนั้นแต่ไม่หยุดวันอื่น
4. **Dedup หลังกรองแถวเสีย** ถ้าเช็ก `event_id` ซ้ำก่อน สำเนาที่เสียซึ่งมาก่อนจะทำให้แถวดีที่ตามมาโดนทิ้ง
5. **Query วงเงิน 50,000 บาท ใช้ window function** `SUM(amount_satang) OVER (PARTITION BY account_id, event_date ORDER BY event_ts_utc, event_id)` หายอดสะสม แล้วเก็บรายการแรกที่ทำให้เกิน ใส่ `event_id` ใน ORDER BY กันเวลาเท่ากันแล้วผลสลับ
6. **Structuring แยกจากวงเงิน** คนที่หลบเกณฑ์จะโอนครั้งละไม่ถึง 50,000 หลายครั้ง เลยใช้หน้าต่างเลื่อน 60 นาทีจริง (`RANGE BETWEEN 3600 PRECEDING`) ไม่ใช่ตัดตามชั่วโมง และไม่ได้ลอกช่วงตัวเลขจาก generator มาตั้งกฎ
7. **PDPA: ข้อมูลส่วนบุคคลไม่เข้า warehouse เลย** เลขบัตร hash ด้วย SHA-256 + salt (จาก env), เบอร์เหลือ 4 ตัวท้าย, ชื่อเหลือชื่อต้น + อักษรแรกนามสกุล ทำตอนโหลด มีเทสต์ dump ทั้ง DB แล้วต้องหาข้อมูลจริงไม่เจอ
8. **SQLite ก่อน DuckDB** ข้อมูล 30,000 แถวไม่ต้องการ engine แบบ columnar และ SQLite มากับ Python ไม่ต้องลงอะไรเพิ่ม ถ้าข้อมูลโตเป็นหลักล้านแถวค่อยย้ายเป็น DuckDB + Parquet แบ่ง partition ตามวัน

เหตุผลเต็ม ทางเลือกที่ตัดทิ้ง และบั๊กที่เจอระหว่างทางอยู่ใน [`docs/decision_log.md`](docs/decision_log.md)

---

## โครงสร้าง

| ไฟล์ | หน้าที่ |
|---|---|
| `pipeline/contracts.py` | ค่าคงที่, DDL, กฎ DQ `validate_event_row()` |
| `pipeline/load.py` | `load_day()` raw → silver / quarantine + run log ใน transaction เดียว |
| `pipeline/run_all.py` | วนทุกไฟล์ใน `data/raw` แล้วสร้าง Gold marts |
| `pipeline/pii.py` | PDPA: hash เลขบัตร, mask เบอร์/ชื่อ ก่อนลง `dim_users` |
| `sql/marts.sql` | Gold marts 9 ตาราง (DROP + CREATE รันซ้ำได้) |
| `pipeline/marts.py` | รัน `sql/marts.sql` ใน transaction เดียว |
| `pipeline/detectors.py` | จับแอปล่ม, release regression, structuring จาก mart (ไม่อ่านเฉลย) |
| `pipeline/evaluate_truth.py` | เทียบผล detector กับ `truth.json` |
| `pipeline/report.py` + `app.py` | query ของ dashboard (อ่าน mart เท่านั้น) + หน้า Streamlit |

## Gold marts

| ตาราง | คำตอบ |
|---|---|
| `mart_customer_daily` | สรุปรายวันต่อลูกค้า: events, sessions, โอนสำเร็จ/ล้มเหลว, ยอดเงิน |
| `mart_over_limit` | รายการแรกที่ทำให้ยอดโอนสะสมต่อบัญชีต่อวันเกิน 50,000 บาท (`SUM() OVER`) |
| `mart_structuring_alerts` | โอน ≥ 4 ครั้งใน 60 นาที ครั้งละ < 50,000 แต่รวม > 50,000 (`RANGE 3600 PRECEDING`) |
| `mart_dormant_customers` | ลูกค้าที่ไม่มีธุรกรรม 14 วันขึ้นไป |
| `mart_channel_daily` | สัดส่วน Android / iOS รายวัน |
| `mart_transfer_funnel_daily` | start → confirm → complete ต่อวัน × ช่องทาง × เวอร์ชัน |
| `mart_hourly_health` | อัตราโอนล้มเหลวรายชั่วโมง |
| `mart_dq_daily`, `mart_quarantine_reasons` | แถวเสียรายวันและเหตุผล |

## ผลลัพธ์ (seed 42)

- อ่าน 30,570 แถว → silver 29,144 + quarantine 1,426 (rows_read = silver + quarantine ทุกวัน) ไม่มีวัน HALTED
- 169 บัญชี-วันที่ยอดโอนเกิน 50,000 บาท, 5 เคส structuring, 5 ลูกค้าไม่โอน 14 วันขึ้นไป

| Incident | Precision | Recall |
|---|---:|---:|
| app_outage (ชั่วโมงที่ล่ม) | 100% | 100% |
| release_regression (Android 2.4.0) | 100% | 100% |
| structuring (บัญชี + วัน) | 100% | 100% |

ข้อจำกัด: ที่ seed 123 detector แอปล่มจับได้ 1 จาก 2 ชั่วโมง เพราะชั่วโมงที่สองมีโอนน้อยจนพังไม่ถึงเกณฑ์ขั้นต่ำ 3 รายการ

## ถ้าทำต่อ (v2)

- ย้ายเป็น DuckDB + Parquet แบ่ง partition ตามวัน แล้ว benchmark กับ SQLite ที่ข้อมูลใหญ่ขึ้น 100 เท่า
- mart แบบ incremental ตาม `event_date` แทนสร้างใหม่ทั้งหมด
- detector แอปล่มดู session ที่หายไปด้วย ไม่ใช่แค่อัตราโอนพัง (แก้ recall 50% ที่ seed 123)
- ตั้ง schedule รันรายวันบน GitHub Actions แบบโปรเจกต์ financial-etl-pipeline
