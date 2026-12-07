# Banking Behavior Platform (Truth-Harness Data Engineering Pipeline)

> **สถานะปัจจุบัน (7 ธ.ค. 2026):** Pipeline ครบ Raw → Silver/Quarantine → Gold marts → Detectors → Dashboard เทสต์ 68 ข้อผ่าน และ detector จับเหตุการณ์ที่ฝังไว้ได้ครบ (Precision/Recall 100% ที่ seed 42)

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
- [ ] **Day 4 (8 ธ.ค.):** deploy dashboard + ทบทวนโค้ดและซ้อมเล่า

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

รันเทสต์:

```powershell
python -m pytest -q
ruff check .
```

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

ข้อจำกัด: ที่ seed 123 detector แอปล่มจับได้ 1 จาก 2 ชั่วโมง เพราะชั่วโมงที่สองมีโอนน้อยจนพังไม่ถึงเกณฑ์ขั้นต่ำ 3 รายการ รายละเอียดเหตุผลของทุกการตัดสินใจอยู่ใน [`docs/decision_log.md`](docs/decision_log.md)
