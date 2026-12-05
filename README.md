# Banking Behavior Platform (Truth-Harness Data Engineering Pipeline)

> **สถานะปัจจุบัน:** Generator + `truth.json` + CI และเทสต์จาก spec พร้อมแล้ว — กำลังเขียน Pipeline หลัก (5–8 ธ.ค.)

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

## ความคืบหน้า (Phase-Gated)

- [x] **Day 1:** Data Contracts & DDL (`pipeline/contracts.py`) + Deterministic Generator (`generator/generate_data.py`) ฝัง 3 เหตุการณ์ (`app_outage`, `release_regression`, `structuring`) + Bad Data + Late-Arriving Events
- [ ] **Day 2:** เขียนกฎ DQ (`validate_event_row`) + `pipeline/load.py` `load_day()` (Quarantine + `pipeline_runs` + DQ Circuit Breaker)
- [ ] **Day 3:** Incremental + Lookback 2 วัน + Idempotent Re-run + `--backfill` + `pytest`
- [ ] **Day 4:** Gold SQL Marts 4 ตาราง (เขียน SQL ด้วยมือ) + Reconciliation
- [ ] **Day 5:** Detectors + Truth Evaluator (Precision/Recall) + Report/กราฟ
- [x] **CI:** GitHub Actions (pytest + ruff) + เทสต์จาก spec ของกฎ DQ และ `load_day` (ยกรูปแบบมาจาก financial-etl-pipeline ดู `docs/reuse_from_financial_etl.md`)
- [ ] **Day 6:** Decision Log + README ฉบับเต็ม

---

## วิธีรัน Day 1 (สร้างชุดข้อมูล 30 วัน + `truth.json`)

```powershell
python -m pip install -r requirements.txt
python -m generator.generate_data --seed 42 --days 30
```

ผลลัพธ์จะถูกสร้างไว้ใน:
- `data/raw/events_YYYY-MM-DD.jsonl` (30 ไฟล์รายวัน + `dim_users.jsonl`)
- `data/truth/truth.json` (เฉลยลับ — ใช้เฉพาะตอนประเมินผลใน `evaluate_truth.py` เท่านั้น)

## รันเทสต์

```powershell
python -m pytest -q -rs   # เทสต์ของงานที่ยังไม่เขียนจะขึ้นว่า skipped พร้อมเหตุผล
ruff check .
```
