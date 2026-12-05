# PROJECT_MEMORY.md — Banking Behavior Platform

**Project Name:** `Banking Behavior Platform (Truth-Harness DE Pipeline)`  
**Local Path / Repo:** `c:/Users/ASUS/Desktop/banking-behavior-platform`  
**Current Version / Phase:** `v0.2 (ยก CI + เทสต์จาก financial-etl-pipeline แล้ว — รอเขียน core 5–8 ธ.ค.)`  
**Last Updated:** `2026-12-04`

---

## 1. Core Objective
- สร้าง Data Engineering Pipeline (Bronze/Raw -> Silver + Quarantine -> DQ Gate Circuit Breaker -> Gold SQL Marts -> Detectors) บน SQLite ด้วยข้อมูลพฤติกรรมแอปธนาคารสังเคราะห์ 30 วันพร้อมเฉลยลับ `truth.json` เพื่อวัด Precision/Recall ของตัวตรวจจับได้จริง และเขียนแกนหลัก (DQ rules, SQL Marts, Idempotency tests) ด้วยมือเองให้จบภายใน 6 วัน (~600–900 LOC)

---

## 2. Non-Goals (ห้ามทำใน v1.0 MVP ก่อน 13 ธ.ค.)
- ❌ ไม่รวมโค้ดเก่าจาก `mini-project-quant`, `MODEL-2`, `predict-math1` เข้ามาใน Repo นี้
- ❌ ไม่สร้าง Streamlit Dashboard ขนาดใหญ่ (ใช้ Automated Markdown Report + กราฟ PNG 3 รูปก่อน)
- ❌ ไม่ทำ Streaming / Kafka / Docker Postgres / ML Isolation Forest / LLM Narrator ใน MVP (ยกไป v2.0)
- ❌ ห้ามปล่อยให้ AI เขียนไฟล์ SQL ใน `sql/` และกฎ DQ หลักแทนโดยไม่เขียน/รีวิวเองทุกบรรทัด

---

## 3. Tech Stack & Hard Constraints
- **Core Stack:** Python 3.15 (stdlib `sqlite3`), SQLite, SQL, Matplotlib, `pytest`, `ruff`, GitHub Actions (ตัดสินใจเปลี่ยนจาก DuckDB เป็น SQLite เมื่อ 1 ธ.ค.)
- **Money Precision:** เก็บเงินเป็น `INTEGER` หน่วยสตางค์ (`amount_satang`) เสมอ ห้ามใช้ `FLOAT`
- **Zero Truth Leakage:** โค้ดใน `pipeline/`, `sql/`, และ `evaluation/detectors.py` ห้ามเปิดอ่าน `data/truth/truth.json` เด็ดขาด (`evaluate_truth.py` เท่านั้นที่อ่านได้)
- **DQ vs Business Incident:** แยกขาดระหว่าง Data Quality Failure (null/negative/duplicate/future -> quarantine/halt) กับ Business Failure (`status='FAILED'` -> ปล่อยผ่านไปให้ Detector จับ)

---

## 4. Phase Roadmap & Exit Criteria

### Phase 1: v1.0 Hero Project (5–8 ธ.ค., ส่งใบสมัคร 9–12 ธ.ค., เส้นตาย อา. 13 ธ.ค.) `[Current]`
Roadmap หลัก: https://claude.ai/artifact/33gHhUwX6cAKWq1mfY3Dcy · ข้อมูลยึดแบบใน repo (events JSONL, `event_id`) ตัดสินใจ 4 ธ.ค.
- `[x]` **29 พ.ย. (AI):** `generator/generate_data.py` + `truth.json` + `pipeline/contracts.py` (stub)
- `[x]` **4 ธ.ค. (AI):** ยกจาก financial-etl-pipeline: CI (pytest + ruff), `tests/conftest.py` + `tests/helpers.py`, เทสต์จาก spec `tests/test_dq_rules.py` และ `tests/test_load_day.py` (skip จนกว่าจะเขียน core), แผนที่ pattern `docs/reuse_from_financial_etl.md`
- `[ ]` **ส. 5 ธ.ค. (คุณ):** แก้ DDL ใน `contracts.py` เป็นชนิดของ SQLite + เขียน `validate_event_row()` 5 กฎ → `tests/test_dq_rules.py` ผ่าน + ตัดสินใจเรื่อง `ingested_at` ตอน backfill
- `[ ]` **อา. 6 ธ.ค. (คุณ):** `pipeline/load.py` `load_day()` ใน transaction เดียว (raw → ตรวจ → dedup → DQ gate → upsert silver + quarantine + `pipeline_runs`) + `run_all()` 30 วัน → `tests/test_load_day.py` ผ่าน
- `[ ]` **จ. 7 ธ.ค. (คุณ + AI):** คุณเขียน `sql/marts.sql` (structuring 50,000 บาท ด้วย `SUM() OVER`, สรุปรายวัน/ช่องทาง, funnel ตามเวอร์ชันแอป) · AI ทำ dashboard ที่อ่านจาก mart + ร่าง README
- `[ ]` **อ. 8 ธ.ค. (คุณ):** อ่านไฟล์ AI ทุกไฟล์, เขียน decision log ด้วยภาษาตัวเอง, ซ้อมเล่า 3 เรื่อง
- ถ้ามีเวลา: `detectors.py` + `evaluate_truth.py` (Precision/Recall) และ PDPA masking (ตอนนี้ `dim_users` ยังไม่มีข้อมูลส่วนบุคคลให้ mask)

### Phase 2: v2.0 Hardening `[Locked — หลัง 13 ธ.ค.]`
- เทียบ Rule-based vs Isolation Forest บน `truth.json` เดียวกัน, PII masking + Postgres roles, LLM Insight Narrator ที่ตรวจตัวเลขกับ SQL

---

## 5. Current State & Next Immediate Action
- **เพิ่งทำเสร็จ (4 ธ.ค.):** ยก CI, ruff และรูปแบบเทสต์จาก financial-etl-pipeline มาแล้ว ทุกเทสต์รันผ่านหรือ skip (ยังไม่มีอันไหน fail)
- **Next Immediate Action (ส. 5 ธ.ค.):**
  1. อ่าน `docs/reuse_from_financial_etl.md` หัวข้อ "ข้อควรระวังใหม่"
  2. แก้ DDL ใน `pipeline/contracts.py` ให้เป็นชนิดของ SQLite แล้วเขียน `validate_event_row()` ด้วยมือเอง
  3. รัน `python -m pytest tests/test_dq_rules.py -v` จนผ่านหมด
