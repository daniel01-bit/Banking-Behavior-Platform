# Banking-Behavior-Platform

[![Open in Streamlit](https://static.streamlit.io/badges/streamlit_badge_black_white.svg)](https://banking-behavior-platform-gujxv8kxynezhy6jnmvpjj.streamlit.app/)
[![CI](https://github.com/daniel01-bit/Banking-Behavior-Platform/actions/workflows/ci.yml/badge.svg)](https://github.com/daniel01-bit/Banking-Behavior-Platform/actions/workflows/ci.yml)

🇹🇭 ภาษาไทย | [🇬🇧 English](README.en.md)

Data pipeline แบบ Medallion (Python + SQLite) สำหรับข้อมูลพฤติกรรมการใช้แอปธนาคาร: อ่าน event ดิบรายวัน → ตรวจคุณภาพและแยกแถวเสียพร้อมเหตุผล → โหลดลง silver แบบรันซ้ำได้โดยข้อมูลไม่ซ้ำ → สร้าง Gold marts ด้วย SQL (เช็กวงเงินโอน 50,000 บาท/วัน, structuring, ลูกค้าหยุดใช้งาน) → detector จับเหตุการณ์ผิดปกติ แล้ววัดผลเทียบกับเฉลย


```mermaid
flowchart LR
    G["Generator<br/>seed 42"] --> R["data/raw/<br/>events_YYYY-MM-DD.jsonl"] --> L["load_day()<br/>DQ 5 กฎ + dedup"]
    L -.-> Q{"DQ gate<br/>แถวเสีย &gt; 15% → HALTED"}
    G -.-> T[("truth.json<br/>เฉลย (detector ห้ามอ่าน)")]
    subgraph WH["warehouse.db (SQLite)"]
        direction TB
        subgraph B["Bronze"]
            RE["raw_events"]
        end
        subgraph S["Silver"]
            SE["silver_events"]
            SQ["silver_quarantine"]
            PR["pipeline_runs"]
            DU["dim_users"]
        end
        subgraph GD["Gold"]
            MA["mart_* 9 ตาราง<br/>sql/marts.sql"]
        end
        B --> S --> GD
    end
    L --> WH
    MA --> D["detectors"] --> E["evaluate_truth<br/>Precision / Recall"]
    T --> E
    MA --> A["app.py<br/>Streamlit dashboard"]

    classDef bronze fill:#f3e3d3,stroke:#a0522d,color:#000
    classDef silver fill:#eef1f5,stroke:#708090,color:#000
    classDef gold fill:#fff4c2,stroke:#b8860b,color:#000
    classDef out fill:#dbe9ff,stroke:#1f4e9c,color:#000
    class RE bronze
    class SE,SQ,PR,DU silver
    class MA gold
    class D,E,A out
```

| ชั้น | ตาราง | เก็บอะไร |
| :--- | :--- | :--- |
| 🥉 Bronze | `raw_events` | event ดิบตามที่ได้รับ ไม่แก้อะไร |
| 🥈 Silver | `silver_events` | แถวที่ผ่านกฎ สะอาด เวลาเป็น UTC และ `event_id` ไม่ซ้ำ |
| 🥈 Silver | `silver_quarantine` | แถวเสีย พร้อม `reject_reason` |
| ⚙️ Ops | `pipeline_runs` | ผลของแต่ละรอบ: จำนวนแถว, % แถวเสีย, `PASS` / `HALTED` |
| 🔒 Dim | `dim_users` | ข้อมูลลูกค้าที่ mask PII แล้ว (PDPA) |
| 🥇 Gold | `mart_*` 9 ตาราง | สรุปจาก `sql/marts.sql` ให้ detector และ dashboard อ่าน |

---

## สถานะจริง (อ่านก่อน)

- **v1 เสร็จ (11 ธ.ค. 2026):** ใช้งานได้ครบตั้งแต่ต้นจนปลาย มีเทสต์ 68 ตัว และ CI (`pytest` + `ruff` + รัน pipeline จริงทั้ง 30 วัน) ทุกครั้งที่ push
- **ข้อมูลเป็นข้อมูลสังเคราะห์ทั้งหมด** generator สร้างผู้ใช้ 600 คน × 30 วัน (พ.ย. 2026) และฝังเหตุการณ์ไว้ 3 แบบ (แอปล่ม, release ที่ทำให้โอนสำเร็จน้อยลง, structuring) พร้อมไฟล์เฉลย `truth.json`
- ตัวเลข Precision/Recall ด้านล่าง **พิสูจน์ว่า pipeline และ detector ทำงานถูกตามที่ออกแบบ ไม่ได้พิสูจน์ว่าจับพฤติกรรมลูกค้าธนาคารจริงได้**
- ข้อมูลส่วนบุคคล (ชื่อ, เลขบัตร, เบอร์โทร) เป็นของปลอมจาก generator ทั้งหมด

---

## ระบบทำงานอย่างไร

| ส่วน | ไฟล์ | ทำอะไร |
| :--- | :--- | :--- |
| Generator | `generator/generate_data.py` | สร้าง `events_YYYY-MM-DD.jsonl` 30 ไฟล์ + `dim_users.jsonl` + `truth.json` จาก seed คงที่ ใส่แถวเสีย ~2%, `event_id` ซ้ำ ~3%, มาสาย ~2% |
| Contracts | `pipeline/contracts.py` | DDL ของ SQLite (`STRICT` + `CHECK`) และกฎ DQ 5 ข้อใน `validate_event_row()`: `MISSING_REQUIRED_FIELD`, `INVALID_EVENT_TYPE`, `INVALID_CHANNEL_OR_VERSION`, `INVALID_AMOUNT`, `INVALID_TIMESTAMP` คืนเหตุผลของกฎแรกที่ไม่ผ่าน |
| Load | `pipeline/load.py` | `load_day()` หนึ่งไฟล์ต่อหนึ่ง transaction: เก็บดิบลง `raw_events`, แถวเสียลง `silver_quarantine`, dedup ตาม `event_id` (เฉพาะแถวที่ผ่านกฎ), upsert ลง `silver_events` ด้วย `ON CONFLICT DO UPDATE`, บันทึก `pipeline_runs` ถ้าแถวเสียเกิน 15% วันนั้นเป็น `HALTED` |
| Orchestrator | `pipeline/run_all.py` | วนทุกไฟล์ใน `data/raw` ตามลำดับวัน วันที่ HALTED ไม่หยุดวันอื่น จบแล้วสร้าง Gold marts |
| PDPA | `pipeline/pii.py` | ก่อนลง `dim_users`: เลขบัตร → SHA-256 + salt (`PII_SALT`), เบอร์เหลือ 4 ตัวท้าย, ชื่อเหลือ "ชื่อต้น + อักษรแรกของนามสกุล" |
| Gold marts | `sql/marts.sql`, `pipeline/marts.py` | 9 mart สร้างใหม่ทั้งหมด (DROP + CREATE) ใน transaction เดียว |
| Detectors | `pipeline/detectors.py`, `pipeline/evaluate_truth.py` | อ่านจาก mart เท่านั้น ไม่แตะเฉลย แล้ว `evaluate_truth` เทียบผลกับ `truth.json` และเขียนตารางลง GitHub Step Summary |
| Dashboard | `app.py`, `pipeline/report.py`, `.streamlit/config.toml` | Streamlit ธีมน้ำเงินเข้ม มีโหมดมืดและโหมดสว่าง (ตามระบบของผู้ใช้ สลับได้ที่เมนู ⋮ → Settings) อ่านจาก mart เท่านั้น: KPI, สัดส่วนช่องทาง, แนวโน้มแถวเสีย, รายการเกินวงเงิน, structuring, ลูกค้าหยุดใช้งาน, run log ถ้ายังไม่มี `warehouse.db` แอปจะสร้างข้อมูลและรัน pipeline เองครั้งแรก |

### Gold marts

| ตาราง | ตอบคำถาม |
| :--- | :--- |
| `mart_over_limit` | รายการแรกที่ทำให้ยอดโอนสะสมของบัญชีในวันนั้นเกิน 50,000 บาท (`SUM() OVER (PARTITION BY account_id, event_date ORDER BY event_ts_utc, event_id)`) |
| `mart_structuring_alerts` | โอนสำเร็จ ≥ 4 ครั้งใน 60 นาที ครั้งละไม่ถึง 50,000 แต่รวมเกิน 50,000 (หน้าต่างเลื่อน `RANGE BETWEEN 3600 PRECEDING AND CURRENT ROW`) |
| `mart_dormant_customers` | ลูกค้าที่ไม่มีธุรกรรม 14 วันขึ้นไป |
| `mart_customer_daily` | สรุปรายวันต่อลูกค้า: events, sessions, โอนสำเร็จ/ล้มเหลว, ยอดเงิน |
| `mart_channel_daily` | สัดส่วน Android / iOS รายวัน |
| `mart_transfer_funnel_daily` | start → confirm → complete ต่อวัน × ช่องทาง × เวอร์ชันแอป |
| `mart_hourly_health` | อัตราโอนล้มเหลวรายชั่วโมง |
| `mart_dq_daily`, `mart_quarantine_reasons` | แถวเสียรายวันและเหตุผล |

### ภาพหน้าจอ

![Dashboard (dark)](docs/img/dashboard.png)

<details><summary>โหมดสว่าง</summary>

![Dashboard (light)](docs/img/dashboard_light.png)

</details>

---

## ผลลัพธ์ (seed 42)

- อ่าน 30,570 แถว → silver 29,144 + quarantine 1,426 (`rows_read = silver + quarantine` ทุกวัน) ไม่มีวัน HALTED
- เหตุผลของแถวเสีย: `DUPLICATE_EVENT` 860, `MISSING_REQUIRED_FIELD` 153, `INVALID_AMOUNT` 148, `INVALID_TIMESTAMP` 136, `INVALID_EVENT_TYPE` 129
- 169 บัญชี-วันที่ยอดโอนเกิน 50,000 บาท, 5 เคส structuring, 5 ลูกค้าไม่โอน 14 วันขึ้นไป

| เหตุการณ์ที่ฝังไว้ | Precision | Recall |
| :--- | ---: | ---: |
| app_outage (ชั่วโมงที่ล่ม) | 100% | 100% |
| release_regression (Android 2.4.0) | 100% | 100% |
| structuring (บัญชี + วัน) | 100% | 100% |

ลองกับ seed อื่นด้วย: seed 7 ได้ 100% เหมือนกัน แต่ seed 123 detector แอปล่มจับได้ 1 จาก 2 ชั่วโมง (ดูข้อจำกัด)

---

## วิธีใช้งาน

ทดสอบกับ Python 3.12 ขึ้นไป (CI ใช้ 3.15) ฐานข้อมูลใช้ `sqlite3` ที่มากับ Python

```powershell
python -m pip install -r requirements.txt

python -m generator.generate_data --seed 42 --days 30   # สร้าง data/raw + data/truth (ไม่อยู่ใน git)
python -m pipeline.run_all                              # โหลด 30 วัน + สร้าง Gold marts -> warehouse.db
python -m pipeline.evaluate_truth                       # Precision / Recall เทียบ truth.json
```

รัน `run_all` ซ้ำกี่รอบจำนวนแถวก็เท่าเดิม ไฟล์ที่ได้: `warehouse.db` (เปลี่ยนที่อยู่ได้ด้วย `--db`)

### Dashboard (Streamlit)

```powershell
python -m pip install -r requirements-app.txt
python -m streamlit run app.py
```

เปิดที่ http://localhost:8501 ถ้ายังไม่มี `warehouse.db` แอปจะรัน generator (seed 42) → `run_all` → Gold marts ให้เองครั้งแรก (~10–30 วินาที) เปลี่ยนที่อยู่ฐานข้อมูลได้ด้วยตัวแปร `WAREHOUSE_DB`

แอปนี้ deploy ไว้ที่ https://banking-behavior-platform-gujxv8kxynezhy6jnmvpjj.streamlit.app/ (Streamlit Community Cloud จาก branch `main`)

**ขึ้น Streamlit Community Cloud:** ที่ share.streamlit.io เลือก Create app → repo `daniel01-bit/Banking-Behavior-Platform`, branch `main`, ไฟล์ `app.py` (Advanced settings: Python 3.12) → Deploy

### ตัวอย่าง query

```sql
-- รายการแรกที่ทำให้บัญชีโอนเกิน 50,000 บาทในวันนั้น
SELECT event_date, account_id, crossing_event_id,
       crossing_amount_satang / 100.0     AS crossing_thb,
       running_satang_at_crossing / 100.0 AS running_thb
FROM mart_over_limit
ORDER BY event_date, account_id
LIMIT 10;

-- ผลของแต่ละวัน (รอบล่าสุด)
SELECT run_date, rows_read, rows_silver, rows_quarantined, dq_gate_status
FROM mart_dq_daily
ORDER BY run_date;
```

---

## เทสต์ CI และ lint

```powershell
python -m pytest -q          # 68 tests ไม่ต้องต่อเน็ต
python -m ruff check .       # lint ตาม ruff.toml
```

GitHub Actions (`.github/workflows/ci.yml`) รัน `pytest`, `ruff` และรัน pipeline จริง 30 วันแล้วเขียนตาราง Precision/Recall ลง Step Summary ทุกครั้งที่ push เข้า `main` และทุก pull request เทสต์ครอบคลุม: กฎ DQ ทีละข้อ, รันวันเดิมซ้ำแล้วแถวไม่เพิ่ม, dedup, late arrival, DQ gate 15%, `rows_read = silver + quarantine`, `run_all` ครบทุกวันตามลำดับ, ตัวเลขใน mart ตรงกับการคำนวณจาก silver ตรงๆ, PII ไม่หลุดเข้า DB (dump ทั้ง DB แล้วหาไม่เจอ) และ detector

---

## สิ่งที่ผมตัดสินใจ

1. **เก็บเงินเป็น INTEGER หน่วยสตางค์ ไม่ใช่ REAL** โปรเจกต์ ETL ก่อนหน้าผมเก็บราคาเป็น REAL ซึ่งบวกกันแล้วคลาดได้ (`0.1 + 0.2 != 0.3`) เงินในบัญชีต้องตรงทุกสตางค์ เลยเก็บ `amount_satang` เป็นจำนวนเต็มแล้วหาร 100 ตอนแสดงผลเท่านั้น
2. **รันซ้ำกี่รอบข้อมูลก็ไม่ซ้ำ** silver ใช้ `event_id` เป็น primary key แล้ว upsert ส่วน raw กับ quarantine ไม่มี key ที่ไม่ซ้ำ จึงลบของไฟล์นั้นแล้วใส่ใหม่ ทั้งหมดของหนึ่งวันอยู่ใน transaction เดียว และ `ingested_at` ใช้ "เที่ยงคืนหลังวันของไฟล์" แทน `now()` ผลจึงเหมือนเดิมทุกครั้งที่ backfill
3. **แถวเสียไม่ทิ้ง แต่เก็บลงตารางพร้อมเหตุผล** (โปรเจกต์ก่อนเขียนลง CSV ที่ถูกเขียนทับ) ถ้าวันไหนเสียเกิน 15% วันนั้น HALTED แต่วันอื่นโหลดต่อ
4. **Dedup หลังกรองแถวเสีย** ถ้าเช็กซ้ำก่อน สำเนาที่เสียซึ่งมาก่อนจะทำให้แถวดีที่ตามมาโดนทิ้ง
5. **Structuring แยกจากวงเงิน** คนที่หลบเกณฑ์จะโอนครั้งละไม่ถึง 50,000 หลายครั้ง จึงใช้หน้าต่างเลื่อน 60 นาทีจริง ไม่ใช่ตัดตามชั่วโมง และไม่ได้เอาช่วงตัวเลขจาก generator มาตั้งกฎ (นั่นคือการลอกเฉลย)
6. **PDPA ทำตอนโหลด ไม่ใช่ตอนแสดงผล** ข้อมูลส่วนบุคคลจริงไม่เข้า warehouse เลย
7. **SQLite ก่อน DuckDB** ข้อมูล 30,000 แถวยังไม่ต้องใช้ engine แบบ columnar และ SQLite มี window function ที่ต้องใช้ครบ

เหตุผลเต็ม ทางเลือกที่ตัดทิ้ง และบั๊กที่เจอระหว่างทางอยู่ใน [`docs/decision_log.md`](docs/decision_log.md) spec ของตารางและกฎอยู่ใน [`SPEC.md`](SPEC.md)

---

## ข้อจำกัดที่รู้อยู่

- **ข้อมูลสังเคราะห์** detector ถูกออกแบบมาให้จับเหตุการณ์ที่ generator ฝังไว้ ยังไม่เคยลองกับข้อมูลจริง
- **seed 123 detector แอปล่ม recall 50%** ชั่วโมงที่ล่มชั่วโมงที่สองมีคนโอนน้อย จำนวนที่พังไม่ถึงเกณฑ์ขั้นต่ำ 3 รายการ ถ้าจะแก้ต้องดู session ที่หายไปด้วย ไม่ใช่แค่อัตราโอนพัง
- **เกินวงเงินอย่างเดียวยังไม่ใช่เรื่องผิด** 169 บัญชี-วันส่วนใหญ่เป็นลูกค้าปกติที่โอนเยอะ mart นี้มีไว้ให้คนตรวจต่อ
- Gold marts สร้างใหม่ทั้งหมดทุกรอบ เร็วพอสำหรับ 30,000 แถว (ไม่ถึงวินาที) แต่ถ้าข้อมูลโตมากต้องเปลี่ยนเป็น incremental
- `pipeline_runs` เพิ่มแถวทุกครั้งที่รัน (ตั้งใจเก็บประวัติ) mart อ่านเฉพาะรอบล่าสุดของแต่ละวัน
- บน Streamlit Community Cloud ฐานข้อมูลไม่ถาวร แอปสร้างใหม่จาก seed 42 ทุกครั้งที่รีสตาร์ต ตัวเลขจึงเท่าเดิมเสมอ

---

## แนวทางพัฒนาต่อ

1. ย้ายเป็น DuckDB + Parquet แบ่ง partition ตามวัน แล้ว benchmark กับ SQLite ที่ข้อมูลใหญ่ขึ้น 100 เท่า
2. Gold marts แบบ incremental ตาม `event_date`
3. detector แอปล่มดู session ที่หายไปด้วย (แก้ recall ที่ seed 123)
4. รันอัตโนมัติรายวันบน GitHub Actions แบบ `financial-etl-pipeline`

---

## บทบาทของคน vs AI

โปรเจกต์นี้พัฒนาโดยเจ้าของ repo โดยมี AI (Claude) ช่วยสอน ไกด์ และรีวิว

- **ผมเขียนเอง (AI รีวิวโค้ด):** กฎ DQ 5 ข้อใน `validate_event_row()`, `load_day()` (transaction, upsert, quarantine, run log, DQ gate), `run_all()` และการตัดสินใจในหัวข้อด้านบน
- **ให้ AI ช่วยเขียน:** แปลง DDL เป็น SQLite และ `SPEC.md`, generator ข้อมูลสังเคราะห์, เทสต์จาก spec, CI, Gold marts (`sql/marts.sql`), PDPA masking, detectors + evaluator, dashboard Streamlit ทุกส่วนผ่านเทสต์และ CI ชุดเดียวกัน
