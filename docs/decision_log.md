# Engineering Decision Log

> บันทึกการตัดสินใจด้วยภาษาของตัวเอง (สั้นๆ 3–5 บรรทัดต่อหัวข้อ) เพื่อใช้ทบทวนก่อนสัมภาษณ์ว่า **"ทำไมถึงเลือกแบบนี้ ไม่เลือกอีกแบบ"**

---

## Day 1 (2026-11-29) — วางรากฐาน Schema, Storage และ Truth Harness

### 1. เลือก DuckDB แทน PostgreSQL + Docker หรือ SQLite
> **[เปลี่ยนแล้ว 1 ธ.ค.]** ย้ายมาใช้ SQLite ตาม roadmap hero project ดูเหตุผลในข้อ 4 ด้านล่าง

- **เหตุผล:** โปรเจกต์นี้เป็นงาน Analytical Warehouse (OLAP) ที่เน้น Window Functions และ Aggregation — DuckDB เป็นไฟล์เดียวไม่ต้องจูน Docker แต่รองรับ SQL วิเคราะห์ครบ (`DATE_TRUNC`, `LAG`, `NTILE`, `DECIMAL`, อ่าน JSONL ตรง) และรันใน GitHub Actions ได้ทันที
- **Trade-off:** ไม่รองรับ multi-user concurrent writes แบบ OLTP (ถ้าขึ้น v2 ที่ต้องทำ `GRANT analyst` ค่อยย้าย SQL ชุดเดิมขึ้น Postgres)

### 2. เก็บยอดเงินเป็น `BIGINT` หน่วยสตางค์ (`amount_satang`) แทน `FLOAT`
- **เหตุผล:** เลขทศนิยมฐานสอง (`FLOAT`) ทำให้ผลบวกยอดเงินเพี้ยน (`0.1 + 0.2 != 0.3`) ซึ่งเป็นบั๊กต้องห้ามในระบบการเงิน
- **Trade-off:** ต้องหาร `100.0` ตอนแสดงผลในรายงาน แต่การคำนวณและ Reconciliation ระหว่าง Silver กับ Gold ตรงเป๊ะทุกสตางค์

### 3. แยก "Data Quality Failure" ออกจาก "Business Failure"
- **เหตุผล:** ถ้าแอปล่ม 2 ชม. แล้ว `status = 'FAILED'` พุ่งสูง นั่นคือเหตุการณ์จริงที่ต้องปล่อยผ่านไปให้ Detector จับ ไม่ใช่ข้อมูลเสีย — ประตู DQ Circuit Breaker ต้องตรวจเฉพาะความเสียหายเชิงโครงสร้าง/ข้อมูล (`null user_id`, `amount < 0`, `duplicate`, `future timestamp`)

---

## Hero Day 1 (2026-12-05) — SQLite schema + กฎ DQ

### 4. เปลี่ยนจาก DuckDB เป็น SQLite (ตัดสินใจ 1 ธ.ค., แปลง DDL 5 ธ.ค.)
- **เหตุผล:** `sqlite3` มากับ Python ไม่ต้องติดตั้งอะไรเพิ่ม รันใน CI ได้ทันที และเคยใช้ใน financial-etl-pipeline มาแล้ว (upsert `ON CONFLICT`, run log) เวลามีแค่ 4 วัน เลยเลือกของที่คุ้นมือ
- **ชนิดข้อมูล:** เวลาเก็บเป็น `TEXT` ISO-8601 UTC, เงินเป็น `INTEGER` สตางค์, ตาราง silver/quarantine/runs เป็น `STRICT` ใส่ชนิดผิดแล้ว error ทันที และมี `CHECK (amount_satang >= 0)`
- **Trade-off:** SQLite ไม่มีชนิด timestamp จริงและไม่มี `DECIMAL` ฟังก์ชันวิเคราะห์น้อยกว่า DuckDB แต่ window function (`SUM() OVER`) ที่ต้องใช้ใน mart วงเงิน 50,000 บาทมีครบ

### 5. ใช้ "เที่ยงคืนหลังจบวันของไฟล์" เป็น `ingested_at` ตอนตรวจ
- **ปัญหา:** กฎเวลาเทียบ `event_ts_utc` กับ `ingested_at` ถ้าใช้ `datetime.now()` (ธ.ค.) ตอนโหลดไฟล์ พ.ย. ย้อนหลัง แถวที่ generator ตั้งใจใส่เวลาอนาคต (วันของไฟล์ + 3 วัน) จะกลายเป็นอดีตและหลุดกฎ
- **ที่เลือก:** ไฟล์ `events_2026-11-01.jsonl` ใช้ `2026-11-02T00:00:00Z` เป็นเวลาอ้างอิง ผลจึงเหมือนเดิมทุกครั้งที่รัน (idempotent / backfill ได้)
- **ทางเลือกที่ตัดออก:** `datetime.now()` (ผลเปลี่ยนตามวันที่รัน) และเวลาจาก mtime ของไฟล์ (เปลี่ยนเมื่อ copy ไฟล์)

### 6. กฎ DQ คืนเหตุผลเดียว และเช็ก duplicate เฉพาะแถวที่ผ่านกฎอื่น
- `validate_event_row()` คืนเหตุผลของกฎแรกที่ไม่ผ่าน (early return) อ่านง่ายและนับสถิติต่อเหตุผลได้ตรง
- `DUPLICATE_EVENT` ตรวจใน `load_day` หลังกรองแถวเสียแล้ว ถ้าตรวจก่อน สำเนาที่เสียซึ่งมาก่อนจะทำให้แถวดีที่ตามมาโดนทิ้ง (บทเรียนจาก `transform.py` ในโปรเจคเก่า)
- **ผลกับข้อมูลจริง 30 วัน:** อ่าน 30,570 แถว → silver 29,144 + quarantine 1,426 (แถวเสียจาก generator 566 แถว จับได้ครบ ไม่มีแถวดีโดนตัดผิด)

---

## Hero Day 2 (2026-12-05) — load_day + run_all

### 7. silver ใช้ upsert แต่ raw / quarantine ใช้ลบแล้วใส่ใหม่
- silver มี `event_id` เป็น key เลยใช้ `ON CONFLICT(event_id) DO UPDATE` ได้ รันซ้ำแล้วแถวไม่เพิ่ม
- `raw_events` กับ `silver_quarantine` ไม่มี key ที่ไม่ซ้ำ (แถวเสียอาจไม่มี event_id) เลย `DELETE ... WHERE source_file = ?` แล้ว insert ใหม่ อยู่ใน transaction เดียวกัน ถ้า insert พังของเดิมไม่หาย
- `pipeline_runs` ตั้งใจ insert ทุกครั้ง เพราะอยากเก็บประวัติการรันทั้งหมด

### 8. วันที่ HALTED ไม่หยุดวันอื่น
- แต่ละไฟล์เป็นอิสระต่อกัน ถ้าวันหนึ่งเสียเกิน 15% ให้บันทึก HALTED + quarantine ไว้ แล้วโหลดวันถัดไปต่อ ไม่ raise ให้ทั้ง batch ล้ม
- `run_all` คืน dict วัน -> สถานะ แล้วสรุปวันที่ HALTED ไว้ท้าย output

### บั๊กที่เจอ
- พิมพ์ pattern ของ `glob` ผิด (`evects_`) แล้วโหลดได้ 0 ไฟล์โดยไม่มี error เลย → ตอนนี้มีเทสต์ `test_run_all_loads_every_day_in_order` กันไว้
- ลืม comma ใน `(source_file,)` SQLite เลยแตก string ออกเป็นทีละตัวอักษร

---

## Hero Day 3 (2026-12-07) — Gold marts + PDPA + detectors + dashboard

### 9. Mart สร้างใหม่ทั้งหมดทุกรอบ (DROP + CREATE) แทน incremental
- ข้อมูล 30 วัน ~29,000 แถว สร้าง 9 mart ใหม่ทั้งหมดใช้เวลาไม่ถึงวินาที เลยเลือกแบบง่ายที่ถูกแน่นอนก่อน
- ได้ idempotent ฟรี และ event มาสายจะถูกนับเข้าวันที่ถูกต้องเองทุกรอบ (ไม่ต้องทำ lookback 2 วัน)
- ทั้งหมดอยู่ใน transaction เดียว ถ้า SQL ตัวไหนพัง mart เดิมยังอยู่ครบ dashboard ไม่พัง
- ถ้าข้อมูลใหญ่ขึ้นมากค่อยเปลี่ยนเป็น incremental ตาม `event_date`

### 10. วงเงิน 50,000 บาท นับเฉพาะ `transfer_complete`
- start / confirm ยังไม่ใช่เงินออกจริง ส่วน failed คือเงินไม่ได้ออก นับแค่ complete
- ใช้ `SUM() OVER (PARTITION BY account_id, event_date ORDER BY event_ts_utc, event_id)` หายอดสะสม แล้วเก็บ "รายการแรกที่ทำให้เกิน" 1 แถวต่อบัญชีต่อวัน ใส่ `event_id` ใน ORDER BY กันเวลาเท่ากันแล้วผลสลับ
- ผล: 169 บัญชี-วันที่เกินเกณฑ์ ส่วนใหญ่เป็นลูกค้าปกติที่โอนเยอะ เกินวงเงินอย่างเดียวยังไม่ใช่เรื่องผิด

### 11. Structuring แยกจากเกณฑ์วงเงิน
- คนที่ตั้งใจหลบเกณฑ์จะโอนครั้งละไม่ถึง 50,000 หลายๆ ครั้ง กฎที่ใช้: โอนสำเร็จ ≥ 4 ครั้งใน 60 นาที ทุกครั้ง < 50,000 แต่รวมกัน > 50,000
- ใช้ window `RANGE BETWEEN 3600 PRECEDING AND CURRENT ROW` บนเวลาแบบวินาที (`strftime('%s', ...)`) ได้หน้าต่างเลื่อน 60 นาทีจริง ไม่ใช่แบ่งตามชั่วโมงตายตัว (ถ้าแบ่ง 10:00-11:00 คนที่โอน 10:50-11:20 จะหลุด)
- ไม่ได้ใช้ช่วง 45,500-49,800 ของ generator มาตั้งกฎ เพราะนั่นคือการลอกเฉลย

### 12. PDPA: ข้อมูลส่วนบุคคลไม่ลง warehouse เลย
- เลขบัตร → SHA-256 + salt (นับคนซ้ำ/join ได้ แต่ย้อนกลับไม่ได้) salt อ่านจาก env `PII_SALT` ไม่ commit ค่าจริง
- เบอร์โทรเหลือ 4 ตัวท้าย ชื่อเหลือชื่อต้น + อักษรแรกของนามสกุล
- mask ตั้งแต่ตอนโหลด ไม่ใช่ตอนแสดงผล มีเทสต์ dump ทั้ง DB แล้วหาเลขบัตร/เบอร์/ชื่อจริงต้องไม่เจอ
- PII ปลอมใน generator ใช้ rng แยก (`seed * 1000 + 7`) event ทุกแถวและ truth.json เลยเหมือนเดิมทุกไบต์

### 13. เกณฑ์ detector และผล Precision / Recall
- แอปล่ม: ชั่วโมงที่โอนพัง ≥ 30% (ปกติ ~2%) และพัง ≥ 3 รายการ กันชั่วโมงดึกที่มีโอนแค่ 1-2 รายการแล้วพัง 1 รายการได้ 50%
- release regression: confirm rate < 80% (ปกติ ~92%) ในวันที่มี start ≥ 30 และต้องเป็นแบบนี้ ≥ 3 วัน ตอนแรกใช้แค่วันเดียว iOS 2.3.0 โดนจับผิด 1 วัน (76%)
- seed 42: ทั้ง 3 เหตุการณ์ได้ Precision / Recall 100%
- ลองกับ seed อื่น: seed 123 แอปล่มจับได้ 1 จาก 2 ชั่วโมง (recall 50%) เพราะชั่วโมงนั้นมีโอนน้อยจนพังไม่ถึง 3 รายการ ยอมรับไว้ก่อน ถ้าจะแก้ต้องดู session ที่หายไปด้วย ไม่ใช่แค่อัตราพัง

---

## Hero Day 4 (2026-12-11) — ปล่อยงาน

### 14. Dashboard สร้าง warehouse เองถ้ายังไม่มี
- `warehouse.db` กับ `data/` ไม่อยู่ใน git (ข้อมูลสร้างใหม่ได้จาก seed) แต่ Streamlit Community Cloud มีแค่โค้ดจาก repo
- ที่เลือก: `app.py` เรียก generator (seed 42) → `run_all` → `build_marts` ครั้งแรกที่เปิด แล้ว cache ด้วย `st.cache_resource` ใช้โค้ด pipeline ตัวเดียวกับ CLI ไม่มีทางลัด ตัวเลขบน dashboard จึงตรงกับ CI
- **ทางเลือกที่ตัดออก:** commit `warehouse.db` (14 MB, binary, เก่าทันทีที่แก้โค้ด) และโหลดจาก cloud storage (ต้องมี credentials)
- ตรวจแล้ว: เริ่มจากไม่มี DB สร้างเสร็จในไม่กี่วินาที KPI ตรงกับ `evaluate_truth` (30,570 / 29,144 / 1,426, 169 เกินวงเงิน, 5 structuring)

