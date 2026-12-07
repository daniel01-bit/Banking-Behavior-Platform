-- =============================================================================
-- Gold marts (SQLite) : สร้างใหม่ทั้งหมดจาก silver_events + dim_users ทุกรอบ
-- DROP + CREATE ใน transaction เดียว = รันซ้ำกี่ครั้งก็ได้ผลเดิม (idempotent)
-- เงินทุกคอลัมน์เป็นสตางค์ (INTEGER) หาร 100.0 เฉพาะตอนแสดงผล
-- dashboard และ detector อ่านจากตาราง mart_* เท่านั้น ห้าม query silver ตรง
-- =============================================================================


-- 1) สรุปรายวันต่อลูกค้า ---------------------------------------------------------
DROP TABLE IF EXISTS mart_customer_daily;
CREATE TABLE mart_customer_daily AS
SELECT
    account_id,
    user_id,
    event_date,
    COUNT(*)                                                  AS n_events,
    COUNT(DISTINCT session_id)                                AS n_sessions,
    SUM(event_type = 'transfer_complete')                     AS n_transfers_completed,
    SUM(event_type = 'transfer_failed')                       AS n_transfers_failed,
    SUM(CASE WHEN event_type = 'transfer_complete'
             THEN amount_satang ELSE 0 END)                   AS transfer_satang
FROM silver_events
GROUP BY account_id, user_id, event_date;


-- 2) วงเงิน 50,000 บาท/บัญชี/วัน ---------------------------------------------------
-- นับเฉพาะ transfer_complete (เงินออกจริง) ไม่นับ start/confirm/failed
-- เก็บ "รายการแรกที่ทำให้ยอดสะสมเกิน" 1 แถวต่อบัญชีต่อวัน
DROP TABLE IF EXISTS mart_over_limit;
CREATE TABLE mart_over_limit AS
WITH completed AS (
    SELECT account_id, user_id, event_date, event_id, event_ts_utc, amount_satang
    FROM silver_events
    WHERE event_type = 'transfer_complete'
),
running AS (
    SELECT
        *,
        SUM(amount_satang) OVER (
            PARTITION BY account_id, event_date
            ORDER BY event_ts_utc, event_id          -- event_id ตัดสินกรณีเวลาเท่ากัน ผลคงที่
        )                                             AS running_satang,
        SUM(amount_satang) OVER (PARTITION BY account_id, event_date) AS day_total_satang,
        COUNT(*)           OVER (PARTITION BY account_id, event_date) AS n_transfers_day
    FROM completed
)
SELECT
    account_id,
    user_id,
    event_date,
    event_id        AS crossing_event_id,
    event_ts_utc    AS crossing_ts_utc,
    amount_satang   AS crossing_amount_satang,
    running_satang  AS running_satang_at_crossing,
    day_total_satang,
    n_transfers_day
FROM running
WHERE running_satang > 5000000                       -- STRUCTURING_REPORT_LIMIT_SATANG
  AND running_satang - amount_satang <= 5000000;     -- ก่อนรายการนี้ยังไม่เกิน = รายการแรกที่ทะลุ


-- 3) Structuring (ซอยรายการหลบเกณฑ์) ---------------------------------------------
-- กฎ: โอนสำเร็จ >= 4 รายการภายใน 60 นาที ทุกรายการ < 50,000 บาท แต่รวมกัน > 50,000 บาท
-- RANGE 3600 PRECEDING = หน้าต่างเลื่อน 60 นาทีย้อนหลังจากแต่ละรายการ (นับเป็นวินาที)
DROP TABLE IF EXISTS mart_structuring_alerts;
CREATE TABLE mart_structuring_alerts AS
WITH tx AS (
    SELECT
        account_id, user_id, event_date, event_id, event_ts_utc, amount_satang,
        CAST(strftime('%s', event_ts_utc) AS INTEGER) AS ts_epoch
    FROM silver_events
    WHERE event_type = 'transfer_complete'
      AND amount_satang < 5000000
),
windowed AS (
    SELECT
        *,
        COUNT(*)           OVER w AS n_tx_60min,
        SUM(amount_satang) OVER w AS window_satang,
        MIN(event_ts_utc)  OVER w AS window_start_utc
    FROM tx
    WINDOW w AS (
        PARTITION BY account_id
        ORDER BY ts_epoch
        RANGE BETWEEN 3600 PRECEDING AND CURRENT ROW
    )
)
SELECT
    account_id,
    user_id,
    event_date,
    MIN(window_start_utc) AS first_window_start_utc,
    MAX(n_tx_60min)       AS max_tx_in_60min,
    MAX(window_satang)    AS max_window_satang
FROM windowed
WHERE n_tx_60min >= 4
  AND window_satang > 5000000
GROUP BY account_id, user_id, event_date;


-- 4) ลูกค้าที่หยุดทำธุรกรรม 14 วันขึ้นไป ----------------------------------------------
-- as_of_date = วันล่าสุดที่มีข้อมูลใน silver (ไม่ใช้ date('now') ผลจะได้คงที่)
-- ลูกค้าที่ไม่เคยโอนเลย นับจาก signup_date
DROP TABLE IF EXISTS mart_dormant_customers;
CREATE TABLE mart_dormant_customers AS
WITH as_of AS (
    SELECT MAX(event_date) AS as_of_date FROM silver_events
),
last_tx AS (
    SELECT user_id, MAX(event_date) AS last_transfer_date
    FROM silver_events
    WHERE event_type = 'transfer_complete'
    GROUP BY user_id
),
last_seen AS (
    SELECT user_id, MAX(event_date) AS last_seen_date
    FROM silver_events
    GROUP BY user_id
)
SELECT
    u.user_id,
    u.account_id,
    u.channel,
    u.signup_date,
    t.last_transfer_date,
    s.last_seen_date,
    a.as_of_date,
    CAST(julianday(a.as_of_date)
         - julianday(COALESCE(t.last_transfer_date, u.signup_date)) AS INTEGER) AS days_since_last_transfer
FROM dim_users AS u
CROSS JOIN as_of AS a
LEFT JOIN last_tx   AS t ON t.user_id = u.user_id
LEFT JOIN last_seen AS s ON s.user_id = u.user_id
WHERE julianday(a.as_of_date)
      - julianday(COALESCE(t.last_transfer_date, u.signup_date)) >= 14;


-- 5) สัดส่วนช่องทาง (รายวัน) -------------------------------------------------------
DROP TABLE IF EXISTS mart_channel_daily;
CREATE TABLE mart_channel_daily AS
SELECT
    event_date,
    channel,
    COUNT(*)                                  AS n_events,
    COUNT(DISTINCT user_id)                   AS n_active_users,
    SUM(event_type = 'transfer_complete')     AS n_transfers_completed,
    ROUND(100.0 * COUNT(*)
          / SUM(COUNT(*)) OVER (PARTITION BY event_date), 2) AS share_of_events_pct
FROM silver_events
GROUP BY event_date, channel;


-- 6) Funnel โอนเงิน ต่อวัน x ช่องทาง x เวอร์ชัน (ใช้จับ release regression) -----------
DROP TABLE IF EXISTS mart_transfer_funnel_daily;
CREATE TABLE mart_transfer_funnel_daily AS
SELECT
    event_date,
    channel,
    app_version,
    SUM(event_type = 'transfer_start')     AS n_starts,
    SUM(event_type = 'transfer_confirm')   AS n_confirms,
    SUM(event_type = 'transfer_complete')  AS n_completes,
    SUM(event_type = 'transfer_failed')    AS n_failed,
    ROUND(1.0 * SUM(event_type = 'transfer_confirm')
          / NULLIF(SUM(event_type = 'transfer_start'), 0), 4) AS confirm_rate
FROM silver_events
GROUP BY event_date, channel, app_version;


-- 7) สุขภาพรายชั่วโมง (ใช้จับแอปล่ม) -------------------------------------------------
DROP TABLE IF EXISTS mart_hourly_health;
CREATE TABLE mart_hourly_health AS
SELECT
    substr(event_ts_utc, 1, 13) || ':00:00Z'  AS hour_utc,
    COUNT(DISTINCT session_id)                AS n_sessions,
    SUM(event_type = 'transfer_complete')     AS n_completes,
    SUM(event_type = 'transfer_failed')       AS n_failed,
    ROUND(1.0 * SUM(event_type = 'transfer_failed')
          / NULLIF(SUM(event_type IN ('transfer_complete', 'transfer_failed')), 0), 4) AS failure_rate
FROM silver_events
GROUP BY substr(event_ts_utc, 1, 13);


-- 8) คุณภาพข้อมูลรายวัน (จาก run ล่าสุดของแต่ละวัน) -----------------------------------
DROP TABLE IF EXISTS mart_dq_daily;
CREATE TABLE mart_dq_daily AS
WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY run_date ORDER BY started_at_utc DESC) AS rn,
        COUNT(*)     OVER (PARTITION BY run_date)                              AS n_runs
    FROM pipeline_runs
)
SELECT
    run_date,
    rows_read,
    rows_silver,
    rows_quarantined,
    quarantine_rate,
    dq_gate_status,
    duration_ms,
    started_at_utc AS last_run_at_utc,
    n_runs
FROM ranked
WHERE rn = 1;


-- 9) เหตุผลที่โดน quarantine ต่อไฟล์ ------------------------------------------------
DROP TABLE IF EXISTS mart_quarantine_reasons;
CREATE TABLE mart_quarantine_reasons AS
SELECT
    substr(source_file, 8, 10) AS file_date,      -- events_YYYY-MM-DD.jsonl -> YYYY-MM-DD
    reject_reason,
    COUNT(*)                   AS n_rows
FROM silver_quarantine
GROUP BY source_file, reject_reason;
