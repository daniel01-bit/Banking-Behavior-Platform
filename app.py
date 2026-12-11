"""Streamlit dashboard: streamlit run app.py

อ่านจาก Gold marts ผ่าน pipeline/report.py เท่านั้น (ไม่ query silver ตรง)
ถ้ายังไม่มี warehouse.db (เช่นตอน deploy บน Streamlit Community Cloud) จะสร้างให้เอง:
generator seed 42 -> run_all 30 วัน -> Gold marts ใช้เวลาประมาณ 10 วินาที ครั้งเดียวต่อ container
"""

from __future__ import annotations

import os
from pathlib import Path

import pandas as pd
import streamlit as st

from generator.generate_data import generate_dataset
from pipeline import report
from pipeline.marts import build_marts
from pipeline.run_all import run_all

DB_PATH = Path(os.environ.get("WAREHOUSE_DB", "warehouse.db"))
RAW_DIR = Path("data/raw")


@st.cache_resource(show_spinner="กำลังสร้างข้อมูลสังเคราะห์และรัน pipeline (ครั้งแรกครั้งเดียว)...")
def ensure_warehouse(db_path: Path) -> Path:
    """สร้าง warehouse จาก generator ถ้ายังไม่มี ใช้ pipeline ตัวเดียวกับ CLI ทุกขั้น."""
    if not db_path.exists():
        if not any(RAW_DIR.glob("events_*.jsonl")):
            generate_dataset(seed=42, days=30, out_dir="data")
        run_all(raw_dir=RAW_DIR, db_path=db_path)
        build_marts(db_path=db_path, raw_dir=RAW_DIR)
    return db_path


st.set_page_config(page_title="Banking Behavior Platform", layout="wide")
st.title("Banking Behavior Platform")
st.caption("ข้อมูลสังเคราะห์ 600 ผู้ใช้ × 30 วัน (พ.ย. 2026) · อ่านจาก Gold marts ใน SQLite · "
           "สลับโหมดมืด/สว่างได้ที่เมนู ⋮ → Settings → Theme")

ensure_warehouse(DB_PATH)

k = report.kpis(DB_PATH)

c1, c2, c3, c4 = st.columns(4)
c1.metric("แถวที่อ่าน", f"{k['rows_read']:,}")
c2.metric("ขึ้น silver", f"{k['rows_silver']:,}")
c3.metric("quarantine", f"{k['rows_quarantined']:,}",
          f"{k['rows_quarantined'] / k['rows_read']:.1%} ของทั้งหมด", delta_color="off")
c4.metric("วันที่ HALTED", f"{k['halted_days']} / {k['days_loaded']}")

c5, c6, c7, c8 = st.columns(4)
c5.metric("ยอดโอนสำเร็จ (บาท)", f"{k['transfer_satang'] / 100:,.2f}")
c6.metric("บัญชี-วันที่เกิน 50,000 บาท", f"{k['n_over_limit']:,}")
c7.metric("แจ้งเตือน structuring", f"{k['n_structuring_alerts']:,}")
c8.metric("ลูกค้าไม่โอน 14 วัน+", f"{k['n_dormant_customers']:,}")

st.divider()

left, right = st.columns(2)
with left:
    st.subheader("สัดส่วนช่องทาง")
    share = pd.DataFrame(report.channel_share(DB_PATH))
    st.dataframe(share, hide_index=True, width="stretch")
    daily = pd.DataFrame(report.channel_daily(DB_PATH))
    st.line_chart(daily.pivot(index="event_date", columns="channel", values="n_events"))
with right:
    st.subheader("แนวโน้มแถวเสีย (% quarantine ต่อวัน)")
    dq = pd.DataFrame(report.dq_trend(DB_PATH))
    st.line_chart(dq.set_index("run_date")["quarantine_pct"])
    st.dataframe(pd.DataFrame(report.quarantine_reasons(DB_PATH)), hide_index=True,
                 width="stretch")

st.subheader("รายการแรกที่ทำให้ยอดโอนสะสมเกิน 50,000 บาท/วัน")
st.dataframe(pd.DataFrame(report.over_limit(DB_PATH)), hide_index=True, width="stretch")

st.subheader("สงสัย structuring (โอน ≥ 4 ครั้งใน 60 นาที ครั้งละไม่ถึง 50,000 รวมเกิน 50,000)")
st.dataframe(pd.DataFrame(report.structuring_alerts(DB_PATH)), hide_index=True,
             width="stretch")

st.subheader("ลูกค้าที่ไม่มีธุรกรรม 14 วันขึ้นไป")
st.dataframe(pd.DataFrame(report.dormant_customers(DB_PATH)), hide_index=True,
             width="stretch")

st.subheader("Run log (รอบล่าสุดของแต่ละวัน)")
st.dataframe(dq, hide_index=True, width="stretch")
