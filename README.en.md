# Banking-Behavior-Platform

[![Open in Streamlit](https://static.streamlit.io/badges/streamlit_badge_black_white.svg)](https://banking-behavior-platform-gujxv8kxynezhy6jnmvpjj.streamlit.app/)
[![CI](https://github.com/daniel01-bit/Banking-Behavior-Platform/actions/workflows/ci.yml/badge.svg)](https://github.com/daniel01-bit/Banking-Behavior-Platform/actions/workflows/ci.yml)

[🇹🇭 ภาษาไทย](README.md) | 🇬🇧 English

A Medallion-style data pipeline (Python + SQLite) for banking-app behavior events: read daily raw events → validate them and quarantine bad rows with a reason → load silver so reruns never create duplicates → build Gold marts in SQL (50,000 THB/day transfer limit, structuring, dormant customers) → run detectors for anomalies and score them against an answer key.

**Try the dashboard online:** https://banking-behavior-platform-gujxv8kxynezhy6jnmvpjj.streamlit.app/

```mermaid
flowchart LR
    G["Generator<br/>seed 42"] --> R["data/raw/<br/>events_YYYY-MM-DD.jsonl"] --> L["load_day()<br/>5 DQ rules + dedup"]
    L -.-> Q{"DQ gate<br/>bad rows &gt; 15% → HALTED"}
    G -.-> T[("truth.json<br/>answer key (detectors never read it)")]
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
            MA["mart_* x 9<br/>sql/marts.sql"]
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

| Layer | Table | What it holds |
| :--- | :--- | :--- |
| 🥉 Bronze | `raw_events` | Raw events exactly as received |
| 🥈 Silver | `silver_events` | Rows that pass the rules: clean, UTC, unique `event_id` |
| 🥈 Silver | `silver_quarantine` | Bad rows with a `reject_reason` |
| ⚙️ Ops | `pipeline_runs` | One row per run: row counts, bad-row %, `PASS` / `HALTED` |
| 🔒 Dim | `dim_users` | Customers with PII masked (PDPA) |
| 🥇 Gold | `mart_*` x 9 | Summaries from `sql/marts.sql` that detectors and the dashboard read |

---

## Current status (read first)

- **v1 is done (11 Dec 2026):** works end to end, with 68 tests and CI (`pytest` + `ruff` + a real 30-day pipeline run) on every push.
- **All data is synthetic.** The generator creates 600 users × 30 days (Nov 2026) and plants 3 incidents (an app outage, a release that lowers transfer completion, structuring) with an answer key in `truth.json`.
- The Precision/Recall numbers below **show the pipeline and detectors work as designed. They do not show the system finds real customer behavior.**
- All personal data (names, national IDs, phone numbers) is fake, made by the generator.

---

## How it works

| Stage | File | What it does |
| :--- | :--- | :--- |
| Generator | `generator/generate_data.py` | Writes 30 `events_YYYY-MM-DD.jsonl` files, `dim_users.jsonl` and `truth.json` from a fixed seed, with ~2% bad rows, ~3% duplicate `event_id`s and ~2% late arrivals. |
| Contracts | `pipeline/contracts.py` | SQLite DDL (`STRICT` + `CHECK`) and the 5 DQ rules in `validate_event_row()`: `MISSING_REQUIRED_FIELD`, `INVALID_EVENT_TYPE`, `INVALID_CHANNEL_OR_VERSION`, `INVALID_AMOUNT`, `INVALID_TIMESTAMP`. Returns the first failing rule. |
| Load | `pipeline/load.py` | `load_day()` loads one file in one transaction: raw rows to `raw_events`, bad rows to `silver_quarantine`, dedup on `event_id` (only among valid rows), upsert into `silver_events` with `ON CONFLICT DO UPDATE`, and a `pipeline_runs` row. A day with more than 15% bad rows is `HALTED`. |
| Orchestrator | `pipeline/run_all.py` | Loads every file in `data/raw` in date order. A halted day does not stop the others. Builds the Gold marts at the end. |
| PDPA | `pipeline/pii.py` | Before `dim_users`: national ID → SHA-256 + salt (`PII_SALT`), phone keeps the last 4 digits, name keeps the first name + last-name initial. |
| Gold marts | `sql/marts.sql`, `pipeline/marts.py` | 9 marts rebuilt from scratch (DROP + CREATE) in one transaction. |
| Detectors | `pipeline/detectors.py`, `pipeline/evaluate_truth.py` | Read marts only, never the answer key. `evaluate_truth` scores them against `truth.json` and writes a table to the GitHub Step Summary. |
| Dashboard | `app.py`, `pipeline/report.py`, `.streamlit/config.toml` | Streamlit in a navy theme with a dark-mode switch next to the title (on by default; off gives light mode), reading marts only: KPIs, channel share, bad-row trend, over-limit transfers, structuring, dormant customers, run log. If `warehouse.db` is missing, the app generates the data and runs the pipeline on first load. |

### Gold marts

| Table | Answers |
| :--- | :--- |
| `mart_over_limit` | The first transfer that pushes an account's running daily total over 50,000 THB (`SUM() OVER (PARTITION BY account_id, event_date ORDER BY event_ts_utc, event_id)`) |
| `mart_structuring_alerts` | ≥ 4 completed transfers within 60 minutes, each under 50,000 but over 50,000 in total (sliding `RANGE BETWEEN 3600 PRECEDING AND CURRENT ROW`) |
| `mart_dormant_customers` | Customers with no transaction for 14+ days |
| `mart_customer_daily` | Per customer per day: events, sessions, completed/failed transfers, amount |
| `mart_channel_daily` | Android / iOS share per day |
| `mart_transfer_funnel_daily` | start → confirm → complete per day × channel × app version |
| `mart_hourly_health` | Transfer failure rate per hour |
| `mart_dq_daily`, `mart_quarantine_reasons` | Bad rows per day and their reasons |

### Screenshot

![Dashboard (dark)](docs/img/dashboard.png)

<details><summary>Light mode</summary>

![Dashboard (light)](docs/img/dashboard_light.png)

</details>

---

## Results (seed 42)

- 30,570 rows read → 29,144 silver + 1,426 quarantined (`rows_read = silver + quarantine` every day), no halted days.
- Reject reasons: `DUPLICATE_EVENT` 860, `MISSING_REQUIRED_FIELD` 153, `INVALID_AMOUNT` 148, `INVALID_TIMESTAMP` 136, `INVALID_EVENT_TYPE` 129.
- 169 account-days over 50,000 THB, 5 structuring cases, 5 customers dormant for 14+ days.

| Planted incident | Precision | Recall |
| :--- | ---: | ---: |
| app_outage (hours) | 100% | 100% |
| release_regression (Android 2.4.0) | 100% | 100% |
| structuring (account + day) | 100% | 100% |

Other seeds: seed 7 also scores 100%. On seed 123 the outage detector finds 1 of 2 hours (see limitations).

---

## Usage

Python 3.12+ (CI uses 3.15). The database is the `sqlite3` module that ships with Python.

```powershell
python -m pip install -r requirements.txt

python -m generator.generate_data --seed 42 --days 30   # writes data/raw + data/truth (not in git)
python -m pipeline.run_all                              # load 30 days + build Gold marts -> warehouse.db
python -m pipeline.evaluate_truth                       # Precision / Recall against truth.json
```

Re-running `run_all` any number of times gives the same row counts. Output: `warehouse.db` (change it with `--db`).

### Dashboard (Streamlit)

```powershell
python -m pip install -r requirements-app.txt
python -m streamlit run app.py
```

Open http://localhost:8501. Without a `warehouse.db`, the app runs the generator (seed 42) → `run_all` → Gold marts once (~10–30 seconds). Set the database path with `WAREHOUSE_DB`.

Deployed at https://banking-behavior-platform-gujxv8kxynezhy6jnmvpjj.streamlit.app/ (Streamlit Community Cloud, branch `main`).

**Deploy on Streamlit Community Cloud:** at share.streamlit.io choose Create app → repo `daniel01-bit/Banking-Behavior-Platform`, branch `main`, file `app.py` (Advanced settings: Python 3.12) → Deploy.

### Example queries

```sql
-- The first transfer that pushed an account over 50,000 THB that day
SELECT event_date, account_id, crossing_event_id,
       crossing_amount_satang / 100.0     AS crossing_thb,
       running_satang_at_crossing / 100.0 AS running_thb
FROM mart_over_limit
ORDER BY event_date, account_id
LIMIT 10;

-- Result of each day (latest run)
SELECT run_date, rows_read, rows_silver, rows_quarantined, dq_gate_status
FROM mart_dq_daily
ORDER BY run_date;
```

---

## Tests, CI and lint

```powershell
python -m pytest -q          # 68 tests, offline
python -m ruff check .       # lint per ruff.toml
```

GitHub Actions (`.github/workflows/ci.yml`) runs `pytest`, `ruff` and a real 30-day pipeline run that writes the Precision/Recall table to the Step Summary, on every push to `main` and every pull request. Tests cover: each DQ rule, rerunning a day adds no rows, dedup, late arrivals, the 15% DQ gate, `rows_read = silver + quarantine`, `run_all` loads every day in order, mart numbers match direct queries on silver, no raw PII anywhere in the DB (full dump search), and the detectors.

---

## Decisions I made

1. **Money is an INTEGER in satang, not REAL.** My previous ETL project stored prices as REAL, and floats drift when summed (`0.1 + 0.2 != 0.3`). Account balances must match to the satang, so `amount_satang` is an integer and is divided by 100 only for display.
2. **Reruns never duplicate data.** Silver has `event_id` as its primary key and is upserted. Raw and quarantine have no unique key, so a file's rows are deleted and re-inserted. One day is one transaction, and `ingested_at` is "midnight after the file's day" instead of `now()`, so backfills always give the same result.
3. **Bad rows are kept in a table with a reason**, not dropped (the previous project wrote them to a CSV that got overwritten). A day over 15% bad rows is HALTED; other days still load.
4. **Dedup after filtering bad rows.** Deduplicating first would let an earlier broken copy knock out the valid row that follows it.
5. **Structuring is separate from the limit.** Someone dodging the threshold sends many transfers under 50,000, so the rule uses a true 60-minute sliding window, not clock hours, and does not copy the generator's amount range (that would be reading the answer key).
6. **PDPA masking happens at load time, not display time.** Real personal data never enters the warehouse.
7. **SQLite before DuckDB.** 30,000 rows don't need a columnar engine, and SQLite has every window function this needs.

Full reasoning, rejected alternatives and bugs found along the way: [`docs/decision_log.md`](docs/decision_log.md) (Thai). Table and rule spec: [`SPEC.md`](SPEC.md).

---

## Known limitations

- **Synthetic data.** Detectors are built to catch what the generator plants and have not been tried on real data.
- **Seed 123 outage recall is 50%.** The second outage hour has so few transfers that failures stay under the 3-failure minimum. A fix would also look at missing sessions, not only the failure rate.
- **Going over the limit alone is not wrongdoing.** Most of the 169 account-days are normal heavy users; the mart is for human review.
- Gold marts are rebuilt in full every run. Fast at 30,000 rows (under a second), but larger data would need incremental builds.
- `pipeline_runs` gets a row on every run (history is kept on purpose); marts read only the latest run per day.
- On Streamlit Community Cloud the database is not persistent; the app rebuilds it from seed 42 on every restart, so the numbers never change.

---

## Roadmap

1. Move to DuckDB + date-partitioned Parquet and benchmark against SQLite at 100× the data.
2. Incremental Gold marts by `event_date`.
3. Outage detector that also looks at missing sessions (fixes the seed 123 recall).
4. Daily scheduled run on GitHub Actions, like `financial-etl-pipeline`.

---

## Human vs. AI roles

Built by the repo owner, with AI (Claude) teaching, guiding and reviewing.

- **Written by me (code reviewed by AI):** the 5 DQ rules in `validate_event_row()`, `load_day()` (transaction, upsert, quarantine, run log, DQ gate), `run_all()`, and the decisions above.
- **Written with AI help:** the SQLite DDL conversion and `SPEC.md`, the synthetic data generator, spec tests, CI, Gold marts (`sql/marts.sql`), PDPA masking, detectors + evaluator, the Streamlit dashboard. Everything passes the same tests and CI.
