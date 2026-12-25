# Network KPI Pipeline (LTE Telecom)

Production-style data engineering pipeline that monitors **426 LTE cells** (`213` Alexandria + `213` Cairo) over a **90-day** period (`2026-08-01` to `2026-10-29`), validates and ingests hourly performance counters and daily cell inventory snapshots into PostgreSQL, computes telecom KPIs and incident detectors in dbt, and evaluates detection accuracy against planted ground truth.

### Business Questions Answered
1. **Q1 — Worst Cells:** Which cells have the worst E-RAB drop rate over the last 7 days per region, and how did they change vs. the previous 7 days? (`mart_worst_cells_7d`)
2. **Q2 — Consecutive Degradation:** Which cells stay above the calibrated drop-rate threshold for consecutive hours? (`mart_degraded_periods`)
3. **Q3 — Silent Cells:** Which cells have consecutive missing hours, and is the gap cell-level or network-wide? (`mart_silent_periods`)
4. **Q4 — Capacity Risk:** Which cells cross the weekly busy-hour PRB utilization threshold or show sustained multi-week growth? (`mart_capacity_risk`)
5. **Q5 — Config Change Impact:** After a software version change in `dim_cell`, did the drop rate degrade or improve with statistical significance? (`mart_config_change_impact`)

---

## 1. Architecture & Data Flow

```mermaid
flowchart LR
  subgraph SRC["Sources"]
    OC["OpenCelliD CSV (602.csv)"]
    GEN["Python Generator (v1 clean / v2 --faults)"]
  end

  subgraph LAND["Landing (CSV)"]
    INV["Daily Inventory"]
    CNT["Hourly Counters"]
  end

  ING["Python Ingestion (validate, reject, audit, idempotent)"]

  subgraph PG["PostgreSQL 16 Warehouse"]
    BR[("bronze (raw, append-only)")]
    OPS[("ops (file_audit, rejected_rows)")]
    SI[("silver (dbt: clean, deduped, typed)")]
    GO[("gold (dbt: SCD2 dim, incremental fact, marts)")]
    EV[("eval (dbt: ground-truth evaluation)")]
  end

  AF["Airflow 3.3.1 (daily DAG)"]

  OC --> ING
  GEN --> INV & CNT --> ING
  ING --> BR & OPS
  BR --> SI --> GO --> EV
  AF -.-> ING & SI
```

### Warehouse Layers
| Layer | Purpose | Tool |
|---|---|---|
| **Landing** | Unmodified vendor CSVs (`data/landing/`, or `data_faulty/landing/`) | File system |
| **Ingestion** | File- & row-level validation, SHA-256 checksums, 1 transaction per file | Python (`pandas`, `SQLAlchemy`) |
| **Bronze & Ops** | Raw append-only tables (`bronze.*`) + audit & rejected payloads (`ops.*`) | PostgreSQL 16 |
| **Silver** | Incremental dedup (`stg_counters`), date parsing (`stg_cell_inventory`), LTE filtering (`stg_cells`) | dbt Core |
| **Gold** | SCD2 `dim_cell`, `expected_cell_hours`, incremental `fact_cell_hour`, `missing_cell_hours`, 6 marts | dbt Core |
| **Eval** | Isolated evaluation against `ground_truth.csv` (`eval.*`, never read by marts) | dbt Core |

---

## 2. Tech Stack

- **Warehouse:** PostgreSQL 16 (`warehouse` service)
- **Ingestion & Generator:** Python 3.12 (`pandas==3.1.1`, `numpy==2.5.5`, `SQLAlchemy==2.1.9`, `psycopg2-binary==2.9.13`)
- **Transformations & Testing:** dbt Core (`dbt-core==1.13.0b1`, `dbt-postgres==1.11.0`, `dbt_utils`)
- **Orchestration:** Apache Airflow `3.3.1` (`LocalExecutor` + isolated dbt virtualenv)
- **Testing & Containers:** `pytest==9.2.0`, Docker Compose

---

## 3. Quick Start & Manual Commands

All configuration is passed via environment variables (see `.env.example`; never commit `.env`).

### 3.1 Start Services
```powershell
docker compose up -d
```

### 3.2 Generate Data (Clean or Faulty)
```powershell
# Clean 90-day dataset (v1)
docker compose run --rm tools python src/generate_data.py --cells data/monitored_cells.csv --out data --days 90 --seed 42

# Faulty 90-day dataset (v2: D1-D6 faults + faults_truth.csv)
docker compose run --rm tools python src/generate_data.py --cells data/monitored_cells.csv --out data_faulty --days 90 --seed 42 --faults
```

### 3.3 Manual Reference Load (OpenCelliD)
OpenCelliD (`data/602.csv`) is a one-time reference snapshot and stays manual outside the daily DAG:
```powershell
docker compose run --rm tools python -m ingestion.run --kind opencellid
```

### 3.4 Manual Ingestion & dbt Build
```powershell
# Ingest inventory & counters
docker compose run --rm tools python -m ingestion.run --kind inventory
docker compose run --rm tools python -m ingestion.run --kind counters

# Build & test Silver + Gold + Marts (clean scenario)
docker compose run --rm tools dbt deps --project-dir dbt --profiles-dir dbt
docker compose run --rm tools dbt build --project-dir dbt --profiles-dir dbt
```

### 3.5 Manual Evaluation (Against Ground Truth)
Evaluation models live in `dbt/models/eval/` and are excluded from the daily Airflow DAG:
```powershell
docker compose run --rm tools dbt build --project-dir dbt --profiles-dir dbt --select eval+
```

*(For the full command reference including faulty-scenario runs and D6 recovery, see [COMMANDS.md](COMMANDS.md).)*

---

## 4. Orchestration (Airflow `3.3.1`)

The daily DAG ([airflow/dags/network_kpi_daily.py](airflow/dags/network_kpi_daily.py)) runs the **clean scenario** (`schedule="@daily"`, `catchup=False`, `max_active_runs=1`, `retries=1` with 2-minute delay):

```mermaid
flowchart LR
  CF["check_files"] --> INV["ingest_inventory"]
  INV --> CNT["ingest_counters"]
  CNT --> SC{"should_run_dbt"}
  SC -- "True" --> DBT["dbt_build (excl. eval)"]
  SC -- "False" --> SKIP["dbt_build skipped"]
```

### How It Works
1. **`check_files`**: Checks `DATA_DIR` for the 25 expected files of `event_day` (1 inventory + 24 counters), records any missing files into `ops.file_audit` (`status='missing'`, keyed on `(file_name, run_day)`), checks `has_prior_inventory`, and returns XCom flags.
2. **`ingest_inventory` / `ingest_counters`**: Run `python -m ingestion.run --kind ... --day <event_day>` when files are present, or perform a clean green no-op (`echo skipped`) when missing so downstream tasks are not blocked by Airflow skip propagation.
3. **`should_run_dbt`** (`ShortCircuitOperator`): Skips `dbt_build` only when `run_inventory` is `False` AND either no counters exist or `bronze.cell_inventory_raw` has no prior rows.
4. **`dbt_build`**: Runs `/home/airflow/dbt_venv/bin/dbt build --exclude models/eval ground_truth`.

### How to Run
1. Start the stack: `docker compose up -d`
2. Open Airflow UI at `http://localhost:8080`
3. Unpause `network_kpi_daily` and trigger it manually (optionally pass `run_date` `YYYY-MM-DD` to override the logical date).

### Known Limitations / Next Steps
- **Event-day scoping (`--day`):** Passing `--day` means older late-arriving files from previous days are not picked up automatically by later daily runs; a dedicated backfill or lookback scan is needed for late arrivals.
- **Per-day backfill:** `catchup=False` is set for local simplicity; historical backfills currently run via CLI without `--day`.
- **Late vs. missing grace period:** Missing files are audited immediately without a grace window before classifying as silent vs. delayed.
- **Failed-file policy (corrupted content):** If any file fails file-level validation (e.g., extra/missing columns), `ingestion.run` exits with code `1` and fails the task. Corrupted-content policy is planned as the next orchestration update.
- **Alerting & CI:** No Slack/Telegram/email failure alerts or GitHub Actions CI workflow are wired yet.

---

## 5. Data Quality & Fault Handling

Data quality is enforced across four layers (see [docs/data_contract.md](docs/data_contract.md) v1.2):
1. **Ingestion (Python):** Rejects empty files, missing/unapproved columns (`ops.file_audit`), null keys/counters (`DQ-01`), negative values (`DQ-02`), and impossible ratios (`DQ-03`–`DQ-05`) into `ops.rejected_rows` (`raw_row` JSONB preserved). Controlled schema evolution via `OPTIONAL_COUNTER_COLUMNS` + `extra_cols JSONB` (`DQ-07`).
2. **dbt Tests:** `unique`, `not_null`, `relationships`, `accepted_range`, singular period-invariant tests (`assert_degraded_periods_invariants`, `assert_silent_periods_invariants`), SCD2 contiguity (`assert_dim_cell_no_gaps_or_overlaps`), and dbt unit tests for dedup and gaps-and-islands.
3. **Pytest Suite (`tests/`):** Unit tests (`test_validate.py`, `test_check_files.py`), DB integration tests on isolated `bronze_test`/`ops_test` schemas (`test_load.py`), generator parity (`test_generator.py`), DAG structure (`test_dag.py`), and `ground_truth` isolation guardrails (`test_dbt_guardrails.py`).
4. **Reconciliation:** `rows_read = rows_loaded + rows_rejected` in `ops.file_audit`, and `expected_cell_hours = fact_cell_hour + missing_cell_hours` in Gold.

---

## 6. Observed Results (Clean vs. Faulty)

### Pipeline Counts (90 Days, Post-D6 Recovery)
| Metric | Clean (`bronze`/`silver`/`gold`) | Faulty (`bronze_faulty`/`silver_faulty`/`gold_faulty`) |
|---|---|---|
| Counter files succeeded / failed | `2,160` / `0` | `2,161` / `0` |
| Bronze counter rows | `920,154` | `918,164` |
| Rejected rows (`ops.rejected_rows`) | `0` | `4,532` |
| Silver `stg_counters` / Gold `fact_cell_hour` | `920,154` | `913,693` |
| Gold `missing_cell_hours` | `6` | `6,467` |
| `dbt build --full-refresh` | `PASS=102 WARN=0 ERROR=0` | `PASS=102 WARN=0 ERROR=0` |

### Calibrated Thresholds & Incident Detection
- **Drop-rate threshold:** `0.035` (`3.5%`, calibrated from clean `P99.5 = 0.031056` over `879,629` eligible hours; `min_volume = 50`).
- **Capacity threshold:** `0.85` (`85%`, calibrated from clean weekly busy-hour `P99.5 = 0.8229` over `5,112` cell-weeks).
- **Detection (identical in Clean & Faulty — 4/4 incidents detected):**

| Incident | Detector | Detected | First Alert | Delay |
|---|---|---|---|---|
| `I1` (`gradual_degradation`) | `degraded_periods` | `true` | `2026-09-13 15:00:00` | `87.00h` (`3.63d`) |
| `I2` (`silent_cell`) | `silent_periods` | `true` | `2026-09-28 13:00:00` | `3.00h` |
| `I3` (`capacity_growth`) | `capacity_risk` | `true` | `2026-08-31 00:00:00` | `720.00h` (`30.00d`) |
| `I4` (`config_change_degradation`) | `config_change_impact` | `true` | `2026-10-01 00:00:00` | `168.00h` (`7.00d`) |
| `I4` (`config_change_degradation`) | `degraded_periods` | `false` | `—` | `—` |

*(Full per-detector precision/recall tables and limitations are in [docs/results.md](docs/results.md).)*

---

## 7. Project Structure & Documentation

```text
├── airflow/dags/network_kpi_daily.py   # Airflow 3.3.1 daily DAG
├── dbt/                                # Silver, Gold, Marts, Eval, Seeds, Macros, Tests
├── docker/                             # Postgres init, tools & Airflow Dockerfiles
├── docs/
│   ├── architecture_en.md              # System architecture & phase roadmap
│   ├── data_contract.md                # Data contract (v1.2) & DQ rules
│   ├── decisions.md                    # Design decisions & calibration log
│   └── results.md                      # Phase 5 evaluation tables & limitations
├── src/
│   ├── generate_data.py                # Synthetic LTE data & fault generator (v2)
│   └── ingestion/                      # Pure validation, missing-file checks, DB loader, CLI
├── tests/                              # pytest unit, integration, DAG & guardrail suites
├── COMMANDS.md                         # Operational command cheat sheet
├── STATUS.md                           # Current project progress & catch-up guide
└── docker-compose.yml                  # Local multi-container stack
```
