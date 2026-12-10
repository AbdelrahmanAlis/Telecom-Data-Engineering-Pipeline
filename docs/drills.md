# Missing-File Drills (`network_kpi_daily`)

These drills run against scratch folder `data_drill/` and scratch schemas (`bronze_drill`, `ops_drill`, `silver_drill`, `gold_drill`) so `data/`, `data_faulty/`, and your real warehouse schemas are **never modified**.

---

## 0. One-Time Setup (PowerShell)

1. Point Airflow at the scratch folder and scratch schemas, then restart Airflow:
```powershell
$env:DRILL_DATA_DIR = "/opt/airflow/data_drill"
$env:DRILL_BRONZE_SCHEMA = "bronze_drill"
$env:DRILL_OPS_SCHEMA = "ops_drill"
$env:DRILL_SCHEMA_SUFFIX = "_drill"
docker compose up -d warehouse airflow-apiserver airflow-scheduler airflow-dag-processor
```
2. Reset scratch schemas before each drill:
```powershell
docker compose exec -T warehouse psql -U kpi -d network_kpi -c "DROP SCHEMA IF EXISTS bronze_drill, ops_drill, silver_drill, gold_drill CASCADE;"
```
3. Open Airflow UI at `http://localhost:8080`, open `network_kpi_daily`, click **Trigger** (with Config / Params), and set `run_date`.

*(When finished with drills, clear the env vars and restart Airflow:)*
```powershell
Remove-Item Env:DRILL_DATA_DIR, Env:DRILL_BRONZE_SCHEMA, Env:DRILL_OPS_SCHEMA, Env:DRILL_SCHEMA_SUFFIX -ErrorAction SilentlyContinue
docker compose up -d airflow-apiserver airflow-scheduler airflow-dag-processor
```

---

## Drill Cases

### Case 1 — Normal day (25 files found, all tasks run)
- **Prepare:**
  ```powershell
  docker compose exec -T warehouse psql -U kpi -d network_kpi -c "DROP SCHEMA IF EXISTS bronze_drill, ops_drill, silver_drill, gold_drill CASCADE;"
  docker compose run --rm tools python scripts/prepare_drill.py --day 2026-08-01 --case normal --out data_drill
  ```
- **DAG Param `run_date`:** `2026-08-01`
- **Expected Result:**
  - `check_files`: `success` (`inv_found=1/1`, `cnt_found=24/24`, `run_dbt=True`)
  - `ingest_inventory`: `success` (1 file loaded)
  - `ingest_counters`: `success` (24 files loaded)
  - `should_run_dbt`: `success` (returns `True`)
  - `dbt_build`: `success`
  - `ops_drill.file_audit`: **25** `success` rows, **0** `missing` rows.

---

### Case 2 — Inventory file missing
- **Prepare:**
  ```powershell
  docker compose exec -T warehouse psql -U kpi -d network_kpi -c "DROP SCHEMA IF EXISTS bronze_drill, ops_drill, silver_drill, gold_drill CASCADE;"
  docker compose run --rm tools python scripts/prepare_drill.py --day 2026-08-01 --case missing_inventory --out data_drill
  ```
- **DAG Param `run_date`:** `2026-08-01`
- **Expected Result:**
  - `check_files`: `success` (`inv_found=0/1`, `cnt_found=24/24`, `run_inventory=False`, `run_counters=True`, `run_dbt=True`)
  - `ingest_inventory`: `success` (clean no-op: logs `skipped: 0/1 inventory file present`)
  - `ingest_counters`: `success` (24 files loaded)
  - `should_run_dbt`: `success`
  - `dbt_build`: `success` (or fails relationship test if `stg_cell_inventory` has 0 rows — expected if no prior inventory exists in `bronze_drill`)
  - `ops_drill.file_audit`: **1** `missing` row (`cell_inventory_2026-08-01.csv`), **24** `success` rows (`25` total).

---

### Case 3 — All 24 counters missing
- **Prepare:**
  ```powershell
  docker compose exec -T warehouse psql -U kpi -d network_kpi -c "DROP SCHEMA IF EXISTS bronze_drill, ops_drill, silver_drill, gold_drill CASCADE;"
  docker compose run --rm tools python scripts/prepare_drill.py --day 2026-08-01 --case missing_all_counters --out data_drill
  ```
- **DAG Param `run_date`:** `2026-08-01`
- **Expected Result:**
  - `check_files`: `success` (`inv_found=1/1`, `cnt_found=0/24`, `run_inventory=True`, `run_counters=False`, `run_dbt=True`)
  - `ingest_inventory`: `success` (1 file loaded)
  - `ingest_counters`: `success` (clean no-op: logs `skipped: 0/24 counter files present`)
  - `should_run_dbt`: `success`
  - `dbt_build`: `success`
  - `ops_drill.file_audit`: **24** `missing` rows (counters), **1** `success` row (inventory) (`25` total).

---

### Case 4 — Counters hours 03 and 17 missing
- **Prepare:**
  ```powershell
  docker compose exec -T warehouse psql -U kpi -d network_kpi -c "DROP SCHEMA IF EXISTS bronze_drill, ops_drill, silver_drill, gold_drill CASCADE;"
  docker compose run --rm tools python scripts/prepare_drill.py --day 2026-08-01 --case missing_some_counters --out data_drill
  ```
- **DAG Param `run_date`:** `2026-08-01`
- **Expected Result:**
  - `check_files`: `success` (`inv_found=1/1`, `cnt_found=22/24`, `run_inventory=True`, `run_counters=True`, `run_dbt=True`)
  - `ingest_inventory`: `success` (1 file loaded)
  - `ingest_counters`: `success` (22 files loaded)
  - `should_run_dbt`: `success`
  - `dbt_build`: `success`
  - `ops_drill.file_audit`: **2** `missing` rows (`counters_20260801_03.csv`, `counters_20260801_17.csv`), **23** `success` rows (`25` total).

---

### Case 5 — Both categories missing (dbt skipped, run is GREEN)
- **Prepare:**
  ```powershell
  docker compose exec -T warehouse psql -U kpi -d network_kpi -c "DROP SCHEMA IF EXISTS bronze_drill, ops_drill, silver_drill, gold_drill CASCADE;"
  docker compose run --rm tools python scripts/prepare_drill.py --day 2026-08-01 --case missing_both --out data_drill
  ```
- **DAG Param `run_date`:** `2026-08-01`
- **Expected Result:**
  - `check_files`: `success` (`inv_found=0/1`, `cnt_found=0/24`, `run_dbt=False`)
  - `ingest_inventory`: `success` (no-op)
  - `ingest_counters`: `success` (no-op)
  - `should_run_dbt`: `success` (returns `False`, short-circuits)
  - `dbt_build`: `skipped`
  - DAG Run state: `success` (NOT failed)
  - `ops_drill.file_audit`: **25** `missing` rows, **0** `success` rows.

---

### Case 6 — Rerun the same day for Cases 2 and 5 (no duplicate audit rows)
- **Prepare:** Do NOT reset schemas; trigger `network_kpi_daily` again with the **same** `run_date: 2026-08-01` (on the same logical date).
- **Expected Result:**
  - Same task states as Case 2 or Case 5.
  - `SELECT COUNT(*) FROM ops_drill.file_audit;` remains **25** (no duplicate `(file_name, run_day)` rows).

---

### Case 7 — Faulty scenario D5 missing file (`2026-09-04` in `data_faulty/`)
- **Point Airflow at `data_faulty` (read-only):**
  ```powershell
  $env:DRILL_DATA_DIR = "/opt/airflow/data_faulty"
  $env:DRILL_BRONZE_SCHEMA = "bronze_drill"
  $env:DRILL_OPS_SCHEMA = "ops_drill"
  $env:DRILL_SCHEMA_SUFFIX = "_drill"
  docker compose up -d airflow-apiserver airflow-scheduler airflow-dag-processor
  docker compose exec -T warehouse psql -U kpi -d network_kpi -c "DROP SCHEMA IF EXISTS bronze_drill, ops_drill, silver_drill, gold_drill CASCADE;"
  ```
- **DAG Param `run_date`:** `2026-09-04` (from `data_faulty/faults_truth.csv`: `D5-002,missing_file,counters_20260904_04.csv`)
- **Expected Result:**
  - `check_files`: finds `1/1` inventory and `23/24` counters (`missing = ['landing/counters/dt=2026-09-04/counters_20260904_04.csv']`).
  - `ops_drill.file_audit`: **1** `missing` row (`counters_20260904_04.csv`), **24** `success` rows (`25` total).

---

### Useful Audit Inspection Query
```powershell
docker compose exec -T warehouse psql -U kpi -d network_kpi -c "SELECT status, kind, COUNT(*) FROM ops_drill.file_audit GROUP BY status, kind ORDER BY status, kind;"
```
