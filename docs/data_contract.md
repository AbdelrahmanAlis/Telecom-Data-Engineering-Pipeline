# Network KPI Pipeline — Data Contract

**Version:** 1.2  
**Owner:** Data Engineering  
**Applies to:** `landing` CSV exports → `bronze` / `ops` → `silver` → `gold` → `eval`

---

## 1. Source Contracts (Landing CSVs)

### 1.1 Hourly Counters (`landing/counters/dt=YYYY-MM-DD/counters_YYYYMMDD_HH.csv`)
- **Required columns (exact names):**
  `cell_key`, `ts_hour`, `erab_setup_attempts`, `erab_setup_success`, `erab_releases_total`, `erab_abnormal_releases`, `dl_volume_mb`, `ul_volume_mb`, `prb_dl_used`, `prb_dl_available`, `active_users_avg`
- **Optional approved columns:** Configured via `OPTIONAL_COUNTER_COLUMNS` (default: empty).
- **Grain:** One row per `(cell_key, ts_hour)` (duplicates within/across files are permitted in Bronze and resolved in Silver).

### 1.2 Daily Inventory (`landing/inventory/cell_inventory_YYYY-MM-DD.csv`)
- **Required columns:** `cell_key`, `region`, `vendor`, `software_version`, `bandwidth_mhz`
- **Grain:** One row per `(cell_key, snapshot_date)`.

### 1.3 OpenCelliD Reference (`602.csv`)
- **Required columns:** `radio`, `mcc`, `net`, `area`, `cell`, `unit`, `lon`, `lat`, `range`, `samples`, `changeable`, `created`, `updated`, `averageSignal`

---

## 2. Data Quality Rules

| Rule ID | Layer | Rule | Action on Violation |
|---|---|---|---|
| **DQ-01** | Ingestion | **No NULLs in required columns:** `cell_key`, `ts_hour` (valid timestamp), and all 9 numeric counter columns must be non-null and parseable. | Reject row to `ops.rejected_rows` with reason (`null_cell_key`, `null_or_invalid_ts_hour`, `null_counter:<column>`). Original row preserved in `raw_row` JSONB. |
| **DQ-02** | Ingestion | **Non-negative counters:** All 9 numeric counter columns must be `>= 0`. | Reject row to `ops.rejected_rows` (`negative_value:<column>`). |
| **DQ-03** | Ingestion | **Setup consistency:** `erab_setup_success <= erab_setup_attempts`. | Reject row to `ops.rejected_rows` (`success_exceeds_attempts`). |
| **DQ-04** | Ingestion | **Release consistency:** `erab_abnormal_releases <= erab_releases_total`. | Reject row to `ops.rejected_rows` (`abnormal_exceeds_total`). |
| **DQ-05** | Ingestion | **PRB consistency:** `prb_dl_used <= prb_dl_available`. | Reject row to `ops.rejected_rows` (`prb_used_exceeds_available`). |
| **DQ-06 (File-level)** | Ingestion | **Non-empty file & schema check:** File must have `>= 1` data row, all required columns present, and no unapproved extra columns (outside `expected + OPTIONAL_COUNTER_COLUMNS`). | Reject entire file (`status = 'failed'` in `ops.file_audit`, 0 rows loaded to Bronze). CLI prints grouped failure summary and exits with code `1`. |
| **DQ-07 (D6 Evolution)** | Ingestion | **Controlled schema evolution:** Approved optional columns (added to `OPTIONAL_COUNTER_COLUMNS` after review) are accepted and stored in `bronze.counters_raw.extra_cols` (`JSONB`). | File loads (`status = 'success'`). Previously `failed` files retry automatically on the next run with no manual file moves. |
| **DQ-08** | Silver | **Deduplication:** `stg_counters` keeps the latest `ingested_at` per `(cell_key, ts_hour)`. | Enforced by `dbt_utils.unique_combination_of_columns`. |
| **DQ-09** | Gold | **SCD2 & KPI bounds:** `dim_cell` has 1 `is_current` per `cell_key` and contiguous `[valid_from, valid_to)`; rate KPIs are in `[0, 1]`. | Enforced by dbt schema and singular tests. |
| **DQ-10** | Gold Marts | **Period invariants:** `mart_degraded_periods` and `mart_silent_periods` satisfy `period_end >= period_start`, `n_hours = hours(period_start..period_end inclusive)`, and non-overlapping periods per `cell_key`. | Enforced by singular tests (`assert_degraded_periods_invariants`, `assert_silent_periods_invariants`). |
| **DQ-11** | Evaluation | **Ground-truth isolation & `end_ts` semantics:** `ground_truth` is referenced ONLY in `models/eval/`. `incident_windows.window_end_exclusive` equals `end_ts` for all incident types EXCEPT `silent_cell`, where `end_ts` is inclusive (last silent hour) so `window_end_exclusive = end_ts + 1 hour`. | Enforced by `tests/test_dbt_guardrails.py` and `eval.incident_windows`. |

---

## 3. Gold Marts & Evaluation Outputs (v1.2)

- **Gold Marts (`gold` / `gold_faulty`):**
  - `mart_cell_day_kpis` (`table`, grain `(cell_key, day_date)`)
  - `mart_worst_cells_7d` (`view`, Q1: worst cells per region over last 7 days + 7d delta)
  - `mart_degraded_periods` (`table`, Q2: gaps-and-islands consecutive degraded hours `>= min_consecutive_hours`)
  - `mart_silent_periods` (`table`, Q3: consecutive missing hours `>= min_silent_hours`, `scope` in `{'cell', 'network_wide'}`)
  - `mart_capacity_risk` (`table`, Q4: first full week crossing `capacity_util_threshold` or 3-week sustained growth)
  - `mart_config_change_impact` (`table`, Q5: before/after `change_window_days` comparison + two-proportion z-test)
- **Evaluation (`eval` / `eval_faulty`):** `incident_windows`, `eval_incident_detection`, `eval_false_alarms`, `eval_summary`.

---

## 4. Changelog

| Version | Date | Summary of Changes |
|---|---|---|
| **1.0** | 2026-11-29 | Initial data contract covering Bronze/Silver/Gold schemas and ingestion validation rules (Phases 2–4). |
| **1.1** | 2026-12-01 | **Phase 2c Hardening:** Updated **DQ-01** to reject `NULL`/blank values in any required counter column (`null_counter:<column>`) to `ops.rejected_rows` with full `raw_row` preserved. Added **DQ-06 / DQ-07** for D6 strict rejection of unapproved columns, end-of-run failure summary with non-zero exit code, and controlled acceptance via `OPTIONAL_COUNTER_COLUMNS` + `extra_cols JSONB`. |
| **1.2** | 2026-12-02 | **Phase 5 Marts & Evaluation:** Added **DQ-10** (mart period invariants), **DQ-11** (`ground_truth` isolation & `silent_cell` inclusive `end_ts` → `+ 1 hour` exclusive normalization), and documented the 6 Gold marts and 4 Evaluation models. |
