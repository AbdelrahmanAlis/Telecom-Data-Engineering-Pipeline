# Network KPI Pipeline — Phase 5 Evaluation Results

## 1. Threshold Calibration (Clean Scenario, No `ground_truth` Used)

Query: [calibrate_drop_rate_threshold.sql](file:///d:/DEPI/projects/telecome/dbt/analyses/calibrate_drop_rate_threshold.sql) over `gold.fact_cell_hour` where `erab_releases_total >= 50` (`879,629` eligible hours):

| Percentile | `erab_drop_rate` |
|---|---|
| P50 | `0.005348` (0.53%) |
| P90 | `0.014085` (1.41%) |
| P95 | `0.017544` (1.75%) |
| P99 | `0.026667` (2.67%) |
| **P99.5** | **`0.031056` (3.11%)** |
| P99.9 | `0.040541` (4.05%) |
| Max | `0.086705` (8.67%) |

- **Rule:** `P99.5` rounded **UP** to the next `0.5%` → **`drop_rate_threshold = 0.035`** (`3.5%`), **`min_volume = 50`**.
- **Resulting degraded hours:** `2,339` (clean) and `2,322` (faulty).

### Weekly Busy-Hour PRB Utilization Calibration

Query: [calibrate_capacity_util_threshold.sql](file:///d:/DEPI/projects/telecome/dbt/analyses/calibrate_capacity_util_threshold.sql) over full 7-day weeks in `gold.mart_cell_day_kpis` (`5,112` cell-weeks):

| Percentile | `weekly_busy_hour_util` |
|---|---|
| P50 | `0.7160` (71.60%) |
| P90 | `0.7829` (78.29%) |
| P95 | `0.7924` (79.24%) |
| P99 | `0.8129` (81.29%) |
| **P99.5** | **`0.8229` (82.29%)** |
| P99.9 | `0.8910` (89.10%) |
| Max | `0.9981` (99.81%) |

- **Rule:** Above `P99.5` (`0.8229`), rounded up to the next `0.05` (`5%`) → **`capacity_util_threshold = 0.85`** (85%).
- **Honesty note:** No parameter in `kpi_thresholds.csv` or `detection_params.csv` was changed after viewing evaluation results.

---

## 2. Incident Detection Results — Per `(incident_id, detector)` Pair (Clean vs. Faulty)

Both scenarios produced identical results across all 5 `(incident_id, detector)` pairs:

| Incident | Detector | Incident Type | Clean Detected | Faulty Detected | First Alert (`alert_ts`) | Delay (Hours) | Delay (Days) |
|---|---|---|---|---|---|---|---|
| **I1** | `degraded_periods` | `gradual_degradation` | `true` | `true` | `2026-09-13 15:00:00` | `87.00` | `3.63` |
| **I2** | `silent_periods` | `silent_cell` | `true` | `true` | `2026-09-28 13:00:00` | `3.00` | `0.13` |
| **I3** | `capacity_risk` | `capacity_growth` | `true` | `true` | `2026-08-31 00:00:00` | `720.00` | `30.00` |
| **I4** | `config_change_impact` | `config_change_degradation` | `true` | `true` | `2026-10-01 00:00:00` | `168.00` | `7.00` |
| **I4** | `degraded_periods` | `config_change_degradation` | `false` | `false` | `—` | `—` | `—` |

---

## 3. Detector Summary (`eval_summary`, Identical in Clean & Faulty)

| Detector | Incidents | Detected | Recall | Total Cell Alerts | False Alarms | Precision | False Alarms / 1,000 Cell-Days | Network-Wide Alerts |
|---|---|---|---|---|---|---|---|---|
| `capacity_risk` | 1 | 1 | `1.0000` | 15 | 14 | `0.0667` | `0.3652` | 0 |
| `config_change_impact` | 1 | 1 | `1.0000` | 1 | 0 | `1.0000` | `0.0000` | 0 |
| `degraded_periods` | 2 | 1 | `0.5000` | 3 | 0 | `1.0000` | `0.0000` | 0 |
| `silent_periods` | 1 | 1 | `1.0000` | 1 | 0 | `1.0000` | `0.0000` | 0 |

---

## 4. Exact Commands Used

```powershell
# 1. Run pytest (including ground_truth guardrail test)
docker compose run --rm tools pytest -v

# 2. Clean scenario: full-refresh rebuild (required after kpi_thresholds.csv calibration) + tests
docker compose run --rm tools dbt build --project-dir dbt --profiles-dir dbt --full-refresh

# 3. Faulty scenario: full-refresh rebuild + tests
docker compose run --rm tools dbt build --project-dir dbt --profiles-dir dbt --vars "{bronze_schema: bronze_faulty, schema_suffix: _faulty}" --full-refresh
```

- `pytest`: **82 passed** in 35.64s.
- Clean `dbt build --full-refresh`: **PASS=102 WARN=0 ERROR=0** in 15.98s.
- Faulty `dbt build --full-refresh`: **PASS=102 WARN=0 ERROR=0** in 14.80s.

---

## 5. Honest Limitations

1. **Small incident sample (4 incidents only):** Recall and precision are measured on 4 planted incidents (`I1`–`I4`). A single miss or hit shifts recall by 25%–100%.
2. **Synthetic data:** Counter distributions, diurnal curves, and incident shapes are simulated assumptions (`src/generate_data.py`), not production RAN telemetry.
3. **Q5 (`mart_config_change_impact`) single change event:** Only 1 cell (`I4`) has a software version transition in `dim_cell`, so the false-alarm rate of `config_change_impact` cannot be measured on benign upgrades.
4. **Parameter-dependent detection delay:** Detection delays (`3h` for `silent_periods`, `7d` for `config_change_impact`, `30d` for `capacity_risk`, `87h` for `degraded_periods`) are a direct function of the configured confirmation windows (`min_silent_hours=3`, `change_window_days=7`, `capacity_growth_weeks=3`, `min_consecutive_hours=4`).
5. **Q4 (`capacity_risk`) false alarms:** Requiring 3 consecutive weekly rises (`capacity_growth_min_rel = 0.10`) without a minimum utilization floor triggered 14 false alarms from random weekly noise on low-utilization cells.
