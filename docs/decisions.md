# Architecture & Design Decisions

## Phase 2b — Generator v2 (Data Faults) & Fault Handling

1. **Isolated fault RNG (`seed + 1`) and `--faults` flag (default OFF)**
   - **Decision:** Keep v1 behavior byte-identical when `--faults` is omitted; use a separate `np.random.default_rng(seed + 1)` for all fault injection.
   - **Why:** Guarantees clean data (`data/`) is never altered by fault logic and v1 tests remain reproducible.

2. **D6 (Extra columns from day 60 onward) — Reject file completely**
   - **Decision:** Keep `check_columns()` strict on both missing and extra columns, rejecting files with unexpected columns (`status = 'failed'` in `ops.file_audit`, 0 rows loaded to Bronze).
   - **Why:** Prevents silent schema drift from polluting raw tables; operators see failed files immediately in `ops.file_audit` and can explicitly migrate the schema when a new vendor field is approved.

3. **Fault-to-pipeline action matrix**
   - **D1 (Duplicates):** Intra-file exact duplicates and `_fix.csv` correction files are both **loaded** to Bronze (append-only); Silver `stg_counters` deduplicates on `(cell_key, ts_hour)` keeping the latest `ingested_at`.
   - **D2 (Late files):** Diverted to `landing_late/` and moved via `--release-late`; **skipped** on Run 1 (not present), **loaded** on subsequent run because ingestion checks `ops.file_audit` rather than calendar date.
   - **D3 (Nulls):** Null counter values are **loaded** to Bronze as `NULL`; null `cell_key` or `ts_hour` are **rejected** to `ops.rejected_rows`.
   - **D4 (Impossible values):** Rows with `erab_abnormal_releases > erab_releases_total`, `erab_setup_success > erab_setup_attempts`, or negative values are **rejected** to `ops.rejected_rows` with explicit reasons.
   - **D5 (Missing & truncated files):** Missing files never arrive (detected downstream in Gold `missing_cell_hours`); truncated mid-row files **load** complete rows and **reject** the partial trailing row.
   - **D6 (Extra column):** **Rejected** at file-level (`status = 'failed'` in `ops.file_audit`).

## Phase 2c — Hardening

1. **D3 (DQ-01): Reject `NULL` in any required counter column**
   - **Decision:** Update `validate_counters()` so `NULL`, blank, or non-numeric values in any of the 9 required numeric counter columns are rejected to `ops.rejected_rows` with `null_counter:<column>` (preserving the full row in `raw_row`).
   - **Why:** Prevents incomplete/corrupt counter rows from silently entering Bronze and skewing KPIs, while keeping full auditability in `ops.rejected_rows`.

2. **D6 Controlled Schema Evolution (Option 1: `OPTIONAL_COUNTER_COLUMNS` + `extra_cols JSONB`)**
   - **Decision:** Unapproved extra columns still fail the file (`status = 'failed'`), print a grouped failure summary, and exit with code `1`. Once reviewed, columns can be added to `OPTIONAL_COUNTER_COLUMNS` (or the `OPTIONAL_COUNTER_COLUMNS` env var) and are stored in `bronze.counters_raw.extra_cols` (`JSONB`).
   - **Why:** Protects against unreviewed schema drift while allowing zero-downtime recovery without `ALTER TABLE` migrations or manual file moves (`file_audit` `ON CONFLICT (file_name) DO UPDATE` on success retries previously failed files automatically).

3. **Real Bugs Found & Fixed in Phase 2c**
   - **Bug 1 (`src/ingestion/load.py`):** The success-path `INSERT INTO ops.file_audit` lacked `ON CONFLICT (file_name) DO UPDATE`, causing a `UniqueViolation` crash when retrying a previously `failed` file (e.g., during D6 recovery). Fixed by adding `ON CONFLICT (file_name) DO UPDATE`.
   - **Bug 2 (`dbt/models/gold/expected_cell_hours.sql`):** `data_period` used only `max(ts_hour)` from `stg_counters`. When 30 days of counter files failed D6 at ingestion, `expected_cell_hours` shrank to 60 days and hid the 30-day outage from `missing_cell_hours`. Fixed by using `greatest(max(stg_counters.ts_hour), max(stg_cell_inventory.snapshot_date) + interval '23 hours')`.

4. **Scenario-Aware dbt (`bronze_schema` & `schema_suffix` vars)**
   - **Decision:** Parameterize `sources.yml` (`var('bronze_schema', 'bronze')`) and `generate_schema_name.sql` (`var('schema_suffix', '')`).
   - **Why:** Enables isolated end-to-end validation on `bronze_faulty` → `silver_faulty` / `gold_faulty` while keeping default clean runs (`bronze` → `silver` / `gold`) 100% identical.

## Phase 5 — Marts (Detectors) & Evaluation

1. **Threshold Calibration (`kpi_thresholds.csv`: `0.035`, `min_volume = 50`; `capacity_util_threshold = 0.85`)**
   - **Drop-rate rule:** Take `P99.5` of `erab_drop_rate` over eligible hours (`erab_releases_total >= 50`, `879,629` hours) in the clean scenario without reading `ground_truth.csv`, and round **up** to the next `0.5%`.
   - **Observed drop-rate distribution:** P50=`0.005348`, P90=`0.014085`, P95=`0.017544`, P99=`0.026667`, **P99.5=`0.031056`**, P99.9=`0.040541`, Max=`0.086705`. Chosen value: `0.035` (`3.5%`), yielding `2,339` degraded hours (clean) and `2,322` degraded hours (faulty) after `--full-refresh` of `fact_cell_hour`.
   - **Capacity-util rule:** Take `P99.5` of weekly mean busy-hour PRB utilization over full 7-day weeks (`5,112` cell-weeks) in the clean scenario (`P50=0.7160`, `P90=0.7829`, `P95=0.7924`, `P99=0.8129`, **`P99.5=0.8229`**, `P99.9=0.8910`, `Max=0.9981`), rounded up to `0.85` (`85%`).
   - **Honesty Rule:** No parameter was tuned or modified after inspecting evaluation results.

2. **Shared Gaps-and-Islands Macro (`assign_hour_islands`) & Scope-First Silent Classification**
   - **Decision:** Centralize `(extract(epoch from ts_hour)::bigint / 3600) - row_number()` in `dbt/macros/build_hour_islands.sql` for both `mart_degraded_periods` and `mart_silent_periods`. In `mart_silent_periods`, classify each missing hour (`cell` vs. `network_wide`) **before** building islands per `(cell_key, scope)`.
   - **Why:** Eliminates duplicated island SQL and prevents a cell-level outage from inheriting `network_wide` just because it borders a feed-outage hour.

3. **Evaluation Isolation & `(incident_id, detector)` Grain (`eval` / `eval_faulty`)**
   - **Decision:** Place `ground_truth` seed in `eval` (`eval_faulty`), enforce isolation across `models/`, `macros/`, `analyses/`, and `tests/` via `tests/test_dbt_guardrails.py`, evaluate `eval_incident_detection` at `(incident_id, detector)` grain (never merging detectors), and normalize `silent_cell` `end_ts` to `end_ts + 1 hour`.
   - **Why:** Prevents data leakage, keeps recall transparent per `(incident, detector)` pair (e.g., `I4 × degraded_periods = false` vs. `I4 × config_change_impact = true`), and avoids counting feed-level outages as cell false alarms.

## Phase 3 — Silver Layer (dbt)

1. **`generate_schema_name` macro override**
   - **Decision:** Override dbt's default `generate_schema_name` so models land directly in `silver` and `gold` instead of `public_silver` / `public_gold`.
   - **Why:** Postgres schemas (`bronze`, `ops`, `silver`, `gold`) are pre-created in `docker/postgres/init/01_schemas.sql`. Writing directly to `silver` keeps warehouse naming clean and predictable across environments.

2. **Materialization: `table` in Silver (vs. `incremental`)**
   - **Decision:** Materialize `stg_counters`, `stg_cell_inventory`, and `stg_cells` as `table`.
   - **Why:** At ~920K rows, a full `table` rebuild takes ~2.1 seconds and guarantees zero stale state. `incremental` (with lookback window for late-arriving data) is reserved for Gold `fact_cell_hour` in Phase 4, where it teaches incremental patterns without prematurely complicating Silver.

3. **Deduplication in `stg_counters` (`ROW_NUMBER() ... ORDER BY ingested_at DESC`)**
   - **Decision:** Keep the latest `ingested_at` row per `(cell_key, ts_hour)`.
   - **Why:** Even though generator v1 produces 0 duplicates (920,154 bronze = 920,154 silver), Phase 2b will introduce duplicate and late-arriving files. Silver must enforce the grain contract unconditionally, and this logic is proven via the native dbt unit test `test_stg_counters_dedup_latest_wins`.

4. **`snapshot_date` derived from `source_file` in `stg_cell_inventory`**
   - **Decision:** Extract `snapshot_date` from `source_file` (`cell_inventory_YYYY-MM-DD.csv`) via regex.
   - **Why:** `bronze.cell_inventory_raw` stores raw CSV columns + `source_file` + `ingested_at` with no explicit date column, so the filename is the authoritative source of the snapshot date.

5. **OpenCelliD filtering, column pruning, and region mapping (`stg_cells`)**
   - **Decision:** Filter `radio = 'LTE'`, compute `cell_key = mcc-net-area-cell`, derive `location_confidence` from `samples` (`1` = low, `2-4` = medium, `5+` = high), map `region` via `region_boxes.csv` seed (else `'other'`), and drop constant/placeholder columns (`unit`, `range`, `changeable`, `averageSignal`).
   - **Why:** Bronze preserves all 14 raw columns (`11,327` rows); Silver isolates the `10,078` LTE cells with clean types and externalized region boundaries in a seed.

## Phase 4 — Gold Layer (dbt)

1. **`dim_cell` as a plain SQL SCD Type 2 model (vs. `dbt snapshot`)**
   - **Decision:** Build `gold.dim_cell` using SQL window functions (`LAG()` / `LEAD()` over `snapshot_date`) on `silver.stg_cell_inventory`, rather than a dbt snapshot.
   - **Why:** History is backfilled from 90 days of daily inventory snapshots already in Bronze/Silver; a `dbt snapshot` only tracks state at runtime as dbt executes, whereas SQL window functions reconstruct the full historical timeline deterministically on any rebuild.
   - **Validity convention:** `valid_to` is **exclusive** (equals the next version's `valid_from`), and `NULL` represents the current active row (`is_current = true`). Surrogate key `cell_sk` is `md5(cell_key || valid_from)` via `dbt_utils.generate_surrogate_key`.

2. **Incremental `fact_cell_hour` with `ingested_at` watermark (vs. `ts_hour` lookback)**
   - **Decision:** Materialize `gold.fact_cell_hour` as `incremental` with `incremental_strategy = 'delete+insert'`, `unique_key = ['cell_key', 'ts_hour']`, and filter new runs using `where ingested_at > (select max(ingested_at) from {{ this }})`.
   - **Why:** A fixed lookback window on `ts_hour` (e.g., last 3 days) misses late-arriving files or corrected duplicates whose `ts_hour` is older than the lookback window. Watermarking on `ingested_at` picks up every newly ingested batch regardless of how old its `ts_hour` is, while `delete+insert` on `(cell_key, ts_hour)` cleanly replaces any updated hour.

3. **`degraded_hour` computed in `fact_cell_hour` (vs. in marts)**
   - **Decision:** Compute `degraded_hour` inside `gold.fact_cell_hour` using thresholds from the `kpi_thresholds.csv` seed (`drop_rate_threshold = 0.05`, `min_volume = 50`).
   - **Why:** Externalizing thresholds in a seed avoids hardcoding, and storing the boolean flag in the fact table keeps downstream mart queries fast and consistent. **Trade-off:** Changing a threshold in `kpi_thresholds.csv` requires running `dbt build --select fact_cell_hour --full-refresh` to recompute historical rows.

4. **Expected vs. Missing Cell-Hours (`expected_cell_hours` & `missing_cell_hours`)**
   - **Decision:** Generate the expected `(cell_key, ts_hour)` grid per cell from its first `snapshot_date` in `stg_cell_inventory` to `max(ts_hour)` in `stg_counters` using PostgreSQL `generate_series`, and expose `missing_cell_hours` as a `view` anti-joining `expected_cell_hours` with `fact_cell_hour`.
   - **Why:** Distinguishes true zero-traffic hours (present in fact) from silent cells or missing files (present in `missing_cell_hours`). Keep `missing_cell_hours` as a lightweight view so it always reflects the latest `fact_cell_hour` state without extra storage.
