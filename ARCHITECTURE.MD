# System Architecture: Space Debris & Satellite Lifecycle Warehouse

## 1. Overview
The **Space Debris & Satellite Lifecycle Warehouse** is an end-to-end, zero-cost local Batch ELT analytics platform that tracks every cataloged man-made object launched into Earth orbit since 1957 (~71,600+ objects from CelesTrak SATCAT). It ingests daily orbital catalogs, captures historical state changes (launches, maneuvers, operational status transitions, and atmospheric decays) via Slowly Changing Dimensions (SCD Type 2), enforces automated data quality contracts, and serves interactive orbital telemetry through a provisioned-as-code Grafana dashboard connected directly to DuckDB.

---

## 2. High-Level Architecture

```mermaid
flowchart LR
    subgraph Sources["External Data Sources"]
        A[CelesTrak SATCAT<br/>Daily CSV ~71.6k Objects]
        B[UCS Satellite DB<br/>Static Enrichment ~7.5k Satellites]
    end

    subgraph Ingestion["Ingestion Layer"]
        C[Python + dlt<br/>Idempotent Replace]
    end

    subgraph Warehouse["Analytical Storage (DuckDB 2.0.1)"]
        D[(raw_space<br/>raw_satcat, raw_ucs)]
        E[(snapshots<br/>snp_satcat_history)]
        F[(marts Star Schema<br/>dim_* & fct_*)]
    end

    subgraph Transform["Transformation & Quality (dbt-duckdb)"]
        G[seeds, staging & intermediate<br/>Orbit Regime Classification]
        H[Data Contracts<br/>21 Schema & Singular Tests]
    end

    subgraph Serving["BI & Visualization"]
        I[Grafana Ubuntu<br/>motherduck-duckdb-datasource v0.5.0]
    end

    subgraph Orchestration["Orchestration"]
        J[Apache Airflow 2.10<br/>LocalExecutor · Daily 06:30 UTC]
    end

    A --> C
    B --> C
    C --> D
    D --> E
    D --> G
    E --> F
    G --> F
    F --> H
    F -->|Read-Only Mount :ro| I
    J -.->|Triggers & Monitors| C
    J -.->|Triggers & Monitors| E
    J -.->|Triggers & Monitors| G
    J -.->|Triggers & Monitors| H
```

---

## 3. Layer-by-Layer Breakdown

### 3.1 Ingestion (`Python 3.12` + `dlt[duckdb]`)
* **CelesTrak SATCAT (`ingestion/load_celestrak.py`):** Pulled daily as a full snapshot (`write_disposition="replace"`) into `raw_space.raw_satcat` with an `ingested_at` UTC timestamp. Columns are preserved as normalized nullable strings to defer explicit casting to the dbt staging layer.
* **UCS Satellite Database (`ingestion/load_ucs.py`):** Loaded into `raw_space.raw_ucs` (`write_disposition="replace"`) with automatic delimiter detection (`\t` vs `,`), UTF-8/CP1252 fallback decoding, and trailing unnamed column cleanup to enrich raw NORAD records with commercial operators, mission purposes, and launch mass.
* **Design Rationale:** Keeping `raw_space` as the latest full snapshot and delegating historical tracking to `dbt snapshots` avoids persisting 71,000+ redundant unchanged rows daily while retaining exact state-transition history.

### 3.2 Storage & Compute (`DuckDB 2.0.1`)
* Embedded, zero-cost OLAP engine stored locally in `data/orbital.duckdb` (gitignored).
* Organized into six clean schemas via a custom `generate_schema_name` macro:
  * `raw_space`: Raw ingested tables (`raw_satcat`, `raw_ucs`).
  * `seeds`: Static reference data (`launch_sites`, covering all 38 CelesTrak launch site codes).
  * `snapshots`: SCD Type 2 history (`snp_satcat_history`).
  * `staging`: Cleaned, explicitly cast views (`stg_satcat`, deduplicated `stg_ucs`).
  * `intermediate`: Derived orbital regime logic (`int_orbit_regimes`).
  * `marts`: Materialized star schema tables (`dim_objects`, `dim_object_history`, `dim_launch_sites`, `fct_orbital_events`).
* Engine parity: Local `.venv`, Airflow `/opt/orbital-venv`, and Grafana `motherduck-duckdb-datasource v0.5.0` (`libduckdb v0.20001.0`) all run DuckDB `2.0.1`.

### 3.3 Transformation & Data Modeling (`dbt-duckdb`)
* **Staging (`stg_satcat`, `stg_ucs`):** Explicit `CAST`/`TRY_CAST`, whitespace normalization, standardized `snake_case`, comma stripping for numeric mass fields, and `QUALIFY ROW_NUMBER()` deduplication on `norad_cat_id` in `stg_ucs`.
* **Snapshots (`snp_satcat_history`):** SCD Type 2 check snapshot keyed on `norad_cat_id` reading directly from `raw_space.raw_satcat` (enabling `dbt snapshot` to run before `dbt run`). Monitors `ops_status_code`, `decay_date`, `apogee`, `perigee`, and `inclination`, with `invalidate_hard_deletes=True`.
* **Intermediate (`int_orbit_regimes`):** Classifies every object into `Decayed`, `GEO`, `LEO`, `MEO`, or `HEO / Deep Space` and computes `mean_altitude_km`.
* **Marts (Star Schema):**
  * `dim_objects`: Current attributes of every cataloged object (~71,666 rows), enriched with UCS commercial metadata (~7,551 matched satellites) and launch site details.
  * `dim_object_history`: Analytical dimension over `snp_satcat_history` exposing `valid_from`, `valid_to`, `is_current`, and `LAG()` transitions (`previous_ops_status_code`, `previous_decay_date`).
  * `dim_launch_sites`: Seed-backed dimension mapping all 38 SATCAT site codes (e.g., `AFETR`, `AFWTR`, `TYMSC`, `FRGUI`) to site names, countries, and latitude/longitude coordinates.
  * `fct_orbital_events`: Event-grain fact table (~107,600 rows) modeling `LAUNCH` (`+1`) and `DECAY` (`-1`) milestones for fast historical cumulative congestion queries.
* **Data Contracts:** 21 automated `dbt test` checks (zero errors, zero warnings) enforcing uniqueness/non-null keys, accepted values on `object_type` (`PAY`, `R/B`, `DEB`, `UNK`), `orbit_regime`, and `event_type`, plus singular SQL tests verifying `decay_date >= launch_date`, `apogee >= perigee`, and zero duplicate active rows per `norad_cat_id`.

### 3.4 Orchestration (`Apache Airflow 2.10` + `Postgres 16`)
* Runs via `docker-compose.yml` using `LocalExecutor` backed by `postgres:16-alpine`, with the Airflow Web UI exposed on `${AIRFLOW_WEB_PORT:-8081}`.
* Uses an isolated virtualenv (`/opt/orbital-venv`) inside `orchestration/Dockerfile` so `dlt`/`dbt-duckdb`/`duckdb==2.0.1` never conflict with Airflow's Python dependencies.
* Daily DAG `orbital_elt_dag` runs at `06:30 UTC` (`max_active_runs=1`), aligned after CelesTrak's `06:00 UTC` update, enforcing strict sequential execution: `extract_load_satcat >> dbt_snapshot >> dbt_run >> dbt_test`.

### 3.5 Visualization (`Grafana`)
* Runs on `grafana/grafana:latest-ubuntu` (`glibc` required by `duckdb-go`) with `motherduck-duckdb-datasource v0.5.0` installed automatically and `GF_PLUGINS_ALLOW_LOADING_UNSIGNED_PLUGINS=motherduck-duckdb-datasource`.
* Connects to `/data/orbital.duckdb` mounted read-only (`./data:/data:ro`) with `readOnly: true` and `homeDirectory: /var/lib/grafana` provisioned via YAML.
* Provisioned-as-code dashboard (`orbital_warehouse.json`) is set as the default home dashboard at `http://localhost:3000` with `owner_code` and `orbit_regime` multi-select filters and five analytical panels.

---

## 4. Key Architectural Trade-offs
* **DuckDB Concurrency & Read-Only Serving:** DuckDB allows either multiple concurrent readers or a single exclusive writer on the same file. Mounting `./data:/data:ro` with `readOnly: true` guarantees Grafana can never mutate the database or take a write lock, while Airflow enforces `max_active_runs=1`. During local batch writes (`make ingest` / `make transform`), either stop `grafana` first or atomically replace the database file (which `motherduck-duckdb-datasource`'s file watcher hot-reloads automatically).
* **Ubuntu Grafana Image:** The DuckDB Grafana datasource embeds native `glibc`-linked `duckdb-go` binaries, making `grafana/grafana:latest-ubuntu` mandatory over Alpine.
* **Isolated Airflow Execution Venv:** Installing ELT dependencies into `/opt/orbital-venv` inside the Airflow image eliminates pip dependency conflicts between Airflow and dbt/dlt while guaranteeing exact DuckDB version parity with host development.
* **Decoupled Static Enrichment:** The UCS Satellite Database updates infrequently compared to daily SATCAT refreshes. Separating `load_ucs.py` from the daily Airflow DAG avoids redundant downloads while preserving full commercial enrichment in `marts.dim_objects`.
