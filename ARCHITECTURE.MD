# System Architecture: Space Debris & Satellite Lifecycle Warehouse

## 1. Overview
The **Space Debris & Satellite Lifecycle Warehouse** is an end-to-end, zero-cost local Batch ELT data lakehouse that tracks every cataloged man-made object launched into Earth orbit since 1957 (~71,666 objects from CelesTrak SATCAT). It provisions a versioned S3 raw landing zone and declarative Grafana alert rules via Terraform + LocalStack, lands daily compressed Parquet snapshots via `dlt`, reads S3 directly via DuckDB `httpfs`, captures historical state transitions via dbt SCD Type 2 snapshots, enforces 22 automated data quality contracts, and serves interactive orbital telemetry through Grafana.

---

## 2. High-Level Architecture

```mermaid
flowchart LR
    subgraph Sources["External Data Sources"]
        A[CelesTrak SATCAT<br/>Daily CSV ~71.6k Objects]
        B[UCS Satellite DB<br/>Static Enrichment ~7.5k Satellites]
    end

    subgraph Ingestion["Ingestion Layer (dlt)"]
        C[Python + dlt[parquet,s3]<br/>Daily Partitioned Parquet]
    end

    subgraph RawZone["S3 Raw Landing Zone (LocalStack / AWS S3)"]
        S3[(s3://orbital-warehouse-raw-landing-local<br/>satcat/YYYY-MM-DD/*.parquet<br/>ucs/latest/*.parquet)]
    end

    subgraph Warehouse["Analytical Compute & Storage (DuckDB 2.0.1 + httpfs)"]
        E[(snapshots<br/>snp_satcat_history)]
        F[(marts Star Schema<br/>dim_* & fct_*)]
    end

    subgraph Transform["Transformation & Quality (dbt-duckdb)"]
        G[seeds, staging & intermediate<br/>read_parquet via httpfs]
        H[Data Contracts<br/>22 Schema & Singular Tests]
    end

    subgraph Serving["BI & Alerting (Grafana Ubuntu)"]
        I[Provisioned Dashboard<br/>motherduck-duckdb-datasource v0.5.0]
        K[Terraform Alert Rules<br/>Daily Decays > 10]
    end

    subgraph ControlPlane["Orchestration & IaC"]
        J[Apache Airflow 2.10<br/>LocalExecutor · Daily 06:30 UTC]
        T[Terraform IaC<br/>S3, Versioning, Lifecycle, IAM, Alerts]
    end

    A --> C
    B --> C
    C --> S3
    S3 -->|DuckDB httpfs| E
    S3 -->|DuckDB httpfs| G
    E --> F
    G --> F
    F --> H
    F -->|Read-Only Mount :ro| I
    F -->|Read-Only Mount :ro| K
    J -.->|Triggers & Monitors| C
    J -.->|Triggers & Monitors| E
    J -.->|Triggers & Monitors| G
    J -.->|Triggers & Monitors| H
    T -.->|Provisions| S3
    T -.->|Provisions| K
```

---

## 3. Layer-by-Layer Breakdown

### 3.1 Infrastructure as Code (`Terraform` + `LocalStack`)
* **LocalStack (`docker-compose.yml`):** Emulates AWS S3 and IAM locally on port `4566` (`localstack/localstack:4.14.0`, persistent volume `localstack-data`).
* **S3 Raw Landing Zone (`infra/main.tf`):** Provisions `orbital-warehouse-raw-landing-local` with S3 versioning (`Enabled`) and a 90-day lifecycle expiration rule (`raw_retention_days`) on daily `satcat/` snapshots.
* **Least-Privilege IAM (`infra/main.tf`):** Separates `ingestion-role` (S3 read/write on the landing bucket) from `transformation-role` (strictly read-only `s3:ListBucket` + `s3:GetObject`).
* **Declarative Alerting (`infra/main.tf`):** Provisions a `grafana_rule_group` (`High Daily Atmospheric Decays`) alerting whenever daily cataloged atmospheric decays in `marts.fct_orbital_events` exceed 10 objects.

### 3.2 Ingestion (`Python 3.12` + `dlt[duckdb,parquet,s3]`)
* **CelesTrak SATCAT (`ingestion/load_celestrak.py`):** Downloads `satcat.csv` (or reads a local `--source` cache), validates required columns, appends UTC `ingested_at`, and writes compressed Parquet files to `s3://<bucket>/satcat/YYYY-MM-DD/` via `dlt.destinations.filesystem` targeting `AWS_ENDPOINT_URL` (`http://localhost:4566` on host, `http://localstack:4566` in Airflow). Same-day reruns replace only today's date prefix while preserving prior days' partitions for S3 lifecycle retention.
* **UCS Satellite Database (`ingestion/load_ucs.py`):** Handles delimiter sniffing (`\t` vs `,`), UTF-8/CP1252 fallback decoding, and trailing unnamed column removal before writing compressed Parquet to `s3://<bucket>/ucs/latest/` (`write_disposition="replace"`).

### 3.3 Storage & Compute (`DuckDB 2.0.1` + `httpfs`)
* Decouples raw object storage (S3 Parquet) from analytical compute (`data/orbital.duckdb`).
* `transform/profiles.yml` loads DuckDB's `httpfs` extension configured with path-style S3 access (`s3_url_style: path`, `s3_use_ssl: false`, `s3_endpoint: localhost:4566` / `localstack:4566`).
* Organized into clean schemas via a custom `generate_schema_name` macro: `seeds`, `snapshots`, `staging`, `intermediate`, and `marts`.
* Engine parity: Host `.venv`, Airflow `/opt/orbital-venv`, and Grafana `motherduck-duckdb-datasource v0.5.0` (`libduckdb v0.20001.0`) all run DuckDB `2.0.1`.

### 3.4 Transformation & Data Modeling (`dbt-duckdb`)
* **Staging (`stg_satcat`, `stg_ucs`):** Reads directly from S3 via `read_parquet('s3://.../satcat/**/*.parquet', union_by_name=true)` and `read_parquet('s3://.../ucs/latest/*.parquet', union_by_name=true)`, applying explicit type casts, whitespace normalization, and `QUALIFY ROW_NUMBER()` deduplication so multi-day S3 partitions always resolve to the single latest row per `norad_cat_id`.
* **Snapshots (`snp_satcat_history`):** SCD Type 2 check snapshot keyed on `norad_cat_id` reading directly from S3 SATCAT Parquet partitions. Monitors `ops_status_code`, `decay_date`, `apogee`, `perigee`, and `inclination` with `invalidate_hard_deletes=True`.
* **Intermediate (`int_orbit_regimes`):** Classifies every object into `Decayed`, `GEO`, `LEO`, `MEO`, or `HEO / Deep Space` and computes `mean_altitude_km`.
* **Marts (Star Schema):**
  * `dim_objects`: Current attributes of every cataloged object (~71,666 rows), enriched with UCS commercial metadata (~7,551 matched satellites) and launch site details.
  * `dim_object_history`: Analytical dimension over `snp_satcat_history` exposing `valid_from`, `valid_to`, `is_current`, and `LAG()` transitions (`previous_ops_status_code`, `previous_decay_date`).
  * `dim_launch_sites`: Seed-backed dimension mapping all 38 SATCAT site codes to site names, countries, and latitude/longitude coordinates.
  * `fct_orbital_events`: Event-grain fact table (~107,600 rows) modeling `LAUNCH` (`+1`) and `DECAY` (`-1`) milestones for cumulative historical congestion queries.
* **Data Contracts:** 22 automated `dbt test` checks (0 errors, 0 warnings) enforcing uniqueness/non-null keys across staging & marts, accepted values on `object_type`, `orbit_regime`, and `event_type`, plus singular SQL tests verifying `decay_date >= launch_date`, `apogee >= perigee`, and zero duplicate active rows per `norad_cat_id`.

### 3.5 Orchestration (`Apache Airflow 2.10` + `Postgres 16`)
* Runs via `docker-compose.yml` using `LocalExecutor` backed by `postgres:16-alpine`, with the Web UI exposed on `${AIRFLOW_WEB_PORT:-8081}`.
* Uses an isolated virtualenv (`/opt/orbital-venv`) and pre-installed `/opt/duckdb_extensions/httpfs` inside `orchestration/Dockerfile` so ELT packages never conflict with Airflow's dependencies.
* Passes `AWS_ENDPOINT_URL=http://localstack:4566` and `DUCKDB_S3_ENDPOINT=localstack:4566` to containers; daily DAG `orbital_elt_dag` runs at `06:30 UTC` (`max_active_runs=1`) chaining `extract_load_satcat >> dbt_snapshot >> dbt_run >> dbt_test`.

### 3.6 Visualization & Alerting (`Grafana`)
* Runs on `grafana/grafana:latest-ubuntu` (`glibc` required by `duckdb-go`) with `motherduck-duckdb-datasource v0.5.0` and `GF_PLUGINS_ALLOW_LOADING_UNSIGNED_PLUGINS=motherduck-duckdb-datasource`.
* Connects to `/data/orbital.duckdb` mounted read-only (`./data:/data:ro`) with `readOnly: true` and `homeDirectory: /var/lib/grafana`.
* Provisioned-as-code dashboard (`orbital_warehouse.json`) renders 5 panels filtered by `owner_code` and `orbit_regime`, complemented by Terraform-managed alerting (`High Daily Atmospheric Decays`).

---

## 4. Key Architectural Trade-offs
* **Decoupled S3 Raw Landing Zone:** Landing immutable daily Parquet partitions in S3 (LocalStack locally, AWS S3 in production by toggling `var.environment`) separates raw retention/replay from DuckDB compute with zero SQL logic changes.
* **DuckDB Concurrency & Read-Only Serving:** DuckDB allows either multiple concurrent readers or a single exclusive writer on the same file. Mounting `./data:/data:ro` with `readOnly: true` guarantees Grafana can never mutate the database or take a write lock, while Airflow enforces `max_active_runs=1`. During local batch writes (`make transform`), pause `grafana` first or atomically replace the database file (which `motherduck-duckdb-datasource` hot-reloads).
* **Zero-Auth LocalStack Default:** Pinning `localstack/localstack:4.14.0` preserves zero-cost, token-free local development while allowing opt-in upgrades via `LOCALSTACK_TAG` and `LOCALSTACK_AUTH_TOKEN`.
* **Isolated Airflow Execution Venv:** Installing `dlt[duckdb,parquet,s3]`, `dbt-duckdb`, and `duckdb==2.0.1` into `/opt/orbital-venv` eliminates Airflow dependency conflicts and enforces storage-format parity across host, Airflow, and Grafana.
