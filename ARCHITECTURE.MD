# System Architecture: Space Debris & Satellite Lifecycle Warehouse

## 1. Overview
The **Space Debris & Satellite Lifecycle Warehouse** is an end-to-end Batch ELT analytics platform that tracks every cataloged man-made object launched into Earth orbit since 1957. It ingests daily orbital catalogs, captures historical state changes (launches, maneuvers, and atmospheric decays) via Slowly Changing Dimensions (SCD Type 2), enforces automated data quality contracts, and serves interactive orbital telemetry through a provisioned-as-code Grafana dashboard.

---

## 2. High-Level Architecture

```mermaid
flowchart LR
    subgraph Sources["External Data Sources"]
        A[CelesTrak SATCAT<br/>Daily CSV]
        B[UCS Satellite DB<br/>Static Enrichment]
    end

    subgraph Ingestion["Ingestion Layer"]
        C[Python + dlt<br/>Idempotent Replace]
    end

    subgraph Warehouse["Analytical Storage (DuckDB)"]
        D[(Raw Schema<br/>raw_satcat, raw_ucs)]
        E[(Snapshots<br/>snp_satcat_history)]
        F[(Marts Star Schema<br/>dim_* & fct_*)]
    end

    subgraph Transform["Transformation & Quality (dbt)"]
        G[Staging & Intermediate<br/>Orbit Classification]
        H[Data Contracts<br/>Schema & Singular Tests]
    end

    subgraph Serving["BI & Visualization"]
        I[Grafana Ubuntu<br/>Provisioned Dashboards]
    end

    subgraph Orchestration["Orchestration"]
        J[Apache Airflow<br/>Daily DAG 06:30 UTC]
    end

    A --> C
    B --> C
    C --> D
    D --> E
    D --> G
    E --> F
    G --> F
    F --> H
    F -->|Read-Only Mount| I
    J -.->|Triggers & Monitors| C
    J -.->|Triggers & Monitors| G
    J -.->|Triggers & Monitors| H
```

---

## 3. Layer-by-Layer Breakdown

### 3.1 Ingestion (`Python` + `dlt`)
* **CelesTrak SATCAT:** Pulled daily as a full snapshot (`write_disposition="replace"`) into `raw_space.raw_satcat` with an `ingested_at` UTC timestamp.
* **UCS Satellite Database:** Loaded into `raw_space.raw_ucs` to enrich raw NORAD catalog records with commercial operator names, mission purposes, and launch mass.
* **Design Rationale:** The raw layer represents the current state of the sky today. Delegating historical versioning to `dbt snapshots` avoids storing 70,000+ redundant unchanged rows every day while preserving exact state-change history.

### 3.2 Storage & Compute (`DuckDB`)
* Acts as an embedded, zero-cost OLAP warehouse supporting analytical SQL, Parquet interoperability, and fast local execution.
* Organized into four logical schemas: `raw_space`, `snapshots`, `staging`, and `marts`.
* Designed for cloud portability: updating the `dlt` destination and `dbt` profile migrates the identical SQL models to MotherDuck, Snowflake, or BigQuery without rewriting business logic.

### 3.3 Transformation & Data Modeling (`dbt`)
* **Staging (`stg_*`):** Explicit type casting, null normalization, and column standardization.
* **Snapshots (`snp_satcat_history`):** SCD Type 2 table keyed on `norad_cat_id`. Monitors `ops_status_code`, `decay_date`, `apogee`, `perigee`, and `inclination` to automatically close old records (`dbt_valid_to`) and open new versions when an object maneuvers or re-enters.
* **Intermediate (`int_orbit_regimes`):** Classifies every object into `LEO`, `MEO`, `GEO`, `HEO / Deep Space`, or `Decayed` based on apogee, perigee, and decay status.
* **Marts (Star Schema):**
  * `dim_objects`: Current attributes of every cataloged object, enriched with UCS metadata.
  * `dim_object_history`: Analytical view over the SCD Type 2 snapshot exposing `valid_from`, `valid_to`, and `is_current` flags.
  * `dim_launch_sites`: Seed-backed dimension mapping SATCAT site codes (e.g., `AFETR`, `TYMSC`, `FRGUI`) to full names and latitude/longitude coordinates.
  * `fct_orbital_events`: Event-grain fact table (launch and decay milestones) supporting fast historical time-series aggregations.
* **Data Contracts:** Enforced via `dbt test` (uniqueness and non-null checks on `norad_cat_id`, accepted values on `object_type`, and singular SQL tests asserting `decay_date >= launch_date` and `apogee >= perigee`).

### 3.4 Orchestration (`Apache Airflow`)
* Runs a daily DAG (`orbital_elt_dag`) at `06:30 UTC` via `docker-compose`, aligned after CelesTrak's daily `06:00 UTC` catalog refresh.
* Enforces strict task dependency order: `extract_load_satcat` → `dbt_snapshot` → `dbt_run` → `dbt_test`.
* Fully idempotent: re-running the DAG on the same day produces zero duplicate active records in the SCD Type 2 snapshot.

### 3.5 Visualization (`Grafana`)
* Runs on `grafana/grafana:latest-ubuntu` with the `motherduck-duckdb-datasource` plugin enabled.
* Connects directly to `/data/orbital.duckdb` mounted in **read-only mode** (`:ro`).
* Managed entirely via **provisioning-as-code** (YAML datasource/provider configs + version-controlled JSON dashboard), ensuring reproducible deployments with `docker compose up`.

---

## 4. Key Architectural Trade-offs
* **DuckDB Read-Only Mounting:** DuckDB enforces single-writer concurrency. Mounting the database file as read-only in the Grafana container ensures dashboard queries never block scheduled Airflow/dbt writes.
* **Ubuntu Grafana Image:** The DuckDB Grafana datasource relies on `duckdb-go` (`glibc`), making `grafana/grafana:latest-ubuntu` mandatory instead of the default Alpine image.
* **Decoupled Enrichment:** UCS data updates far less frequently than CelesTrak. Separating `load_ucs.py` from the daily SATCAT pull avoids redundant daily downloads while preserving the enrichment join in `dim_objects`.