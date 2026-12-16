# Project Specification: Space Debris & Satellite Lifecycle Warehouse

## 1. Objective & Engineering Rules
Build an end-to-end, zero-cost local Batch ELT data warehouse that tracks the history of every cataloged man-made object launched into Earth orbit (~71,000+ objects in CelesTrak SATCAT), captures state transitions via SCD Type 2 snapshots, enforces automated data contracts, and serves analytics through a provisioned Grafana dashboard.

### Strict Implementation Constraints
* **Stack:** Python 3.11+, `dlt[duckdb]`, `dbt-duckdb`, DuckDB, Apache Airflow (`LocalExecutor`), and Grafana (`grafana/grafana:latest-ubuntu`).
* **Idempotency:** Re-running ingestion or dbt models on the same day must never create duplicate active rows in SCD Type 2 tables.
* **DuckDB Concurrency:** DuckDB allows only one writer at a time. The Grafana container must mount the DuckDB data directory as read-only (`:ro`).
* **Grafana Image & Plugin:** Use `grafana/grafana:latest-ubuntu` (required for `glibc` compatibility with `duckdb-go`) and set `GF_PLUGINS_ALLOW_LOADING_UNSIGNED_PLUGINS=motherduck-duckdb-datasource`.
* **Verification Gate:** Every milestone must pass its acceptance criteria before starting the next milestone.

---

## 2. Target Repository Structure

```text
orbital-warehouse/
├── ingestion/
│   ├── load_celestrak.py
│   └── load_ucs.py
├── transform/
│   ├── models/
│   │   ├── staging/
│   │   │   ├── _sources.yml
│   │   │   ├── stg_satcat.sql
│   │   │   └── stg_ucs.sql
│   │   ├── intermediate/
│   │   │   └── int_orbit_regimes.sql
│   │   └── marts/
│   │       ├── schema.yml
│   │       ├── dim_objects.sql
│   │       ├── dim_object_history.sql
│   │       ├── dim_launch_sites.sql
│   │       └── fct_orbital_events.sql
│   ├── seeds/
│   │   └── launch_sites.csv
│   ├── snapshots/
│   │   └── snp_satcat_history.sql
│   ├── tests/
│   │   ├── assert_decay_after_launch.sql
│   │   └── assert_apogee_gte_perigee.sql
│   ├── dbt_project.yml
│   └── profiles.yml
├── orchestration/
│   └── dags/
│       └── orbital_elt_dag.py
├── dashboard/
│   └── grafana/
│       └── provisioning/
│           ├── datasources/
│           │   └── duckdb.yml
│           └── dashboards/
│               ├── provider.yml
│               └── json/
│                   └── orbital_warehouse.json
├── tests/
│   └── test_ingestion.py
├── data/                       # Gitignored local DuckDB storage
├── docker-compose.yml
├── Makefile
├── pyproject.toml
├── ARCHITECTURE.md
├── README.md
└── SPEC.md
```

---

## 3. Milestones

### Milestone 1: Repository Scaffold & Local Environment
**Goal:** Establish a reproducible local workspace with dependency management and task automation.
* **Deliverables:**
  * Initialize the directory tree above.
  * Create `pyproject.toml` pinning `dlt[duckdb]`, `dbt-duckdb`, `pandas`, `requests`, and `pytest`.
  * Create `Makefile` with targets: `install`, `ingest`, `transform`, `test`, `up`, `down`, and `docs`.
  * Configure `.gitignore` to exclude `data/*.duckdb*`, `transform/target/`, `transform/dbt_packages/`, `dashboard/grafana/plugins/`, and `.env`.
* **Acceptance Criteria:**
  * `make install` finishes cleanly in a virtual environment.
  * `dbt --version` confirms `dbt-duckdb` is installed.

### Milestone 2: Ingestion Layer (`dlt` + CelesTrak & UCS)
**Goal:** Build idempotent Python ingestion pipelines loading raw satellite catalogs into `data/orbital.duckdb`.
* **Deliverables:**
  * `ingestion/load_celestrak.py`: Downloads `https://celestrak.org/pub/satcat.csv`, appends an `ingested_at` UTC timestamp, and loads into `raw_space.raw_satcat` via `dlt` (`write_disposition="replace"`).
  * `ingestion/load_ucs.py`: Loads the static UCS Satellite Database CSV into `raw_space.raw_ucs` (`write_disposition="replace"`) for commercial operator, purpose, and launch mass enrichment.
  * `tests/test_ingestion.py`: Unit tests validating schema, required columns (`NORAD_CAT_ID`, `OBJECT_TYPE`, `APOGEE`, `PERIGEE`), and non-empty extraction using mocked CSV fixtures.
* **Acceptance Criteria:**
  * `python ingestion/load_celestrak.py` loads >65,000 rows into `raw_space.raw_satcat`.
  * `pytest tests/test_ingestion.py` passes with 0 failures.

### Milestone 3: dbt Transformation, SCD Type 2 & Data Contracts
**Goal:** Transform raw catalogs into a tested Star Schema with historical state tracking.
* **Deliverables:**
  * **Staging:** `stg_satcat.sql` and `stg_ucs.sql` enforcing explicit type casts, trimmed strings, and standardized `snake_case` names.
  * **Snapshot (`snapshots/snp_satcat_history.sql`):** SCD Type 2 snapshot keyed on `norad_cat_id` (`strategy='check'`), monitoring `ops_status_code`, `decay_date`, `apogee`, `perigee`, and `inclination`.
  * **Intermediate (`int_orbit_regimes.sql`):** Classifies objects into `Decayed`, `LEO` (`apogee < 2000`), `MEO` (`apogee >= 2000 and perigee < 35000`), `GEO` (`perigee between 35000 and 36500 and apogee between 35000 and 36500`), or `HEO / Deep Space`.
  * **Marts:** `dim_objects.sql`, `dim_object_history.sql`, `dim_launch_sites.sql` (backed by `seeds/launch_sites.csv`), and `fct_orbital_events.sql` (launch and decay event grain).
  * **Tests:** `unique` and `not_null` on `norad_cat_id` in `dim_objects`; `accepted_values` on `object_type` (`['PAY', 'R/B', 'DEB', 'UNK']`); singular tests verifying `decay_date >= launch_date` and `apogee >= perigee`.
* **Acceptance Criteria:**
  * `dbt seed && dbt snapshot && dbt run && dbt test` executes with 0 errors and 0 warnings.
  * `dbt docs generate` builds the catalog and lineage manifest cleanly.

### Milestone 4: Airflow Orchestration
**Goal:** Automate the daily ELT workflow with task dependencies and failure isolation.
* **Deliverables:**
  * `docker-compose.yml`: Configures Apache Airflow (`LocalExecutor`) mounting the project workspace and `./data` volume.
  * `orchestration/dags/orbital_elt_dag.py`: Daily DAG scheduled at `06:30 UTC` (shortly after CelesTrak's `06:00 UTC` update) with four sequential tasks:
    1. `extract_load_satcat`
    2. `dbt_snapshot`
    3. `dbt_run`
    4. `dbt_test`
* **Acceptance Criteria:**
  * `airflow dags test orbital_elt_dag` runs end-to-end with 0 task failures.
  * Executing the DAG twice on the same day creates 0 duplicate active rows in `snp_satcat_history`.

### Milestone 5: Grafana Dashboard & Documentation
**Goal:** Deliver a provisioned-as-code Grafana analytics layer connected directly to DuckDB, plus complete documentation.
* **Deliverables:**
  * **Docker Integration (`docker-compose.yml`):** Add a `grafana` service using `grafana/grafana:latest-ubuntu`, mounting `./data:/data:ro`, installing the `motherduck-duckdb-datasource` plugin, and setting `GF_PLUGINS_ALLOW_LOADING_UNSIGNED_PLUGINS=motherduck-duckdb-datasource`.
  * **Provisioning-as-Code (`dashboard/grafana/provisioning/`):**
    * `datasources/duckdb.yml`: Configures the DuckDB datasource pointing to `/data/orbital.duckdb`.
    * `dashboards/provider.yml`: Auto-loads dashboard JSON files from `/etc/grafana/provisioning/dashboards/json`.
  * **Dashboard (`dashboard/grafana/provisioning/dashboards/json/orbital_warehouse.json`):** Four panels with template variables for `owner_code` and `orbit_regime`:
    1. **Orbital Congestion Over Time (Time Series / Stacked Area):** Active payloads, rocket bodies, and debris in LEO (1957–present).
    2. **Altitude Band Breakdown (Bar Chart):** Object counts across `LEO`, `MEO`, `GEO`, and `HEO / Deep Space`.
    3. **Launch Cadence & Sites (Bar Chart + Geomap):** Annual launches by operator/country and world Geomap plotting `dim_launch_sites` coordinates.
    4. **Recent Status Changes (Table):** Powered by `dim_object_history`, listing objects that decayed or changed operational status in the last 7 days.
  * **Documentation:** Finalized `ARCHITECTURE.md` and `README.md`.
* **Acceptance Criteria:**
  * `docker compose up -d grafana` serves the pre-provisioned dashboard at `http://localhost:3000` with 0 manual UI steps.
  * All 4 panels query DuckDB and render with 0 SQL or plugin errors.


Milestone 6: Infrastructure as Code (Terraform + LocalStack)
Goal: Provision a reproducible S3 raw landing zone (emulated locally via LocalStack) and declarative Grafana alert rules using Terraform, decoupling raw object storage from analytical compute.

Deliverables:

Docker Service (docker-compose.yml): Add a localstack service (localstack/localstack:latest) exposing port 4566 with SERVICES=s3,iam and a persistent volume mount.

Terraform Configuration (infra/):

infra/providers.tf: Configure the hashicorp/aws provider targeting http://localhost:4566 when var.environment == "local" (with s3_use_path_style = true, skip_credentials_validation = true, and skip_requesting_account_id = true), plus the grafana/grafana provider targeting http://localhost:3000.

infra/variables.tf: Define environment (default "local"), project_name (default "orbital-warehouse"), and raw_retention_days (default 90).

infra/main.tf:

aws_s3_bucket.raw_landing (${var.project_name}-raw-landing-${var.environment}).

aws_s3_bucket_versioning.raw_landing (status = "Enabled").

aws_s3_bucket_lifecycle_configuration.raw_retention expiring daily raw snapshots after var.raw_retention_days.

aws_iam_role and aws_iam_policy granting least-privilege read/write access to the landing bucket for ingestion and read-only access for transformation.

grafana_rule_group defining an alert rule that fires when daily cataloged atmospheric decays exceed 10 objects.

infra/outputs.tf: Export raw_bucket_name, raw_bucket_arn, and s3_endpoint_url.

Makefile Targets (Makefile): Add infra-init, infra-plan, infra-apply, and infra-destroy.

Acceptance Criteria:

make infra-apply executes terraform init and terraform apply -auto-approve inside infra/ with 0 errors.

Inspecting LocalStack S3 (awslocal s3api get-bucket-versioning --bucket orbital-warehouse-raw-landing-local) confirms the bucket exists with versioning enabled.

Running make infra-plan immediately after make infra-apply outputs No changes. Your infrastructure matches the configuration.

Pipeline Integration Updates for SPEC.md (Milestones 1–4)
To wire the Terraform-managed S3 raw zone into the rest of the Antigravity specification without broken dependencies, include these adjustments in your earlier milestones:

Milestone 1 (pyproject.toml): Include dlt[parquet,s3] alongside dbt-duckdb so pyarrow and s3fs are installed for Parquet-to-S3 writes.

Milestone 2 (ingestion/load_celestrak.py & load_ucs.py): Configure dlt to write daily Parquet snapshots to s3://orbital-warehouse-raw-landing-local/satcat/YYYY-MM-DD/ and ucs/latest/ via AWS_ENDPOINT_URL=http://localhost:4566.

Milestone 3 (transform/profiles.yml & Staging): Enable DuckDB's httpfs extension in profiles.yml (extensions: [httpfs], s3_endpoint: localhost:4566, s3_use_ssl: false, s3_url_style: path) so stg_satcat.sql and stg_ucs.sql read directly via read_parquet('s3://orbital-warehouse-raw-landing-local/satcat/**/*.parquet').

Milestone 4 (docker-compose.yml & Airflow DAG): Pass AWS_ENDPOINT_URL=http://localstack:4566 to the Airflow containers and configure the extract_load_satcat task to target the LocalStack container endpoint.