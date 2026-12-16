# Space Debris & Satellite Lifecycle Warehouse

An end-to-end, zero-cost local Batch ELT data lakehouse that tracks every cataloged man-made object launched into Earth orbit since 1957 (~71,666 objects from CelesTrak SATCAT). It provisions a versioned S3 raw landing zone (LocalStack) and declarative Grafana alerts with Terraform, lands daily compressed Parquet snapshots with `dlt`, transforms them directly from S3 via DuckDB `httpfs` and `dbt` (including SCD Type 2 snapshots and 22 automated data contracts), orchestrates daily refreshes with Apache Airflow, and visualizes orbital telemetry in a provisioned-as-code Grafana dashboard.

---

## Tech Stack

| Layer | Technology | Purpose |
|---|---|---|
| **IaC & Raw Storage** | Terraform (`1.10`) + LocalStack (`4.14.0`) | Versioned S3 raw landing bucket, 90-day lifecycle policy, least-privilege IAM roles, Grafana alert rules |
| **Ingestion** | Python 3.12 + `dlt[duckdb,parquet,s3]` | Idempotent Parquet-to-S3 loading (`satcat/YYYY-MM-DD/` and `ucs/latest/`) |
| **Compute & Warehouse** | DuckDB (`2.0.1`) + `httpfs` | Direct `read_parquet('s3://...')` ingestion into embedded OLAP warehouse (`data/orbital.duckdb`) |
| **Transformation** | `dbt-duckdb` (`1.12`) | Staging, SCD Type 2 snapshots, Star Schema marts, and 22 automated data contracts |
| **Orchestration** | Apache Airflow (`2.10.5`, `LocalExecutor`) | Daily scheduled ELT DAG (`06:30 UTC`) targeting LocalStack S3 & DuckDB |
| **Visualization** | Grafana (`latest-ubuntu`) + `motherduck-duckdb-datasource` | Provisioned-as-code dashboard + Terraform-managed alerting in read-only mode |

---

## Quickstart

### Prerequisites
- Python 3.11+ (`uv` optional; falls back to `python3 -m venv`)
- Docker & Docker Compose
- GNU Make (Terraform runs natively if installed, or automatically via `hashicorp/terraform:1.10` Docker image)

### One-Command Launch (`run.sh`)
```bash
./run.sh              # Full end-to-end run: install, Docker up, Terraform apply, ingest, dbt transform & test
./run.sh status       # Show service status, S3 Parquet objects, and local URLs
./run.sh transform    # Rebuild dbt models & tests (automatically pauses/resumes Grafana for DuckDB locking)
./run.sh dag-test     # Execute Airflow orbital_elt_dag end-to-end
./run.sh down         # Stop all containers
```

### Step-by-Step Quickstart

### 1. Install Local Python Environment
```bash
make install
```
Creates `.venv/` and installs `dlt[duckdb,parquet,s3]`, `dbt-duckdb`, `pandas`, `requests`, and `pytest`.

### 2. Start Local Services & Provision Infrastructure (LocalStack + Grafana + Airflow)
```bash
make up
make infra-apply
```
- Starts Postgres, LocalStack (`http://localhost:4566`), Apache Airflow (`http://localhost:8081`), and Grafana (`http://localhost:3000` by default; configurable via `.env`).
- Provisions the versioned S3 landing bucket (`orbital-warehouse-raw-landing-local`), 90-day lifecycle expiration rule, least-privilege IAM roles/policies, and the Grafana *High Daily Atmospheric Decays (> 10)* alert rule.
- Verify zero drift & bucket versioning:
  ```bash
  make infra-plan
  docker compose exec localstack awslocal s3api get-bucket-versioning --bucket orbital-warehouse-raw-landing-local
  ```

### 3. Ingest Raw Catalogs into S3 Raw Landing Zone
```bash
make ingest
```
- Lands CelesTrak SATCAT as compressed Parquet to `s3://orbital-warehouse-raw-landing-local/satcat/YYYY-MM-DD/` (~71,666 rows).
- Lands UCS Satellite Database as compressed Parquet to `s3://orbital-warehouse-raw-landing-local/ucs/latest/` (~7,560 rows).
- Supports `--source <local_csv>` (or `SATCAT_DATA_PATH` / `UCS_DATA_PATH`) for local caching when testing repeatedly within CelesTrak's 2-hour rate-limit window.

### 4. Build dbt Models, SCD Type 2 Snapshots & Verify Data Contracts
> Because DuckDB enforces single-writer/multi-reader locking, stop `grafana` before running local write commands (`make transform`) and start it again afterward.

```bash
docker compose stop grafana
make transform
make test
make docs
docker compose up -d grafana
```
Reads directly from LocalStack S3 Parquet via DuckDB `httpfs`, builds `seeds`, `snapshots`, `staging`, `intermediate`, and `marts`, and runs all `pytest` unit tests + 22 `dbt test` contracts with 0 errors and 0 warnings.

### 5. Run the Airflow DAG End-to-End
```bash
docker compose exec airflow-scheduler airflow dags test orbital_elt_dag 2026-12-16
```
Executes `extract_load_satcat >> dbt_snapshot >> dbt_run >> dbt_test` targeting `http://localstack:4566`.

### Tear Down
```bash
make infra-destroy
make down
```

---

## Warehouse Data Model

```text
s3://.../satcat/YYYY-MM-DD/*.parquet ──► snapshots.snp_satcat_history ──► marts.dim_object_history
                                     └──► staging.stg_satcat ──► intermediate.int_orbit_regimes
                                                                        ├──► marts.dim_objects ◄── staging.stg_ucs ◄── s3://.../ucs/latest/*.parquet
                                                                        │         ▲
seeds.launch_sites ───────────────────► marts.dim_launch_sites ─────────┘         │
                                                                        └──► marts.fct_orbital_events
```

| Table | Schema | Grain / Description |
|---|---|---|
| `dim_objects` | `marts` | 1 row per `norad_cat_id`: current orbital parameters, derived `orbit_regime`, launch site details, and UCS operator/purpose/mass enrichment |
| `dim_object_history` | `marts` | SCD Type 2 version history over `snp_satcat_history` with `valid_from`, `valid_to`, `is_current`, and `LAG()` status/decay transitions |
| `dim_launch_sites` | `marts` | All 38 CelesTrak launch site codes mapped to names, countries, and latitude/longitude coordinates |
| `fct_orbital_events` | `marts` | Event grain (`LAUNCH` `+1`, `DECAY` `-1`) supporting cumulative historical congestion series (1957–present) |

---

## Provisioned Grafana Dashboard & Alerting

- **Dashboard ([orbital_warehouse.json](dashboard/grafana/provisioning/dashboards/json/orbital_warehouse.json)):** Auto-loads as the default home page with `owner_code` and `orbit_regime` multi-select filters and five panels:
  1. **Orbital Congestion Over Time (LEO, 1957–Present)** (Stacked Area Time Series)
  2. **Altitude Band Breakdown** (Horizontal Bar Chart across `LEO`, `MEO`, `GEO`, `HEO / Deep Space`)
  3. **Launch Cadence by Operator / Country** (Stacked Bar Chart)
  4. **Global Launch Sites** (World Geomap over `dim_launch_sites`)
  5. **Recent Status Changes (Last 7 Days)** (Table powered by `dim_object_history`)
- **Terraform-Managed Alert ([infra/main.tf](infra/main.tf)):** *High Daily Atmospheric Decays* fires when cataloged atmospheric decays exceed 10 objects in the latest 24-hour window.

---

## Repository Structure

```text
.
├── infra/                      # Terraform IaC (LocalStack S3, versioning, lifecycle, IAM, Grafana alerts)
├── ingestion/                  # dlt Parquet-to-S3 loaders (CelesTrak SATCAT & UCS)
├── transform/                  # dbt-duckdb project reading S3 via httpfs (staging, snapshots, marts, tests)
├── orchestration/              # Airflow Dockerfile (with /opt/orbital-venv + httpfs) & orbital_elt_dag.py
├── dashboard/grafana/          # Provisioned-as-code datasource, provider, and dashboard JSON
├── tests/                      # Offline pytest unit tests for Parquet-to-S3 ingestion pipelines
├── data/                       # Gitignored local DuckDB storage (orbital.duckdb)
├── docker-compose.yml          # Postgres, LocalStack, Airflow LocalExecutor, and Grafana Ubuntu stack
├── run.sh                      # Executable project runner orchestrating local setup, IaC, ELT, and tests
├── Makefile                    # Automation targets (install, ingest, transform, test, up, down, docs, infra-*)
├── pyproject.toml              # Python dependencies (dlt[duckdb,parquet,s3], dbt-duckdb, pandas, pytest)
├── ARCHITECTURE.MD             # System architecture, trade-offs, and data flow diagrams
└── SPEC.MD                     # Project specification and milestone acceptance gates
```

---

## Engineering Guarantees

- **Idempotency:** Re-running ingestion or the Airflow DAG multiple times on the same day replaces only today's S3 Parquet prefix (`satcat/YYYY-MM-DD/`) and creates **0 duplicate active rows** in `snapshots.snp_satcat_history`.
- **Zero Infrastructure Drift:** `make infra-plan` immediately following `make infra-apply` verifies `No changes. Your infrastructure matches the configuration.`
- **DuckDB Concurrency Safety:** Airflow enforces `max_active_runs=1` and Grafana mounts `./data:/data:ro` with `readOnly: true`.
- **Automated Data Contracts:** Every pipeline run validates uniqueness, non-null keys, accepted domains, `decay_date >= launch_date`, `apogee >= perigee`, and zero duplicate active SCD rows.
# celestrack_project
