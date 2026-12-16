# Space Debris & Satellite Lifecycle Warehouse

An end-to-end, zero-cost local Batch ELT data warehouse that tracks every cataloged man-made object launched into Earth orbit since 1957 (~71,600+ objects from CelesTrak SATCAT), captures historical orbital state transitions via SCD Type 2 snapshots, enforces automated data quality contracts, and serves interactive orbital telemetry through a provisioned-as-code Grafana dashboard.

---

## Tech Stack

| Layer | Technology | Purpose |
|---|---|---|
| **Ingestion** | Python 3.12 + `dlt[duckdb]` | Idempotent full-snapshot loading of CelesTrak SATCAT & UCS Satellite DB |
| **Storage & Compute** | DuckDB (`2.0.1`) | Zero-cost embedded OLAP warehouse (`data/orbital.duckdb`) |
| **Transformation** | `dbt-duckdb` (`1.12`) | Staging, SCD Type 2 snapshots, Star Schema marts, and 21 automated data contracts |
| **Orchestration** | Apache Airflow (`2.10.5`, `LocalExecutor`) | Daily scheduled ELT DAG (`06:30 UTC`) with failure isolation |
| **Visualization** | Grafana (`latest-ubuntu`) + `motherduck-duckdb-datasource` | Provisioned-as-code interactive dashboard reading DuckDB in read-only mode |

---

## Quickstart

### Prerequisites
- Python 3.11+ (`uv` optional; falls back to `python3 -m venv`)
- Docker & Docker Compose
- GNU Make

### 1. Install Dependencies
```bash
make install
```
Creates `.venv/` and installs `dlt[duckdb]`, `dbt-duckdb`, `pandas`, `requests`, and `pytest`.

### 2. Ingest Raw Catalogs
```bash
make ingest
```
- Downloads `https://celestrak.org/pub/satcat.csv` → `raw_space.raw_satcat` (~71,666 objects)
- Downloads the UCS Satellite Database → `raw_space.raw_ucs` (~7,560 operational satellites)

### 3. Build dbt Models & SCD Type 2 Snapshots
```bash
make transform
```
Runs `dbt seed` (`launch_sites`), `dbt snapshot` (`snp_satcat_history`), and `dbt run` (`staging`, `intermediate`, `marts`).

### 4. Run Automated Tests & Generate Docs
```bash
make test
make docs
```
Executes offline `pytest` ingestion unit tests and all 21 `dbt test` schema and singular data quality checks.

### 5. Launch Airflow & Grafana via Docker Compose
```bash
make up
```
- **Grafana Dashboard:** [http://localhost:3000](http://localhost:3000) (auto-loads the *Space Debris & Satellite Lifecycle Warehouse* dashboard; anonymous Viewer access enabled, admin login `admin` / `admin`)
- **Airflow Web UI:** [http://localhost:8081](http://localhost:8081) (override with `AIRFLOW_WEB_PORT`; login `admin` / `admin`)

To test the Airflow DAG end-to-end on demand:
```bash
docker compose exec airflow-scheduler airflow dags test orbital_elt_dag 2026-12-16
```

To stop all containers:
```bash
make down
```

---

## Warehouse Data Model

```text
raw_space.raw_satcat ──► snapshots.snp_satcat_history ──► marts.dim_object_history
                     └──► staging.stg_satcat ──► intermediate.int_orbit_regimes
                                                        ├──► marts.dim_objects ◄── staging.stg_ucs
                                                        │         ▲
seeds.launch_sites ───► marts.dim_launch_sites ─────────┘         │
                                                        └──► marts.fct_orbital_events
```

| Table | Schema | Grain / Description |
|---|---|---|
| `dim_objects` | `marts` | 1 row per `norad_cat_id`: current orbital parameters, derived `orbit_regime`, launch site details, and UCS operator/purpose/mass enrichment |
| `dim_object_history` | `marts` | SCD Type 2 version history over `snp_satcat_history` with `valid_from`, `valid_to`, `is_current`, and `LAG()` status/decay transitions |
| `dim_launch_sites` | `marts` | All 38 CelesTrak launch site codes mapped to names, countries, and latitude/longitude coordinates |
| `fct_orbital_events` | `marts` | Event grain (`LAUNCH` `+1`, `DECAY` `-1`) supporting fast cumulative historical congestion series (1957–present) |

---

## Provisioned Grafana Dashboard

The pre-provisioned dashboard ([orbital_warehouse.json](dashboard/grafana/provisioning/dashboards/json/orbital_warehouse.json)) includes multi-select template filters for **`owner_code`** and **`orbit_regime`** and renders five panels directly from DuckDB:

1. **Orbital Congestion Over Time (LEO, 1957–Present):** Stacked area time series of active payloads (`PAY`), rocket bodies (`R/B`), and debris (`DEB`).
2. **Altitude Band Breakdown:** Horizontal bar chart comparing active objects across `LEO`, `MEO`, `GEO`, and `HEO / Deep Space`.
3. **Launch Cadence by Operator / Country:** Stacked annual launch counts across major spacefaring operators (`US`, `CIS`, `PRC`, `Other`).
4. **Global Launch Sites:** World Geomap plotting all 38 launch sites sized by total cataloged objects launched.
5. **Recent Status Changes (Last 7 Days):** Live table powered by `marts.dim_object_history` surfacing recent atmospheric decays and operational status transitions.

---

## Repository Structure

```text
.
├── ingestion/                  # dlt Python loaders (CelesTrak SATCAT & UCS)
├── transform/                  # dbt-duckdb project (staging, snapshots, intermediate, marts, seeds, tests)
├── orchestration/              # Airflow Dockerfile & daily orbital_elt_dag.py
├── dashboard/grafana/          # Provisioned-as-code datasource, provider, and dashboard JSON
├── tests/                      # Offline pytest unit tests for ingestion pipelines
├── data/                       # Gitignored local DuckDB storage (orbital.duckdb)
├── docker-compose.yml          # Postgres, Airflow LocalExecutor, and Grafana Ubuntu stack
├── Makefile                    # Reproducible automation targets
├── pyproject.toml              # Python dependencies & pytest configuration
├── ARCHITECTURE.MD             # Detailed architectural decisions and trade-offs
└── SPEC.MD                     # Project specification and milestone acceptance gates
```

---

## Engineering Guarantees

- **Idempotency:** Re-running ingestion or the Airflow DAG multiple times on the same day creates **0 duplicate active rows** in `snapshots.snp_satcat_history`.
- **DuckDB Concurrency Safety:** DuckDB supports either multiple concurrent readers or one exclusive writer on a file. Airflow enforces `max_active_runs=1`, and Grafana mounts `./data:/data:ro` with `readOnly: true` (stop `grafana` before running local write commands such as `make ingest` or `make transform`).
- **Automated Data Contracts:** Every pipeline run validates uniqueness, non-null constraints, accepted object/regime/event domains, `decay_date >= launch_date`, and `apogee >= perigee`.
