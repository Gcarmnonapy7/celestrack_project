#!/usr/bin/env bash
# =============================================================================
# Space Debris & Satellite Lifecycle Warehouse — Project Runner
# =============================================================================
# End-to-end launcher for local development, Terraform/LocalStack provisioning,
# dlt S3 Parquet ingestion, dbt-duckdb transformations, Airflow DAG testing, and
# Grafana analytics.
# =============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${SCRIPT_DIR}"

# Load optional local overrides (e.g., GRAFANA_PORT, AIRFLOW_WEB_PORT, SATCAT_DATA_PATH)
if [[ -f ".env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source ".env"
  set +a
fi

GRAFANA_PORT="${GRAFANA_PORT:-3000}"
AIRFLOW_WEB_PORT="${AIRFLOW_WEB_PORT:-8081}"
LOCALSTACK_PORT="${LOCALSTACK_PORT:-4566}"
RAW_S3_BUCKET="${RAW_S3_BUCKET:-orbital-warehouse-raw-landing-local}"

# ANSI colors (disabled if stdout is not a TTY)
if [[ -t 1 ]]; then
  C_BLUE='\033[1;34m'
  C_GREEN='\033[1;32m'
  C_YELLOW='\033[1;33m'
  C_RED='\033[1;31m'
  C_RESET='\033[0m'
else
  C_BLUE='' C_GREEN='' C_YELLOW='' C_RED='' C_RESET=''
fi

log()  { echo -e "${C_BLUE}[orbital]${C_RESET} $*"; }
ok()   { echo -e "${C_GREEN}[ok]${C_RESET} $*"; }
warn() { echo -e "${C_YELLOW}[warn]${C_RESET} $*"; }
err()  { echo -e "${C_RED}[error]${C_RESET} $*" >&2; }

require_cmd() {
  local cmd="$1"
  if ! command -v "${cmd}" >/dev/null 2>&1; then
    err "Required command '${cmd}' is not installed or not in PATH."
    exit 1
  fi
}

check_prereqs() {
  require_cmd docker
  require_cmd make
  require_cmd python3
  if ! docker info >/dev/null 2>&1; then
    err "Docker daemon is not reachable. Start Docker and retry."
    exit 1
  fi
}

is_grafana_running() {
  [[ -n "$(docker compose ps -q --status running grafana 2>/dev/null || true)" ]]
}

# DuckDB allows either multiple concurrent readers or a single exclusive writer.
# Pause Grafana while running DuckDB write operations and always restart it.
with_grafana_paused() {
  local was_running=0
  if is_grafana_running; then
    was_running=1
    log "Pausing Grafana briefly to release DuckDB read-only lock..."
    docker compose stop grafana >/dev/null
  fi

  local exit_code=0
  "$@" || exit_code=$?

  if [[ "${was_running}" -eq 1 ]]; then
    log "Resuming Grafana..."
    docker compose up -d --wait grafana >/dev/null
  fi

  return "${exit_code}"
}

print_endpoints() {
  echo ""
  ok "Orbital Warehouse stack is ready:"
  echo "  • Grafana Dashboard : http://localhost:${GRAFANA_PORT}  (admin / admin, anonymous Viewer enabled)"
  echo "  • Airflow Web UI    : http://localhost:${AIRFLOW_WEB_PORT}  (admin / admin)"
  echo "  • LocalStack Edge   : http://localhost:${LOCALSTACK_PORT}  (S3 bucket: s3://${RAW_S3_BUCKET})"
  echo ""
}

cmd_install() {
  log "Installing Python virtual environment and dependencies..."
  make install
  ok "Local virtual environment ready (.venv)."
}

cmd_up() {
  check_prereqs
  mkdir -p orchestration/logs
  log "Starting Docker services (postgres, localstack, airflow, grafana)..."
  docker compose up -d --wait
  print_endpoints
}

cmd_infra() {
  check_prereqs
  log "Ensuring LocalStack and Grafana are healthy before Terraform apply..."
  docker compose up -d --wait localstack grafana
  log "Applying Terraform configuration (S3 landing bucket, IAM roles, Grafana alert rules)..."
  make infra-apply
  log "Verifying S3 bucket versioning..."
  docker compose exec -T localstack awslocal s3api get-bucket-versioning --bucket "${RAW_S3_BUCKET}"
  ok "Infrastructure provisioned cleanly."
}

cmd_ingest() {
  if [[ ! -x ".venv/bin/python" ]]; then
    cmd_install
  fi
  check_prereqs
  docker compose up -d --wait localstack >/dev/null
  log "Landing CelesTrak SATCAT and UCS Parquet snapshots into s3://${RAW_S3_BUCKET}..."
  make ingest
  ok "Raw Parquet snapshots landed in LocalStack S3."
}

_run_transform_and_test() {
  make transform
  make test
}

cmd_transform() {
  if [[ ! -x ".venv/bin/dbt" ]]; then
    cmd_install
  fi
  check_prereqs
  docker compose up -d --wait localstack >/dev/null
  log "Running dbt seed, snapshot, run, and data quality tests against S3 Parquet..."
  with_grafana_paused _run_transform_and_test
  ok "dbt models, SCD Type 2 snapshots, and all data contracts passed."
}

cmd_test() {
  if [[ ! -x ".venv/bin/pytest" ]]; then
    cmd_install
  fi
  log "Running pytest ingestion unit tests and dbt data contracts..."
  with_grafana_paused make test
  ok "All tests passed."
}

_run_dag_test() {
  local run_date="$1"
  local extra_env=()
  if [[ -n "${SATCAT_DATA_PATH:-}" ]]; then
    extra_env=(-e "SATCAT_DATA_PATH=${SATCAT_DATA_PATH}")
  fi
  docker compose exec -T "${extra_env[@]}" airflow-scheduler \
    airflow dags test orbital_elt_dag "${run_date}"
}

cmd_dag_test() {
  check_prereqs
  local run_date="${1:-$(date -u +%Y-%m-%d)}"
  docker compose up -d --wait postgres localstack airflow-scheduler >/dev/null
  log "Executing Airflow DAG 'orbital_elt_dag' for logical date ${run_date}..."
  with_grafana_paused _run_dag_test "${run_date}"
  ok "Airflow DAG test completed with 0 failures."
}

cmd_status() {
  check_prereqs
  log "Docker Compose service status:"
  docker compose ps
  echo ""
  if [[ -n "$(docker compose ps -q --status running localstack 2>/dev/null || true)" ]]; then
    log "Parquet snapshots in s3://${RAW_S3_BUCKET}:"
    docker compose exec -T localstack \
      awslocal s3 ls --recursive "s3://${RAW_S3_BUCKET}" 2>/dev/null \
      | grep '\.parquet' || warn "No Parquet files landed yet (run './run.sh ingest')."
  else
    warn "LocalStack is not running."
  fi
  print_endpoints
}

cmd_down() {
  check_prereqs
  log "Stopping all Orbital Warehouse containers..."
  make down
  ok "All containers stopped."
}

cmd_clean() {
  check_prereqs
  if [[ -n "$(docker compose ps -q --status running localstack 2>/dev/null || true)" ]] \
     && [[ -n "$(docker compose ps -q --status running grafana 2>/dev/null || true)" ]]; then
    log "Destroying Terraform-managed resources..."
    make infra-destroy || warn "Terraform destroy skipped or partially failed."
  fi
  cmd_down
}

cmd_all() {
  check_prereqs
  if [[ ! -x ".venv/bin/python" ]]; then
    cmd_install
  fi
  cmd_up
  cmd_infra
  cmd_ingest
  cmd_transform
  log "Generating dbt documentation catalog..."
  with_grafana_paused make docs
  print_endpoints
}

usage() {
  cat <<EOF
Usage: ./run.sh [command] [args]

Commands:
  all              Full end-to-end bootstrap: install, start stack, apply Terraform,
                   ingest S3 Parquet, run dbt + tests, generate docs (default)
  install          Create .venv and install Python dependencies (make install)
  up               Start Postgres, LocalStack, Airflow, and Grafana containers
  infra            Apply Terraform IaC (S3 bucket, IAM roles, Grafana alert rules)
  ingest           Ingest CelesTrak SATCAT and UCS Parquet snapshots to LocalStack S3
  transform        Run dbt seed, snapshot, run, and test (auto-pauses/resumes Grafana)
  test             Run pytest unit tests and dbt data contracts
  dag-test [DATE]  Run 'airflow dags test orbital_elt_dag' (default: today UTC)
  status           Show running containers, S3 Parquet snapshots, and service URLs
  down             Stop all Docker containers
  clean            Destroy Terraform resources and stop all containers
  -h, --help       Show this help message

Examples:
  ./run.sh                        # Run complete pipeline end-to-end
  ./run.sh status                 # Inspect services and S3 Parquet objects
  ./run.sh transform              # Rebuild dbt models & run 22 data contracts
  ./run.sh dag-test 2026-12-16    # Test Airflow DAG end-to-end
EOF
}

main() {
  local subcmd="${1:-all}"
  shift || true

  case "${subcmd}" in
    all|start)   cmd_all "$@" ;;
    install)     cmd_install "$@" ;;
    up)          cmd_up "$@" ;;
    infra)       cmd_infra "$@" ;;
    ingest)      cmd_ingest "$@" ;;
    transform)   cmd_transform "$@" ;;
    test)        cmd_test "$@" ;;
    dag-test)    cmd_dag_test "$@" ;;
    status)      cmd_status "$@" ;;
    down|stop)   cmd_down "$@" ;;
    clean)       cmd_clean "$@" ;;
    -h|--help|help) usage ;;
    *)
      err "Unknown command: '${subcmd}'"
      usage
      exit 1
      ;;
  esac
}

main "$@"
