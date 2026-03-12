#!/usr/bin/env bash
set -Eeuo pipefail

# One-click deploy for:
# 1) Neo4j + PostgreSQL (Docker Compose)
# 2) SQL import
# 3) Frontend build + dist deploy
# 4) Backend start in tmux
#
# Optional env vars:
# TARGET_DIST_DIR (default: /var/www/data2ontology/dist)
# BACKEND_TMUX_SESSION (default: data2ontology-backend)
# BACKEND_HOST (default: 0.0.0.0)
# BACKEND_PORT (default: 8001)
# VITE_API_BASE_URL (default: /api)
# VITE_AGENT_API_URL (default: /agent)
# PYTHON_BIN (default: python3)
# POSTGRES_CONTAINER (default: postgres-db)
# POSTGRES_USER (default: root)
# FORCE_SQL_IMPORT (default: false)

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DB_DIR="$PROJECT_ROOT/db"
POSTGRES_COMPOSE_DIR="$DB_DIR/postgres-db"
NEO4J_COMPOSE_DIR="$DB_DIR/neo4j"
FRONT_DIR="$PROJECT_ROOT/front"
BACKEND_DIR="$PROJECT_ROOT/backend"

TARGET_DIST_DIR="${TARGET_DIST_DIR:-/var/www/data2ontology/dist}"
BACKEND_TMUX_SESSION="${BACKEND_TMUX_SESSION:-data2ontology-backend}"
BACKEND_HOST="${BACKEND_HOST:-0.0.0.0}"
BACKEND_PORT="${BACKEND_PORT:-8001}"
VITE_API_BASE_URL="${VITE_API_BASE_URL:-/api}"
VITE_AGENT_API_URL="${VITE_AGENT_API_URL:-/agent}"
PYTHON_BIN="${PYTHON_BIN:-python3}"
POSTGRES_CONTAINER="${POSTGRES_CONTAINER:-postgres-db}"
POSTGRES_USER="${POSTGRES_USER:-root}"
FORCE_SQL_IMPORT="${FORCE_SQL_IMPORT:-false}"

COMPOSE_CMD=()
SQL_RESTORE_FILES=()

log() {
  printf '[%s] %s\n' "$(date '+%F %T')" "$*"
}

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

require_cmd() {
  local cmd="$1"
  command -v "$cmd" >/dev/null 2>&1 || die "Missing required command: $cmd"
}

is_true() {
  case "${1,,}" in
    1|true|yes|y|on) return 0 ;;
    *) return 1 ;;
  esac
}

mkdir_maybe_sudo() {
  local path="$1"
  if mkdir -p "$path" 2>/dev/null; then
    return 0
  fi
  if command -v sudo >/dev/null 2>&1; then
    sudo mkdir -p "$path"
    return 0
  fi
  die "Cannot create directory: $path (permission denied, and sudo not available)"
}

sync_dir_maybe_sudo() {
  local src="$1"
  local dst="$2"
  if command -v rsync >/dev/null 2>&1; then
    if rsync -a --delete "$src/" "$dst/" 2>/dev/null; then
      return 0
    fi
    if command -v sudo >/dev/null 2>&1; then
      sudo rsync -a --delete "$src/" "$dst/"
      return 0
    fi
    die "Failed to sync $src -> $dst (permission denied, and sudo not available)"
  fi

  if find "$dst" -mindepth 1 -maxdepth 1 -exec rm -rf {} + 2>/dev/null && \
     cp -a "$src/." "$dst/" 2>/dev/null; then
    return 0
  fi
  if command -v sudo >/dev/null 2>&1; then
    sudo find "$dst" -mindepth 1 -maxdepth 1 -exec rm -rf {} +
    sudo cp -a "$src/." "$dst/"
    return 0
  fi
  die "Failed to copy $src -> $dst (permission denied, and sudo not available)"
}

detect_compose_cmd() {
  if docker compose version >/dev/null 2>&1; then
    COMPOSE_CMD=(docker compose)
    return
  fi
  if command -v docker-compose >/dev/null 2>&1; then
    COMPOSE_CMD=(docker-compose)
    return
  fi
  die "Neither 'docker compose' nor 'docker-compose' is available"
}

extract_bind_mount_dirs() {
  local compose_file="$1"
  awk '
    /^[[:space:]]*-[[:space:]]*\/[^:]+:[^ ]+/ {
      line=$0
      sub(/^[[:space:]]*-[[:space:]]*/, "", line)
      split(line, parts, ":")
      print parts[1]
    }
  ' "$compose_file" | sort -u
}

ensure_compose_bind_dirs() {
  local compose_file="$1"
  while IFS= read -r dir; do
    [[ -z "$dir" ]] && continue
    mkdir_maybe_sudo "$dir"
  done < <(extract_bind_mount_dirs "$compose_file")
}

start_docker_stacks() {
  local neo4j_compose_file="$NEO4J_COMPOSE_DIR/docker-compose.yml"
  local postgres_compose_file="$POSTGRES_COMPOSE_DIR/docker-compose.yml"

  [[ -f "$neo4j_compose_file" ]] || die "Missing file: $neo4j_compose_file"
  [[ -f "$postgres_compose_file" ]] || die "Missing file: $postgres_compose_file"

  ensure_compose_bind_dirs "$neo4j_compose_file"
  ensure_compose_bind_dirs "$postgres_compose_file"

  log "Starting Neo4j with Docker Compose..."
  (cd "$NEO4J_COMPOSE_DIR" && "${COMPOSE_CMD[@]}" up -d)

  log "Starting PostgreSQL with Docker Compose..."
  (cd "$POSTGRES_COMPOSE_DIR" && "${COMPOSE_CMD[@]}" up -d)
}

wait_for_postgres() {
  local retries=90
  log "Waiting for PostgreSQL container to become ready..."
  until docker exec "$POSTGRES_CONTAINER" pg_isready -U "$POSTGRES_USER" >/dev/null 2>&1; do
    retries=$((retries - 1))
    if (( retries <= 0 )); then
      die "PostgreSQL did not become ready in time"
    fi
    sleep 2
  done
}

pick_latest_file() {
  local pattern="$1"
  shopt -s nullglob
  local files=($pattern)
  shopt -u nullglob
  if (( ${#files[@]} == 0 )); then
    return 1
  fi
  printf '%s\n' "${files[@]}" | sort | tail -n1
}

pick_sql_restore_files() {
  local latest_ontology latest_dev latest_unstructured
  latest_ontology="$(pick_latest_file "$DB_DIR/dump-ontology-*.sql" || true)"
  latest_dev="$(pick_latest_file "$DB_DIR/dump-dev-*.sql" || true)"
  latest_unstructured="$(pick_latest_file "$DB_DIR/dump-unstructured_data-*.sql" || true)"

  SQL_RESTORE_FILES=()
  if [[ -n "$latest_ontology" ]] && \
     grep -q "CREATE DATABASE ontology" "$latest_ontology" && \
     grep -q "CREATE DATABASE unstructured_data" "$latest_ontology"; then
    SQL_RESTORE_FILES+=("$latest_ontology")
  else
    [[ -n "$latest_dev" ]] && SQL_RESTORE_FILES+=("$latest_dev")
    [[ -n "$latest_ontology" ]] && SQL_RESTORE_FILES+=("$latest_ontology")
    [[ -n "$latest_unstructured" ]] && SQL_RESTORE_FILES+=("$latest_unstructured")
  fi

  (( ${#SQL_RESTORE_FILES[@]} > 0 )) || die "No SQL dump files found under $DB_DIR"
}

db_exists() {
  local db_name="$1"
  local out
  out="$(
    docker exec "$POSTGRES_CONTAINER" \
      psql -U "$POSTGRES_USER" -d postgres -tAc \
      "SELECT 1 FROM pg_database WHERE datname='${db_name}' LIMIT 1;" 2>/dev/null | tr -d '[:space:]'
  )"
  [[ "$out" == "1" ]]
}

db_has_public_tables() {
  local db_name="$1"
  local count
  db_exists "$db_name" || return 1
  count="$(
    docker exec "$POSTGRES_CONTAINER" \
      psql -U "$POSTGRES_USER" -d "$db_name" -tAc \
      "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='public';" 2>/dev/null | tr -d '[:space:]'
  )"
  [[ "$count" =~ ^[0-9]+$ ]] && (( count > 0 ))
}

drop_restore_databases() {
  docker exec "$POSTGRES_CONTAINER" \
    psql -U "$POSTGRES_USER" -d postgres -c \
    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname IN ('dev','ontology','unstructured_data') AND pid <> pg_backend_pid();" \
    >/dev/null 2>&1 || true

  for db in dev ontology unstructured_data; do
    docker exec "$POSTGRES_CONTAINER" \
      psql -U "$POSTGRES_USER" -d postgres -c "DROP DATABASE IF EXISTS \"$db\";" \
      >/dev/null
  done
}

restore_sql_if_needed() {
  local need_restore=false
  if is_true "$FORCE_SQL_IMPORT"; then
    need_restore=true
  elif ! db_has_public_tables "ontology"; then
    need_restore=true
  fi

  if [[ "$need_restore" != true ]]; then
    log "SQL import skipped (ontology database already has data). Use FORCE_SQL_IMPORT=true to reimport."
  else
    pick_sql_restore_files
    log "Preparing databases for SQL import..."
    drop_restore_databases
    for sql_file in "${SQL_RESTORE_FILES[@]}"; do
      log "Importing $(basename "$sql_file") ..."
      docker exec -i "$POSTGRES_CONTAINER" psql -U "$POSTGRES_USER" -d postgres < "$sql_file" >/dev/null
    done
  fi

  if ! db_exists "mydb"; then
    log "Creating default database: mydb"
    docker exec "$POSTGRES_CONTAINER" \
      psql -U "$POSTGRES_USER" -d postgres -c "CREATE DATABASE mydb;" \
      >/dev/null
  fi
}

build_frontend() {
  [[ -d "$FRONT_DIR" ]] || die "Missing directory: $FRONT_DIR"
  log "Installing frontend dependencies..."
  (cd "$FRONT_DIR" && npm install)

  log "Building frontend..."
  (
    cd "$FRONT_DIR"
    VITE_API_BASE_URL="$VITE_API_BASE_URL" \
    VITE_AGENT_API_URL="$VITE_AGENT_API_URL" \
    npm run build
  )

  log "Deploying frontend dist to $TARGET_DIST_DIR ..."
  mkdir_maybe_sudo "$TARGET_DIST_DIR"
  sync_dir_maybe_sudo "$FRONT_DIR/dist" "$TARGET_DIST_DIR"
}

prepare_backend_env() {
  [[ -d "$BACKEND_DIR" ]] || die "Missing directory: $BACKEND_DIR"
  log "Installing backend dependencies into virtual environment..."
  (
    cd "$BACKEND_DIR"
    [[ -d ".venv" ]] || "$PYTHON_BIN" -m venv .venv
    # shellcheck disable=SC1091
    . .venv/bin/activate
    pip install -r requirements.txt
  )
}

start_backend_tmux() {
  local backend_cmd
  backend_cmd="cd '$BACKEND_DIR' && . .venv/bin/activate && exec uvicorn app.main:app --host $BACKEND_HOST --port $BACKEND_PORT"

  if tmux has-session -t "$BACKEND_TMUX_SESSION" 2>/dev/null; then
    log "Restarting tmux session: $BACKEND_TMUX_SESSION"
    tmux kill-session -t "$BACKEND_TMUX_SESSION"
  fi

  log "Starting backend in tmux session: $BACKEND_TMUX_SESSION"
  tmux new-session -d -s "$BACKEND_TMUX_SESSION" "$backend_cmd"
}

main() {
  require_cmd docker
  require_cmd "$PYTHON_BIN"
  require_cmd npm
  require_cmd tmux
  detect_compose_cmd

  start_docker_stacks
  wait_for_postgres
  restore_sql_if_needed
  build_frontend
  prepare_backend_env
  start_backend_tmux

  log "Deployment completed."
  log "Backend tmux session: $BACKEND_TMUX_SESSION"
  log "Attach backend logs: tmux attach -t $BACKEND_TMUX_SESSION"
}

main "$@"
