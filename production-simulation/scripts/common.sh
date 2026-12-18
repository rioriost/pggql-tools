#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Shared helpers for pggql-tools production-simulation scripts:
# logging, UTC timestamps, SHA-256 calculation, JSON receipt emission,
# and container runtime detection (Apple `container` CLI vs `docker`).

set -euo pipefail
trap '' PIPE

# A Bastion tunnel may keep its local socket open after a guest reboot.
PRODSIM_SSH_LIVENESS=(-o BatchMode=yes -o ServerAliveInterval=5 -o ServerAliveCountMax=3)

PRODSIM_SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PRODSIM_DIR="$(cd "${PRODSIM_SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${PRODSIM_DIR}/.." && pwd)"

BIN_DIR="${BIN_DIR:-${REPO_ROOT}/bin}"
PGGQL_TOOLS_BIN="${PGGQL_TOOLS_BIN:-${BIN_DIR}/pggql-tools}"
PGGQL_SIM_BIN="${PGGQL_SIM_BIN:-${BIN_DIR}/pggql-sim}"
RESULTS_ROOT="${RESULTS_ROOT:-${PRODSIM_DIR}/results}"
WORK_ROOT="${WORK_ROOT:-${RESULTS_ROOT}/.work}"

PRODSIM_SEED="${PRODSIM_SEED:-20260829}"
PGGQL_PG18_IMAGE="${PGGQL_PG18_IMAGE:-rioriost/pggql:1.0.0-pg18}"
PGGQL_PG19_IMAGE="${PGGQL_PG19_IMAGE:-rioriost/pggql:1.0.0-pg19}"
AGE_IMAGE="${AGE_IMAGE:-apache/age:release_PG18_1.8.0}"
NEO4J44_IMAGE="${NEO4J44_IMAGE:-neo4j:4.4.48}"
NEO4J526_IMAGE="${NEO4J526_IMAGE:-neo4j:5.26-community}"

utc_now() {
    date -u +"%Y-%m-%dT%H:%M:%SZ"
}

epoch_ms() {
    if command -v python3 >/dev/null 2>&1; then
        python3 -c 'import time; print(int(time.time() * 1000))'
    else
        echo "$(( $(date -u +%s) * 1000 ))"
    fi
}

log_info() {
    printf '[%s] [INFO]  %s\n' "$(utc_now)" "$*" >&2 || true
}

log_warn() {
    printf '[%s] [WARN]  %s\n' "$(utc_now)" "$*" >&2 || true
}

log_error() {
    printf '[%s] [ERROR] %s\n' "$(utc_now)" "$*" >&2 || true
}

log_step() {
    printf '\n[%s] ==> %s\n' "$(utc_now)" "$*" >&2 || true
}

die() {
    log_error "$*"
    exit 1
}

sha256_file() {
    local file_path="$1"
    if [ ! -f "$file_path" ]; then
        die "sha256_file: file not found: ${file_path}"
    fi
    if command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$file_path" | awk '{print $1}'
    elif command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$file_path" | awk '{print $1}'
    elif command -v openssl >/dev/null 2>&1; then
        openssl dgst -sha256 "$file_path" | awk '{print $NF}'
    else
        die "No SHA-256 utility found (need shasum, sha256sum, or openssl)"
    fi
}

sha256_string() {
    local input="$1"
    if command -v shasum >/dev/null 2>&1; then
        printf '%s' "$input" | shasum -a 256 | awk '{print $1}'
    elif command -v sha256sum >/dev/null 2>&1; then
        printf '%s' "$input" | sha256sum | awk '{print $1}'
    elif command -v openssl >/dev/null 2>&1; then
        printf '%s' "$input" | openssl dgst -sha256 | awk '{print $NF}'
    else
        die "No SHA-256 utility found"
    fi
}

# Detect container runtime: prefers explicit CONTAINER_RUNTIME / CONTAINER,
# then Apple `container` CLI (when available and active), then `docker`.
detect_container_runtime() {
    if [ -n "${CONTAINER_RUNTIME:-}" ]; then
        printf '%s\n' "$CONTAINER_RUNTIME"
        return 0
    fi
    if [ -n "${CONTAINER:-}" ]; then
        printf '%s\n' "$CONTAINER"
        return 0
    fi
    if command -v container >/dev/null 2>&1; then
        if container ls >/dev/null 2>&1 || container system status >/dev/null 2>&1; then
            printf 'container\n'
            return 0
        fi
    fi
    if command -v docker >/dev/null 2>&1; then
        printf 'docker\n'
        return 0
    fi
    if command -v container >/dev/null 2>&1; then
        printf 'container\n'
        return 0
    fi
    die "Neither Apple 'container' CLI nor 'docker' CLI was found in PATH"
}

container_rm_force() {
    local runtime="$1"
    local name="$2"
    if [ "$runtime" = "container" ]; then
        container stop "$name" >/dev/null 2>&1 || true
        container rm "$name" >/dev/null 2>&1 || container delete "$name" >/dev/null 2>&1 || true
    else
        "$runtime" rm -f "$name" >/dev/null 2>&1 || true
    fi
}

container_exec() {
    local runtime="$1"
    local name="$2"
    shift 2
    "$runtime" exec "$name" "$@"
}

container_restart() {
    local runtime="$1"
    local name="$2"
    if [ "$runtime" = "container" ]; then
        container stop "$name" >/dev/null 2>&1 || true
        container start "$name" >/dev/null 2>&1
    else
        "$runtime" restart -t 60 "$name" >/dev/null
    fi
}

start_postgres_container() {
    local runtime="$1"
    local name="$2"
    local image="$3"
    local host_port="$4"
    local data_dir="${5:-}"
    local timing_args=(-c wal_compression=zstd -c track_io_timing=on -c track_wal_io_timing=on)

    container_rm_force "$runtime" "$name"

    if [ "$runtime" = "container" ]; then
        container run -d \
            --name "$name" \
            -e POSTGRES_USER=postgres \
            -e POSTGRES_PASSWORD=postgres \
            -e POSTGRES_DB=postgres \
            -p "127.0.0.1:${host_port}:5432" \
            "$image" postgres "${timing_args[@]}" >/dev/null
    else
        local vol_args=()
        if [ -n "$data_dir" ]; then
            mkdir -p "$data_dir"
            vol_args=(-v "${data_dir}:/var/lib/postgresql/data")
        fi
        "$runtime" run -d \
            --name "$name" \
            -e POSTGRES_USER=postgres \
            -e POSTGRES_PASSWORD=postgres \
            -e POSTGRES_DB=postgres \
            -p "127.0.0.1:${host_port}:5432" \
            "${vol_args[@]+"${vol_args[@]}"}" \
            "$image" \
            postgres "${timing_args[@]}" \
            -c shared_preload_libraries=pg_gql \
            -c max_wal_size=8GB \
            -c checkpoint_timeout=15min \
            -c synchronous_commit=on >/dev/null 2>&1 || \
        "$runtime" run -d \
            --name "$name" \
            -e POSTGRES_USER=postgres \
            -e POSTGRES_PASSWORD=postgres \
            -e POSTGRES_DB=postgres \
            -p "127.0.0.1:${host_port}:5432" \
            "$image" postgres "${timing_args[@]}" >/dev/null
    fi
}

wait_for_postgres_ready() {
    local runtime="$1"
    local name="$2"
    local require_pggql="${3:-true}"
    local max_wait_secs="${4:-60}"

    local elapsed=0
    while [ "$elapsed" -lt "$max_wait_secs" ]; do
        if container_exec "$runtime" "$name" pg_isready -h 127.0.0.1 -U postgres -d postgres >/dev/null 2>&1; then
            if [ "$require_pggql" = "true" ]; then
                if container_exec "$runtime" "$name" psql -h 127.0.0.1 -U postgres -d postgres -v ON_ERROR_STOP=1 \
                    -c "CREATE EXTENSION IF NOT EXISTS pg_gql;" >/dev/null 2>&1; then
                    return 0
                fi
            elif container_exec "$runtime" "$name" psql -h 127.0.0.1 -U postgres -d postgres -v ON_ERROR_STOP=1 \
                -c "SELECT 1;" >/dev/null 2>&1; then
                return 0
            fi
        fi
        sleep 1
        elapsed=$((elapsed + 1))
    done
    log_error "Timed out waiting for PostgreSQL container '${name}' after ${max_wait_secs}s"
    return 1
}

pod_resource_group() {
    local pod="$1"
    case "$pod" in
        pod-a) printf 'rg-pggql-sim-pod-a-jpe\n' ;;
        pod-b) printf 'rg-pggql-sim-pod-b-eus2\n' ;;
        pod-c) printf 'rg-pggql-sim-pod-c-wus2\n' ;;
        *) die "Unknown pod '${pod}' (expected pod-a, pod-b, or pod-c)" ;;
    esac
}

pod_location() {
    local pod="$1"
    case "$pod" in
        pod-a) printf 'japaneast\n' ;;
        pod-b) printf 'eastus2\n' ;;
        pod-c) printf 'westus2\n' ;;
        *) die "Unknown pod '${pod}' (expected pod-a, pod-b, or pod-c)" ;;
    esac
}

pod_param_file() {
    local pod="$1"
    case "$pod" in
        pod-a) printf '%s/infra/parameters/pod-a-japaneast.json\n' "$PRODSIM_DIR" ;;
        pod-b) printf '%s/infra/parameters/pod-b-eastus2.json\n' "$PRODSIM_DIR" ;;
        pod-c) printf '%s/infra/parameters/pod-c-westus2.json\n' "$PRODSIM_DIR" ;;
        *) die "Unknown pod '${pod}' (expected pod-a, pod-b, or pod-c)" ;;
    esac
}

pod_default_sources() {
    local pod="$1"
    case "$pod" in
        pod-a) printf 'csv neo4j44 neo4j526\n' ;;
        pod-b) printf 'postgres age\n' ;;
        pod-c) printf 'cosmos gremlin\n' ;;
        *) die "Unknown pod '${pod}' (expected pod-a, pod-b, or pod-c)" ;;
    esac
}

scale_expected_counts() {
    local scale="$1"
    case "$scale" in
        tiny) printf '160 400\n' ;;
        P0|p0) printf '100000 358000\n' ;;
        P1|p1) printf '1600000 4000000\n' ;;
        P2|p2) printf '16000000 40000000\n' ;;
        P3|p3) printf '160000000 400000000\n' ;;
        *) die "Unknown scale '${scale}' (expected tiny, P0, P1, P2, or P3)" ;;
    esac
}

ensure_binaries_built() {
    if [ -x "$PGGQL_TOOLS_BIN" ] && [ -x "$PGGQL_SIM_BIN" ] && [ "${FORCE_REBUILD:-false}" != "true" ]; then
        log_info "Using existing binaries ${PGGQL_TOOLS_BIN} and ${PGGQL_SIM_BIN}"
        return 0
    fi
    mkdir -p "$BIN_DIR"
    log_info "Building ${PGGQL_TOOLS_BIN} from ./cmd/pggql-tools"
    (cd "$REPO_ROOT" && CGO_ENABLED=0 go build -trimpath -o "$PGGQL_TOOLS_BIN" ./cmd/pggql-tools)

    if [ -d "${REPO_ROOT}/cmd/pggql-sim" ]; then
        log_info "Building ${PGGQL_SIM_BIN} from ./cmd/pggql-sim"
        (cd "$REPO_ROOT" && CGO_ENABLED=0 go build -trimpath -o "$PGGQL_SIM_BIN" ./cmd/pggql-sim)
    elif [ -d "${PRODSIM_DIR}/cmd/pggql-sim" ]; then
        log_info "Building ${PGGQL_SIM_BIN} from ./production-simulation/cmd/pggql-sim"
        (cd "$REPO_ROOT" && CGO_ENABLED=0 go build -trimpath -o "$PGGQL_SIM_BIN" ./production-simulation/cmd/pggql-sim)
    elif [ ! -x "$PGGQL_SIM_BIN" ]; then
        die "pggql-sim source directory not found at ./cmd/pggql-sim"
    fi
}

# Wrapper for `pggql-sim fixturegen`.
pggql_sim_fixturegen() {
    local scale="$1"
    local seed="$2"
    local out_dir="$3"
    local shards=4
    if [ "$scale" = p3 ] || [ "$scale" = P3 ]; then shards=8; fi

    mkdir -p "$out_dir"
    "$PGGQL_SIM_BIN" fixturegen --scale "$scale" --seed "$seed" --shards "$shards" --out "$out_dir"
}

# Wrapper for `pggql-sim seed` to populate postgres, age, neo4j, or cosmos sources.
pggql_sim_seed() {
    local source_kind="$1"
    local fixture_dir="$2"
    local dsn_or_uri="$3"
    local extra_arg="${4:-}"

    local args=(seed --source "$source_kind" --fixture-dir "$fixture_dir")
    case "$source_kind" in
        postgres|age)
            args+=(--dsn "$dsn_or_uri")
            if [ "$source_kind" = "age" ] && [ -n "$extra_arg" ]; then
                args+=(--graph "$extra_arg")
            fi
            ;;
        neo4j44|neo4j526|neo4j)
            args+=(--uri "$dsn_or_uri")
            if [ -n "$extra_arg" ]; then
                args+=(--auth "$extra_arg")
            fi
            ;;
        cosmos|gremlin)
            args+=(--endpoint "$dsn_or_uri")
            if [ -n "$extra_arg" ]; then
                args+=(--database "$extra_arg")
            fi
            if [ "$source_kind" = "cosmos" ] && [ -n "${COSMOS_NOSQL_CONTAINERS:-}" ]; then
                args+=(--container "$COSMOS_NOSQL_CONTAINERS")
            elif [ "$source_kind" = "gremlin" ] && [ -n "${COSMOS_GREMLIN_CONTAINERS:-}" ]; then
                args+=(--container "$COSMOS_GREMLIN_CONTAINERS")
            fi
            if [ -n "${COSMOS_SEED_WORKERS:-}" ]; then
                args+=(--workers "$COSMOS_SEED_WORKERS")
            fi
            ;;
        *)
            die "Unsupported source kind '${source_kind}' for pggql_sim_seed"
            ;;
    esac
    "$PGGQL_SIM_BIN" "${args[@]}"
}

start_run() {
    if [ -z "${PRODSIM_RUN_ID:-}" ]; then
        [ "${1:-}" != cloud ] || die "Set PRODSIM_RUN_ID for all pods in the campaign"
        PRODSIM_RUN_ID="$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
    fi
    [[ "$PRODSIM_RUN_ID" =~ ^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$ ]] || die "Invalid run ID"
    export PRODSIM_RUN_ID RESULTS_ROOT PGGQL_SIM_BIN PGGQL_TOOLS_BIN
    RUN_ROOT="$RESULTS_ROOT/runs/$PRODSIM_RUN_ID"
    log_info "Run $PRODSIM_RUN_ID"
}

write_json_receipt() {
    mkdir -p "$(dirname "$1")"
    python3 - "$1" "$2" <<'PY'
import json, sys, hashlib, os
doc = json.loads(sys.argv[2])
doc["runId"] = os.environ["PRODSIM_RUN_ID"]
doc["receiptSHA256"] = hashlib.sha256(json.dumps(doc, sort_keys=True, separators=(",",":")).encode()).hexdigest()
with open(sys.argv[1], "x") as f:
    json.dump(doc, f, indent=2)
PY
}
