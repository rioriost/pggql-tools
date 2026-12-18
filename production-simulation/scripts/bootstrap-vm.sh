#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# Bootstraps an Ubuntu 24.04 LTS Azure VM for pggql-tools production simulation:
#   1. Formats and mounts the Premium SSD v2 data disk at /data (XFS, noatime).
#   2. Installs Docker, PostgreSQL client, and Go binaries (pggql-tools, pggql-sim).
#   3. Starts the requested source (postgres, age, neo4j:4.4.48, neo4j:5.26.21)
#      or target (rioriost/pggql:1.0.0-pg18, rioriost/pggql:1.0.0-pg19)
#      containers with tuned memory and WAL parameters.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=production-simulation/scripts/common.sh
source "${SCRIPT_DIR}/common.sh"

usage() {
    cat <<'EOF'
Usage:
  bootstrap-vm.sh --role <source|target-pg18|target-pg19> [options]

Options:
  --role <source|target-pg18|target-pg19>  VM role in the Pod
  --service <name>                         Container service to start:
                                           postgres | age | neo4j44 | neo4j526 | pg18 | pg19
                                           (may be specified multiple times)
  --mount-point <path>                     Mount point for Premium SSD v2 (default: /data)
  --device <block-dev>                     Explicit block device for data disk (auto-detected if omitted)
  --skip-disk                              Skip block device formatting/mounting
  --skip-apt                               Skip apt package installation
  --shared-buffers <size>                  PostgreSQL shared_buffers (default: 16GB)
  --max-wal-size <size>                    PostgreSQL max_wal_size (default: 16GB)
  --neo4j-heap <size>                      Neo4j heap size (default: 16G)
  --neo4j-pagecache <size>                 Neo4j pagecache size (default: 32G)
EOF
}

ROLE="source"
SERVICES=()
MOUNT_POINT="/data"
DATA_DEVICE=""
SKIP_DISK="false"
SKIP_APT="false"
TOTAL_MEM_GIB="$(awk '/MemTotal/ {printf "%d", $2 / 1048576}' /proc/meminfo 2>/dev/null || echo 64)"
if [ "${TOTAL_MEM_GIB:-64}" -ge 200 ]; then
    DEFAULT_TARGET_SB="64GB"
    DEFAULT_SOURCE_SB="48GB"
    DEFAULT_WAL="96GB"
    DEFAULT_SHM="48g"
    DEFAULT_MAINT_MEM="12GB"
    DEFAULT_WORK_MEM="1GB"
    DEFAULT_NEO4J_HEAP="24G"
    DEFAULT_NEO4J_PC="72G"
else
    DEFAULT_TARGET_SB="16GB"
    DEFAULT_SOURCE_SB="16GB"
    DEFAULT_WAL="16GB"
    DEFAULT_SHM="16g"
    DEFAULT_MAINT_MEM="4GB"
    DEFAULT_WORK_MEM="256MB"
    DEFAULT_NEO4J_HEAP="16G"
    DEFAULT_NEO4J_PC="32G"
fi
if [ "$TOTAL_MEM_GIB" -lt 48 ]; then
    DEFAULT_TARGET_SB="8GB"
    DEFAULT_SOURCE_SB="4GB"
    DEFAULT_MAINT_MEM="1GB"
    DEFAULT_WORK_MEM="64MB"
    DEFAULT_NEO4J_HEAP="4G"
    DEFAULT_NEO4J_PC="6G"
elif [ "$TOTAL_MEM_GIB" -lt 128 ]; then
    DEFAULT_NEO4J_HEAP="8G"
    DEFAULT_NEO4J_PC="12G"
    DEFAULT_SOURCE_SB="8GB"
fi
PG_SHARED_BUFFERS="${PG_SHARED_BUFFERS:-}"
PG_MAX_WAL_SIZE="${PG_MAX_WAL_SIZE:-${DEFAULT_WAL}}"
PG_SHM_SIZE="${PG_SHM_SIZE:-${DEFAULT_SHM}}"
PG_MAINT_WORK_MEM="${PG_MAINT_WORK_MEM:-${DEFAULT_MAINT_MEM}}"
PG_WORK_MEM="${PG_WORK_MEM:-${DEFAULT_WORK_MEM}}"
NEO4J_HEAP="${NEO4J_HEAP:-${DEFAULT_NEO4J_HEAP}}"
NEO4J_PAGECACHE="${NEO4J_PAGECACHE:-${DEFAULT_NEO4J_PC}}"
NEO4J_PASSWORD="${NEO4J_PASSWORD:-password}"

while [ "$#" -gt 0 ]; do
    case "$1" in
        --role) ROLE="$2"; shift 2 ;;
        --service) SERVICES+=("$2"); shift 2 ;;
        --mount-point) MOUNT_POINT="$2"; shift 2 ;;
        --device) DATA_DEVICE="$2"; shift 2 ;;
        --skip-disk) SKIP_DISK="true"; shift 1 ;;
        --skip-apt) SKIP_APT="true"; shift 1 ;;
        --shared-buffers) PG_SHARED_BUFFERS="$2"; shift 2 ;;
        --max-wal-size) PG_MAX_WAL_SIZE="$2"; shift 2 ;;
        --neo4j-heap) NEO4J_HEAP="$2"; shift 2 ;;
        --neo4j-pagecache) NEO4J_PAGECACHE="$2"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) die "Unknown argument: $1" ;;
    esac
done

if [ "${#SERVICES[@]}" -eq 0 ]; then
    case "$ROLE" in
        target-pg18) SERVICES=("pg18") ;;
        target-pg19) SERVICES=("pg19") ;;
        source) SERVICES=("postgres") ;;
        *) die "Unknown --role '${ROLE}'" ;;
    esac
fi

if [ -z "$PG_SHARED_BUFFERS" ]; then
    if [ "$ROLE" = "source" ]; then
        PG_SHARED_BUFFERS="$DEFAULT_SOURCE_SB"
    else
        PG_SHARED_BUFFERS="$DEFAULT_TARGET_SB"
    fi
fi

SUDO=""
if [ "$(id -u)" -ne 0 ]; then
    SUDO="sudo"
fi

# 1. Install system packages (Docker, PostgreSQL client, XFS tools, Go toolchain if needed)
if [ "$SKIP_APT" != "true" ] && command -v apt-get >/dev/null 2>&1; then
    log_step "Installing Docker, PostgreSQL client, and XFS utilities via apt-get"
    $SUDO env DEBIAN_FRONTEND=noninteractive apt-get update -y -qq
    $SUDO env DEBIAN_FRONTEND=noninteractive apt-get install -y -qq \
        ca-certificates \
        curl \
        jq \
        xfsprogs \
        postgresql-client \
        docker.io
    $SUDO systemctl enable --now docker
    if [ -n "${SUDO_USER:-}" ]; then
        $SUDO usermod -aG docker "$SUDO_USER" || true
    elif [ -n "${USER:-}" ] && [ "$USER" != "root" ]; then
        $SUDO usermod -aG docker "$USER" || true
    fi
fi

# 2. Format and mount the Premium SSD v2 data disk at /data (XFS, noatime)
discover_data_device() {
    if [ -n "$DATA_DEVICE" ] && [ -b "$DATA_DEVICE" ]; then
        printf '%s\n' "$DATA_DEVICE"
        return 0
    fi
    if [ -b "/dev/disk/azure/scsi1/lun0" ]; then
        readlink -f "/dev/disk/azure/scsi1/lun0"
        return 0
    fi
    return 1
}

if [ "$SKIP_DISK" != "true" ]; then
    log_step "Formatting and mounting Premium SSD v2 data disk at ${MOUNT_POINT} (XFS, noatime)"
    if DEV_PATH="$(discover_data_device)"; then
        log_info "Detected Premium SSD v2 block device: ${DEV_PATH}"
        if ! $SUDO blkid "$DEV_PATH" | grep -q 'TYPE="xfs"'; then
            log_info "Creating XFS filesystem on ${DEV_PATH}"
            $SUDO mkfs.xfs -L pggql_data "$DEV_PATH"
        fi
        $SUDO mkdir -p "$MOUNT_POINT"
        if ! mountpoint -q "$MOUNT_POINT"; then
            $SUDO mount -t xfs -o noatime,nodiratime "$DEV_PATH" "$MOUNT_POINT"
        fi
        [ "$(findmnt -n -o UUID --mountpoint "$MOUNT_POINT")" = "$($SUDO blkid -s UUID -o value "$DEV_PATH")" ] \
            || die "Wrong data mount"
        $SUDO mkdir -p /etc/systemd/system/docker.service.d
        printf '[Unit]\nRequiresMountsFor=%s\nConditionPathIsMountPoint=%s\n' "$MOUNT_POINT" "$MOUNT_POINT" |
            $SUDO tee /etc/systemd/system/docker.service.d/pggql-data.conf >/dev/null
        $SUDO systemctl daemon-reload
        $SUDO xfs_growfs "$MOUNT_POINT" >/dev/null 2>&1 || true
        DISK_UUID="$($SUDO blkid -s UUID -o value "$DEV_PATH")"
        if [ -n "$DISK_UUID" ] && ! grep -q "$DISK_UUID" /etc/fstab 2>/dev/null; then
            printf 'UUID=%s %s xfs noatime,nodiratime,nofail 0 2\n' "$DISK_UUID" "$MOUNT_POINT" | $SUDO tee -a /etc/fstab >/dev/null
        fi
    else
        die "Azure data disk LUN 0 not found"
    fi
fi

$SUDO mkdir -p \
    "${MOUNT_POINT}/docker" \
    "${MOUNT_POINT}/fixtures" \
    "${MOUNT_POINT}/results" \
    "${MOUNT_POINT}/tmp" \
    "${MOUNT_POINT}/bin" \
    "${MOUNT_POINT}/pg-src" \
    "${MOUNT_POINT}/age-src" \
    "${MOUNT_POINT}/neo4j44" \
    "${MOUNT_POINT}/neo4j526" \
    "${MOUNT_POINT}/pg18-target" \
    "${MOUNT_POINT}/pg19-target"
OWNER_UID="${SUDO_UID:-$(id -u)}"
OWNER_GID="${SUDO_GID:-$(id -g)}"
$SUDO chown -R "${OWNER_UID}:${OWNER_GID}" \
    "${MOUNT_POINT}/fixtures" \
    "${MOUNT_POINT}/results" \
    "${MOUNT_POINT}/tmp" \
    "${MOUNT_POINT}/bin"
$SUDO chmod 1777 "${MOUNT_POINT}/tmp"
if [ -n "${SUDO_USER:-}" ] && command -v usermod >/dev/null 2>&1 && getent group docker >/dev/null 2>&1; then
    $SUDO usermod -aG docker "$SUDO_USER" || true
fi

# Relocate Docker data-root onto /data/docker if systemd docker is active
if [ -d "/etc/docker" ] && command -v systemctl >/dev/null 2>&1; then
    DAEMON_JSON="/etc/docker/daemon.json"
    if [ ! -f "$DAEMON_JSON" ] || ! grep -q "${MOUNT_POINT}/docker" "$DAEMON_JSON" 2>/dev/null; then
        printf '{\n  "data-root": "%s/docker"\n}\n' "$MOUNT_POINT" | $SUDO tee "$DAEMON_JSON" >/dev/null
        $SUDO systemctl restart docker || true
    fi
fi

# 3. Build and install Go binaries (pggql-tools, pggql-sim)
log_step "Building and installing pggql-tools and pggql-sim binaries"
ensure_binaries_built
cp -f "$PGGQL_TOOLS_BIN" "${MOUNT_POINT}/bin/pggql-tools"
if [ -x "$PGGQL_SIM_BIN" ]; then
    cp -f "$PGGQL_SIM_BIN" "${MOUNT_POINT}/bin/pggql-sim"
fi
if [ -d "/usr/local/bin" ]; then
    $SUDO install -m 0755 "$PGGQL_TOOLS_BIN" /usr/local/bin/pggql-tools
    if [ -x "$PGGQL_SIM_BIN" ]; then
        $SUDO install -m 0755 "$PGGQL_SIM_BIN" /usr/local/bin/pggql-sim
    fi
fi

RUNTIME="$(detect_container_runtime)"

# 4. Start requested source or target containers with tuned memory / WAL flags
start_service() {
    local svc="$1"
    case "$svc" in
        postgres)
            log_step "Starting relational PostgreSQL source container (sim-postgres-src) on port 5432"
            container_rm_force "$RUNTIME" "sim-postgres-src"
            "$RUNTIME" run -d \
                --name "sim-postgres-src" \
                --shm-size="$PG_SHM_SIZE" \
                --restart unless-stopped \
                -e POSTGRES_USER=postgres \
                -e POSTGRES_PASSWORD=postgres \
                -e POSTGRES_DB=sim_src \
                -e PGDATA=/var/lib/postgresql/data/pgdata \
                -p 5432:5432 \
                -v "${MOUNT_POINT}/pg-src:/var/lib/postgresql/data" \
                "$PGGQL_PG18_IMAGE" \
                postgres \
                -c shared_buffers="$PG_SHARED_BUFFERS" \
                -c max_wal_size="$PG_MAX_WAL_SIZE" \
                -c checkpoint_timeout=30min \
                -c checkpoint_completion_target=0.9 \
                -c maintenance_work_mem="$PG_MAINT_WORK_MEM" \
                -c work_mem="$PG_WORK_MEM" \
                -c wal_compression=zstd \
                -c synchronous_commit=on
            wait_for_postgres_ready "$RUNTIME" "sim-postgres-src" "false" 90
            container_exec "$RUNTIME" "sim-postgres-src" psql -U postgres -d postgres -tc \
                "SELECT 1 FROM pg_database WHERE datname = 'sim_src'" | grep -q 1 || \
                container_exec "$RUNTIME" "sim-postgres-src" psql -U postgres -d postgres -c "CREATE DATABASE sim_src;"
            ;;
        age)
            local age_port="${AGE_HOST_PORT:-5433}"
            local age_image="${AGE_IMAGE:-apache/age:release_PG18_1.8.0}"
            log_step "Starting Apache AGE source container (sim-age-src) on port ${age_port}"
            container_rm_force "$RUNTIME" "sim-age-src"
            "$RUNTIME" run -d \
                --name "sim-age-src" \
                --shm-size="$PG_SHM_SIZE" \
                --user root \
                --restart unless-stopped \
                -e POSTGRES_USER=postgres \
                -e POSTGRES_PASSWORD=postgres \
                -e POSTGRES_DB=sim_age \
                -e PGDATA=/var/lib/postgresql/data/pgdata \
                -p "${age_port}:5432" \
                -v "${MOUNT_POINT}/age-src:/var/lib/postgresql/data" \
                "$age_image" \
                docker-entrypoint.sh postgres \
                -c wal_compression=zstd \
                -c shared_preload_libraries=age \
                -c shared_buffers="$PG_SHARED_BUFFERS" \
                -c max_wal_size="$PG_MAX_WAL_SIZE" \
                -c checkpoint_timeout=30min \
                -c maintenance_work_mem="$PG_MAINT_WORK_MEM" \
                -c work_mem="$PG_WORK_MEM" \
                -c synchronous_commit=on
            wait_for_postgres_ready "$RUNTIME" "sim-age-src" "false" 90
            container_exec "$RUNTIME" "sim-age-src" psql -U postgres -d postgres -tc \
                "SELECT 1 FROM pg_database WHERE datname = 'sim_age'" | grep -q 1 || \
                container_exec "$RUNTIME" "sim-age-src" psql -U postgres -d postgres -c "CREATE DATABASE sim_age;"
            container_exec "$RUNTIME" "sim-age-src" psql -U postgres -d sim_age -v ON_ERROR_STOP=1 -c "
                CREATE EXTENSION IF NOT EXISTS age;
                LOAD 'age';
                SET search_path = ag_catalog, \"\$user\", public;
            "
            ;;
        neo4j44|neo4j:4.4.48)
            local bolt_port="${NEO4J44_BOLT_PORT:-7687}"
            local http_port="${NEO4J44_HTTP_PORT:-7474}"
            log_step "Starting Neo4j 4.4.48 source container (sim-neo4j44) on Bolt port ${bolt_port}"
            container_rm_force "$RUNTIME" "sim-neo4j44"
            "$RUNTIME" run -d \
                --name "sim-neo4j44" \
                --restart unless-stopped \
                -p "${http_port}:7474" \
                -p "${bolt_port}:7687" \
                -v "${MOUNT_POINT}/neo4j44:/data" \
                -e "NEO4J_AUTH=neo4j/${NEO4J_PASSWORD}" \
                -e "NEO4J_dbms_memory_heap_initial__size=${NEO4J_HEAP}" \
                -e "NEO4J_dbms_memory_heap_max__size=${NEO4J_HEAP}" \
                -e "NEO4J_dbms_memory_pagecache_size=${NEO4J_PAGECACHE}" \
                -e "NEO4J_dbms_tx__log_rotation_retention__policy=2 files" \
                "$NEO4J44_IMAGE"
            for _ in $(seq 1 90); do
                if "$RUNTIME" exec "sim-neo4j44" cypher-shell -u neo4j -p "${NEO4J_PASSWORD}" "RETURN 1;" >/dev/null 2>&1; then
                    break
                fi
                sleep 1
            done
            ;;
        neo4j526|neo4j:5.26.21|neo4j:5.26-community)
            local bolt_port="${NEO4J526_BOLT_PORT:-7688}"
            local http_port="${NEO4J526_HTTP_PORT:-7475}"
            log_step "Starting Neo4j 5.26 source container (sim-neo4j526) on Bolt port ${bolt_port}"
            container_rm_force "$RUNTIME" "sim-neo4j526"
            "$RUNTIME" run -d \
                --name "sim-neo4j526" \
                --restart unless-stopped \
                -p "${http_port}:7474" \
                -p "${bolt_port}:7687" \
                -v "${MOUNT_POINT}/neo4j526:/data" \
                -e "NEO4J_AUTH=neo4j/${NEO4J_PASSWORD}" \
                -e "NEO4J_server_memory_heap_initial__size=${NEO4J_HEAP}" \
                -e "NEO4J_server_memory_heap_max__size=${NEO4J_HEAP}" \
                -e "NEO4J_server_memory_pagecache_size=${NEO4J_PAGECACHE}" \
                -e "NEO4J_db_tx__log_rotation_retention__policy=2 files" \
                "$NEO4J526_IMAGE"
            for _ in $(seq 1 90); do
                if "$RUNTIME" exec "sim-neo4j526" cypher-shell -u neo4j -p "${NEO4J_PASSWORD}" "RETURN 1;" >/dev/null 2>&1; then
                    break
                fi
                sleep 1
            done
            ;;
        pg18|rioriost/pggql:1.0.0-pg18|rioriost/pggql:1.0.0-rc3-pg18)
            local pg18_port="${PG18_HOST_PORT:-5432}"
            log_step "Starting Target PostgreSQL 18 + pggql container (sim-target-pg18) on port ${pg18_port}"
            container_rm_force "$RUNTIME" "sim-target-pg18"
            "$RUNTIME" run -d \
                --name "sim-target-pg18" \
                --shm-size="$PG_SHM_SIZE" \
                --restart unless-stopped \
                -e POSTGRES_USER=postgres \
                -e POSTGRES_PASSWORD=postgres \
                -e POSTGRES_DB=postgres \
                -e PGDATA=/var/lib/postgresql/data/pgdata \
                -p "${pg18_port}:5432" \
                -v "${MOUNT_POINT}/pg18-target:/var/lib/postgresql/data" \
                "$PGGQL_PG18_IMAGE" \
                postgres \
                -c shared_preload_libraries=pg_gql \
                -c shared_buffers="$PG_SHARED_BUFFERS" \
                -c max_wal_size="$PG_MAX_WAL_SIZE" \
                -c min_wal_size=2GB \
                -c checkpoint_timeout=30min \
                -c checkpoint_completion_target=0.9 \
                -c maintenance_work_mem="$PG_MAINT_WORK_MEM" \
                -c work_mem="$PG_WORK_MEM" \
                -c wal_compression=zstd \
                -c track_io_timing=on \
                -c track_wal_io_timing=on \
                -c synchronous_commit=on
            wait_for_postgres_ready "$RUNTIME" "sim-target-pg18" "true" 90
            ;;
        pg19|rioriost/pggql:1.0.0-pg19|rioriost/pggql:1.0.0-rc3-pg19)
            local pg19_port="${PG19_HOST_PORT:-5432}"
            log_step "Starting Target PostgreSQL 19 + pggql container (sim-target-pg19) on port ${pg19_port}"
            container_rm_force "$RUNTIME" "sim-target-pg19"
            "$RUNTIME" run -d \
                --name "sim-target-pg19" \
                --shm-size="$PG_SHM_SIZE" \
                --restart unless-stopped \
                -e POSTGRES_USER=postgres \
                -e POSTGRES_PASSWORD=postgres \
                -e POSTGRES_DB=postgres \
                -e PGDATA=/var/lib/postgresql/data/pgdata \
                -p "${pg19_port}:5432" \
                -v "${MOUNT_POINT}/pg19-target:/var/lib/postgresql/data" \
                "$PGGQL_PG19_IMAGE" \
                postgres \
                -c shared_preload_libraries=pg_gql \
                -c shared_buffers="$PG_SHARED_BUFFERS" \
                -c max_wal_size="$PG_MAX_WAL_SIZE" \
                -c min_wal_size=2GB \
                -c checkpoint_timeout=30min \
                -c checkpoint_completion_target=0.9 \
                -c maintenance_work_mem="$PG_MAINT_WORK_MEM" \
                -c work_mem="$PG_WORK_MEM" \
                -c wal_compression=zstd \
                -c track_io_timing=on \
                -c track_wal_io_timing=on \
                -c synchronous_commit=on
            wait_for_postgres_ready "$RUNTIME" "sim-target-pg19" "true" 90
            ;;
        none)
            log_info "No container service requested (--service none)"
            ;;
        *)
            die "Unsupported service '${svc}' (expected postgres, age, neo4j44, neo4j526, pg18, pg19)"
            ;;
    esac
}

for svc in "${SERVICES[@]}"; do
    start_service "$svc"
done

log_info "VM bootstrap completed for role=${ROLE} services=${SERVICES[*]}"
