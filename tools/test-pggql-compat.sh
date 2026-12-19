#!/bin/sh
# SPDX-License-Identifier: MIT
# End-to-end compatibility test for pggql-tools against a live rioriost/pggql
# container (PostgreSQL 18 or 19).
#
# Usage:
#   CONTAINER=docker sh tools/test-pggql-compat.sh <pggql_image> [pg_port]

set -eu

PGGQL_IMAGE="${1:-docker.io/rioriost/pggql:pg18}"
PG_PORT="${2:-55432}"
CONTAINER_CLI="${CONTAINER:-docker}"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/pggql-compat.XXXXXX")"
CONTAINER_NAME="pggql-compat-${PG_PORT}-${WORK_DIR##*.}"
started=false
cleanup() {
    if [ "$started" = true ]; then
        "$CONTAINER_CLI" rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
    fi
    rm -rf "$WORK_DIR"
}
trap cleanup EXIT
trap 'exit 1' INT TERM

BIN_PATH="${PGGQL_TOOLS_BIN:-$WORK_DIR/pggql-tools}"
if [ -z "${PGGQL_TOOLS_BIN:-}" ]; then
    echo "==> Building pggql-tools from the current checkout"
    CGO_ENABLED=0 go build -trimpath -o "$BIN_PATH" ./cmd/pggql-tools
fi

echo "==> Starting pggql container (${PGGQL_IMAGE}) on loopback port ${PG_PORT}"
"$CONTAINER_CLI" run -d \
    --name "$CONTAINER_NAME" \
    -e POSTGRES_USER=postgres \
    -e POSTGRES_PASSWORD=postgres \
    -e POSTGRES_DB=postgres \
    -p "127.0.0.1:${PG_PORT}:5432" \
    "$PGGQL_IMAGE" postgres -c wal_compression=zstd >/dev/null
started=true

echo "==> Waiting for PostgreSQL + pggql readiness"
ready=0
for _ in $(seq 1 45); do
    if "$CONTAINER_CLI" exec "$CONTAINER_NAME" pg_isready -U postgres -d postgres >/dev/null 2>&1; then
        if "$CONTAINER_CLI" exec "$CONTAINER_NAME" psql -U postgres -d postgres -v ON_ERROR_STOP=1 \
            -c "CREATE EXTENSION IF NOT EXISTS pg_gql;" >/dev/null 2>&1; then
            ready=1
            break
        fi
    fi
    sleep 1
done

if [ "$ready" -ne 1 ]; then
    echo "ERROR: pggql container failed to become ready" >&2
    "$CONTAINER_CLI" logs "$CONTAINER_NAME" >&2 || true
    exit 1
fi

cat > "${WORK_DIR}/persons.csv" <<'EOF'
id,labels,name,age,external_id,balance,score,active
1,Person;Employee,Alice,30,9007199254740993,12345.6700,98.5,true
2,Person,Bob,-2147483648,4294967296,0.0001,-0.0,false
3,Person;Manager,Carol,42,1000000000000,-99999999999999999999.9999,100.0,true
EOF

cat > "${WORK_DIR}/knows.csv" <<'EOF'
edge_id,src_id,dst_id,since,weight
101,1,2,2020,0.75
102,2,3,2022,1.25
103,1,3,2024,2.50
EOF

cat > "${WORK_DIR}/job.yaml" <<EOF
apiVersion: pggql.tools/v1alpha1
source:
  kind: csv
  dataset: ci_compat_dataset
  snapshot: ci_compat_snap_01
  consistency: immutable
  csv:
    delimiter: ","
    nodes:
      - scope: Person
        path: ${WORK_DIR}/persons.csv
        keyColumn: id
        keyType: int64
        labelsColumn: labels
        labelsSeparator: ";"
        properties:
          name:
            column: name
            type: string
          age:
            column: age
            type: int64
          external_id:
            column: external_id
            type: int64
          balance:
            column: balance
            type: decimal
          score:
            column: score
            type: float64
          active:
            column: active
            type: bool
    edges:
      - scope: KNOWS
        path: ${WORK_DIR}/knows.csv
        keyColumn: edge_id
        keyType: int64
        fromScope: Person
        fromColumn: src_id
        fromKeyType: int64
        toScope: Person
        toColumn: dst_id
        toKeyType: int64
        label: KNOWS
        directed: true
        properties:
          since:
            column: since
            type: int64
          weight:
            column: weight
            type: decimal
target:
  dsnEnv: PGGQL_TARGET_DSN
  graph: compat_graph
  mode: create
  storage: native-typed-v3
mapping:
  unsupported: fail
  labels: deduplicate
limits:
  batchRows: 2
EOF

# Local password-only fixtures should not contact the host Kerberos realm.
export PGGSSENCMODE=disable
export PGGQL_TARGET_DSN="postgres://postgres:postgres@127.0.0.1:${PG_PORT}/postgres?sslmode=disable"

if [ "${PGGQL_CONTRACT_TESTS:-0}" = 1 ]; then
    # Run the transaction-scoped upgrade and tampering checks before load creates the ledger.
    PGGQL_TEST_LEDGER_DSN="$PGGQL_TARGET_DSN" go test -race -count=1 ./internal/ledger
fi

echo "==> 1. Running pggql-tools plan"
"$BIN_PATH" plan --config "${WORK_DIR}/job.yaml" --out "${WORK_DIR}/plan.json"

echo "==> 2. Running pggql-tools load"
"$BIN_PATH" load --plan "${WORK_DIR}/plan.json" --report "${WORK_DIR}/load.json"

echo "==> 3. Running pggql-tools status"
"$BIN_PATH" status --plan "${WORK_DIR}/plan.json"

echo "==> 4. Running pggql-tools resume (idempotency check)"
"$BIN_PATH" resume --plan "${WORK_DIR}/plan.json" --report "${WORK_DIR}/resume.json"

echo "==> 5. Running pggql-tools verify (Tier 1 + Tier 2 + Tier 3)"
"$BIN_PATH" verify --plan "${WORK_DIR}/plan.json" --report "${WORK_DIR}/verify.json"

echo "==> 6. Running pggql-tools publish"
"$BIN_PATH" publish --plan "${WORK_DIR}/plan.json" --report "${WORK_DIR}/publish.json"

echo "==> 7. Executing GQL queries inside pggql"
GQL_OUT=$("$CONTAINER_CLI" exec "$CONTAINER_NAME" psql -U postgres -d postgres -tA -v ON_ERROR_STOP=1 -c "
SELECT count(*) FROM gql.query(
  'compat_graph',
  'MATCH (p:Person)-[r:KNOWS]->(q:Person) RETURN p, r, q',
  '{}'::jsonb,
  1000000,
  60000
) AS q(p gql.typed_node_value, r gql.typed_edge_value, q gql.typed_node_value);
")
if [ "$GQL_OUT" != "3" ]; then
    echo "ERROR: expected 3 GQL matched rows, got: ${GQL_OUT}" >&2
    exit 1
fi

if [ "${PGGQL_CONTRACT_TESTS:-0}" = 1 ]; then
    python3 tools/test-migration-contract.py "$BIN_PATH"
    export PGGQL_TOOLS_BIN="$BIN_PATH" PGGQL_SIM_BIN="$WORK_DIR/pggql-sim"
    export PRODSIM_RUN_ID=ci RESULTS_ROOT="$WORK_DIR/results"
    export PRODSIM_TEST_WAVE="$RESULTS_ROOT/runs/ci/wave0"
    go build -o "$PGGQL_SIM_BIN" ./cmd/pggql-sim
    "$PGGQL_SIM_BIN" fixturegen --scale tiny --seed 20260829 --shards 4 --out "$WORK_DIR/tiny"
    case "$PGGQL_IMAGE" in *pg19*) pg=pg19 ;; *) pg=pg18 ;; esac
    python3 production-simulation/scripts/route.py --wave wave0 --pod local --source csv \
        --target "$pg" --scale tiny --fixture "$WORK_DIR/tiny"
    bash production-simulation/scripts/inject-fault.sh --scenario F1 --source csv \
        --target "$pg" --fixture-dir "$WORK_DIR/tiny"
    python3 -m unittest discover -s production-simulation/scripts
fi

echo "==> E2E compatibility check against ${PGGQL_IMAGE} succeeded!"
