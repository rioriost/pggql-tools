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
CONTAINER_NAME="pggql-compat-test-${PG_PORT}"
BIN_PATH="${PGGQL_TOOLS_BIN:-./bin/pggql-tools}"

if [ ! -x "$BIN_PATH" ]; then
    echo "==> Building pggql-tools binary at ${BIN_PATH}"
    mkdir -p "$(dirname "$BIN_PATH")"
    CGO_ENABLED=0 go build -trimpath -o "$BIN_PATH" ./cmd/pggql-tools
fi

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/pggql-compat.XXXXXX")"
cleanup() {
    "$CONTAINER_CLI" rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
    rm -rf "$WORK_DIR"
}
trap cleanup EXIT INT TERM

echo "==> Starting pggql container (${PGGQL_IMAGE}) on port ${PG_PORT}"
"$CONTAINER_CLI" rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
"$CONTAINER_CLI" run -d \
    --name "$CONTAINER_NAME" \
    -e POSTGRES_USER=postgres \
    -e POSTGRES_PASSWORD=postgres \
    -e POSTGRES_DB=postgres \
    -p "${PG_PORT}:5432" \
    "$PGGQL_IMAGE" >/dev/null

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
kind: MigrationJob
metadata:
  name: ci-pggql-compat
source:
  type: csv
  csv:
    delimiter: ","
    nodes:
      - scope: Person
        path: ${WORK_DIR}/persons.csv
        keyColumn: id
        keyType: int64
        labelsColumn: labels
        labelSeparator: ";"
        columns:
          name: string
          age: int64
          external_id: int64
          balance: decimal
          score: float64
          active: bool
    edges:
      - scope: KNOWS
        path: ${WORK_DIR}/knows.csv
        keyColumn: edge_id
        keyType: int64
        fromScope: Person
        fromColumn: src_id
        toScope: Person
        toColumn: dst_id
        label: KNOWS
        directed: true
        columns:
          since: int64
          weight: decimal
target:
  dsn: "postgres://postgres:postgres@127.0.0.1:${PG_PORT}/postgres?sslmode=disable"
  graph: compat_graph
  batchNodes: 2
  batchEdges: 2
options:
  deduplicateLabels: true
EOF

echo "==> 1. Running pggql-tools inspect"
"$BIN_PATH" inspect --config "${WORK_DIR}/job.yaml"

echo "==> 2. Running pggql-tools migrate --mode fresh"
"$BIN_PATH" migrate --config "${WORK_DIR}/job.yaml" --mode fresh

echo "==> 3. Running pggql-tools migrate --mode resume (idempotency check)"
"$BIN_PATH" migrate --config "${WORK_DIR}/job.yaml" --mode resume

echo "==> 4. Running pggql-tools verify (structural + statistical)"
"$BIN_PATH" verify --config "${WORK_DIR}/job.yaml" --level structural --level statistical

echo "==> 5. Executing GQL queries inside pggql"
GQL_OUT=$("$CONTAINER_CLI" exec "$CONTAINER_NAME" psql -U postgres -d postgres -tA -v ON_ERROR_STOP=1 -c "
SELECT count(*) FROM gql.execute(\$\$
  USE compat_graph
  MATCH (p:Person)-[r:KNOWS]->(q:Person)
  RETURN p.name, p.external_id, p.balance, r.since, q.name
\$\$);
")
if [ "$GQL_OUT" != "3" ]; then
    echo "ERROR: expected 3 GQL matched rows, got: ${GQL_OUT}" >&2
    exit 1
fi

echo "==> 6. Running pggql-tools clean"
"$BIN_PATH" clean --config "${WORK_DIR}/job.yaml"

echo "==> E2E compatibility check against ${PGGQL_IMAGE} succeeded!"
