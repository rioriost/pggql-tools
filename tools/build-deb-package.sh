#!/bin/sh
# SPDX-License-Identifier: MIT
#
# Build a Debian binary package (pggql-tools_<version>-1_<arch>.deb)
# using the builder stage of Dockerfile.
#
# Usage:
#   CONTAINER=docker sh tools/build-deb-package.sh [version] [output-dir]

set -eu

CONTAINER="${CONTAINER:-docker}"
RAW_VERSION="${1:-1.0.0-rc3}"
OUT_DIR="${2:-.}"

CLEAN_VERSION=$(printf '%s' "$RAW_VERSION" | sed 's/^pggql-tools-//; s/^v//')
DEB_VERSION=$(printf '%s' "$CLEAN_VERSION" | sed 's/-rc/~rc/; s/-alpha/~alpha/; s/-beta/~beta/')
VCS_REF="${VCS_REF:-$(git rev-parse --short HEAD 2>/dev/null || printf 'unknown')}"
BUILD_DATE="${BUILD_DATE:-$(date -u +"%Y-%m-%dT%H:%M:%SZ")}"

mkdir -p "$OUT_DIR"
ABS_OUT_DIR=$(cd "$OUT_DIR" && pwd)

"$CONTAINER" build \
    --target builder \
    --build-arg "PGGQL_TOOLS_VERSION=${CLEAN_VERSION}" \
    --build-arg "VCS_REF=${VCS_REF}" \
    --build-arg "BUILD_DATE=${BUILD_DATE}" \
    -f Dockerfile \
    -t "pggql-tools-deb-builder:${CLEAN_VERSION}" .

"$CONTAINER" run --rm \
    -v "${ABS_OUT_DIR}:/out" \
    -e "DEB_VERSION=${DEB_VERSION}" \
    "pggql-tools-deb-builder:${CLEAN_VERSION}" \
    sh -ceu '
        ARCH=$(dpkg --print-architecture)
        PKG_NAME="pggql-tools"
        STAGE="/build/stage/${PKG_NAME}_${DEB_VERSION}-1_${ARCH}"
        rm -rf "$STAGE"
        mkdir -p "$STAGE/DEBIAN"
        cp -a /install/usr "$STAGE/"

        cat > "$STAGE/DEBIAN/control" <<EOF
Package: ${PKG_NAME}
Version: ${DEB_VERSION}-1
Section: database
Priority: optional
Architecture: ${ARCH}
Depends: ca-certificates
Maintainer: rioriost <https://github.com/rioriost/pggql-tools>
Homepage: https://github.com/rioriost/pggql-tools
Description: Offline, batch-first, resumable graph migration and verification CLI for PostgreSQL pggql
 pggql-tools migrates property graphs from CSV, PostgreSQL relational tables,
 Apache AGE, Neo4j 5, and Azure Cosmos DB (NoSQL JSON Pointer & Gremlin with
 Microsoft Entra ID RBAC) into PostgreSQL pggql (pg_gql) with 3-tier
 equivalence verification.
EOF

        dpkg-deb --build --root-owner-group "$STAGE" "/out/${PKG_NAME}_${DEB_VERSION}-1_${ARCH}.deb"
        ls -lh "/out/${PKG_NAME}_${DEB_VERSION}-1_${ARCH}.deb"
    '
