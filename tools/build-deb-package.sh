#!/bin/sh
# SPDX-License-Identifier: MIT
#
# Build a Debian binary package (pggql-tools_<version>-1_<arch>.deb)
# using the builder stage of Dockerfile.
#
# Usage:
#   CONTAINER=docker sh tools/build-deb-package.sh [version] [output-dir] [arch-list]

set -eu

CONTAINER="${CONTAINER:-docker}"
RAW_VERSION="${1:-1.0.0}"
OUT_DIR="${2:-.}"
ARCH_LIST="${3:-}"

CLEAN_VERSION=$(printf '%s' "$RAW_VERSION" | sed 's/^pggql-tools-//; s/^v//')
# Debian orders '~' before the corresponding stable version. Convert only
# the separator, leaving any hyphens within the pre-release identifier intact.
DEB_VERSION=$(printf '%s' "$CLEAN_VERSION" | sed 's/-/~/')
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
    -e "CLEAN_VERSION=${CLEAN_VERSION}" \
    -e "DEB_VERSION=${DEB_VERSION}" \
    -e "VCS_REF=${VCS_REF}" \
    -e "BUILD_DATE=${BUILD_DATE}" \
    -e "ARCH_LIST=${ARCH_LIST}" \
    "pggql-tools-deb-builder:${CLEAN_VERSION}" \
    sh -ceu '
        HOST_ARCH=$(dpkg --print-architecture)
        TARGETS="${ARCH_LIST:-$HOST_ARCH}"
        PKG_NAME="pggql-tools"
        LDFLAGS="-s -w -X main.Version=${CLEAN_VERSION} -X main.Commit=${VCS_REF} -X main.BuildDate=${BUILD_DATE}"

        for ARCH in $TARGETS; do
            STAGE="/build/stage/${PKG_NAME}_${DEB_VERSION}-1_${ARCH}"
            rm -rf "$STAGE"
            mkdir -p "$STAGE/DEBIAN" "$STAGE/usr/local/bin" "$STAGE/usr/local/share/doc/pggql-tools"
            cp -a /install/usr/local/share/doc/pggql-tools/* "$STAGE/usr/local/share/doc/pggql-tools/"

            if [ "$ARCH" = "$HOST_ARCH" ]; then
                cp -a /install/usr/local/bin/pggql-tools "$STAGE/usr/local/bin/pggql-tools"
            else
                CGO_ENABLED=0 GOOS=linux GOARCH="$ARCH" go build \
                    -trimpath \
                    -ldflags="$LDFLAGS" \
                    -o "$STAGE/usr/local/bin/pggql-tools" \
                    ./cmd/pggql-tools
            fi
            chmod 0755 "$STAGE/usr/local/bin/pggql-tools"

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
 Apache AGE, Neo4j 4.4+ & 5.x, and Azure Cosmos DB (NoSQL JSON Pointer & Gremlin
 with Microsoft Entra ID RBAC) into PostgreSQL pggql (pg_gql) with 3-tier
 equivalence verification.
EOF

            dpkg-deb --build --root-owner-group "$STAGE" "/out/${PKG_NAME}_${DEB_VERSION}-1_${ARCH}.deb"
            ls -lh "/out/${PKG_NAME}_${DEB_VERSION}-1_${ARCH}.deb"
        done
    '
