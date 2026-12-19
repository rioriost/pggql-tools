#!/bin/sh
# SPDX-License-Identifier: MIT
#
# One-line installer for pggql-tools.
#
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/rioriost/pggql-tools/main/tools/install.sh | sh
#   VERSION=1.0.0 INSTALL_DIR=$HOME/.local/bin sh tools/install.sh
#   USE_GO_INSTALL=1 sh tools/install.sh

set -eu

REPO="${REPO:-rioriost/pggql-tools}"
VERSION="${VERSION:-1.0.0}"
CLEAN_VERSION=$(printf '%s' "$VERSION" | sed 's/^pggql-tools-//; s/^v//')
case "$CLEAN_VERSION" in
    ''|*[!a-zA-Z0-9.-]*)
        echo "Error: invalid release version" >&2
        exit 1
        ;;
esac
TAG_VERSION="v${CLEAN_VERSION}"
USE_GO_INSTALL="${USE_GO_INSTALL:-0}"

if [ -z "${INSTALL_DIR:-}" ]; then
    if [ -w "/usr/local/bin" ]; then
        INSTALL_DIR="/usr/local/bin"
    else
        INSTALL_DIR="${HOME}/.local/bin"
    fi
fi

if [ "$USE_GO_INSTALL" = "1" ]; then
    if ! command -v go >/dev/null 2>&1; then
        echo "Error: USE_GO_INSTALL=1 requires Go to be installed." >&2
        exit 1
    fi
    mkdir -p "$INSTALL_DIR"
    echo "Installing pggql-tools (${TAG_VERSION}) via 'go install' to ${INSTALL_DIR}..."
    GOBIN="$INSTALL_DIR" CGO_ENABLED=0 go install \
        -trimpath \
        -ldflags="-s -w -X main.Version=${CLEAN_VERSION}" \
        "github.com/${REPO}/cmd/pggql-tools@${TAG_VERSION}"
    echo "Installed ${INSTALL_DIR}/pggql-tools"
    exit 0
fi

UNAME_S=$(uname -s | tr '[:upper:]' '[:lower:]')
case "$UNAME_S" in
    darwin*) OS="darwin" ;;
    linux*)  OS="linux" ;;
    *)
        echo "Unsupported OS: ${UNAME_S} (supported: darwin, linux)" >&2
        exit 1
        ;;
esac

UNAME_M=$(uname -m)
case "$UNAME_M" in
    x86_64|amd64)  ARCH="amd64" ;;
    arm64|aarch64) ARCH="arm64" ;;
    *)
        echo "Unsupported architecture: ${UNAME_M} (supported: amd64, arm64)" >&2
        exit 1
        ;;
esac

ARCHIVE="pggql-tools_${CLEAN_VERSION}_${OS}_${ARCH}.tar.gz"
BASE_URL="https://github.com/${REPO}/releases/download/${TAG_VERSION}"
ARCHIVE_URL="${BASE_URL}/${ARCHIVE}"
SUMS_URL="${BASE_URL}/SHA256SUMS"

STAGE_DIR=$(mktemp -d "${TMPDIR:-/tmp}/pggql-tools.XXXXXXXXXX")
trap 'rm -rf -- "$STAGE_DIR"' EXIT
trap 'exit 1' HUP INT TERM

download_file() {
    url=$1
    dest=$2
    if command -v curl >/dev/null 2>&1; then
        curl -fsSL "$url" -o "$dest"
    elif command -v wget >/dev/null 2>&1; then
        wget -qO "$dest" "$url"
    else
        echo "Error: curl or wget is required to download ${url}" >&2
        return 1
    fi
}

echo "Downloading ${ARCHIVE_URL}..."
if ! download_file "$ARCHIVE_URL" "${STAGE_DIR}/${ARCHIVE}"; then
    if command -v go >/dev/null 2>&1; then
        echo "Release archive unavailable; falling back to 'go install'..."
        mkdir -p "$INSTALL_DIR"
        GOBIN="$INSTALL_DIR" CGO_ENABLED=0 go install \
            -trimpath \
            -ldflags="-s -w -X main.Version=${CLEAN_VERSION}" \
            "github.com/${REPO}/cmd/pggql-tools@${TAG_VERSION}"
        echo "Installed ${INSTALL_DIR}/pggql-tools"
        exit 0
    fi
    echo "Error: failed to download ${ARCHIVE_URL}" >&2
    exit 1
fi

if ! download_file "$SUMS_URL" "${STAGE_DIR}/SHA256SUMS"; then
    echo "Error: could not download SHA256SUMS" >&2
    exit 1
fi
if ! expected_sum=$(awk -v f="$ARCHIVE" '
    $2 == f || $2 == ("*" f) {
        matches++
        if (NF != 2 || length($1) != 64 || $1 !~ /^[0-9a-fA-F]+$/) invalid = 1
        digest = tolower($1)
    }
    END {
        if (matches != 1 || invalid) exit 1
        print digest
    }
' "${STAGE_DIR}/SHA256SUMS"); then
    echo "Error: missing, duplicate or invalid checksum for ${ARCHIVE}" >&2
    exit 1
fi

# Preserve the hash utility's exit status, even if it prints partial output.
if command -v sha256sum >/dev/null 2>&1; then
    checksum=$(sha256sum < "${STAGE_DIR}/${ARCHIVE}")
elif command -v shasum >/dev/null 2>&1; then
    checksum=$(shasum -a 256 < "${STAGE_DIR}/${ARCHIVE}")
else
    echo "Error: sha256sum or shasum is required for archive installation" >&2
    exit 1
fi
actual_sum=${checksum%% *}
if [ "$actual_sum" != "$expected_sum" ]; then
    echo "Error: SHA-256 checksum mismatch for ${ARCHIVE}" >&2
    exit 1
fi
echo "Verified SHA-256 checksum: ${actual_sum}"

tar -xzf "${STAGE_DIR}/${ARCHIVE}" -C "$STAGE_DIR"
if [ ! -f "${STAGE_DIR}/pggql-tools" ] || [ -L "${STAGE_DIR}/pggql-tools" ]; then
    echo "Error: missing or invalid pggql-tools executable" >&2
    exit 1
fi
mkdir -p "$INSTALL_DIR"
install -m 0755 "${STAGE_DIR}/pggql-tools" "${INSTALL_DIR}/pggql-tools"
echo "Installed pggql-tools ${CLEAN_VERSION} to ${INSTALL_DIR}/pggql-tools"
