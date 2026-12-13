# SPDX-License-Identifier: MIT

FROM --platform=$BUILDPLATFORM golang:1.24-bookworm AS builder

ARG TARGETOS=linux
ARG TARGETARCH
ARG PGGQL_TOOLS_VERSION=1.0.0-rc3
ARG VCS_REF=unknown
ARG BUILD_DATE=unknown

ENV GOTOOLCHAIN=auto

WORKDIR /build
COPY go.mod go.sum LICENSE NOTICE ./
COPY cmd/ cmd/
COPY internal/ internal/

RUN CGO_ENABLED=0 GOOS="${TARGETOS}" GOARCH="${TARGETARCH:-$(go env GOARCH)}" go build \
        -trimpath \
        -ldflags="-s -w -X main.Version=${PGGQL_TOOLS_VERSION} -X main.Commit=${VCS_REF} -X main.BuildDate=${BUILD_DATE}" \
        -o /install/usr/local/bin/pggql-tools \
        ./cmd/pggql-tools \
    && install -Dm644 LICENSE /install/usr/local/share/doc/pggql-tools/LICENSE \
    && install -Dm644 NOTICE /install/usr/local/share/doc/pggql-tools/NOTICE

FROM debian:bookworm-slim AS runtime

ARG PGGQL_TOOLS_VERSION=1.0.0-rc3
ARG VCS_REF=unknown
ARG BUILD_DATE=unknown

LABEL org.opencontainers.image.title="pggql-tools" \
      org.opencontainers.image.description="Offline, batch-first, resumable graph migration and verification CLI for PostgreSQL pggql" \
      org.opencontainers.image.source="https://github.com/rioriost/pggql-tools" \
      org.opencontainers.image.url="https://github.com/rioriost/pggql-tools" \
      org.opencontainers.image.version="${PGGQL_TOOLS_VERSION}" \
      org.opencontainers.image.revision="${VCS_REF}" \
      org.opencontainers.image.licenses="MIT"

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd -g 10001 pggql \
    && useradd -u 10001 -g pggql -d /work -m -s /usr/sbin/nologin pggql

COPY --from=builder /install/ /

USER pggql
WORKDIR /work

ENTRYPOINT ["pggql-tools"]
CMD ["--help"]
