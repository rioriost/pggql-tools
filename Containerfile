# SPDX-License-Identifier: MIT

FROM golang:1.24-bookworm

ENV GOTOOLCHAIN=auto

WORKDIR /workspace
COPY go.mod go.sum LICENSE NOTICE ./
COPY cmd/ cmd/
COPY internal/ internal/
COPY formal/ formal/
COPY spec/ spec/

CMD ["sh", "-ceu", "go vet ./... && go test -v ./..."]
