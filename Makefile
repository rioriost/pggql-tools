# SPDX-License-Identifier: MIT

BINARY := bin/pggql-tools
CMD := ./cmd/pggql-tools
GO ?= go
LEAN ?= lean
CONTAINER ?= docker
IMAGE ?= rioriost/pggql-tools:latest
PREFIX ?= /usr/local
BINDIR ?= $(PREFIX)/bin

VERSION ?= 1.0.1
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || printf 'unknown')
BUILD_DATE ?= $(shell date -u +"%Y-%m-%dT%H:%M:%SZ")
LDFLAGS := -s -w -X main.Version=$(VERSION) -X main.Commit=$(COMMIT) -X main.BuildDate=$(BUILD_DATE)

.PHONY: test-tla all build install test vet test-formal docker-build docker-test package-deb clean

all: build

build:
	@mkdir -p $(dir $(BINARY))
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BINARY) $(CMD)

install: build
	install -d $(DESTDIR)$(BINDIR)
	install -m 0755 $(BINARY) $(DESTDIR)$(BINDIR)/pggql-tools

test:
	$(GO) test -race -v ./...

vet:
	$(GO) vet ./...

test-formal:
	@if grep -rnw 'sorry' formal/Migration.lean; then \
		echo "Error: 'sorry' axiom found in formal/Migration.lean" >&2; \
		exit 1; \
	fi
	$(LEAN) formal/Migration.lean

docker-build:
	$(CONTAINER) build \
		--build-arg PGGQL_TOOLS_VERSION="$(VERSION)" \
		--build-arg VCS_REF="$(COMMIT)" \
		--build-arg BUILD_DATE="$(BUILD_DATE)" \
		-f Dockerfile \
		-t "$(IMAGE)" .

docker-test: docker-build
	CONTAINER="$(CONTAINER)" sh tools/test-runtime-image.sh "$(IMAGE)"

package-deb:
	CONTAINER="$(CONTAINER)" sh tools/build-deb-package.sh "$(VERSION)" dist

clean:
	rm -rf bin/ dist/ coverage.out


test-tla:
	sh tools/test-tla.sh
