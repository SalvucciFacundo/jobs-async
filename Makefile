# jobs-async — build, test, run, and deploy automation.
#
# Required environment for run/migrate/integration-verify:
#   DATABASE_URL  PostgreSQL DSN (e.g. postgres://user:pass@localhost:5432/jobs)
#   REDIS_URL     Redis DSN (e.g. redis://localhost:6379/0)
# Optional:
#   LOG_LEVEL     debug|info|warn|error (default info)
#   JOB_WORKERS   worker pool size 1..64 (default 4)
#   MAX_RETRIES   retry budget for new jobs (default 5)
#   HTTP_ADDR     listen address (default :8080)

BINARY   := bin/jobs-async
VERSION  := $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS  := -X main.version=$(VERSION)

.PHONY: run build test test-race vet lint fmt migrate web-test web-build web-install docker-build integration-verify

## run: start the service against real Redis/PostgreSQL (env vars required).
run:
	go run ./cmd/jobs-async

## build: compile the binary with the injected version into bin/.
build:
	go build -ldflags "$(LDFLAGS)" -o $(BINARY) ./cmd/jobs-async

## test: run the unit suite (fakes only, no external services).
test:
	go test ./...

## test-race: run the unit suite with the race detector.
test-race:
	go test -race ./...

## vet: run go vet across the module.
vet:
	go vet ./...

## lint: run golangci-lint when installed, falling back to go vet.
## golangci-lint is not required for local development: .golangci.yml is
## checked in as the source of truth, and CI installs golangci-lint itself.
lint:
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run ./...; \
	else \
		echo "golangci-lint not found; falling back to go vet"; \
		go vet ./...; \
	fi

## fmt: format the whole tree with gofmt -s.
fmt:
	gofmt -s -w .

## migrate: apply migrations/001_create_jobs.sql to DATABASE_URL (requires psql).
migrate:
	@test -n "$$DATABASE_URL" || (echo "DATABASE_URL is required" >&2; exit 1)
	psql "$$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/001_create_jobs.sql

## web-test: run the dashboard unit tests.
web-test:
	@test -d web || (echo "web/ does not exist yet" >&2; exit 1)
	cd web && npm test

## web-install: install the dashboard dependencies.
web-install:
	@test -d web || (echo "web/ does not exist yet" >&2; exit 1)
	cd web && npm ci

## web-build: build the React dashboard into internal/web/dist (embedded in the binary).
web-build:
	@test -d web || (echo "web/ does not exist yet" >&2; exit 1)
	cd web && npm run build

## docker-build: build the service image (multi-stage, requires Docker).
docker-build:
	docker build -t jobs-async .

## integration-verify: manual end-to-end check against real services.
#
# Unit tests use in-memory fakes by default (decided in the proposal: "unit
# tests with fakes only"). No testcontainers are added. To verify against real
# Redis and PostgreSQL, start the services yourself — either with Docker:
#
#   docker run -d --name jobs-pg -e POSTGRES_PASSWORD=postgres -p 5432:5432 postgres:17
#   docker run -d --name jobs-redis -p 6379:6379 redis:7
#   make migrate DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres
#
# then run the service and exercise the flows:
#
#   DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres \
#   REDIS_URL=redis://localhost:6379/0 make run
#
# Enqueue via curl, watch retries/DLQ, check /healthz and /metrics, resize the
# pool, and restart mid-job to confirm recovery. Tagged integration tests
# (`//go:build integration`) can be added later behind the same env vars.
integration-verify:
	@test -n "$$DATABASE_URL" || (echo "DATABASE_URL is required" >&2; exit 1)
	@test -n "$$REDIS_URL" || (echo "REDIS_URL is required" >&2; exit 1)
	@echo "Services ready: DATABASE_URL and REDIS_URL are set."
	@echo "Run the service with: make run  (see the target comments above for the manual flow)"