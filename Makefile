.PHONY: run test test-mysql clean-mysql build build-chatbot build-gate-mcp coverage coverage-go coverage-chatbot coverage-web coverage-e2e

GOCACHE ?= /tmp/agentflow-gocache
# Use the local toolchain; go.mod requires go >= 1.26.11.

run:
	GOCACHE=$(GOCACHE) go run ./cmd/agentflow

test:
	GOCACHE=$(GOCACHE) go test -p=16 ./... -count=1 -timeout=4m

# coverage runs the same gates as CI. Needs web/native-chat
# (make build-chatbot). COVERAGE_P lowers Go package parallelism on small hosts.
COVERAGE_P ?= 4

coverage: coverage-go coverage-chatbot coverage-web

coverage-go:
	GOCACHE=$(GOCACHE) GO_TEST_P=$(COVERAGE_P) bash scripts/coverage-go.sh --min 85

coverage-chatbot:
	[ -d chatbot/node_modules/vitest ] || npm --prefix chatbot ci --include=dev --no-audit --no-fund
	npm --prefix chatbot run coverage

coverage-web:
	[ -d webtest/node_modules/c8 ] || npm --prefix webtest ci --include=dev --no-audit --no-fund
	npm --prefix webtest run coverage

# coverage-e2e runs e2e/local.sh all against a throwaway platform and reports
# route coverage plus web/ unit+browser coverage. Not part of CI.
coverage-e2e:
	bash e2e/coverage/report.sh

# test-mysql runs the gorm integration tests against a throwaway local MySQL
# container. It never touches any externally configured database: the DSN is
# bound to 127.0.0.1 and the container is removed afterwards.
MYSQL_CONTAINER ?= agentflow-test-mysql
MYSQL_PORT ?= 33306
MYSQL_TEST_DB ?= agentflow_it
MYSQL_IMAGE ?= mysql:8.0

test-mysql:
	@docker rm -f $(MYSQL_CONTAINER) >/dev/null 2>&1 || true
	docker run -d --name $(MYSQL_CONTAINER) -p 127.0.0.1:$(MYSQL_PORT):3306 \
		-e MYSQL_ROOT_PASSWORD=root -e MYSQL_DATABASE=$(MYSQL_TEST_DB) $(MYSQL_IMAGE)
	@echo "waiting for MySQL to become ready..."
	@until docker exec $(MYSQL_CONTAINER) mysqladmin ping -uroot -proot --silent >/dev/null 2>&1; do sleep 1; done
	@until docker exec $(MYSQL_CONTAINER) mysql -uroot -proot -e "SELECT 1" >/dev/null 2>&1; do sleep 1; done
	@sleep 3
	AGENTFLOW_TEST_MYSQL_DSN="root:root@tcp(127.0.0.1:$(MYSQL_PORT))/$(MYSQL_TEST_DB)" \
		GOCACHE=$(GOCACHE) go test -p=1 ./internal/repo/ -count=1 -timeout=180s
	$(MAKE) clean-mysql

clean-mysql:
	-@docker rm -f $(MYSQL_CONTAINER) >/dev/null 2>&1 || true

build: build-chatbot mantis-execution-web
	mkdir -p bin
	GOCACHE=$(GOCACHE) go build -o bin/agentflow ./cmd/agentflow
	GOCACHE=$(GOCACHE) go build -o bin/agentflow-mcp ./cmd/agentflow-mcp
	GOCACHE=$(GOCACHE) go build -o bin/agentflow-runner ./cmd/agentflow-runner
	$(MAKE) build-gate-mcp

build-chatbot:
	bash scripts/build-chatbot.sh

build-gate-mcp:
	mkdir -p bin
	CGO_ENABLED=0 GOOS=darwin GOARCH=amd64 GOCACHE=$(GOCACHE) go build -o bin/agentflow-gate-mcp-darwin-amd64 ./cmd/agentflow-gate-mcp
	CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 GOCACHE=$(GOCACHE) go build -o bin/agentflow-gate-mcp-darwin-arm64 ./cmd/agentflow-gate-mcp
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOCACHE=$(GOCACHE) go build -o bin/agentflow-gate-mcp-linux-amd64 ./cmd/agentflow-gate-mcp
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 GOCACHE=$(GOCACHE) go build -o bin/agentflow-gate-mcp-linux-arm64 ./cmd/agentflow-gate-mcp

# Standalone Mantis build and database lifecycle. LoopForge targets above keep
# using the upstream build and deployment paths.
MANTIS_OUT ?= $(CURDIR)/bin/mantis
MANTIS_DB ?= $(MANTIS_OUT)/data/mantis.db
MANTIS_DB_DRIVER ?= sqlite
MANTIS_DB_FLAGS = -driver "$(MANTIS_DB_DRIVER)" $(if $(filter sqlite,$(MANTIS_DB_DRIVER)),-db "$(MANTIS_DB)")
MANTIS_BACKUP_DIR ?=
MANTIS_RESTORE_DIR ?=
MANTIS_SCYLLADB_TENANT ?=
MANTIS_SCYLLADB_BACKUP_OPERATION ?=
MANTIS_LISTEN ?= 127.0.0.1:7420
MANTIS_SERVE_FLAGS ?=
MANTIS_TAURI_FLAGS ?= $(if $(filter Darwin,$(shell uname -s)),--bundles app,)

.PHONY: mantis-hub mantis-web-deps mantis-web mantis-build mantis-package mantis-package-desktop \
        mantis-install mantis-db-init mantis-db-upgrade mantis-db-status mantis-db-backup mantis-db-restore \
        mantis-storage-contract mantis-run mantis-execution-web

mantis-hub:
	mkdir -p "$(MANTIS_OUT)"
	out="$$(cd "$(MANTIS_OUT)" && pwd)" && cd mantis && go build -trimpath -o "$$out/mantis-hub" ./cmd/mantis-hub

mantis-web-deps:
	npm --prefix packages/mantis-sdk ci --no-audit --no-fund
	npm --prefix packages/mantis-sdk run build
	npm --prefix mantis/web ci --no-audit --no-fund

mantis-web: mantis-web-deps
	npm --prefix mantis/web run build

mantis-execution-web: mantis-web-deps
	npm --prefix mantis/web run build:execution

mantis-build: mantis-hub mantis-web

# Produce a standalone package with file contents and modes portable across macOS and Linux.
mantis-package: mantis-build
	@set -eu; out="$$(cd "$(MANTIS_OUT)" && pwd)"; \
		stage="$$(mktemp -d "$$out/package.XXXXXX")"; \
		trap 'rm -rf -- "$$stage"' EXIT; \
		cp "$(MANTIS_OUT)/mantis-hub" mantis/README.md mantis/database-operations.md LICENSE LICENSE.loopforge LICENSES.md THIRD_PARTY_NOTICES.md "$$stage/"; \
		mkdir -p "$$stage/packages/mantis-sdk" "$$stage/deploy/postgres" "$$stage/web"; \
		cp packages/mantis-sdk/LOOPFORGE-LICENSE.txt "$$stage/packages/mantis-sdk/"; \
		cp mantis/deploy/postgres/roles.sql "$$stage/deploy/postgres/"; \
		cp -R mantis/web/dist/. "$$stage/web/"; \
		COPYFILE_DISABLE=1 tar --no-xattrs --no-acls -C "$$stage" -czf "$$stage/mantis-hub.tar.gz" mantis-hub web README.md database-operations.md LICENSE LICENSE.loopforge LICENSES.md THIRD_PARTY_NOTICES.md packages deploy; \
		mv "$$stage/mantis-hub.tar.gz" "$(MANTIS_OUT)/mantis-hub.tar.gz"
	@printf '%s\n' "$(MANTIS_OUT)/mantis-hub.tar.gz"

mantis-package-desktop: mantis-web-deps
	APPLE_SIGNING_IDENTITY="$${APPLE_SIGNING_IDENTITY:--}" npm --prefix mantis/web run desktop -- build $(MANTIS_TAURI_FLAGS)

mantis-install: mantis-build mantis-db-init

mantis-db-init: mantis-hub
	if [ "$(MANTIS_DB_DRIVER)" = "sqlite" ]; then mkdir -p "$$(dirname "$(MANTIS_DB)")"; fi
	"$(MANTIS_OUT)/mantis-hub" init $(MANTIS_DB_FLAGS)

mantis-db-upgrade: mantis-hub
	if [ "$(MANTIS_DB_DRIVER)" = "sqlite" ]; then test -f "$(MANTIS_DB)"; fi
	"$(MANTIS_OUT)/mantis-hub" init $(MANTIS_DB_FLAGS)

mantis-db-status: mantis-hub
	"$(MANTIS_OUT)/mantis-hub" db-status $(MANTIS_DB_FLAGS)

mantis-db-backup: mantis-hub
	"$(MANTIS_OUT)/mantis-hub" db-backup $(MANTIS_DB_FLAGS) -out "$(MANTIS_BACKUP_DIR)" $(if $(filter scylladb,$(MANTIS_DB_DRIVER)),-tenant "$(MANTIS_SCYLLADB_TENANT)" -operation "$(MANTIS_SCYLLADB_BACKUP_OPERATION)")

mantis-db-restore: mantis-hub
	"$(MANTIS_OUT)/mantis-hub" db-restore -driver "$(MANTIS_DB_DRIVER)" -backup "$(MANTIS_BACKUP_DIR)" $(if $(filter scylladb,$(MANTIS_DB_DRIVER)),-tenant "$(MANTIS_SCYLLADB_TENANT)",$(if $(filter-out mongodb,$(MANTIS_DB_DRIVER)),-out "$(MANTIS_RESTORE_DIR)"))

mantis-storage-contract: mantis-hub
	node e2e/mantis/storage-contract.mjs "$(MANTIS_OUT)/mantis-hub"

mantis-run: mantis-build
	if [ "$(MANTIS_DB_DRIVER)" = "sqlite" ]; then mkdir -p "$$(dirname "$(MANTIS_DB)")"; fi
	"$(MANTIS_OUT)/mantis-hub" serve $(MANTIS_DB_FLAGS) -listen "$(MANTIS_LISTEN)" -web-dir mantis/web/dist $(MANTIS_SERVE_FLAGS)
