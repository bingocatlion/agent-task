.PHONY: run test test-mysql clean-mysql build build-chatbot build-gate-mcp coverage coverage-go coverage-chatbot coverage-web coverage-e2e

GOCACHE ?= /tmp/agentflow-gocache
# Use the local toolchain; go.mod requires go >= 1.26.12.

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
MANTIS_EXECUTION_SQLITE_PATH ?= $(MANTIS_OUT)/data/execution.sqlite
MANTIS_EXECUTION_DB_DRIVER ?= sqlite
# MongoDB uses MANTIS_EXECUTION_MONGODB_DATABASE and separate runtime and migration URIs.
MANTIS_EXECUTION_DB_FLAGS = -db-driver "$(MANTIS_EXECUTION_DB_DRIVER)" $(if $(filter sqlite,$(MANTIS_EXECUTION_DB_DRIVER)),-sqlite-path "$(MANTIS_EXECUTION_SQLITE_PATH)")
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

.PHONY: mantis-execution mantis-execution-db-status mantis-execution-db-init mantis-execution-db-upgrade mantis-execution-db-upgrade-scylladb-issue-dispatch
.PHONY: mantis-execution-db-upgrade-scylladb-business-domains mantis-execution-db-upgrade-scylladb-business-domain-assignments
.PHONY: mantis-execution-db-upgrade-scylladb-business-report-project-catalog mantis-execution-db-upgrade-scylladb-business-report-issue-catalog
.PHONY: mantis-execution-db-upgrade-scylladb-business-report-run-catalog
.PHONY: mantis-execution-db-upgrade-scylladb-native-mr-tracker
.PHONY: mantis-execution-db-upgrade-scylladb-run-family
.PHONY: mantis-execution-db-upgrade-scylladb-insight-sources mantis-execution-db-upgrade-scylladb-insight-execution-write mantis-execution-db-upgrade-scylladb-insight-source-history mantis-execution-db-upgrade-scylladb-insight-project-history mantis-execution-db-upgrade-scylladb-insight-management mantis-execution-db-upgrade-scylladb-native-mr-observations mantis-execution-db-upgrade-scylladb-native-mr-discovery
mantis-execution:
	mkdir -p "$(MANTIS_OUT)"
	go build -trimpath -o "$(MANTIS_OUT)/mantis-execution" ./cmd/agentflow

mantis-execution-db-status: mantis-execution
	"$(MANTIS_OUT)/mantis-execution" $(MANTIS_EXECUTION_DB_FLAGS) -db-action status

mantis-execution-db-init: mantis-execution
	@if [ "$(MANTIS_EXECUTION_DB_DRIVER)" = sqlite ]; then umask 077; mkdir -p "$$(dirname "$(MANTIS_EXECUTION_SQLITE_PATH)")"; fi
	"$(MANTIS_OUT)/mantis-execution" $(MANTIS_EXECUTION_DB_FLAGS) -db-action init

mantis-execution-db-upgrade: mantis-execution
	"$(MANTIS_OUT)/mantis-execution" $(MANTIS_EXECUTION_DB_FLAGS) -db-action upgrade

mantis-execution-db-upgrade-scylladb-issue-dispatch: mantis-execution
	"$(MANTIS_OUT)/mantis-execution" -db-driver scylladb -db-action upgrade-scylladb-issue-dispatch

mantis-execution-db-upgrade-scylladb-business-domains: mantis-execution
	"$(MANTIS_OUT)/mantis-execution" -db-driver scylladb -db-action upgrade-scylladb-business-domains

mantis-execution-db-upgrade-scylladb-business-domain-assignments: mantis-execution
	"$(MANTIS_OUT)/mantis-execution" -db-driver scylladb -db-action upgrade-scylladb-business-domain-assignments

mantis-execution-db-upgrade-scylladb-business-report-project-catalog: mantis-execution
	"$(MANTIS_OUT)/mantis-execution" -db-driver scylladb -db-action upgrade-scylladb-business-report-project-catalog

mantis-execution-db-upgrade-scylladb-business-report-issue-catalog: mantis-execution
	"$(MANTIS_OUT)/mantis-execution" -db-driver scylladb -db-action upgrade-scylladb-business-report-issue-catalog

mantis-execution-db-upgrade-scylladb-insight-sources: mantis-execution
	"$(MANTIS_OUT)/mantis-execution" -db-driver scylladb -db-action upgrade-scylladb-insight-sources

mantis-execution-db-upgrade-scylladb-insight-execution-write: mantis-execution
	"$(MANTIS_OUT)/mantis-execution" -db-driver scylladb -db-action upgrade-scylladb-insight-execution-write

mantis-execution-db-upgrade-scylladb-insight-source-history: mantis-execution
	"$(MANTIS_OUT)/mantis-execution" -db-driver scylladb -db-action upgrade-scylladb-insight-source-history

mantis-execution-db-upgrade-scylladb-insight-project-history: mantis-execution
	"$(MANTIS_OUT)/mantis-execution" -db-driver scylladb -db-action upgrade-scylladb-insight-project-history

mantis-execution-db-upgrade-scylladb-insight-management: mantis-execution
	"$(MANTIS_OUT)/mantis-execution" -db-driver scylladb -db-action upgrade-scylladb-insight-management

mantis-execution-db-upgrade-scylladb-native-mr-observations: mantis-execution
	"$(MANTIS_OUT)/mantis-execution" -db-driver scylladb -db-action upgrade-scylladb-native-mr-observations

mantis-execution-db-upgrade-scylladb-native-mr-discovery: mantis-execution
	"$(MANTIS_OUT)/mantis-execution" -db-driver scylladb -db-action upgrade-scylladb-native-mr-discovery

mantis-execution-db-upgrade-scylladb-business-report-run-catalog: mantis-execution
	"$(MANTIS_OUT)/mantis-execution" -db-driver scylladb -db-action upgrade-scylladb-business-report-run-catalog

mantis-execution-db-upgrade-scylladb-native-mr-tracker: mantis-execution
	"$(MANTIS_OUT)/mantis-execution" -db-driver scylladb -db-action upgrade-scylladb-native-mr-tracker

mantis-execution-db-upgrade-scylladb-run-family: mantis-execution
	"$(MANTIS_OUT)/mantis-execution" -db-driver scylladb -db-action upgrade-scylladb-run-family

.PHONY: mantis-execution-db-reverse-stage mantis-execution-db-reverse-verify
export MANTIS_EXECUTION_REVERSE_PROJECT_ID MANTIS_EXECUTION_REVERSE_FORWARD_BATCH_ID
export MANTIS_EXECUTION_REVERSE_FORWARD_SOURCE_SHA256 MANTIS_EXECUTION_REVERSE_POSTGRES_RUNTIME_ROLE
export MANTIS_EXECUTION_REVERSE_SOURCE_SHA256 MANTIS_EXECUTION_REVERSE_CANDIDATE_SERVER_UUID
export MANTIS_EXECUTION_REVERSE_CANDIDATE_DATABASE MANTIS_EXECUTION_REVERSE_CANDIDATE_WRITER_ACCOUNT
export MANTIS_EXECUTION_REVERSE_CANDIDATE_READER_ACCOUNT

# Keep the receipt alone on stdout. DSNs are supplied by the operation environment.
mantis-execution-db-reverse-stage mantis-execution-db-reverse-verify:
	@$(MAKE) --no-print-directory mantis-execution >&2
	@"$(MANTIS_OUT)/mantis-execution" -db-driver postgres -db-action "$(patsubst mantis-execution-db-%,migration-%,$@)" \
		-db-project "$$MANTIS_EXECUTION_REVERSE_PROJECT_ID" \
		-db-migration-batch "$$MANTIS_EXECUTION_REVERSE_FORWARD_BATCH_ID" \
		-db-migration-source-sha256 "$$MANTIS_EXECUTION_REVERSE_FORWARD_SOURCE_SHA256" \
		-db-cutover-runtime-role "$$MANTIS_EXECUTION_REVERSE_POSTGRES_RUNTIME_ROLE" \
		-db-reverse-source-sha256 "$$MANTIS_EXECUTION_REVERSE_SOURCE_SHA256" \
		-db-reverse-candidate-server-uuid "$$MANTIS_EXECUTION_REVERSE_CANDIDATE_SERVER_UUID" \
		-db-reverse-candidate-database "$$MANTIS_EXECUTION_REVERSE_CANDIDATE_DATABASE" \
		-db-reverse-candidate-writer-account "$$MANTIS_EXECUTION_REVERSE_CANDIDATE_WRITER_ACCOUNT" \
		-db-reverse-candidate-reader-account "$$MANTIS_EXECUTION_REVERSE_CANDIDATE_READER_ACCOUNT"

.PHONY: mantis-execution-db-mongodb-plan mantis-execution-db-mongodb-identity \
        mantis-execution-db-mongodb-stage mantis-execution-db-mongodb-verify \
        mantis-execution-db-mongodb-reverse-candidate-init
export MANTIS_EXECUTION_MONGODB_OFFLINE_PROJECT_ID MANTIS_EXECUTION_MONGODB_OFFLINE_BATCH_ID
export MANTIS_EXECUTION_MONGODB_OFFLINE_SOURCE_SHA256 MANTIS_EXECUTION_MONGODB_OFFLINE_SOURCE_IDENTITY_SHA256
export MANTIS_EXECUTION_MONGODB_OFFLINE_CANDIDATE_DATABASE MANTIS_EXECUTION_MONGODB_OFFLINE_JOURNAL_DATABASE
export MANTIS_EXECUTION_MONGODB_OFFLINE_CANDIDATE_IDENTITY_SHA256 MANTIS_EXECUTION_MONGODB_OFFLINE_ADMIN_ACCOUNT
export MANTIS_EXECUTION_MONGODB_OFFLINE_STAGE_ACCOUNT MANTIS_EXECUTION_MONGODB_OFFLINE_READER_ACCOUNT
export MANTIS_EXECUTION_MONGODB_REVERSE_MYSQL_SERVER_UUID MANTIS_EXECUTION_MONGODB_REVERSE_MYSQL_DATABASE

mantis-execution-db-mongodb-reverse-candidate-init:
	@$(MAKE) --no-print-directory mantis-execution >&2
	@"$(MANTIS_OUT)/mantis-execution" -db-driver mongodb -db-action migration-mongodb-reverse-candidate-init \
		-db-mongodb-reverse-mysql-server-uuid "$$MANTIS_EXECUTION_MONGODB_REVERSE_MYSQL_SERVER_UUID" \
		-db-mongodb-reverse-mysql-database "$$MANTIS_EXECUTION_MONGODB_REVERSE_MYSQL_DATABASE"

# Each command writes one JSON receipt to stdout; credentials remain in its environment.
mantis-execution-db-mongodb-plan:
	@$(MAKE) --no-print-directory mantis-execution >&2
	@"$(MANTIS_OUT)/mantis-execution" -db-driver mysql -db-action migration-mongodb-plan \
		-db-project "$$MANTIS_EXECUTION_MONGODB_OFFLINE_PROJECT_ID"

mantis-execution-db-mongodb-identity:
	@$(MAKE) --no-print-directory mantis-execution >&2
	@"$(MANTIS_OUT)/mantis-execution" -db-driver mongodb -db-action migration-mongodb-identity \
		-db-mongodb-candidate-database "$$MANTIS_EXECUTION_MONGODB_OFFLINE_CANDIDATE_DATABASE" \
		-db-mongodb-journal-database "$$MANTIS_EXECUTION_MONGODB_OFFLINE_JOURNAL_DATABASE"

mantis-execution-db-mongodb-stage mantis-execution-db-mongodb-verify:
	@$(MAKE) --no-print-directory mantis-execution >&2
	@"$(MANTIS_OUT)/mantis-execution" -db-driver mongodb -db-action "$(patsubst mantis-execution-db-%,migration-%,$@)" \
		-db-project "$$MANTIS_EXECUTION_MONGODB_OFFLINE_PROJECT_ID" \
		-db-migration-batch "$$MANTIS_EXECUTION_MONGODB_OFFLINE_BATCH_ID" \
		-db-migration-source-sha256 "$$MANTIS_EXECUTION_MONGODB_OFFLINE_SOURCE_SHA256" \
		-db-mongodb-source-identity-sha256 "$$MANTIS_EXECUTION_MONGODB_OFFLINE_SOURCE_IDENTITY_SHA256" \
		-db-mongodb-candidate-database "$$MANTIS_EXECUTION_MONGODB_OFFLINE_CANDIDATE_DATABASE" \
		-db-mongodb-journal-database "$$MANTIS_EXECUTION_MONGODB_OFFLINE_JOURNAL_DATABASE" \
		-db-mongodb-candidate-identity-sha256 "$$MANTIS_EXECUTION_MONGODB_OFFLINE_CANDIDATE_IDENTITY_SHA256" \
		-db-mongodb-candidate-admin-account "$$MANTIS_EXECUTION_MONGODB_OFFLINE_ADMIN_ACCOUNT" \
		-db-mongodb-candidate-stage-account "$$MANTIS_EXECUTION_MONGODB_OFFLINE_STAGE_ACCOUNT" \
		-db-mongodb-candidate-reader-account "$$MANTIS_EXECUTION_MONGODB_OFFLINE_READER_ACCOUNT"

.PHONY: mantis-execution-db-scylladb-plan mantis-execution-db-scylladb-identity \
        mantis-execution-db-scylladb-stage mantis-execution-db-scylladb-verify mantis-execution-db-scylladb-binary
export MANTIS_EXECUTION_SCYLLADB_OFFLINE_PROJECT_ID MANTIS_EXECUTION_SCYLLADB_OFFLINE_BATCH_ID
export MANTIS_EXECUTION_SCYLLADB_OFFLINE_SOURCE_SHA256 MANTIS_EXECUTION_SCYLLADB_OFFLINE_SOURCE_IDENTITY_SHA256
export MANTIS_EXECUTION_SCYLLADB_OFFLINE_CANDIDATE_IDENTITY_SHA256 MANTIS_EXECUTION_SCYLLADB_OFFLINE_BINARY
export MANTIS_EXECUTION_SCYLLADB_OFFLINE_REPORT_HISTORY

# An existing native release binary can execute the same operator commands.
# Only the operation JSON goes to stdout. Supply credentials in the environment.
MANTIS_SCYLLADB_OFFLINE_COMMAND = "$${MANTIS_EXECUTION_SCYLLADB_OFFLINE_BINARY:-$(MANTIS_OUT)/mantis-execution}"
mantis-execution-db-scylladb-binary:
	@if [ -z "$$MANTIS_EXECUTION_SCYLLADB_OFFLINE_BINARY" ]; then \
		$(MAKE) --no-print-directory mantis-execution >&2; \
	elif [ ! -f "$$MANTIS_EXECUTION_SCYLLADB_OFFLINE_BINARY" ] || [ ! -x "$$MANTIS_EXECUTION_SCYLLADB_OFFLINE_BINARY" ]; then \
		echo "MANTIS_EXECUTION_SCYLLADB_OFFLINE_BINARY must name an executable file" >&2; exit 1; \
	fi

mantis-execution-db-scylladb-plan: mantis-execution-db-scylladb-binary
	@$(MANTIS_SCYLLADB_OFFLINE_COMMAND) -db-driver mysql -db-action migration-scylladb-plan \
		-db-project "$$MANTIS_EXECUTION_SCYLLADB_OFFLINE_PROJECT_ID" \
		$${MANTIS_EXECUTION_SCYLLADB_OFFLINE_REPORT_HISTORY:+-db-scylladb-report-history="$$MANTIS_EXECUTION_SCYLLADB_OFFLINE_REPORT_HISTORY"}

mantis-execution-db-scylladb-identity: mantis-execution-db-scylladb-binary
	@$(MANTIS_SCYLLADB_OFFLINE_COMMAND) -db-driver scylladb -db-action migration-scylladb-identity

mantis-execution-db-scylladb-stage mantis-execution-db-scylladb-verify: mantis-execution-db-scylladb-binary
	@$(MANTIS_SCYLLADB_OFFLINE_COMMAND) -db-driver scylladb -db-action "$(patsubst mantis-execution-db-%,migration-%,$@)" \
		-db-project "$$MANTIS_EXECUTION_SCYLLADB_OFFLINE_PROJECT_ID" \
		-db-migration-batch "$$MANTIS_EXECUTION_SCYLLADB_OFFLINE_BATCH_ID" \
		-db-migration-source-sha256 "$$MANTIS_EXECUTION_SCYLLADB_OFFLINE_SOURCE_SHA256" \
		-db-scylladb-source-identity-sha256 "$$MANTIS_EXECUTION_SCYLLADB_OFFLINE_SOURCE_IDENTITY_SHA256" \
		-db-scylladb-candidate-identity-sha256 "$$MANTIS_EXECUTION_SCYLLADB_OFFLINE_CANDIDATE_IDENTITY_SHA256" \
		$${MANTIS_EXECUTION_SCYLLADB_OFFLINE_REPORT_HISTORY:+-db-scylladb-report-history="$$MANTIS_EXECUTION_SCYLLADB_OFFLINE_REPORT_HISTORY"}

mantis-web-deps:
	npm --prefix packages/mantis-sdk ci --no-audit --no-fund
	npm --prefix packages/mantis-sdk run build
	npm --prefix mantis/web ci --no-audit --no-fund

mantis-web: mantis-web-deps
	npm --prefix mantis/web run build

mantis-execution-web: mantis-web-deps
	npm --prefix mantis/web run build:execution

.PHONY: mantis-portal mantis-portal-build mantis-team-package mantis-team-runtime
mantis-portal: mantis-web-deps
	npm --prefix mantis/web run build:portal
	$(MAKE) mantis-portal-build

mantis-portal-build:
	mkdir -p "$(MANTIS_OUT)"
	go build -trimpath -o "$(MANTIS_OUT)/mantis-portal" ./cmd/mantis-portal

mantis-team-runtime: mantis-execution-web build-chatbot
	$(MAKE) mantis-execution
	go build -trimpath -o "$(MANTIS_OUT)/mantis-runner" ./cmd/agentflow-runner
	go build -trimpath -o "$(MANTIS_OUT)/mantis-gate-mcp" ./cmd/agentflow-gate-mcp

# Reuse the web dependencies and checked sources prepared by the portal and execution builds.
mantis-team-package: mantis-hub mantis-portal mantis-team-runtime
	cd mantis/web && npm exec --no -- vite build --outDir "$(abspath $(MANTIS_OUT))/hub-web" --emptyOutDir
	node scripts/package-mantis-team.mjs "$(MANTIS_OUT)"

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
