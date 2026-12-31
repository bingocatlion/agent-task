package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"agentflow/internal/config"
	"agentflow/internal/credcrypt"
	"agentflow/internal/engine"
	"agentflow/internal/executionstorage"
	"agentflow/internal/httpapi"
	"agentflow/internal/managedcli"
	"agentflow/internal/notification"
	"agentflow/internal/preview"
	"agentflow/internal/repo"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
	"github.com/gin-gonic/gin"
)

// loadDotEnv loads KEY=VALUE pairs from the first .env file found. Search
// order: the current working directory and up to three parents (so running
// from a subdirectory still finds the project root), then next to the
// executable. Existing environment variables take precedence and are never
// overwritten.
func loadDotEnv() {
	var candidates []string
	if cwd, err := os.Getwd(); err == nil {
		dir := cwd
		for i := 0; i < 4; i++ {
			candidates = append(candidates, filepath.Join(dir, ".env"))
			parent := filepath.Dir(dir)
			if parent == dir {
				break
			}
			dir = parent
		}
	}
	if exe, err := os.Executable(); err == nil {
		candidates = append(candidates, filepath.Join(filepath.Dir(exe), ".env"))
	}
	for _, p := range candidates {
		b, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(b), "\n") {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			line = strings.TrimPrefix(line, "export ")
			k, v, ok := strings.Cut(line, "=")
			if !ok {
				continue
			}
			k = strings.TrimSpace(k)
			v = strings.Trim(strings.TrimSpace(v), `"'`)
			if k != "" && os.Getenv(k) == "" {
				os.Setenv(k, v)
			}
		}
		return
	}
}

func main() {
	if runtime.RunMCPCallCLI(os.Args[1:]) {
		return
	}
	if runtime.RunGitHelperCLI(os.Args[1:]) {
		return
	}
	addr := flag.String("addr", "", "HTTP listen address; overrides AGENTFLOW_HTTP_PORT")
	workspaces := flag.String("workspaces", "", "sandbox workspace root")
	workerConcurrency := flag.Int("worker-concurrency", 8, "maximum concurrent node sandboxes for this worker")
	basicUser := flag.String("basic-user", "", "optional HTTP Basic Auth username")
	basicPass := flag.String("basic-pass", "", "optional HTTP Basic Auth password")
	mcpToken := flag.String("mcp-token", "", "MCP gateway bearer token (or set AGENTFLOW_MCP_TOKEN env)")
	tlsCert := flag.String("tls-cert", "", "optional TLS certificate path")
	tlsKey := flag.String("tls-key", "", "optional TLS private key path")
	mysqlDSN := flag.String("mysql-dsn", "", "MySQL DSN; overrides AGENTFLOW_MYSQL_DSN")
	dbDriver := flag.String("db-driver", "", "execution database driver: mysql, sqlite, postgres, mongodb (fixed Runner), or scylladb (native fixed Runner); overrides MANTIS_EXECUTION_DB_DRIVER")
	sqlitePath := flag.String("sqlite-path", "", "SQLite execution file; overrides MANTIS_EXECUTION_SQLITE_PATH")
	dbAction := flag.String("db-action", "", "execution database administration: status, init, upgrade, upgrade-scylladb-issue-dispatch, upgrade-scylladb-business-domains, upgrade-scylladb-business-domain-assignments, upgrade-scylladb-business-report-project-catalog, upgrade-scylladb-business-report-issue-catalog, upgrade-scylladb-insight-sources, upgrade-scylladb-insight-execution-write, upgrade-scylladb-insight-source-history, upgrade-scylladb-insight-project-history, upgrade-scylladb-insight-management, upgrade-scylladb-native-mr-observations, upgrade-scylladb-native-mr-discovery, upgrade-scylladb-business-report-run-catalog, upgrade-scylladb-native-mr-tracker, "+executionScyllaRunFamilyUpgrade+", "+executionScyllaPackedAdmissionUpgrade+", "+executionScyllaPackedAdmissionActivate+", "+executionScyllaCutoverBusinessReportPlan+", "+installScyllaCutoverBusinessDomains+", "+verifyScyllaCutoverBusinessDomains+", "+installScyllaCutoverBusinessScope+", "+verifyScyllaCutoverBusinessScope+", "+installScyllaCutoverInsight+", "+verifyScyllaCutoverInsight+", "+installScyllaCutoverNativeReport+", "+verifyScyllaCutoverNativeReport+", "+executionScyllaCutoverRunFamilyPlan+", "+installScyllaCutoverRunFamily+", "+verifyScyllaCutoverRunFamily+", "+planScyllaCutoverFamilyReturn+", "+archiveScyllaCutoverFamilyReturn+", "+verifyScyllaCutoverFamilyArchive+", "+planScyllaCutoverFamilyMySQL+", "+planScyllaCutoverOrdinaryMySQL+", "+verifyScyllaCutoverFamilyMySQLACL+", "+sealScyllaCutoverFamilyReturn+", "+verifyScyllaCutoverFamilyFence+", "+stageScyllaCutoverFamilyMySQL+", "+verifyScyllaCutoverFamilyMySQLStage+", "+abortScyllaCutoverFamilyMySQLStage+", "+applyScyllaCutoverFamilyRows+", "+verifyScyllaCutoverFamilyRows+", "+rollbackScyllaCutoverFamilyRows+", "+readScyllaCutoverFamilyMySQLRepo+", dispatch-migration-audit, migration-source-evidence, migration-plan, migration-stage, migration-verify, migration-prepare-activation, migration-activate, migration-abort, migration-reverse-plan, migration-reverse-stage, migration-reverse-verify, migration-reverse-authorize, migration-reverse-abort, migration-mongodb-plan, migration-mongodb-identity, migration-mongodb-stage, migration-mongodb-verify, migration-scylladb-plan, migration-scylladb-identity, migration-scylladb-stage, migration-scylladb-verify, migration-scylladb-reverse-seal, migration-scylladb-reverse-verify, migration-scylladb-reverse-plan")
	dbProject := flag.String("db-project", "", "exact source project ID for MySQL migration actions")
	dbMigrationBatch := flag.String("db-migration-batch", "", "explicit batch ID for staging, verification or cutover")
	dbMigrationSHA := flag.String("db-migration-source-sha256", "", "source SHA-256 from the exact migration plan")
	cutoverRuntimeRole := flag.String("db-cutover-runtime-role", "", "exact PostgreSQL runtime login for the migration cutover")
	dbReverseSHA := flag.String("db-reverse-source-sha256", "", "current PostgreSQL source SHA-256 from the exact migration-reverse-plan")
	dbReverseUUID := flag.String("db-reverse-candidate-server-uuid", "", "exact MySQL candidate server UUID")
	dbReverseDatabase := flag.String("db-reverse-candidate-database", "", "exact MySQL candidate database name")
	dbReverseWriter := flag.String("db-reverse-candidate-writer-account", "", "MySQL candidate staging account as returned by CURRENT_USER()")
	dbReverseReader := flag.String("db-reverse-candidate-reader-account", "", "MySQL candidate verification account as returned by CURRENT_USER()")
	dbReverseOperator := flag.String("db-reverse-candidate-handoff-account", "", "MySQL candidate handoff operator as returned by CURRENT_USER()")
	dbReverseRuntime := flag.String("db-reverse-candidate-runtime-account", "", "exact MySQL candidate runtime account to authorize")
	dbReverseVerifiedSHA := flag.String("db-reverse-verified-receipt-sha256", "", "SHA-256 of the exact migration-reverse-verify output including its trailing newline")
	mongoMigrationFlags := registerMySQLMongoMigrationFlags(flag.CommandLine)
	scyllaMigrationFlags := registerMySQLScyllaMigrationFlags(flag.CommandLine)
	roleFlag := flag.String("role", "", "process role: api, worker, or all (default all)")
	cliAction := flag.String("cli-action", "", "local managed CLI administration: status, update, or rollback; exits without starting services")
	cliProvider := flag.String("cli-provider", "", "managed CLI provider to roll back")
	cliTimeout := flag.Duration("cli-timeout", 80*time.Minute, "total managed CLI operation timeout")
	browserImage := flag.Bool("browser-image", false, "build or pull the agent browser sidecar image, print its name and exit")
	credentialAction := flag.String("credential-action", "", "Bot credential administration: status or reencrypt; exits without starting services")
	desktopSidecar := flag.Bool("desktop-sidecar", false, "serve on a private SQLite loopback listener and stop when stdin closes")
	flag.Parse()
	nativeFamilyWorker := loadMySQLNativeFamilyWorkerSettings()
	nativeFamilyAPI := loadMySQLNativeFamilyAPISettings()
	nativeFamily := nativeFamilyWorker.configured() || nativeFamilyAPI.configured()
	if nativeFamilyWorker.configured() && nativeFamilyAPI.configured() {
		log.Fatal("native family MySQL API and Worker require separate process settings")
	}
	if nativeFamily && (*desktopSidecar || *dbAction != "" || *browserImage ||
		*credentialAction != "" || *cliAction != "" || *cliProvider != "" || flag.NArg() != 0) {
		log.Fatal("native family MySQL Worker cannot start with administration or desktop options")
	}
	if err := validateMySQLScyllaCommandFlags(flag.CommandLine, *dbAction); err != nil {
		log.Fatal(err)
	}
	if isMySQLScyllaMigrationAction(*dbAction) {
		driver := executionSetting(*dbDriver, "MANTIS_EXECUTION_DB_DRIVER", "mysql")
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		err := writeMySQLScyllaMigration(ctx, driver, *dbAction, *dbProject, *dbMigrationBatch, *dbMigrationSHA, scyllaMigrationFlags, os.Stdout)
		cancel()
		if err != nil {
			log.Fatal(err)
		}
		return
	}
	mongoMigrationAction := isMySQLMongoMigrationAction(*dbAction)
	if err := validateMySQLMongoCommandFlags(flag.CommandLine, *dbAction); err != nil {
		log.Fatal(err)
	}
	reverseHandoffAction := isMigrationReverseHandoffAction(*dbAction)
	reverseCandidateAction := isMigrationReverseCandidateAction(*dbAction) || reverseHandoffAction
	reverseAction := reverseCandidateAction || *dbAction == migrationReversePlanAction
	if *dbProject != "" && *dbAction == "" {
		log.Fatal("-db-project requires a MySQL migration -db-action")
	}
	if (*dbMigrationBatch != "" || *dbMigrationSHA != "") && !isMySQLMigrationBatchAction(*dbAction) && !isMySQLMigrationCutoverAction(*dbAction) && !reverseAction && !mongoMigrationAction {
		log.Fatal("-db-migration-batch and -db-migration-source-sha256 require a migration batch, cutover or reverse migration action")
	}
	if *cutoverRuntimeRole != "" && !isMySQLMigrationCutoverAction(*dbAction) && !reverseAction {
		log.Fatal("-db-cutover-runtime-role requires a PostgreSQL migration cutover or reverse migration action")
	}
	familyMySQLAction := *dbAction == verifyScyllaCutoverFamilyMySQLACL || *dbAction == verifyScyllaCutoverExecutionMySQLACL ||
		isScyllaCutoverFamilyMySQLTargetAction(*dbAction)
	if !reverseCandidateAction && (*dbReverseSHA != "" || !familyMySQLAction &&
		(*dbReverseUUID != "" || *dbReverseDatabase != "" || *dbReverseWriter != "" || *dbReverseReader != "")) {
		log.Fatal("reverse candidate flags require a reverse migration or ScyllaDB family MySQL action")
	}
	if !reverseHandoffAction && (*dbReverseOperator != "" || *dbReverseRuntime != "" || *dbReverseVerifiedSHA != "") {
		log.Fatal("reverse handoff identity flags require migration-reverse-authorize or migration-reverse-abort")
	}
	if (isMySQLMigrationAction(*dbAction) || reverseAction || familyMySQLAction) && flag.NArg() != 0 {
		log.Fatalf("%s does not accept positional arguments", *dbAction)
	}
	if !*desktopSidecar && !mongoMigrationAction && !nativeFamily && !familyMySQLAction {
		loadDotEnv()
	}
	db := executionDatabase{
		driver:             executionSetting(*dbDriver, "MANTIS_EXECUTION_DB_DRIVER", "mysql"),
		sqlite:             executionSetting(*sqlitePath, "MANTIS_EXECUTION_SQLITE_PATH", ""),
		mysql:              strings.TrimSpace(*mysqlDSN),
		migrationProject:   *dbProject,
		migrationBatch:     *dbMigrationBatch,
		migrationSourceSHA: *dbMigrationSHA,
		postgres:           strings.TrimSpace(os.Getenv("MANTIS_EXECUTION_POSTGRES_DSN")),
		postgresMigration:  strings.TrimSpace(os.Getenv("MANTIS_EXECUTION_POSTGRES_MIGRATION_DSN")),
		postgresStaging:    strings.TrimSpace(os.Getenv("MANTIS_EXECUTION_POSTGRES_STAGING_DSN")),
		postgresCutover:    strings.TrimSpace(os.Getenv("MANTIS_EXECUTION_POSTGRES_CUTOVER_DSN")),
		postgresReverse:    strings.TrimSpace(os.Getenv("MANTIS_EXECUTION_POSTGRES_REVERSE_DSN")),
		cutoverRuntimeRole: *cutoverRuntimeRole,
		reverseSourceSHA:   *dbReverseSHA,
		reverseCandidate: executionstorage.MySQLReverseCandidate{
			ServerUUID:    *dbReverseUUID,
			Database:      *dbReverseDatabase,
			WriterAccount: *dbReverseWriter,
			ReaderAccount: *dbReverseReader,
		},
		mysqlReverseWriter:        strings.TrimSpace(os.Getenv(reverseMySQLWriterEnv)),
		mysqlReverseReader:        strings.TrimSpace(os.Getenv(reverseMySQLReaderEnv)),
		mysqlReverseSource:        strings.TrimSpace(os.Getenv(reverseMySQLSourceEnv)),
		mysqlReverseHandoff:       strings.TrimSpace(os.Getenv(reverseMySQLHandoffEnv)),
		reverseHandoffAccount:     *dbReverseOperator,
		reverseRuntimeAccount:     *dbReverseRuntime,
		reverseVerifiedReceiptSHA: *dbReverseVerifiedSHA,
		mysqlReverseRuntimeDSN:    strings.TrimSpace(os.Getenv("MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_DSN")),
		mysqlReverseRuntimeIntent: executionstorage.MySQLReverseRuntimeIntent{
			CandidateIdentitySHA256: strings.TrimSpace(os.Getenv("MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_CANDIDATE_SHA256")),
			AuthorizationSHA256:     strings.TrimSpace(os.Getenv("MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_AUTHORIZATION_SHA256")),
		},
		scyllaMySQLRuntime:    loadScyllaMySQLRuntimeSettings(),
		mongoOfflineMigration: *mongoMigrationFlags,
		mongoURI:              strings.TrimSpace(os.Getenv("MANTIS_EXECUTION_MONGODB_URI")),
		mongoMigrationURI:     strings.TrimSpace(os.Getenv("MANTIS_EXECUTION_MONGODB_MIGRATION_URI")),
		mongoDatabase:         strings.TrimSpace(os.Getenv("MANTIS_EXECUTION_MONGODB_DATABASE")),
	}
	if nativeFamily && (db.driver != "mysql" || db.mysql != "" || strings.TrimSpace(os.Getenv("AGENTFLOW_MYSQL_DSN")) != "" ||
		db.reverseRuntimeConfigured() || db.scyllaMySQLRuntime.configured() || db.mongoURI != "" ||
		db.mongoMigrationURI != "" || db.mongoDatabase != "" ||
		strings.TrimSpace(os.Getenv(mongoReverseMySQLCandidateAdminEnv)) != "") {
		log.Fatal("native family MySQL Worker requires a dedicated process with only its dedicated runtime and source settings")
	}
	if *desktopSidecar {
		if err := validateDesktopSidecar(db, *addr, *roleFlag, *tlsCert, *tlsKey); err != nil {
			log.Fatal(err)
		}
		forceDesktopEnvironment()
	}
	if *dbAction != "" {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		err := db.administer(ctx, *dbAction, os.Stdout)
		stop()
		if err != nil {
			log.Fatal(err)
		}
		return
	}
	if *browserImage {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		image, err := runtime.EnsureBrowserImage(ctx)
		stop()
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(image)
		return
	}
	if os.Getenv("AGENTFLOW_SESSION_SECRET") == "" && *cliAction == "" && *credentialAction == "" {
		log.Fatal("AGENTFLOW_SESSION_SECRET is required; generate with openssl rand -hex 32")
	}
	if os.Getenv("AGENTFLOW_AUTH_REQUIRED") == "" {
		os.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	}
	if *cliAction != "" || *cliProvider != "" {
		if flag.NArg() != 0 {
			log.Fatal("CLI administration does not accept positional arguments")
		}
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		err := runCLI(ctx, *cliAction, *cliProvider, *cliTimeout, os.Stdout)
		stop()
		if err != nil {
			log.Fatal(err)
		}
		return
	}
	if db.reverseRuntimeConfigured() && db.driver != "mysql" {
		log.Fatal("MySQL reverse runtime credentials require -db-driver mysql")
	}
	role, err := resolveRole(*roleFlag)
	if err != nil {
		log.Fatal(err)
	}
	if nativeFamilyWorker.configured() {
		if role != "worker" || *basicUser != "" || *basicPass != "" || *tlsCert != "" || *tlsKey != "" {
			log.Fatal("native family MySQL runtime requires a dedicated -role worker process")
		}
		if strings.TrimSpace(os.Getenv("AGENTFLOW_CONTROL_TOKEN")) == "" {
			log.Fatal("native family MySQL Worker requires AGENTFLOW_CONTROL_TOKEN")
		}
		if strings.TrimSpace(*addr) == "" {
			*addr = "127.0.0.1:8081"
		}
	}
	if nativeFamilyAPI.configured() {
		if role != "api" || *basicUser != "" || *basicPass != "" {
			log.Fatal("native family MySQL runtime requires a dedicated -role api process")
		}
		if strings.TrimSpace(os.Getenv("AGENTFLOW_CONTROL_TOKEN")) == "" {
			log.Fatal("native family MySQL API requires AGENTFLOW_CONTROL_TOKEN")
		}
		if err := os.Setenv("AGENTFLOW_AUTH_REQUIRED", "true"); err != nil {
			log.Fatal(err)
		}
		if strings.TrimSpace(*addr) == "" {
			*addr = "127.0.0.1:8080"
		}
		host, _, bindErr := net.SplitHostPort(strings.TrimSpace(*addr))
		if bindErr != nil || (*tlsCert == "") != (*tlsKey == "") || *tlsCert == "" && !net.ParseIP(host).IsLoopback() {
			log.Fatal("native family MySQL API requires a loopback listener or HTTP TLS certificate and key")
		}
	}
	historicalURI := strings.TrimSpace(os.Getenv(mongoHistoricalReportURIEnv))
	frozenInsightConfigured := strings.TrimSpace(os.Getenv(mongoHistoricalInsightReceiptEnv)) != "" ||
		strings.TrimSpace(os.Getenv(mongoHistoricalInsightSHAEnv)) != ""
	if os.Getenv(scyllaHistoricalReportReceiptEnv) != "" || os.Getenv(scyllaHistoricalReportSHAEnv) != "" {
		if db.driver != "scylladb" || role != "api" || *credentialAction != "" || *desktopSidecar || flag.NArg() != 0 ||
			*basicUser != "" || *basicPass != "" || *mysqlDSN != "" || historicalURI != "" || frozenInsightConfigured ||
			scyllaCutoverRuntimeConfigured() || scyllaRecommissionWorkerConfigured() {
			log.Fatal("ScyllaDB historical MR HTTP requires a dedicated read-only -role api process")
		}
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		err := runScyllaFrozenHistoricalReportAPI(ctx, *addr, *tlsCert, *tlsKey)
		stop()
		if err != nil {
			log.Fatal(err)
		}
		return
	}
	if historicalURI != "" || frozenInsightConfigured {
		if historicalURI == "" || db.driver != "mongodb" || role != "api" || *credentialAction != "" || *desktopSidecar || flag.NArg() != 0 ||
			*basicUser != "" || *basicPass != "" || db.mongoURI != "" ||
			strings.TrimSpace(os.Getenv(mongoHandoffRuntimeURIEnv)) != "" || stagedMongoReturnWorkerConfigured() {
			log.Fatal("historical MR HTTP requires a dedicated MongoDB -role api process with only its read-only URI")
		}
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		err := db.runMongoHistoricalReportAPI(ctx, historicalURI, *addr, *tlsCert, *tlsKey)
		stop()
		if err != nil {
			log.Fatal(err)
		}
		return
	}
	if *credentialAction == "" {
		db.mysqlReverseRuntimeIntent.ProcessRole = role
	}
	if db.scyllaMySQLRuntime.configured() {
		if *credentialAction != "" || *desktopSidecar || (role != "api" && role != "worker") {
			log.Fatal("ScyllaDB return runtime requires a dedicated MySQL API or Worker process")
		}
		db.scyllaMySQLRuntime.intent.ProcessRole = role
	}
	if db.driver == "scylladb" {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		if role == "worker" && *credentialAction == "" {
			err := runScyllaExecutionWorker(ctx, *workerConcurrency)
			stop()
			if err != nil {
				log.Fatal(err)
			}
			return
		}
		if role == "api" && *credentialAction == "" {
			err := runScyllaExecutionAPI(ctx, *addr, *basicUser, *basicPass, *tlsCert, *tlsKey)
			stop()
			if err != nil {
				log.Fatal(err)
			}
			return
		}
		audit, auditErr := administerScyllaDB(ctx, "status")
		stop()
		if auditErr != nil {
			log.Fatalf("ScyllaDB execution catalog audit: %v", auditErr)
		}
		if audit.Version != audit.TargetVersion || len(audit.Pending) != 0 {
			log.Fatalf("ScyllaDB execution catalog version %d of %d requires -db-action init or upgrade", audit.Version, audit.TargetVersion)
		}
		log.Fatalf("ScyllaDB execution catalog version %d audited; serving this execution backend is not yet available", audit.Version)
	}
	root, err := resolveWorkspaceRoot(*workspaces)
	if err != nil {
		log.Fatal(err)
	}
	if err := runtime.SetRepositoryCacheRoot(root); err != nil {
		log.Printf("repository cache disabled: %v", err)
	}
	keyring, err := credcrypt.FromEnv()
	if err != nil {
		log.Fatal(err)
	}
	var s *repo.Store
	var mongoStores *executionmongo.ExecutionStores
	var e *engine.Engine
	manager := runtime.NewManagerWithLimit(root, *workerConcurrency)
	var nativeFamilyProject string
	var nativeFamilyAuth func(context.Context) error
	if nativeFamilyWorker.configured() {
		s, e, err = nativeFamilyWorker.open(context.Background(), db, manager)
		if err != nil {
			log.Fatal(err)
		}
		defer s.Close()
		s.SetCredentialKeyring(keyring)
	} else if nativeFamilyAPI.configured() {
		s, e, nativeFamilyProject, nativeFamilyAuth, err = nativeFamilyAPI.openAPI(context.Background(), db, manager)
		if err != nil {
			log.Fatal(err)
		}
		defer s.Close()
		s.SetCredentialKeyring(keyring)
	} else if db.driver == "mongodb" {
		if *credentialAction != "" {
			log.Fatal("MongoDB fixed Runner mode does not support Bot credential administration")
		}
		var closeMongo func()
		e, mongoStores, closeMongo, err = db.openMongoEngine(manager, keyring, role)
		if err != nil {
			log.Fatal(err)
		}
		defer closeMongo()
	} else {
		s, err = db.open(context.Background())
		if err != nil {
			log.Fatal(err)
		}
		defer s.Close()
		s.SetCredentialKeyring(keyring)
		if *credentialAction != "" {
			if err := runCredentialAction(s, *credentialAction, os.Stdout); err != nil {
				log.Fatal(err)
			}
			return
		}
		if keyring == nil {
			log.Printf("%s is not set: stored plaintext Bot secrets stay readable, saving a new secret returns credential_key_missing", credcrypt.EnvKeys)
		} else {
			log.Printf("bot credential keyring current_kid=%s", keyring.CurrentKID())
		}
		log.Printf("storage driver=%v database=%v role=%s", s.StorageInfo()["driver"], s.StorageInfo()["database"], role)
		e = engine.New(s, manager)
	}
	host, _ := os.Hostname()
	instanceID := strings.TrimSpace(os.Getenv("AGENTFLOW_INSTANCE_ID"))
	if instanceID == "" {
		instanceID = fmt.Sprintf("%s-%s-%d", role, host, os.Getpid())
	}
	leaseTTL := 30 * time.Second
	if raw := strings.TrimSpace(os.Getenv("AGENTFLOW_RUN_LEASE_TTL")); raw != "" {
		parsed, parseErr := time.ParseDuration(raw)
		if parseErr != nil || parsed <= 0 {
			log.Fatalf("invalid AGENTFLOW_RUN_LEASE_TTL %q", raw)
		}
		leaseTTL = parsed
	}
	executeRuns := role != "api"
	if role == "all" {
		if raw := strings.TrimSpace(os.Getenv("AGENTFLOW_EXECUTE_RUNS")); raw != "" {
			parsed, parseErr := strconv.ParseBool(raw)
			if parseErr != nil {
				log.Fatalf("invalid AGENTFLOW_EXECUTE_RUNS %q", raw)
			}
			executeRuns = parsed
		}
	}
	e.ConfigureExecution(instanceID, host, leaseTTL, executeRuns)
	if s != nil && !nativeFamily {
		e.ConfigureCloudRunnerPool(engine.CloudRunnerPool{
			Label:    os.Getenv("AGENTFLOW_CLOUD_RUNNER_LABEL"),
			Projects: engine.ParseCloudRunnerProjects(os.Getenv("AGENTFLOW_CLOUD_RUNNER_PROJECTS")),
			// AGENTFLOW_LOCAL_EXECUTION=false keeps this host from running nodes
			// of pool projects: they wait for, or move to, a pool runner.
			Required: strings.EqualFold(strings.TrimSpace(os.Getenv("AGENTFLOW_LOCAL_EXECUTION")), "false"),
		})
		attachPreviewStore(e, s)
	}
	log.Printf("engine instance=%s role=%s execute_runs=%t run_lease_ttl=%s", instanceID, role, executeRuns, leaseTTL)
	claimCtx, stopClaim := context.WithCancel(context.Background())
	defer stopClaim()
	endpoints, err := config.LoadEndpoints(role, strings.TrimSpace(*addr))
	if err != nil {
		log.Fatal(err)
	}
	var mongoTLS *tls.Config
	if mongoStores != nil {
		mongoTLS, err = fixedExecutionServerTLS(*tlsCert, *tlsKey)
		if err != nil {
			log.Fatal(err)
		}
	}
	mainLn, inherited, err := listenMain(endpoints.ListenAddr)
	if err != nil {
		log.Fatal(err)
	}
	if *desktopSidecar || db.scyllaMySQLRuntime.configured() || nativeFamilyAPI.configured() {
		endpoints.ListenAddr = mainLn.Addr().String()
		if *desktopSidecar {
			endpoints.APIBase = config.LoopbackURL(endpoints.ListenAddr)
			endpoints.PlatformBase = endpoints.APIBase
			endpoints.CollectorBase = endpoints.APIBase
		} else if role == "api" && endpoints.APIBase == config.LoopbackURL(strings.TrimSpace(*addr)) {
			endpoints.APIBase = config.LoopbackURL(endpoints.ListenAddr)
		}
	}
	if nativeFamilyWorker.configured() {
		if endpoints.ControlURL == config.LoopbackURL(endpoints.ListenAddr) {
			endpoints.ControlURL = config.LoopbackURL(mainLn.Addr().String())
		}
		endpoints.ListenAddr = mainLn.Addr().String()
	}
	if mongoStores != nil {
		endpoints = mongoExecutionEndpoints(endpoints, mainLn.Addr().String(), mongoTLS != nil)
	}
	config.SetCurrent(endpoints)
	if mongoStores == nil {
		e.ConfigurePlatformMCP(endpoints.PlatformBase, endpoints.PlatformMCPToken)
		if endpoints.PlatformBase == "" {
			log.Printf("platform MCP / knowledge proxy: no sandbox-reachable platform URL; cloud runs skip them (set AGENTFLOW_PLATFORM_MCP_URL)")
		} else {
			log.Printf("platform MCP / knowledge proxy base=%s", endpoints.PlatformBase)
		}
	}

	var srv *http.Server
	var syncSvc *tracker.Service
	var background *httpapi.Background
	var agentToolSrv *http.Server
	readyStatus := "serving"
	switch {
	case mongoStores != nil:
		var stopNotifications func()
		srv, background, stopNotifications, err = setupMongoExecutionHTTP(claimCtx, e, mongoStores, endpoints, mongoTLS, executeRuns, *basicUser, *basicPass)
		if err != nil {
			log.Fatal(err)
		}
		defer stopNotifications()
		defer background.Stop()
	case nativeFamilyAPI.configured():
		e.ConfigureControl(engine.ControlConfig{Token: endpoints.ControlToken, FallbackURL: endpoints.WorkerFallbackURL, APIURL: endpoints.APIBase})
		gin.SetMode(gin.ReleaseMode)
		handler, bg := httpapi.NewWithNotificationsAndBackground(claimCtx, s, e, nil, "", "", notification.New(s),
			httpapi.BackgroundOptions{ExecutionProjectID: nativeFamilyProject})
		background = bg
		defer background.Stop()
		srv = &http.Server{Addr: endpoints.ListenAddr, ReadHeaderTimeout: 10 * time.Second,
			Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if err := nativeFamilyAuth(r.Context()); err != nil {
					http.Error(w, "execution API authority unavailable", http.StatusServiceUnavailable)
					return
				}
				handler.ServeHTTP(w, r)
			})}
	case role == "worker":
		if !nativeFamilyWorker.configured() {
			httpapi.ConfigureWorkerSOPHelpers(s, e)
		}
		e.ConfigureControl(engine.ControlConfig{Role: role, URL: endpoints.ControlURL, Token: endpoints.ControlToken, APIURL: endpoints.APIBase})
		e.StartInstanceHeartbeat(claimCtx)
		srv = &http.Server{Addr: endpoints.ListenAddr, Handler: workerHandler(e), ReadHeaderTimeout: 10 * time.Second}
	default:
		readyStatus = handoverStatus
		agentToolLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			log.Fatal(err)
		}
		endpoints = endpoints.WithPrivateAgentToolGateway("http://" + agentToolLn.Addr().String())
		config.SetCurrent(endpoints)
		log.Printf("agent tool gateway=%s", endpoints.AgentToolGateway)
		e.ConfigureControl(engine.ControlConfig{Token: endpoints.ControlToken, FallbackURL: endpoints.WorkerFallbackURL, APIURL: endpoints.APIBase})
		listenAddr := endpoints.ListenAddr
		syncSvc = tracker.NewService()
		token := *mcpToken
		if token == "" {
			token = os.Getenv("AGENTFLOW_MCP_TOKEN")
		}
		if token != "" {
			syncSvc.SetAuthToken(token)
		}
		gin.SetMode(gin.ReleaseMode)
		if !db.scyllaMySQLRuntime.configured() {
			cfg := s.SyncConfig()
			syncSvc.ConfigureWithStore(cfg, s)
			if cfg.AutoSyncEnabled {
				syncSvc.StartAutoSync(s)
			}
			syncSvc.StartMRStateSync(s)
		}
		notifications := notification.New(s)
		opts := httpapi.BackgroundOptions{ExecutionProjectID: db.scyllaMySQLRuntime.intent.ProjectID}
		if *desktopSidecar {
			opts.DesktopDispatch, err = desktopDispatchOptions(s)
			if err != nil {
				log.Fatal(err)
			}
		}
		if inherited {
			log.Printf("taking over listener %s from pid %d; startup recovery waits for it to exit", mainLn.Addr(), os.Getppid())
			opts.RecoveryGate = predecessorExited()
		}
		handler, bg := httpapi.NewWithNotificationsAndBackground(claimCtx, s, e, syncSvc, *basicUser, *basicPass, notifications, opts)
		background = bg
		defer background.Stop()
		if !db.scyllaMySQLRuntime.configured() {
			notifications.Start(claimCtx)
		}
		srv = &http.Server{Addr: listenAddr, Handler: handler, ReadHeaderTimeout: 10 * time.Second}
		agentToolSrv = &http.Server{Handler: httpapi.AgentToolHandler(handler), ReadHeaderTimeout: 10 * time.Second}
		go func() {
			if err := agentToolSrv.Serve(agentToolLn); err != nil && err != http.ErrServerClosed {
				log.Printf("agent tool gateway: %v", err)
			}
		}()
	}

	// Configure control endpoints and wire the API's Runner transport before
	// claiming work: startup must not execute nodes against an unconfigured engine.
	var workspaceMaintenanceDone <-chan struct{}
	if nativeFamilyAPI.configured() || db.scyllaMySQLRuntime.configured() && role == "api" {
		e.StartObservationMaintenance(claimCtx)
	} else {
		workspaceMaintenanceDone = e.StartMaintenance(claimCtx)
	}
	if executeRuns {
		e.StartClaimLoop(claimCtx)
	}
	stopCLIUpdates := startManagedCLIUpdates(claimCtx, role, executeRuns && mongoStores == nil && !db.scyllaMySQLRuntime.configured() && !nativeFamilyWorker.configured())
	defer stopCLIUpdates()
	var handedOver atomic.Bool
	stopped := make(chan struct{})
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		if *desktopSidecar {
			go func() {
				_, _ = io.Copy(io.Discard, os.Stdin)
				sig <- syscall.SIGTERM
			}()
		} else if role != "worker" && mongoStores == nil && !nativeFamilyAPI.configured() {
			signal.Notify(sig, syscall.SIGHUP)
		}
	wait:
		for received := range sig {
			if received != syscall.SIGHUP {
				log.Printf("shutting down %s on %s: stop claiming, drain local work, then stop HTTP...", role, received)
				break
			}
			log.Printf("%s: handing listener %s over to a new process...", received, mainLn.Addr())
			successor, err := handover(mainLn, handoverReadyTimeout)
			if err != nil {
				log.Printf("handover failed, this process keeps serving: %v", err)
				continue
			}
			handedOver.Store(true)
			srv.SetKeepAlivesEnabled(false)
			_ = mainLn.Close()
			background.HandedOver()
			log.Printf("handover complete: pid %d serves new requests; draining in-flight work", successor.Pid)
			break wait
		}
		go func() {
			for received := range sig {
				log.Printf("ignoring %s while draining", received)
			}
		}()
		stopClaim()
		background.StopClaiming()
		if syncSvc != nil {
			syncSvc.StopMRStateSync()
			syncSvc.StopAutoSync()
		}
		stopCLIUpdates() // Cancel updater subprocesses and join before draining.
		drainTimeout := resolveDrainTimeout()
		drainCtx, cancelDrain := context.WithTimeout(context.Background(), drainTimeout)
		defer cancelDrain()
		if err := e.Drain(drainCtx); err != nil {
			log.Printf("drain timeout with %d active run(s): %v", e.ActiveRunCount(), err)
		} else {
			log.Printf("all local runs drained")
		}
		if background != nil {
			if n := background.Inflight(); n > 0 {
				log.Printf("waiting up to %s for %d in-process task(s) (conversations, clarifications, follow-ups, handoffs)", drainTimeout, n)
			}
			if err := background.WaitInflight(drainCtx); err != nil {
				log.Printf("drain timeout with %d in-process task(s): %v", background.Inflight(), err)
			} else {
				log.Printf("all in-process tasks drained")
			}
		}
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelShutdown()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Printf("http shutdown: %v", err)
		}
		background.Stop()
		if agentToolSrv != nil {
			_ = agentToolSrv.Shutdown(shutdownCtx)
		}
		waitForWorkspaceMaintenance(workspaceMaintenanceDone)
		close(stopped)
	}()
	displayAddr := srv.Addr
	if strings.HasPrefix(displayAddr, ":") {
		displayAddr = "localhost" + displayAddr
	}
	serve := func() error { return srv.Serve(mainLn) }
	if mongoStores != nil {
		protocol := "http"
		if mongoTLS != nil {
			protocol = "https"
			serve = func() error { return srv.ServeTLS(mainLn, "", "") }
		}
		log.Printf("Mantis execution %s listening on %s://%s", role, protocol, mainLn.Addr())
	} else if role != "worker" && *tlsCert != "" && *tlsKey != "" {
		log.Printf("LoopForge %s listening on https://%s", role, displayAddr)
		serve = func() error { return srv.ServeTLS(mainLn, *tlsCert, *tlsKey) }
	} else {
		log.Printf("LoopForge %s listening on http://%s", role, displayAddr)
	}
	if *desktopSidecar {
		fmt.Fprintln(os.Stdout, mainLn.Addr().String())
	}
	signalReady(readyStatus)
	if err := serve(); err != nil && err != http.ErrServerClosed && !handedOver.Load() {
		stopClaim()
		stopCLIUpdates() // log.Fatal bypasses deferred cleanup.
		waitForWorkspaceMaintenance(workspaceMaintenanceDone)
		log.Fatal(err)
	}
	<-stopped
}

func waitForWorkspaceMaintenance(done <-chan struct{}) {
	if done == nil {
		return
	}
	// Leave time for the embedded SQLite store to close within the desktop's
	// three-second grace period if maintenance is waiting on filesystem I/O.
	timeout := time.NewTimer(time.Second)
	defer timeout.Stop()
	select {
	case <-done:
	case <-timeout.C:
		log.Print("timed out waiting for workspace maintenance to stop")
	}
}

// resolveDrainTimeout bounds how long a stopping or handed-over process waits
// for local runs and in-process tasks; long tasks may outlive several deploys.
func resolveDrainTimeout() time.Duration {
	drainTimeout := 120 * time.Minute
	if raw := strings.TrimSpace(os.Getenv("AGENTFLOW_DRAIN_TIMEOUT")); raw != "" {
		if parsed, parseErr := time.ParseDuration(raw); parseErr == nil && parsed > 0 {
			drainTimeout = parsed
		}
	}
	return drainTimeout
}

func startManagedCLIUpdates(ctx context.Context, role string, executeRuns bool) func() {
	root := strings.TrimSpace(os.Getenv("AGENTFLOW_MANAGED_CLI_ROOT"))
	// Never infer a root or opt personal runners/API-only processes into updates.
	if !executeRuns || (role != "worker" && role != "all") || root == "" {
		return func() {}
	}
	return managedcli.Start(ctx, root)
}

func workerHandler(e *engine.Engine) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = fmt.Fprintf(w, `{"status":"ok","role":"worker","activeRuns":%d}`, e.ActiveRunCount())
	})
	mux.HandleFunc("POST /internal/runs/{id}/interrupt", e.HandleRunInterrupt)
	mux.HandleFunc("POST /internal/runs/promote", e.HandleQueuedRunPromotion)
	mux.HandleFunc("POST /internal/workspace-checkpoint", e.HandleWorkspaceCheckpoint)
	return mux
}

func resolveRole(override string) (string, error) {
	role := strings.ToLower(strings.TrimSpace(override))
	if role == "" {
		role = strings.ToLower(strings.TrimSpace(os.Getenv("AGENTFLOW_ROLE")))
	}
	if role == "" {
		role = "all"
	}
	switch role {
	case "api", "worker", "all":
		return role, nil
	default:
		return "", fmt.Errorf("invalid role %q (want api, worker, or all)", role)
	}
}

func resolveWorkspaceRoot(override string) (string, error) {
	if root := strings.TrimSpace(override); root != "" {
		return root, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve default sandbox workspace root: %w", err)
	}
	if strings.TrimSpace(home) == "" {
		return "", fmt.Errorf("resolve default sandbox workspace root: user home is empty")
	}
	return filepath.Join(home, ".agentflow", "workspace"), nil
}

func attachPreviewStore(e *engine.Engine, s *repo.Store) {
	cfg := preview.LoadConfig()
	storage := preview.Repositories{Store: s.PreviewsRepo, RunReader: s.RunsRepo}
	e.SetPreview(preview.NewService(storage, nil, cfg))
	if cfg.PublicHost != "" {
		log.Printf("preview gateway path=/preview/{token}/ public=%s://%s", cfg.PublicScheme, cfg.PublicHost)
	} else {
		log.Printf("preview gateway path=/preview/{token}/")
	}
}
