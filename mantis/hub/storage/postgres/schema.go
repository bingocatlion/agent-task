// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"crypto/rand"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

const migrationLock int64 = 0x4d616e7469730001

const (
	taskAuthorityVersion              = 1
	readyIndexVersion                 = 2
	taskClaimsVersion                 = 3
	taskLifecycleVersion              = 4
	taskReviewVersion                 = 5
	runtimeCatalogVersion             = 6
	planCatalogVersion                = 7
	planStagingVersion                = 8
	planPublicationVersion            = 9
	runnerDispatchVersion             = 10
	repositoryBranchVersion           = 11
	repositoryGraphVersion            = 12
	runnerControlVersion              = 13
	runnerAutomaticVersion            = 14
	taskCheckpointHistoryVersion      = 15
	agentRegistrationsVersion         = 16
	independentCredentialVersion      = 17
	credentialChannelsVersion         = 18
	agentProjectGrantsVersion         = 19
	credentialPermissionsVersion      = 20
	documentScopesVersion             = 21
	memoryRecordsVersion              = 22
	memoryFileSyncVersion             = 23
	memoryFileRetentionVersion        = 24
	memorySearchVersion               = 25
	ruleSetReleaseVersion             = 26
	ruleDelegationVersion             = 27
	ruleWorkspaceVersion              = 28
	cutoverTargetVersion              = 29
	cutoverHistoryVersion             = 30
	cutoverRunnerVersion              = 31
	cutoverTaskReceiptsVersion        = 32
	cutoverLeaseReceiptsVersion       = 33
	legacyRulesVersion                = 34
	cutoverIdentityVersion            = 35
	cutoverActivationVersion          = 36
	cutoverReturnVersion              = 37
	cutoverReturnSealVersion          = 38
	cutoverNoteReceiptsVersion        = 39
	cutoverCheckpointReceiptsVersion  = 40
	cutoverHeartbeatReceiptsVersion   = 41
	scyllaCutoverTargetVersion        = 42
	scyllaRecoveryTicketsVersion      = 43
	scyllaCredentialProvenanceVersion = 44
	knowledgeRetentionBatchVersion    = 45
	mongoCutoverTargetVersion         = 46
	mongoCutoverActivationVersion     = 47
	mongoProjectClockVersion          = 48
	mongoGrantEpochVersion            = 49
	mongoFilePinProvenanceVersion     = 50
	planConflictProtectionVersion     = 51
	mongoReturnFreezeVersion          = 52
	mongoReturnSealVersion            = 53
	ruleCatalogReceiptVersion         = 54
	legacyRuleReceiptVersion          = 55
	runnerTerminalEvidenceVersion     = 56
	runnerProgressObservationVersion  = 57
	expiryBatchVersion                = 58
	taskNoteCursorIndexVersion        = 59
	taskQuestionsSchemaVersion        = 60
	taskLinksSchemaVersion            = 61
	taskHierarchySchemaVersion        = 62
	managedConsoleSchemaVersion       = 63
	latestSchemaVersion               = managedConsoleSchemaVersion
)

type Options struct {
	InstanceID, ContentKeyFile, GraphBlobDir string
	// GraphBlobs supplies a shared adapter in place of GraphBlobDir.
	GraphBlobs graphblob.Store
}

// Schema manages native PostgreSQL DDL and its migration ledger.
type Schema struct {
	pool        *pgxpool.Pool
	scripts     []storage.SQLMigration
	instanceID  string
	contentKeys func() (*storage.ContentKeyring, error)
	graphBlobs  graphblob.Store
}

var _ storage.SchemaOps = (*Schema)(nil)

func Open(ctx context.Context, dsn string, options Options) (*Schema, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("a PostgreSQL DSN is required")
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid PostgreSQL DSN")
	}
	config.ConnConfig.RuntimeParams["search_path"] = "pg_catalog"
	if os.Getenv("MANTIS_HUB_POSTGRES_POOL_TIMING") == "1" {
		config.ConnConfig.Tracer = poolTimingTracer{}
	}
	if config.ConnConfig.ConnectTimeout == 0 {
		config.ConnConfig.ConnectTimeout = 5 * time.Second
	}
	files, err := fs.Sub(migrationFiles, "migrations")
	if err != nil {
		return nil, err
	}
	scripts, err := storage.LoadSQLMigrations(files)
	if err != nil {
		return nil, err
	}
	if len(scripts) != latestSchemaVersion {
		return nil, errors.New("PostgreSQL migration plan is missing a verified execution mode")
	}
	blobs := options.GraphBlobs
	if options.GraphBlobDir != "" {
		if blobs != nil {
			return nil, errors.New("configure either GraphBlobs or GraphBlobDir")
		}
		if !filepath.IsAbs(options.GraphBlobDir) {
			return nil, errors.New("MANTIS_GRAPH_BLOB_DIR must be an absolute shared directory")
		}
		blobs = graphblob.Local{Directory: options.GraphBlobDir}
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, errors.New("initialize PostgreSQL connection pool")
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, connectionFailure(ctx, err)
	}
	id := options.InstanceID
	if id == "" {
		id = randomMigrationID("postgres")
	}
	return &Schema{pool: pool, scripts: scripts, instanceID: id, graphBlobs: blobs, contentKeys: sync.OnceValues(func() (*storage.ContentKeyring, error) {
		if options.ContentKeyFile == "" {
			return nil, claimFault("VALIDATION", "Configure MANTIS_CONTENT_KEY_FILE for protected content operations.")
		}
		return storage.LoadContentKeys(options.ContentKeyFile)
	})}, nil
}

func (s *Schema) Close() error {
	s.pool.Close()
	return nil
}

func connectionFailure(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// Driver parsing and connection diagnostics can carry DSN fragments.
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("PostgreSQL connection timed out: %w", context.DeadlineExceeded)
	}
	return errors.New("PostgreSQL connection failed; check database availability, credentials and TLS configuration")
}

func randomMigrationID(prefix string) string {
	var value [16]byte
	_, _ = rand.Read(value[:])
	return fmt.Sprintf("%s-%x", prefix, value)
}

func (s *Schema) Audit(ctx context.Context) (storage.MigrationStatus, error) {
	var status storage.MigrationStatus
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var err error
		status, err = s.inspect(ctx, tx)
		return err
	})
	return status, err
}

func (s *Schema) Identity(ctx context.Context) (storage.Identity, error) {
	var version string
	if err := s.pool.QueryRow(ctx, "SHOW server_version").Scan(&version); err != nil {
		return storage.Identity{}, err
	}
	audit, err := s.Audit(ctx)
	if err != nil {
		return storage.Identity{}, err
	}
	return storage.Identity{Engine: "postgres", EngineVersion: version, SchemaVersion: audit.Version, TargetVersion: audit.TargetVersion}, nil
}

func (s *Schema) Migrate(ctx context.Context) (storage.MigrationStatus, error) {
	// A dedicated session owns this lock through transactional DDL and concurrent
	// index work. Closing it never returns a session with a held lock to the pool.
	conn, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig)
	if err != nil {
		return storage.MigrationStatus{}, connectionFailure(ctx, err)
	}
	defer func() {
		closeCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		_ = conn.Close(closeCtx)
	}()
	var writable bool
	if err := conn.QueryRow(ctx, "SELECT NOT pg_is_in_recovery() AND NOT current_setting('transaction_read_only')::boolean").Scan(&writable); err != nil {
		return storage.MigrationStatus{}, err
	}
	if !writable {
		return storage.MigrationStatus{}, errors.New("PostgreSQL migrations require the writable primary")
	}
	lockCtx, stopLock := context.WithTimeout(ctx, 15*time.Second)
	lockErr := acquireMigrationLock(lockCtx, conn)
	stopLock()
	if lockErr != nil {
		return storage.MigrationStatus{}, lockErr
	}
	before, err := s.inspect(ctx, conn)
	if err != nil || before.Version == before.TargetVersion {
		return before, err
	}
	batch := randomMigrationID("migration")
	for version := before.Version + 1; version <= before.TargetVersion; version++ {
		if index, ok := concurrentMigrationIndex(version); ok {
			err = s.buildConcurrentIndex(ctx, conn, version, index, batch)
		} else {
			err = s.applyTransactionalMigration(ctx, conn, version, batch)
		}
		if err != nil {
			return before, err
		}
	}
	after, err := s.inspect(ctx, conn)
	if err == nil {
		after.Recorded = append([]storage.MigrationRecord(nil), after.History[before.Version:]...)
	}
	return after, err
}

// A blocking advisory-lock query holds a virtual transaction. Concurrent
// CREATE INDEX can wait on that transaction, causing the two sessions to deadlock.
func acquireMigrationLock(ctx context.Context, conn *pgx.Conn) error {
	retry := time.NewTicker(50 * time.Millisecond)
	defer retry.Stop()
	for {
		var acquired bool
		if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", migrationLock).Scan(&acquired); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("acquire PostgreSQL migration lock: %w", err)
		}
		if acquired {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-retry.C:
		}
	}
}

const ledgerDDL = `
CREATE SCHEMA IF NOT EXISTS mantis;
CREATE TABLE IF NOT EXISTS mantis.schema_migrations (
  version INTEGER PRIMARY KEY CHECK (version > 0),
  filename TEXT NOT NULL,
  sha256 TEXT NOT NULL,
  origin TEXT NOT NULL CHECK (origin IN ('transactional','out-of-transaction')),
  state TEXT NOT NULL CHECK (state IN ('prepared','applied')),
  prepared_by TEXT NOT NULL,
  prepared_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  prepared_batch TEXT NOT NULL,
  applied_by TEXT,
  applied_at TIMESTAMPTZ,
  applied_batch TEXT,
  CHECK ((state='prepared' AND applied_by IS NULL AND applied_at IS NULL AND applied_batch IS NULL)
      OR (state='applied' AND applied_by IS NOT NULL AND applied_at IS NOT NULL AND applied_batch IS NOT NULL))
);`

func (s *Schema) applyTransactionalMigration(ctx context.Context, conn *pgx.Conn, version int, batch string) error {
	script := s.scripts[version-1]
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if version == taskAuthorityVersion {
			if _, err := tx.Exec(ctx, ledgerDDL, pgx.QueryExecModeSimpleProtocol); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, script.SQL, pgx.QueryExecModeSimpleProtocol); err != nil {
			return fmt.Errorf("apply PostgreSQL migration %s: %w", script.Filename, err)
		}
		check := checkAuthorityTables
		switch version {
		case taskClaimsVersion:
			check = checkClaimRelations
		case taskLifecycleVersion:
			check = checkLifecycleRelations
		case taskReviewVersion:
			check = checkReviewRelations
		case runtimeCatalogVersion:
			check = checkRuntimeRelations
		case planCatalogVersion:
			check = checkPlanRelations
		case planStagingVersion:
			check = checkPlanStagingRelations
		case planPublicationVersion:
			check = checkPlanPublicationRelations
		case runnerDispatchVersion:
			check = checkRunnerDispatchRelations
		case repositoryBranchVersion:
			check = checkRepositoryBranchRelations
		case repositoryGraphVersion:
			check = checkRepositoryGraphRelations
		case runnerControlVersion:
			check = checkRunnerControlColumns
		case runnerAutomaticVersion:
			check = checkRunnerAutomaticRelations
		case taskCheckpointHistoryVersion:
			check = checkTaskCheckpointHistory
		case agentRegistrationsVersion:
			check = checkAgentRegistrationRelations
		case independentCredentialVersion:
			check = checkIndependentCredentialRelations
		case credentialChannelsVersion:
			check = checkCredentialChannels
		case agentProjectGrantsVersion:
			check = checkAgentProjectGrants
		case credentialPermissionsVersion:
			check = checkCredentialPermissions
		case documentScopesVersion:
			check = checkDocumentScopes
		case memoryRecordsVersion:
			check = checkMemoryRecords
		case memoryFileSyncVersion:
			check = checkMemoryFileSync
		case memoryFileRetentionVersion:
			check = checkMemoryFileRetention
		case memorySearchVersion:
			check = checkMemorySearch
		case ruleSetReleaseVersion:
			check = checkRuleSetReleases
		case ruleDelegationVersion:
			check = checkRuleDelegation
		case ruleWorkspaceVersion:
			check = checkRuleWorkspaceReceipts
		case cutoverTargetVersion:
			check = checkCutoverTarget
		case cutoverHistoryVersion:
			check = checkCutoverHistory
		case cutoverRunnerVersion:
			check = checkCutoverRunner
		case cutoverTaskReceiptsVersion:
			check = checkCutoverTaskReceipts
		case cutoverLeaseReceiptsVersion:
			check = checkCutoverLeaseReceipts
		case legacyRulesVersion:
			check = checkLegacyRules
		case cutoverIdentityVersion:
			check = checkCutoverIdentity
		case cutoverActivationVersion:
			check = checkCutoverActivation
		case cutoverReturnVersion:
			check = checkCutoverReturn
		case cutoverReturnSealVersion:
			check = checkCutoverReturnSeal
		case scyllaCutoverTargetVersion:
			check = checkCutoverScyllaSource
		case scyllaRecoveryTicketsVersion:
			check = checkScyllaRecoveryTickets
		case scyllaCredentialProvenanceVersion:
			check = checkScyllaCredentialProvenance
		case knowledgeRetentionBatchVersion:
			check = checkKnowledgeRetentionBatches
		case mongoCutoverTargetVersion:
			check = checkMongoCutoverSource
		case mongoCutoverActivationVersion:
			check = checkMongoCutoverActivation
		case mongoProjectClockVersion:
			check = checkMongoProjectClockCatalog
		case mongoGrantEpochVersion:
			check = checkMongoGrantEpochCatalog
		case mongoFilePinProvenanceVersion:
			check = checkMongoFilePinProvenanceCatalog
		case planConflictProtectionVersion:
			check = checkPlanConflictProtection
		case mongoReturnFreezeVersion:
			check = checkMongoReturnFreezeCatalog
		case mongoReturnSealVersion:
			check = checkMongoReturnSealCatalog
		case ruleCatalogReceiptVersion:
			check = checkRuleCatalogReceipts
		case legacyRuleReceiptVersion:
			check = checkLegacyRulePublishReceipts
		case runnerTerminalEvidenceVersion:
			check = checkRunnerTerminalEvidence
		case runnerProgressObservationVersion:
			check = checkRunnerProgressObservation
		case expiryBatchVersion:
			check = checkExpiryBatchCatalog
		case taskQuestionsSchemaVersion:
			check = checkTaskQuestionCatalog
		case taskLinksSchemaVersion:
			check = checkTaskLinkCatalog
		case taskHierarchySchemaVersion:
			check = checkTaskHierarchyCatalog
		case managedConsoleSchemaVersion:
			check = checkManagedConsoleCatalog
		case cutoverNoteReceiptsVersion, cutoverCheckpointReceiptsVersion, cutoverHeartbeatReceiptsVersion:
			check = func(ctx context.Context, db catalog) error { return checkCutoverTaskReceiptKinds(ctx, db, version) }
		}
		if err := check(ctx, tx); err != nil {
			return err
		}
		if version == cutoverTaskReceiptsVersion {
			if err := checkCutoverTaskReceiptKinds(ctx, tx, version); err != nil {
				return err
			}
		}
		_, err := tx.Exec(ctx, `INSERT INTO mantis.schema_migrations
			(version,filename,sha256,origin,state,prepared_by,prepared_batch,applied_by,applied_at,applied_batch)
			VALUES($1,$2,$3,'transactional','applied',$4,$5,$4,clock_timestamp(),$5)`,
			version, script.Filename, script.SHA256, s.instanceID, batch)
		return err
	})
}

func (s *Schema) buildConcurrentIndex(ctx context.Context, conn *pgx.Conn, version int, index migrationIndex, batch string) error {
	script := s.scripts[version-1]
	if _, err := conn.Exec(ctx, `INSERT INTO mantis.schema_migrations
		(version,filename,sha256,origin,state,prepared_by,prepared_batch)
		VALUES($1,$2,$3,'out-of-transaction','prepared',$4,$5) ON CONFLICT(version) DO NOTHING`,
		version, script.Filename, script.SHA256, s.instanceID, batch); err != nil {
		return err
	}
	state, err := index.inspect(ctx, conn)
	if err != nil {
		return err
	}
	if state.exists && !state.valid {
		if _, err := conn.Exec(ctx, "DROP INDEX CONCURRENTLY "+pgx.Identifier{"mantis", index.name}.Sanitize()); err != nil {
			return err
		}
	}
	if !state.valid {
		if _, err := conn.Exec(ctx, script.SQL); err != nil {
			return fmt.Errorf("apply PostgreSQL migration %s: %w", script.Filename, err)
		}
	}
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if err := index.require(ctx, tx); err != nil {
			return err
		}
		result, err := tx.Exec(ctx, `UPDATE mantis.schema_migrations SET state='applied',
			applied_by=$2,applied_at=clock_timestamp(),applied_batch=$3
			WHERE version=$1 AND state='prepared'`, version, s.instanceID, batch)
		if err == nil && result.RowsAffected() != 1 {
			return errors.New("PostgreSQL migration stage changed before confirmation")
		}
		return err
	})
}
