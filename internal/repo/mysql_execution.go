// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"agentflow/internal/executionstorage"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// OpenMySQLExecution requires a complete release history before attaching the
// domain repositories. Schema changes are performed by the installer command.
func OpenMySQLExecution(ctx context.Context, dsn string) (*Store, error) {
	return openMySQLExecution(ctx, dsn, nil)
}

// OpenMySQLExecutionForStartup checks candidate authorization before exposing
// a store to an API or Worker process. Maintenance readers use OpenMySQLExecution.
func OpenMySQLExecutionForStartup(ctx context.Context, dsn string, intent *executionstorage.MySQLReverseRuntimeIntent) (*Store, error) {
	return openMySQLExecution(ctx, dsn, func(ctx context.Context, db *sql.DB) error {
		return executionstorage.CheckMySQLReverseRuntimeStartup(ctx, db, intent)
	})
}

// OpenMySQLNativeFamilyWorker opens the dedicated Worker store and its
// fenced child lifecycle. It has no fallback to the ordinary execution DSN.
func OpenMySQLNativeFamilyWorker(ctx context.Context, dsn string, intent executionstorage.MongoMySQLNativeFamilyRuntimeIntent,
	source executionstorage.MongoMySQLReverseCandidateSource,
) (*Store, *mysqlNativeFamilyWorkerLifecycle, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, nil, errors.New("MongoDB native family MySQL Worker requires its dedicated runtime DSN")
	}
	var receipt executionstorage.MongoMySQLReverseHandoffReceipt
	store, err := openMySQLExecution(ctx, dsn, func(ctx context.Context, db *sql.DB) error {
		var err error
		receipt, err = executionstorage.VerifyMongoMySQLNativeFamilyRuntime(ctx, db, intent, source)
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	lifecycle, err := NewMySQLNativeFamilyWorkerLifecycle(store, MySQLMongoNativeFamilyReadback{
		Kind: "mongodb-mysql-native-family-readback", Version: 1, ProjectID: receipt.Source.ProjectID,
		VerifiedStageSHA256: receipt.VerifiedStageSHA256, CandidateIdentitySHA256: receipt.CandidateIdentitySHA256,
		RunReadbackSHA256: receipt.NativeFamilyReadbackSHA256,
	})
	if err != nil {
		store.Close()
		return nil, nil, err
	}
	lifecycle.runtimeAuthority = &receipt
	store.RunsRepo.nativeFamilyWorker = true
	return store, lifecycle, nil
}

// OpenMySQLNativeFamilyAPI binds the execution control plane to its own
// account and separately verified receipt. There is no ordinary DSN fallback.
func OpenMySQLNativeFamilyAPI(ctx context.Context, dsn string, intent executionstorage.MongoMySQLNativeFamilyRuntimeIntent,
	source executionstorage.MongoMySQLReverseCandidateSource,
) (*Store, *mysqlNativeFamilyControlLifecycle, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, nil, executionstorage.ErrMongoMySQLNativeFamilyAPIAuthority
	}
	var worker executionstorage.MongoMySQLReverseHandoffReceipt
	var api executionstorage.MongoMySQLNativeFamilyAPIAuthority
	store, err := openMySQLExecution(ctx, dsn, func(ctx context.Context, db *sql.DB) error {
		var err error
		worker, api, err = executionstorage.VerifyMongoMySQLNativeFamilyAPIRuntime(ctx, db, intent, source)
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	lifecycle, err := NewMySQLNativeFamilyControlLifecycle(store, MySQLMongoNativeFamilyReadback{
		Kind: "mongodb-mysql-native-family-readback", Version: 1, ProjectID: worker.Source.ProjectID,
		VerifiedStageSHA256: worker.VerifiedStageSHA256, CandidateIdentitySHA256: worker.CandidateIdentitySHA256,
		RunReadbackSHA256: worker.NativeFamilyReadbackSHA256,
	})
	if err != nil {
		store.Close()
		return nil, nil, err
	}
	lifecycle.runtimeAuthority, lifecycle.apiAuthority = &worker, &api
	store.RunsRepo.nativeFamilyAPI = lifecycle.MySQLNativeFamilyChildLifecycle
	return store, lifecycle, nil
}

// OpenScyllaMySQLRuntime connects the normal SQL repositories only through
// the verified SQL 065 runtime account. The legacy startup gate still rejects
// these candidate catalogs when ordinary credentials are used.
func OpenScyllaMySQLRuntime(ctx context.Context, dsn string, caPEM []byte, i executionstorage.ScyllaMySQLRuntimeSessionIntent, source executionstorage.ScyllaMySQLReturnSource) (*Store, error) {
	if source == nil {
		return nil, executionstorage.ErrScyllaMySQLRuntimeAuthority
	}
	scope := &scyllaMySQLRunScope{project: i.ProjectID, authority: i.AuthoritySHA256, api: i.ProcessRole == "api"}
	verifiedSource := func(ctx context.Context, consume func(executionstorage.ScyllaMySQLReverseCandidateInput, string, func(context.Context) error) error) error {
		return source(ctx, func(input executionstorage.ScyllaMySQLReverseCandidateInput, binding string, recheck func(context.Context) error) error {
			if err := consume(input, binding, recheck); err != nil {
				return err
			}
			historical, err := scyllaMySQLHistoricalRunIDs(input)
			if err != nil {
				return err
			}
			scope.historical = historical
			return nil
		})
	}
	db, err := executionstorage.ConnectScyllaMySQLRuntime(ctx, dsn, caPEM, i, verifiedSource)
	if err != nil {
		return nil, err
	}
	if err := scope.checkHistoricalRoster(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	store, err := checkedMySQLExecution(ctx, db)
	if err != nil {
		db.Close()
		return nil, err
	}
	store.RunnersRepo.scyllaMySQLProjectID = i.ProjectID
	store.RunsRepo.scyllaMySQLRuntime = scope
	return store, nil
}

func OpenScyllaMySQLFamilyRuntime(ctx context.Context, dsn string, caPEM []byte, role, authoritySHA string,
	verifySource func(context.Context, string) ([]string, error),
) (*Store, error) {
	if verifySource == nil {
		return nil, executionstorage.ErrScyllaMySQLFamilyRuntimeAuthority
	}
	tables, err := MySQLExecutionCatalogTables()
	if err != nil {
		return nil, err
	}
	scope := &scyllaMySQLRunScope{combined: true}
	db, err := executionstorage.ConnectScyllaMySQLFamilyRuntime(ctx, dsn, caPEM, role, authoritySHA, tables, func(ctx context.Context, fence string) error {
		ids, err := verifySource(ctx, fence)
		if err == nil {
			scope.historical = slices.Clone(ids)
			slices.Sort(scope.historical)
			scope.historical = slices.Compact(scope.historical)
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	store, err := checkedMySQLExecution(ctx, db)
	if err != nil {
		db.Close()
		return nil, err
	}
	if err := scope.checkHistoricalRoster(ctx, db); err != nil {
		store.Close()
		return nil, err
	}
	store.RunsRepo.scyllaMySQLRuntime = scope
	return store, nil
}

func openMySQLExecution(ctx context.Context, dsn string, check func(context.Context, *sql.DB) error) (*Store, error) {
	db, err := executionstorage.ConnectMySQL(ctx, dsn, false)
	if err != nil {
		return nil, err
	}
	if check != nil {
		if err := check(ctx, db); err != nil {
			db.Close()
			return nil, err
		}
	}
	store, err := checkedMySQLExecution(ctx, db)
	if err != nil {
		db.Close()
	}
	return store, err
}

func checkedMySQLExecution(ctx context.Context, database *sql.DB) (*Store, error) {
	audit, err := executionstorage.AuditMySQL(ctx, database)
	if err != nil {
		return nil, fmt.Errorf("execution MySQL audit version %d/%d: %w", audit.Version, audit.TargetVersion, err)
	}
	if len(audit.Pending) != 0 {
		pending := audit.Pending[0]
		detail := pending.Filename
		if n := len(audit.Attempts); n > 0 {
			last := audit.Attempts[n-1]
			if last.Version == pending.Version {
				detail = fmt.Sprintf("%s batch %s %s", detail, last.BatchID, last.State)
			}
		}
		return nil, fmt.Errorf("execution MySQL schema version %d, need %d (%s); run -db-action status then init or upgrade",
			audit.Version, audit.TargetVersion, detail)
	}
	db, err := mysqlExecutionGorm(database)
	if err != nil {
		return nil, err
	}
	if err := checkMySQLCatalog(ctx, db); err != nil {
		return nil, err
	}
	return newStore(db), nil
}

// PrepareMySQLExecution keeps the upstream additive model setup in the
// explicit installer, on the same connection that holds the migration lock.
func PrepareMySQLExecution(ctx context.Context, conn *sql.Conn) error {
	db, err := mysqlExecutionGorm(conn)
	if err != nil {
		return err
	}
	return autoMigrateIncremental(db.WithContext(ctx))
}

// CheckMySQLExecutionCatalog checks the same model requirements as startup.
func CheckMySQLExecutionCatalog(ctx context.Context, database *sql.DB) error {
	db, err := mysqlExecutionGorm(database)
	if err != nil {
		return err
	}
	return checkMySQLCatalog(ctx, db)
}

func mysqlExecutionGorm(conn gorm.ConnPool) (*gorm.DB, error) {
	return gorm.Open(mysql.New(mysql.Config{Conn: conn}), &gorm.Config{
		TranslateError: true,
		Logger:         logger.Default.LogMode(logger.Silent),
	})
}

func checkMySQLCatalog(ctx context.Context, db *gorm.DB) error {
	type column struct {
		TableName  string
		ColumnName string
	}
	var columns []column
	err := db.WithContext(ctx).Raw(`SELECT TABLE_NAME AS table_name, COLUMN_NAME AS column_name
		FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()`).Scan(&columns).Error
	if err != nil {
		return fmt.Errorf("read execution MySQL catalog: %w", err)
	}
	present := make(map[column]bool, len(columns))
	for _, item := range columns {
		present[item] = true
	}
	type index struct {
		TableName string
		IndexName string
	}
	var indexes []index
	if err := db.WithContext(ctx).Raw(`SELECT DISTINCT TABLE_NAME AS table_name, INDEX_NAME AS index_name
		FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE()`).Scan(&indexes).Error; err != nil {
		return fmt.Errorf("read execution MySQL indexes: %w", err)
	}
	indexed := make(map[index]bool, len(indexes))
	for _, key := range indexes {
		indexed[key] = true
	}
	for _, model := range allModels() {
		stmt := &gorm.Statement{DB: db}
		if err := stmt.Parse(model); err != nil {
			return err
		}
		for _, field := range stmt.Schema.Fields {
			if field.DBName != "" && !present[column{stmt.Schema.Table, field.DBName}] {
				return fmt.Errorf("execution MySQL catalog is missing %s.%s", stmt.Schema.Table, field.DBName)
			}
		}
		if len(stmt.Schema.PrimaryFields) != 0 && !indexed[index{stmt.Schema.Table, "PRIMARY"}] {
			return fmt.Errorf("execution MySQL catalog table %s is missing its primary key", stmt.Schema.Table)
		}
		for _, key := range stmt.Schema.ParseIndexes() {
			if !indexed[index{stmt.Schema.Table, key.Name}] {
				return fmt.Errorf("execution MySQL catalog table %s is missing index %s", stmt.Schema.Table, key.Name)
			}
		}
	}
	return nil
}
