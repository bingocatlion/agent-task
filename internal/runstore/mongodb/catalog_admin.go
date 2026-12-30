// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// catalogError contains diagnostics assembled only from the embedded catalog
// and static text. Driver errors can contain connection details or data.
type catalogError string

func (err catalogError) Error() string { return string(err) }

func catalogFailure(format string, args ...any) error {
	return catalogError(fmt.Sprintf(format, args...))
}

func safeCatalogError(ctx context.Context, err error, fallback string) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var diagnostic catalogError
	if errors.As(err, &diagnostic) {
		return diagnostic
	}
	return errors.New(fallback)
}

// AuditExecutionCatalog reads the execution ledger, topology, and catalog.
// An empty database is reported as version zero without creating anything.
func AuditExecutionCatalog(ctx context.Context, db *mongo.Database) (executionstorage.Audit, error) {
	return administerCatalog(ctx, db, false, false, false)
}

// ApplyExecutionCatalog applies pending immutable manifests. MongoDB catalog
// DDL is idempotent, and a version is recorded only after its backfill and
// physical catalog both succeed. A separate init enables new databases.
func ApplyExecutionCatalog(ctx context.Context, db *mongo.Database, initialize bool) (executionstorage.Audit, error) {
	return administerCatalog(ctx, db, true, initialize, false)
}

func administerCatalog(ctx context.Context, db *mongo.Database, apply, initialize, allowMySQLMongoFence bool) (executionstorage.Audit, error) {
	status, _, err := administerCatalogWithPrimary(ctx, db, apply, initialize, allowMySQLMongoFence)
	return status, err
}

func administerCatalogWithPrimary(ctx context.Context, db *mongo.Database, apply, initialize, allowMySQLMongoFence bool) (executionstorage.Audit, executionReplicaPrimary, error) {
	plans, err := readMigrations()
	status := mongoExecutionAudit(plans, nil)
	if err != nil {
		return status, executionReplicaPrimary{}, errors.New("could not read the embedded MongoDB execution catalog")
	}
	db = executionDatabase(db)
	primary, err := readReplicaPrimary(ctx, db)
	if err != nil {
		return status, primary, safeCatalogError(ctx, err, "could not reach the MongoDB execution primary; check replica set, credentials, and TLS")
	}
	if err := mongoCatalogSnapshotProbe(ctx, db); err != nil {
		return status, primary, safeCatalogError(ctx, err, "MongoDB execution snapshot read failed; check database privileges and transaction support")
	}
	status, err = inspectExecutionCatalog(ctx, db, plans, allowMySQLMongoFence)
	if err != nil || !apply {
		return status, primary, err
	}
	if status.Version == 0 && !initialize {
		return status, primary, errors.New("MongoDB execution upgrade requires an initialized catalog; run -db-action init")
	}
	if len(status.Pending) == 0 {
		return status, primary, nil
	}
	// Refuse an active deployment before applying even the online-capable
	// prefix of a release that requires an offline migration.
	for _, plan := range plans[status.Version:] {
		if name := offlineIssueCatalog(plan.Version); name != "" {
			if err := requireOfflineIssueCatalog(ctx, db, name); err != nil {
				return status, primary, safeCatalogError(ctx, err, "could not verify that MongoDB execution is stopped")
			}
			break
		}
	}
	for _, plan := range plans[status.Version:] {
		if err := installMigration(ctx, db, plan); err != nil {
			applyError := safeCatalogError(ctx, err, fmt.Sprintf("MongoDB execution migration %q failed; check the migration user's permissions, conflicting indexes, and existing data before retrying", plan.record.Filename))
			if current, auditErr := inspectExecutionCatalog(ctx, db, plans, allowMySQLMongoFence); auditErr == nil {
				status = current
			}
			return status, primary, applyError
		}
	}
	status, err = inspectExecutionCatalog(ctx, db, plans, allowMySQLMongoFence)
	if err == nil && len(status.Pending) != 0 {
		err = errors.New("MongoDB execution catalog remains pending after migration")
	}
	return status, primary, err
}

func mongoCatalogSnapshotProbe(ctx context.Context, db *mongo.Database) error {
	_, err := transaction(ctx, db.Client(), func(ctx context.Context) (struct{}, error) {
		opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
		err := db.Collection(schemaHistory).FindOne(ctx, idFilter(1), opts).Err()
		if errors.Is(err, mongo.ErrNoDocuments) {
			err = nil
		}
		return struct{}{}, err
	})
	return err
}

func inspectExecutionCatalog(ctx context.Context, db *mongo.Database, plans []migration, allowMySQLMongoFence bool) (executionstorage.Audit, error) {
	names, err := executionCatalogNamespaces(ctx, db, plans, allowMySQLMongoFence)
	if err != nil {
		return mongoExecutionAudit(plans, nil), safeCatalogError(ctx, err, "could not inspect MongoDB execution collections; check database privileges")
	}
	history, err := readHistory(ctx, db, plans)
	if err == nil && len(history) == 0 {
		history, err = checkUntrackedExecutionData(ctx, db, plans, names)
	}
	return mongoExecutionAudit(plans, history), safeCatalogError(ctx, err, "could not read or validate the MongoDB execution migration history")
}

// Refuse to initialize or upgrade a database shared with the Hub or another
// application. Namespaces left by a pending execution manifest can be resumed.
func executionCatalogNamespaces(ctx context.Context, db *mongo.Database, plans []migration, allowMySQLMongoFence bool) ([]string, error) {
	known := make(map[string]bool)
	for _, plan := range plans {
		for _, name := range plan.Collections {
			known[name] = true
		}
	}
	names, err := db.ListCollectionNames(ctx, bson.D{})
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		if name == mysqlMongoRuntimeFence {
			if !allowMySQLMongoFence {
				return nil, catalogFailure("MongoDB migration candidate requires exact guarded runtime startup")
			}
			continue
		}
		if !known[name] && !strings.HasPrefix(name, "system.") {
			return nil, catalogFailure("selected MongoDB database contains non-execution collections; use a separate execution database")
		}
	}
	return names, nil
}

func checkUntrackedExecutionData(ctx context.Context, db *mongo.Database, plans []migration, names []string) ([]schemaRecord, error) {
	opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	for _, name := range names {
		if name == schemaHistory || strings.HasPrefix(name, "system.") {
			continue
		}
		err := db.Collection(name).FindOne(ctx, bson.D{}, opts).Err()
		if errors.Is(err, mongo.ErrNoDocuments) {
			continue
		}
		if err != nil {
			return nil, err
		}
		// The version may have become visible during a parallel installer.
		history, err := readHistory(ctx, db, plans)
		if err != nil || len(history) != 0 {
			return history, err
		}
		return nil, catalogFailure("untracked MongoDB execution data exists without a valid migration history")
	}
	return nil, nil
}

func mongoExecutionAudit(plans []migration, history []schemaRecord) executionstorage.Audit {
	status := executionstorage.Audit{
		Service: "execution", Driver: "mongodb", Version: len(history), TargetVersion: len(plans),
		History: make([]executionstorage.Migration, 0, len(history)), Pending: make([]executionstorage.Migration, 0, len(plans)-len(history)),
	}
	for _, record := range history {
		status.History = append(status.History, executionstorage.Migration{
			Version: record.Version, Filename: record.Filename, SHA256: record.SHA256, Applied: record.AppliedAt.UTC().Format(time.RFC3339Nano),
		})
	}
	for _, plan := range plans[status.Version:] {
		status.Pending = append(status.Pending, executionstorage.Migration{
			Version: plan.record.Version, Filename: plan.record.Filename, SHA256: plan.record.SHA256,
		})
	}
	return status
}
