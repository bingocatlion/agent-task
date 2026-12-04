// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/gocql/gocql"
)

const ledgerScope = "mantis-hub"

type cqlCatalog struct {
	session          *gocql.Session
	config           Config
	tenantQueueScope string
}

// OpenSchema connects to the configured data center without changing the catalog.
func OpenSchema(ctx context.Context, cfg Config) (*Schema, error) {
	db, err := connectCatalog(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Schema{db: db, close: db.session.Close, ownership: &migrationLeaseCoordinator{db: db}, instanceID: cfg.InstanceID}, nil
}

func connectCatalog(ctx context.Context, cfg Config) (*cqlCatalog, error) {
	cluster, err := cfg.clusterConfig()
	if err != nil {
		return nil, err
	}
	cluster.Timeout = 10 * time.Second
	cluster.MaxWaitSchemaAgreement = 10 * time.Second
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	session, err := connect(ctx, cluster)
	if err != nil {
		return nil, err
	}
	return &cqlCatalog{session: session, config: cfg, tenantQueueScope: cfg.tenantQueueGroup()}, nil
}

func (db *cqlCatalog) observe(ctx context.Context) (Report, error) {
	return inspectTopology(ctx, db.session, db.config)
}

func (db *cqlCatalog) keyspace() string {
	return `"` + db.config.Keyspace + `"`
}

func (db *cqlCatalog) createKeyspace(ctx context.Context) error {
	// Names are restricted by Config.clusterConfig before any connection is created.
	factor := 3
	if db.config.Development {
		factor = 1
	}
	statement := fmt.Sprintf("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'NetworkTopologyStrategy', '%s': %d} AND durable_writes = true AND tablets = {'enabled': false}", db.keyspace(), db.config.DataCenter, factor)
	return db.execDDL(ctx, statement)
}

func (db *cqlCatalog) applyCatalogDDL(ctx context.Context, statement string) error {
	return db.execDDL(ctx, strings.ReplaceAll(statement, "@keyspace@", db.keyspace()))
}

func (db *cqlCatalog) execDDL(ctx context.Context, statement string) error {
	if err := db.session.QueryWithContext(ctx, statement).DefaultTimestamp(false).Exec(); err != nil {
		return probeError(ctx, "ScyllaDB catalog DDL could not be confirmed")
	}
	return db.awaitCatalogAgreement(ctx)
}

func (db *cqlCatalog) awaitCatalogAgreement(ctx context.Context) error {
	if err := db.session.AwaitSchemaAgreement(ctx); err != nil {
		return probeError(ctx, "ScyllaDB schema agreement after DDL could not be confirmed")
	}
	return nil
}

func (db *cqlCatalog) tableShape(ctx context.Context, table string) (*tableShape, error) {
	const readTable = `SELECT default_time_to_live FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?`
	var ttl int
	err := db.session.QueryWithContext(ctx, readTable, db.config.Keyspace, table).Consistency(gocql.One).Scan(&ttl)
	if errors.Is(err, gocql.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, probeError(ctx, "could not read ScyllaDB table metadata")
	}
	const readColumns = `SELECT column_name, type, kind, clustering_order, position FROM system_schema.columns WHERE keyspace_name = ? AND table_name = ?`
	iter := db.session.QueryWithContext(ctx, readColumns, db.config.Keyspace, table).Consistency(gocql.One).Iter()
	shape := &tableShape{defaultTTL: ttl, columns: make(map[string]catalogColumn)}
	for {
		var name string
		var column catalogColumn
		if !iter.Scan(&name, &column.Type, &column.Kind, &column.Order, &column.Position) {
			break
		}
		column.Order = strings.ToLower(column.Order)
		shape.columns[name] = column
	}
	if err = iter.Close(); err != nil {
		return nil, probeError(ctx, "could not read ScyllaDB column metadata")
	}
	return shape, nil
}

func (db *cqlCatalog) readLedger(ctx context.Context, serial bool) ([]catalogRecord, error) {
	consistency := gocql.LocalQuorum
	if serial {
		consistency = gocql.LocalSerial
	}
	statement := `SELECT version, sha256, state, prepared_at, applied_at FROM ` + db.keyspace() + `.schema_migrations WHERE scope = ? LIMIT ` + strconv.Itoa(catalogVersion+1)
	iter := db.session.QueryWithContext(ctx, statement, ledgerScope).Consistency(consistency).Iter()
	var rows []catalogRecord
	for {
		var row catalogRecord
		if !iter.Scan(&row.Version, &row.Digest, &row.State, &row.PreparedAt, &row.AppliedAt) {
			break
		}
		rows = append(rows, row)
	}
	if err := iter.Close(); err != nil {
		return nil, probeError(ctx, "could not read the ScyllaDB migration ledger")
	}
	return rows, nil
}

func (db *cqlCatalog) prepare(ctx context.Context, version int, digest string) error {
	statement := `INSERT INTO ` + db.keyspace() + `.schema_migrations (scope, version, sha256, state, prepared_at) VALUES (?, ?, ?, ?, toTimestamp(now())) IF NOT EXISTS`
	_, err := db.ledgerCAS(ctx, statement, ledgerScope, version, digest, preparedState)
	return err
}

func (db *cqlCatalog) seal(ctx context.Context, version int, digest string) (bool, error) {
	statement := `UPDATE ` + db.keyspace() + `.schema_migrations SET state = ?, applied_at = toTimestamp(now()) WHERE scope = ? AND version = ? IF state = ? AND sha256 = ?`
	return db.ledgerCAS(ctx, statement, appliedState, ledgerScope, version, preparedState, digest)
}

func (db *cqlCatalog) ledgerCAS(ctx context.Context, statement string, args ...any) (bool, error) {
	applied, err := db.executeCAS(ctx, statement, args...)
	if err != nil {
		return false, probeError(ctx, "ScyllaDB migration LWT result was not confirmed")
	}
	return applied, nil
}

func (db *cqlCatalog) executeCAS(ctx context.Context, statement string, args ...any) (bool, error) {
	query := db.session.QueryWithContext(ctx, statement, args...).Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
	return query.MapScanCAS(make(map[string]any))
}
