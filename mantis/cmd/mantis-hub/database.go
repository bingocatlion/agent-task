package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/mongodb"
	"mantis.local/mantis/hub/storage/postgres"
	"mantis.local/mantis/hub/storage/sqlite"
)

func driverFlag(flags *flag.FlagSet) *string {
	driver := os.Getenv("MANTIS_DB_DRIVER")
	if driver == "" {
		driver = "sqlite"
	}
	return flags.String("driver", driver, "Database driver (sqlite, postgres, mongodb, or scylladb where supported)")
}

// openTeamHub audits the configured native backend before the Hub accepts traffic.
func openTeamHub(ctx context.Context, flags *flag.FlagSet, driver string) (hub.TeamRuntimeBackend, io.Closer, error) {
	if driver == "mongodb" {
		store, err := openMongoSchema(ctx, flags, mongodb.Options{ContentKeyFile: os.Getenv("MANTIS_CONTENT_KEY_FILE"),
			GraphBlobDir: os.Getenv("MANTIS_GRAPH_BLOB_DIR")})
		if err != nil {
			return nil, nil, err
		}
		closer := mongoDatabaseCloser{store}
		if err := auditMongoStartup(ctx, store, os.Getenv("MANTIS_MONGODB_SCHEMA_MODE")); err != nil {
			_ = closer.Close()
			return nil, nil, err
		}
		return store, closer, nil
	}
	schema, err := openPostgresSchema(ctx, flags)
	if err != nil {
		return nil, nil, err
	}
	if err := auditPostgresStartup(ctx, schema, os.Getenv("MANTIS_POSTGRES_SCHEMA_MODE")); err != nil {
		_ = schema.Close()
		return nil, nil, err
	}
	return schema, schema, nil
}

func openDatabaseSchema(ctx context.Context, flags *flag.FlagSet, driver, db string, existing bool) (storage.SchemaOps, io.Closer, error) {
	switch driver {
	case "sqlite":
		if existing {
			if _, err := os.Lstat(db); err != nil {
				return nil, nil, err
			}
		}
		conn, err := sqlite.Open(db)
		if err != nil {
			return nil, nil, err
		}
		return sqlite.NewSchema(conn, nil), conn, nil
	case "postgres":
		conn, err := openPostgresSchema(ctx, flags)
		if err != nil {
			return nil, nil, err
		}
		return conn, conn, nil
	case "mongodb":
		return openMongoDatabase(ctx, flags)
	case "scylladb":
		return openScyllaDatabase(ctx, flags)
	default:
		return nil, nil, fmt.Errorf("unknown database driver %q", driver)
	}
}

func openPostgresSchema(ctx context.Context, flags *flag.FlagSet) (*postgres.Schema, error) {
	var explicitDB bool
	if flags != nil {
		flags.Visit(func(item *flag.Flag) { explicitDB = explicitDB || item.Name == "db" })
	}
	if explicitDB {
		return nil, errors.New("-db is a SQLite file flag; postgres uses MANTIS_POSTGRES_DSN")
	}
	dsn := os.Getenv("MANTIS_POSTGRES_DSN")
	if dsn == "" {
		return nil, errors.New("set MANTIS_POSTGRES_DSN to select a postgres database")
	}
	return postgres.Open(ctx, dsn, postgres.Options{InstanceID: os.Getenv("MANTIS_INSTANCE_ID"),
		ContentKeyFile: os.Getenv("MANTIS_CONTENT_KEY_FILE"), GraphBlobDir: os.Getenv("MANTIS_GRAPH_BLOB_DIR")})
}

type migrationRunner interface {
	Migrate(context.Context) (storage.MigrationStatus, error)
}

// auditDatabase applies pending SQL and logs each committed receipt.
func auditDatabase(ctx context.Context, store migrationRunner) error {
	status, err := store.Migrate(ctx)
	if err != nil {
		return fmt.Errorf("Hub database migration audit failed: %w", err)
	}
	logMigrationAudit(status)
	return nil
}

func auditPostgresStartup(ctx context.Context, schema storage.SchemaOps, mode string) error {
	switch mode {
	case "", "auto":
		return auditDatabase(ctx, schema)
	case "audit":
		status, err := schema.Audit(ctx)
		if err != nil {
			return fmt.Errorf("Hub database migration audit failed: %w", err)
		}
		if status.Version != status.TargetVersion || len(status.Pending) != 0 {
			return fmt.Errorf("PostgreSQL schema is at SQL %03d, requires SQL %03d; apply upgrades with mantis-hub init -driver postgres using the migration role",
				status.Version, status.TargetVersion)
		}
		logMigrationAudit(status)
		return nil
	default:
		return errors.New("MANTIS_POSTGRES_SCHEMA_MODE must be auto or audit")
	}
}

func logMigrationAudit(status storage.MigrationStatus) {
	for _, record := range status.Recorded {
		attrs := []any{"version", record.Version, "filename", record.Filename,
			"sha256", record.SHA256, "origin", record.Origin, "recorded_at", record.RecordedAt}
		if record.InstanceID != "" {
			attrs = append(attrs, "instance_id", record.InstanceID, "batch_id", record.BatchID, "state", record.State)
		}
		slog.Info("Hub SQL migration recorded", attrs...)
	}
	slog.Info("Hub database migration audit passed", "schema_version", status.Version, "sql_versions", len(status.History))
}

type snapshotExportFunc func(context.Context, string) (storage.SnapshotManifest, error)

func (f snapshotExportFunc) Backup(ctx context.Context, destination string) (storage.SnapshotManifest, error) {
	return f(ctx, destination)
}

func databaseBackup(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("db-backup", flag.ContinueOnError)
	driver := driverFlag(flags)
	db := flags.String("db", defaultDB, "Existing SQLite database file")
	out := flags.String("out", "", "New directory for the backup bundle")
	tenant := flags.String("tenant", "", "ScyllaDB backup tenant")
	operation := flags.String("operation", "", "ScyllaDB source freeze operation")
	keyFile := flags.String("backup-key-file", "", "MongoDB or ScyllaDB backup keyring")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *out == "" || flags.NArg() != 0 {
		return errors.New("db-backup requires -out with a new directory")
	}
	if *driver != "scylladb" && *driver != "mongodb" && (*tenant != "" || *operation != "" || *keyFile != "") {
		return errors.New("tenant backup parameters require -driver scylladb")
	}
	var exporter storage.SnapshotExporter
	switch *driver {
	case "scylladb":
		if flagGiven(flags, "db") {
			return errors.New("-db selects a SQLite file")
		}
		exporter = snapshotExportFunc(func(ctx context.Context, destination string) (storage.SnapshotManifest, error) {
			return backupScyllaDatabase(ctx, *tenant, *operation, *keyFile, destination)
		})
	case "mongodb":
		if *tenant != "" || *operation != "" {
			return errors.New("MongoDB backups cover the configured database. Use -tenant and -operation for ScyllaDB backups")
		}
		exporter = snapshotExportFunc(func(ctx context.Context, destination string) (storage.SnapshotManifest, error) {
			return backupMongoDatabase(ctx, flags, *keyFile, destination)
		})
	case "postgres":
		exporter = snapshotExportFunc(func(ctx context.Context, destination string) (storage.SnapshotManifest, error) {
			schema, err := openPostgresSchema(ctx, flags)
			if err != nil {
				return storage.SnapshotManifest{}, err
			}
			defer func() { _ = schema.Close() }()
			return hub.BackupPostgres(ctx, schema, os.Getenv("MANTIS_POSTGRES_DSN"), destination)
		})
	case "sqlite":
		exporter = snapshotExportFunc(func(ctx context.Context, destination string) (storage.SnapshotManifest, error) {
			if _, err := os.Lstat(*db); err != nil {
				return storage.SnapshotManifest{}, err
			}
			store, err := hub.Open(*db, hub.Options{})
			if err != nil {
				return storage.SnapshotManifest{}, err
			}
			manifest, backupErr := store.Backup(ctx, destination)
			return manifest, errors.Join(backupErr, store.Close())
		})
	default:
		return fmt.Errorf("unknown database driver %q", *driver)
	}
	manifest, err := exporter.Backup(ctx, *out)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(manifest)
}

func databaseRestore(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("db-restore", flag.ContinueOnError)
	driver := driverFlag(flags)
	backup := flags.String("backup", "", "Directory of a trusted Mantis backup bundle")
	out := flags.String("out", "", "New directory for the restored database and artifacts")
	tenant := flags.String("tenant", "", "ScyllaDB restore tenant")
	keyFile := flags.String("backup-key-file", "", "MongoDB or ScyllaDB backup keyring")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *driver == "scylladb" {
		if flags.NArg() != 0 || *backup == "" || flagGiven(flags, "out") {
			return errors.New("ScyllaDB db-restore requires -backup and the configured target keyspace")
		}
		return restoreScyllaDatabase(ctx, *tenant, *keyFile, *backup)
	}
	if *driver == "mongodb" {
		if flags.NArg() != 0 || *backup == "" || flagGiven(flags, "out") || flagGiven(flags, "tenant") {
			return errors.New("MongoDB db-restore requires -backup and the configured target database and graph directory")
		}
		return restoreMongoDatabase(ctx, flags, *keyFile, *backup)
	}
	if *tenant != "" || *keyFile != "" {
		return errors.New("tenant restore parameters require -driver scylladb")
	}
	if *backup == "" || *out == "" || flags.NArg() != 0 {
		return errors.New("db-restore requires -backup and -out with a new directory")
	}
	if *driver == "postgres" {
		schema, err := openPostgresSchema(ctx, flags)
		if err != nil {
			return err
		}
		defer func() { _ = schema.Close() }()
		manifest, err := hub.RestorePostgresBundle(ctx, schema, os.Getenv("MANTIS_POSTGRES_DSN"), *backup, *out)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(manifest)
	}
	if *driver != "sqlite" {
		return fmt.Errorf("unknown database driver %q", *driver)
	}
	manifest, err := hub.RestoreSQLiteBundle(ctx, *backup, *out)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(manifest)
}

// databaseStatus exposes the verified migration history without applying migrations.
func databaseStatus(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("db-status", flag.ContinueOnError)
	driver := driverFlag(flags)
	db := flags.String("db", defaultDB, "Existing SQLite database file")
	if err := flags.Parse(args); err != nil {
		return err
	}
	store, closeDatabase, err := openDatabaseSchema(ctx, flags, *driver, *db, true)
	if err != nil {
		return err
	}
	defer func() { _ = closeDatabase.Close() }()
	status, err := store.Audit(ctx)
	if err != nil {
		return fmt.Errorf("Hub database migration audit failed: %w", err)
	}
	return json.NewEncoder(os.Stdout).Encode(status)
}
