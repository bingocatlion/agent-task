// SPDX-License-Identifier: GPL-3.0-only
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
	"strconv"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/mongodb"
	"mantis.local/mantis/hub/storage/scylladb"
)

// databaseProbe checks a candidate backend without starting Hub or changing schema.
func databaseProbe(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("db-probe", flag.ContinueOnError)
	driver := flagDefault("MANTIS_DB_DRIVER", "mongodb")
	flags.StringVar(&driver, "driver", driver, "Storage engine to probe (mongodb or scylladb)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("use db-probe -driver mongodb or db-probe -driver scylladb")
	}
	encoder := json.NewEncoder(os.Stdout)
	switch driver {
	case "mongodb":
		report, err := mongodb.Probe(ctx, os.Getenv("MANTIS_MONGODB_URI"), flagDefault("MANTIS_MONGODB_DATABASE", "mantis"))
		if err != nil {
			return err
		}
		return encoder.Encode(report)
	case "scylladb":
		cfg, err := loadScyllaConfig()
		if err != nil {
			return err
		}
		report, err := scylladb.Probe(ctx, cfg)
		if err != nil {
			return err
		}
		return encoder.Encode(report)
	default:
		return errors.New("use db-probe -driver mongodb or db-probe -driver scylladb")
	}
}

func loadScyllaConfig() (scylladb.Config, error) {
	port, err := strconv.Atoi(flagDefault("MANTIS_SCYLLADB_PORT", "9042"))
	if err != nil {
		return scylladb.Config{}, errors.New("MANTIS_SCYLLADB_PORT must be an integer")
	}
	development, err := strconv.ParseBool(flagDefault("MANTIS_SCYLLADB_DEV_MODE", "false"))
	if err != nil {
		return scylladb.Config{}, errors.New("MANTIS_SCYLLADB_DEV_MODE must be a boolean")
	}
	var hosts []string
	if value := os.Getenv("MANTIS_SCYLLADB_HOSTS"); value != "" {
		hosts = strings.Split(value, ",")
	}
	return scylladb.Config{
		Hosts: hosts, Port: port,
		DataCenter: os.Getenv("MANTIS_SCYLLADB_DATACENTER"), Keyspace: flagDefault("MANTIS_SCYLLADB_KEYSPACE", "mantis"),
		Username: os.Getenv("MANTIS_SCYLLADB_USERNAME"), Password: os.Getenv("MANTIS_SCYLLADB_PASSWORD"),
		CAFile: os.Getenv("MANTIS_SCYLLADB_CA_FILE"), TLSServerName: os.Getenv("MANTIS_SCYLLADB_TLS_SERVER_NAME"), Development: development,
		InstanceID: os.Getenv("MANTIS_INSTANCE_ID"),
	}, nil
}

// openMongoDatabase selects the native catalog without interpreting a SQLite path.
func openMongoDatabase(ctx context.Context, flags *flag.FlagSet) (storage.SchemaOps, io.Closer, error) {
	store, err := openMongoSchema(ctx, flags, mongodb.Options{})
	if err != nil {
		return nil, nil, err
	}
	return store, mongoDatabaseCloser{store}, nil
}

func openMongoSchema(ctx context.Context, flags *flag.FlagSet, cfg mongodb.Options) (*mongodb.Store, error) {
	if flagGiven(flags, "db") {
		return nil, errors.New("-db is a SQLite file flag; MongoDB uses MANTIS_MONGODB_URI and MANTIS_MONGODB_DATABASE")
	}
	cfg.InstanceID = os.Getenv("MANTIS_INSTANCE_ID")
	return mongodb.OpenWithOptions(ctx, os.Getenv("MANTIS_MONGODB_URI"), flagDefault("MANTIS_MONGODB_DATABASE", "mantis"), cfg)
}

func auditMongoStartup(ctx context.Context, schema storage.SchemaOps, mode string) error {
	switch mode {
	case "", "auto":
		return auditNativeDatabase(ctx, schema, "MongoDB")
	case "audit":
		status, err := schema.Audit(ctx)
		if err != nil {
			return fmt.Errorf("Hub MongoDB migration audit failed: %w", err)
		}
		if status.Version != status.TargetVersion || len(status.Pending) != 0 {
			return fmt.Errorf("MongoDB schema is at BSON %03d, requires BSON %03d; apply upgrades with mantis-hub init -driver mongodb using the migration role",
				status.Version, status.TargetVersion)
		}
		slog.Info("Hub MongoDB catalog audit passed", "schema_version", status.Version, "migration_versions", len(status.History))
		return nil
	default:
		return errors.New("MANTIS_MONGODB_SCHEMA_MODE must be auto or audit")
	}
}

func openScyllaDatabase(ctx context.Context, flags *flag.FlagSet) (storage.SchemaOps, io.Closer, error) {
	var explicitDB bool
	flags.Visit(func(item *flag.Flag) { explicitDB = explicitDB || item.Name == "db" })
	if explicitDB {
		return nil, nil, errors.New("-db is a SQLite file flag; ScyllaDB uses MANTIS_SCYLLADB_HOSTS and MANTIS_SCYLLADB_KEYSPACE")
	}
	cfg, err := loadScyllaConfig()
	if err != nil {
		return nil, nil, err
	}
	store, err := scylladb.OpenSchema(ctx, cfg)
	if err != nil {
		return nil, nil, err
	}
	return store, store, nil
}

type mongoDatabaseCloser struct{ store *mongodb.Store }

func (c mongoDatabaseCloser) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return c.store.Close(ctx)
}

// auditNativeDatabase logs the engine-specific catalog version and receipt.
func auditNativeDatabase(ctx context.Context, store storage.SchemaOps, engine string) error {
	status, err := store.Migrate(ctx)
	if err != nil {
		return fmt.Errorf("Hub %s migration audit failed: %w", engine, err)
	}
	for _, record := range status.Recorded {
		slog.Info("Hub "+engine+" catalog migration recorded", "version", record.Version, "filename", record.Filename,
			"sha256", record.SHA256, "state", record.State, "recorded_at", record.RecordedAt,
			"instance_id", record.InstanceID, "batch_id", record.BatchID)
	}
	slog.Info("Hub "+engine+" catalog audit passed", "schema_version", status.Version, "migration_versions", len(status.History))
	return nil
}

// flagDefault returns a configured value or its command default.
func flagDefault(variable, fallback string) string {
	if value := os.Getenv(variable); value != "" {
		return value
	}
	return fallback
}
