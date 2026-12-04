// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/scylladb"
)

type scyllaRuntimeBackend struct {
	*scylladb.TenantStore
	storage.SchemaOps
	catalog io.Closer
}

var _ hub.TeamTaskRuntimeBackend = (*scyllaRuntimeBackend)(nil)

func (s *scyllaRuntimeBackend) TaskClaims() storage.TaskClaims   { return s.TenantStore }
func (s *scyllaRuntimeBackend) TaskLeases() storage.TaskLeases   { return s.TenantStore }
func (s *scyllaRuntimeBackend) TaskReviews() storage.TaskReviews { return s.TenantStore }

func (s *scyllaRuntimeBackend) Close() error {
	s.TenantStore.Close()
	return s.catalog.Close()
}

func openScyllaRuntime(ctx context.Context, flags *flag.FlagSet) (*scyllaRuntimeBackend, error) {
	schema, catalog, err := openScyllaDatabase(ctx, flags)
	if err != nil {
		return nil, err
	}
	if err := auditScyllaStartup(ctx, schema, os.Getenv("MANTIS_SCYLLADB_SCHEMA_MODE")); err != nil {
		return nil, errors.Join(err, catalog.Close())
	}
	tenants, err := openScyllaSnapshotStore(ctx)
	if err != nil {
		return nil, errors.Join(err, catalog.Close())
	}
	return &scyllaRuntimeBackend{TenantStore: tenants, SchemaOps: schema, catalog: catalog}, nil
}

func auditScyllaStartup(ctx context.Context, schema storage.SchemaOps, mode string) error {
	switch mode {
	case "", "auto":
		return auditNativeDatabase(ctx, schema, "ScyllaDB")
	case "audit":
		status, err := schema.Audit(ctx)
		if err != nil {
			return fmt.Errorf("Hub ScyllaDB migration audit failed: %w", err)
		}
		if status.Version != status.TargetVersion || len(status.Pending) != 0 {
			return fmt.Errorf("ScyllaDB catalog is at CQL %03d, requires CQL %03d; apply upgrades with mantis-hub init -driver scylladb using the migration role",
				status.Version, status.TargetVersion)
		}
		slog.Info("Hub ScyllaDB catalog audit passed", "schema_version", status.Version, "migration_versions", len(status.History))
		return nil
	default:
		return errors.New("MANTIS_SCYLLADB_SCHEMA_MODE must be auto or audit")
	}
}
