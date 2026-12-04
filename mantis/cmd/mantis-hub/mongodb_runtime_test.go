// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"errors"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestServeMongoDBSelectsNativeBackendAndRejectsSQLiteFlags(t *testing.T) {
	t.Setenv("MANTIS_LOOPFORGE_URL", "")
	t.Setenv("MANTIS_HUB_POLICY", "")
	t.Setenv("MANTIS_MONGODB_URI", "")
	t.Setenv("MANTIS_MONGODB_SCHEMA_MODE", "")
	for _, tc := range []struct {
		name, expected string
		args           []string
	}{
		{"native driver", "set MANTIS_MONGODB_URI", []string{"-driver", "mongodb"}},
		{"explicit SQLite path", "MongoDB uses MANTIS_MONGODB_URI", []string{"-driver", "mongodb", "-db", "fixture.sqlite"}},
		{"custom lease", "MongoDB task runtime requires the default lease duration", []string{"-driver", "mongodb", "-lease", "5s"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := serve(t.Context(), tc.args)
			if err == nil || !strings.Contains(err.Error(), tc.expected) {
				t.Fatalf("serve did not use the expected MongoDB path: %v", err)
			}
		})
	}
}

func TestAuditMongoStartupHonorsSchemaMode(t *testing.T) {
	catalogFailure := errors.New("catalog fingerprint mismatch")
	ready := storage.MigrationStatus{Version: 25, TargetVersion: 25}
	pending := storage.MigrationStatus{Version: 24, TargetVersion: 25, Pending: []storage.MigrationRecord{{Version: 25}}}
	for _, tc := range []struct {
		name, mode, expected string
		status               storage.MigrationStatus
		failure              error
		migrates, audits     int
	}{
		{name: "default migrates", status: ready, migrates: 1},
		{name: "auto migrates", mode: "auto", status: ready, migrates: 1},
		{name: "audit is read only", mode: "audit", status: ready, audits: 1},
		{name: "pending prevents startup", mode: "audit", status: pending, audits: 1, expected: "requires BSON 025"},
		{name: "auto reports drift", mode: "auto", failure: catalogFailure, migrates: 1, expected: "migration audit failed"},
		{name: "audit reports drift", mode: "audit", failure: catalogFailure, audits: 1, expected: "migration audit failed"},
		{name: "invalid mode", mode: "inspect", expected: "must be auto or audit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			catalog := &mongoStartupCatalog{status: tc.status, failure: tc.failure}
			err := auditMongoStartup(t.Context(), catalog, tc.mode)
			if tc.expected == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.expected) {
				t.Fatalf("unexpected startup result: %v", err)
			}
			if tc.failure != nil && !errors.Is(err, tc.failure) {
				t.Fatalf("startup did not retain the audit error: %v", err)
			}
			if catalog.migrates != tc.migrates || catalog.audits != tc.audits {
				t.Fatalf("unexpected migration and audit counts: %d, %d", catalog.migrates, catalog.audits)
			}
		})
	}
}

type mongoStartupCatalog struct {
	storage.SchemaOps
	status           storage.MigrationStatus
	failure          error
	migrates, audits int
}

func (s *mongoStartupCatalog) Audit(context.Context) (storage.MigrationStatus, error) {
	s.audits++
	return s.status, s.failure
}

func (s *mongoStartupCatalog) Migrate(context.Context) (storage.MigrationStatus, error) {
	s.migrates++
	return s.status, s.failure
}
