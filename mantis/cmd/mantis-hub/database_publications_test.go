// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage/scylladb"
)

type publicationStoreFixture struct {
	listedTenant, recoveryTenant, recoveryID string
	recoveryGeneration                       int64
	closed                                   bool
	err                                      error
}

func (s *publicationStoreFixture) Close() { s.closed = true }

func (s *publicationStoreFixture) ListTenantPublicationStages(_ context.Context, tenant string) ([]scylladb.TenantPublicationStage, error) {
	s.listedTenant = tenant
	return []scylladb.TenantPublicationStage{{State: "staging", Pin: scylladb.TenantPin{Tenant: tenant, ID: "stage-a", Generation: 4}}}, s.err
}

func (s *publicationStoreFixture) RecoverTenantPublicationByID(_ context.Context, tenant, id string, generation int64) (scylladb.TenantPublicationRecovery, error) {
	s.recoveryTenant, s.recoveryID, s.recoveryGeneration = tenant, id, generation
	return scylladb.TenantPublicationRecovery{Outcome: "aborted-before-publication", Pin: scylladb.TenantPin{Tenant: tenant, ID: id, Generation: generation}}, s.err
}

func TestScyllaPublicationCommandListsAndRecoversExactStage(t *testing.T) {
	// given
	ctx := t.Context()
	fixture := &publicationStoreFixture{}
	open := func(context.Context) (publicationStore, error) { return fixture, nil }
	var out bytes.Buffer

	// when
	err := databasePublications(ctx, []string{"-tenant", "team-a"}, &out, open)

	// then
	var stages []scylladb.TenantPublicationStage
	decodeErr := json.Unmarshal(out.Bytes(), &stages)
	if err != nil || decodeErr != nil || fixture.listedTenant != "team-a" || fixture.recoveryID != "" || !fixture.closed ||
		len(stages) != 1 || stages[0].State != "staging" || stages[0].Pin.ID != "stage-a" || stages[0].Pin.Generation != 4 {
		t.Fatalf("expected a read-only scoped stage list, got %s %+v %v %v", out.String(), fixture, err, decodeErr)
	}

	// when
	fixture.closed = false
	out.Reset()
	err = databasePublications(ctx, []string{"-tenant", "team-a", "-pin", "stage-a", "-generation", "4"}, &out, open)

	// then
	var receipt scylladb.TenantPublicationRecovery
	decodeErr = json.Unmarshal(out.Bytes(), &receipt)
	if err != nil || decodeErr != nil || !fixture.closed || fixture.recoveryTenant != "team-a" ||
		fixture.recoveryID != "stage-a" || fixture.recoveryGeneration != 4 || receipt.Outcome != "aborted-before-publication" {
		t.Fatalf("expected exact scoped recovery, got %s %+v %v %v", out.String(), fixture, err, decodeErr)
	}
}

func TestScyllaPublicationCommandRefusesUnscopedRecoveryBeforeConnecting(t *testing.T) {
	for _, args := range [][]string{
		{"-pin", "stage-a", "-generation", "4"},
		{"-tenant", "team-a", "-pin", "stage-a"},
		{"-tenant", "team-a", "-generation", "4"},
		{"-tenant", "team-a", "-generation", "0"},
		{"-tenant", "team-a", "-pin", "stage-a", "-generation", "-1"},
		{"-tenant", "team-a", "-pin", "stage a", "-generation", "1"},
		{"-tenant", "team-a", "-db", "db.sqlite"},
	} {
		// given
		var out bytes.Buffer
		open := func(context.Context) (publicationStore, error) {
			t.Fatalf("invalid input opened a connection: %v", args)
			return nil, nil
		}

		// when
		err := databasePublications(t.Context(), args, &out, open)

		// then
		if err == nil || out.Len() != 0 {
			t.Fatalf("invalid input returned an apparent success: %v %q", args, out.String())
		}
	}
}

func TestScyllaPublicationCommandLeavesUnconfirmedOperationAsError(t *testing.T) {
	// given
	fixture := &publicationStoreFixture{err: scylladb.ErrCommitUnknown}
	open := func(context.Context) (publicationStore, error) { return fixture, nil }
	var out bytes.Buffer

	// when
	err := databasePublications(t.Context(), []string{"-tenant", "team-a", "-pin", "stage-a", "-generation", "4"}, &out, open)

	// then
	if !errors.Is(err, scylladb.ErrCommitUnknown) || !fixture.closed || out.Len() != 0 {
		t.Fatalf("unconfirmed recovery returned an apparent receipt: %s %v", out.String(), err)
	}
}

func TestScyllaPublicationCommandSelectsNativeConnection(t *testing.T) {
	// given
	t.Setenv("MANTIS_DB_DRIVER", "sqlite")
	t.Setenv("MANTIS_SCYLLADB_PORT", "invalid")

	// when
	err := run(t.Context(), []string{"db-scylla-publications", "-tenant", "team"})

	// then
	if err == nil || !strings.Contains(err.Error(), "MANTIS_SCYLLADB_PORT") {
		t.Fatalf("command did not reach ScyllaDB config: %v", err)
	}
}
