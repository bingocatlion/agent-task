//go:build integration

// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func TestReturnMemoryConflict_RejectsAuthenticBodyWithMismatchedDigest(t *testing.T) {
	source, verified := newReturnTestContentKeys(t)
	fixture := returnMemoryConflictFixture{
		ref: storage.MemoryFileRef{Project: source.project, Machine: "workstation", LogicalPath: "memory/fixture.md"},
		id:  "fixture-conflict", digest: credentialDigest("original memory"),
	}
	var err error
	fixture.sealed, err = source.seal([]byte("changed memory"), memoryCandidateBinding(fixture.ref, fixture.id, 1, 2, fixture.digest)...)
	if err != nil {
		t.Fatal(err)
	}
	row, err := returnMemoryConflict(verified, fixture)
	if row != nil || err == nil || !strings.Contains(err.Error(), "file candidate does not match its digest") {
		t.Fatalf("expected a file digest mismatch without a projected row, got %v", err)
	}
}

type returnMemoryConflictFixture struct {
	pgx.Rows
	ref        storage.MemoryFileRef
	id, digest string
	sealed     []byte
}

func (r returnMemoryConflictFixture) Scan(columns ...any) error {
	for i, field := range []string{r.ref.Project, r.id, r.ref.Machine, r.ref.LogicalPath} {
		*columns[i].(*string) = field
	}
	*columns[4].(*int), *columns[5].(*int) = 1, 2
	*columns[6].(*[]byte) = r.sealed
	*columns[7].(*string) = r.digest
	return nil
}
