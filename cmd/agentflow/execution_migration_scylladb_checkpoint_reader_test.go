// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/runtime"
)

type checkpointReadFixture struct {
	candidate      reverseCandidateFixture
	intent         executionstorage.ScyllaMySQLReverseCandidateIntent
	stage, history string
	scope          scylladb.ScyllaMySQLCheckpointScope
}

func newCheckpointReadFixture(t *testing.T, candidate reverseCandidateFixture, intent executionstorage.ScyllaMySQLReverseCandidateIntent, stage, history string, run domain.Run) checkpointReadFixture {
	t.Helper()
	return checkpointReadFixture{candidate: candidate, intent: intent, stage: stage, history: history, scope: scylladb.ScyllaMySQLCheckpointScope{
		ProjectID: myScyllaFixtureProject, RunID: run.ID, RunnerID: run.ExecutionContext.ExecutionRunnerID,
		ResponsibleUserID: myScyllaFixtureUser, RunnerOwnerID: myScyllaFixtureUser, NodeAttempt: 2,
	}}
}

func (f checkpointReadFixture) read(t *testing.T, scope scylladb.ScyllaMySQLCheckpointScope, history string, use func(runstore.WorkspaceCheckpointReader) error) error {
	t.Helper()
	awaitReverseCandidateFixtureClients(t, f.candidate.admin)
	db := openReverseCandidateFixture(t, f.candidate.readerDSN)
	defer db.Close()
	return scylladb.WithScyllaMySQLCurrentCheckpoint(t.Context(), db, f.intent, f.stage, history, scope, use)
}

func (f checkpointReadFixture) refuse(t *testing.T, scope scylladb.ScyllaMySQLCheckpointScope, history string) {
	t.Helper()
	called := false
	if err := f.read(t, scope, history, func(runstore.WorkspaceCheckpointReader) error { called = true; return nil }); err == nil || called {
		t.Fatal("unverified checkpoint reader exposed a manifest")
	}
}

func (f checkpointReadFixture) restore(t *testing.T, current string) {
	t.Helper()
	wrong := f.scope
	wrong.NodeAttempt = 1
	f.refuse(t, wrong, f.history)
	wrong = f.scope
	wrong.ResponsibleUserID++
	f.refuse(t, wrong, f.history)
	wrong = f.scope
	wrong.RunnerOwnerID++
	f.refuse(t, wrong, f.history)
	wrong = f.scope
	wrong.RunnerID = "other-runner"
	f.refuse(t, wrong, f.history)
	wrong = f.scope
	wrong.ProjectID = "other-project"
	f.refuse(t, wrong, f.history)
	f.refuse(t, f.scope, strings.Repeat("a", 64))
	wrongStage := f
	wrongStage.stage = strings.Repeat("b", 64)
	wrongStage.refuse(t, f.scope, f.history)
	table := quoteReverseCandidateFixtureName(f.candidate.binding.Database) + "." + executionstorage.ScyllaCheckpointCurrent
	const readerAccount = "'reverse_e2e_reader'@'%'"
	f.candidate.exec(t, "GRANT INSERT ON "+table+" TO "+readerAccount)
	f.refuse(t, f.scope, f.history)
	f.candidate.exec(t, "REVOKE INSERT ON "+table+" FROM "+readerAccount)
	mysqlExecFixture(t, f.candidate.admin, "UPDATE runners SET status='online' WHERE id=?", f.scope.RunnerID)
	f.refuse(t, f.scope, f.history)
	mysqlExecFixture(t, f.candidate.admin, "UPDATE runners SET status='offline' WHERE id=?", f.scope.RunnerID)
	awaitReverseCandidateFixtureClients(t, f.candidate.admin)
	db := openReverseCandidateFixture(t, f.candidate.readerDSN)
	head, err := scylladb.VerifyScyllaMySQLRecoveryHead(t.Context(), db, f.intent, f.stage, f.history, f.scope)
	db.Close()
	if err != nil || head.ArchiveID != strings.ReplaceAll(current, "-", "") || head.NodeAttempt != 2 || head.CleanupWitness != strings.Repeat("c", 64) || head.RunnerID != f.scope.RunnerID || !head.Valid() {
		t.Fatalf("missing approved Runner recovery coordinates: %v", err)
	}
	dest := filepath.Join(t.TempDir(), "restore")
	var escaped runstore.WorkspaceCheckpointReader
	var partial io.ReadCloser
	expected := reverseRowsCheckpointBody(t, 2)
	err = f.read(t, f.scope, f.history, func(reader runstore.WorkspaceCheckpointReader) error {
		escaped = reader
		if _, ok := reader.(runstore.Workspaces); ok {
			return errors.New("checkpoint reader exposed workspace writes")
		}
		if _, found := reader.WorkspaceCheckpoint("other"); found {
			return errors.New("cross-Run checkpoint visible")
		}
		if _, err := reader.OpenWorkspaceCheckpointArchive("other"); err == nil {
			return errors.New("cross-Run checkpoint readable")
		}
		meta, found := reader.WorkspaceCheckpoint(f.scope.RunID)
		if !found || meta.ArchiveID != current || meta.RunID != f.scope.RunID || meta.ArchiveBytes != int64(len(expected)) || meta.ArchiveChunks != 2 || meta.SHA256 != scyllaReverseReceiptDigest(expected) ||
			meta.SavedAt == nil || meta.LeaseToken != "" || meta.LeaseUntil != nil || meta.RestoreStatus != "" || meta.RestoreStarted != nil || !meta.LastUsedAt.IsZero() {
			return errors.New("wrong current checkpoint or synthetic runtime authority")
		}
		raw, err := json.Marshal(meta)
		if err != nil || bytes.Contains(raw, []byte(current)) || bytes.Contains(raw, []byte(meta.SHA256)) {
			return errors.New("published internal archive coordinates")
		}
		partial, err = reader.OpenWorkspaceCheckpointArchive(f.scope.RunID)
		if err != nil {
			return err
		}
		if _, err := io.ReadFull(partial, make([]byte, 3)); err != nil {
			return err
		}
		return runstore.ReadWorkspaceCheckpoint(t.Context(), reader, f.scope.RunID, func(source io.Reader) error {
			return runtime.RestoreWorkspaceCheckpointFrom(dest, source)
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	if escaped == nil || partial == nil {
		t.Fatal("verified consumer was not invoked")
	}
	defer partial.Close()
	if _, ok := escaped.WorkspaceCheckpoint(f.scope.RunID); ok {
		t.Fatal("manifest outlived the read transaction")
	}
	if n, err := partial.Read(make([]byte, 1)); n != 0 || !errors.Is(err, context.Canceled) {
		t.Fatal("buffered bytes outlived the read transaction")
	}
	file, err := os.ReadFile(filepath.Join(dest, "result.bin"))
	if err != nil || !bytes.Equal(file, reverseRowsCheckpointFile(2)) {
		t.Fatalf("restore did not select approved attempt: %v", err)
	}
	t.Log("CHECKPOINT_REWORK restored approved SQL 060 archive into an isolated workspace using the independent reader")
}
