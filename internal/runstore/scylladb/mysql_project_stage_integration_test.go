// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

func TestScyllaExecutionMySQLStageResumesProvisionalRows(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	repo, err := OpenRunsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	target := &mySQLScyllaTarget{candidate: MySQLScyllaCandidate{Administrator: ConnectionConfig{Keyspace: keyspace}},
		runs: repo, write: true}
	intent := MySQLScyllaProjectMigration{ProjectID: "original-project", BatchID: "retryable-claim",
		SourceIdentitySHA256: strings.Repeat("a", 64), SourceSHA256: strings.Repeat("b", 64), TargetIdentitySHA256: strings.Repeat("c", 64)}
	if err := RequireMySQLScyllaRuntimeAllowed(ctx, session, keyspace); err != nil {
		t.Fatalf("normal catalog is already fenced: %v", err)
	}
	if err := target.prepareClaim(ctx, intent); err != nil {
		t.Fatal(err)
	}
	if err := RequireMySQLScyllaRuntimeAllowed(ctx, session, keyspace); err == nil {
		t.Fatal("a staged import claim did not fence the ordinary execution runtime")
	}
	batch := intent.batchUUID()
	now := time.Now().UTC()
	origin := mySQLDispatchOrigin{Version: mySQLDispatchOriginVersion, CreatedAtNS: now.UnixNano(), BatchID: batch,
		SourceIdentitySHA256: intent.SourceIdentitySHA256, SourceSHA256: intent.SourceSHA256}
	originalID := "run-1727946487654321000"
	root := scyllaRunFixture(intent.ProjectID)
	root.ID, root.ExecutionContext.RunID, root.Events[0].RunID = originalID, originalID, originalID
	root.CreatedAt, root.UpdatedAt, root.Revision = now, now, 3
	root.Nodes["gate"].Status, root.Status = "succeeded", "succeeded"
	projection := mySQLStageProjection{root: root, commands: []runCommand{
		mySQLHistoryFixture(t, intent.ProjectID, "original", commandActive, originalID, origin, root),
		mySQLHistoryFixture(t, intent.ProjectID, "sealed", commandSealed, "", origin, domain.Run{}),
	}}
	first := projection.commands[0]
	if err := target.stageCommand(ctx, first); err != nil {
		t.Fatal(err)
	}
	rows := []executionstorage.MySQLMongoProofRow{
		{Kind: "fixture-proof", ID: "first", Encoded: []byte(`["original"]`)},
		{Kind: "fixture-proof", ID: "second", Encoded: []byte(`["original-other"]`)},
	}
	if err := target.stageProofRows(ctx, batch, rows[:1]); err != nil {
		t.Fatal(err)
	}
	// The first caller stopped after the authority LWT and before the alias,
	// index and additional proof were written. No runtime read can observe it.
	assertMySQLHistoryHidden(t, ctx, repo, originalID, runIDPrefix+first.address, intent.ProjectID)
	if _, err := repo.RunForDispatch(intent.ProjectID, first.key, first.fingerprint); !errors.Is(err, errMySQLRunImportPending) {
		t.Fatalf("partially staged command is readable or can be displaced: %v", err)
	}
	competing := intent
	competing.BatchID += "-foreign"
	if err := target.prepareClaim(ctx, competing); !errors.Is(err, errMySQLStageConflict) {
		t.Fatalf("competing batch crossed the provisional claim: %v", err)
	}
	if err := target.prepareClaim(ctx, intent); err != nil {
		t.Fatal(err)
	}
	if err := target.writeProjection(ctx, projection); err != nil {
		t.Fatalf("exact replay could not finish provisional command, alias and index: %v", err)
	}
	if err := target.stageProofRows(ctx, batch, rows); err != nil {
		t.Fatalf("exact replay could not resume original proof rows: %v", err)
	}
	stored, err := target.readProofRows(ctx, batch, len(rows))
	if err != nil || len(stored) != 2 || !bytes.Equal(stored[0].Encoded, rows[0].Encoded) || !bytes.Equal(stored[1].Encoded, rows[1].Encoded) {
		t.Fatalf("partial retry changed the original proof rows: %+v %v", stored, err)
	}
	forged := append([]executionstorage.MySQLMongoProofRow(nil), rows...)
	forged[0].Encoded = []byte(`["modified"]`)
	if err := target.stageProofRows(ctx, batch, forged); !errors.Is(err, errMySQLStageConflict) {
		t.Fatalf("retry replaced an original proof row instead of refusing the conflict: %v", err)
	}
	assertMySQLHistoryHidden(t, ctx, repo, originalID, runIDPrefix+first.address, intent.ProjectID)
}
