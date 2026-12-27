// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionWorkflowReferenceFences(t *testing.T) {
	_, session, keyspace := testScyllaCatalog(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	base, err := ApplyCatalog(ctx, session, keyspace, true)
	assertScyllaCatalogInstalled(t, base, base.TargetVersion, err)
	if _, err := applyCatalog(ctx, session, keyspace, false, workflowReferenceCatalogSuffix); err == nil {
		t.Fatal("base catalog bypassed the workflow reference predecessor")
	}
	for _, apply := range []func(context.Context, *gocql.Session, string) (executionstorage.Audit, error){
		ApplyBusinessDomainCatalog, ApplyBusinessDomainAssignmentCatalog, ApplyBusinessReportProjectCatalog, ApplyBusinessReportIssueCatalog,
		ApplyInsightSourcesCatalog, ApplyInsightExecutionWriteCatalog, ApplyInsightSourceHistoryCatalog, ApplyInsightProjectHistoryCatalog,
		ApplyInsightManagementCatalog, ApplyNativeMRObservationsCatalog, ApplyNativeMRDiscoveryCatalog, ApplyBusinessReportRunCatalog, ApplyNativeMRTrackerCatalog,
	} {
		if base, err = apply(ctx, session, keyspace); err != nil {
			t.Fatal(err)
		}
	}
	installed, err := applyCatalog(ctx, session, keyspace, false, workflowReferenceCatalogSuffix)
	assertScyllaCatalogInstalled(t, installed, base.Version+1, err)
	if !slices.Equal(installed.History[:base.Version], base.History) || !isWorkflowReferenceCatalogRelease(installed.History[base.Version]) {
		t.Fatal("workflow reference release did not preserve the catalog ledger")
	}
	observed, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || !slices.Equal(observed.History, installed.History) {
		t.Fatalf("workflow reference release was not recognized on startup: %v", err)
	}
	runs, err := OpenRunsRepo(ctx, session, keyspace)
	if err != nil || !runs.nativeMRTracker {
		t.Fatalf("workflow reference release disabled the existing MR tracker: %v", err)
	}
	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	first := workflowReferenceFence{session: session, table: qualifiedTable(keyspace, workflowReferenceFenceTable)}
	second := workflowReferenceFence{session: peer, table: first.table}

	t.Run("replay-retains-outcome-through-close-and-reopen", func(t *testing.T) {
		command := referenceFenceCommand("first-dispatch", 0)
		nextCommand := referenceFenceCommand("second-dispatch", 0)
		part := workflowReferencePartition{workflow: "workflow-reference", generation: 1, shard: 0}
		if err := first.initialize(ctx, part); err != nil {
			t.Fatal(err)
		}
		if receipt, err := first.reserve(ctx, part, 0, command); err != nil || receipt.settled || receipt.command != command {
			t.Fatalf("first write did not reserve the original command: %+v %v", receipt, err)
		}
		deleteID := gocql.TimeUUID()
		frozen, err := second.transition(ctx, part, workflowReferenceHead{}, deleteID)
		if err != nil || !frozen.closed || frozen.epoch != 1 {
			t.Fatalf("could not freeze the open shard: %+v %v", frozen, err)
		}
		if err := first.initialize(ctx, part); err != nil {
			t.Fatal(err)
		}
		if head, err := first.head(ctx, part); err != nil || head != frozen {
			t.Fatalf("initialization reopened a frozen shard: %+v %v", head, err)
		}
		if replay, err := first.transition(ctx, part, workflowReferenceHead{}, deleteID); err != nil || replay != frozen {
			t.Fatalf("close replay did not recover the original transition: %+v %v", replay, err)
		}
		if drained, err := second.drained(ctx, part, frozen); err != nil || drained {
			t.Fatalf("a pending command was not visible to deletion: drained=%t err=%v", drained, err)
		}
		if _, err := second.reserve(ctx, part, 0, nextCommand); !errors.Is(err, errWorkflowReferenceStale) {
			t.Fatalf("a new request entered after the epoch was frozen: %v", err)
		}
		if before, err := second.reserve(ctx, part, 0, command); err != nil || before.settled || before.command != command {
			t.Fatalf("the original pending request did not survive the freeze: %+v %v", before, err)
		}
		wrong := command
		wrong.fingerprint = strings.Repeat("c", 64)
		if err := second.settleConfirmed(ctx, part, wrong); !errors.Is(err, errWorkflowReferenceInvalid) {
			t.Fatalf("a different request cleared the original reservation: %v", err)
		}
		if err := first.settleConfirmed(ctx, part, command); err != nil {
			t.Fatal(err)
		}
		if err := second.settleConfirmed(ctx, part, command); err != nil {
			t.Fatalf("the same confirmed outcome did not replay: %v", err)
		}
		if drained, err := second.drained(ctx, part, frozen); err != nil || !drained {
			t.Fatalf("settled receipt still prevented draining: drained=%t err=%v", drained, err)
		}
		if replay, err := first.reserve(ctx, part, 0, command); err != nil || !replay.settled {
			t.Fatalf("replaying the settled command created a new reservation: %+v %v", replay, err)
		}
		opened, err := first.transition(ctx, part, frozen, deleteID)
		if err != nil || opened.closed || opened.epoch != 2 {
			t.Fatalf("abort did not reopen the shard under a new epoch: %+v %v", opened, err)
		}
		if _, err := second.transition(ctx, part, workflowReferenceHead{}, deleteID); !errors.Is(err, errWorkflowReferenceStale) {
			t.Fatalf("the old close command changed the reopened epoch: %v", err)
		}
		if _, err := second.transition(ctx, part, opened, deleteID); !errors.Is(err, errWorkflowReferenceInvalid) {
			t.Fatalf("the finished delete operation started a different freeze: %v", err)
		}
		if _, err := second.drained(ctx, part, frozen); !errors.Is(err, errWorkflowReferenceStale) {
			t.Fatalf("a stale freeze still proved that the shard was drained: %v", err)
		}
		if receipt, err := second.reserve(ctx, part, opened.epoch, nextCommand); err != nil || receipt.settled {
			t.Fatalf("a new request could not acquire the reopened shard: %+v %v", receipt, err)
		}
		part.generation++
		if err := second.initialize(ctx, part); err != nil {
			t.Fatal(err)
		}
		if receipt, err := first.reserve(ctx, part, 0, command); err != nil || receipt.settled {
			t.Fatalf("the old workflow generation shadowed the new workflow: %+v %v", receipt, err)
		}
	})

	t.Run("concurrent-close-and-reservation-have-one-order", func(t *testing.T) {
		for generation := int64(1); generation <= 12; generation++ {
			part := workflowReferencePartition{workflow: "workflow-racing", generation: generation, shard: 0}
			command := referenceFenceCommand(fmt.Sprintf("race-%d", generation), part.shard)
			if err := first.initialize(ctx, part); err != nil {
				t.Fatal(err)
			}
			start := make(chan struct{})
			reserved := make(chan error, 1)
			go func() {
				<-start
				_, err := first.reserve(ctx, part, 0, command)
				reserved <- err
			}()
			close(start)
			frozen, freezeErr := second.transition(ctx, part, workflowReferenceHead{}, gocql.TimeUUID())
			reserveErr := <-reserved
			if freezeErr != nil || reserveErr != nil && !errors.Is(reserveErr, errWorkflowReferenceStale) {
				t.Fatalf("contest had an unknown result: freeze=%v reserve=%v", freezeErr, reserveErr)
			}
			drained, err := second.drained(ctx, part, frozen)
			if err != nil || drained != (reserveErr != nil) {
				t.Fatalf("contest did not serialize pending visibility: drained=%t freeze=%v reserve=%v read=%v", drained, freezeErr, reserveErr, err)
			}
		}
	})
}

func referenceFenceCommand(prefix string, shard int) workflowReferenceCommand {
	for suffix := 0; ; suffix++ {
		command := workflowReferenceCommand{kind: "dispatch", key: fmt.Sprintf("%s-%d", prefix, suffix),
			fingerprint: strings.Repeat("a", 64)}
		if _, bucket := command.address(); bucket == shard {
			command.op = gocql.TimeUUID()
			return command
		}
	}
}
