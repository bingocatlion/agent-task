// SPDX-License-Identifier: GPL-3.0-only

package scyllaworker

import (
	"testing"

	"agentflow/internal/runstore/scylladb"
)

func TestCommissionedWorkerOnlyReconcilesPinnedRun(t *testing.T) {
	worker := Service{RequireHeartbeat: true, FixedRunnerOnly: true}
	// No stores are installed. Even discovery would fail in heartbeat-only mode.
	worker.schedule(t.Context(), &workerScan{})
	for _, pin := range []string{"", "admitted"} {
		worker.PinnedRunID = pin
		if worker.allowsRun("") || worker.allowsRun("admitted") != (pin != "") {
			t.Fatalf("unexpected eligibility with pin %q", pin)
		}
		for _, other := range []string{"admitted-other", " admitted", "ADMITTED"} {
			if worker.allowsRun(other) {
				t.Fatalf("pin %q admitted %q", pin, other)
			}
			if err := worker.reconcile(t.Context(), scylladb.FixedAdmissionTicket{RunID: other}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, ordinary := range []Service{{}, {FixedRunnerOnly: true}, {RequireHeartbeat: true}} {
		if !ordinary.allowsRun("other") {
			t.Fatal("ordinary Worker inherited commissioned Run scope")
		}
	}
}
