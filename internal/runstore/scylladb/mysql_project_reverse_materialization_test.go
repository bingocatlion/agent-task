// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"strings"
	"testing"
)

func TestScyllaRunnerHistoryMaterializationRefusesUnrepresentableRunTime(t *testing.T) {
	result, err := projectScyllaMySQLRunnerHistory(ScyllaMySQLReconciliationPlan{
		RunTimePrecisionGaps: map[string]int{"runs.created_at": 1},
	}, scyllaReconciliationEvidence{})
	if err == nil || !strings.Contains(err.Error(), "authoritative Run timestamps") || len(result.Rows) != 0 {
		t.Fatalf("Runner reconciliation proceeded with unrepresentable Run authority: %+v %v", result, err)
	}
}
