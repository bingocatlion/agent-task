// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"strings"
	"testing"
)

func TestVerifiedRunnerObservation_NormalizesEvidenceBeforeRedaction(t *testing.T) {
	left, right := "mt_"+strings.Repeat("a", 24), strings.Repeat("b", 24)
	in := DispatchUpdate{RunID: "run-test", Status: "succeeded", Result: "proof\n" + left + "\x00" + right}
	out := VerifiedRunnerObservation(in)
	if strings.Contains(out.Evidence, left+right) || strings.ContainsRune(out.Evidence, 0) ||
		!strings.Contains(out.Evidence, "proof") || !strings.Contains(out.Evidence, "[REDACTED]") {
		t.Fatal("Runner evidence must preserve the output marker and redact a credential split by a NUL byte")
	}
}
