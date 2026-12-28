// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

func TestScyllaCutoverFamilyDependencyCensus(t *testing.T) {
	keys := newCutoverFamilyDependencies()
	run := domain.Run{ID: "family-run", ExecutionContext: domain.TelemetryContext{ProjectID: "family-project", ResponsibleUserID: 7},
		Nodes: map[string]*domain.NodeRun{"review": {Approval: &domain.NodeApproval{UserID: 9, Login: "reviewer"}}}}
	body, err := json.Marshal(run)
	if err != nil {
		t.Fatal(err)
	}
	graph := ScyllaMySQLReverseNativeRow{Columns: []string{`"kind"`, `"entry_id"`, `"payload"`},
		Cells: [][]byte{binary.BigEndian.AppendUint32(nil, uint32(runFamilyGraphKind)), []byte(run.ID), body}}
	if err := keys.capture(graph); err != nil {
		t.Fatal(err)
	}
	if len(keys.projects) != 1 || !keys.projects["family-project"] ||
		len(keys.accounts) != 2 || !keys.accounts[7] || !keys.accounts[9] {
		t.Fatal("the native graph did not identify the project, run owner and approver")
	}
	dependencies := executionstorage.ScyllaMySQLFamilyDependencies{
		Projects: []executionstorage.ScyllaMySQLFamilyProject{{ID: "family-project", OwnerID: 7,
			Members: []domain.ProjectMember{{UserID: 8, Role: domain.ProjectRoleMember}}}},
		Accounts: []executionstorage.ScyllaMySQLFamilyAccount{
			{ID: 7, CanonicalName: "owner", State: accountActive},
			{ID: 8, CanonicalName: "member", State: accountActive},
			{ID: 9, CanonicalName: "reviewer", State: accountRetired},
		},
	}
	digest, err := keys.verify(dependencies)
	if err != nil || !validMySQLHistorySHA256(digest) {
		t.Fatalf("could not bind the owner, roster and historical approver: %v", err)
	}
	for _, scenario := range []struct {
		name   string
		mutate func(*executionstorage.ScyllaMySQLFamilyDependencies)
	}{
		{"foreign project", func(s *executionstorage.ScyllaMySQLFamilyDependencies) { s.Projects[0].ID = "other-project" }},
		{"missing approver", func(s *executionstorage.ScyllaMySQLFamilyDependencies) { s.Accounts = s.Accounts[:2] }},
		{"ambiguous login", func(s *executionstorage.ScyllaMySQLFamilyDependencies) { s.Accounts[2].CanonicalName = "owner" }},
		{"staged account", func(s *executionstorage.ScyllaMySQLFamilyDependencies) { s.Accounts[2].State = accountStaged }},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			altered := dependencies
			altered.Projects = slices.Clone(dependencies.Projects)
			altered.Accounts = slices.Clone(dependencies.Accounts)
			scenario.mutate(&altered)
			if _, err := keys.verify(altered); !errors.Is(err, errCutoverFamilyReturnDependencies) {
				t.Fatalf("accepted incomplete or ambiguous dependencies: %v", err)
			}
		})
	}
	dependencies.Projects[0].Members[0].Role = domain.ProjectRoleViewer
	if changed, err := keys.verify(dependencies); err != nil || changed == digest {
		t.Fatalf("a changed project role must change the approved digest: %v", err)
	}
}
