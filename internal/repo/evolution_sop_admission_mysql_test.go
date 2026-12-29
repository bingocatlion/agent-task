// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"

	"gorm.io/gorm"
)

func TestMySQLSOPWakeCommitsWithProposalAdmission(t *testing.T) {
	stores, id := admissionMySQLStores(t)
	writer, reader := stores[0], stores[1]
	projectID, workflowID := id+"-project", id+"-workflow"
	proposal := domain.EvoProposal{
		ID: id + "-proposal", ProjectID: projectID, WorkflowID: workflowID,
		AssetKind: domain.EvoAssetRule, AssetID: id, CreatedBy: 29, Status: domain.EvoProposalDrafting,
	}
	t.Cleanup(func() {
		for _, part := range []struct{ table, key, value string }{
			{"evo_proposals", "id", proposal.ID},
			{"asset_versions", "asset_id", id},
			{"evo_asset_gates", "asset_id", id},
			{"evo_sop_policies", "workflow_id", workflowID},
			{"rules", "id", id},
		} {
			if err := writer.DB.Table(part.table).Where(part.key+" = ?", part.value).Delete(map[string]any{}).Error; err != nil {
				t.Error(err)
			}
		}
	})
	if err := writer.PutRule(domain.RuleDefinition{ID: id, Name: "Policy wake fixture", Content: "Restore the expected state after a failed write."}); err != nil {
		t.Fatal(err)
	}
	policy := domain.EvoSOPPolicy{
		ProjectID: projectID, WorkflowID: workflowID, Enabled: true, BatchSize: 10, UpdatedBy: 23,
		Model: "codex:original", SleepingUntil: time.Now().UTC().Add(time.Hour), SleepStage: 2, ConsecutiveNoGain: 4,
	}
	if err := writer.PutEvoSOPPolicy(policy); err != nil {
		t.Fatal(err)
	}
	original := writer.EvoSOPPolicy(projectID, workflowID)
	newer := original
	newer.Model = "codex:replacement"
	if err := reader.PutEvoSOPPolicy(newer); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := writer.SubmitEvoProposalWakingSOP(proposal, id+"-queued", original); !errors.Is(err, ErrEvoStale) {
		t.Fatalf("expected replacement policy to reject old optimization, got %v", err)
	}
	current := writer.EvoSOPPolicy(projectID, workflowID)
	rejectedWrite := errors.New("reject fixture proposal")
	callback := "reject SOP wake test proposal " + id
	removedCallback := false
	defer func() {
		if !removedCallback {
			if err := writer.DB.Callback().Create().Remove(callback); err != nil {
				t.Error(err)
			}
		}
	}()
	if err := writer.DB.Callback().Create().Before("gorm:create").Register(callback, func(tx *gorm.DB) {
		if tx.Statement.Table == "evo_proposals" {
			tx.AddError(rejectedWrite)
		}
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := writer.SubmitEvoProposalWakingSOP(proposal, id+"-queued", current); !errors.Is(err, rejectedWrite) {
		t.Fatalf("expected new proposal insert to fail, got %v", err)
	}
	if err := writer.DB.Callback().Create().Remove(callback); err != nil {
		t.Fatal(err)
	}
	removedCallback = true
	unchanged := reader.EvoSOPPolicy(projectID, workflowID)
	if unchanged.Model != newer.Model || unchanged.UpdatedBy != policy.UpdatedBy ||
		!unchanged.SleepingUntil.Equal(current.SleepingUntil) || unchanged.SleepStage != current.SleepStage ||
		unchanged.ConsecutiveNoGain != current.ConsecutiveNoGain {
		t.Fatalf("failed proposal changed the authoritative policy: %+v", unchanged)
	}
	if _, found := reader.EvoProposal(proposal.ID); found {
		t.Fatal("failed proposal was committed")
	}
	admitted, queued, created, err := writer.SubmitEvoProposalWakingSOP(proposal, id+"-queued", current)
	if err != nil || !created || queued != nil || admitted.ID != proposal.ID {
		t.Fatalf("submit the same optimization after write recovery: created=%v err=%v", created, err)
	}
	woken := reader.EvoSOPPolicy(projectID, workflowID)
	saved, found := reader.EvoProposal(proposal.ID)
	if !found || saved.Status != domain.EvoProposalDrafting || woken.Model != newer.Model || woken.UpdatedBy != policy.UpdatedBy ||
		!woken.SleepingUntil.IsZero() || woken.SleepStage != 0 || woken.ConsecutiveNoGain != 0 {
		t.Fatalf("proposal and policy did not commit together: proposal found=%v policy=%+v", found, woken)
	}
}
