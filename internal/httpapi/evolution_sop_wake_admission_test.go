// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"

	"gorm.io/gorm"
)

func TestEvolutionManualOptimizationWakesOnlyOnAdmission(t *testing.T) {
	for _, tc := range []struct {
		name             string
		configureModel   bool
		seedRun          bool
		failProposal     bool
		queueBehindDraft bool
		wantStatus       int
		wantReason       string
	}{
		{name: "missing credential", seedRun: true, wantStatus: http.StatusBadRequest, wantReason: "凭据"},
		{name: "missing settled sample", configureModel: true, wantStatus: http.StatusConflict, wantReason: "样本"},
		{name: "proposal write rollback", configureModel: true, seedRun: true, failProposal: true,
			wantStatus: http.StatusBadRequest, wantReason: "fixture proposal write failed"},
		{name: "accepted queue entry", configureModel: true, seedRun: true, queueBehindDraft: true, wantStatus: http.StatusAccepted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
			t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
			env := newEvoTestEnv(t)
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			actor := domain.User{ID: 902321, LoginName: "manual-optimization-owner"}
			must(env.store.PutUser(actor))
			project, found := env.store.Project(env.wf.ProjectID)
			if !found {
				t.Fatal("missing fixture project")
			}
			project.OwnerID = actor.ID
			must(env.store.PutProject(project))
			if tc.configureModel {
				_, err := env.store.UpdateUserCredentials(actor.ID, repo.UserCredentialUpdate{CodexAPIKey: "fixture-key"})
				must(err)
			}
			must(env.store.PutEvoPolicy(domain.EvoPolicy{
				AssetKind: domain.EvoAssetAgent, AssetID: env.agent.ID, ProjectID: project.ID, Level: domain.EvoLevelPropose,
			}))
			policy := domain.EvoSOPPolicy{
				ProjectID: project.ID, WorkflowID: env.wf.ID, Enabled: true, Model: "codex:fixture-model",
				BatchSize: 3, UpdatedBy: env.user.ID, ConsecutiveNoGain: 3, SleepStage: 1,
				SleepingUntil: time.Now().UTC().Add(time.Hour), SleepReason: "fixture backoff",
			}
			must(env.store.PutEvoSOPPolicy(policy))
			before := env.store.EvoSOPPolicy(project.ID, env.wf.ID)
			if tc.seedRun {
				env.seedRun(t, "manual-admission-sample", "succeeded", "succeeded", "")
			}
			if tc.queueBehindDraft {
				must(env.store.PutEvoProposal(domain.EvoProposal{
					ID: "existing-open-draft", ProjectID: project.ID, WorkflowID: env.wf.ID,
					FindingID: "other-finding", AssetKind: domain.EvoAssetAgent, AssetID: env.agent.ID,
					Status: domain.EvoProposalDrafting, CreatedBy: env.user.ID,
				}))
			}
			proposalWrites := 0
			if tc.failProposal {
				const callback = "reject fixture SOP proposal insert"
				must(env.store.DB.Callback().Create().Before("gorm:create").Register(callback, func(tx *gorm.DB) {
					if tx.Statement.Table == "evo_proposals" {
						proposalWrites++
						tx.AddError(errors.New("fixture proposal write failed"))
					}
				}))
				t.Cleanup(func() { must(env.store.DB.Callback().Create().Remove(callback)) })
			}

			response := requestJSONAuthed[map[string]any](t, env.router, actor, http.MethodPost,
				"/api/evolution/sops/"+env.wf.ID+"/optimize",
				map[string]string{"projectId": project.ID, "model": policy.Model}, tc.wantStatus)
			after := env.store.EvoSOPPolicy(project.ID, env.wf.ID)
			queue := env.store.EvoQueue(project.ID)
			if tc.queueBehindDraft {
				if !after.SleepingUntil.IsZero() || after.ConsecutiveNoGain != 0 || after.SleepStage != 0 ||
					after.UpdatedBy != before.UpdatedBy || after.Model != before.Model ||
					len(queue) != 1 || queue[0].Status != "queued" || response["queueId"] != queue[0].ID {
					t.Fatalf("accepted queue did not wake the same policy with its original owner: policy=%+v queue=%+v", after, queue)
				}
				return
			}
			reason, _ := response["error"].(string)
			if !strings.Contains(reason, tc.wantReason) {
				t.Fatalf("unexpected rejection: %v", response)
			}
			if tc.failProposal && proposalWrites != 1 {
				t.Fatalf("expected one unsuccessful proposal write, got %d", proposalWrites)
			}
			if !after.SleepingUntil.Equal(before.SleepingUntil) || !after.UpdatedAt.Equal(before.UpdatedAt) ||
				after.ConsecutiveNoGain != before.ConsecutiveNoGain || after.SleepStage != before.SleepStage ||
				after.SleepReason != before.SleepReason || after.UpdatedBy != before.UpdatedBy ||
				len(queue) != 0 || len(env.store.EvoProposals(project.ID, 20)) != 0 {
				t.Fatalf("rejected optimization changed the sleeping policy or created work: before=%+v after=%+v", before, after)
			}
		})
	}
}

func TestEvolutionManualOptimizationRejectsAReplacedSleepPolicy(t *testing.T) {
	env := newEvoTestEnv(t)
	policy := domain.EvoSOPPolicy{
		ProjectID: env.wf.ProjectID, WorkflowID: env.wf.ID, Enabled: true, UpdatedBy: env.user.ID,
		Model: "codex:old", SleepingUntil: time.Now().UTC().Add(time.Hour), SleepStage: 1,
	}
	if err := env.store.PutEvoSOPPolicy(policy); err != nil {
		t.Fatal(err)
	}
	observed := env.store.EvoSOPPolicy(policy.ProjectID, policy.WorkflowID)
	replacement := observed
	replacement.Model, replacement.SleepStage = "codex:new", 2
	if err := env.store.PutEvoSOPPolicy(replacement); err != nil {
		t.Fatal(err)
	}
	p := domain.EvoProposal{
		ID: "stale-proposal", ProjectID: policy.ProjectID, WorkflowID: policy.WorkflowID,
		AssetKind: domain.EvoAssetAgent, AssetID: env.agent.ID, Status: domain.EvoProposalDrafting, CreatedBy: env.user.ID,
	}
	if _, _, _, err := env.store.SubmitEvoProposalWakingSOP(p, "stale-queue", observed); !errors.Is(err, repo.ErrEvoStale) {
		t.Fatalf("expected concurrent policy replacement to reject wake, got %v", err)
	}
	current := env.store.EvoSOPPolicy(policy.ProjectID, policy.WorkflowID)
	if current.Model != replacement.Model || current.SleepStage != replacement.SleepStage ||
		!current.SleepingUntil.Equal(replacement.SleepingUntil) || len(env.store.EvoProposals(policy.ProjectID, 20)) != 0 {
		t.Fatalf("stale request overwrote the newer policy: %+v", current)
	}
}
