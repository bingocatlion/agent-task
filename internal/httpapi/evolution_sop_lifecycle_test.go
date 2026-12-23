package httpapi

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"agentflow/internal/domain"
)

func TestEvolutionSOPRevokedWriterCannotRefineOrResumeAutomation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
		t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
		env := newEvoTestEnv(t)
		const projectID = "evo-p"
		formerWriter := domain.User{ID: 900102, LoginName: "former-sop-writer", CodexAPIKey: "fixture-key"}
		must := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		must(env.store.PutUser(formerWriter))
		project, ok := env.store.Project(projectID)
		if !ok {
			t.Fatal("fixture project missing")
		}
		project.OwnerID = env.user.ID
		project.Members = []domain.ProjectMember{{UserID: formerWriter.ID, Role: domain.ProjectRoleMember}}
		must(env.store.PutProject(project))

		now := time.Now().UTC()
		const model = "codex:fixture-model"
		must(env.store.PutEvoSOPPolicy(domain.EvoSOPPolicy{
			ProjectID: projectID, WorkflowID: env.wf.ID, Enabled: true, Model: model,
			BatchSize: 3, UpdatedBy: formerWriter.ID, ConsecutiveNoGain: 2,
		}))
		source := env.seedRun(t, "revoked-writer-source", "succeeded", "succeeded", "")
		env.seedRun(t, "revoked-writer-batch-2", "succeeded", "succeeded", "")
		env.seedRun(t, "revoked-writer-batch-3", "succeeded", "succeeded", "")
		finding := domain.EvoFinding{
			ID: "revoked-writer-finding", ProjectID: projectID, WorkflowIDs: []string{env.wf.ID},
			AssetKind: domain.EvoAssetAgent, AssetID: env.agent.ID, Status: domain.EvoFindingOpen,
			Title: "Candidate for an existing finding", SampleRunIDs: []string{source.ID},
		}
		must(env.store.PutEvoFinding(finding))
		proposal := domain.EvoProposal{
			ID: "revoked-writer-proposal", ProjectID: projectID, WorkflowID: env.wf.ID, FindingID: finding.ID,
			AssetKind: domain.EvoAssetAgent, AssetID: env.agent.ID, AssetName: env.agent.Name,
			Title: "An unvalidated candidate", BaseContent: env.agent.Prompt, BaseHash: domain.ContentHash(env.agent.Prompt),
			CandidateContent: env.agent.Prompt + "\nCandidate change.", Model: model,
			Status: domain.EvoProposalValidating, ExpectedReplays: 1, CreatedBy: formerWriter.ID,
		}
		must(env.store.PutEvoProposal(proposal))
		env.seedReplay(t, proposal.ID, source.ID, domain.Run{
			ID: "revoked-writer-replay", WorkflowID: env.wf.ID, WorkflowSnapshot: env.wf, Status: "failed",
			Nodes: map[string]*domain.NodeRun{"code": {NodeID: "code", Status: "failed"}},
		})

		// The monitor processes the replay result after the proposal author loses write access.
		project, ok = env.store.Project(projectID)
		if !ok || !project.HasWritableMember(formerWriter.ID) {
			t.Fatal("proposal author did not start as a project writer")
		}
		project.Members = []domain.ProjectMember{{UserID: formerWriter.ID, Role: domain.ProjectRoleViewer}}
		must(env.store.PutProject(project))
		project, ok = env.store.Project(projectID)
		if !ok || !project.HasMember(formerWriter.ID) || project.HasWritableMember(formerWriter.ID) {
			t.Fatal("proposal author must retain read access after losing write access")
		}
		calls := make(chan int64, 1)
		setEvoImproveForTest(func(_ context.Context, _ domain.EvoProposal, _, _ string, actor domain.User) (string, error) {
			select {
			case calls <- actor.ID:
			default:
			}
			return "", errors.New("stop after recording improver invocation")
		})
		t.Cleanup(func() { setEvoImproveForTest(nil) })
		env.h.sweepReplays(now)
		synctest.Wait()

		proposalURL := "/api/evolution/proposals/" + proposal.ID
		detail := requestJSONAuthed[domain.EvoProposal](t, env.router, formerWriter, http.MethodGet, proposalURL, nil, http.StatusOK)
		if detail.Status != domain.EvoProposalFailed || detail.RefineRound != 0 || len(detail.RefineHistory) != 0 ||
			detail.CandidateContent != proposal.CandidateContent || detail.Summary.Regressed != 1 {
			t.Fatalf("failed replay should settle without another attempt: %+v", detail)
		}
		if len(detail.Replays) != 1 || detail.Replays[0].RunID != "revoked-writer-replay" ||
			detail.Replays[0].Outcome != domain.EvoOutcomeRegressed {
			t.Fatalf("failed replay evidence was lost: %+v", detail.Replays)
		}
		if reopened, ok := env.store.EvoFinding(finding.ID); !ok || reopened.Status != domain.EvoFindingOpen {
			t.Fatalf("failed proposal did not reopen the finding: %+v", reopened)
		}

		sopURL := "/api/evolution/sops/" + env.wf.ID
		readSOP := func() domain.EvoSOPDetail {
			return requestJSONAuthed[domain.EvoSOPDetail](t, env.router, env.user, http.MethodGet, sopURL+"?projectId="+projectID, nil, http.StatusOK)
		}
		if sleeping := readSOP(); sleeping.Stage != domain.EvoSOPStageSleeping || sleeping.ConsecutiveNoGain != 3 ||
			sleeping.LastProposal == nil || sleeping.LastProposal.ID != proposal.ID {
			t.Fatalf("failed candidate did not appear in the sleeping SOP: %+v", sleeping)
		}
		requestJSONAuthed[map[string]string](t, env.router, formerWriter, http.MethodPost, sopURL+"/wake",
			map[string]string{"projectId": projectID}, http.StatusForbidden)
		woken := requestJSONAuthed[domain.EvoSOPPolicy](t, env.router, env.user, http.MethodPost, sopURL+"/wake",
			map[string]string{"projectId": projectID}, http.StatusOK)
		synctest.Wait()
		if woken.UpdatedBy != formerWriter.ID || woken.Model != model || woken.ConsecutiveNoGain != 0 || !woken.SleepingUntil.IsZero() {
			t.Fatalf("wake should reset backoff and preserve the configured actor and model: %+v", woken)
		}
		if cooling := readSOP(); cooling.PendingRuns != 3 || !strings.Contains(cooling.AutoBlockReason, "冷却中") {
			t.Fatalf("failed attempt consumed the batch or lost its cooldown: %+v", cooling)
		}

		// A new business run clears the failed attempt's cooldown but cannot restore permissions.
		time.Sleep(time.Second)
		env.seedRun(t, "revoked-writer-new-business-run", "succeeded", "succeeded", "")
		env.h.sweepSOPBatches(time.Now().UTC())
		synctest.Wait()
		if blocked := readSOP(); blocked.PendingRuns != 3 || !strings.Contains(blocked.AutoBlockReason, "已失去项目写权限") {
			t.Fatalf("SOP did not surface the configured writer's revoked permission: %+v", blocked)
		}
		select {
		case actorID := <-calls:
			t.Fatalf("revoked writer triggered an improver call with actor %d", actorID)
		default:
		}
		if proposals := env.store.EvoProposals(projectID, 20); len(proposals) != 1 {
			t.Fatalf("wake or sweep created another proposal: %+v", proposals)
		}
		if live, ok := env.store.Agent(env.agent.ID); !ok || live.Prompt != env.agent.Prompt {
			t.Fatal("failed candidate modified the live role")
		}
	})
}

func TestEvolutionRunningCanaryRejectsPlatformAdminForceRelease(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "evo-owner")
	env := newEvoTestEnv(t)
	if !env.store.IsPlatformAdmin(env.user.LoginName) {
		t.Fatal("fixture user must be a platform administrator")
	}
	p := env.seedPendingProposal(t, "force-release-running-canary")
	approvalURL := "/api/evolution/proposals/" + p.ID + "/approve"
	trial := requestJSONAuthed[domain.EvoProposal](t, env.router, env.user, http.MethodPost, approvalURL,
		map[string]any{"mode": "canary", "percent": 30}, http.StatusOK)
	if trial.Status != domain.EvoProposalCanary || trial.Canary == nil || trial.Canary.Status != domain.EvoCanaryRunning {
		t.Fatalf("expected running canary: %+v", trial)
	}
	versions := env.store.AssetVersions(domain.EvoAssetAgent, env.agent.ID)

	failure := requestJSONAuthed[map[string]string](t, env.router, env.user, http.MethodPost, approvalURL,
		map[string]any{"mode": "release", "force": true}, http.StatusConflict)
	if !strings.Contains(failure["error"], "灰度尚未通过") {
		t.Fatalf("force-release error = %q", failure["error"])
	}
	current, ok := env.store.EvoProposal(p.ID)
	if !ok || current.Status != domain.EvoProposalCanary || current.Revision != trial.Revision ||
		!reflect.DeepEqual(current.Canary, trial.Canary) || current.ReleasedVersion != 0 || current.Watch != nil {
		t.Fatalf("refused force release changed the trial: %+v", current)
	}
	if live, ok := env.store.Agent(env.agent.ID); !ok || live.Prompt != p.BaseContent ||
		!reflect.DeepEqual(env.store.AssetVersions(domain.EvoAssetAgent, env.agent.ID), versions) {
		t.Fatal("refused force release changed the live prompt or its version history")
	}
}
