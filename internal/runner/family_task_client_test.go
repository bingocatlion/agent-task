//go:build darwin || linux

// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/httpapi"
	"agentflow/internal/repo"
	"agentflow/internal/runnertaskstore"
)

type cliFamilyFixture struct {
	runnertaskstore.Store
	mu sync.Mutex

	offer                                   runnertaskstore.FamilyOffer
	task                                    domain.RunnerTask
	claim                                   runnertaskstore.FamilyClaim
	delivery, renewals, starts, completions int
	events                                  []domain.RunnerTaskEvent
	blob                                    domain.ArtifactBlob
	outcome                                 domain.RunnerTask
}

func (*cliFamilyFixture) FamilyTasksEnabled() bool { return true }
func (f *cliFamilyFixture) OfferFamilyTask(_ context.Context, _ domain.Runner, _ int64) (runnertaskstore.FamilyOffer, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.delivery != 0 {
		return runnertaskstore.FamilyOffer{}, 0, nil
	}
	return f.offer, 1, nil
}

func (f *cliFamilyFixture) authorize(runner domain.Runner, claim runnertaskstore.FamilyClaim) error {
	if runner.ID != f.task.RunnerID || claim != f.claim {
		return runnertaskstore.ErrLeaseLost
	}
	return nil
}

func (f *cliFamilyFixture) ClaimFamilyTask(_ context.Context, runner domain.Runner, claim runnertaskstore.FamilyClaim, _ time.Duration) (domain.RunnerTask, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.delivery == 0 {
		if claim.FamilyOffer != f.offer || claim.Operation == "" {
			return domain.RunnerTask{}, runnertaskstore.ErrTaskConflict
		}
		f.claim = claim
	}
	if err := f.authorize(runner, claim); err != nil {
		return domain.RunnerTask{}, err
	}
	f.delivery++
	return f.task, nil
}

func (f *cliFamilyFixture) StartFamilyTask(_ context.Context, runner domain.Runner, claim runnertaskstore.FamilyClaim) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.authorize(runner, claim); err != nil {
		return err
	}
	f.starts++
	f.task.Status = domain.RunnerTaskRunning
	return nil
}

func (f *cliFamilyFixture) RenewFamilyTask(_ context.Context, runner domain.Runner, claim runnertaskstore.FamilyClaim, previous time.Time, _ time.Duration) (time.Time, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.authorize(runner, claim); err != nil || !previous.Equal(*f.task.LeaseUntil) {
		return time.Time{}, runnertaskstore.ErrLeaseLost
	}
	next := previous.Add(time.Second)
	f.renewals++
	f.task.LeaseUntil = &next
	return next, nil
}

func (f *cliFamilyFixture) ControlFamilyTask(_ context.Context, runner domain.Runner, claim runnertaskstore.FamilyClaim) (domain.RunnerTask, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.task, f.authorize(runner, claim)
}

func (f *cliFamilyFixture) CompleteFamilyTask(_ context.Context, runner domain.Runner, claim runnertaskstore.FamilyClaim, outcome domain.RunnerTask) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.authorize(runner, claim); err != nil {
		return err
	}
	f.completions++
	f.outcome = outcome
	return nil
}

func (f *cliFamilyFixture) AppendFamilyTaskEvents(_ context.Context, runner domain.Runner, claim runnertaskstore.FamilyClaim, events []domain.RunnerTaskEvent) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.authorize(runner, claim); err != nil {
		return 0, err
	}
	appended := 0
	for _, event := range events {
		exists := false
		for _, prior := range f.events {
			exists = exists || prior.Seq == event.Seq
		}
		if !exists {
			f.events = append(f.events, event)
			appended++
		}
	}
	return appended, nil
}

func (f *cliFamilyFixture) UploadFamilyTaskOutput(_ context.Context, runner domain.Runner, claim runnertaskstore.FamilyClaim, path string, body io.Reader) (domain.ArtifactBlob, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.authorize(runner, claim); err != nil {
		return domain.ArtifactBlob{}, err
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return domain.ArtifactBlob{}, err
	}
	if path != "result.txt" || string(data) != "from original workspace" {
		return domain.ArtifactBlob{}, errors.New("wrong output for family script")
	}
	sum := sha256.Sum256(data)
	f.blob = domain.ArtifactBlob{ID: domain.RunnerOutputBlobID(claim.TaskID, path, 1), Size: int64(len(data)), SHA256: hex.EncodeToString(sum[:])}
	return f.blob, nil
}

func TestRunnerFamilyPollExecutesAndReportsAcrossLostResponses(t *testing.T) {
	root := t.TempDir()
	const rootID, childID, runnerID = "run-sc-test-family", "run-sop-test-child", "family-cli-fixture"
	proof, err := bindRunnerWorkspace(root, rootID)
	if err != nil {
		t.Fatal(err)
	}
	workspace := filepath.Join(root, "runs", rootID, boundWorkspaceChild)
	if err := os.WriteFile(filepath.Join(workspace, "input"), []byte("from original workspace"), 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const token = "afr_local-family-cli-fixture"
	tokenHash := sha256.Sum256([]byte(token))
	if err := store.RegisterRunner(domain.Runner{ID: runnerID, Name: "Family CLI", OS: runtime.GOOS, SessionTokenHash: hex.EncodeToString(tokenHash[:])}, false); err != nil {
		t.Fatal(err)
	}
	id := domain.RunnerFamilyScriptTaskPrefix + strings.Repeat("a", 64)
	initialDeadline := time.Now().Add(time.Minute).Truncate(time.Millisecond)
	fixture := &cliFamilyFixture{Store: store, offer: runnertaskstore.FamilyOffer{RootID: rootID, TaskID: id, Generation: 7},
		task: domain.RunnerTask{ID: id, RunID: childID, NodeID: "shell", RunnerID: runnerID, Provider: "terminal", Attempt: 1,
			Status: domain.RunnerTaskLeased, LeaseOwner: runnerID, LeaseUntil: &initialDeadline,
			Workspace: "runs/" + rootID + "/workspace", Command: "cat input > result.txt; printf 'family stdout\\n'",
			Sandbox: &domain.RunnerSandboxSpec{Profile: domain.SandboxProfile{ID: "family-cli-sandbox", Name: "Family CLI", Driver: domain.SandboxDriverNative}},
			Invocation: &domain.RunnerInvocation{RunID: childID, NodeID: "shell", InvocationID: id, WorkspaceRunID: rootID, RequireWorkspaceIdentity: true,
				ArtifactTransfer: true, ReportOutputs: true, OutputFiles: []string{"result.txt"}}}}
	handler := httpapi.NewFixedRunnerLeaseHandler(store, fixture)
	var claimRequests atomic.Int32
	var missedCompletion, missedEvents atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == familyTaskPath+id+"/claim" && claimRequests.Add(1) <= 3 ||
			r.URL.Path == familyTaskPath+id+"/complete" && missedCompletion.CompareAndSwap(false, true) ||
			r.URL.Path == familyTaskPath+id+"/events" && missedEvents.CompareAndSwap(false, true) {
			result := httptest.NewRecorder()
			handler.ServeHTTP(result, r)
			if result.Code >= 400 {
				t.Errorf("fixture failed before simulating a lost response: %s %d", r.URL.Path, result.Code)
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	daemon, err := New(Config{ServerURL: server.URL, BootstrapToken: "isolated-fixture", StatePath: filepath.Join(t.TempDir(), "state.json"), DefaultWorkspaceRoot: root,
		DisableAutoUpdate: true, LongPollTimeout: time.Second, MaxConcurrency: 1})
	if err != nil {
		t.Fatal(err)
	}
	daemon.client.SetSession(token)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ready, premature, err := daemon.client.WaitForTask(ctx, ClaimRequest{AvailableRuntimes: []string{"terminal"}, Capacity: 1, NoWait: true})
	if err != nil || !ready || premature != nil {
		t.Fatalf("preflight did not report unclaimed family work: %t %v", ready, err)
	}
	if lost, found, err := daemon.claimTaskUncoordinated(ctx, []string{"terminal"}, 1); err == nil || found || lost != nil {
		t.Fatalf("the Runner accepted an unconfirmed claim: %t %v", found, err)
	}
	if ready, _, err := daemon.client.WaitForTask(ctx, ClaimRequest{AvailableRuntimes: []string{"terminal"}, Capacity: 1}); err != nil || !ready {
		t.Fatalf("the next poll did not recover the outstanding claim: %t %v", ready, err)
	}
	task, found, err := daemon.claimTaskUncoordinated(ctx, []string{"terminal"}, 1)
	if err != nil || !found || task == nil || task.ID != id {
		t.Fatalf("main claim path missed the original offer: %t %v", found, err)
	}
	daemon.executeTask(ctx, *task)
	fixture.mu.Lock()
	defer fixture.mu.Unlock()
	if fixture.delivery != 4 || fixture.starts != 1 || fixture.renewals < 1 || fixture.completions != 2 {
		t.Fatalf("unexpected claims=%d starts=%d renewals=%d completions=%d", fixture.delivery, fixture.starts, fixture.renewals, fixture.completions)
	}
	if fixture.outcome.Status != domain.RunnerTaskSuccess || fixture.outcome.Outputs == nil ||
		fixture.outcome.Outputs.FileBlobs["result.txt"] != fixture.blob || fixture.blob.ID == "" ||
		fixture.outcome.Outputs.WorkspaceIdentity != proof {
		t.Fatalf("family completion lost the exact workspace and output: %+v", fixture.outcome)
	}
	var stdout bool
	for _, event := range fixture.events {
		stdout = stdout || event.Type == "stdout" && strings.Contains(event.Data, "family stdout")
	}
	if !stdout || !missedEvents.Load() || daemon.client.familyExecution(id) != nil {
		t.Fatal("the real shell log or local task release was missing")
	}
}
