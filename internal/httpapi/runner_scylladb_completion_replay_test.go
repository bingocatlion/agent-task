// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore/scylladb"
)

type scyllaCompletionProbe struct {
	*scylladb.RunnerTasksRepo
	ctx       context.Context
	arrivals  chan struct{}
	proceed   chan struct{}
	calls     atomic.Int32
	committed atomic.Int32
}

func (p *scyllaCompletionProbe) CompleteRunnerTaskWithOutcome(id, runnerID string, attempt int, status string, exitCode *int,
	result, errMsg string, artifacts map[string]string, outputs *domain.RunnerTaskOutputs, now time.Time,
) (bool, error) {
	if p.calls.Add(1) <= 2 {
		p.arrivals <- struct{}{}
		select {
		case <-p.proceed:
		case <-p.ctx.Done():
			return false, p.ctx.Err()
		}
	}
	committed, err := p.RunnerTasksRepo.CompleteRunnerTaskWithOutcome(id, runnerID, attempt, status, exitCode, result, errMsg, artifacts, outputs, now)
	if committed {
		p.committed.Add(1)
	}
	return committed, err
}

func TestScyllaExecutionRunnerHTTPAcknowledgesExactOutputCompletion(t *testing.T) {
	f := newScyllaRunnerHTTPFixture(t)
	backend, ok := f.runnerAPI.taskStore.(*scylladb.RunnerTasksRepo)
	if !ok {
		t.Fatal("Runner API was not using ScyllaDB")
	}
	probe := &scyllaCompletionProbe{RunnerTasksRepo: backend, ctx: f.ctx, arrivals: make(chan struct{}, 2), proceed: make(chan struct{})}
	f.runnerAPI.taskStore = probe
	// Release both requests together after both have passed input validation.
	var release sync.Once
	t.Cleanup(func() { release.Do(func() { close(probe.proceed) }) })

	client := &http.Client{Timeout: 8 * time.Second}
	register := func(previous string) (string, string) {
		t.Helper()
		var identity struct{ RunnerID, SessionToken string }
		scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, "/runners/register", map[string]any{
			"runnerId": previous, "name": "artifact-receipt-runner", "os": "darwin", "arch": "arm64",
			"version": "99.0.0", "nativeSandboxAvailable": true,
			"runtimes": []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}},
		}, map[string]string{"Authorization": "Bearer " + f.personalToken}, http.StatusOK, &identity)
		if identity.RunnerID == "" || identity.SessionToken == "" {
			t.Fatal("Runner registration did not provide a session")
		}
		return identity.RunnerID, identity.SessionToken
	}
	runnerID, oldToken := register("")
	const output = "result.txt"
	const contents = "original bytes from the Runner upload"
	task := f.enqueueTerminal(t, runnerID, "output-ack-replay", "printf receipt", output)

	headers := func(token string, attempt int) map[string]string {
		return map[string]string{"Authorization": "Bearer " + token, domain.RunnerTaskAttemptHeader: strconv.Itoa(attempt)}
	}
	var leased struct{ Task domain.RunnerTask }
	scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, "/runners/tasks/claim",
		map[string]any{"availableRuntimes": []string{"terminal"}, "noWait": true, "supportsTaskAttempt": true},
		headers(oldToken, 0), http.StatusOK, &leased)
	if leased.Task.ID != task.ID || leased.Task.Attempt != 1 {
		t.Fatalf("wrong task was leased: ID=%q attempt=%d", leased.Task.ID, leased.Task.Attempt)
	}
	attempt := leased.Task.Attempt
	path := "/runners/tasks/" + task.ID
	scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, path+"/start", nil, headers(oldToken, attempt), http.StatusOK, nil)

	upload, err := http.NewRequestWithContext(f.ctx, http.MethodPut, f.server.URL+path+"/output-file?path="+output, strings.NewReader(contents))
	if err != nil {
		t.Fatal(err)
	}
	for name, value := range headers(oldToken, attempt) {
		upload.Header.Set(name, value)
	}
	upload.Header.Set("Content-Type", "application/octet-stream")
	reply, err := client.Do(upload)
	if err != nil {
		t.Fatal(err)
	}
	var blob domain.ArtifactBlob
	err = json.NewDecoder(reply.Body).Decode(&blob)
	_ = reply.Body.Close()
	if reply.StatusCode != http.StatusOK || err != nil || blob.ID != domain.RunnerOutputBlobID(task.ID, output, attempt) ||
		blob.Size != int64(len(contents)) {
		t.Fatalf("genuine Runner output upload did not return the exact blob: HTTP %d, %v", reply.StatusCode, err)
	}

	body := map[string]any{"status": domain.RunnerTaskSuccess, "exitCode": 0, "result": "script completed", "error": "",
		"artifacts": map[string]string{"inline.txt": "unchanged"}, "outputs": domain.RunnerTaskOutputs{
			FileBlobs: map[string]domain.ArtifactBlob{output: blob},
		}}
	wrongBlob := blob
	wrongBlob.Size++
	badOutput := map[string]any{"status": domain.RunnerTaskSuccess, "outputs": domain.RunnerTaskOutputs{
		FileBlobs: map[string]domain.ArtifactBlob{output: wrongBlob},
	}}
	scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, path+"/complete", badOutput,
		headers(oldToken, attempt), http.StatusBadRequest, nil)
	if probe.calls.Load() != 0 {
		t.Fatal("initial completion skipped live artifact verification")
	}

	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	outcome := make(chan error, 2)
	for range 2 {
		go func() {
			request, err := http.NewRequestWithContext(f.ctx, http.MethodPost, f.server.URL+path+"/complete", bytes.NewReader(encoded))
			if err != nil {
				outcome <- err
				return
			}
			request.Header.Set("Content-Type", "application/json")
			for key, value := range headers(oldToken, attempt) {
				request.Header.Set(key, value)
			}
			response, err := client.Do(request)
			if err != nil {
				outcome <- err
				return
			}
			defer response.Body.Close()
			if response.StatusCode != http.StatusOK {
				outcome <- fmt.Errorf("concurrent completion acknowledged with HTTP %d", response.StatusCode)
				return
			}
			outcome <- nil
		}()
	}
	for range 2 {
		select {
		case <-probe.arrivals:
		case err := <-outcome:
			t.Fatalf("request completed before both reached the terminal write: %v", err)
		case <-f.ctx.Done():
			t.Fatal(f.ctx.Err())
		}
	}
	release.Do(func() { close(probe.proceed) })
	for range 2 {
		if err := <-outcome; err != nil {
			t.Fatal(err)
		}
	}
	if probe.calls.Load() != 2 || probe.committed.Load() != 1 {
		t.Fatalf("the concurrent attempts did not identify exactly one new terminal commit: calls=%d commits=%d",
			probe.calls.Load(), probe.committed.Load())
	}

	finished, found := f.tasks.RunnerTask(task.ID)
	if !found || finished.CompletedAt == nil || finished.Attempt != attempt || finished.LeaseOwner != "" ||
		finished.Status != domain.RunnerTaskSuccess || finished.Outputs == nil || finished.Outputs.FileBlobs[output] != blob {
		t.Fatal("expected original persisted terminal receipt")
	}
	scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, path+"/complete", body,
		headers(oldToken, attempt), http.StatusOK, nil)
	for _, change := range []struct {
		field string
		value any
	}{
		{"status", domain.RunnerTaskFailed},
		{"exitCode", 7},
		{"result", "changed result"},
		{"error", "changed error"},
		{"artifacts", map[string]string{"inline.txt": "changed inline artifact"}},
		{"outputs", badOutput["outputs"]},
	} {
		t.Run(change.field, func(t *testing.T) {
			altered := make(map[string]any, len(body))
			for key, value := range body {
				altered[key] = value
			}
			altered[change.field] = change.value
			scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, path+"/complete", altered,
				headers(oldToken, attempt), http.StatusConflict, nil)
		})
	}
	scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, path+"/complete", body,
		headers(oldToken, attempt+1), http.StatusConflict, nil)
	_, otherToken := register("")
	scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, path+"/complete", body,
		headers(otherToken, attempt), http.StatusConflict, nil)
	renewedID, token := register(runnerID)
	if renewedID != runnerID || token == oldToken {
		t.Fatal("registration did not rotate the same Runner identity")
	}
	scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, path+"/complete", body,
		headers(oldToken, attempt), http.StatusUnauthorized, nil)
	scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, path+"/complete", body,
		headers(token, attempt), http.StatusOK, nil)
	scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPut, path+"/output-file?path="+output, "replacement",
		headers(token, attempt), http.StatusConflict, nil)
	scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodGet, path+"/input-file?path="+output, nil,
		headers(token, attempt), http.StatusConflict, nil)
	if probe.calls.Load() != 2 || probe.committed.Load() != 1 {
		t.Fatalf("read-only terminal retries entered the mutation path: calls=%d commits=%d", probe.calls.Load(), probe.committed.Load())
	}

	expiring := f.enqueueTerminal(t, runnerID, "expired-output-ack", "printf expired", output)
	unacknowledged, found, err := f.tasks.ClaimRunnerTask(runnerID, []string{"terminal"}, time.Now(), 500*time.Millisecond, true)
	if err != nil || !found || unacknowledged.ID != expiring.ID || unacknowledged.Attempt != 1 {
		t.Fatalf("could not claim the dedicated expiry fixture: %v", err)
	}
	// Asking for cancellation prevents the legacy fixture task from being
	// reclaimed, but expiration still does not prove that it returned.
	if err := f.tasks.CancelRunnerTask(expiring.ID, time.Now()); err != nil {
		t.Fatal(err)
	}
	awaitMongoWorkbench(t, f.ctx, "Runner lease expiry without a terminal acknowledgement", func() bool {
		if _, err := f.tasks.ExpireRunnerTasks(time.Now()); err != nil {
			t.Fatal(err)
		}
		value, found := f.tasks.RunnerTask(expiring.ID)
		return found && value.Status == domain.RunnerTaskFailed && value.Error == runnertaskstore.LeaseExpiredFailure
	})
	scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, "/runners/tasks/"+expiring.ID+"/complete",
		map[string]any{"status": domain.RunnerTaskFailed, "error": runnertaskstore.LeaseExpiredFailure},
		headers(token, 1), http.StatusConflict, nil)

	scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, "/runners/deregister", nil,
		headers(token, attempt), http.StatusOK, nil)
	scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, path+"/complete", body,
		headers(token, attempt), http.StatusUnauthorized, nil)
	if stored, found := f.tasks.RunnerTask(task.ID); !found || stored.CompletedAt == nil || !stored.CompletedAt.Equal(*finished.CompletedAt) ||
		stored.Result != finished.Result || stored.Outputs == nil || stored.Outputs.FileBlobs[output] != blob {
		t.Fatal("HTTP replay changed the original terminal receipt or artifact reference")
	}
	storedBlob, input, err := f.artifacts.OpenArtifactBlob(f.ctx, task.RunID, blob.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	data, err := io.ReadAll(input)
	if err != nil || storedBlob != blob || string(data) != contents {
		t.Fatalf("original artifact did not survive the receipt retries: %v", err)
	}
}
