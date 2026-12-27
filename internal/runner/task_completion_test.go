// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"

	"agentflow/internal/domain"
)

func TestRunnerCompletionRetriesPreserveAttemptAndDeclaredArtifacts(t *testing.T) {
	const taskID = "task-with-receipts"
	outputs := domain.RunnerTaskOutputs{
		WorkspaceIdentity:       newWorkspaceNonce(),
		WorkspaceCleanupWitness: newWorkspaceNonce(),
		Files:                   map[string]string{"summary.txt": "completed"},
		FileBlobs:               map[string]domain.ArtifactBlob{"report.json": {ID: domain.RunnerOutputBlobID(taskID, "report.json", 3), Size: 2, SHA256: recoveryHash([]byte("{}"))}},
		Patches:                 map[string]string{"checkout": "changed report"},
		Recovered:               []string{"report.json ← generated/report.json"},
	}
	exit := 0
	original := CompleteRequest{Status: domain.RunnerTaskSuccess, ExitCode: &exit, Result: "published",
		Artifacts: map[string]string{"manifest.json": "{}"}, Outputs: &outputs}
	prunedOutputs := outputs
	prunedOutputs.Patches, prunedOutputs.Recovered = nil, nil
	pruned := original
	pruned.Outputs = &prunedOutputs

	for _, test := range []struct {
		name     string
		statuses []int
		payloads []CompleteRequest
		wantErr  error
	}{
		{name: "temporary failure", statuses: []int{503, 200}, payloads: []CompleteRequest{original, original}},
		{name: "size limit then temporary failure", statuses: []int{413, 503, 200}, payloads: []CompleteRequest{original, pruned, pruned}},
		{name: "rejected optional fields", statuses: []int{400, 200}, payloads: []CompleteRequest{original, pruned}},
		{name: "lease lost", statuses: []int{409}, payloads: []CompleteRequest{original}, wantErr: ErrTaskLeaseLost},
	} {
		t.Run(test.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := int(requests.Add(1)) - 1
				if n >= len(test.statuses) {
					t.Errorf("unexpected completion retry %d", n)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if r.Method != http.MethodPost || r.URL.Path != "/runners/tasks/"+taskID+"/complete" ||
					r.Header.Get(domain.RunnerTaskAttemptHeader) != "3" {
					t.Errorf("completion retry changed its operation or attempt")
				}
				var got CompleteRequest
				if err := json.NewDecoder(r.Body).Decode(&got); err != nil || !reflect.DeepEqual(got, test.payloads[n]) {
					t.Errorf("completion %d did not send the expected receipt: %v, %+v", n, err, got)
				}
				w.WriteHeader(test.statuses[n])
				if test.statuses[n] == http.StatusConflict {
					_, _ = w.Write([]byte(`{"error":"task lease lost"}`))
				}
			}))
			t.Cleanup(server.Close)
			d := &Daemon{client: NewClient(server.URL)}
			ctx := withRunnerTaskAttempt(t.Context(), 3)
			if err := d.reportTaskCompletion(ctx, taskID, original); !errors.Is(err, test.wantErr) {
				t.Fatalf("completion error = %v, want %v", err, test.wantErr)
			}
			if got := int(requests.Load()); got != len(test.statuses) {
				t.Errorf("made %d completion requests, want %d", got, len(test.statuses))
			}
			if len(outputs.Patches) != 1 || len(outputs.Recovered) != 1 {
				t.Fatal("retry mutated the original receipt")
			}
		})
	}
}
