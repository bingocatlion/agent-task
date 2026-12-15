// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
)

func testScyllaExecutionCapacitySmoke(t *testing.T, ctx context.Context, harness, base, project, workflow, runner string, owner *http.Cookie) {
	t.Helper()
	version := os.Getenv("MANTIS_EXECUTION_CAPACITY_BACKEND_VERSION")
	if version == "" {
		t.Fatal("set MANTIS_EXECUTION_CAPACITY_BACKEND_VERSION to the running ScyllaDB fixture version")
	}
	const sampleCount = 20
	const concurrency = 2
	batch := "rf1-" + strings.ToLower(rand.Text())
	var credential struct{ Token string }
	call := mongoExecutionHTTPCall(t, ctx)
	call(base, http.MethodPost, "/api/auth/tokens", map[string]any{"name": "RF1 execution capacity " + batch, "expiresInDays": 1},
		owner, http.StatusCreated, &credential)
	if credential.Token == "" {
		t.Fatal("the execution API did not issue the capacity smoke credential")
	}

	command := exec.CommandContext(ctx, "node", harness, "--execute", "--url", base, "--project", project, "--workflow", workflow,
		"--runner", runner, "--batch", batch, "--backend", "scylladb", "--backend-version", version,
		"--topology", "isolated RF1 development keyspace with two API processes, one Worker and one Runner",
		"--runs", strconv.Itoa(sampleCount), "--concurrency", strconv.Itoa(concurrency))
	command.Env = executionBinaryTestEnv("MANTIS_EXECUTION_CAPACITY_TOKEN=" + credential.Token)
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, commandErr := command.Output()
	if bytes.Contains(output, []byte(credential.Token)) || strings.Contains(stderr.String(), credential.Token) {
		t.Fatal("capacity harness returned confidential output")
	}

	var report scyllaCapacitySmokeReport
	if err := json.Unmarshal(output, &report); err != nil {
		t.Fatalf("RF1 capacity smoke did not produce a JSON receipt: %v (process: %v, stderr: %s)", err, commandErr, stderr.String())
	}
	if evidence := os.Getenv("MANTIS_EXECUTION_CAPACITY_EVIDENCE"); evidence != "" {
		file, err := os.OpenFile(evidence, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		_, writeErr := file.Write(output)
		if err := errors.Join(writeErr, file.Close()); err != nil {
			t.Fatal(err)
		}
		t.Logf("RF1 capacity smoke receipt saved to %s", evidence)
	}
	if report.Format != "mantis-execution-capacity-v1" || report.Fixture.Batch != batch || report.Timing.ServiceMetric != "execution_system" ||
		report.Workload.Runs != sampleCount || report.Workload.Concurrency != concurrency || len(report.Errors) != 0 ||
		report.Preflight.Attempted != sampleCount || report.Preflight.VerifiedAbsentWithTiming != sampleCount {
		t.Fatalf("RF1 capacity smoke receipt has incomplete fixture, timing or preflight evidence (process: %v, errors: %s)", commandErr, report.Errors)
	}

	created := make(map[string]string, sampleCount)
	runIDs := make(map[string]bool, sampleCount)
	for _, operation := range []struct {
		name   string
		status int
	}{
		{"dispatch_create", http.StatusCreated}, {"read_run", http.StatusOK},
		{"dispatch_replay", http.StatusCreated}, {"read_dispatch_key", http.StatusOK},
	} {
		result := report.Operations[operation.name]
		if result.Attempted != sampleCount || result.Verified != sampleCount || len(result.Samples) != sampleCount {
			t.Fatalf("RF1 capacity smoke %s verified %d of %d attempts, want %d", operation.name, result.Verified, result.Attempted, sampleCount)
		}
		seen := make(map[string]bool, sampleCount)
		for _, sample := range result.Samples {
			if !sample.Verified || len(sample.Errors) != 0 || sample.Status != operation.status || sample.RunID == "" ||
				sample.ServiceMS <= 0 || sample.ClientRoundTripMS <= 0 || sample.RequestBodyReadMS == nil || *sample.RequestBodyReadMS < 0 ||
				!strings.HasPrefix(sample.Key, "execution-capacity-"+batch+"-") || seen[sample.Key] {
				t.Fatalf("RF1 capacity smoke %s did not verify the run and both timings: %+v", operation.name, sample)
			}
			seen[sample.Key] = true
			if operation.name == "dispatch_create" {
				if runIDs[sample.RunID] {
					t.Fatalf("RF1 capacity smoke reused run %s across fresh dispatch keys", sample.RunID)
				}
				created[sample.Key] = sample.RunID
				runIDs[sample.RunID] = true
			} else if created[sample.Key] != sample.RunID {
				t.Fatalf("RF1 capacity smoke %s returned run %s for %s, want original %s", operation.name, sample.RunID, sample.Key, created[sample.Key])
			}
		}
		t.Logf("RF1 capacity smoke %s verified %d: service=%s client_round_trip=%s request_body_read=%s",
			operation.name, result.Verified, result.Service, result.ClientRoundTrip, result.RequestBodyRead)
	}
	var exit *exec.ExitError
	if report.WriteGate.Status != "passed" && report.WriteGate.Status != "failed" ||
		report.WriteGate.Status == "passed" && commandErr != nil ||
		report.WriteGate.Status == "failed" && (!errors.As(commandErr, &exit) || exit.ExitCode() != 1) {
		t.Fatalf("RF1 capacity smoke did not finish its measurements: gate=%s, process=%v", report.WriteGate.Status, commandErr)
	}
	t.Logf("RF1 capacity smoke batch %s, ScyllaDB %s, 100 ms write gate %s under this local fixture", batch, version, report.WriteGate.Status)
}

type scyllaCapacitySmokeReport struct {
	Format  string
	Fixture struct{ Batch string }
	Timing  struct {
		ServiceMetric string `json:"service_metric"`
	}
	Workload  struct{ Runs, Concurrency int }
	Preflight struct {
		Attempted                int
		VerifiedAbsentWithTiming int `json:"verified_absent_with_timing"`
	}
	Operations map[string]struct {
		Attempted, Verified int
		Service             json.RawMessage
		ClientRoundTrip     json.RawMessage `json:"client_round_trip"`
		RequestBodyRead     json.RawMessage `json:"request_body_read"`
		Samples             []struct {
			Key               string   `json:"dispatch_key"`
			Status            int      `json:"http_status"`
			RunID             string   `json:"run_id"`
			ServiceMS         float64  `json:"service_ms"`
			ClientRoundTripMS float64  `json:"client_round_trip_ms"`
			RequestBodyReadMS *float64 `json:"request_body_read_ms"`
			Verified          bool
			Errors            []string
		}
	}
	WriteGate struct{ Status string } `json:"write_gate"`
	Errors    []json.RawMessage
}
