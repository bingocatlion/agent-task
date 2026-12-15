// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
)

func (f mysqlScyllaHandoffFixture) testScyllaReturnWorkerProcess(t *testing.T, candidate reverseCandidateFixture,
	decision executionstorage.ScyllaMySQLReturnReceipt, terminal []byte,
) {
	t.Helper()
	if filepath.Base(f.cli.binary) != "mantis-execution" {
		t.Fatal("the 056 Worker fixture requires the native mantis-execution release binary")
	}
	workdir := t.TempDir()
	// Stop loadDotEnv here, before it reaches a project or release directory.
	if err := os.WriteFile(filepath.Join(workdir, ".env"), nil, 0600); err != nil {
		t.Fatal("could not isolate the 056 Worker environment")
	}
	sessionSecret, controlToken := rand.Text(), rand.Text()
	secrets := append([]string{candidate.writerDSN, candidate.readerDSN, candidate.runtimeDSN, sessionSecret, controlToken}, f.cli.secrets...)
	redact := reverseHandoffFixtureRedactor(secrets)
	verifyOutput := func(t *testing.T, body []byte) string {
		t.Helper()
		out := string(body)
		if safe := redact.Replace(out); safe != out {
			t.Error("056 Worker logged a fixture credential")
			return safe
		}
		return out
	}

	identity := decision.Binding.CandidateIdentitySHA256
	authorization := scyllaReverseReceiptDigest(terminal)
	command := func(t *testing.T, ctx context.Context, addr, role, generic, runtime, candidateSHA, receiptSHA string) *exec.Cmd {
		t.Helper()
		cmd := exec.CommandContext(ctx, f.cli.binary, "-db-driver=mysql", "-role="+role, "-addr="+addr,
			"-worker-concurrency=1", "-workspaces="+t.TempDir())
		cmd.Dir, cmd.WaitDelay = workdir, 2*time.Second
		cmd.Env = []string{
			"AGENTFLOW_SESSION_SECRET=" + sessionSecret,
			"AGENTFLOW_CONTROL_TOKEN=" + controlToken,
			"AGENTFLOW_API_URL=http://127.0.0.1:1",
			"AGENTFLOW_DRAIN_TIMEOUT=3s",
			"AGENTFLOW_RUN_LEASE_TTL=9s",
			"AGENTFLOW_MYSQL_DSN=" + generic,
			"MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_DSN=" + runtime,
			"MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_CANDIDATE_SHA256=" + candidateSHA,
			"MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_AUTHORIZATION_SHA256=" + receiptSHA,
		}
		return cmd
	}
	noHeartbeat := func(t *testing.T, ctx context.Context) {
		t.Helper()
		var count int
		if err := candidate.admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM engine_instances").Scan(&count); err != nil || count != 0 {
			t.Fatalf("056 candidate must have zero Worker heartbeats, got %d (%T)", count, err)
		}
	}
	reject := func(name, role, generic, runtime, candidateSHA, receiptSHA, reason string) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			// An occupied port makes the required ordering observable. The
			// authorization error must take precedence over listener setup.
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			awaitReverseCandidateFixtureClients(t, candidate.admin)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			cmd := command(t, ctx, listener.Addr().String(), role, generic, runtime, candidateSHA, receiptSHA)
			body, err := cmd.CombinedOutput()
			out := verifyOutput(t, body)
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 1 || ctx.Err() != nil || !strings.Contains(out, reason) {
				t.Fatalf("056 %s must refuse before binding its listener: %v\n%s", role, err, out)
			}
			if strings.Contains(out, "engine instance=") || strings.Contains(out, " listening on ") {
				t.Fatalf("056 %s reached runtime startup after refusal:\n%s", role, out)
			}
			noHeartbeat(t, ctx)
			t.Logf("native %s refused before listening or publishing a heartbeat: %s", role, reason)
		})
	}
	noHeartbeat(t, t.Context())
	reject("ordinary_dsn", "worker", candidate.runtimeDSN, "", "", "", "ScyllaDB reverse MySQL candidate is fenced for offline staging")
	generic := scyllaMigrationInvalidFixtureSecret
	reject("missing_receipt_digest", "worker", generic, candidate.runtimeDSN, identity, "",
		"MySQL reverse runtime requires the exact candidate identity and authorization receipt SHA-256 values")
	for _, role := range []string{"api", "all"} {
		reject("role_"+role, role, generic, candidate.runtimeDSN, identity, authorization,
			"ScyllaDB reverse MySQL runtime authorization requires -role worker")
	}
	if !decision.RuntimeWriterAuthorized {
		reject("aborted_handoff", "worker", generic, candidate.runtimeDSN, identity, authorization,
			"ScyllaDB reverse MySQL runtime lacks an authorized handoff for its exact account")
		return
	}
	wrongReceipt := strings.Repeat("a", 64)
	if wrongReceipt == authorization {
		wrongReceipt = strings.Repeat("b", 64)
	}
	reject("wrong_receipt_digest", "worker", generic, candidate.runtimeDSN, identity, wrongReceipt,
		"ScyllaDB reverse MySQL runtime authorization differs from the configured receipt SHA-256")
	if t.Failed() {
		return
	}

	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	var notBefore time.Time
	if err := candidate.admin.QueryRowContext(ctx, "SELECT UTC_TIMESTAMP(6)").Scan(&notBefore); err != nil {
		t.Fatalf("read the 056 candidate clock: %T", err)
	}
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	worker := command(t, ctx, addr, "worker", generic, candidate.runtimeDSN, identity, authorization)
	var output bytes.Buffer
	worker.Stdout, worker.Stderr = &output, &output
	if err := worker.Start(); err != nil {
		t.Fatalf("start real 056 Worker: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- worker.Wait() }()
	waited := false
	defer func() {
		if !waited {
			_ = worker.Process.Kill()
			<-done
		}
		out := verifyOutput(t, output.Bytes())
		if strings.Contains(out, "Error 1142") || strings.Contains(out, "Error 1143") {
			t.Error("the 056 Worker attempted a MySQL operation outside its granted privileges")
		}
		if t.Failed() {
			t.Logf("056 native Worker output:\n%s", out)
		}
	}()

	pid := worker.Process.Pid
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	instanceID := fmt.Sprintf("worker-%s-%d", host, pid)
	baseURL := "http://" + addr
	client := &http.Client{Timeout: 500 * time.Millisecond, Transport: &http.Transport{DisableKeepAlives: true}}
	timer := time.NewTicker(75 * time.Millisecond)
	defer timer.Stop()
	await := func(label string, read func() bool) {
		t.Helper()
		for !read() {
			select {
			case err := <-done:
				waited = true
				t.Fatalf("056 Worker PID %d exited before %s: %v", pid, label, err)
			case <-ctx.Done():
				t.Fatalf("056 Worker PID %d did not reach %s: %v", pid, label, ctx.Err())
			case <-timer.C:
			}
		}
	}
	// A MySQL observer would violate the drained-candidate startup check.
	// Poll the process listener first, then open the independent observer.
	await("Worker health", func() bool {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/api/health", nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.Do(req)
		if err != nil {
			return false
		}
		defer response.Body.Close()
		var health struct {
			Status     string
			Role       string
			ActiveRuns *int
		}
		if response.StatusCode != http.StatusOK || json.NewDecoder(response.Body).Decode(&health) != nil ||
			health.Status != "ok" || health.Role != "worker" || health.ActiveRuns == nil || *health.ActiveRuns != 0 {
			t.Fatalf("056 listener did not report an idle Worker, PID %d HTTP %d", pid, response.StatusCode)
		}
		return true
	})

	readHeartbeat := func() (time.Time, time.Time) {
		t.Helper()
		var role, url, workspaceHost string
		var beat, lease, now time.Time
		err := candidate.admin.QueryRowContext(ctx, `SELECT role, control_url, workspace_host, heartbeat_at, lease_until, UTC_TIMESTAMP(6)
			FROM engine_instances WHERE instance_id = ?`, instanceID).Scan(&role, &url, &workspaceHost, &beat, &lease, &now)
		if err != nil {
			t.Fatalf("056 Worker PID %d did not persist its own heartbeat before serving (%T)", pid, err)
		}
		if role != "worker" || url != baseURL || workspaceHost != host || beat.Before(notBefore.Truncate(time.Second)) ||
			!lease.After(now) || !lease.After(beat) {
			t.Fatalf("056 heartbeat does not match the new Worker PID %d: role=%q host=%q URL=%q beat=%s lease=%s", pid, role, workspaceHost, url, beat, lease)
		}
		return beat, lease
	}
	first, firstLease := readHeartbeat()
	await("a renewed durable Worker heartbeat", func() bool {
		beat, lease := readHeartbeat()
		return beat.After(first) && lease.After(firstLease)
	})
	if err := worker.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("stop native 056 Worker: %v", err)
	}
	select {
	case err := <-done:
		waited = true
		if err != nil {
			t.Fatalf("056 Worker PID %d did not exit gracefully: %v", pid, err)
		}
	case <-ctx.Done():
		t.Fatalf("056 Worker PID %d did not stop after SIGTERM: %v", pid, ctx.Err())
	}
	noHeartbeat(t, ctx)
	t.Logf("native mantis-execution PID %d served as worker, renewed MySQL heartbeat %s, and removed it on SIGTERM (authorization SHA-256 %s)",
		pid, instanceID, authorization)
}
