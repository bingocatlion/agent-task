// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"errors"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/scyllaworker"

	"github.com/gocql/gocql"
)

// Called only from the disposable loopback three-store activation fixture,
// after the permissions probe has closed. This covers a clean restart before
// new business writes. The read-only observer never provisions or seeds work.
func (f mysqlScyllaHandoffFixture) testScyllaRecommissionWorkerProcess(t *testing.T, candidate reverseCandidateFixture,
	worker scylladb.ConnectionConfig, auditorRole, auditorPassword string, verified []byte,
) {
	t.Helper()
	const prefix = "fixture-recommission"
	const ready = "ScyllaDB execution Worker ready worker_id="
	digest := scyllaReverseReceiptDigest(verified)
	auditor := worker
	auditor.Username, auditor.Password = auditorRole, auditorPassword
	reader, err := scylladb.OpenConnection(t.Context(), auditor)
	if err != nil {
		t.Fatal("could not open the independent Worker heartbeat observer")
	}
	defer reader.Close()
	secrets := append(append([]string{}, f.cli.secrets...), candidate.readerDSN, f.cli.source, auditorPassword, worker.Password)
	redact := reverseHandoffFixtureRedactor(secrets)

	// Inspect the full keyspace directory, not just the expected worker ID.
	heartbeat := func() (string, int64) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		rows := reader.QueryWithContext(ctx, "SELECT instance_id,role,heartbeat_ms,TTL(heartbeat_ms) FROM "+f.table("engine_instances")+" LIMIT 2").
			Consistency(gocql.LocalQuorum).Iter()
		var id, role string
		var millis int64
		var ttl int
		found := rows.Scan(&id, &role, &millis, &ttl)
		extra := found && rows.Scan(&id, &role, &millis, &ttl)
		if err := rows.Close(); err != nil || extra {
			t.Fatal("could not prove a single execution heartbeat in the isolated keyspace")
		}
		if !found {
			return "", 0
		}
		boot, err := gocql.ParseUUID(strings.TrimPrefix(id, prefix+"-"))
		if err != nil || id != prefix+"-"+boot.String() || role != "worker" || millis <= 0 ||
			ttl <= 0 || ttl > int(scyllaworker.ServiceHeartbeatTTL/time.Second) {
			t.Fatal("unexpected execution heartbeat identity, role, clock or expiry")
		}
		return id, millis
	}

	// Empty authorization is the negative ordinary Worker path. Never
	// inherit ambient migration credentials or mix the two login modes.
	command := func(ctx context.Context, authorization string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, f.cli.binary, "-db-driver=scylladb", "-role=worker", "-worker-concurrency=1")
		cmd.Dir = f.cli.workdir
		cmd.Env = []string{"AGENTFLOW_INSTANCE_ID=" + prefix}
		for _, setting := range f.environment(f.cli.source) {
			name, _, _ := strings.Cut(setting, "=")
			switch name {
			case executionScyllaEnv + "HOSTS", executionScyllaEnv + "PORT", executionScyllaEnv + "DATACENTER",
				executionScyllaEnv + "KEYSPACE", executionScyllaEnv + "TLS_SERVER_NAME", executionScyllaEnv + "CA_FILE", "AGENTFLOW_SESSION_SECRET":
				cmd.Env = append(cmd.Env, setting)
			case scyllaMigrationSourceEnv, scyllaOfflineEnv + "ADMIN_USERNAME", scyllaOfflineEnv + "STAGE_USERNAME", scyllaOfflineEnv + "VERIFY_USERNAME":
				if authorization != "" {
					cmd.Env = append(cmd.Env, setting)
				}
			}
		}
		if authorization == "" {
			cmd.Env = append(cmd.Env, executionScyllaEnv+"USERNAME="+worker.Username, executionScyllaEnv+"PASSWORD="+worker.Password)
		} else {
			cmd.Env = append(cmd.Env, scyllaRecommissionWorkerEnv+"AUTHORIZATION_SHA256="+authorization,
				scyllaRecommissionWorkerEnv+"AUDITOR_USERNAME="+auditorRole, scyllaReturnAuditorPasswordEnv+"="+auditorPassword,
				scyllaRecommissionWorkerPasswordEnv+"="+worker.Password, reverseMySQLReaderEnv+"="+candidate.readerDSN)
		}
		return cmd
	}

	type child struct {
		cmd  *exec.Cmd
		log  bytes.Buffer
		done chan struct{}
		err  error
	}
	start := func(ctx context.Context, authorization string) *child {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, candidate.admin)
		p := &child{cmd: command(ctx, authorization), done: make(chan struct{})}
		p.cmd.Stdout, p.cmd.Stderr = &p.log, &p.log
		if err := p.cmd.Start(); err != nil {
			t.Fatalf("start native ScyllaDB Worker binary: %v", err)
		}
		go func() {
			p.err = p.cmd.Wait()
			close(p.done)
		}()
		return p
	}
	// All output reads follow Wait, including failure paths.
	drain := func(p *child) {
		t.Helper()
		select {
		case <-p.done:
		default:
			_ = p.cmd.Process.Kill()
			<-p.done
		}
		if redact.Replace(p.log.String()) != p.log.String() {
			t.Error("the recommissioned Worker exposed a fixture credential")
		}
	}
	reject := func(authorization, expectedID, reason string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		p := start(ctx, authorization)
		defer drain(p)
		ticks := time.NewTicker(100 * time.Millisecond)
		defer ticks.Stop()
		for {
			if id, _ := heartbeat(); id != expectedID {
				t.Fatal("a rejected Worker published a heartbeat or displaced the running instance")
			}
			select {
			case <-p.done:
				var exit *exec.ExitError
				if !errors.As(p.err, &exit) || exit.ExitCode() != 1 || ctx.Err() != nil || strings.Contains(p.log.String(), ready) ||
					!strings.Contains(p.log.String(), reason) {
					t.Fatalf("expected Worker startup refusal (%q), got %v: %s", reason, p.err, redact.Replace(p.log.String()))
				}
				if id, _ := heartbeat(); id != expectedID {
					t.Fatal("rejected Worker changed the execution directory")
				}
				return
			case <-ticks.C:
			}
		}
	}
	run := func(compete bool) string {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := start(ctx, digest)
		defer drain(p)
		deadline := time.NewTimer(time.Minute)
		defer deadline.Stop()
		ticks := time.NewTicker(150 * time.Millisecond)
		defer ticks.Stop()
		var id string
		var first int64
		for {
			select {
			case <-p.done:
				t.Fatalf("Worker exited before heartbeat renewal: %v %s", p.err, redact.Replace(p.log.String()))
			case <-deadline.C:
				t.Fatal("Worker did not publish and renew its heartbeat within one minute")
			case <-ticks.C:
			}
			current, at := heartbeat()
			if id == "" {
				id, first = current, at
				continue
			}
			if current != id || at < first {
				t.Fatal("Worker heartbeat vanished, changed owners or moved backwards")
			}
			if at > first {
				break
			}
		}
		if compete {
			reject(digest, id, "")
		}
		if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal("could not stop the live recommissioned Worker")
		}
		select {
		case <-p.done:
			if p.err != nil || !strings.Contains(p.log.String(), ready+id+" schema_version=28 keyspace="+worker.Keyspace) {
				t.Fatalf("Worker did not complete a verified startup and graceful shutdown: %v %s", p.err, redact.Replace(p.log.String()))
			}
		case <-time.After(8 * time.Second):
			t.Fatal("Worker did not drain promptly after SIGTERM")
		}
		if remaining, _ := heartbeat(); remaining != "" {
			t.Fatal("Worker did not remove its heartbeat before TTL expiry")
		}
		return id
	}
	reject("", "", "ScyllaDB execution catalog audit")
	reject(scyllaReverseReceiptDigest(bytes.TrimSuffix(verified, []byte("\n"))), "", "authorization differs from the independently verified SHA-256")
	first := run(true)
	if restarted := run(false); restarted == first {
		t.Fatal("clean Worker restart reused the previous boot identity")
	}
}
