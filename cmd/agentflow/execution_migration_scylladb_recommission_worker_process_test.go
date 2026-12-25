// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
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
	f.testScyllaRecommissionWorkerRuntime(t, candidate, worker, auditorRole, auditorPassword, verified, nil)
}

func (f mysqlScyllaHandoffFixture) testScyllaRecommissionWorkerRuntime(t *testing.T, candidate reverseCandidateFixture,
	worker scylladb.ConnectionConfig, auditorRole, auditorPassword string, verified []byte, workload *scylladb.MySQLScyllaRecommissionWorkload,
) []byte {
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
	command := func(ctx context.Context, authorization string, scope *scylladb.MySQLScyllaRecommissionWorkload) *exec.Cmd {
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
			if scope != nil {
				cmd.Env = append(cmd.Env, scyllaRecommissionWorkerEnv+"WORKLOAD_RUN_ID="+scope.RunID,
					scyllaRecommissionWorkerEnv+"WORKLOAD_FINGERPRINT="+scope.Fingerprint)
			}
		}
		return cmd
	}
	cutoverPlan := func(authorization, apiRole, workerRole string) ([]byte, error) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
		defer cancel()
		awaitReverseCandidateFixtureClients(t, candidate.admin)
		cmd := command(ctx, authorization, workload)
		cmd.Args = []string{f.cli.binary, "-db-driver=scylladb", "-db-action=" + migrationScyllaCutoverPlan,
			"-" + scyllaCutoverAPIRoleFlag + "=" + apiRole, "-" + scyllaCutoverWorkerRoleFlag + "=" + workerRole}
		var diagnostics bytes.Buffer
		cmd.Stderr = &diagnostics
		out, err := cmd.Output()
		if err != nil {
			return out, fmt.Errorf("%w: %s", err, redact.Replace(diagnostics.String()))
		}
		if diagnostics.Len() != 0 || redact.Replace(string(out)) != string(out) {
			t.Fatal("read-only cutover plan produced unexpected diagnostics or exposed a credential")
		}
		return out, nil
	}

	type child struct {
		cmd  *exec.Cmd
		log  bytes.Buffer
		done chan struct{}
		err  error
	}
	start := func(ctx context.Context, authorization string, scope *scylladb.MySQLScyllaRecommissionWorkload) *child {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, candidate.admin)
		p := &child{cmd: command(ctx, authorization, scope), done: make(chan struct{})}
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
	reject := func(authorization, expectedID, reason string, scope *scylladb.MySQLScyllaRecommissionWorkload) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		p := start(ctx, authorization, scope)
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
	run := func(compete, complete bool) string {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := start(ctx, digest, workload)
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
			reject(digest, id, "", workload)
		}
		if complete {
			phase := "complete"
			if f.recommissionRunnerSession != "" {
				phase = "http-complete"
			}
			loaded := f.invokeScyllaRecommissionWorkload(t, phase, worker, auditorPassword, digest)
			if loaded != *workload {
				t.Fatal("Runner completion differs from the staged workload")
			}
			if active, _ := heartbeat(); active != id {
				t.Fatal("Runner completion changed the active Worker identity")
			}
			if phase == "http-complete" {
				body, err := cutoverPlan(digest, cutoverFixtureAPIRole, cutoverFixtureWorkerRole)
				want := "registered worker is still active"
				if f.intent.Stage.ReportHistory {
					want = "requires the native Issue history format"
				}
				if err == nil || len(body) != 0 || !strings.Contains(err.Error(), want) {
					t.Fatalf("cutover planning did not reject the Worker before producing a receipt: %v", err)
				}
			}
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
	if workload == nil {
		reject("", "", "ScyllaDB execution catalog audit", nil)
		reject(scyllaReverseReceiptDigest(bytes.TrimSuffix(verified, []byte("\n"))), "", "authorization differs from the independently verified SHA-256", nil)
	} else {
		reject(digest, "", "", nil)
		wrong := *workload
		wrong.Fingerprint = strings.Repeat("0", 64)
		reject(digest, "", "differs from its pinned dispatch", &wrong)
	}
	first := run(workload == nil, workload != nil)
	commandEvidence := func() []byte {
		t.Helper()
		if workload == nil {
			return nil
		}
		var run, script, workspace, admission []byte
		var generation int64
		q := "SELECT run_payload,native_script,native_cleanup,fixed_admission,lease_generation FROM " + f.table("run_commands") + " WHERE command_id=?"
		if err := reader.QueryWithContext(t.Context(), q, strings.TrimPrefix(workload.RunID, "run-sc-")).
			Consistency(gocql.LocalSerial).Scan(&run, &script, &workspace, &admission, &generation); err != nil ||
			generation != 1 || len(script) == 0 || len(workspace) == 0 || len(admission) == 0 {
			t.Fatalf("could not read the completed native workload evidence: %v", err)
		}
		raw, err := json.Marshal([][]byte{run, script, workspace, admission})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	before := commandEvidence()
	if restarted := run(false, false); restarted == first {
		t.Fatal("Worker restart reused the previous boot identity")
	}
	if !bytes.Equal(before, commandEvidence()) {
		t.Fatal("Worker restart changed the committed workload evidence")
	}
	if workload != nil && f.recommissionRunnerSession != "" && !f.intent.Stage.ReportHistory {
		plan := testScyllaCutoverPlanFixture(t, digest, worker.Username, workload, cutoverPlan)
		if remaining, _ := heartbeat(); remaining != "" || !bytes.Equal(before, commandEvidence()) {
			t.Fatal("read-only cutover planning published a heartbeat or changed native workload evidence")
		}
		return plan
	}
	return nil
}

const scyllaRecommissionWorkloadFixtureBinaryEnv = scyllaMigrationFixturePrefix + "RECOMMISSION_WORKLOAD_BINARY"
const scyllaRecommissionRunnerFixtureBinaryEnv = scyllaMigrationFixturePrefix + "RECOMMISSION_RUNNER_BINARY"

func (f mysqlScyllaHandoffFixture) invokeScyllaRecommissionWorkload(t *testing.T, phase string, worker scylladb.ConnectionConfig,
	auditorPassword, decisionSHA string,
) scylladb.MySQLScyllaRecommissionWorkload {
	t.Helper()
	binary := os.Getenv(scyllaRecommissionWorkloadFixtureBinaryEnv)
	if !filepath.IsAbs(binary) || worker.Keyspace != "mantis_test_mysql_scylla_stage" ||
		phase != "submit" && phase != "complete" && phase != "http-complete" {
		t.Fatal("invalid isolated recommission workload fixture entrypoint")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 55*time.Second)
	defer cancel()
	entry := "TestScyllaRecommissionFixtureSubmit"
	switch phase {
	case "complete":
		entry = "TestScyllaRecommissionFixtureComplete"
	case "http-complete":
		entry = "TestScyllaRecommissionFixtureHTTP"
	}
	cmd := exec.CommandContext(ctx, binary, "-test.run=^"+entry+"$", "-test.count=1", "-test.v")
	cmd.Env = []string{"TMPDIR=" + os.TempDir(), scyllaMigrationFixturePrefix + "RECOMMISSION_WORKLOAD=" + phase,
		scyllaMigrationFixturePrefix + "RECOMMISSION_DECISION_SHA256=" + decisionSHA}
	for _, name := range []string{"HOST", "PORT", "DATACENTER", "SERVER_NAME", "CA_FILE", "KEYSPACE"} {
		cmd.Env = append(cmd.Env, scyllaMigrationFixturePrefix+name+"="+f.cli.config[name])
	}
	if phase == "submit" {
		for _, name := range []string{"ADMIN_USERNAME", "ADMIN_PASSWORD"} {
			cmd.Env = append(cmd.Env, scyllaMigrationFixturePrefix+name+"="+f.cli.config[name])
		}
	} else {
		cmd.Env = append(cmd.Env, scyllaReturnAuditorPasswordEnv+"="+auditorPassword, scyllaRecommissionWorkerPasswordEnv+"="+worker.Password)
	}
	if phase == "http-complete" {
		runner := os.Getenv(scyllaRecommissionRunnerFixtureBinaryEnv)
		if !filepath.IsAbs(runner) || f.recommissionRunnerSession == "" {
			t.Fatal("invalid isolated Runner daemon fixture entrypoint")
		}
		cmd.Env = append(cmd.Env, scyllaRecommissionRunnerFixtureBinaryEnv+"="+runner,
			scyllaMigrationFixturePrefix+"RECOMMISSION_RUNNER_SESSION="+f.recommissionRunnerSession, "PATH=/usr/bin:/bin")
	}
	output, err := cmd.CombinedOutput()
	secrets := append(append([]string{}, f.cli.secrets...), auditorPassword, worker.Password)
	if f.recommissionRunnerSession != "" {
		secrets = append(secrets, f.recommissionRunnerSession)
	}
	redact := reverseHandoffFixtureRedactor(secrets)
	if err != nil || redact.Replace(string(output)) != string(output) {
		t.Fatalf("recommission workload fixture %s failed: %v %s", phase, err, redact.Replace(string(output)))
	}
	if phase == "http-complete" {
		const transportProof = "RECOMMISSION_RUNNER_HTTP verified archived Runner session, task claims, output, cleanup and disconnect"
		if !strings.Contains(string(output), transportProof) {
			t.Fatal("the real Runner did not report the verified transport evidence")
		}
		t.Log(transportProof)
	}
	for _, line := range strings.Split(string(output), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 3 || fields[0] != "RECOMMISSION_WORKLOAD" {
			continue
		}
		id, okID := strings.CutPrefix(fields[1], "run_id=")
		fingerprint, okFingerprint := strings.CutPrefix(fields[2], "fingerprint=")
		result := scylladb.MySQLScyllaRecommissionWorkload{RunID: id, Fingerprint: fingerprint}
		if okID && okFingerprint && result.Validate() == nil {
			return result
		}
	}
	t.Fatal("isolated workload fixture did not return the exact Run and fingerprint")
	return scylladb.MySQLScyllaRecommissionWorkload{}
}
