// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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

func testMySQLNativeFamilyAPIProcess(t *testing.T, ctx context.Context, target reverseCandidateFixture, cli *mysqlMongoMigrationFixtureCLI,
	api mysqlNativeFamilyAPIFixture, plan mysqlNativeFamilyWorkerPlan, fixtureDSN, workerID, controlToken string,
) {
	const apiAccount = "'reverse_e2e_family_api'@'%'"
	const apiInstance = "native-family-dedicated-api"
	target.exec(t, "ALTER USER "+apiAccount+" ACCOUNT UNLOCK")
	defer target.exec(t, "ALTER USER "+apiAccount+" ACCOUNT LOCK")
	dir := t.TempDir()
	planPath := filepath.Join(dir, "native-family-api.json")
	writePlan := func(plan mysqlNativeFamilyWorkerPlan) {
		t.Helper()
		raw, err := json.Marshal(plan)
		if err != nil || os.WriteFile(planPath, raw, 0600) != nil {
			t.Fatal("write isolated API runtime plan")
		}
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal("reserve isolated API test port")
	}
	addr := listener.Addr().String()
	listener.Close()
	command := func(dsn string) *exec.Cmd {
		process := exec.CommandContext(ctx, cli.binary, "-db-driver=mysql", "-role=api", "-addr="+addr, "-workspaces="+dir)
		process.Dir, process.WaitDelay = cli.workdir, 2*time.Second
		process.Env = []string{mysqlNativeFamilyAPIDSNEnv + "=" + dsn, mysqlNativeFamilyAPIPlanEnv + "=" + planPath,
			mongoMigrationSourceEnv + "=" + cli.source, mongoMigrationReaderEnv + "=" + cli.reader,
			"AGENTFLOW_SESSION_SECRET=" + controlToken, "AGENTFLOW_CONTROL_TOKEN=" + controlToken, "AGENTFLOW_INSTANCE_ID=" + apiInstance,
			"AGENTFLOW_DRAIN_TIMEOUT=2s"}
		return process
	}
	redact := reverseHandoffFixtureRedactor([]string{target.runtimeDSN, api.dsn, cli.source, cli.reader, controlToken})
	reject := func(dsn, want string) {
		t.Helper()
		body, err := command(dsn).CombinedOutput()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 || !bytes.Contains(body, []byte(want)) {
			t.Fatalf("unexpected dedicated API startup result: %v %s", err, redact.Replace(string(body)))
		}
	}

	wrong := plan
	wrong.APIAuthorizationSHA256 = strings.Repeat("0", 64)
	writePlan(wrong)
	reject(api.dsn, "exact project, account and Worker authorization")
	writePlan(plan)
	reject(target.runtimeDSN, "exact project, account and Worker authorization")

	db := quoteReverseCandidateFixtureName(target.binding.Database)
	target.exec(t, "REVOKE UPDATE ON "+db+".run_dispatch_keys FROM "+apiAccount)
	reject(api.dsn, "privileges outside its operation role")
	target.exec(t, "GRANT UPDATE ON "+db+".run_dispatch_keys TO "+apiAccount)
	target.exec(t, "GRANT UPDATE ON "+db+".engine_instances TO "+apiAccount)
	reject(api.dsn, "privileges outside its operation role")
	target.exec(t, "REVOKE UPDATE ON "+db+".engine_instances FROM "+apiAccount)

	workerAlias := "'reverse_e2e_runtime'@'127.0.0.2'"
	target.exec(t, "CREATE USER "+workerAlias+" ACCOUNT LOCK")
	reject(api.dsn, "exact project, account and Worker authorization")
	target.exec(t, "DROP USER "+workerAlias)
	t.Log("mongo_family_api_runtime_phase=invalid-start-refused")

	process := command(api.dsn)
	var output bytes.Buffer
	process.Stdout, process.Stderr = &output, &output
	if err := process.Start(); err != nil {
		t.Fatalf("start dedicated API runtime: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- process.Wait() }()
	stopped := false
	defer func() {
		if !stopped {
			_ = process.Process.Kill()
			<-done
		}
	}()
	client := &http.Client{Timeout: 2 * time.Second}
	check := func(path string) int {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+path, nil)
		if err != nil {
			t.Fatal("construct the isolated runtime request")
		}
		res, err := client.Do(req)
		if err != nil {
			return 0
		}
		res.Body.Close()
		return res.StatusCode
	}
	deadline, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for check("/api/health") != http.StatusOK {
		select {
		case err := <-done:
			stopped = true
			t.Fatalf("dedicated API exited before its health endpoint started: %v %s", err, redact.Replace(output.String()))
		case <-deadline.Done():
			t.Fatal("dedicated API health endpoint did not start")
		case <-ticker.C:
		}
	}
	if code := check("/api/users"); code != http.StatusForbidden {
		t.Fatalf("dedicated API did not fence unrelated routes: HTTP %d", code)
	}
	var live bool
	if err := target.admin.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM engine_instances
		WHERE instance_id=? AND role='worker' AND lease_until > UTC_TIMESTAMP())`, workerID).Scan(&live); err != nil || !live {
		t.Fatal("independent SQL inspection did not see a live Worker alongside the API")
	}
	assertNoMySQLNativeFamilyWorkerInstance(t, target.admin, apiInstance)
	t.Log("mongo_family_api_runtime_phase=concurrent-api-worker")
	verifyMySQLNativeFamilyWorkerBusiness(t, ctx, fixtureDSN, "http://"+addr, plan.Source.Stage.ProjectID, workerID)

	table := executionstorage.MongoMySQLNativeFamilyAPIAuthorityTable
	mysqlExecFixture(t, target.admin, `UPDATE `+table+` SET receipt=JSON_SET(receipt, '$.projectId', 'different-api-project') WHERE slot=1`)
	if code := check("/api/health"); code != http.StatusServiceUnavailable {
		t.Fatalf("dedicated API remained active with changed authority: HTTP %d", code)
	}
	mysqlExecFixture(t, target.admin, `UPDATE `+table+` SET receipt=CAST(? AS JSON) WHERE slot=1`, string(api.receipt))
	if code := check("/api/health"); code != http.StatusOK {
		t.Fatalf("dedicated API did not recover with its original authority: HTTP %d", code)
	}
	t.Log("mongo_family_api_runtime_phase=authority-drift-fenced")
	if err := process.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("stop dedicated API process: %v", err)
	}
	err = <-done
	stopped = true
	if err != nil {
		t.Fatalf("dedicated API did not stop cleanly: %v %s", err, redact.Replace(output.String()))
	}
	if redact.Replace(output.String()) != output.String() {
		t.Fatal("dedicated API process printed fixture credentials")
	}
	t.Log("mongo_family_api_runtime_phase=clean-stop")
}
