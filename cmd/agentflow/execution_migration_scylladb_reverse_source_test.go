// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"agentflow/internal/runstore/scylladb"
)

const scyllaReverseSourceFixtureEnv = scyllaMigrationFixturePrefix + "REVERSE_SOURCE"

func TestMySQLScyllaReverseSourceFlags(t *testing.T) {
	for _, check := range []struct{ action, option, want string }{
		{migrationScyllaRecommissionPlan, scyllaRecommissionRoleFlag, ""},
		{migrationScyllaRecommissionPlan, scyllaVerifiedRestoreFlag, ""},
		{migrationScyllaRestoreVerify, scyllaRecommissionRoleFlag, "cannot be used"},
		{migrationScyllaRestoreApply, scyllaVerifiedRestoreFlag, "cannot be used"},
		{migrationScyllaReturnAuthorize, scyllaRecommissionRoleFlag, "cannot be used"},
		{migrationScyllaRestoreCatalog, scyllaVerifiedRestoreFlag, "cannot be used"},
		{migrationScyllaVerifyAction, scyllaAuthorizationFlag, "cannot be used"},
		{migrationScyllaHandoffVerify, scyllaReverseFenceFlag, "cannot be used"},
		{migrationScyllaReverseSeal, scyllaReverseFenceFlag, "cannot be used"},
		{migrationScyllaReverseSeal, scyllaAuthorizationFlag, ""},
		{migrationScyllaReverseVerify, scyllaReverseFenceFlag, ""},
	} {
		fs := flag.NewFlagSet(check.action, flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		registerMySQLScyllaMigrationFlags(fs)
		if err := fs.Parse([]string{"-" + check.option + "=digest"}); err != nil {
			t.Fatal(err)
		}
		err := validateMySQLScyllaCommandFlags(fs, check.action)
		if check.want == "" && err != nil || check.want != "" && (err == nil || !strings.Contains(err.Error(), check.want)) {
			t.Fatalf("%s -%s validation mismatch: %v", check.action, check.option, err)
		}
	}
}

func TestMySQLScyllaNativeRestoreFormatFlag(t *testing.T) {
	for _, action := range []string{migrationScyllaRestoreCatalog, migrationScyllaRestoreApply, migrationScyllaRestoreVerify, migrationScyllaRecommissionPlan} {
		t.Run(action, func(t *testing.T) {
			fs := flag.NewFlagSet(action, flag.ContinueOnError)
			fs.SetOutput(io.Discard)
			registerMySQLScyllaMigrationFlags(fs)
			if err := fs.Parse([]string{"-" + scyllaReverseFormatFlag + "=3"}); err != nil {
				t.Fatal(err)
			}
			if err := validateMySQLScyllaCommandFlags(fs, action); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestMySQLScyllaProjectReverseSourceFence(t *testing.T) {
	if os.Getenv(scyllaReverseSourceFixtureEnv) != "1" {
		t.Skip("requires fresh loopback MySQL and authenticated TLS ScyllaDB")
	}
	f := prepareMySQLScyllaHandoff(t)
	f.sealStaging(t)
	_, handoff, err := f.decision(t.Context(), string(scylladb.AuthorizeMySQLScyllaHandoff), f.cli.source, f.intent)
	if err != nil {
		t.Fatal(err)
	}
	authorization := scyllaReverseReceiptDigest(handoff)
	password := f.provisionWorker(t)
	run := f.runWorker(t, password, authorization)
	taskID, err := scylladb.FixedNativeScriptTaskID(run.ID, "shell", 1)
	if err != nil {
		t.Fatal(err)
	}
	f.rejectReverseSource(t, migrationScyllaReverseSeal, authorization, "", "Worker login to be disabled")

	// Keep a real authenticated Worker session open across role retirement.
	// A successful role change alone must not certify that the requests drained.
	cfg := f.candidate.Administrator
	cfg.Username, cfg.Password = f.intent.RuntimeRole, password
	runtime, err := scylladb.OpenConnection(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runtime.Close)
	role := fmt.Sprintf("%q", f.intent.RuntimeRole)
	f.query(t, "ALTER ROLE "+role+" WITH LOGIN = false")
	f.rejectReverseSource(t, migrationScyllaReverseSeal, authorization, "", "Worker grants to be revoked")
	for _, table := range scylladb.MySQLScyllaWorkerGrantTables() {
		f.query(t, fmt.Sprintf("REVOKE MODIFY ON TABLE %q.%s FROM %s", cfg.Keyspace, table, role))
	}
	f.query(t, fmt.Sprintf("REVOKE SELECT ON KEYSPACE %q FROM %s", cfg.Keyspace, role))
	f.rejectReverseSource(t, migrationScyllaReverseSeal, authorization, "", "Worker CQL clients to drain")
	runtime.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		rows := f.admin.QueryWithContext(t.Context(), "SELECT username FROM system.clients").Iter()
		var user string
		present := false
		for rows.Scan(&user) {
			present = present || user == cfg.Username
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if !present {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("disposable Worker client did not drain after closing")
		}
		time.Sleep(20 * time.Millisecond)
	}

	wrong := strings.Repeat("a", 64)
	f.rejectReverseSource(t, migrationScyllaReverseSeal, wrong, "", "exact authorized handoff receipt")
	f.rejectReverseSource(t, migrationScyllaReverseVerify, authorization, wrong, "fence was not sealed")
	mysqlExecFixture(t, f.sourceAdmin, "RESET PERSIST IF EXISTS super_read_only")
	f.rejectReverseSource(t, migrationScyllaReverseSeal, authorization, "", "requires persisted MySQL super_read_only")
	mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST super_read_only = ON")

	// A live per-cell TTL and an invisible per-row marker TTL are two distinct
	// ways for a logically read-only ScyllaDB keyspace to keep changing.
	hosts := f.table("git_https_hosts")
	f.query(t, "INSERT INTO "+hosts+" (bucket,authority,platform) VALUES (0,'ttl.example','generic') USING TTL 300")
	f.rejectReverseSource(t, migrationScyllaReverseSeal, authorization, "", "contains TTL-managed cells")
	f.query(t, "DELETE FROM "+hosts+" WHERE bucket=0 AND authority='ttl.example'")
	active := f.table("runner_task_active")
	f.query(t, "INSERT INTO "+active+" (bucket,task_id) VALUES (0,'ttl-unsafe-fixture') USING TTL 300")
	f.rejectReverseSource(t, migrationScyllaReverseSeal, authorization, "", "contains a TTL-managed row marker")
	f.query(t, "DELETE FROM "+active+" WHERE bucket=0 AND task_id='ttl-unsafe-fixture'")
	f.assertDecisionRows(t, 1)

	receipt, raw, err := f.reverseSource(t.Context(), migrationScyllaReverseSeal, authorization, "")
	if err != nil || receipt.Kind != "scylladb-mysql-reverse-source-fence" || receipt.CatalogVersion != 25 || receipt.Version != 1 ||
		receipt.Handoff != f.intent || receipt.AuthorizationSHA256 != authorization || receipt.Keyspace != cfg.Keyspace ||
		receipt.Tables == 0 || receipt.Rows == 0 || len(receipt.NativeSnapshotSHA256) != 64 || receipt.SealedAt.IsZero() {
		t.Fatalf("reverse source did not seal the exact v25 snapshot: %+v %v", receipt, err)
	}
	f.assertDecisionRows(t, 2)
	fence := scyllaReverseReceiptDigest(raw)
	f.rejectReverseSource(t, migrationScyllaReverseVerify, authorization, wrong, "differs from its supplied SHA-256")
	assertSameReceipt := func(action, digest string) {
		t.Helper()
		if _, proof, err := f.reverseSource(t.Context(), action, authorization, digest); err != nil || !bytes.Equal(proof, raw) {
			t.Fatalf("%s did not reproduce the immutable fence receipt: %v", action, err)
		}
	}
	assertSameReceipt(migrationScyllaReverseSeal, "")
	assertSameReceipt(migrationScyllaReverseVerify, fence)

	// Simulate an out-of-band DBA change to the actual Worker-produced task.
	// Both readback and an exact retry must reject the changed native row.
	tasks := f.table("runner_tasks")
	var status string
	if err := f.admin.QueryWithContext(t.Context(), "SELECT task_status FROM "+tasks+" WHERE task_id=? AND cursor=0", taskID).Scan(&status); err != nil || status == "" {
		t.Fatalf("could not identify the actual Worker-produced task row: %v", err)
	}
	f.query(t, "UPDATE "+tasks+" SET task_status='fixture-drift' WHERE task_id=? AND cursor=0", taskID)
	f.rejectReverseSource(t, migrationScyllaReverseVerify, authorization, fence, "snapshot or exact fence intent changed")
	f.rejectReverseSource(t, migrationScyllaReverseSeal, authorization, "", "snapshot or exact fence intent changed")
	f.query(t, "UPDATE "+tasks+" SET task_status=? WHERE task_id=? AND cursor=0", status, taskID)
	assertSameReceipt(migrationScyllaReverseVerify, fence)
	f.assertDecisionRows(t, 2)
	f.assertSourceFrozen(t)

	f.query(t, "DROP ROLE "+role)
	password = f.provisionWorker(t)
	f.rejectWorker(t, f.intent.RuntimeRole, password, authorization, "", "", "closed by its reverse source fence")
	f.rejectWorker(t, "", "", "", f.intent.RuntimeRole, password, "reserved for offline MySQL import")
}

func (f mysqlScyllaHandoffFixture) reverseSource(ctx context.Context, action, authorization, fence string, extraArgs ...string) (
	scylladb.MySQLScyllaReverseSourceReceipt, []byte, error,
) {
	var receipt scylladb.MySQLScyllaReverseSourceReceipt
	attempt, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	args := append(mysqlScyllaFixtureArgs(action, f.intent.Stage),
		"-"+scyllaVerifiedStageFlag+"="+f.intent.VerifiedStageSHA256, "-"+scyllaRuntimeRoleFlag+"="+f.intent.RuntimeRole,
		"-"+scyllaAuthorizationFlag+"="+authorization)
	if fence != "" {
		args = append(args, "-"+scyllaReverseFenceFlag+"="+fence)
	}
	cmd := exec.CommandContext(attempt, f.cli.binary, append(args, extraArgs...)...)
	cmd.Dir, cmd.Env = f.cli.workdir, f.environment(f.cli.source)
	raw, err := cmd.Output()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		private := string(exit.Stderr) + string(raw)
		if reverseHandoffFixtureRedactor(f.cli.secrets).Replace(private) != private {
			return receipt, nil, errors.New("ScyllaDB reverse source leaked a disposable fixture credential")
		}
		return receipt, raw, fmt.Errorf("ScyllaDB reverse source %s: %w: %s", action, err, exit.Stderr)
	}
	if err != nil {
		return receipt, raw, err
	}
	if reverseHandoffFixtureRedactor(f.cli.secrets).Replace(string(raw)) != string(raw) {
		return receipt, nil, errors.New("ScyllaDB reverse source leaked a disposable fixture credential")
	}
	err = json.Unmarshal(raw, &receipt)
	return receipt, raw, err
}

func (f mysqlScyllaHandoffFixture) rejectReverseSource(t *testing.T, action, authorization, fence, want string) {
	t.Helper()
	receipt, raw, err := f.reverseSource(t.Context(), action, authorization, fence)
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(err.Error(), want) || receipt.Kind != "" || len(raw) != 0 {
		t.Fatalf("expected reverse source refusal containing %q, got %+v %v", want, receipt, err)
	}
}

func scyllaReverseReceiptDigest(raw []byte) string {
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}
