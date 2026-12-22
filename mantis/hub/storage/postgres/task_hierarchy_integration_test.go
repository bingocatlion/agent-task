//go:build postgres_integration

// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"errors"
	"net/url"
	"os"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func TestPostgresTaskHierarchyReceiptsAndReturnFence(t *testing.T) {
	dsn := os.Getenv("MANTIS_POSTGRES_TASK_HIERARCHY_STORAGE_TEST_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_POSTGRES_TASK_HIERARCHY_STORAGE_TEST_DSN for the native hierarchy receipt test")
	}
	endpoint, err := url.Parse(dsn)
	if err != nil || endpoint.Hostname() != "127.0.0.1" || endpoint.Path != "/mantis_test_task_hierarchy_storage" ||
		endpoint.Query().Get("sslmode") != "verify-full" {
		t.Fatal("a dedicated local PostgreSQL hierarchy storage fixture with verify-full is required")
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil || config.Host != "127.0.0.1" || config.Database != "mantis_test_task_hierarchy_storage" ||
		config.TLSConfig == nil || config.TLSConfig.InsecureSkipVerify || len(config.Fallbacks) != 0 {
		t.Fatal("the effective PostgreSQL fixture must use local verified TLS with no alternate host")
	}
	s, _ := openPostgresCutoverReceiptFixtureAt(t, dsn, "mantis_test_task_hierarchy_storage")
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	expect := func(err error, code string) {
		t.Helper()
		var fault *storage.TaskClaimError
		if !errors.As(err, &fault) || fault.Code != code {
			t.Fatalf("expected %s, received %v", code, err)
		}
	}
	const owner = "native-hierarchy-storage-fixture-owner"
	key := storage.ProjectKey{Tenant: "hierarchy", Project: "demo"}
	must(s.BootstrapRuntimeOwner(ctx, key.Tenant, owner))
	_, err = s.CreateRuntimeProject(ctx, key, owner, "done")
	must(err)
	ready, err := s.RuntimeTaskHierarchyReady(ctx)
	must(err)
	if !ready {
		t.Fatal("native hierarchy was not enabled by the current audited catalog")
	}
	batch := func(request, title string) storage.RuntimeTaskBatch {
		return storage.RuntimeTaskBatch{
			TaskAccess: storage.TaskAccess{ProjectKey: key, Credential: owner},
			RequestID:  request, InputSHA256: credentialDigest(request + title),
			Drafts: []storage.RuntimeTaskDraft{{Ref: "task", Title: title}},
		}
	}
	legacy := batch("legacy", "Legacy parent")
	original, err := s.CreateRuntimeTasks(ctx, legacy)
	must(err)
	if len(original) != 1 || original[0].Hierarchy != nil {
		t.Fatalf("legacy creation returned different hierarchy fields: %+v", original)
	}
	var legacyBody []byte
	must(s.pool.QueryRow(ctx, `SELECT body FROM mantis.command_receipts
		WHERE tenant_id=$1 AND project_id=$2 AND kind='create-task' AND request_id=$3`,
		key.Tenant, key.Project, legacy.RequestID).Scan(&legacyBody))
	decoded, err := storage.DecodeNativeTaskCreationReceipt(legacyBody, true)
	must(err)
	if !reflect.DeepEqual(original, decoded) {
		t.Fatalf("legacy single creation no longer uses its original receipt: %+v", decoded)
	}
	newCommand := storage.RuntimeTaskHierarchyBatch{RuntimeTaskBatch: batch("hierarchy", "New child"),
		Parents: []storage.RuntimeTaskParent{{ChildRef: "task", ParentTaskID: original[0].ID}}}
	conflict := newCommand
	conflict.RuntimeTaskBatch = legacy
	_, err = s.CreateRuntimeTaskHierarchy(ctx, conflict)
	expect(err, "CONFLICT")

	created, err := s.CreateRuntimeTaskHierarchy(ctx, newCommand)
	must(err)
	if len(created) != 1 || created[0].Hierarchy == nil || created[0].Hierarchy.Parent != original[0].ID {
		t.Fatalf("creation did not retain its original parent: %+v", created)
	}
	replay, err := s.CreateRuntimeTaskHierarchy(ctx, newCommand)
	must(err)
	if !reflect.DeepEqual(created, replay) {
		t.Fatalf("hierarchy receipt replay changed: %+v %+v", created, replay)
	}
	changed := newCommand
	// Reuse the same application input digest, so acceptance depends on the
	// native fingerprint also binding the parent coordinate.
	changed.Parents = []storage.RuntimeTaskParent{{ChildRef: "task", ParentTaskID: created[0].ID}}
	_, err = s.CreateRuntimeTaskHierarchy(ctx, changed)
	expect(err, "CONFLICT")

	ownerPoint := storage.TaskAccess{ProjectKey: key, Credential: owner, TaskID: original[0].ID}
	slow, err := s.ReadRuntimeTask(ctx, ownerPoint)
	must(err)
	fast, err := s.ReadRuntimeTaskDetail(ctx, ownerPoint)
	must(err)
	if slow.Hierarchy == nil || fast.Hierarchy == nil || *slow.Hierarchy != *fast.Hierarchy || fast.Hierarchy.Todo != 1 {
		t.Fatalf("detail snapshots disagreed about the live summary: %+v %+v", slow.Hierarchy, fast.Hierarchy)
	}
	tx, err := s.pool.Begin(ctx)
	must(err)
	defer tx.Rollback(ctx)
	expect(requireTaskHierarchyReturnSupport(ctx, tx, taskHierarchySchemaVersion), "CUTOVER_INCOMPLETE")
	_, err = tx.Exec(ctx, "DELETE FROM mantis.task_hierarchy WHERE tenant_id=$1", key.Tenant)
	must(err)
	expect(requireTaskHierarchyReturnSupport(ctx, tx, taskHierarchySchemaVersion), "CUTOVER_INCOMPLETE")
	_, err = tx.Exec(ctx, "DELETE FROM mantis.command_receipts WHERE tenant_id=$1 AND request_id=$2", key.Tenant, newCommand.RequestID)
	must(err)
	must(requireTaskHierarchyReturnSupport(ctx, tx, taskHierarchySchemaVersion))
}
