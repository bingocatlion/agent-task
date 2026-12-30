// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/workflowstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoWorkflowLookupReadsEffectiveEntryOnce(t *testing.T) {
	var finds, snapshotFinds, transactions atomic.Int32
	monitor := &event.CommandMonitor{Started: func(_ context.Context, command *event.CommandStartedEvent) {
		if command.CommandName != "find" || command.Command.Lookup("find").StringValue() != workflowEntries {
			return
		}
		finds.Add(1)
		concern, _ := command.Command.Lookup("readConcern").DocumentOK()
		if level, _ := concern.Lookup("level").StringValueOK(); level == "snapshot" {
			snapshotFinds.Add(1)
		}
		if started, _ := command.Command.Lookup("startTransaction").BooleanOK(); started {
			transactions.Add(1)
		}
	}}
	ctx, runs := testRepo(t, monitor)
	store, err := OpenWorkflowsRepo(ctx, runs.db, WorkflowLookups{})
	if err != nil {
		t.Fatal(err)
	}
	lookup := func(id, wantName string, wantGeneric bool) {
		t.Helper()
		before, beforeSnapshot, beforeTransaction := finds.Load(), snapshotFinds.Load(), transactions.Load()
		workflow, found, err := store.WorkflowContext(ctx, id)
		if err != nil || found != (wantName != "") || workflow.Name != wantName || workflow.Generic != wantGeneric {
			t.Fatalf("lookup %q: found=%t name=%q generic=%t err=%v", id, found, workflow.Name, workflow.Generic, err)
		}
		if count, snapshots := finds.Load()-before, snapshotFinds.Load()-beforeSnapshot; count != 1 || snapshots != 1 {
			t.Fatalf("lookup %q sent %d workflow finds and %d snapshot finds, want one of each", id, count, snapshots)
		}
		wantTransactions := int32(1)
		if store.snapshotRead {
			wantTransactions = 0
		}
		if count := transactions.Load() - beforeTransaction; count != wantTransactions {
			t.Fatalf("lookup %q started %d transactions, want %d", id, count, wantTransactions)
		}
	}

	const id, project = "workflow-lookup", "lookup-project"
	ordinary := saveMongoWorkflow(t, store, domain.WorkflowDefinition{
		ID: id, ProjectID: project, Name: "Ordinary", AutoSelectSandbox: true,
	})
	lookup(ordinary.ID, ordinary.Name, false)
	lookup(" "+id+" ", "", false)
	lookup("missing", "", false)

	if err := store.PutGenericTemplate(workflowstore.GenericTemplate{Workflow: domain.WorkflowDefinition{
		ID: id, Name: "Generic", AutoSelectSandbox: true,
	}}); err != nil {
		t.Fatal(err)
	}
	lookup(id, "Generic", true)
	lookup(" "+id+" ", "Generic", true)

	// A historical generic tombstone must still mask a live ordinary entry.
	if _, err := store.db.Collection(workflowEntries).UpdateOne(ctx, idFilter(workflowKey{ID: id, Generic: true}),
		bson.D{{Key: "$set", Value: bson.D{{Key: "deleted", Value: true}}}}); err != nil {
		t.Fatal(err)
	}
	lookup(id, "", false)
	_, err = transaction(ctx, store.db.Client(), func(tx context.Context) (bool, error) {
		_, found, err := store.workflowForReference(tx, id, project)
		return found, err
	})
	mustMongoProjectError(t, err, apperr.Conflict)

	const retired = "retired-ordinary"
	saveMongoWorkflow(t, store, domain.WorkflowDefinition{ID: retired, ProjectID: project, Name: "Retired", AutoSelectSandbox: true})
	if err := store.DeleteWorkflow(retired); err != nil {
		t.Fatal(err)
	}
	lookup(retired, "", false)
}

func TestMongoWorkflowConcurrentSavePublishAndRestore(t *testing.T) {
	ctx, store := newMongoWorkflowFixture(t, WorkflowLookups{})
	const id, project = "mongo-workflow-cas", "workflow-first-project"
	base := saveMongoWorkflow(t, store, domain.WorkflowDefinition{
		ID: id, Name: "Deliver", ProjectID: project, Description: "First version",
		Nodes: []domain.WorkflowNode{{ID: "first", Type: "command", Command: "printf fixture"}},
	})
	if base.Revision != 1 || base.Edges == nil || base.Nodes[0].Type != "script" || base.Nodes[0].ScriptLanguage != "shell" ||
		base.Nodes[0].Script != "printf fixture" || base.Nodes[0].Command != "" || base.SandboxProfileID != workflowstore.DefaultSandboxProfileID {
		t.Fatal("new workflow did not normalize legacy graph and sandbox configuration")
	}
	saved := oneMongoWorkflowCommit(t, raceMongoWorkflowWrites(8, func(i int) (domain.WorkflowDefinition, error) {
		input := base
		input.Description = fmt.Sprintf("edit %d", i)
		return store.SaveWorkflow(input)
	}))
	if saved.Revision != base.Revision+1 {
		t.Fatal("concurrent edits did not advance the revision exactly once")
	}
	history := store.WorkflowRevisions(id)
	if len(history) != 1 || history[0].Revision != base.Revision || history[0].EntityID != id {
		t.Fatal("concurrent edits did not preserve exactly the replaced definition")
	}
	if _, visible := store.WorkflowRevision("another-workflow", history[0].ID); visible {
		t.Fatal("a revision was readable under another workflow")
	}
	for _, result := range raceMongoWorkflowWrites(8, func(int) (domain.WorkflowDefinition, error) {
		return store.PublishWorkflow(id)
	}) {
		published := result.workflow
		if result.err != nil || published.Revision != saved.Revision+1 || published.Version != 1 ||
			published.PublishedRevision != published.Revision || published.Description != saved.Description {
			t.Fatalf("idempotent publication diverged: revision=%d version=%d error=%v", published.Revision, published.Version, result.err)
		}
	}
	if historyAfter := store.WorkflowRevisions(id); len(historyAfter) != 2 {
		t.Fatalf("concurrent publish wrote %d history snapshots, want 2", len(historyAfter))
	}
	restored, err := store.RestoreWorkflowRevision(history[0].ID)
	if err != nil || restored.Description != base.Description || restored.Revision != saved.Revision+2 {
		t.Fatalf("restore did not append a new revision of the original definition: %v", err)
	}
	if err := store.DeleteWorkflow(id); err != nil {
		t.Fatal(err)
	}
	if _, found := store.Workflow(id); found {
		t.Fatal("deleted workflow remained visible")
	}
	_, err = store.SaveWorkflow(restored)
	mustMongoProjectError(t, err, apperr.Conflict)
	_, err = store.RestoreWorkflowRevision(history[0].ID)
	mustMongoProjectError(t, err, apperr.NotFound)
	newProject := saveMongoWorkflow(t, store, domain.WorkflowDefinition{ID: id, Name: "Recreated", ProjectID: "new-project", AutoSelectSandbox: true})
	if newProject.Revision <= restored.Revision || len(store.WorkflowRevisions(id)) != 0 {
		t.Fatal("workflow ID reuse exposed history or reused a previous optimistic revision")
	}
	_, err = store.SaveWorkflow(restored)
	mustMongoProjectError(t, err, apperr.Conflict)
	if _, visible := store.WorkflowRevision(id, history[0].ID); visible {
		t.Fatal("recreated workflow exposed a previously deleted project's history")
	}
	requireCount(t, ctx, store.db.Collection(workflowRevisions), bson.D{{Key: "workflow_id", Value: id}}, 3)
}

func TestMongoWorkflowHistoryAndReleaseRequireAuthorizedSnapshot(t *testing.T) {
	ctx, store := newMongoWorkflowFixture(t, WorkflowLookups{})
	const id, previousProject, nextProject = "mongo-workflow-authorized-snapshot", "workflow-source", "workflow-destination"
	initial := saveMongoWorkflow(t, store, domain.WorkflowDefinition{
		ID: id, ProjectID: previousProject, Name: "Original project workflow", AutoSelectSandbox: true,
	})
	firstDraft := initial
	firstDraft.Description = "Authorized draft"
	authorized := saveMongoWorkflow(t, store, firstDraft)
	originalHistory, err := store.WorkflowRevisionsForSnapshot(authorized)
	if err != nil || len(originalHistory) != 1 || originalHistory[0].Revision != initial.Revision {
		t.Fatalf("read authorized history: %v, entries = %d", err, len(originalHistory))
	}

	moving := authorized
	moving.ProjectID, moving.Description = nextProject, "Moved draft"
	moved := saveMongoWorkflow(t, store, moving)
	editing := moved
	editing.Description = "Destination draft"
	current := saveMongoWorkflow(t, store, editing)
	destinationHistory, err := store.WorkflowRevisionsForSnapshot(current)
	if err != nil || len(destinationHistory) != 1 || destinationHistory[0].Revision != moved.Revision {
		t.Fatalf("destination history included a source-project revision: %v, entries = %d", err, len(destinationHistory))
	}
	revisionID := destinationHistory[0].ID
	if _, found, err := store.WorkflowRevisionForSnapshot(current, originalHistory[0].ID); err != nil || found {
		t.Fatalf("destination could read private source history: %v, found = %t", err, found)
	}
	if _, err := store.WorkflowRevisionsForSnapshot(authorized); err == nil {
		t.Fatal("history listing accepted the source authorization after the move")
	} else {
		mustMongoProjectError(t, err, apperr.Conflict)
	}
	if _, found, err := store.WorkflowRevisionForSnapshot(authorized, revisionID); found {
		t.Fatal("read returned destination history under source authorization")
	} else {
		mustMongoProjectError(t, err, apperr.Conflict)
	}
	_, err = store.PublishWorkflowForSnapshot(authorized)
	mustMongoProjectError(t, err, apperr.Conflict)
	_, err = store.RestoreWorkflowRevisionForSnapshot(authorized, revisionID)
	mustMongoProjectError(t, err, apperr.Conflict)
	_, err = store.RestoreWorkflowRevisionForSnapshot(current, originalHistory[0].ID)
	mustMongoProjectError(t, err, apperr.NotFound)
	requireCount(t, ctx, store.db.Collection(workflowRevisions), bson.D{{Key: "workflow_id", Value: id}}, 3)
	still, found := store.Workflow(id)
	if !found || still.ProjectID != nextProject || still.Revision != current.Revision || still.Status != "draft" {
		t.Fatalf("denied operations changed the destination workflow: %+v", still)
	}
	published, err := store.PublishWorkflowForSnapshot(current)
	if err != nil || published.ProjectID != nextProject || published.PublishedRevision != current.Revision+1 {
		t.Fatalf("publish current authorized snapshot: %+v, %v", published, err)
	}
	_, err = store.RestoreWorkflowRevisionForSnapshot(current, revisionID)
	mustMongoProjectError(t, err, apperr.Conflict)
	restored, err := store.RestoreWorkflowRevisionForSnapshot(published, revisionID)
	if err != nil || restored.ProjectID != nextProject || restored.Revision != published.Revision+1 || restored.Description != moved.Description {
		t.Fatalf("restore current authorized snapshot: %+v, %v", restored, err)
	}

	if err := store.PutGenericTemplate(workflowstore.GenericTemplate{Workflow: domain.WorkflowDefinition{
		ID: id, Name: "Reserved template", AutoSelectSandbox: true,
	}}); err != nil {
		t.Fatal(err)
	}
	_, err = store.PublishWorkflowForSnapshot(restored)
	mustMongoProjectError(t, err, apperr.Conflict)
	generic, found := store.Workflow(id)
	if !found || !generic.Generic {
		t.Fatal("the generic catalog did not become authoritative")
	}
	generic, err = store.PublishWorkflowForSnapshot(generic)
	if err != nil || !generic.Generic || generic.Status != "published" {
		t.Fatalf("publish authorized generic template: %+v, %v", generic, err)
	}
}

func TestMongoWorkflowGenericBundleLegacyCollisionAndHistory(t *testing.T) {
	ctx, store := newMongoWorkflowFixture(t, WorkflowLookups{})
	const id = "mongo-reserved-template"
	const role = "template-role"
	base := workflowstore.GenericTemplate{
		Workflow: domain.WorkflowDefinition{ID: id, Name: "Generic", Description: "First", AutoSelectSandbox: true, Revision: 1},
		Agents:   []domain.AgentDefinition{{ID: role, Name: "Role", Prompt: "Initial prompt", Version: 1}},
		Rules:    []domain.RuleDefinition{{ID: "template-rule", Name: "Rule"}},
		Skills:   []domain.SkillDefinition{{ID: "template-skill", Name: "Skill"}}, PlaybookSeedVersion: 4, VerdictGateSeedVersion: 7,
	}
	if got := store.Workflows(); len(got) != 0 {
		t.Fatal("opening workflow storage seeded generic templates")
	}
	if err := store.PutGenericTemplate(base); err != nil {
		t.Fatal(err)
	}
	shadow := saveMongoWorkflow(t, store, domain.WorkflowDefinition{ID: id, Name: "Private legacy", ProjectID: "private-legacy", AutoSelectSandbox: true})
	shadow.Description = "Private legacy edit"
	shadow = saveMongoWorkflow(t, store, shadow)
	if effective, ok := store.Workflow(id); !ok || !effective.Generic || effective.ProjectID != "" || effective.Description != "First" ||
		shadow.Revision != 2 || len(store.Workflows()) != 1 || len(store.WorkflowRevisions(id)) != 0 {
		t.Fatal("generic template did not reserve its ID across listing, lookup and history")
	}
	var legacyRevision workflowRevisionDoc
	if err := store.db.Collection(workflowRevisions).FindOne(ctx,
		bson.D{{Key: "workflow_id", Value: id}, {Key: "generic", Value: false}}).Decode(&legacyRevision); err != nil {
		t.Fatal("regular workflow history is missing:", err)
	}
	if _, visible := store.WorkflowRevision(id, legacyRevision.ID); visible {
		t.Fatal("generic history exposed the same-ID regular snapshot")
	}
	_, err := store.RestoreWorkflowRevision(legacyRevision.ID)
	mustMongoProjectError(t, err, apperr.NotFound)

	current, _ := store.GenericWorkflowByID(id)
	saved := oneMongoWorkflowCommit(t, raceMongoWorkflowWrites(8, func(i int) (domain.WorkflowDefinition, error) {
		input := current
		input.Description = fmt.Sprintf("generic edit %d", i)
		return store.UpdateGenericWorkflow(input)
	}))
	var operations sync.WaitGroup
	var editErr, roleErr error
	operations.Go(func() {
		input := saved
		input.Description = "Edited beside a role write"
		saved, editErr = store.UpdateGenericWorkflow(input)
	})
	operations.Go(func() {
		_, roleErr = store.UpdateGenericAgent(id, domain.AgentDefinition{ID: role, Name: "Role", Prompt: "Updated prompt", Version: 1})
	})
	operations.Wait()
	bundle, exists := store.GenericTemplateByWorkflow(id)
	if editErr != nil || roleErr != nil || !exists || bundle.Workflow.Description != "Edited beside a role write" ||
		len(bundle.Agents) != 1 || bundle.Agents[0].Prompt != "Updated prompt" || bundle.Agents[0].Version != 2 ||
		len(bundle.Rules) != 1 || bundle.Rules[0].ID != "template-rule" || len(bundle.Skills) != 1 || bundle.Skills[0].ID != "template-skill" ||
		bundle.PlaybookSeedVersion != 4 || bundle.VerdictGateSeedVersion != 7 {
		t.Fatalf("template graph or bundle was lost during concurrent edits: %v %v", editErr, roleErr)
	}
	for _, result := range raceMongoWorkflowWrites(8, func(int) (domain.WorkflowDefinition, error) { return store.PublishGenericWorkflow(id) }) {
		published := result.workflow
		if result.err != nil || published.Revision != saved.Revision+1 || published.Version != 1 || published.PublishedRevision != published.Revision {
			t.Fatalf("generic publish did not return one consistent release: %v", result.err)
		}
	}
	history := store.WorkflowRevisions(id)
	if len(history) != 2 || history[1].Revision != current.Revision {
		t.Fatal("generic publish changed the existing SQL draft history contract")
	}
	restored, err := store.RestoreWorkflowRevision(history[1].ID)
	bundle, exists = store.GenericTemplateByWorkflow(id)
	if err != nil || !exists || !restored.Generic || restored.Description != "First" || restored.Revision != saved.Revision+2 ||
		bundle.Workflow.Revision != restored.Revision || len(bundle.Agents) != 1 || bundle.Agents[0].Prompt != "Updated prompt" ||
		len(bundle.Rules) != 1 || len(bundle.Skills) != 1 {
		t.Fatalf("generic restore changed bundles or selected the wrong definition: %v", err)
	}
}

func TestMongoWorkflowWriteFailureRollsBackHistory(t *testing.T) {
	ctx, store := newMongoWorkflowFixture(t, WorkflowLookups{})
	base := saveMongoWorkflow(t, store, domain.WorkflowDefinition{ID: "workflow-write-rollback", Name: "Fixture", AutoSelectSandbox: true})
	rejectNewRevision := bson.D{{Key: "revision", Value: bson.D{{Key: "$lte", Value: base.Revision}}}}
	if err := store.db.RunCommand(ctx, bson.D{{Key: "collMod", Value: workflowEntries}, {Key: "validator", Value: rejectNewRevision}}).Err(); err != nil {
		t.Fatal(err)
	}
	changed := base
	changed.Description = "Must fail after snapshot creation"
	if _, err := store.SaveWorkflow(changed); err == nil {
		t.Fatal("workflow update ignored the injected MongoDB validator")
	}
	if current, ok := store.Workflow(base.ID); !ok || current.Revision != base.Revision || current.Description != base.Description {
		t.Fatal("failed workflow update modified the catalog")
	}
	requireCount(t, ctx, store.db.Collection(workflowRevisions), bson.D{}, 0)
	if err := store.db.RunCommand(ctx, bson.D{{Key: "collMod", Value: workflowEntries}, {Key: "validator", Value: bson.D{}}}).Err(); err != nil {
		t.Fatal(err)
	}
	if current := saveMongoWorkflow(t, store, changed); current.Revision != base.Revision+1 || len(store.WorkflowRevisions(base.ID)) != 1 {
		t.Fatal("workflow update was not safely retryable after rollback")
	}
}

func TestMongoWorkflowRestoresOriginalSQLRevisionID(t *testing.T) {
	ctx, store := newMongoWorkflowFixture(t, WorkflowLookups{})
	legacy, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(legacy.Close)
	const id = "legacy-workflow-opaque-revision"
	base := saveMongoWorkflow(t, legacy.CatalogRepo, domain.WorkflowDefinition{
		ID: id, Name: "SQL definition", ProjectID: "fixture-project", AutoSelectSandbox: true,
	})
	current := base
	current.Description = "Edited in SQL"
	current = saveMongoWorkflow(t, legacy.CatalogRepo, current)
	revisions := legacy.WorkflowRevisions(id)
	if len(revisions) != 1 || !strings.HasPrefix(revisions[0].ID, "workflow-"+id+"-") {
		t.Fatal("legacy SQLite fixture did not produce a workflow revision ID")
	}
	payload, err := json.Marshal(current)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Collection(workflowEntries).InsertOne(ctx, workflowDoc{
		ID: workflowKey{ID: id}, Generation: 1, Revision: current.Revision,
		Payload: payload, UpdatedAtNS: current.UpdatedAt.UnixNano(),
	}); err != nil {
		t.Fatal(err)
	}
	imported := revisions[0]
	if _, err := store.db.Collection(workflowRevisions).InsertOne(ctx, workflowRevisionDoc{
		ID: imported.ID, WorkflowID: id, Generation: 1, ProjectID: base.ProjectID,
		Revision: imported.Revision, Version: imported.Version, Name: imported.Name,
		Payload: imported.Payload, CreatedAtNS: imported.CreatedAt.UnixNano(),
	}); err != nil {
		t.Fatal(err)
	}
	if saved, ok := store.WorkflowRevision(id, imported.ID); !ok || saved.ID != imported.ID || saved.Kind != imported.Kind ||
		saved.Revision != imported.Revision || saved.Version != imported.Version || saved.Summary != imported.Summary ||
		!saved.CreatedAt.Equal(imported.CreatedAt) || !bytes.Equal(saved.Payload, imported.Payload) {
		t.Fatal("imported workflow history did not preserve its SQL identifier and metadata")
	}
	if _, visible := store.WorkflowRevision("wrong-workflow", imported.ID); visible {
		t.Fatal("legacy revision ID escaped its workflow scope")
	}
	if restored, err := store.RestoreWorkflowRevision(imported.ID); err != nil || restored.Description != base.Description ||
		restored.Revision != current.Revision+1 {
		t.Fatalf("the original SQL revision ID could not be restored in scope: %v", err)
	}
}

func TestMongoWorkflowValidatesConfiguredSandboxAndNotifications(t *testing.T) {
	assets, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(assets.Close)
	const project, sandbox, botID = "workflow-validation-project", "configured-workflow-sandbox", "workflow-notification-bot"
	if err := assets.PutSandbox(domain.SandboxProfile{ID: sandbox, ProjectID: project, Name: "Configured sandbox", Driver: "native"}); err != nil {
		t.Fatal(err)
	}
	if err := assets.PutProject(domain.Project{ID: project, Name: "Workflow validation"}); err != nil {
		t.Fatal(err)
	}
	if err := assets.SaveNotificationBot(domain.NotificationBot{
		ID: botID, ProjectID: project, Name: "Fixture bot", BotID: "fixture-external-bot", Enabled: true,
		Target: &domain.BotChat{ID: "fixture-channel", Name: "Workflow fixture", Type: "group"},
	}, "synthetic-configuration-value"); err != nil {
		t.Fatal(err)
	}
	lookups := WorkflowLookups{
		Sandbox: assets.LookupWorkflowSandbox,
		NotificationBinding: func(_ context.Context, project string, bindings []domain.NotificationBinding) error {
			return assets.ValidateNotificationBindings(project, bindings, false)
		},
	}
	ctx, store := newMongoWorkflowFixture(t, lookups)
	wf := domain.WorkflowDefinition{ID: "workflow-validation", Name: "Validated", ProjectID: project, SandboxProfileID: sandbox,
		Nodes: []domain.WorkflowNode{{ID: "agent", Type: "agent", Notifications: []domain.NotificationBinding{{BotID: botID, Events: []string{"succeeded"}}}}},
	}
	saved := saveMongoWorkflow(t, store, wf)
	if published, err := store.PublishWorkflow(saved.ID); err != nil || published.SandboxProfileID != sandbox ||
		len(published.Nodes[0].Notifications) != 1 || published.PublishedRevision != published.Revision {
		t.Fatalf("valid configured workflow failed to publish: %v", err)
	}
	unknown := wf
	unknown.ID, unknown.SandboxProfileID = "unknown-sandbox", "missing-sandbox"
	if _, err := store.SaveWorkflow(unknown); err == nil || !strings.Contains(err.Error(), "sandbox profile") {
		t.Fatalf("unknown configured sandbox returned %v", err)
	}
	foreign := wf
	foreign.ID, foreign.ProjectID = "foreign-sandbox", "other-project"
	if _, err := store.SaveWorkflow(foreign); err == nil || !strings.Contains(err.Error(), "沙箱不属于") {
		t.Fatalf("private foreign sandbox returned %v", err)
	}
	foreign.ID, foreign.AutoSelectSandbox = "foreign-notification", true
	if _, err := store.SaveWorkflow(foreign); err == nil || !strings.Contains(err.Error(), "Bot 不属于") {
		t.Fatalf("foreign notification binding returned %v", err)
	}
	missingNotifications, err := OpenWorkflowsRepo(ctx, store.db, WorkflowLookups{Sandbox: assets.LookupWorkflowSandbox})
	if err != nil {
		t.Fatal(err)
	}
	wf.ID = "missing-notification-catalog"
	if _, err := missingNotifications.SaveWorkflow(wf); err == nil || !strings.Contains(err.Error(), "catalog is not configured") {
		t.Fatalf("missing notification catalog returned %v", err)
	}
	if workflows := store.Workflows(); len(workflows) != 1 {
		t.Fatal("validation failures persisted workflow records")
	}
}

func newMongoWorkflowFixture(t *testing.T, lookups WorkflowLookups) (context.Context, *WorkflowsRepo) {
	t.Helper()
	ctx, db := testDatabase(t, nil)
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	store, err := OpenWorkflowsRepo(ctx, db, lookups)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, store
}

func saveMongoWorkflow(t *testing.T, store workflowstore.Store, draft domain.WorkflowDefinition) domain.WorkflowDefinition {
	t.Helper()
	saved, err := store.SaveWorkflow(draft)
	if err != nil {
		t.Fatal(err)
	}
	return saved
}

type mongoWorkflowWriteResult struct {
	workflow domain.WorkflowDefinition
	err      error
}

func raceMongoWorkflowWrites(count int, write func(int) (domain.WorkflowDefinition, error)) []mongoWorkflowWriteResult {
	results := make(chan mongoWorkflowWriteResult, count)
	start := make(chan struct{})
	for i := range count {
		go func() {
			<-start
			workflow, err := write(i)
			results <- mongoWorkflowWriteResult{workflow, err}
		}()
	}
	close(start)
	batch := make([]mongoWorkflowWriteResult, 0, count)
	for range count {
		batch = append(batch, <-results)
	}
	return batch
}

func oneMongoWorkflowCommit(t *testing.T, results []mongoWorkflowWriteResult) domain.WorkflowDefinition {
	t.Helper()
	var saved domain.WorkflowDefinition
	commits := 0
	for _, result := range results {
		if result.err == nil {
			saved = result.workflow
			commits++
		} else {
			mustMongoProjectError(t, result.err, apperr.Conflict)
		}
	}
	if commits != 1 {
		t.Fatalf("expected a single successful versioned workflow edit, got %d", commits)
	}
	return saved
}
