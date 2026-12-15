// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/workflowstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionWorkflowConcurrentSavePublishRestoreAndRecreate(t *testing.T) {
	ctx, _, _, stores := testScyllaWorkflowStores(t)
	const id = "workflows-scylla-cas"
	draft := domain.WorkflowDefinition{
		ID: id, Name: "Delivery", ProjectID: "project-a",
		Nodes: []domain.WorkflowNode{{ID: "step", Type: "command", Command: "printf fixture"}},
	}
	initial := oneScyllaWorkflowWrite(t, raceScyllaWorkflowWrites(stores, func(i int, store *WorkflowsRepo) (domain.WorkflowDefinition, error) {
		input := draft
		input.Description = fmt.Sprintf("initial choice %d", i)
		return store.SaveWorkflow(input)
	}))
	if initial.Revision != 1 || initial.Edges == nil || initial.SandboxProfileID != workflowstore.DefaultSandboxProfileID ||
		len(initial.Nodes) != 1 || initial.Nodes[0].Type != "script" || initial.Nodes[0].ScriptLanguage != "shell" ||
		initial.Nodes[0].Command != "" || initial.Nodes[0].Script != "printf fixture" || len(stores[0].WorkflowRevisions(id)) != 0 {
		t.Fatalf("concurrent creation failed to normalize or wrote a prior snapshot: %+v", initial)
	}

	saved := oneScyllaWorkflowWrite(t, raceScyllaWorkflowWrites(stores, func(i int, store *WorkflowsRepo) (domain.WorkflowDefinition, error) {
		input := initial
		input.Description = fmt.Sprintf("edited choice %d", i)
		return store.SaveWorkflow(input)
	}))
	history := stores[1].WorkflowRevisions(id)
	if saved.Revision != initial.Revision+1 || len(history) != 1 {
		t.Fatalf("concurrent save got revision %d and %d snapshots", saved.Revision, len(history))
	}
	first := history[0]
	if first.EntityID != id || first.Revision != initial.Revision || decodeScyllaWorkflowRevision(t, first).Description != initial.Description {
		t.Fatal("concurrent save did not snapshot exactly the superseded definition")
	}
	if _, found := stores[0].WorkflowRevision("other-workflow", first.ID); found {
		t.Fatal("history was readable under another workflow ID")
	}

	var released domain.WorkflowDefinition
	for _, result := range raceScyllaWorkflowWrites(stores, func(_ int, store *WorkflowsRepo) (domain.WorkflowDefinition, error) {
		return store.PublishWorkflow(id)
	}) {
		current := result.workflow
		if result.err != nil || current.Status != "published" || current.Version != 1 || current.Revision != saved.Revision+1 ||
			current.PublishedRevision != current.Revision || current.Description != saved.Description {
			t.Fatalf("publication diverged: revision=%d version=%d err=%v", current.Revision, current.Version, result.err)
		}
		if released.Revision != 0 && !released.UpdatedAt.Equal(current.UpdatedAt) {
			t.Fatal("same publication recorded multiple release timestamps")
		}
		released = current
	}
	if h := stores[1].WorkflowRevisions(id); len(h) != 2 || h[0].Revision != saved.Revision || h[1].ID != first.ID {
		t.Fatalf("idempotent publication left the wrong history: %d snapshots", len(h))
	}

	later := released
	later.Description = "Next draft"
	later = saveScyllaWorkflow(t, stores[1], later)
	if later.Revision != released.Revision+1 || later.Version != released.Version || later.PublishedRevision != released.Revision {
		t.Fatalf("editing disturbed the last published release: %+v", later)
	}
	releaseHistory := stores[0].WorkflowRevisions(id)
	if len(releaseHistory) != 3 || releaseHistory[0].Revision != released.Revision {
		t.Fatal("the release ceased to be a readable immutable revision after editing")
	}
	releaseRevision := releaseHistory[0]
	releaseSnapshot := decodeScyllaWorkflowRevision(t, releaseRevision)
	if releaseSnapshot.Status != "published" || releaseSnapshot.Version != 1 || releaseSnapshot.PublishedRevision != released.Revision ||
		releaseSnapshot.Description != released.Description || !releaseSnapshot.UpdatedAt.Equal(released.UpdatedAt) {
		t.Fatal("the published snapshot contains the later draft")
	}
	second, err := stores[0].PublishWorkflow(id)
	if err != nil || second.Version != 2 || second.PublishedRevision != second.Revision || second.Revision != later.Revision+1 {
		t.Fatalf("publish next saved revision: %v", err)
	}
	if prior, found := stores[1].WorkflowRevision(id, releaseRevision.ID); !found || !bytes.Equal(prior.Payload, releaseRevision.Payload) {
		t.Fatal("new publication rewrote a previous release")
	}

	restored, err := stores[1].RestoreWorkflowRevision(first.ID)
	if err != nil || restored.Revision != second.Revision+1 || restored.ProjectID != initial.ProjectID ||
		restored.Description != initial.Description || restored.Version != second.Version || restored.PublishedRevision != second.Revision {
		t.Fatalf("restore did not create a new draft of the retained definition: %v", err)
	}
	if err := stores[0].DeleteWorkflow(id); err != nil {
		t.Fatal(err)
	}
	if _, found := stores[1].Workflow(id); found || len(stores[0].WorkflowRevisions(id)) != 0 {
		t.Fatal("deleted workflow or its prior-generation history remained publicly visible")
	}
	_, err = stores[0].SaveWorkflow(restored)
	requireScyllaWorkflowError(t, err, apperr.Conflict)
	_, err = stores[1].RestoreWorkflowRevision(first.ID)
	requireScyllaWorkflowError(t, err, apperr.NotFound)

	recreated := saveScyllaWorkflow(t, stores[1], domain.WorkflowDefinition{ID: id, Name: "Recreated", ProjectID: "project-b", AutoSelectSandbox: true})
	if recreated.Revision <= restored.Revision || len(stores[0].WorkflowRevisions(id)) != 0 {
		t.Fatal("recreation reused an earlier edit revision or inherited prior-project history")
	}
	if _, found := stores[1].WorkflowRevision(id, first.ID); found {
		t.Fatal("old project history leaked onto the recreated workflow")
	}
	_, err = stores[1].RestoreWorkflowRevision(first.ID)
	requireScyllaWorkflowError(t, err, apperr.NotFound)
	_, err = stores[0].SaveWorkflow(restored)
	requireScyllaWorkflowError(t, err, apperr.Conflict)
	if current, found := stores[0].Workflow(id); !found || current.ProjectID != recreated.ProjectID || current.Revision != recreated.Revision {
		t.Fatal("outdated legacy operation changed the recreated workflow")
	}
	archived, err := stores[1].row(ctx, id, false, first.Revision)
	if err != nil || archived.project != initial.ProjectID || !bytes.Equal(archived.payload, first.Payload) {
		t.Fatalf("recreation rewrote or removed the retained historical payload: %v", err)
	}
}

func TestScyllaExecutionWorkflowPointReadsObserveNewPublication(t *testing.T) {
	_, _, _, stores := testScyllaWorkflowStores(t)
	reader, writer := stores[0], stores[1]
	const id = "workflow-point-read"
	draft := saveScyllaWorkflow(t, writer, domain.WorkflowDefinition{
		ID: id, Name: "Workflow point read", ProjectID: "project-a", Tags: []string{"first"},
		Nodes: []domain.WorkflowNode{{ID: "step", Type: "script", ScriptLanguage: "shell", Script: "printf first",
			ArtifactOutputs: []domain.ArtifactContract{{Name: "report", Path: "report.txt"}}}},
	})
	observe := func(want domain.WorkflowDefinition, script, tag string) [4]domain.WorkflowDefinition {
		t.Helper()
		var results [4]domain.WorkflowDefinition
		var found [4]bool
		var readers sync.WaitGroup
		start := make(chan struct{})
		for index := range results {
			readers.Go(func() {
				<-start
				results[index], found[index] = reader.Workflow(id)
			})
		}
		close(start)
		readers.Wait()
		for index, got := range results {
			if !found[index] || got.Revision != want.Revision || got.Version != want.Version ||
				got.PublishedRevision != want.PublishedRevision || got.Status != want.Status ||
				len(got.Nodes) != 1 || got.Nodes[0].Script != script || len(got.Nodes[0].ArtifactOutputs) != 1 ||
				got.Nodes[0].ArtifactOutputs[0].Path != "report.txt" || !slices.Equal(got.Tags, []string{tag}) {
				t.Fatalf("point read returned stale or incomplete workflow %d: %+v", index, got)
			}
		}
		return results
	}
	first, err := writer.PublishWorkflowForSnapshot(draft)
	if err != nil || first.Status != "published" || first.Version != 1 || first.PublishedRevision != first.Revision {
		t.Fatalf("publish initial workflow: %+v, %v", first, err)
	}
	prior := observe(first, "printf first", "first")
	prior[0].Nodes[0].ArtifactOutputs[0].Path = "local-only.txt"
	prior[0].Tags[0] = "local-only"
	for _, sibling := range prior[1:] {
		if sibling.Nodes[0].ArtifactOutputs[0].Path != "report.txt" || sibling.Tags[0] != "first" {
			t.Fatal("one caller changed another caller's workflow graph or settings")
		}
	}

	change := prior[1]
	change.Nodes[0].Script = "printf second"
	change.Tags = []string{"second"}
	next := saveScyllaWorkflow(t, writer, change)
	if next.Revision != first.Revision+1 || next.Version != first.Version || next.PublishedRevision != first.Revision {
		t.Fatalf("save did not preserve the previous publication: %+v", next)
	}
	observe(next, "printf second", "second")
	second, err := writer.PublishWorkflowForSnapshot(next)
	if err != nil || second.Status != "published" || second.Version != first.Version+1 ||
		second.Revision != next.Revision+1 || second.PublishedRevision != second.Revision {
		t.Fatalf("publish changed workflow: %+v, %v", second, err)
	}
	observe(second, "printf second", "second")
	if prior[2].Version != first.Version || prior[2].Nodes[0].Script != "printf first" {
		t.Fatal("a later publication changed an earlier caller's snapshot")
	}
}

func TestScyllaExecutionWorkflowGenericBundlePrecedenceAndHistory(t *testing.T) {
	ctx, _, _, stores := testScyllaWorkflowStores(t)
	const id, roleID = "scylla-reserved-template", "template-role"
	base := workflowstore.GenericTemplate{
		Workflow:            domain.WorkflowDefinition{ID: id, Name: "Generic", Description: "Original generic", AutoSelectSandbox: true, Revision: 1},
		Agents:              []domain.AgentDefinition{{ID: roleID, Name: "Agent", Prompt: "Initial prompt", Version: 1}},
		Rules:               []domain.RuleDefinition{{ID: "template-rule", Name: "Rule"}},
		Skills:              []domain.SkillDefinition{{ID: "template-skill", Name: "Skill"}},
		PlaybookSeedVersion: 4, VerdictGateSeedVersion: 7,
	}
	if len(stores[0].Workflows()) != 0 || len(stores[1].GenericTemplates()) != 0 {
		t.Fatal("opening the workflow store implicitly seeded templates")
	}
	legacy := saveScyllaWorkflow(t, stores[0], domain.WorkflowDefinition{
		ID: id, Name: "Private legacy", ProjectID: "private-project", AutoSelectSandbox: true,
	})
	legacy.Description = "Private edit"
	legacy = saveScyllaWorkflow(t, stores[0], legacy)
	regularHistory := stores[1].WorkflowRevisions(id)
	if len(regularHistory) != 1 || regularHistory[0].Revision != legacy.Revision-1 {
		t.Fatal("missing independently written regular history")
	}
	regularRevision := regularHistory[0]

	if err := stores[1].PutGenericTemplate(base); err != nil {
		t.Fatal(err)
	}
	if current, found := stores[0].Workflow(id); !found || !current.Generic || current.ProjectID != "" || current.Description != base.Workflow.Description {
		t.Fatal("same-ID regular workflow shadowed the generic authority")
	}
	if all := stores[1].Workflows(); len(all) != 1 || !all[0].Generic || len(stores[0].WorkflowRevisions(id)) != 0 {
		t.Fatal("workflow listing or generic history exposed the colliding regular scope")
	}
	if _, found := stores[0].WorkflowRevision(id, regularRevision.ID); found {
		t.Fatal("direct lookup exposed the colliding regular revision")
	}
	_, err := stores[1].RestoreWorkflowRevision(regularRevision.ID)
	requireScyllaWorkflowError(t, err, apperr.NotFound)

	current, ok := stores[0].GenericWorkflowByID(id)
	if !ok || current.Revision != base.Workflow.Revision {
		t.Fatal("generic read returned the wrong definition")
	}
	saved := oneScyllaWorkflowWrite(t, raceScyllaWorkflowWrites(stores, func(i int, store *WorkflowsRepo) (domain.WorkflowDefinition, error) {
		input := current
		input.Description = fmt.Sprintf("generic edit %d", i)
		return store.UpdateGenericWorkflow(input)
	}))
	var edited domain.WorkflowDefinition
	var editErr, roleErr error
	start := make(chan struct{})
	var group sync.WaitGroup
	group.Go(func() {
		<-start
		input := saved
		input.Description = "Graph edit beside role update"
		edited, editErr = stores[0].UpdateGenericWorkflow(input)
	})
	group.Go(func() {
		<-start
		role := base.Agents[0]
		role.Prompt = "Changed role"
		_, roleErr = stores[1].UpdateGenericAgent(id, role)
	})
	close(start)
	group.Wait()
	if editErr != nil || roleErr != nil || edited.Revision != saved.Revision+1 {
		t.Fatalf("graph revision and role metadata writes did not compose: %v %v", editErr, roleErr)
	}
	assertScyllaWorkflowBundle(t, stores[1], base, edited.Revision, edited.Description)

	for _, result := range raceScyllaWorkflowWrites(stores, func(_ int, store *WorkflowsRepo) (domain.WorkflowDefinition, error) {
		return store.PublishGenericWorkflow(id)
	}) {
		wf := result.workflow
		if result.err != nil || !wf.Generic || wf.Version != 1 || wf.Revision != edited.Revision+1 || wf.PublishedRevision != wf.Revision {
			t.Fatalf("generic publish diverged: revision=%d version=%d err=%v", wf.Revision, wf.Version, result.err)
		}
	}
	history := stores[0].WorkflowRevisions(id)
	if len(history) != 2 || history[0].Revision != saved.Revision || history[1].Revision != current.Revision || history[1].ID == regularRevision.ID {
		t.Fatal("generic publication wrote redundant history or exposed the regular namespace")
	}
	restored, err := stores[1].RestoreWorkflowRevision(history[1].ID)
	if err != nil || restored.Revision != edited.Revision+2 || !restored.Generic || restored.Description != base.Workflow.Description {
		t.Fatalf("restoration did not select the historical generic definition: %v", err)
	}
	assertScyllaWorkflowBundle(t, stores[0], base, restored.Revision, base.Workflow.Description)
	regularRow, err := stores[1].row(ctx, id, false, regularRevision.Revision)
	if err != nil || regularRow.project != legacy.ProjectID || !bytes.Equal(regularRow.payload, regularRevision.Payload) {
		t.Fatalf("generic history writes overwrote the regular workflow snapshot: %v", err)
	}
}

func assertScyllaWorkflowBundle(t *testing.T, store *WorkflowsRepo, original workflowstore.GenericTemplate, revision int, description string) {
	t.Helper()
	bundle, found := store.GenericTemplateByWorkflow(original.Workflow.ID)
	if !found || bundle.Workflow.Revision != revision || bundle.Workflow.Description != description ||
		bundle.Workflow.ProjectID != "" || bundle.Workflow.Shared ||
		len(bundle.Agents) != 1 || bundle.Agents[0].Version != 2 || bundle.Agents[0].Prompt != "Changed role" ||
		len(bundle.Rules) != 1 || bundle.Rules[0].ID != original.Rules[0].ID ||
		len(bundle.Skills) != 1 || bundle.Skills[0].ID != original.Skills[0].ID ||
		bundle.PlaybookSeedVersion != original.PlaybookSeedVersion || bundle.VerdictGateSeedVersion != original.VerdictGateSeedVersion {
		t.Fatal("workflow mutation dropped or changed the template bundle or generic scope")
	}
}

func testScyllaWorkflowStores(t *testing.T) (context.Context, *gocql.Session, string, [2]*WorkflowsRepo) {
	t.Helper()
	ctx, primary, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, primary, keyspace, true); err != nil {
		t.Fatal(err)
	}
	second, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Close)
	var stores [2]*WorkflowsRepo
	for index, session := range []*gocql.Session{primary, second} {
		stores[index], err = OpenWorkflowsRepo(ctx, session, keyspace, workflowstore.Lookups{})
		if err != nil {
			t.Fatal(err)
		}
	}
	return ctx, primary, keyspace, stores
}

type scyllaWorkflowWrite struct {
	workflow domain.WorkflowDefinition
	err      error
}

func raceScyllaWorkflowWrites(stores [2]*WorkflowsRepo, callback func(int, *WorkflowsRepo) (domain.WorkflowDefinition, error)) []scyllaWorkflowWrite {
	results := make([]scyllaWorkflowWrite, 4)
	start := make(chan struct{})
	var group sync.WaitGroup
	for i := range results {
		group.Go(func() {
			<-start
			results[i].workflow, results[i].err = callback(i, stores[i%len(stores)])
		})
	}
	close(start)
	group.Wait()
	return results
}

func oneScyllaWorkflowWrite(t *testing.T, results []scyllaWorkflowWrite) domain.WorkflowDefinition {
	t.Helper()
	var winner domain.WorkflowDefinition
	count := 0
	for _, result := range results {
		if result.err != nil {
			requireScyllaWorkflowError(t, result.err, apperr.Conflict)
			continue
		}
		count++
		winner = result.workflow
	}
	if count != 1 {
		t.Fatalf("got %d winning workflow writes, want one", count)
	}
	return winner
}

func requireScyllaWorkflowError(t *testing.T, err error, kind apperr.Kind) {
	t.Helper()
	if actual, found := apperr.As(err); !found || actual.Kind != kind {
		t.Fatalf("want application error kind %d, got %v", kind, err)
	}
}

func saveScyllaWorkflow(t *testing.T, store *WorkflowsRepo, draft domain.WorkflowDefinition) domain.WorkflowDefinition {
	t.Helper()
	saved, err := store.SaveWorkflow(draft)
	if err != nil {
		t.Fatal(err)
	}
	return saved
}

func decodeScyllaWorkflowRevision(t *testing.T, revision domain.DefinitionRevision) domain.WorkflowDefinition {
	t.Helper()
	var wf domain.WorkflowDefinition
	if err := json.Unmarshal(revision.Payload, &wf); err != nil {
		t.Fatal(err)
	}
	return wf
}

func TestScyllaExecutionWorkflowCandidateCannotBecomeAuthority(t *testing.T) {
	ctx, session, keyspace, stores := testScyllaWorkflowStores(t)
	const id, phantom = "candidate-reused-scope", "candidate-never-written"
	live := saveScyllaWorkflow(t, stores[0], domain.WorkflowDefinition{
		ID: id, Name: "Original scope", ProjectID: "original-project", AutoSelectSandbox: true,
	})
	candidates := qualifiedTable(keyspace, "mantis_execution_workflows_by_bucket")
	addCandidate := func(candidateID string, generic bool) {
		t.Helper()
		if err := session.QueryWithContext(ctx, "INSERT INTO "+candidates+" (bucket, workflow_id, generic) VALUES (?, ?, ?)",
			workflowCatalogBucket(candidateID), candidateID, generic).Consistency(gocql.LocalQuorum).Exec(); err != nil {
			t.Fatal(err)
		}
	}
	addCandidate(phantom, false)
	addCandidate(phantom, true)
	addCandidate(id, true)
	if listed := stores[1].Workflows(); len(listed) != 1 || listed[0].ID != live.ID || listed[0].ProjectID != live.ProjectID || listed[0].Generic {
		t.Fatalf("unverifiable candidate overrode a live project definition: %d listed", len(listed))
	}
	if _, found := stores[1].Workflow(phantom); found || len(stores[1].GenericTemplates()) != 0 {
		t.Fatal("orphaned candidates materialized generic or project definitions")
	}
	if err := stores[0].DeleteWorkflow(id); err != nil {
		t.Fatal(err)
	}
	addCandidate(id, false)
	if listed := stores[1].Workflows(); len(listed) != 0 {
		t.Fatalf("stale candidate resurrected a deleted definition: %d listed", len(listed))
	}
	recreated := saveScyllaWorkflow(t, stores[0], domain.WorkflowDefinition{
		ID: id, Name: "Current scope", ProjectID: "current-project", AutoSelectSandbox: true,
	})
	if listed := stores[1].Workflows(); len(listed) != 1 || listed[0].ID != recreated.ID ||
		listed[0].ProjectID != recreated.ProjectID || listed[0].Revision != recreated.Revision || listed[0].Generic {
		t.Fatalf("listing did not revalidate the recreated workflow authority: %d listed", len(listed))
	}
}

func TestScyllaExecutionWorkflowLargeSaveRetainsCompleteHistory(t *testing.T) {
	_, _, _, stores := testScyllaWorkflowStores(t)
	const workflowID = "workflow-large-atomic-snapshot"
	const bodySize = 1536 << 10
	a := strings.Repeat("abcdef", bodySize/6)
	b := strings.Repeat("987654", bodySize/6)
	original := saveScyllaWorkflow(t, stores[0], domain.WorkflowDefinition{
		ID: workflowID, Name: "Large workflow", ProjectID: "project-a", AutoSelectSandbox: true, Description: a,
	})
	draft := original
	draft.Description = b
	saved := saveScyllaWorkflow(t, stores[1], draft)
	if saved.Revision != original.Revision+1 {
		t.Fatalf("large workflow save advanced to revision %d, want %d", saved.Revision, original.Revision+1)
	}
	if live, found := stores[0].Workflow(workflowID); !found || live.Description != b {
		t.Fatal("large workflow live payload is missing or incomplete")
	}
	history := stores[1].WorkflowRevisions(workflowID)
	if len(history) != 1 || decodeScyllaWorkflowRevision(t, history[0]).Description != a {
		t.Fatal("large workflow save did not publish its full superseded payload")
	}

	oversize := saved
	oversize.Description = strings.Repeat("x", 4<<20)
	_, err := stores[0].SaveWorkflow(oversize)
	requireScyllaWorkflowError(t, err, apperr.Invalid)
	if live, found := stores[1].Workflow(workflowID); !found || live.Revision != saved.Revision || live.Description != b {
		t.Fatal("rejected oversized payload changed the current workflow")
	}
	if retained := stores[0].WorkflowRevisions(workflowID); len(retained) != 1 ||
		retained[0].ID != history[0].ID || !bytes.Equal(retained[0].Payload, history[0].Payload) {
		t.Fatal("rejected oversized payload changed workflow history")
	}
}

func TestScyllaExecutionCatalogV4PreservesV3AuthorityAndAudit(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	plan, err := readCatalogPlan()
	if err != nil || len(plan) < 4 {
		t.Fatalf("execution catalog does not include v4: %v", err)
	}
	predecessorDigests := []string{
		"1a66ad3e7b543d9de3af2627cd56931abccf5a3d1a2f7da2db0365b3483546be",
		"010fc2fbaf3e7e12a62340b0d58c45fed0c72868a188f1e9281352732c8319c3",
		"0f3550c878efa2134a1638f069dd50a14cfe6392d962b62fe0cad34c37fbb7d8",
	}
	db := catalogDB{session: session, keyspace: keyspace}
	if err := db.executeSchema(ctx, plan[0].statements[0]); err != nil {
		t.Fatal(err)
	}
	predecessorRecords := make([]catalogRecord, len(predecessorDigests))
	for i, step := range plan[:len(predecessorDigests)] {
		if step.SHA256 != predecessorDigests[i] {
			t.Fatalf("installed v%d migration changed", step.Version)
		}
		prepared, err := db.prepare(ctx, step)
		if err != nil {
			t.Fatal(err)
		}
		for _, statement := range step.statements {
			if err := db.executeSchema(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.seal(ctx, prepared); err != nil {
			t.Fatal(err)
		}
		predecessorRecords[i], err = db.serialRecord(ctx, step.Version)
		if err != nil {
			t.Fatal(err)
		}
	}
	before, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || before.Version != 3 || len(before.History) != 3 || len(before.Pending) != len(plan)-3 || before.Pending[0].Version != 4 {
		t.Fatalf("v3 catalog failed to audit before workflow migration: version=%d err=%v", before.Version, err)
	}
	if _, err := OpenWorkflowsRepo(ctx, session, keyspace, workflowstore.Lookups{}); err == nil {
		t.Fatal("workflow adapter attached before its catalog migration")
	}

	accounts := &AccountsRepo{session: session, table: qualifiedTable(keyspace, accountsTable), bootstrapTable: qualifiedTable(keyspace, accountBootstrapTable)}
	projects := &ProjectsRepo{session: session, projects: qualifiedTable(keyspace, projectTable), candidates: qualifiedTable(keyspace, projectCandidateTable)}
	runners := &RunnersRepo{
		session: session, registry: qualifiedTable(keyspace, runnerRegistryTable),
		sessions: qualifiedTable(keyspace, runnerSessionTable), scopes: qualifiedTable(keyspace, runnerByScopeTable),
		accounts: accounts, projects: projects,
	}
	runs := &RunsRepo{session: session, table: qualifiedTable(keyspace, catalogCommandsTable)}

	owner, err := accounts.RefreshIdentity(domain.User{LoginName: "existing-workflow-migration-owner"})
	if err != nil {
		t.Fatal(err)
	}
	const projectID, runnerID, leaseOwner = "existing-v3-project", "existing-v3-runner", "existing-v3-worker"
	if err := projects.PutProject(domain.Project{ID: projectID, Name: "Existing v3 project", OwnerID: owner.ID}); err != nil {
		t.Fatal(err)
	}
	runnerHash := strings.Repeat("a", 64)
	if err := runners.RegisterRunner(domain.Runner{
		ID: runnerID, Name: "Existing v3 Runner", OwnerUserID: owner.ID, SessionTokenHash: runnerHash,
		RunnerVersion: "99.0.0", Status: domain.RunnerStatusOnline,
	}, false); err != nil {
		t.Fatal(err)
	}
	if err := runners.SetRunnerSharedProjects(runnerID, owner.ID, []string{projectID}); err != nil {
		t.Fatal(err)
	}
	dispatch := runstore.Dispatch{ProjectID: projectID, DispatchKey: "retained-v3-run", Fingerprint: strings.Repeat("b", 64)}
	proposal := scyllaRunFixture(projectID)
	proposal.ExecutionContext.ExecutionRunnerID = runnerID
	proposal.ExecutionContext.ResponsibleUserID = owner.ID
	run, created, err := runs.CreateDispatchedRunContext(ctx, proposal, dispatch)
	if err != nil || !created {
		t.Fatalf("prepare v3 run receipt: created=%t err=%v", created, err)
	}
	if err := runs.TryAcquireRunLease(run.ID, leaseOwner, 0, 5*time.Minute); err != nil {
		t.Fatal(err)
	}
	retained, err := runs.RunForDispatch(projectID, dispatch.DispatchKey, dispatch.Fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	authorityBytes := func() [3][]byte {
		t.Helper()
		read := func(query, id string) []byte {
			t.Helper()
			var raw []byte
			if err := session.QueryWithContext(ctx, query, id).Consistency(gocql.LocalSerial).Scan(&raw); err != nil || len(raw) == 0 {
				t.Fatalf("read preexisting authority payload: %v", err)
			}
			return raw
		}
		return [3][]byte{
			read("SELECT run_payload FROM "+runs.table+" WHERE command_id = ?", strings.TrimPrefix(run.ID, runIDPrefix)),
			read("SELECT settings FROM "+projects.projects+" WHERE project_id = ?", projectID),
			read("SELECT profile FROM "+runners.registry+" WHERE runner_id = ?", runnerID),
		}
	}
	oldBytes := authorityBytes()

	upgraded, err := ApplyCatalog(ctx, session, keyspace, false)
	assertScyllaCatalogInstalled(t, upgraded, len(plan), err)
	if !slices.Equal(before.History, upgraded.History[:3]) || upgraded.History[3].SHA256 != plan[3].SHA256 {
		t.Fatal("v4 migration replaced an applied receipt or recorded the wrong digest")
	}
	for i, prior := range predecessorRecords {
		if read, err := db.serialRecord(ctx, i+1); err != nil || read != prior {
			t.Fatalf("v4 migration changed v%d audit fields, batch ID or timestamps: %v", i+1, err)
		}
	}
	for i, raw := range authorityBytes() {
		if !bytes.Equal(raw, oldBytes[i]) {
			t.Fatalf("v4 migration rewrote preexisting authority payload %d", i)
		}
	}
	runs, err = OpenRunsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	after, err := runs.RunForDispatch(projectID, dispatch.DispatchKey, dispatch.Fingerprint)
	if err != nil || after.ID != retained.ID || after.Revision != retained.Revision ||
		after.OwnerInstanceID != leaseOwner || after.Generation != retained.Generation || !after.LeaseUntil.Equal(retained.LeaseUntil) {
		t.Fatalf("v4 migration changed the v3 run receipt or live lease: %v", err)
	}
	accounts, err = OpenAccountsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	projects, err = OpenProjectsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	if membership, found, err := projects.ProjectMembership(projectID); err != nil || !found || membership.OwnerID != owner.ID {
		t.Fatalf("v4 migration disturbed the v3 project scope: %v", err)
	}
	runners, err = OpenRunnersRepo(ctx, session, keyspace, accounts, projects)
	if err != nil {
		t.Fatal(err)
	}
	if verified, err := runners.CheckRunnerSession(ctx, runnerID, runnerHash); err != nil || !verified {
		t.Fatalf("v4 migration invalidated the v3 Runner session: %v", err)
	}
	if runner, found := runners.Runner(runnerID); !found || runner.OwnerUserID != owner.ID || !slices.Equal(runner.SharedProjectIDs, []string{projectID}) {
		t.Fatal("v4 migration disturbed v3 Runner ownership or project sharing")
	}
	workflows, err := OpenWorkflowsRepo(ctx, session, keyspace, workflowstore.Lookups{})
	if err != nil || len(workflows.Workflows()) != 0 {
		t.Fatalf("v4 catalog did not expose an initially empty workflow store: %v", err)
	}
	replayed, err := ApplyCatalog(ctx, session, keyspace, false)
	if err != nil || !slices.Equal(replayed.History, upgraded.History) {
		t.Fatalf("re-running v4 migration changed the audit history: %v", err)
	}
}
