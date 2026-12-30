// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/assetstore"
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionSandboxReservedOverrideAndLegacyCollision(t *testing.T) {
	ctx, first, second := openScyllaSandboxPair(t)
	id := domain.PlatformDefaultSandboxID
	alias := " GENERIC-DOCKER "
	builtin := assetstore.GenericDockerSandbox()
	reserved, err := first.IsReservedSandboxID(alias)
	if err != nil || !reserved {
		t.Fatalf("case-folded sandbox default was not reserved: %v", err)
	}
	synthetic, found, err := second.SandboxForDelete(ctx, alias)
	if err != nil || !found || synthetic.Revision != "" || !reflect.DeepEqual(synthetic.Profile, builtin) {
		t.Fatalf("empty catalog did not return a synthetic default snapshot: %v", err)
	}
	if profile, found, err := second.LookupWorkflowSandbox(ctx, alias); err != nil || !found || !reflect.DeepEqual(profile, builtin) {
		t.Fatalf("workflow lookup did not resolve the reserved alias to the builtin profile: %v", err)
	}
	if listed := first.Sandboxes(); len(listed) != 1 || !reflect.DeepEqual(listed[0], builtin) {
		t.Fatal("empty directory did not list the builtin profile exactly once")
	}
	legacy := domain.SandboxProfile{ID: id, ProjectID: "legacy-project", Name: "Foreign collision", Driver: domain.SandboxDriverNative}
	requireScyllaSandboxKind(t, first.PutSandbox(legacy), apperr.Conflict)
	insertRawScyllaSandbox(t, ctx, first, legacy)
	afterCollision, found, err := second.SandboxForDelete(ctx, id)
	if err != nil || !found || afterCollision.Revision != "" || !reflect.DeepEqual(afterCollision.Profile, builtin) {
		t.Fatalf("a legacy project collision overrode the platform fallback: %v", err)
	}
	proposal := domain.SandboxProfile{ID: alias, ProjectID: "platform", Name: "Operator override", Driver: domain.SandboxDriverNative}
	if err := second.SaveSandboxForSnapshot(ctx, proposal, synthetic); err != nil {
		t.Fatal(err)
	}
	override, found, err := first.SandboxForDelete(ctx, alias)
	if err != nil || !found || override.Revision == "" || override.Profile.ID != id || override.Profile.ProjectID != "platform" ||
		!override.Profile.Shared || override.Profile.Name != proposal.Name || override.Profile.Driver != domain.SandboxDriverNative {
		t.Fatalf("platform override did not retain canonical visible scope and revision: %v", err)
	}
	if profile, found, err := second.LookupWorkflowSandbox(ctx, alias); err != nil || !found || !reflect.DeepEqual(profile, override.Profile) {
		t.Fatalf("workflow lookup did not refresh a reserved alias after publishing an override: %v", err)
	}
	proposal.Name = "stale writer"
	if err := second.SaveSandboxForSnapshot(ctx, proposal, synthetic); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("stale synthetic snapshot overwrote a published platform override: %v", err)
	}
	requireScyllaSandboxKind(t, first.DeleteSandbox(alias), apperr.Conflict)
	requireScyllaSandboxKind(t, second.DeleteSandboxForSnapshot(ctx, override), apperr.Conflict)
	if listed := first.Sandboxes(); len(listed) != 1 || listed[0].Name != override.Profile.Name || !listed[0].Shared {
		t.Fatal("listing revealed the reserved legacy collision or stale write")
	}
}

func TestScyllaExecutionSandboxWorkflowLookupObservesCurrentVisibility(t *testing.T) {
	ctx, reader, writer := openScyllaSandboxPair(t)
	const id, project, foreign = "sandbox-workflow-lookup", "source-project", "foreign-project"
	draft := domain.SandboxProfile{ID: id, ProjectID: project, Name: "Shared sandbox", Shared: true,
		Driver: domain.SandboxDriverNative, Environment: map[string]string{"APP_MODE": "first"}}
	if err := writer.PutSandbox(draft); err != nil {
		t.Fatal(err)
	}
	observe := func(want domain.SandboxProfile) [4]domain.SandboxProfile {
		t.Helper()
		var profiles [4]domain.SandboxProfile
		var found [4]bool
		var failures [4]error
		var readers sync.WaitGroup
		start := make(chan struct{})
		for index := range profiles {
			readers.Go(func() {
				<-start
				profiles[index], found[index], failures[index] = reader.LookupWorkflowSandbox(ctx, id)
			})
		}
		close(start)
		readers.Wait()
		for index, got := range profiles {
			if failures[index] != nil || !found[index] || !reflect.DeepEqual(got, want) ||
				!domain.CatalogVisible(got.ProjectID, got.Shared, project) || domain.CatalogVisible(got.ProjectID, got.Shared, foreign) != want.Shared {
				t.Fatalf("stale sandbox authority in lookup %d: %+v (%v)", index, got, failures[index])
			}
		}
		return profiles
	}
	old := observe(draft)
	old[0].Environment["APP_MODE"] = "caller local"
	for _, sibling := range old[1:] {
		if sibling.Environment["APP_MODE"] != "first" {
			t.Fatal("one lookup changed another lookup's sandbox environment")
		}
	}
	previous, found, err := writer.SandboxForDelete(ctx, id)
	if err != nil || !found || !reflect.DeepEqual(previous.Profile, draft) {
		t.Fatalf("caller mutation leaked into the sandbox authority: %v", err)
	}
	next := draft
	next.Name, next.Shared = "Private sandbox", false
	next.Environment = map[string]string{"APP_MODE": "second"}
	if err := writer.SaveSandboxForSnapshot(ctx, next, previous); err != nil {
		t.Fatal(err)
	}
	observe(next)
	if !old[1].Shared || old[1].Environment["APP_MODE"] != "first" {
		t.Fatal("saving a private profile changed an earlier caller's snapshot")
	}
	current, found, err := writer.SandboxForDelete(ctx, id)
	if err != nil || !found || current.Revision == previous.Revision {
		t.Fatalf("current private sandbox snapshot: %v", err)
	}
	if err := writer.DeleteSandboxForSnapshot(ctx, current); err != nil {
		t.Fatal(err)
	}
	if _, found, err := reader.LookupWorkflowSandbox(ctx, id); err != nil || found {
		t.Fatalf("workflow lookup returned a deleted profile: found=%v err=%v", found, err)
	}
}

func TestScyllaExecutionSandboxWorkflowQueuedReadsObserveShareRevocation(t *testing.T) {
	ctx, reader, writer := openScyllaSandboxPair(t)
	const id, project, foreign = "queued-sandbox-workflow-lookup", "source-project", "foreign-project"
	profile := domain.SandboxProfile{ID: id, ProjectID: project, Name: "Shared profile", Driver: domain.SandboxDriverNative,
		Shared: true, Environment: map[string]string{"APP_MODE": "shared"}}
	if err := writer.PutSandbox(profile); err != nil {
		t.Fatal(err)
	}
	previous, found, err := writer.SandboxForDelete(ctx, id)
	if err != nil || !found || !previous.Profile.Shared {
		t.Fatalf("initial shared sandbox is unavailable: found=%t err=%v", found, err)
	}

	cohort := &reader.workflowReads
	cohort.window = 8 * time.Second // LookupWorkflowSandbox keeps its 12-second read deadline.
	requests, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()
	loaded, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	first := cohort.join(requests, id, func(ctx context.Context, id string) (sandboxRecord, error) {
		row, err := reader.readSandboxRecord(ctx, id)
		close(loaded)
		select {
		case <-release:
			return row, err
		case <-ctx.Done():
			return sandboxRecord{}, ctx.Err()
		}
	})
	first.ready <- struct{}{}
	waitForClosedReadSignal(t, loaded)
	private := profile
	private.Shared = false
	private.Environment = map[string]string{"APP_MODE": "private"}
	if err := writer.SaveSandboxForSnapshot(ctx, private, previous); err != nil {
		t.Fatal(err)
	}

	const callers = 20
	var profiles [callers]domain.SandboxProfile
	var foundProfiles [callers]bool
	var failures [callers]error
	var waiters sync.WaitGroup
	returned := make(chan struct{}, callers)
	for index := range profiles {
		waiters.Go(func() {
			profiles[index], foundProfiles[index], failures[index] = reader.LookupWorkflowSandbox(requests, id)
			returned <- struct{}{}
		})
	}
	queued := waitForFixedTargetCohort(t, ctx, cohort, id, callers)
	if queued == first {
		t.Fatal("lookups entered a read that observed the earlier share")
	}
	queued.ready <- struct{}{}
	select {
	case <-returned:
		t.Fatal("the new same-key cohort returned while its predecessor was still active")
	case <-time.After(20 * time.Millisecond):
	}
	// Check both the earlier request's stable snapshot and the new requests'
	// fresh private profile. Each caller owns the decoded environment.
	select {
	case release <- struct{}{}:
	case <-first.done:
		t.Fatal("the earlier read completed before the fixture released it")
	}
	row, err := cohort.await(requests, id, first)
	if err != nil {
		t.Fatal(err)
	}
	original, found, err := row.effectiveSnapshot()
	if err != nil || !found || !reflect.DeepEqual(original.Profile, profile) {
		t.Fatalf("earlier request lost its original sandbox snapshot: found=%t err=%v", found, err)
	}
	for range callers {
		waitForClosedReadSignal(t, returned)
	}
	waiters.Wait()
	for index, current := range profiles {
		if failures[index] != nil || !foundProfiles[index] || !reflect.DeepEqual(current, private) ||
			domain.CatalogVisible(current.ProjectID, current.Shared, foreign) {
			t.Fatalf("lookups did not observe committed revocation: caller=%d found=%t err=%v", index, foundProfiles[index], failures[index])
		}
	}
	profiles[0].Environment["APP_MODE"] = "local-only"
	if profiles[1].Environment["APP_MODE"] != "private" {
		t.Fatal("one lookup mutated another caller's decoded environment")
	}
}

func TestScyllaExecutionSandboxSnapshotFencesAndRecreation(t *testing.T) {
	ctx, first, second := openScyllaSandboxPair(t)
	const id = "private-sandbox-cas"
	profile := domain.SandboxProfile{ID: id, ProjectID: "source-project", Name: "Private", Driver: domain.SandboxDriverSeatbelt,
		Privileged: true, ReadOnlyRootFS: true, DockerfileID: "runtime-only", Dockerfile: &domain.SandboxDockerfile{Content: "FROM scratch"},
		Environment: map[string]string{"APP_MODE": "sandbox"},
	}
	if err := first.SaveSandboxForSnapshot(ctx, profile, assetstore.SandboxDeleteSnapshot{}); err != nil {
		t.Fatal(err)
	}
	before, found, err := second.SandboxForDelete(ctx, id)
	if err != nil || !found || before.Revision == "" || before.Profile.Driver != domain.SandboxDriverNative ||
		before.Profile.Privileged || before.Profile.ReadOnlyRootFS || before.Profile.DockerfileID != "" ||
		before.Profile.Dockerfile != nil || before.Profile.Environment["APP_MODE"] != "sandbox" {
		t.Fatalf("legacy native alias did not persist the platform-safe canonical fields: %v", err)
	}
	foreign := before.Profile
	foreign.ProjectID = "foreign-project"
	requireScyllaSandboxKind(t, first.PutSandbox(foreign), apperr.Conflict)
	requireScyllaSandboxKind(t, second.SaveSandboxForSnapshot(ctx, foreign, before), apperr.Conflict)
	forged := before
	forged.Profile.Shared = true
	if err := first.SaveSandboxForSnapshot(ctx, before.Profile, forged); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("guard accepted a snapshot with a different visibility policy: %v", err)
	}

	type outcome struct {
		profile domain.SandboxProfile
		err     error
	}
	begin, outcomes := make(chan struct{}), make(chan outcome, 2)
	stores := []*SandboxRepo{first, second}
	for i, store := range stores {
		go func() {
			<-begin
			next := before.Profile
			next.Shared = i == 0
			next.Name = []string{"First competing edit", "Second competing edit"}[i]
			outcomes <- outcome{next, store.SaveSandboxForSnapshot(ctx, next, before)}
		}()
	}
	close(begin)
	var winner domain.SandboxProfile
	wins := 0
	for range stores {
		result := <-outcomes
		if result.err == nil {
			winner, wins = result.profile, wins+1
		} else if !errors.Is(result.err, assetstore.ErrChanged) {
			t.Fatalf("competing save returned an unexpected error: %v", result.err)
		}
	}
	if wins != 1 {
		t.Fatalf("two processes saved against the same sandbox revision: %d commits", wins)
	}
	current, found, err := first.SandboxForDelete(ctx, id)
	if err != nil || !found || current.Revision == before.Revision || !reflect.DeepEqual(current.Profile, winner) {
		t.Fatalf("wrong winning revision after concurrent saves: %v", err)
	}
	if err := second.DeleteSandboxForSnapshot(ctx, before); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("stale delete applied after a provider edited the profile: %v", err)
	}
	if err := second.DeleteSandboxForSnapshot(ctx, current); err != nil {
		t.Fatal(err)
	}
	tombstone, err := first.readSandboxRecord(ctx, id)
	if err != nil || !tombstone.deleted || tombstone.live() || len(tombstone.payload) != 0 || tombstone.version <= 1 {
		t.Fatalf("delete did not retain a metadata-only generation fence: %v", err)
	}
	if _, found, err := first.SandboxForDelete(ctx, id); err != nil || found || len(first.Sandboxes()) != 1 {
		t.Fatalf("deleted candidate still appeared in the sandbox catalog: %v", err)
	}
	if err := first.SaveSandboxForSnapshot(ctx, foreign, assetstore.SandboxDeleteSnapshot{}); err != nil {
		t.Fatal(err)
	}
	if err := second.DeleteSandboxForSnapshot(ctx, current); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("stale prior generation deleted a re-created sandbox: %v", err)
	}
	if err := second.SaveSandboxForSnapshot(ctx, current.Profile, current); !errors.Is(err, assetstore.ErrChanged) {
		t.Fatalf("stale prior generation overwrote a re-created sandbox: %v", err)
	}
	recreated, found, err := first.SandboxForDelete(ctx, id)
	if err != nil || !found || recreated.Revision == current.Revision || recreated.Profile.ProjectID != foreign.ProjectID {
		t.Fatalf("recreation failed to publish a new explicit owner and revision: %v", err)
	}
}

func TestScyllaExecutionSandboxDockerMetadataAndStaleDirectory(t *testing.T) {
	ctx, first, second := openScyllaSandboxPair(t)
	const ghost = "hint-without-an-authoritative-row"
	if err := first.stageSandboxDirectory(ctx, ghost); err != nil {
		t.Fatal(err)
	}
	if _, found, err := second.LookupWorkflowSandbox(ctx, ghost); err != nil || found || len(second.Sandboxes()) != 1 {
		t.Fatalf("staged hint appeared as an executable profile: %v", err)
	}
	docker := domain.SandboxProfile{
		ID: "container-catalog", ProjectID: "catalog-project", Name: "Docker recipe", Driver: " docker ", DockerfileID: "runtime-only",
		Description: "Recipe and environment", Privileged: true, NetworkDisabled: true, ReadOnlyRootFS: true,
		CPUMillicores: 1250, MemoryMiB: 256, StorageMiB: 2048, Environment: map[string]string{"BUILD_MODE": "isolated"},
		Dockerfile: &domain.SandboxDockerfile{Content: "FROM scratch\nCOPY config/example.txt /app/config.txt",
			Files: map[string]string{"config/example.txt": "fixture Docker context"}},
	}
	badPath := docker
	badPath.Dockerfile = &domain.SandboxDockerfile{Content: "FROM scratch", Files: map[string]string{"../escape": "rejected"}}
	requireScyllaSandboxKind(t, first.PutSandbox(badPath), apperr.Invalid)
	badEnv := docker
	badEnv.Environment = map[string]string{"INVALID=NAME": "value"}
	requireScyllaSandboxKind(t, second.PutSandbox(badEnv), apperr.Invalid)
	badDriver := docker
	badDriver.Driver = domain.SandboxDriverLocal
	requireScyllaSandboxKind(t, second.PutSandbox(badDriver), apperr.Invalid)
	badNativeNetwork := domain.SandboxProfile{ID: "native-network", Name: "Requires network isolation",
		Driver: domain.SandboxDriverBwrap, NetworkDisabled: true}
	requireScyllaSandboxKind(t, second.PutSandbox(badNativeNetwork), apperr.Invalid)
	tooLarge := docker
	tooLarge.Description = strings.Repeat("x", sandboxMaxPayload)
	requireScyllaSandboxKind(t, first.PutSandbox(tooLarge), apperr.Invalid)
	if _, found := second.Sandbox(docker.ID); found {
		t.Fatal("invalid sandbox input made a profile visible")
	}
	if err := first.PutSandbox(docker); err != nil {
		t.Fatal(err)
	}
	actual, found, err := second.LookupWorkflowSandbox(ctx, docker.ID)
	docker.Driver, docker.DockerfileID = domain.SandboxDriverDocker, ""
	if err != nil || !found || !reflect.DeepEqual(actual, docker) {
		t.Fatalf("Docker profile did not retain exact resource limits, recipe context and project settings: %v", err)
	}
	legacy := domain.SandboxProfile{ID: "legacy-local", ProjectID: "catalog-project", Name: "Old local",
		Driver: domain.SandboxDriverLocal, Privileged: true, ReadOnlyRootFS: true, Dockerfile: &domain.SandboxDockerfile{Content: "FROM scratch"}}
	insertRawScyllaSandbox(t, ctx, first, legacy)
	migrated, found, err := second.LookupWorkflowSandbox(ctx, legacy.ID)
	if err != nil || !found || migrated.Driver != domain.SandboxDriverNative || migrated.Privileged ||
		migrated.ReadOnlyRootFS || migrated.Dockerfile != nil {
		t.Fatalf("legacy local row could run without native isolation: %v", err)
	}
	list := second.Sandboxes()
	if len(list) != 3 || list[0].ID != docker.ID || list[1].ID != legacy.ID || list[2].ID != domain.PlatformDefaultSandboxID {
		t.Fatalf("ordered sandbox list mishandled stale hints and builtin fallback: %v", list)
	}
}

func insertRawScyllaSandbox(t *testing.T, ctx context.Context, store *SandboxRepo, profile domain.SandboxProfile) {
	t.Helper()
	payload, err := json.Marshal(profile)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.stageSandboxDirectory(ctx, profile.ID); err != nil {
		t.Fatal(err)
	}
	initial := sandboxRecord{id: profile.ID}
	next, err := advanceSandbox(initial)
	if err != nil {
		t.Fatal(err)
	}
	next.projectID, next.payload = profile.ProjectID, payload
	if applied, err := store.writeSandbox(ctx, initial, next); err != nil || !applied {
		t.Fatalf("could not install a test-only legacy sandbox row: %v", err)
	}
}

func openScyllaSandboxPair(t *testing.T) (context.Context, *SandboxRepo, *SandboxRepo) {
	t.Helper()
	ctx, primary, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, primary, keyspace, true); err != nil {
		t.Fatal(err)
	}
	secondary, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(secondary.Close)
	open := func(session *gocql.Session) *SandboxRepo {
		t.Helper()
		store, err := OpenSandboxRepo(ctx, session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	return ctx, open(primary), open(secondary)
}

func requireScyllaSandboxKind(t *testing.T, err error, kind apperr.Kind) {
	t.Helper()
	if !projectErrorKind(err, kind) {
		t.Fatalf("wanted sandbox error kind %v, got %v", kind, err)
	}
}
