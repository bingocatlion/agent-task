// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectcredentialstore"

	"github.com/gocql/gocql"
)

const scyllaCredentialKey = "AGENTFLOW_PROJECT_CREDENTIAL_KEY"

type scyllaCredentialFixture struct {
	ctx      context.Context
	sessions [2]*gocql.Session
	stores   [2]*ProjectCredentialsRepo
}

func testScyllaCredentialStores(t *testing.T) scyllaCredentialFixture {
	t.Helper()
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	other, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(other.Close)
	f := scyllaCredentialFixture{ctx: ctx, sessions: [2]*gocql.Session{session, other}}
	for i, session := range f.sessions {
		projects, err := OpenProjectsRepo(ctx, session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		accounts, err := OpenAccountsRepo(ctx, session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		f.stores[i], err = OpenProjectCredentialsRepo(ctx, session, keyspace, projects, accounts)
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv(scyllaCredentialKey, base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{13}, 32)))
	return f
}

func testCredentialActor(t *testing.T, store *ProjectCredentialsRepo, login string) projectcredentialstore.Actor {
	t.Helper()
	user, err := store.accounts.RefreshIdentity(domain.User{LoginName: login})
	if err != nil || user.ID <= 0 {
		t.Fatalf("prepare persisted account: %v", err)
	}
	return projectcredentialstore.Actor{UserID: user.ID}
}

func scyllaCredentialInput(name, variable, secret string) domain.ProjectCredentialInput {
	return domain.ProjectCredentialInput{
		Name: name, Kind: domain.ProjectCredentialToken,
		Fields: []domain.ProjectCredentialVariableInput{{Name: variable, Value: &secret}},
	}
}

func TestScyllaExecutionProjectCredentialPrivacyAndRotation(t *testing.T) {
	f := testScyllaCredentialStores(t)
	first, second := f.stores[0], f.stores[1]
	owner := testCredentialActor(t, first, "credential-owner")
	member := testCredentialActor(t, first, "credential-member")
	maintainer := testCredentialActor(t, first, "credential-maintainer")
	viewer := testCredentialActor(t, first, "credential-viewer")
	admin := testCredentialActor(t, first, "credential-admin")
	admin.PlatformAdmin = true
	if err := first.accounts.SetUserPlatformRole(admin.UserID, "admin"); err != nil {
		t.Fatal(err)
	}
	const project, id = "credential-project", "cred-service"
	if err := first.projects.PutProject(domain.Project{
		ID: project, OwnerID: owner.UserID, Name: "Credential test",
		Members: []domain.ProjectMember{
			{UserID: member.UserID, Role: "member"},
			{UserID: maintainer.UserID, Role: "maintainer"},
			{UserID: viewer.UserID, Role: "viewer"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	initialProject, found, err := first.projects.readRecord(f.ctx, project, true)
	if err != nil || !found {
		t.Fatalf("read starting project snapshot: %v", err)
	}
	const initialSecret = "synthetic-v5-secret-for-local-test"
	input := scyllaCredentialInput(" Fixture service ", "FIXTURE_SERVICE", initialSecret)
	created, err := first.SaveProjectCredentialForActor(f.ctx, project, id, true, input, owner)
	if err != nil || created.Name != "Fixture service" || created.ProjectID != project || created.ID != id {
		t.Fatalf("save generated credential: %v", err)
	}
	environment, err := second.ResolveProjectCredentialEnvForActor(f.ctx, project, []string{id}, member, true)
	if err != nil || environment["FIXTURE_SERVICE"] != initialSecret {
		t.Fatalf("member could not resolve authorized credential: %v", err)
	}
	if _, err := second.ResolveProjectCredentialEnvForActor(f.ctx, project, []string{id}, viewer, true); !errors.Is(err, projectcredentialstore.ErrForbidden) {
		t.Fatalf("viewer resolved project secret: %v", err)
	}
	if _, err := second.SaveProjectCredentialForActor(f.ctx, project, id, false, input, member); !errors.Is(err, projectcredentialstore.ErrForbidden) {
		t.Fatalf("member was able to mutate project credentials: %v", err)
	}
	if _, err := second.ProjectCredentialsForActor(f.ctx, project, admin); err != nil {
		t.Fatalf("persisted admin could not read metadata: %v", err)
	}
	if err := first.accounts.SetUserPlatformRole(admin.UserID, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := second.ProjectCredentialsForActor(f.ctx, project, admin); !errors.Is(err, projectcredentialstore.ErrForbidden) {
		t.Fatalf("stale admin hint remained authorized after demotion: %v", err)
	}
	admin.AllowlistedAdmin = true
	if _, err := second.ProjectCredentialsForActor(f.ctx, project, admin); err != nil {
		t.Fatalf("configured admin allowlist did not apply to an active account: %v", err)
	}
	var settings, metadata, values []byte
	query := "SELECT settings,credential_metadata,credential_values FROM " + first.projects.projects + " WHERE project_id = ?"
	if err := f.sessions[0].QueryWithContext(f.ctx, query, project).Consistency(gocql.LocalSerial).Scan(&settings, &metadata, &values); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(settings, initialProject.settings) || !bytes.Contains(metadata, []byte("FIXTURE_SERVICE")) ||
		bytes.Contains(metadata, []byte(initialSecret)) || bytes.Contains(values, []byte(initialSecret)) ||
		bytes.Contains(settings, []byte(created.ID)) {
		t.Fatal("credential write leaked into plaintext metadata/storage/settings or changed unrelated project settings")
	}
	var encrypted map[string][]byte
	if json.Unmarshal(values, &encrypted) != nil || len(encrypted[id]) == 0 || bytes.Contains(metadata, []byte(base64.StdEncoding.EncodeToString(encrypted[id]))) {
		t.Fatal("stored metadata exposed the encrypted value or its envelope was missing")
	}
	box, err := projectcredentialstore.Cipher()
	if err != nil {
		t.Fatal(err)
	}
	if opened, err := projectcredentialstore.Open(box, project, id, encrypted[id]); err != nil || opened["FIXTURE_SERVICE"] != initialSecret {
		t.Fatal("stored ciphertext could not be verified using the shared envelope")
	}
	if _, err := projectcredentialstore.Open(box, "other-project", id, encrypted[id]); err == nil {
		t.Fatal("ciphertext decrypted under a different project scope")
	}

	t.Setenv(scyllaCredentialKey, "invalid-local-key")
	workflow := domain.WorkflowDefinition{ProjectID: project, ProjectCredentialIDs: []string{id}}
	if err := second.ValidateWorkflowCredentialBindings(f.ctx, workflow); err != nil {
		t.Fatalf("metadata-only workflow binding required decryption: %v", err)
	}
	listed, err := second.ProjectCredentialsForActor(f.ctx, project, member)
	if err != nil || len(listed) != 1 || !listed[0].UpdatedAt.Equal(created.UpdatedAt) {
		t.Fatalf("metadata-only list did not survive invalid key: %v", err)
	}
	if _, err := second.ResolveProjectCredentialEnv(f.ctx, project, []string{id}); !errors.Is(err, projectcredentialstore.ErrKey) {
		t.Fatalf("strict credential read ignored missing current key: %v", err)
	}
	t.Setenv(scyllaCredentialKey, base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{19}, 32)))
	rename := domain.ProjectCredentialInput{
		Name: created.Name, Kind: created.Kind,
		Fields: []domain.ProjectCredentialVariableInput{{Name: "RENAMED_SERVICE", PreviousName: "FIXTURE_SERVICE"}},
	}
	if _, err := first.SaveProjectCredentialForActor(f.ctx, project, id, false, rename, maintainer); err == nil {
		t.Fatal("a failed prior-key decryption mutated the current credential")
	}
	names, err := second.ProjectCredentialVariableNames(f.ctx, project, []string{id})
	if err != nil || !slices.Equal(names, []string{"FIXTURE_SERVICE"}) {
		t.Fatalf("failed key rotation changed metadata: %v", err)
	}
	replacement := "synthetic-replacement-local"
	rename.Fields[0].Value = &replacement
	if _, err := first.SaveProjectCredentialForActor(f.ctx, project, id, false, rename, maintainer); err != nil {
		t.Fatalf("full secret replacement did not recover after key rotation: %v", err)
	}
	env, err := second.ResolveProjectCredentialEnvForActor(f.ctx, project, []string{id}, owner, true)
	if err != nil || len(env) != 1 || env["RENAMED_SERVICE"] != replacement {
		t.Fatalf("new secret or renamed field was not available from both connections: %v", err)
	}
	rename.Disabled = true
	rename.Fields[0].PreviousName = ""
	rename.Fields[0].Value = nil
	if _, err := first.SaveProjectCredential(f.ctx, project, id, false, rename); err != nil {
		t.Fatalf("disable should preserve an existing encrypted value: %v", err)
	}
	if err := second.ValidateWorkflowCredentialBindings(f.ctx, workflow); !errors.Is(err, projectcredentialstore.ErrUnavailable) {
		t.Fatalf("strict workflow accepted a disabled binding: %v", err)
	}
	if optional, err := second.ResolveAvailableProjectCredentialEnv(f.ctx, project, []string{id, "missing"}); err != nil || len(optional) != 0 {
		t.Fatalf("optional binding did not ignore disabled or missing credential: %v", err)
	}
	rename.Disabled = false
	if _, err := first.SaveProjectCredential(f.ctx, project, id, false, rename); err != nil {
		t.Fatal(err)
	}
	if env, err := second.ResolveProjectCredentialEnv(f.ctx, project, []string{id}); err != nil || env["RENAMED_SERVICE"] != replacement {
		t.Fatalf("disabled credential lost its sealed value when re-enabled: %v", err)
	}
	if err := second.DeleteProjectCredentialForActor(f.ctx, project, id, owner); err != nil {
		t.Fatal(err)
	}
	if list, err := first.ProjectCredentials(f.ctx, project); err != nil || len(list) != 0 {
		t.Fatalf("deleted credential remained visible: %v", err)
	}
}

func TestScyllaExecutionProjectCredentialConcurrentNamesAndIsolation(t *testing.T) {
	f := testScyllaCredentialStores(t)
	first, second := f.stores[0], f.stores[1]
	owner := testCredentialActor(t, first, "credential-concurrent-owner")
	const project, other = "scylla-credential-first-project", "scylla-credential-second-project"
	for _, id := range []string{project, other} {
		if err := first.projects.PutProject(domain.Project{ID: id, OwnerID: owner.UserID}); err != nil {
			t.Fatal(err)
		}
	}
	var successes [2]domain.ProjectCredential
	var outcomes [2]error
	start := make(chan struct{})
	var group sync.WaitGroup
	for i, store := range f.stores {
		group.Go(func() {
			<-start
			ids := [2]string{"credential-a", "credential-b"}
			names := [2]string{"Deployment", "dePLOYMENT"}
			input := scyllaCredentialInput(names[i], "DEPLOYMENT_KEY", "synthetic-cas-value")
			successes[i], outcomes[i] = store.SaveProjectCredentialForActor(f.ctx, project, ids[i], true, input, owner)
		})
	}
	close(start)
	group.Wait()
	var winningID string
	winners := 0
	for i, err := range outcomes {
		if errors.Is(err, projectcredentialstore.ErrName) {
			continue
		}
		if err != nil {
			t.Fatalf("concurrent create returned an unexpected error: %v", err)
		}
		winningID = successes[i].ID
		winners++
	}
	if winners != 1 {
		t.Fatalf("case-folded colliding names created %d credentials", winners)
	}
	visible, err := second.ProjectCredentials(f.ctx, project)
	if err != nil || len(visible) != 1 || visible[0].ID != winningID {
		t.Fatalf("losing candidate became credential authority: %v", err)
	}
	input := scyllaCredentialInput("Distinct name", "ALT_DEPLOYMENT_KEY", "synthetic-other")
	if _, err := second.SaveProjectCredential(f.ctx, project, winningID, true, input); !errors.Is(err, projectcredentialstore.ErrName) {
		t.Fatalf("same-project credential ID was not unique: %v", err)
	}
	if _, err := first.SaveProjectCredential(f.ctx, other, winningID, true, input); !errors.Is(err, projectcredentialstore.ErrName) {
		t.Fatalf("global credential ID was usable across projects: %v", err)
	}
	if _, err := second.ResolveProjectCredentialEnv(f.ctx, other, []string{winningID}); !errors.Is(err, projectcredentialstore.ErrUnavailable) {
		t.Fatalf("another project's ID resolved despite project scoping: %v", err)
	}
	crossBinding := domain.WorkflowDefinition{ProjectID: other, ProjectCredentialIDs: []string{winningID}}
	if err := second.ValidateWorkflowCredentialBindings(f.ctx, crossBinding); !errors.Is(err, projectcredentialstore.ErrUnavailable) {
		t.Fatalf("workflow validation crossed the project scope: %v", err)
	}
	created, err := second.SaveProjectCredential(f.ctx, project, "same-variable", true,
		scyllaCredentialInput("Different name", "deployment_key", "synthetic-variable-collision"))
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{winningID, created.ID}
	if _, err := first.ProjectCredentialVariableNames(f.ctx, project, ids); err == nil {
		t.Fatal("workflow binding allowed case-insensitive environment collisions")
	}
	if _, err := second.ResolveProjectCredentialEnv(f.ctx, project, ids); err == nil {
		t.Fatal("environment resolution allowed case-insensitive environment collisions")
	}
	if _, err := first.AvailableProjectCredentialMetadata(f.ctx, project, []string{winningID, winningID}); err == nil {
		t.Fatal("duplicate credential binding IDs were allowed")
	}
	if _, err := first.ProjectCredentialVariableNames(f.ctx, project, []string{"CREDENTIAL-A"}); !errors.Is(err, projectcredentialstore.ErrUnavailable) {
		t.Fatalf("case-folded ID resolved despite exact binding semantics: %v", err)
	}
}

func TestScyllaExecutionProjectCredentialUsesCurrentProjectFence(t *testing.T) {
	f := testScyllaCredentialStores(t)
	first, second := f.stores[0], f.stores[1]
	owner := testCredentialActor(t, first, "credential-fence-owner")
	maintainer := testCredentialActor(t, first, "credential-fence-maintainer")
	const project, id = "credential-fence", "fenced-token"
	if err := first.projects.PutProject(domain.Project{
		ID: project, OwnerID: owner.UserID, Members: []domain.ProjectMember{{UserID: maintainer.UserID, Role: "maintainer"}},
	}); err != nil {
		t.Fatal(err)
	}
	oldInput := scyllaCredentialInput("First token", "FENCED_TOKEN", "local-first-fence-value")
	original, err := first.SaveProjectCredentialForActor(f.ctx, project, id, true, oldInput, maintainer)
	if err != nil {
		t.Fatal(err)
	}
	before, err := first.snapshot(f.ctx, project, &maintainer, true, true)
	if err != nil {
		t.Fatal(err)
	}
	projectState, found := second.projects.Project(project)
	if !found {
		t.Fatal("created project was not readable")
	}
	projectState.Members = []domain.ProjectMember{{UserID: maintainer.UserID, Role: "viewer"}}
	if err := second.projects.PutProject(projectState); err != nil {
		t.Fatal(err)
	}
	metadata, values, err := encodeProjectCredentials(before)
	if err != nil {
		t.Fatal(err)
	}
	// A project mutation at the second connection occurred between the
	// first connection reading the roster and issuing its write.
	applied, err := first.commitProjectCredentials(f.ctx, before.project, metadata, values)
	if err != nil || applied {
		t.Fatalf("stale project authority was accepted: applied=%t err=%v", applied, err)
	}
	if _, err := first.SaveProjectCredentialForActor(f.ctx, project, id, false,
		scyllaCredentialInput("Forbidden overwrite", "FENCED_TOKEN", "local-forbidden-fence-value"), maintainer,
	); !errors.Is(err, projectcredentialstore.ErrForbidden) {
		t.Fatalf("demoted maintainer was allowed to save: %v", err)
	}
	if err := first.DeleteProjectCredentialForActor(f.ctx, project, id, maintainer); !errors.Is(err, projectcredentialstore.ErrForbidden) {
		t.Fatalf("demoted maintainer was allowed to remove the credential: %v", err)
	}
	persisted, err := second.ProjectCredentialsForActor(f.ctx, project, owner)
	if err != nil || len(persisted) != 1 || persisted[0].Name != original.Name || !persisted[0].UpdatedAt.Equal(original.UpdatedAt) {
		t.Fatalf("a stale or unauthorized mutation changed credential authority: %v", err)
	}
	latestInput := scyllaCredentialInput("Current token", "FENCED_TOKEN", "local-current-fence-value")
	captured, proceed := make(chan struct{}), make(chan struct{})
	var capture, resume sync.Once
	unblock := func() { resume.Do(func() { close(proceed) }) }
	defer unblock()
	delayedWrite := make(chan error, 1)
	go func() {
		delayedWrite <- first.mutateCredential(f.ctx, project, id, &owner, false, func(current *projectCredentialSnapshot) error {
			capture.Do(func() {
				close(captured)
				<-proceed
			})
			delete(current.metadata, id)
			delete(current.values, id)
			return nil
		})
	}()
	select {
	case <-captured:
	case err := <-delayedWrite:
		t.Fatalf("could not capture concurrent delete's authorized snapshot: %v", err)
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	if _, err := second.SaveProjectCredentialForActor(f.ctx, project, id, false, latestInput, owner); err != nil {
		t.Fatal(err)
	}
	unblock()
	select {
	case err := <-delayedWrite:
		if app, ok := apperr.As(err); !ok || app.Kind != apperr.Conflict {
			t.Fatalf("concurrent delete did not stop on the replaced credential: %v", err)
		}
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	applied, err = first.commitProjectCredentials(f.ctx, before.project, metadata, values)
	if err != nil || applied {
		t.Fatalf("stale credential writer rolled back a newer edit: applied=%t err=%v", applied, err)
	}
	env, err := first.ResolveProjectCredentialEnv(f.ctx, project, []string{id})
	if err != nil || env["FENCED_TOKEN"] != *latestInput.Fields[0].Value {
		t.Fatalf("current authoritative secret was changed by stale writer: %v", err)
	}
	archivedAt := time.Now().UTC()
	if err := second.projects.SetProjectArchived(project, &archivedAt, owner.UserID); err != nil {
		t.Fatal(err)
	}
	if _, err := first.ProjectCredentialsForActor(f.ctx, project, owner); !errors.Is(err, projectcredentialstore.ErrUnavailable) {
		t.Fatalf("archived project still disclosed credential metadata: %v", err)
	}
	if err := first.DeleteProjectCredential(f.ctx, project, id); !errors.Is(err, projectcredentialstore.ErrUnavailable) {
		t.Fatalf("archived project still allowed credential mutation: %v", err)
	}
}
