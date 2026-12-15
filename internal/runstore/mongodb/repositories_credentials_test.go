// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectcredentialstore"
	"agentflow/internal/repo"
	"agentflow/internal/repositorystore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoExecutionRepositoriesDefaultFences(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	projects, err := OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	repositories, err := OpenRepositoriesRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	alpha := domain.Project{ID: "repository-alpha", Name: "Alpha", OwnerID: 11}
	beta := domain.Project{ID: "repository-beta", Name: "Beta", OwnerID: 22}
	for _, project := range []domain.Project{alpha, beta} {
		if err := projects.PutProject(project); err != nil {
			t.Fatal(err)
		}
	}
	owner, admin := repositorystore.Actor{UserID: 11}, repositorystore.Actor{UserID: 33, PlatformAdmin: true}
	remote := domain.Repository{ID: "repo-default", ProjectID: alpha.ID, Name: "Code", CloneURL: "https://git.example.invalid/code.git"}
	if _, err := repositories.SaveRepository(ctx, remote, domain.Repository{}, repositorystore.Actor{UserID: 22}); !hasApplicationError(err, apperr.Forbidden) {
		t.Fatalf("foreign project create: %v", err)
	}
	bad := remote
	bad.CloneURL = "https://git.example.invalid/code.git?token=fixture"
	if _, err := repositories.SaveRepository(ctx, bad, domain.Repository{}, owner); !hasApplicationError(err, apperr.Invalid) {
		t.Fatalf("credential query allowed: %v", err)
	}
	saved, err := repositories.SaveRepository(ctx, remote, domain.Repository{}, owner)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repositories.SaveRepository(ctx, remote, domain.Repository{}, owner); !hasApplicationError(err, apperr.Conflict) {
		t.Fatalf("same-ID create replaced an existing repo: %v", err)
	}
	alpha.DefaultRepositoryID = remote.ID
	if err := projects.PutProjectForRepositoryActor(alpha, owner); err != nil {
		t.Fatal(err)
	}
	if got, found, err := repositories.DefaultRepository(ctx, alpha.ID); err != nil || !found || got.ID != saved.ID || got.CloneURL != remote.CloneURL {
		t.Fatalf("project default resolution: found=%t error=%v", found, err)
	}
	newOwner := alpha
	newOwner.OwnerID = 44
	if err := projects.PutProject(newOwner); err != nil {
		t.Fatal(err)
	}
	if _, err := repositories.SaveRepository(ctx, saved, saved, owner); !hasApplicationError(err, apperr.Forbidden) {
		t.Fatalf("former owner updated repository: %v", err)
	}
	if err := projects.PutProject(alpha); err != nil {
		t.Fatal(err)
	}
	move := saved
	move.ProjectID = beta.ID
	if _, err := repositories.SaveRepository(ctx, move, saved, owner); !hasApplicationError(err, apperr.Forbidden) {
		t.Fatalf("cross-owner transfer: %v", err)
	}
	if _, err := repositories.SaveRepository(ctx, move, saved, admin); err != nil {
		t.Fatal(err)
	}
	if err := repositories.DeleteScopedRepository(ctx, saved, owner); !hasApplicationError(err, apperr.Conflict) {
		t.Fatalf("stale origin delete: %v", err)
	}
	if current, ok := projects.Project(alpha.ID); !ok || current.DefaultRepositoryID != "" {
		t.Fatal("transfer did not clear the previous project default")
	}
	if err := projects.PutProjectForRepositoryActor(alpha, owner); !hasApplicationError(err, apperr.Invalid) {
		t.Fatalf("stale project settings restored foreign default: %v", err)
	}
	inBeta, _ := repositories.Repository(saved.ID)
	beta.DefaultRepositoryID = inBeta.ID
	if err := projects.PutProject(beta); err != nil {
		t.Fatal(err)
	}
	var race sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan error, 2)
	race.Go(func() {
		<-start
		errs <- projects.PutProject(beta)
	})
	race.Go(func() {
		<-start
		errs <- repositories.DeleteScopedRepository(ctx, inBeta, admin)
	})
	close(start)
	race.Wait()
	close(errs)
	for err := range errs {
		if err != nil && !hasApplicationError(err, apperr.Invalid) {
			t.Fatalf("concurrent default write/delete: %v", err)
		}
	}
	if current, ok := projects.Project(beta.ID); !ok || current.DefaultRepositoryID != "" {
		t.Fatal("repository deletion left a dangling project default")
	}
	if _, found, err := repositories.DefaultRepository(ctx, beta.ID); err != nil || found {
		t.Fatalf("repository default survived delete: found=%t error=%v", found, err)
	}
	if err := projects.SetProjectArchived(alpha.ID, ptrTime(time.Now()), owner.UserID); err != nil {
		t.Fatal(err)
	}
	if _, err := repositories.SaveRepository(ctx, remote, domain.Repository{}, admin); !hasApplicationError(err, apperr.Forbidden) {
		t.Fatalf("archive accepted repository mutation: %v", err)
	}
}

func TestMongoExecutionProjectCredentialsAuthorizationRotationAndSQLCiphertext(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	projects, err := OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	vault, err := OpenProjectCredentialsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	project := domain.Project{ID: "credential-alpha", Name: "Alpha", OwnerID: 11, Members: []domain.ProjectMember{
		{UserID: 12, Role: domain.ProjectRoleMaintainer}, {UserID: 13, Role: domain.ProjectRoleMember}, {UserID: 14, Role: domain.ProjectRoleViewer},
	}}
	foreign := domain.Project{ID: "credential-beta", Name: "Beta", OwnerID: 21}
	for _, p := range []domain.Project{project, foreign} {
		if err := projects.PutProject(p); err != nil {
			t.Fatal(err)
		}
	}
	key := make([]byte, 32)
	t.Setenv("AGENTFLOW_PROJECT_CREDENTIAL_KEY", base64.StdEncoding.EncodeToString(key))
	owner := projectcredentialstore.Actor{UserID: 11}
	maintainer := projectcredentialstore.Actor{UserID: 12}
	member := projectcredentialstore.Actor{UserID: 13}
	viewer := projectcredentialstore.Actor{UserID: 14}
	id, name := "fixture-cloud", "PRIVATE_FIXTURE_TOKEN"
	secret := "fixture-secret-no-external-value"
	input := domain.ProjectCredentialInput{Name: "Cloud", Kind: domain.ProjectCredentialToken,
		Fields: []domain.ProjectCredentialVariableInput{{Name: name, Value: &secret}}}

	// Import a ciphertext emitted by the existing SQL adapter without
	// decrypting or re-encoding it during the fixture migration.
	sql, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sql.Close)
	if err := sql.PutProject(domain.Project{ID: project.ID, Name: project.Name}); err != nil {
		t.Fatal(err)
	}
	sqlMeta, err := sql.SaveProjectCredential(ctx, project.ID, id, true, input)
	if err != nil {
		t.Fatal(err)
	}
	var envelope struct{ Ciphertext []byte }
	if err := sql.DB.WithContext(ctx).Table("project_credentials").Select("ciphertext").Where("id = ?", id).Take(&envelope).Error; err != nil {
		t.Fatal(err)
	}
	imported := projectCredentialDoc{ID: id, ProjectID: project.ID, Name: sqlMeta.Name, Kind: sqlMeta.Kind, Variables: sqlMeta.Variables,
		UpdatedAtNS: sqlMeta.UpdatedAt.UnixNano(), Ciphertext: envelope.Ciphertext}
	if _, err := db.Collection(projectCredentialEntries).InsertOne(ctx, imported); err != nil {
		t.Fatal(err)
	}
	if env, err := vault.ResolveProjectCredentialEnvForActor(ctx, project.ID, []string{id}, member, true); err != nil || env[name] != secret {
		t.Fatalf("Mongo could not open SQL v1 envelope: %v", err)
	}
	admin := projectcredentialstore.Actor{UserID: 87, PlatformAdmin: true}
	adminAccount := accountDoc{ID: admin.UserID, LoginName: "fixture-era-admin", CanonicalLogin: "fixture-era-admin", PlatformRole: domain.PlatformRoleAdmin}
	if _, err := db.Collection(accountEntries).InsertOne(ctx, adminAccount); err != nil {
		t.Fatal(err)
	}
	if env, err := vault.ResolveProjectCredentialEnvForActor(ctx, project.ID, []string{id}, admin, true); err != nil || env[name] != secret {
		t.Fatalf("current platform admin could not resolve the credential: %v", err)
	}
	if _, err := db.Collection(accountEntries).UpdateOne(ctx, idFilter(admin.UserID),
		setFields(bson.D{{Key: "platform_role", Value: ""}})); err != nil {
		t.Fatal(err)
	}
	if env, err := vault.ResolveProjectCredentialEnvForActor(ctx, project.ID, []string{id}, admin, true); !errors.Is(err, projectcredentialstore.ErrForbidden) || env != nil {
		t.Fatalf("revoked platform role still resolved a secret: %v", err)
	}

	if _, err := vault.ResolveProjectCredentialEnvForActor(ctx, project.ID, []string{id}, viewer, true); !errors.Is(err, projectcredentialstore.ErrForbidden) {
		t.Fatalf("viewer resolved secret: %v", err)
	}
	if _, err := vault.ResolveProjectCredentialEnvForActor(ctx, foreign.ID, []string{id}, projectcredentialstore.Actor{UserID: 21}, true); !errors.Is(err, projectcredentialstore.ErrUnavailable) {
		t.Fatalf("foreign project resolved secret: %v", err)
	}
	if _, err := vault.SaveProjectCredentialForActor(ctx, project.ID, id, false, input, member); !errors.Is(err, projectcredentialstore.ErrForbidden) {
		t.Fatalf("member mutated credential: %v", err)
	}
	input.Fields = []domain.ProjectCredentialVariableInput{{Name: "RENAMED_FIXTURE_TOKEN", PreviousName: name}}
	renamed, err := vault.SaveProjectCredentialForActor(ctx, project.ID, id, false, input, maintainer)
	if err != nil || len(renamed.Variables) != 1 || renamed.Variables[0] != input.Fields[0].Name {
		t.Fatalf("rename did not preserve secret: %v", err)
	}
	if names, err := vault.ProjectCredentialVariableNamesForActor(ctx, project.ID, []string{id}, member); err != nil || len(names) != 1 || names[0] != input.Fields[0].Name {
		t.Fatalf("metadata lookup: %v", err)
	}
	meta, err := vault.ProjectCredentialsForActor(ctx, project.ID, member)
	raw, _ := json.Marshal(meta)
	if err != nil || len(meta) != 1 || strings.Contains(string(raw), secret) || strings.Contains(string(raw), "ciphertext") {
		t.Fatalf("public metadata failed: %v", err)
	}
	key[0] = 1
	t.Setenv("AGENTFLOW_PROJECT_CREDENTIAL_KEY", base64.StdEncoding.EncodeToString(key))
	if _, err := vault.SaveProjectCredentialForActor(ctx, project.ID, id, false, input, owner); err == nil {
		t.Fatal("mask-only edit succeeded with the wrong key")
	}
	if env, err := vault.ResolveProjectCredentialEnvForActor(ctx, project.ID, []string{id}, owner, true); err == nil || env != nil {
		t.Fatal("old envelope was readable with rotated key")
	}
	replacement := "fixture-replacement-value"
	input.Fields[0].Value = &replacement
	if _, err := vault.SaveProjectCredentialForActor(ctx, project.ID, id, false, input, owner); err != nil {
		t.Fatal(err)
	}
	input.Disabled = true
	if _, err := vault.SaveProjectCredentialForActor(ctx, project.ID, id, false, input, owner); err != nil {
		t.Fatal(err)
	}
	if _, err := vault.ResolveProjectCredentialEnvForActor(ctx, project.ID, []string{id}, owner, true); !errors.Is(err, projectcredentialstore.ErrUnavailable) {
		t.Fatalf("strict disabled resolution: %v", err)
	}
	if env, err := vault.ResolveProjectCredentialEnvForActor(ctx, project.ID, []string{id}, owner, false); err != nil || len(env) != 0 {
		t.Fatalf("partial disabled resolution: %v", err)
	}
	if err := vault.DeleteProjectCredentialForActor(ctx, foreign.ID, id, projectcredentialstore.Actor{UserID: 21}); !errors.Is(err, projectcredentialstore.ErrUnavailable) {
		t.Fatalf("cross-project delete: %v", err)
	}
	if err := vault.DeleteProjectCredentialForActor(ctx, project.ID, id, maintainer); err != nil {
		t.Fatal(err)
	}
}

func hasApplicationError(err error, kind apperr.Kind) bool {
	application, ok := apperr.As(err)
	return ok && application.Kind == kind
}

func ptrTime(value time.Time) *time.Time { return &value }
