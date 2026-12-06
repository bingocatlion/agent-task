package hub

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
	"mantis.local/mantis/repoidentity"
)

// RepositoryInput links a Git repository and its repository-relative OpenSpec root.
type RepositoryInput struct {
	Project      string `json:"project"`
	Remote       string `json:"remote"`
	OpenSpecRoot string `json:"openspec_root,omitempty"`
	RequestID    string `json:"request_id,omitempty"`
}

// RepositoryBinding is an immutable project-scoped source identity.
type RepositoryBinding struct {
	ID           string `json:"id"`
	Project      string `json:"project"`
	Remote       string `json:"remote"`
	OpenSpecRoot string `json:"openspec_root"`
}

// PlanSource identifies the repository and checklist selected at import.
type PlanSource = storage.TaskPlanSource

// LinkRepository creates or returns a stable binding. It never accesses the remote.
func (s *Store) LinkRepository(ctx context.Context, actor Actor, in RepositoryInput) (RepositoryBinding, error) {
	if err := ownerOnly(actor); err != nil {
		return RepositoryBinding{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return RepositoryBinding{}, err
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return RepositoryBinding{}, err
	}
	result, err := canonicalRepositoryBinding(in)
	if err != nil {
		return RepositoryBinding{}, err
	}
	cmd := storage.RepositoryLinkCommand{Binding: storage.RuntimeRepository(result), RequestID: in.RequestID}
	linked, err := runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (storage.RuntimeRepository, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return storage.RuntimeRepository{}, err
		}
		return cmd.Record(ctx, receipts, func() (storage.RuntimeRepository, error) {
			binding, created, err := sqlite.LinkRepository(ctx, tx, cmd.Binding)
			if err == nil && created && in.RequestID != "" {
				err = event(ctx, tx, in.Project, "", actor.ID, "repository_linked", "", s.now().UnixMilli())
			}
			return binding, err
		})
	})
	return RepositoryBinding(linked), err
}

func canonicalRepositoryBinding(in RepositoryInput) (RepositoryBinding, error) {
	remote, err := repoidentity.Remote(in.Remote)
	if err != nil {
		return RepositoryBinding{}, fault("VALIDATION", err.Error())
	}
	if in.OpenSpecRoot == "" {
		in.OpenSpecRoot = "openspec"
	}
	if !repoidentity.OpenSpecRoot(in.OpenSpecRoot) {
		return RepositoryBinding{}, fault("VALIDATION", "OpenSpec root must be a safe repository-relative directory.")
	}
	return RepositoryBinding{
		ID:      "repo_" + hash(in.Project+"\x00"+remote+"\x00"+in.OpenSpecRoot),
		Project: in.Project, Remote: remote, OpenSpecRoot: in.OpenSpecRoot,
	}, nil
}

// GetRepository returns the expected checkout coordinates for a known binding.
func (s *Store) GetRepository(ctx context.Context, actor Actor, project, id string) (RepositoryBinding, error) {
	if err := projectAccess(actor, project); err != nil {
		return RepositoryBinding{}, err
	}
	if !validID(id) {
		return RepositoryBinding{}, fault("VALIDATION", "A repository binding ID is required.")
	}
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) (RepositoryBinding, error) {
		selected, err := sqlite.ReadRepository(ctx, tx, project, id)
		if errors.Is(err, sql.ErrNoRows) {
			return RepositoryBinding{}, fault("NOT_FOUND", "Repository binding not found in the project.")
		}
		return RepositoryBinding(selected), err
	})
}

// ListRepositories returns source identities for a project. Ref data uses the
// separately authorized branch inventory.
func (s *Store) ListRepositories(ctx context.Context, actor Actor, project string) ([]RepositoryBinding, error) {
	if err := projectAccess(actor, project); err != nil {
		return nil, err
	}
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) ([]RepositoryBinding, error) {
		rows, err := sqlite.ListRepositories(ctx, tx, project)
		if err != nil {
			return nil, err
		}
		out := make([]RepositoryBinding, 0, len(rows))
		for _, binding := range rows {
			out = append(out, RepositoryBinding(binding))
		}
		return out, nil
	})
}

// bindPlanSource keeps an imported change tied to its original repository.
func bindPlanSource(ctx context.Context, tx *sql.Tx, in ImportInput) error {
	current, err := sqlite.ReadPlanSource(ctx, tx, in.Project, in.Change)
	if err != nil {
		return err
	}
	if current != nil && in.RepositoryID != current.RepositoryID {
		return fault("CONFLICT", "An existing plan must use its original repository binding.")
	}
	if in.RepositoryID == "" {
		return nil
	}
	updated, err := sqlite.UpdatePlanSource(ctx, tx, in.Project, in.Change, in.RepositoryID, in.SourceSHA256)
	if err != nil {
		return err
	}
	if !updated {
		return fault("NOT_FOUND", "Repository binding not found in the project.")
	}
	// Every previously imported outline item must be present before moving
	// the source digest forward or adopting a binding for legacy records.
	imported, err := sqlite.CountImportedChecklistTasks(ctx, tx, in.Project, in.Change)
	if err != nil {
		return err
	}
	if imported != len(in.Entries) {
		return fault("CONFLICT", "The bound checklist omitted existing tasks.")
	}
	return nil
}

// requireWritebackSource prevents an unbound or differently located report
// from consuming approved work imported through a repository binding.
func requireWritebackSource(ctx context.Context, tx *sql.Tx, in SyncInput) error {
	origin, err := sqlite.ReadPlanSource(ctx, tx, in.Project, in.Change)
	if err != nil {
		return err
	}
	if origin == nil {
		if in.RepositoryID != "" || in.SourcePath != "" {
			return fault("CONFLICT", "This change does not have the reported repository binding.")
		}
		return nil
	}
	if in.RepositoryID != origin.RepositoryID || in.SourcePath != origin.Path || in.ConfirmationID == "" {
		return fault("CONFLICT", "The writeback report must match the change's repository and checklist path.")
	}
	for _, item := range in.Tasks {
		if item.Source == nil || *item.Source != *origin {
			return fault("CONFLICT", "The reported checklist source changed after the pending tasks were read.")
		}
	}
	return nil
}
