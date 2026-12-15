package hub

import (
	"context"
	"database/sql"
	"strings"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type DispatchBinding = storage.DispatchBinding

const ProjectAutoRunnerTarget = storage.ProjectAutoRunnerTarget

// PutDispatchBinding grants or disables dispatch to an exact platform target.
func (s *Store) PutDispatchBinding(ctx context.Context, actor Actor, in DispatchBinding) (DispatchBinding, error) {
	if err := ownerOnly(actor); err != nil {
		return DispatchBinding{}, err
	}
	var err error
	in, err = normalizeDispatchBinding(in)
	if err != nil {
		return DispatchBinding{}, err
	}
	return runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (DispatchBinding, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return DispatchBinding{}, err
		}
		return in.Record(ctx, receipts, func(in DispatchBinding) (DispatchBinding, error) {
			saved, err := sqlite.PutRunnerBinding(ctx, tx, randomID("b_"), in)
			if err != nil {
				return DispatchBinding{}, err
			}
			err = event(ctx, tx, in.Project, "", actor.ID, "dispatch_binding_updated", "", s.now().UnixMilli())
			return saved, err
		})
	})
}

func normalizeDispatchBinding(in DispatchBinding) (DispatchBinding, error) {
	in.BaseURL = strings.TrimRight(in.BaseURL, "/")
	if in.ID != "" || in.Version != 0 || !validID(in.Project) || !dispatchEndpoint(in.BaseURL) ||
		!validID(in.PlatformProject) || !validID(in.WorkflowID) || !validID(in.RunnerID) {
		return DispatchBinding{}, fault("VALIDATION", "Use valid project, platform URL, workflow and Runner identifiers.")
	}
	return in, validateOptionalCommandRequestID(in.RequestID)
}

// findDispatchBinding resolves the enabled binding under the reservation transaction.
func findDispatchBinding(ctx context.Context, tx *sql.Tx, in DispatchInput) (*DispatchBinding, error) {
	return sqlite.ReadEnabledRunnerBinding(ctx, tx, DispatchBinding{Project: in.Project, BaseURL: strings.TrimRight(in.BaseURL, "/"),
		PlatformProject: in.PlatformProject, WorkflowID: in.WorkflowID})
}
