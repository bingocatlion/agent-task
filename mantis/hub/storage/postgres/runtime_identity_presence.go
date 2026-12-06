// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) ReportRuntimeIdentityPresence(ctx context.Context, project storage.ProjectKey, credential string,
	in storage.IdentityPresenceCommand,
) (storage.IdentityPresenceReceipt, error) {
	return s.reportRuntimeIdentityPresenceOn(ctx, s.pool, project, credential, in)
}

func (s *Schema) reportRuntimeIdentityPresenceOn(ctx context.Context, writer transactionStarter, project storage.ProjectKey, credential string,
	in storage.IdentityPresenceCommand,
) (storage.IdentityPresenceReceipt, error) {
	if err := in.Validate(); err != nil {
		return storage.IdentityPresenceReceipt{}, err
	}
	record := func(tx pgx.Tx, update func(string) error) (storage.IdentityPresenceReceipt, error) {
		actor, expires, err := lookupRuntimeActor(ctx, tx, project.Tenant, credential)
		if err != nil {
			return storage.IdentityPresenceReceipt{}, err
		}
		if actor.Owner || actor.Project != project.Project || actor.CredentialPolicy != "" {
			return storage.IdentityPresenceReceipt{}, claimFault("FORBIDDEN", "Updating presence requires a project-wide Agent credential.")
		}
		_, now, err := lockTaskProject(ctx, tx, project)
		if err != nil {
			return storage.IdentityPresenceReceipt{}, err
		}
		if !expires.After(now) {
			return storage.IdentityPresenceReceipt{}, claimFault("UNAUTHORIZED", "An active Agent credential is required.")
		}
		receipt := in.Key(actor.Project, actor.ID)
		return in.Record(ctx, receipt, commandReceipts{tx, project.Tenant}, now, func() error { return update(actor.ID) })
	}
	var out storage.IdentityPresenceReceipt
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		var err error
		out, err = record(tx, func(agent string) error {
			return setRuntimePresenceMetadata(ctx, tx, project.Tenant, agent, in.RuntimePresence)
		})
		return err
	})
	if err != nil {
		out = storage.IdentityPresenceReceipt{}
	}
	return recoverTaskCommandReceipt(ctx, s.pool, in.RequestID, out, err, func(tx pgx.Tx) (storage.IdentityPresenceReceipt, error) {
		return record(tx, func(string) error { return errUnknownTaskCommit })
	})
}
