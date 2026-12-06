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
	if err := in.Validate(); err != nil {
		return storage.IdentityPresenceReceipt{}, err
	}
	var out storage.IdentityPresenceReceipt
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		actor, expires, err := lookupRuntimeActor(ctx, tx, project.Tenant, credential)
		if err != nil {
			return err
		}
		if actor.Owner || actor.Project != project.Project || actor.CredentialPolicy != "" {
			return claimFault("FORBIDDEN", "Updating presence requires a project-wide Agent credential.")
		}
		_, now, err := lockTaskProject(ctx, tx, project)
		if err != nil {
			return err
		}
		if !expires.After(now) {
			return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
		}
		receipt := in.Key(actor.Project, actor.ID)
		out, err = in.Record(ctx, receipt, commandReceipts{tx: tx, tenant: project.Tenant}, now, func() error {
			return setRuntimePresenceMetadata(ctx, tx, project.Tenant, actor.ID, in.RuntimePresence)
		})
		return err
	})
	if err != nil {
		return storage.IdentityPresenceReceipt{}, keyedCommandError(in.RequestID, err)
	}
	return out, nil
}
