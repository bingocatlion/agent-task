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
	return runProjectReceiptCommand(ctx, s.pool, writer, in.RequestID, func(tx pgx.Tx, replayOnly bool) (storage.IdentityPresenceReceipt, error) {
		actor, expires, err := lookupRuntimeActor(ctx, tx, project.Tenant, credential)
		if err != nil {
			return storage.IdentityPresenceReceipt{}, err
		}
		if actor.Owner || actor.Project != project.Project || actor.CredentialPolicy != "" {
			return storage.IdentityPresenceReceipt{}, claimFault("FORBIDDEN", "Updating presence requires a project-wide Agent credential.")
		}
		now, err := projectReceiptCommandClock(ctx, tx, project, expires, replayOnly)
		if err != nil {
			return storage.IdentityPresenceReceipt{}, err
		}
		receipt := in.Key(actor.Project, actor.ID)
		return in.Record(ctx, receipt, commandReceipts{tx, project.Tenant}, now, func() error {
			if replayOnly {
				return errUnknownTaskCommit
			}
			return setRuntimePresenceMetadata(ctx, tx, project.Tenant, actor.ID, in.RuntimePresence)
		})
	})
}
