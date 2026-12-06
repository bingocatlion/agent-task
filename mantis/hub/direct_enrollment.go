// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

func validateDirectEnrollmentRecovery(in EnrollInput) error {
	if !validID(in.RequestID) || !registrationProof.MatchString(in.Proof) || !validRegistrationName(in.Name) {
		return fault("VALIDATION", "Supply an Agent name, request ID and a 32-byte lowercase hexadecimal enrollment proof.")
	}
	return nil
}

func (s *Store) enrollWithReceipt(ctx context.Context, in EnrollInput) (IssuedAgent, error) {
	if err := validateDirectEnrollmentRecovery(in); err != nil {
		return IssuedAgent{}, err
	}
	command := storage.RuntimeDirectEnrollment{RuntimeEnrollmentUse: storage.RuntimeEnrollmentUse{
		Name: in.Name, Code: in.Code, Proof: in.Proof,
	}, RequestID: in.RequestID}
	record := func(tx *sql.Tx, receipts storage.ReceiptWriter) (storage.RuntimeRegistrationCredential, error) {
		now := s.now().UnixMilli()
		project, scope, used, err := sqlite.ReadDirectEnrollment(ctx, tx, hash(in.Code), now)
		if errors.Is(err, sql.ErrNoRows) {
			return storage.RuntimeRegistrationCredential{}, storage.DirectEnrollmentUnavailable()
		}
		if err != nil {
			return storage.RuntimeRegistrationCredential{}, err
		}
		return command.Record(ctx, project, scope, receipts, func(issued storage.RuntimeRegistrationCredential, digest string) (bool, error) {
			if !used {
				return false, nil
			}
			return sqlite.RegistrationPrimaryCredentialActive(ctx, tx, project, issued.Actor.ID, scope, digest, now)
		}, func() (storage.RuntimeRegistrationCredential, error) {
			draft, err := consumeEnrollment(ctx, tx, in, false, now)
			if err != nil {
				return storage.RuntimeRegistrationCredential{}, err
			}
			agent, err := s.issueInTx(ctx, tx, draft, false)
			if err != nil {
				return storage.RuntimeRegistrationCredential{}, err
			}
			if err := event(ctx, tx, project, "", agent.ID, "agent_enrolled", "active", now); err != nil {
				return storage.RuntimeRegistrationCredential{}, err
			}
			return storage.RuntimeRegistrationCredential{
				Actor: storage.RuntimeActor{ID: agent.ID, Project: project, Name: agent.Name, Scope: scope},
				Token: agent.Token, Expires: agent.Expires,
			}, nil
		})
	}
	out, err := runSQLiteReceiptCommand(ctx, s.db, in.RequestID, record, record)
	if err != nil {
		return IssuedAgent{}, err
	}
	actor := runtimeActor(out.Actor, "")
	actor.credentialHash, actor.claimReceiptKey = hash(out.Token), claimReceiptKey(out.Token)
	return IssuedAgent{Actor: actor, Token: out.Token, Expires: out.Expires}, nil
}
