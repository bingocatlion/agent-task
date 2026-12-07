// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeRegistrations = (*Schema)(nil)

const (
	registrationPending  = "pending"
	registrationApproved = "approved"
	registrationRejected = "rejected"
	registrationExpired  = "expired"
	registrationClaimed  = "claimed"
)

// CreateRuntimeEnrollment issues a project-scoped direct or approval invitation.
func (s *Schema) CreateRuntimeEnrollment(ctx context.Context, in storage.RuntimeEnrollmentDraft) (time.Time, error) {
	issued, err := s.CreateRuntimeEnrollmentWithReceipt(ctx, storage.RuntimeEnrollmentIssuance{RuntimeEnrollmentDraft: in})
	return issued.Expires, err
}

func (s *Schema) CreateRuntimeEnrollmentWithReceipt(ctx context.Context, in storage.RuntimeEnrollmentIssuance) (storage.RuntimeIssuedEnrollment, error) {
	return s.createRuntimeEnrollmentWithReceiptOn(ctx, s.pool, in)
}

func (s *Schema) createRuntimeEnrollmentWithReceiptOn(ctx context.Context, writer transactionStarter, in storage.RuntimeEnrollmentIssuance) (storage.RuntimeIssuedEnrollment, error) {
	return runKeyedReceiptCommand(ctx, s, writer, in.Tenant, in.RequestID, func(tx pgx.Tx, receipts storage.ReceiptWriter) (storage.RuntimeIssuedEnrollment, error) {
		owner, err := requireRuntimeOwner(ctx, tx, in.Tenant, in.OwnerCredential)
		if err != nil {
			return storage.RuntimeIssuedEnrollment{}, err
		}
		_, now, err := lockTaskProject(ctx, tx, in.ProjectKey)
		if err != nil {
			return storage.RuntimeIssuedEnrollment{}, err
		}
		return in.Record(ctx, receipts, storage.CredentialRotationKey(in.OwnerCredential),
			func(prior storage.RuntimeIssuedEnrollment) (bool, error) {
				var active bool
				err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.agent_enrollments
					WHERE tenant_id=$1 AND project_id=$2 AND code_hash=$3 AND scope=$4 AND approval_required=$5 AND used_at IS NULL AND expires_at>$6)`,
					in.Tenant, in.Project, credentialDigest(prior.Code), in.Scope, in.Approval, now).Scan(&active)
				return active, err
			}, func() (storage.RuntimeIssuedEnrollment, error) {
				issued := storage.RuntimeIssuedEnrollment{Code: in.Code, Expires: now.Add(storage.EnrollmentLifetime)}
				_, err := tx.Exec(ctx, `INSERT INTO mantis.agent_enrollments
					(tenant_id,project_id,code_hash,scope,approval_required,expires_at) VALUES($1,$2,$3,$4,$5,$6)`,
					in.Tenant, in.Project, credentialDigest(in.Code), in.Scope, in.Approval, issued.Expires)
				if err == nil && in.RequestID != "" {
					_, err = appendTaskEvent(ctx, tx, in.ProjectKey, "", owner.ID, "enrollment_issued", "active", now)
				}
				return issued, err
			})
	})
}

// EnrollRuntimeAgent consumes a direct invitation and activates its identity.
func (s *Schema) EnrollRuntimeAgent(ctx context.Context, in storage.RuntimeEnrollmentUse) (storage.RuntimeActor, time.Time, error) {
	var actor storage.RuntimeActor
	var expires time.Time
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		draft, _, err := consumeRuntimeEnrollment(ctx, tx, in, false)
		if err != nil {
			return err
		}
		actor, expires, err = insertRuntimeAgent(ctx, tx, draft)
		return err
	})
	return actor, expires, err
}

func (s *Schema) EnrollRuntimeAgentWithReceipt(ctx context.Context, in storage.RuntimeDirectEnrollment) (storage.RuntimeRegistrationCredential, error) {
	return s.enrollRuntimeAgentWithReceiptOn(ctx, s.pool, in)
}

func (s *Schema) enrollRuntimeAgentWithReceiptOn(ctx context.Context, writer transactionStarter, in storage.RuntimeDirectEnrollment) (storage.RuntimeRegistrationCredential, error) {
	var zero storage.RuntimeRegistrationCredential
	if !identifier.MatchString(in.RequestID) || !storage.ValidSHA256(in.Proof) {
		return zero, claimFault("VALIDATION", "Supply a valid enrollment request ID and proof.")
	}
	return runKeyedReceiptCommand(ctx, s, writer, in.Tenant, in.RequestID, func(tx pgx.Tx, receipts storage.ReceiptWriter) (storage.RuntimeRegistrationCredential, error) {
		digest := credentialDigest(in.Code)
		draft, now, err := lockRuntimeEnrollment(ctx, tx, in.RuntimeEnrollmentUse, digest, false, true)
		if err != nil {
			return zero, err
		}
		var used bool
		err = tx.QueryRow(ctx, `SELECT scope,used_at IS NOT NULL FROM mantis.agent_enrollments
			WHERE tenant_id=$1 AND code_hash=$2 AND project_id=$3 AND NOT approval_required AND expires_at>$4`,
			draft.Tenant, digest, draft.Project, now).Scan(&draft.Scope, &used)
		if errors.Is(err, pgx.ErrNoRows) {
			return zero, storage.DirectEnrollmentUnavailable()
		}
		if err != nil {
			return zero, err
		}
		return in.Record(ctx, draft.Project, draft.Scope, receipts, func(issued storage.RuntimeRegistrationCredential, tokenDigest string) (bool, error) {
			if !used {
				return false, nil
			}
			return runtimeRegistrationPrimaryActive(ctx, tx, draft.ProjectKey, issued.Actor.ID, draft.Scope, tokenDigest, now)
		}, func() (storage.RuntimeRegistrationCredential, error) {
			if err := useRuntimeEnrollment(ctx, tx, &draft, digest, false, now); err != nil {
				return zero, err
			}
			actor, expiry, err := insertRuntimeAgent(ctx, tx, draft)
			if err != nil {
				return zero, err
			}
			if _, err := appendTaskEvent(ctx, tx, draft.ProjectKey, "", actor.ID, "agent_enrolled", "active", now); err != nil {
				return zero, err
			}
			return storage.RuntimeRegistrationCredential{Actor: actor, Token: in.Credential, Expires: expiry}, nil
		})
	})
}

// BeginRuntimeRegistration consumes an approval invitation and reserves an Agent ID.
func (s *Schema) BeginRuntimeRegistration(ctx context.Context, in storage.RuntimeRegistrationSubmission) (storage.RegistrationReference, error) {
	return s.beginRuntimeRegistrationOn(ctx, s.pool, in)
}

func (s *Schema) beginRuntimeRegistrationOn(ctx context.Context, writer transactionStarter, in storage.RuntimeRegistrationSubmission) (storage.RegistrationReference, error) {
	if in.RequestID != "" && !identifier.MatchString(in.RequestID) {
		return storage.RegistrationReference{}, claimFault("VALIDATION", "Supply a valid request ID.")
	}
	return runKeyedReceiptCommand(ctx, s, writer, in.Tenant, in.RequestID, func(tx pgx.Tx, receipts storage.ReceiptWriter) (storage.RegistrationReference, error) {
		var ref storage.RegistrationReference
		digest := credentialDigest(in.Code)
		draft, now, err := lockRuntimeEnrollment(ctx, tx, in.RuntimeEnrollmentUse, digest, true, in.RequestID != "")
		if err != nil {
			return ref, err
		}
		proofDigest := credentialDigest(in.Proof)
		key := storage.RegistrationSubmissionKey(draft.Project, digest, in.RequestID)
		if in.RequestID != "" {
			prior, found, err := receipts.Find(ctx, key)
			if err != nil {
				return ref, err
			}
			if found {
				return storage.RecoverRegistrationSubmission(prior, proofDigest, credentialDigest(in.Name))
			}
		}
		if err := useRuntimeEnrollment(ctx, tx, &draft, digest, true, now); err != nil {
			return ref, err
		}
		_, err = tx.Exec(ctx, `INSERT INTO mantis.agent_registrations
			(tenant_id,project_id,registration_id,name,scope,proof_hash,state,created_at,expires_at,updated_at)
			VALUES($1,$2,$3,$4,$5,$6,'pending',$7,$8,$7)`, draft.Tenant, draft.Project, draft.ID, draft.Name,
			draft.Scope, proofDigest, now, now.Add(storage.EnrollmentLifetime))
		if err != nil {
			return ref, err
		}
		ref = storage.RegistrationReference{ID: draft.ID}
		if err := appendRegistrationEvent(ctx, tx, draft.ProjectKey, draft.ID, registrationPending, now); err != nil || in.RequestID == "" {
			return ref, err
		}
		body, err := json.Marshal(ref)
		if err != nil {
			return ref, err
		}
		return ref, receipts.Save(ctx, key, storage.Receipt{
			Fingerprint: credentialDigest(in.Name), CredentialFingerprint: proofDigest, Body: body,
		})
	})
}

// consumeRuntimeEnrollment checks expiry after acquiring the project's commit lock.
func consumeRuntimeEnrollment(ctx context.Context, tx pgx.Tx, in storage.RuntimeEnrollmentUse, approval bool) (storage.RuntimeAgentDraft, time.Time, error) {
	digest := credentialDigest(in.Code)
	draft, now, err := lockRuntimeEnrollment(ctx, tx, in, digest, approval, false)
	if err != nil {
		return draft, now, err
	}
	err = useRuntimeEnrollment(ctx, tx, &draft, digest, approval, now)
	return draft, now, err
}

func lockRuntimeEnrollment(ctx context.Context, tx pgx.Tx, in storage.RuntimeEnrollmentUse, digest string, approval, replay bool) (storage.RuntimeAgentDraft, time.Time, error) {
	draft := storage.RuntimeAgentDraft{ProjectKey: storage.ProjectKey{Tenant: in.Tenant}, ID: in.ID, Name: in.Name, Credential: in.Credential}
	err := tx.QueryRow(ctx, `SELECT project_id FROM mantis.agent_enrollments
		WHERE tenant_id=$1 AND code_hash=$2 AND approval_required=$3
			AND ($4 OR (used_at IS NULL AND expires_at>clock_timestamp()))`,
		in.Tenant, digest, approval, replay).Scan(&draft.Project)
	if err != nil {
		return draft, time.Time{}, runtimeEnrollmentError(err)
	}
	_, now, err := lockTaskProject(ctx, tx, draft.ProjectKey)
	return draft, now, err
}

func useRuntimeEnrollment(ctx context.Context, tx pgx.Tx, draft *storage.RuntimeAgentDraft, digest string, approval bool, now time.Time) error {
	err := tx.QueryRow(ctx, `UPDATE mantis.agent_enrollments SET used_at=$4
		WHERE tenant_id=$1 AND code_hash=$2 AND project_id=$3 AND used_at IS NULL AND expires_at>$4 AND approval_required=$5
		RETURNING scope`, draft.Tenant, digest, draft.Project, now, approval).Scan(&draft.Scope)
	return runtimeEnrollmentError(err)
}

// runtimeEnrollmentError uses one public fault for invalid, wrong-flow and consumed codes.
func runtimeEnrollmentError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return claimFault("UNAUTHORIZED", "Enrollment code is invalid or already used.")
	}
	return err
}

// runtimeRegistrationColumns omits the proof hash from the inbox and audit response.
const runtimeRegistrationColumns = `registration_id,project_id,name,scope,state,created_at,expires_at,updated_at`

// ListRuntimeRegistrations reads one project's inbox under the Owner credential fence.
func (s *Schema) ListRuntimeRegistrations(ctx context.Context, key storage.ProjectKey, token string) ([]storage.RuntimeRegistration, error) {
	var result []storage.RuntimeRegistration
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := requireRuntimeOwner(ctx, tx, key.Tenant, token); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT `+runtimeRegistrationColumns+` FROM mantis.agent_registrations
			WHERE tenant_id=$1 AND project_id=$2 ORDER BY state<>'pending',created_at DESC,registration_id LIMIT $3`,
			key.Tenant, key.Project, storage.RegistrationPageSize)
		if err != nil {
			return err
		}
		result, err = pgx.CollectRows(rows, pgx.RowToStructByPos[storage.RuntimeRegistration])
		return err
	})
	return result, err
}

// DecideRuntimeRegistration records one unexpired decision by the tenant Owner.
func (s *Schema) DecideRuntimeRegistration(ctx context.Context, key storage.ProjectKey, token string, in storage.RegistrationDecisionCommand) (storage.RuntimeRegistration, error) {
	return s.decideRuntimeRegistrationOn(ctx, s.pool, key, token, in)
}

func (s *Schema) decideRuntimeRegistrationOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, token string, in storage.RegistrationDecisionCommand) (storage.RuntimeRegistration, error) {
	if !identifier.MatchString(in.ID) || (in.RequestID != "" && !identifier.MatchString(in.RequestID)) {
		return storage.RuntimeRegistration{}, claimFault("VALIDATION", "Supply a valid registration and request ID.")
	}
	if in.State != registrationApproved && in.State != registrationRejected {
		return storage.RuntimeRegistration{}, claimFault("VALIDATION", "Choose approve or reject.")
	}
	result, err := runKeyedReceiptCommand(ctx, s, writer, key.Tenant, in.RequestID, func(tx pgx.Tx, receipts storage.ReceiptWriter) (storage.RuntimeRegistration, error) {
		if _, err := requireRuntimeOwner(ctx, tx, key.Tenant, token); err != nil {
			return storage.RuntimeRegistration{}, err
		}
		_, now, err := lockTaskProject(ctx, tx, key)
		if err != nil {
			return storage.RuntimeRegistration{}, err
		}
		if in.RequestID == "" {
			return decideRuntimeRegistration(ctx, tx, key, in, now)
		}

		receiptKey := in.ReceiptKey(key.Project)
		fingerprint := credentialDigest(string(in.ReceiptPayload()))
		result, found, err := findJSONCommandReceipt[storage.RuntimeRegistration](ctx, receipts, receiptKey, fingerprint)
		if err != nil {
			return result, err
		}
		if found {
			if result.ID != in.ID || result.Project != key.Project {
				return result, errors.New("registration decision receipt has different coordinates")
			}
			return result, nil
		}
		result, err = decideRuntimeRegistration(ctx, tx, key, in, now)
		if err != nil {
			return result, err
		}
		body, err := json.Marshal(result)
		if err != nil {
			return result, err
		}
		return result, receipts.Save(ctx, receiptKey, storage.Receipt{Fingerprint: fingerprint, Body: body})
	})
	if err == nil && result.State == registrationExpired {
		err = registrationNotAvailable()
	}
	return result, err
}

func decideRuntimeRegistration(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, in storage.RegistrationDecisionCommand, now time.Time) (storage.RuntimeRegistration, error) {
	result, err := readRuntimeRegistration(ctx, tx, key, in.ID)
	if errors.Is(err, pgx.ErrNoRows) {
		return result, claimFault("NOT_FOUND", "Registration not found.")
	}
	if err != nil {
		return result, err
	}
	if registrationHasExpired(result, now) {
		err := updateRuntimeRegistration(ctx, tx, key, &result, registrationExpired, now)
		return result, err
	}
	if result.State != registrationPending {
		return result, registrationNotAvailable()
	}
	err = updateRuntimeRegistration(ctx, tx, key, &result, in.State, now)
	return result, err
}

// ClaimRuntimeRegistration commits the approved identity, token and event as one write.
func (s *Schema) ClaimRuntimeRegistration(ctx context.Context, in storage.RuntimeRegistrationClaim) (storage.RuntimeRegistrationCredential, error) {
	return s.claimRuntimeRegistrationOn(ctx, s.pool, in)
}

func (s *Schema) claimRuntimeRegistrationOn(ctx context.Context, writer transactionStarter, in storage.RuntimeRegistrationClaim) (storage.RuntimeRegistrationCredential, error) {
	if in.RequestID != "" && !identifier.MatchString(in.RequestID) {
		return storage.RuntimeRegistrationCredential{}, claimFault("VALIDATION", "Supply a valid request ID.")
	}
	var result storage.RuntimeRegistrationCredential
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		key, item, now, err := lockRuntimeRegistrationClaim(ctx, tx, in)
		if err != nil {
			return err
		}
		receipts := commandReceipts{tx, key.Tenant}
		if item.State == registrationClaimed && in.RequestID != "" && item.Expires.After(now) {
			result, err = replayRuntimeRegistrationClaim(ctx, tx, key, item, in, now, receipts)
			return err
		}
		if registrationHasExpired(item, now) {
			return updateRuntimeRegistration(ctx, tx, key, &item, registrationExpired, now)
		}
		if item.State != registrationApproved {
			return registrationNotAvailable()
		}
		draft := storage.RuntimeAgentDraft{ProjectKey: key, ID: item.ID, Name: item.Name, Scope: item.Scope, Credential: in.Credential}
		result.Actor, result.Expires, err = insertRuntimeAgent(ctx, tx, draft)
		if err != nil {
			return err
		}
		result.Token = in.Credential
		if err := updateRuntimeRegistration(ctx, tx, key, &item, registrationClaimed, now); err != nil || in.RequestID == "" {
			return err
		}
		receiptKey := storage.RegistrationClaimReceiptKey(key.Project, item.ID, in.RequestID)
		receipt, err := storage.SealRegistrationClaim(in.Proof, receiptKey, result)
		if err != nil {
			return err
		}
		return receipts.Save(ctx, receiptKey, receipt)
	})
	result, err = recoverTaskCommandReceipt(ctx, s.pool, in.RequestID, result, err, func(tx pgx.Tx) (storage.RuntimeRegistrationCredential, error) {
		key, item, now, err := lockRuntimeRegistrationClaim(ctx, tx, in)
		if err != nil {
			return storage.RuntimeRegistrationCredential{}, err
		}
		if item.State != registrationClaimed {
			return storage.RuntimeRegistrationCredential{}, errUnknownTaskCommit
		}
		return replayRuntimeRegistrationClaim(ctx, tx, key, item, in, now, requiredCommandReceipt{commandReceipts{tx, key.Tenant}})
	})
	if err != nil {
		return storage.RuntimeRegistrationCredential{}, err
	}
	if result.Token == "" {
		return storage.RuntimeRegistrationCredential{}, registrationNotAvailable()
	}
	return result, nil
}

func lockRuntimeRegistrationClaim(ctx context.Context, tx pgx.Tx, in storage.RuntimeRegistrationClaim) (storage.ProjectKey, storage.RuntimeRegistration, time.Time, error) {
	key := storage.ProjectKey{Tenant: in.Tenant}
	err := tx.QueryRow(ctx, `SELECT project_id FROM mantis.agent_registrations
		WHERE tenant_id=$1 AND registration_id=$2 AND proof_hash=$3`, in.Tenant, in.ID, credentialDigest(in.Proof)).Scan(&key.Project)
	if errors.Is(err, pgx.ErrNoRows) {
		return key, storage.RuntimeRegistration{}, time.Time{}, claimFault("UNAUTHORIZED", "Registration proof is invalid.")
	}
	if err != nil {
		return key, storage.RuntimeRegistration{}, time.Time{}, err
	}
	_, now, err := lockTaskProject(ctx, tx, key)
	if err != nil {
		return key, storage.RuntimeRegistration{}, time.Time{}, err
	}
	item, err := readRuntimeRegistration(ctx, tx, key, in.ID)
	return key, item, now, err
}

func replayRuntimeRegistrationClaim(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, item storage.RuntimeRegistration,
	in storage.RuntimeRegistrationClaim, now time.Time, receipts storage.ReceiptWriter) (storage.RuntimeRegistrationCredential, error) {
	var zero storage.RuntimeRegistrationCredential
	receiptKey := storage.RegistrationClaimReceiptKey(key.Project, item.ID, in.RequestID)
	receipt, found, err := receipts.Find(ctx, receiptKey)
	if err != nil {
		return zero, err
	}
	if !found || !item.Expires.After(now) {
		return zero, registrationNotAvailable()
	}
	active, err := runtimeRegistrationPrimaryActive(ctx, tx, key, item.ID, item.Scope, receipt.CredentialFingerprint, now)
	if err != nil {
		return zero, err
	}
	if !active {
		return zero, registrationNotAvailable()
	}
	return storage.OpenRegistrationClaim(in.Proof, receiptKey, receipt)
}

func runtimeRegistrationPrimaryActive(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, agent, scope, digest string, now time.Time) (bool, error) {
	// Read the newest primary even if a predecessor can still authenticate during grace.
	var active bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(
		SELECT 1 FROM mantis.agents a
		JOIN mantis.project_grants g ON (g.tenant_id,g.agent_id)=(a.tenant_id,a.id)
		CROSS JOIN LATERAL (
			SELECT token_hash,project_id,expires_at,revoked_at,channel FROM mantis.agent_tokens t
			WHERE (t.tenant_id,t.agent_id)=(a.tenant_id,a.id) AND NOT independent
			ORDER BY generation DESC LIMIT 1
		) latest
		WHERE a.tenant_id=$1 AND a.id=$2 AND a.disabled_at IS NULL
			AND g.project_id=$3 AND g.scope=$4 AND g.enabled AND NOT g.reviewer AND NOT g.is_owner
			AND COALESCE(latest.project_id,a.home_project)=$3 AND latest.token_hash=$5
			AND latest.revoked_at IS NULL AND latest.expires_at>$6 AND latest.channel='both'
	)`, key.Tenant, agent, key.Project, scope, digest, now).Scan(&active)
	return active, err
}

// readRuntimeRegistration is called after locking the project that owns the record.
func readRuntimeRegistration(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, id string) (storage.RuntimeRegistration, error) {
	var item storage.RuntimeRegistration
	err := tx.QueryRow(ctx, `SELECT `+runtimeRegistrationColumns+` FROM mantis.agent_registrations
		WHERE tenant_id=$1 AND project_id=$2 AND registration_id=$3`, key.Tenant, key.Project, id).
		Scan(&item.ID, &item.Project, &item.Name, &item.Scope, &item.State, &item.Created, &item.Expires, &item.Updated)
	return item, err
}

// registrationHasExpired ignores states that are already terminal.
func registrationHasExpired(item storage.RuntimeRegistration, at time.Time) bool {
	return (item.State == registrationPending || item.State == registrationApproved) && !item.Expires.After(at)
}

// registrationNotAvailable describes a stale action without exposing credentials.
func registrationNotAvailable() error {
	return claimFault("CONFLICT", "Registration is pending, decided, expired, or already claimed.")
}

// updateRuntimeRegistration publishes the change under the same project commit lock.
func updateRuntimeRegistration(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, item *storage.RuntimeRegistration, state string, at time.Time) error {
	_, err := tx.Exec(ctx, `UPDATE mantis.agent_registrations SET state=$4,updated_at=$5
		WHERE tenant_id=$1 AND project_id=$2 AND registration_id=$3`, key.Tenant, key.Project, item.ID, state, at)
	if err != nil {
		return err
	}
	item.State, item.Updated = state, at
	return appendRegistrationEvent(ctx, tx, key, item.ID, state, at)
}

// appendRegistrationEvent records only opaque attribution and a status transition.
func appendRegistrationEvent(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, id, state string, at time.Time) error {
	_, err := appendTaskEvent(ctx, tx, key, "", id, "registration_"+state, state, at)
	return err
}

// ExpireRuntimeRegistrations closes one bounded batch for the oldest pending project.
func (s *Schema) ExpireRuntimeRegistrations(ctx context.Context, tenant string) (int64, error) {
	return s.expireRuntimeRegistrationsOn(ctx, s.pool, tenant)
}

func (s *Schema) expireRuntimeRegistrationsOn(ctx context.Context, writer transactionStarter, tenant string) (int64, error) {
	key := storage.ProjectKey{Tenant: tenant}
	err := s.pool.QueryRow(ctx, `SELECT project_id FROM mantis.agent_registrations
		WHERE tenant_id=$1 AND state IN ('pending','approved') AND expires_at<=clock_timestamp()
		ORDER BY expires_at,registration_id LIMIT 1`, tenant).Scan(&key.Project)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return runExpiryBatch(ctx, s.pool, writer, key, func(tx pgx.Tx, batch string) (int64, error) {
		_, now, err := lockTaskProject(ctx, tx, key)
		if err != nil {
			return 0, err
		}
		rows, err := tx.Query(ctx, `UPDATE mantis.agent_registrations SET state='expired',updated_at=$3
			WHERE tenant_id=$1 AND project_id=$2 AND registration_id IN (
				SELECT registration_id FROM mantis.agent_registrations WHERE tenant_id=$1 AND project_id=$2
				AND state IN ('pending','approved') AND expires_at<=$3 ORDER BY expires_at,registration_id LIMIT $4
			) RETURNING registration_id`, key.Tenant, key.Project, now, storage.RegistrationPageSize)
		if err != nil {
			return 0, err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return 0, err
		}
		for _, id := range ids {
			if _, err := appendExpiryEvent(ctx, tx, key, "", id, "registration_"+registrationExpired, registrationExpired, now, batch); err != nil {
				return 0, err
			}
			batch = "" // One event proves the entire committed batch.
		}
		return int64(len(ids)), nil
	})
}
