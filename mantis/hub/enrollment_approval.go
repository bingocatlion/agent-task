// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

const (
	registrationPending  = "pending"
	registrationApproved = "approved"
	registrationRejected = "rejected"
	registrationExpired  = "expired"
	registrationClaimed  = "claimed"
)

// A requester generates 32 random bytes independently of the invitation.
var registrationProof = regexp.MustCompile(`^[a-f0-9]{64}$`)

type BeginRegistrationInput struct {
	EnrollInput
	Proof     string `json:"proof"`
	RequestID string `json:"request_id,omitempty"`
}

type RegistrationReference = storage.RegistrationReference

type ClaimRegistrationInput struct {
	RegistrationReference
	Proof     string `json:"proof"`
	RequestID string `json:"request_id,omitempty"`
}

type RegistrationDecision struct {
	Decision  string `json:"decision"`
	RequestID string `json:"request_id,omitempty"`
}

type AgentRegistration struct {
	RegistrationReference
	Project string    `json:"project"`
	Name    string    `json:"name"`
	Scope   string    `json:"scope"`
	State   string    `json:"state"`
	Created time.Time `json:"created_at"`
	Expires time.Time `json:"expires_at"`
	Updated time.Time `json:"updated_at"`
}

// BeginRegistration consumes the code without creating an active Agent or Token.
func (s *Store) BeginRegistration(ctx context.Context, in BeginRegistrationInput) (RegistrationReference, error) {
	if err := validateRegistrationInput(in); err != nil {
		return RegistrationReference{}, err
	}
	record := func(tx *sql.Tx, receipts storage.ReceiptWriter) (RegistrationReference, error) {
		now := s.now().UnixMilli()
		proofDigest := hash(in.Proof)
		var key storage.CommandKey
		if in.RequestID != "" {
			invitationDigest := hash(in.Code)
			project, err := sqlite.RegistrationInvitationProject(ctx, tx, invitationDigest)
			if errors.Is(err, sql.ErrNoRows) {
				return RegistrationReference{}, fault("UNAUTHORIZED", "Enrollment code is invalid or already used.")
			}
			if err != nil {
				return RegistrationReference{}, err
			}
			key = storage.RegistrationSubmissionKey(project, invitationDigest, in.RequestID)
			prior, found, err := receipts.Find(ctx, key)
			if err != nil {
				return RegistrationReference{}, err
			}
			if found {
				return storage.RecoverRegistrationSubmission(prior, proofDigest, hash(in.Name))
			}
		}

		agent, err := consumeEnrollment(ctx, tx, in.EnrollInput, true, now)
		if err != nil {
			return RegistrationReference{}, err
		}
		ref := RegistrationReference{ID: randomID("a_")}
		if err := sqlite.InsertPendingRegistration(ctx, tx, ref.ID, agent.Project, agent.Name, agent.Scope,
			proofDigest, now, now+enrollmentLifetime.Milliseconds()); err != nil {
			return RegistrationReference{}, err
		}
		if err := registrationEvent(ctx, tx, agent.Project, ref.ID, registrationPending, now); err != nil || in.RequestID == "" {
			return ref, err
		}
		body, err := json.Marshal(ref)
		if err != nil {
			return RegistrationReference{}, err
		}
		err = receipts.Save(ctx, key, storage.Receipt{Fingerprint: hash(in.Name), CredentialFingerprint: proofDigest, Body: body})
		return ref, err
	}
	return runSQLiteReceiptCommand(ctx, s.db, in.RequestID, record, record)
}

// validateRegistrationInput preserves identical validation across Hub backends.
func validateRegistrationInput(in BeginRegistrationInput) error {
	if !validOwnerKey(in.Code) {
		return fault("UNAUTHORIZED", "Enrollment code is invalid or already used.")
	}
	if !registrationProof.MatchString(in.Proof) || !validRegistrationName(in.Name) {
		return fault("VALIDATION", "Supply an Agent name and a 32-byte lowercase hexadecimal registration proof.")
	}
	return validateOptionalCommandRequestID(in.RequestID)
}

// validRegistrationName rejects names that cannot be persisted by a SQL backend.
func validRegistrationName(name string) bool {
	return strings.TrimSpace(name) != "" && len(name) <= 128 && utf8.ValidString(name) && !strings.ContainsRune(name, 0)
}

// ListRegistrations returns pending and recent decided requests in the selected project.
func (s *Store) ListRegistrations(ctx context.Context, actor Actor, project string) ([]AgentRegistration, error) {
	if err := registrationOwner(actor, project); err != nil {
		return nil, err
	}
	rows, err := sqlite.ListRegistrations(ctx, s.db, project)
	if err != nil {
		return nil, err
	}
	out := make([]AgentRegistration, 0, len(rows))
	for _, row := range rows {
		out = append(out, runtimeRegistration(row))
	}
	return out, nil
}

// registrationOwner limits the inbox and decisions to an Owner and a valid project.
func registrationOwner(actor Actor, project string) error {
	if err := ownerOnly(actor); err != nil {
		return err
	}
	return projectAccess(actor, project)
}

// DecideRegistration records exactly one Owner decision for an unexpired request.
func (s *Store) DecideRegistration(ctx context.Context, actor Actor, project, id string, in RegistrationDecision) (AgentRegistration, error) {
	if err := registrationOwner(actor, project); err != nil {
		return AgentRegistration{}, err
	}
	command, err := registrationDecisionCommand(id, in)
	if err != nil {
		return AgentRegistration{}, err
	}
	item, err := executeTaskCommand(ctx, s, actor, command.ReceiptKey(project), command.ReceiptPayload(), func(tx *sql.Tx, now int64) (AgentRegistration, error) {
		row, err := sqlite.ReadRegistration(ctx, tx, project, id)
		if errors.Is(err, sql.ErrNoRows) {
			return AgentRegistration{}, fault("NOT_FOUND", "Registration not found.")
		}
		if err != nil {
			return AgentRegistration{}, err
		}
		current := runtimeRegistration(row)
		if registrationIsExpired(current, now) {
			return setRegistrationState(ctx, tx, current, registrationExpired, now)
		}
		if current.State != registrationPending {
			return AgentRegistration{}, registrationUnavailable()
		}
		return setRegistrationState(ctx, tx, current, command.State, now)
	})
	if err == nil && item.State == registrationExpired {
		return AgentRegistration{}, registrationUnavailable()
	}
	return item, err
}

func registrationDecisionCommand(id string, in RegistrationDecision) (storage.RegistrationDecisionCommand, error) {
	out := storage.RegistrationDecisionCommand{ID: id, RequestID: in.RequestID}
	if !validID(id) {
		return out, fault("VALIDATION", "A valid registration identifier is required.")
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return out, err
	}
	switch in.Decision {
	case "approve":
		out.State = registrationApproved
	case "reject":
		out.State = registrationRejected
	default:
		return out, fault("VALIDATION", "Choose approve or reject.")
	}
	return out, nil
}

// ClaimRegistration issues a token only after approval and with the original proof.
func (s *Store) ClaimRegistration(ctx context.Context, in ClaimRegistrationInput) (IssuedAgent, error) {
	if err := validateRegistrationClaim(in); err != nil {
		return IssuedAgent{}, err
	}
	record := func(tx *sql.Tx, receipts storage.ReceiptWriter) (IssuedAgent, error) {
		item, err := readRegistrationClaim(ctx, tx, in)
		if err != nil {
			return IssuedAgent{}, err
		}
		now := s.now().UnixMilli()
		if item.State == registrationClaimed && in.RequestID != "" && now < item.Expires.UnixMilli() {
			return replayRegistrationClaim(ctx, tx, item, in, now, receipts)
		}
		if registrationIsExpired(item, now) {
			_, err = setRegistrationState(ctx, tx, item, registrationExpired, now)
			return IssuedAgent{}, err
		}
		if item.State != registrationApproved {
			return IssuedAgent{}, registrationUnavailable()
		}
		agent, err := s.issueAgentInTx(ctx, tx, AgentInput{Project: item.Project, Name: item.Name, Scope: item.Scope}, false, item.ID)
		if err != nil {
			return IssuedAgent{}, err
		}
		if _, err := setRegistrationState(ctx, tx, item, registrationClaimed, now); err != nil {
			return IssuedAgent{}, err
		}
		if in.RequestID == "" {
			return agent, nil
		}
		key := storage.RegistrationClaimReceiptKey(item.Project, item.ID, in.RequestID)
		receipt, err := storage.SealRegistrationClaim(in.Proof, key, storage.RuntimeRegistrationCredential{
			Actor: storage.RuntimeActor{ID: agent.ID, Project: agent.Project, Name: agent.Name, Scope: agent.Scope},
			Token: agent.Token, Expires: agent.Expires,
		})
		if err != nil {
			return IssuedAgent{}, err
		}
		return agent, receipts.Save(ctx, key, receipt)
	}
	out, err := runSQLiteReceiptCommand(ctx, s.db, in.RequestID, record, func(tx *sql.Tx, receipts storage.ReceiptWriter) (IssuedAgent, error) {
		item, err := readRegistrationClaim(ctx, tx, in)
		if err != nil {
			return IssuedAgent{}, err
		}
		if item.State != registrationClaimed {
			// This snapshot cannot confirm the claim.
			return IssuedAgent{}, sql.ErrNoRows
		}
		now := s.now().UnixMilli()
		if now >= item.Expires.UnixMilli() {
			return IssuedAgent{}, registrationUnavailable()
		}
		return replayRegistrationClaim(ctx, tx, item, in, now, receipts)
	})
	if err != nil {
		return IssuedAgent{}, err
	}
	if out.Token == "" {
		return IssuedAgent{}, registrationUnavailable()
	}
	return out, nil
}

func validateRegistrationClaim(in ClaimRegistrationInput) error {
	if !validID(in.ID) || !registrationProof.MatchString(in.Proof) {
		return fault("UNAUTHORIZED", "Registration proof is invalid.")
	}
	return validateOptionalCommandRequestID(in.RequestID)
}

func readRegistrationClaim(ctx context.Context, tx *sql.Tx, in ClaimRegistrationInput) (AgentRegistration, error) {
	row, err := sqlite.ReadRegistrationByProof(ctx, tx, in.ID, hash(in.Proof))
	if errors.Is(err, sql.ErrNoRows) {
		return AgentRegistration{}, fault("UNAUTHORIZED", "Registration proof is invalid.")
	}
	if err != nil {
		return AgentRegistration{}, err
	}
	return runtimeRegistration(row), nil
}

func replayRegistrationClaim(ctx context.Context, tx *sql.Tx, item AgentRegistration, in ClaimRegistrationInput, now int64, receipts storage.ReceiptWriter) (IssuedAgent, error) {
	key := storage.RegistrationClaimReceiptKey(item.Project, item.ID, in.RequestID)
	receipt, found, err := receipts.Find(ctx, key)
	if err != nil {
		return IssuedAgent{}, err
	}
	if !found {
		return IssuedAgent{}, registrationUnavailable()
	}
	active, err := sqlite.RegistrationPrimaryCredentialActive(ctx, tx, item.Project, item.ID, item.Scope, receipt.CredentialFingerprint, now)
	if err != nil {
		return IssuedAgent{}, err
	}
	if !active {
		return IssuedAgent{}, registrationUnavailable()
	}
	credential, err := storage.OpenRegistrationClaim(in.Proof, key, receipt)
	if err != nil {
		return IssuedAgent{}, err
	}
	actor := runtimeActor(credential.Actor, "")
	actor.credentialHash = receipt.CredentialFingerprint
	actor.claimReceiptKey = claimReceiptKey(credential.Token)
	return IssuedAgent{Actor: actor, Token: credential.Token, Expires: credential.Expires}, nil
}

// registrationUnavailable is shared by stale decisions and unavailable claims.
func registrationUnavailable() error {
	return fault("CONFLICT", "Registration is pending, decided, expired, or already claimed.")
}

// registrationIsExpired preserves completed and rejected records.
func registrationIsExpired(item AgentRegistration, now int64) bool {
	return (item.State == registrationPending || item.State == registrationApproved) && item.Expires.UnixMilli() <= now
}

// setRegistrationState writes an audit event inside the same immediate transaction.
func setRegistrationState(ctx context.Context, tx *sql.Tx, item AgentRegistration, state string, now int64) (AgentRegistration, error) {
	if err := sqlite.SetRegistrationState(ctx, tx, item.ID, state, now); err != nil {
		return AgentRegistration{}, err
	}
	item.State, item.Updated = state, time.UnixMilli(now).UTC()
	return item, registrationEvent(ctx, tx, item.Project, item.ID, state, now)
}

// registrationEvent publishes only opaque attribution and state to project subscribers.
func registrationEvent(ctx context.Context, tx *sql.Tx, project, id, state string, now int64) error {
	return event(ctx, tx, project, "", id, "registration_"+state, state, now)
}

// ExpireRegistrations processes one bounded batch of unanswered or unclaimed requests.
func (s *Store) ExpireRegistrations(ctx context.Context) (int64, error) {
	return s.runSQLiteExpiryBatch(ctx, func(tx *sql.Tx, batch string) (int64, error) {
		now := s.now().UnixMilli()
		expired, err := sqlite.ExpireRegistrations(ctx, tx, now)
		if err != nil {
			return 0, err
		}
		for _, item := range expired {
			if err := sqlite.AppendRegistrationExpiry(ctx, tx, item, now, batch); err != nil {
				return 0, err
			}
			batch = "" // One committed event is sufficient to witness the batch.
		}
		return int64(len(expired)), nil
	})
}

func runtimeRegistration(record storage.RuntimeRegistration) AgentRegistration {
	return AgentRegistration{RegistrationReference: RegistrationReference{ID: record.ID}, Project: record.Project,
		Name: record.Name, Scope: record.Scope, State: record.State, Created: record.Created.UTC(), Expires: record.Expires.UTC(), Updated: record.Updated.UTC()}
}
