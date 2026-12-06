package hub

import (
	"context"
	"database/sql"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

// LeaseReference exposes the Agent's own active work without a claim token.
type LeaseReference struct {
	TaskID          string    `json:"task_id"`
	Attempt         int       `json:"attempt"`
	LeaseGeneration int64     `json:"lease_generation"`
	LeaseUntil      time.Time `json:"lease_until"`
	ReviewFeedback  string    `json:"review_feedback,omitempty"`
}

// RuleVersionReference identifies the effective version of a bound rule.
type RuleVersionReference = storage.RuleVersionReference

// IdentityReport extends the published whoami fields with recovery context.
type IdentityReport struct {
	Actor
	ActiveClaims    []LeaseReference                 `json:"active_claims,omitempty"`
	RuleVersions    []RuleVersionReference           `json:"rule_versions,omitempty"`
	PresenceReceipt *storage.IdentityPresenceReceipt `json:"presence_receipt,omitempty"`
}

type IdentityInput struct {
	PresenceInput
	RequestID string `json:"request_id,omitempty"`
}

func (in IdentityInput) command() storage.IdentityPresenceCommand {
	return storage.IdentityPresenceCommand{RuntimePresence: storage.RuntimePresence(in.PresenceInput), RequestID: in.RequestID}
}

func (s *Store) reportIdentityInput(ctx context.Context, actor Actor, in IdentityInput) (IdentityReport, error) {
	if in.RequestID == "" {
		return s.ReportIdentity(ctx, actor, in.PresenceInput)
	}
	command := in.command()
	if err := command.Validate(); err != nil {
		return IdentityReport{}, err
	}
	if actor.Owner || actor.credentialPolicy != "" {
		return IdentityReport{}, credentialPermissionDenied()
	}
	key := command.Key(actor.Project, actor.ID)
	return runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (IdentityReport, error) {
		now := s.now().UTC()
		if err := requireActive(ctx, tx, actor, now.UnixMilli()); err != nil {
			return IdentityReport{}, err
		}
		receipt, err := command.Record(ctx, key, receipts, now, func() error {
			if err := sqlite.ObserveCredential(ctx, tx, actor.credentialHash, now.UnixMilli()); err != nil {
				return err
			}
			return sqlite.UpdateAgentPresence(ctx, tx, actor.ID, command.RuntimePresence)
		})
		if err != nil {
			return IdentityReport{}, err
		}
		return readIdentityRecovery(ctx, tx, IdentityReport{Actor: actor, PresenceReceipt: &receipt}, now.UnixMilli())
	})
}

// ReportIdentity reads the caller's active claims and effective rule versions.
func (s *Store) ReportIdentity(ctx context.Context, actor Actor, presence PresenceInput) (IdentityReport, error) {
	report := IdentityReport{Actor: actor}
	if actor.Owner {
		return report, nil
	}
	if actor.credentialPolicy != "" {
		if presence != (PresenceInput{}) {
			return IdentityReport{}, credentialPermissionDenied()
		}
		ctx = credentialIdentityContext(ctx, actor.Project)
	}
	if len(presence.Machine) > 128 || len(presence.Model) > 128 {
		return IdentityReport{}, fault("VALIDATION", "Machine and model must be at most 128 bytes.")
	}
	hasPresence := presence != (PresenceInput{})
	if !hasPresence {
		snapshot, err := s.readIdentitySnapshot(ctx, report, true)
		if err != nil || !snapshot.observationDue {
			return snapshot.report, err
		}
	}
	result, err := inTx(ctx, s.db, func(tx *sql.Tx) (IdentityReport, error) {
		now := s.now().UnixMilli()
		if err := requireActive(ctx, tx, actor, now); err != nil {
			return IdentityReport{}, err
		}
		if err := sqlite.ObserveCredential(ctx, tx, actor.credentialHash, now); err != nil {
			return IdentityReport{}, err
		}
		if hasPresence {
			if err := sqlite.UpdateAgentPresence(ctx, tx, actor.ID, storage.RuntimePresence(presence)); err != nil {
				return IdentityReport{}, err
			}
		}
		return readIdentityRecovery(ctx, tx, report, now)
	})
	if !hasPresence && sqlite.IsCutoverWriteBlocked(err) {
		snapshot, err := s.readIdentitySnapshot(ctx, report, false)
		return snapshot.report, err
	}
	return result, err
}

type identitySnapshot struct {
	report         IdentityReport
	observationDue bool
}

// readIdentitySnapshot avoids reserving a writer slot when the observation is recent.
func (s *Store) readIdentitySnapshot(ctx context.Context, report IdentityReport, checkObservation bool) (identitySnapshot, error) {
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (identitySnapshot, error) {
		now := s.now().UnixMilli()
		if err := requireActive(ctx, tx, report.Actor, now); err != nil {
			return identitySnapshot{}, err
		}
		if checkObservation {
			due, err := sqlite.CredentialObservationDue(ctx, tx, report.credentialHash, now)
			if err != nil || due {
				return identitySnapshot{observationDue: due}, err
			}
		}
		value, err := readIdentityRecovery(ctx, tx, report, now)
		return identitySnapshot{report: value}, err
	})
}

func readIdentityRecovery(ctx context.Context, tx *sql.Tx, report IdentityReport, now int64) (IdentityReport, error) {
	actor := report.Actor
	if actor.credentialPolicy != "" {
		return report, nil
	}
	claims, err := sqlite.ReadActiveLeaseReferences(ctx, tx, actor.Project, actor.ID, now)
	if err != nil {
		return IdentityReport{}, err
	}
	for _, claim := range claims {
		report.ActiveClaims = append(report.ActiveClaims, LeaseReference(claim))
	}
	report.RuleVersions, err = sqlite.ReadBoundRuleVersions(ctx, tx, actor.Project)
	return report, err
}
