// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"
)

// IdentityPresenceReceiptKind separates metadata updates from lease heartbeats.
const IdentityPresenceReceiptKind = "identity-presence-report"

type IdentityPresenceCommand struct {
	RuntimePresence
	RequestID string
}

// IdentityPresenceReceipt acknowledges the submitted fields. Session and lease
// data are read separately under current authorization.
type IdentityPresenceReceipt struct {
	RequestID string    `json:"request_id"`
	Machine   string    `json:"machine,omitempty"`
	Model     string    `json:"model,omitempty"`
	Reported  time.Time `json:"reported_at"`
}

type RuntimeIdentityPresence interface {
	ReportRuntimeIdentityPresence(context.Context, ProjectKey, string, IdentityPresenceCommand) (IdentityPresenceReceipt, error)
}

func (in IdentityPresenceCommand) Validate() error {
	if !ValidRuntimeIdentifier(in.RequestID) || !ValidTaskText(in.Machine, in.Model) ||
		(in.Machine == "" && in.Model == "") || len(in.Machine) > 128 || len(in.Model) > 128 {
		return &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid request ID and at least one machine or model value of up to 128 bytes."}
	}
	return nil
}

func (in IdentityPresenceCommand) Key(project, agent string) CommandKey {
	return CommandKey{Project: project, Principal: agent, Kind: IdentityPresenceReceiptKind, RequestID: in.RequestID}
}

// Record applies a metadata update once. Both writes and receipt lookups must
// authorize the current Agent. A write must check the receipt under its write fence.
func (in IdentityPresenceCommand) Record(ctx context.Context, key CommandKey, receipts ReceiptWriter,
	reported time.Time, update func() error,
) (IdentityPresenceReceipt, error) {
	return recordCommandReceipt(ctx, key, receipts, in.RuntimePresence, ValidateIdentityPresenceReceipt, func() (IdentityPresenceReceipt, error) {
		if err := update(); err != nil {
			return IdentityPresenceReceipt{}, err
		}
		return IdentityPresenceReceipt{RequestID: in.RequestID, Machine: in.Machine, Model: in.Model, Reported: reported.UTC()}, nil
	})
}

func ValidateIdentityPresenceReceipt(key CommandKey, receipt Receipt) error {
	if !ValidRuntimeIdentifier(key.Project) || !ValidRuntimeIdentifier(key.Principal) ||
		key.Principal == "owner" || key.Kind != IdentityPresenceReceiptKind || !ValidSHA256(receipt.Fingerprint) ||
		receipt.CredentialFingerprint != "" {
		return errors.New("invalid identity presence receipt coordinates")
	}
	var out IdentityPresenceReceipt
	if err := json.Unmarshal(receipt.Body, &out); err != nil {
		return err
	}
	report := IdentityPresenceCommand{RequestID: out.RequestID, RuntimePresence: RuntimePresence{Machine: out.Machine, Model: out.Model}}
	if out.RequestID != key.RequestID || out.Reported.IsZero() || report.Validate() != nil {
		return errors.New("invalid identity presence receipt")
	}
	input, err := json.Marshal(report.RuntimePresence)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(input)
	if hex.EncodeToString(digest[:]) != receipt.Fingerprint {
		return errors.New("identity presence receipt input digest mismatch")
	}
	return nil
}
