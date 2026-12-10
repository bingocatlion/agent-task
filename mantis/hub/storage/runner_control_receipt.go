// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
)

const RunnerSettledControlKind = "runner-settled-control"

// RunnerControlCommand identifies an existing dispatch and optionally names
// a cancellation, settled release or retry independently of the dispatch.
type RunnerControlCommand struct {
	Project          string `json:"project"`
	RequestID        string `json:"request_id"`
	Action           string `json:"action"`
	ControlRequestID string `json:"control_request_id,omitempty"`
}

// RuntimeRunnerControlReceipts adds stable control replies to a Runner adapter.
type RuntimeRunnerControlReceipts interface {
	ReadRunnerControlReceipt(ctx context.Context, tenant, credential string, in RunnerControlCommand) (Dispatch, bool, error)
	RequestRunnerCancellationWithReceipt(ctx context.Context, tenant, credential, platform string, in RunnerControlCommand) (Dispatch, error)
	ApplySettledRunnerControlWithReceipt(ctx context.Context, tenant, credential string, in RunnerControlCommand, verified Dispatch) (Dispatch, error)
}

type runnerControlParameters struct {
	DispatchID string `json:"dispatch_id"`
	Action     string `json:"action"`
}

type runnerControlReceipt struct {
	runnerControlParameters
	Result Dispatch `json:"dispatch"`
}

func (in RunnerControlCommand) Ref(tenant string) RunnerDispatchRef {
	return RunnerDispatchRef{ProjectKey: ProjectKey{Tenant: tenant, Project: in.Project}, RequestID: in.RequestID}
}

func (in RunnerControlCommand) ValidateReceiptID() error {
	if in.ControlRequestID == "" {
		return nil
	}
	if !ValidRuntimeIdentifier(in.Project) || !ValidRuntimeIdentifier(in.RequestID) || !ValidRuntimeIdentifier(in.ControlRequestID) ||
		(in.Action != "cancel" && in.Action != "release" && in.Action != "retry") {
		return &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid control request ID for cancellation, settled release or retry."}
	}
	return nil
}

func (in RunnerControlCommand) ValidateCancellationReceiptID() error {
	if in.Action != "cancel" || in.ControlRequestID == "" {
		return &TaskClaimError{Code: "VALIDATION", Message: "Cancellation requires a control request ID."}
	}
	return in.ValidateReceiptID()
}

// MatchesReply checks that a successful HTTP reply belongs to this dispatch
// and acknowledges the requested control action.
func (in RunnerControlCommand) MatchesReply(d Dispatch) bool {
	if !validRunnerControlReply(in.Project, in.Action, d) {
		return false
	}
	prefix := RunnerDispatchInput(in.Ref(""), d.TaskID, d.Attempt, "")
	digest := sha256.Sum256([]byte(d.Input))
	return strings.HasPrefix(d.Input, prefix) && d.InputDigest == hex.EncodeToString(digest[:])
}

func (in RunnerControlCommand) key() CommandKey {
	return CommandKey{Project: in.Project, Principal: "@owner", Kind: RunnerSettledControlKind, RequestID: in.ControlRequestID}
}

func (in RunnerControlCommand) parameters() runnerControlParameters {
	return runnerControlParameters{DispatchID: in.RequestID, Action: in.Action}
}

// ReadReceipt recovers the first result before any platform call. The caller
// must recheck current Owner access in the same transaction or snapshot.
func (in RunnerControlCommand) ReadReceipt(ctx context.Context, receipts ReceiptWriter) (Dispatch, bool, error) {
	var empty Dispatch
	if err := in.ValidateReceiptID(); err != nil || in.ControlRequestID == "" {
		return empty, false, err
	}
	key := in.key()
	prior, found, err := receipts.Find(ctx, key)
	if err != nil || !found {
		return empty, found, err
	}
	out, err := decodeRunnerControlReceipt(key, prior)
	if err != nil {
		return empty, false, err
	}
	if out.runnerControlParameters != in.parameters() {
		return empty, false, &TaskClaimError{Code: "CONFLICT", Message: "This control request ID was used for another action or dispatch."}
	}
	return out.Result, true, nil
}

// Record commits the original control reply with the corresponding changes.
func (in RunnerControlCommand) Record(ctx context.Context, receipts ReceiptWriter, change func() (Dispatch, error)) (Dispatch, error) {
	if in.ControlRequestID == "" {
		return change()
	}
	if original, found, err := in.ReadReceipt(ctx, receipts); err != nil || found {
		return original, err
	}
	result, err := change()
	if err != nil {
		return Dispatch{}, err
	}
	row := runnerControlReceipt{runnerControlParameters: in.parameters(), Result: result}
	body, err := json.Marshal(row)
	if err != nil {
		return Dispatch{}, err
	}
	prior := Receipt{Fingerprint: row.runnerControlParameters.fingerprint(), Body: body}
	if err := ValidateRunnerControlReceipt(in.key(), prior); err != nil {
		return Dispatch{}, err
	}
	return result, receipts.Save(ctx, in.key(), prior)
}

func (p runnerControlParameters) fingerprint() string {
	input := sha256.Sum256([]byte(p.DispatchID + "\x00" + p.Action))
	return hex.EncodeToString(input[:])
}

func ValidateRunnerControlReceipt(key CommandKey, receipt Receipt) error {
	_, err := decodeRunnerControlReceipt(key, receipt)
	return err
}

func decodeRunnerControlReceipt(key CommandKey, receipt Receipt) (runnerControlReceipt, error) {
	var row runnerControlReceipt
	if err := json.Unmarshal(receipt.Body, &row); err != nil {
		return row, err
	}
	if key.Kind != RunnerSettledControlKind || key.Principal != "@owner" || !ValidRuntimeIdentifier(key.Project) ||
		!ValidRuntimeIdentifier(key.RequestID) || !ValidRuntimeIdentifier(row.DispatchID) || receipt.CredentialFingerprint != "" ||
		receipt.Fingerprint != row.runnerControlParameters.fingerprint() || !validRunnerControlReply(key.Project, row.Action, row.Result) {
		return row, errors.New("invalid Runner control receipt")
	}
	return row, nil
}

func validRunnerControlReply(project, action string, d Dispatch) bool {
	digest, keyed := strings.CutPrefix(d.Key, KeyedDispatchPrefix)
	return validRunnerControlOutcome(action, d) && ValidRuntimeIdentifier(d.TaskID) && d.Attempt > 0 && keyed && ValidSHA256(digest) &&
		(d.RunID == "" || ValidRuntimeIdentifier(d.RunID)) &&
		d.Target != nil && d.Target.Project == project && validRunnerReceiptURL(d.Target.BaseURL)
}

func validRunnerControlOutcome(action string, d Dispatch) bool {
	if d.Terminal() {
		if d.RunID == "" && d.Status != "cancelled" {
			return false
		}
		switch action {
		case "cancel":
			return true
		case "release":
			return !d.ReleasePending
		case "retry":
			return !d.ReleasePending && d.Status != "succeeded"
		default:
			return false
		}
	}
	if action != "cancel" || !d.CancelRequested || d.ReleasePending {
		return false
	}
	return (d.Status == "running" && d.RunID != "") ||
		((d.Status == "submitting" || d.Status == "unresolved") && d.RunID == "")
}

func IsRunnerArchiveReceipt(kind string) bool {
	return kind == RunnerSettledControlKind || kind == RunnerEmptyReservationKind || IsRunnerSettingsReceipt(kind)
}

func ValidateRunnerArchiveReceipt(key CommandKey, receipt Receipt) error {
	if key.Kind == RunnerSettledControlKind {
		return ValidateRunnerControlReceipt(key, receipt)
	}
	if key.Kind == RunnerEmptyReservationKind {
		_, err := decodeRunnerEmptyReservation(key, receipt)
		return err
	}
	return ValidateRunnerSettingsReceipt(key, receipt)
}
