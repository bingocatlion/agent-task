// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/url"
)

const (
	RunnerBindingWriteKind    = "runner-binding-write"
	RunnerAutoPolicyWriteKind = "runner-auto-policy-write"
)

func IsRunnerSettingsReceipt(kind string) bool {
	return kind == RunnerBindingWriteKind || kind == RunnerAutoPolicyWriteKind
}

// Record applies the binding change once and returns the original acknowledgement on replay.
// The caller must verify current Owner access before entering this function.
func (in DispatchBinding) Record(ctx context.Context, receipts ReceiptWriter, change func(DispatchBinding) (DispatchBinding, error)) (DispatchBinding, error) {
	key := CommandKey{Project: in.Project, Principal: "@owner", Kind: RunnerBindingWriteKind, RequestID: in.RequestID}
	in.RequestID = ""
	return recordRunnerSettings(ctx, key, receipts, in, change)
}

// Record returns the policy as observed on the original write, including the binding version it pinned.
func (in AutoDispatchPolicy) Record(ctx context.Context, receipts ReceiptWriter, change func(AutoDispatchPolicy) (AutoDispatchPolicy, error)) (AutoDispatchPolicy, error) {
	key := CommandKey{Project: in.Project, Principal: "@owner", Kind: RunnerAutoPolicyWriteKind, RequestID: in.RequestID}
	in.RequestID = ""
	return recordRunnerSettings(ctx, key, receipts, in, change)
}

func recordRunnerSettings[T any](ctx context.Context, key CommandKey, receipts ReceiptWriter, input T, change func(T) (T, error)) (T, error) {
	if key.RequestID == "" {
		return change(input)
	}
	if !ValidRuntimeIdentifier(key.Project) || !ValidRuntimeIdentifier(key.RequestID) {
		var zero T
		return zero, &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid project and request ID."}
	}
	return recordCommandReceipt(ctx, key, receipts, input, ValidateRunnerSettingsReceipt, func() (T, error) { return change(input) })
}

func ValidateRunnerSettingsReceipt(key CommandKey, receipt Receipt) error {
	invalid := errors.New("invalid Runner settings receipt")
	if key.Principal != "@owner" || !ValidRuntimeIdentifier(key.Project) || !ValidRuntimeIdentifier(key.RequestID) ||
		!ValidSHA256(receipt.Fingerprint) || receipt.CredentialFingerprint != "" {
		return invalid
	}
	switch key.Kind {
	case RunnerBindingWriteKind:
		var binding DispatchBinding
		if err := json.Unmarshal(receipt.Body, &binding); err != nil {
			return err
		}
		if binding.Project != key.Project || binding.RequestID != "" || binding.Version < 1 || !ValidRuntimeIdentifier(binding.ID) ||
			!ValidRuntimeIdentifier(binding.PlatformProject) || !ValidRuntimeIdentifier(binding.WorkflowID) ||
			!ValidRuntimeIdentifier(binding.RunnerID) || !validRunnerReceiptURL(binding.BaseURL) {
			return invalid
		}
	case RunnerAutoPolicyWriteKind:
		var policy AutoDispatchPolicy
		if err := json.Unmarshal(receipt.Body, &policy); err != nil {
			return err
		}
		if policy.Project != key.Project || policy.RequestID != "" {
			return invalid
		}
		if !policy.Enabled && policy.BindingID == "" && policy.BindingVersion == 0 && policy.AgentID == "" {
			return nil
		}
		if !ValidRuntimeIdentifier(policy.BindingID) || policy.BindingVersion < 1 || !ValidRuntimeIdentifier(policy.AgentID) || policy.AgentID == "owner" {
			return invalid
		}
	default:
		return invalid
	}
	return nil
}

func validRunnerReceiptURL(raw string) bool {
	endpoint, err := url.Parse(raw)
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" || len(raw) > 512 {
		return false
	}
	return endpoint.Scheme == "https" || (endpoint.Scheme == "http" && (endpoint.Hostname() == "localhost" || net.ParseIP(endpoint.Hostname()).IsLoopback()))
}
