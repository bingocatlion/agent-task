// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"encoding/json"
	"errors"
	"strings"
)

const RunnerTerminalReceiptKind = "runner-terminal"
const RunnerTerminalReceiptPrincipal = "@project"

func RunnerTerminalReceiptKey(project, request string) CommandKey {
	return CommandKey{Project: project, Principal: RunnerTerminalReceiptPrincipal, Kind: RunnerTerminalReceiptKind, RequestID: request}
}

// RestoreRunnerTerminalReceipt checks the saved response against immutable
// dispatch coordinates. A null response preserves a digest from a store that
// only retained the evidence, and uses the current terminal dispatch view.
func RestoreRunnerTerminalReceipt(current Dispatch, receipt Receipt) (Dispatch, error) {
	legacy := current.Key == "" || strings.HasPrefix(current.Key, "d_")
	if !current.Terminal() || (!legacy && !current.KeyedCreation()) || receipt.CredentialFingerprint != "" ||
		!ValidSHA256(receipt.Fingerprint) || receipt.Fingerprint != strings.ToLower(receipt.Fingerprint) {
		return Dispatch{}, errors.New("invalid Runner terminal evidence receipt")
	}
	var original *Dispatch
	if err := json.Unmarshal(receipt.Body, &original); err != nil {
		return Dispatch{}, err
	}
	if original == nil {
		return current, nil
	}
	if original.TaskID != current.TaskID || original.Attempt != current.Attempt || original.Key != current.Key ||
		original.RunID != current.RunID || original.Status != current.Status || original.Start || original.Reconciling {
		return Dispatch{}, errors.New("Runner terminal receipt does not match its dispatch")
	}
	return *original, nil
}
