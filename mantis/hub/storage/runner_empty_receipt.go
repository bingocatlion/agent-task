// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"encoding/json"
	"errors"
)

const (
	RunnerEmptyReservationKind      = "runner-empty-reservation"
	RunnerEmptyReservationPrincipal = "@runner"
)

// RunnerEmptyReservationReceipt is the receipt coordinate for an empty manual selection.
type RunnerEmptyReservationReceipt struct {
	key         CommandKey
	agent       string
	credential  string
	fingerprint string
}

// EmptyReceipt binds a manual selection to its first empty outcome. The
// enclosing storage partition already identifies the tenant. The digest keeps
// its meaning if the project and credentials move to a different backend.
func (in RunnerDispatchReservation) EmptyReceipt(agent, credential string) (RunnerEmptyReservationReceipt, error) {
	key := CommandKey{Project: in.Project, Principal: RunnerEmptyReservationPrincipal, Kind: RunnerEmptyReservationKind, RequestID: in.RequestID}
	in.Tenant = ""
	fingerprint, err := RunnerReservationFingerprint(in)
	return RunnerEmptyReservationReceipt{key: key, agent: agent, credential: credential, fingerprint: fingerprint}, err
}

type runnerEmptyReservationBody struct {
	Agent string `json:"agent_id"`
}

func (r RunnerEmptyReservationReceipt) Read(ctx context.Context, receipts ReceiptWriter) (bool, error) {
	prior, found, err := receipts.Find(ctx, r.key)
	if err != nil || !found {
		return false, err
	}
	body, err := decodeRunnerEmptyReservation(r.key, prior)
	if err != nil {
		return false, err
	}
	if body.Agent != r.agent || prior.CredentialFingerprint != r.credential || prior.Fingerprint != r.fingerprint {
		return false, &TaskClaimError{Code: "CONFLICT", Message: "This dispatch request is associated with another Agent or target."}
	}
	return true, nil
}

func (r RunnerEmptyReservationReceipt) Save(ctx context.Context, receipts ReceiptWriter) error {
	body, err := json.Marshal(runnerEmptyReservationBody{Agent: r.agent})
	if err != nil {
		return err
	}
	prior := Receipt{Fingerprint: r.fingerprint, CredentialFingerprint: r.credential, Body: body}
	if _, err := decodeRunnerEmptyReservation(r.key, prior); err != nil {
		return err
	}
	return receipts.Save(ctx, r.key, prior)
}

func decodeRunnerEmptyReservation(key CommandKey, prior Receipt) (runnerEmptyReservationBody, error) {
	var body runnerEmptyReservationBody
	if key.Kind != RunnerEmptyReservationKind || key.Principal != RunnerEmptyReservationPrincipal ||
		!ValidRuntimeIdentifier(key.Project) || !ValidRuntimeIdentifier(key.RequestID) ||
		!ValidSHA256(prior.Fingerprint) || !ValidSHA256(prior.CredentialFingerprint) ||
		json.Unmarshal(prior.Body, &body) != nil || !ValidRuntimeIdentifier(body.Agent) || body.Agent == "owner" {
		return body, errors.New("invalid Runner empty reservation receipt")
	}
	return body, nil
}
