// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"time"
)

const CredentialRenewalKind = "credential-renewal"

// RecordRenewal uses the caller's authorized transaction for both the mutation and receipt.
func (in RuntimeCredentialChange) RecordRenewal(ctx context.Context, project string, receipts ReceiptWriter,
	renew func() (RuntimeCredentialMetadata, error)) (RuntimeCredentialMetadata, error) {
	if in.RequestID == "" {
		return renew()
	}
	var out RuntimeCredentialMetadata
	key := CommandKey{Project: project, Principal: "@owner", Kind: CredentialRenewalKind, RequestID: in.RequestID}
	digest := sha256.Sum256([]byte(in.AgentID + "\x00" + strconv.FormatInt(int64(in.Lifetime/time.Second), 10)))
	fingerprint := hex.EncodeToString(digest[:])
	prior, found, err := receipts.Find(ctx, key)
	if err != nil {
		return out, err
	}
	if found {
		if prior.Fingerprint != fingerprint {
			return out, &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with different command parameters."}
		}
		if err := json.Unmarshal(prior.Body, &out); err != nil {
			return RuntimeCredentialMetadata{}, err
		}
		if out.Actor.ID != in.AgentID || out.Actor.Project != project || out.TokenID == "" {
			return RuntimeCredentialMetadata{}, errors.New("credential renewal receipt has different coordinates")
		}
		return out, nil
	}
	out, err = renew()
	if err != nil {
		return RuntimeCredentialMetadata{}, err
	}
	body, err := json.Marshal(out)
	if err != nil {
		return RuntimeCredentialMetadata{}, err
	}
	if err := receipts.Save(ctx, key, Receipt{Fingerprint: fingerprint, Body: body}); err != nil {
		return RuntimeCredentialMetadata{}, err
	}
	return out, nil
}
