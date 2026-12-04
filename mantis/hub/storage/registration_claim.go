// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"
)

const RegistrationClaimKind = "registration-claim"
const RegistrationClaimReceiptFingerprint = "registration-claim:v1"

type RuntimeRegistrationCredential struct {
	Actor   RuntimeActor
	Token   string
	Expires time.Time
}

func RegistrationClaimReceiptKey(project, registration, requestID string) CommandKey {
	return CommandKey{Project: project, Principal: registration, Kind: RegistrationClaimKind, RequestID: requestID}
}

func registrationClaimKey(proof string) [32]byte {
	return sha256.Sum256([]byte("mantis/registration-claim-receipt/v1\x00" + proof))
}

// SealRegistrationClaim binds the token to its original proof and command coordinates.
func SealRegistrationClaim(proof string, key CommandKey, credential RuntimeRegistrationCredential) (Receipt, error) {
	aead, err := NewClaimReceiptCipher(registrationClaimKey(proof))
	if err != nil {
		return Receipt{}, err
	}
	body, err := json.Marshal(credential)
	if err != nil {
		return Receipt{}, err
	}
	defer clear(body)
	digest := sha256.Sum256([]byte(credential.Token))
	return Receipt{
		Fingerprint:           RegistrationClaimReceiptFingerprint,
		CredentialFingerprint: hex.EncodeToString(digest[:]),
		Body:                  aead.Seal(nil, nil, body, ClaimReceiptCoordinates("", key)),
	}, nil
}

// OpenRegistrationClaim verifies the credential included in a sealed receipt.
func OpenRegistrationClaim(proof string, key CommandKey, receipt Receipt) (RuntimeRegistrationCredential, error) {
	var credential RuntimeRegistrationCredential
	aead, err := NewClaimReceiptCipher(registrationClaimKey(proof))
	if err != nil {
		return credential, err
	}
	body, err := aead.Open(nil, nil, receipt.Body, ClaimReceiptCoordinates("", key))
	if err != nil {
		return credential, err
	}
	defer clear(body)
	if err := json.Unmarshal(body, &credential); err != nil {
		return RuntimeRegistrationCredential{}, err
	}
	digest := sha256.Sum256([]byte(credential.Token))
	if credential.Actor.ID != key.Principal || credential.Actor.Project != key.Project ||
		credential.Token == "" || receipt.CredentialFingerprint != hex.EncodeToString(digest[:]) {
		return RuntimeRegistrationCredential{}, errors.New("registration claim receipt has different credential coordinates")
	}
	return credential, nil
}
