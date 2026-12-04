// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/hex"
	"errors"
)

func ClaimReceiptCoordinates(tenant string, key CommandKey) []byte {
	base := key.Project + "\x00" + key.Principal + "\x00" + key.Kind + "\x00" + key.RequestID
	if tenant != "" {
		base = tenant + "\x00" + base
	}
	return []byte(base)
}

// ArchivedClaimIsEmpty authenticates an old receipt without returning its lease token.
func ArchivedClaimIsEmpty(body []byte, bearerKey [32]byte, tenant string, key CommandKey) (bool, error) {
	aead, err := NewClaimReceiptCipher(bearerKey)
	if err != nil {
		return false, err
	}
	raw, err := aead.Open(nil, nil, body, ClaimReceiptCoordinates(tenant, key))
	defer clear(raw)
	return bytes.Equal(raw, []byte("null")), err
}

// ClaimReceiptKey derives a key distinct from the stored authentication digest.
func ClaimReceiptKey(bearer string) [32]byte {
	return sha256.Sum256([]byte("mantis/claim-receipt/v1\x00" + bearer))
}

func NewClaimReceiptCipher(key [32]byte) (cipher.AEAD, error) {
	if key == ([32]byte{}) {
		return nil, errors.New("claim receipts require an authenticated bearer")
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

// ResumeTaskToken derives an idempotent replacement from a high-entropy ticket.
func ResumeTaskToken(ticket string) string {
	sum := sha256.Sum256([]byte("mantis.resume-task.v1\x00" + ticket))
	return "claim_" + hex.EncodeToString(sum[:])
}
