// Package storage defines the engine-neutral coordinates of Hub persistence.
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
)

// CommandKey is unique within the authoritative store. Each command kind has
// its own request ID namespace.
type CommandKey struct {
	Project   string
	Principal string
	Kind      string
	RequestID string
}

// Receipt is committed with the command's domain effects. The body of a
// sensitive receipt is already sealed by the caller.
type Receipt struct {
	Fingerprint           string
	CredentialFingerprint string
	Body                  []byte
}

// ReceiptWriter is scoped to the caller's command transaction.
type ReceiptWriter interface {
	Find(context.Context, CommandKey) (Receipt, bool, error)
	Save(context.Context, CommandKey, Receipt) error
}

type commandReceiptWriter[K any] interface {
	Find(context.Context, K) (Receipt, bool, error)
	Save(context.Context, K, Receipt) error
}

var errReceiptParameterConflict = &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with different command parameters."}

func IsReceiptParameterConflict(err error) bool {
	return errors.Is(err, errReceiptParameterConflict)
}

func recordCommandReceipt[K any, T any](ctx context.Context, key K, receipts commandReceiptWriter[K], parameters any,
	validate func(K, Receipt) error, change func() (T, error)) (T, error) {
	var zero T
	input, err := json.Marshal(parameters)
	if err != nil {
		return zero, err
	}
	digest := sha256.Sum256(input)
	fingerprint := hex.EncodeToString(digest[:])
	prior, found, err := receipts.Find(ctx, key)
	if err != nil {
		return zero, err
	}
	if found {
		if prior.Fingerprint != fingerprint {
			return zero, errReceiptParameterConflict
		}
		if err := validate(key, prior); err != nil {
			return zero, err
		}
		var result T
		if err := json.Unmarshal(prior.Body, &result); err != nil {
			return zero, err
		}
		return result, nil
	}
	result, err := change()
	if err != nil {
		return zero, err
	}
	body, err := json.Marshal(result)
	if err != nil {
		return zero, err
	}
	receipt := Receipt{Fingerprint: fingerprint, Body: body}
	if err := validate(key, receipt); err != nil {
		return zero, err
	}
	if err := receipts.Save(ctx, key, receipt); err != nil {
		return zero, err
	}
	return result, nil
}
