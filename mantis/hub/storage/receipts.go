// Package storage defines the engine-neutral coordinates of Hub persistence.
package storage

import "context"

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
