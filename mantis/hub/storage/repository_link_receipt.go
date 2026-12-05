// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"mantis.local/mantis/repoidentity"
)

const RepositoryLinkKind = "repository-link"

// RepositoryLinkCommand uses the canonical Git coordinates supplied by the Hub.
type RepositoryLinkCommand struct {
	Binding   RuntimeRepository
	RequestID string
}

func (cmd RepositoryLinkCommand) receiptKey() CommandKey {
	return CommandKey{Project: cmd.Binding.Project, Principal: "@owner", Kind: RepositoryLinkKind, RequestID: cmd.RequestID}
}

func repositoryLinkFingerprint(binding RuntimeRepository) string {
	digest := sha256.Sum256([]byte(binding.Project + "\x00" + binding.Remote + "\x00" + binding.OpenSpecRoot))
	return hex.EncodeToString(digest[:])
}

// Record runs the binding operation and stores its response in the caller's transaction.
func (cmd RepositoryLinkCommand) Record(ctx context.Context, receipts ReceiptWriter, link func() (RuntimeRepository, error)) (RuntimeRepository, error) {
	if cmd.RequestID == "" {
		return link()
	}
	var empty RuntimeRepository
	if !ValidRuntimeIdentifier(cmd.RequestID) {
		return empty, &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid request ID."}
	}
	key := cmd.receiptKey()
	fingerprint := repositoryLinkFingerprint(cmd.Binding)
	prior, found, err := receipts.Find(ctx, key)
	if err != nil {
		return empty, err
	}
	if found {
		if prior.Fingerprint != fingerprint {
			return empty, &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with different command parameters."}
		}
		return DecodeRepositoryLinkReceipt(key, prior)
	}
	result, err := link()
	if err != nil {
		return empty, err
	}
	if !ValidRuntimeIdentifier(result.ID) || repositoryLinkFingerprint(result) != fingerprint {
		return empty, errors.New("stored repository binding differs from the requested coordinates")
	}
	body, err := json.Marshal(result)
	if err != nil {
		return empty, err
	}
	if err := receipts.Save(ctx, key, Receipt{Fingerprint: fingerprint, Body: body}); err != nil {
		return empty, err
	}
	return result, nil
}

// DecodeRepositoryLinkReceipt verifies that the original request selected the returned coordinates.
func DecodeRepositoryLinkReceipt(key CommandKey, receipt Receipt) (RuntimeRepository, error) {
	var binding RuntimeRepository
	if err := json.Unmarshal(receipt.Body, &binding); err != nil {
		return binding, err
	}
	https, _ := repoidentity.Remote("https://" + binding.Remote + ".git")
	ssh, _ := repoidentity.Remote("ssh://" + binding.Remote + ".git")
	if key.Kind != RepositoryLinkKind || key.Principal != "@owner" || !ValidRuntimeIdentifier(key.Project) || !ValidRuntimeIdentifier(key.RequestID) ||
		binding.Project != key.Project || !ValidRuntimeIdentifier(binding.ID) || !repoidentity.OpenSpecRoot(binding.OpenSpecRoot) ||
		binding.Remote == "" || (https != binding.Remote && ssh != binding.Remote) ||
		receipt.CredentialFingerprint != "" || receipt.Fingerprint != repositoryLinkFingerprint(binding) {
		return RuntimeRepository{}, errors.New("invalid repository link receipt")
	}
	return binding, nil
}
