// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

const GraphPublicationKind = "publish-graph"
const GraphPublicationEvent = "repository_graph_published"

type GraphPublicationRequest struct {
	Key               CommandKey
	Fingerprint       string
	repository, build string
	digest            string
}

type GraphPublicationReceipt struct {
	Repository string
	Build      string
	Result     GraphPublication
}

// NewGraphPublicationRequest binds the request ID to one build and the exact artifact bytes.
func NewGraphPublicationRequest(ref RepositoryRef, build, digest, requestID string) (GraphPublicationRequest, error) {
	if requestID == "" {
		return GraphPublicationRequest{}, nil
	}
	if !ValidRuntimeIdentifier(requestID) || !ValidRuntimeIdentifier(build) || !ValidRuntimeIdentifier(ref.RepositoryID) || !ValidSHA256(digest) {
		return GraphPublicationRequest{}, &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid graph publication request ID, build and content digest."}
	}
	fingerprint := sha256.Sum256([]byte(ref.RepositoryID + "\x00" + build + "\x00" + digest))
	return GraphPublicationRequest{Key: CommandKey{Project: ref.Project, Principal: "@owner", Kind: GraphPublicationKind, RequestID: requestID},
		Fingerprint: hex.EncodeToString(fingerprint[:]), repository: ref.RepositoryID, build: build, digest: digest}, nil
}

func (r GraphPublicationRequest) Result(receipt GraphPublicationReceipt) (GraphPublication, error) {
	if receipt.Repository != r.repository || receipt.Build != r.build || receipt.Result.Snapshot.ContentSHA256 != r.digest ||
		!ValidRuntimeIdentifier(receipt.Result.Snapshot.ID) || receipt.Result.Snapshot.ContentBytes <= 0 || receipt.Result.Snapshot.CreatedAt.IsZero() {
		return GraphPublication{}, &TaskClaimError{Code: "INTERNAL", Message: "Stored graph publication has invalid receipt coordinates."}
	}
	return receipt.Result, nil
}

func (r GraphPublicationRequest) Receipt(publication GraphPublication) GraphPublicationReceipt {
	return GraphPublicationReceipt{Repository: r.repository, Build: r.build, Result: publication}
}

func (r GraphPublicationRequest) Find(ctx context.Context, find func(context.Context, CommandKey) (Receipt, bool, error)) (GraphPublication, bool, error) {
	if r.Key.RequestID == "" {
		return GraphPublication{}, false, nil
	}
	saved, found, err := find(ctx, r.Key)
	if err != nil || !found {
		return GraphPublication{}, found, err
	}
	if saved.Fingerprint != r.Fingerprint {
		return GraphPublication{}, true, &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used for a different graph publication."}
	}
	var receipt GraphPublicationReceipt
	if err := json.Unmarshal(saved.Body, &receipt); err != nil {
		return GraphPublication{}, true, err
	}
	result, err := r.Result(receipt)
	return result, true, err
}

func (r GraphPublicationRequest) Save(ctx context.Context, receipts ReceiptWriter, publication GraphPublication) error {
	raw, err := json.Marshal(r.Receipt(publication))
	if err != nil {
		return err
	}
	return receipts.Save(ctx, r.Key, Receipt{Fingerprint: r.Fingerprint, Body: raw})
}
