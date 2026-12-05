// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
)

const ProjectCreationKind = "project-creation"

type ProjectCreationCommand struct {
	Project   RuntimeProject
	RequestID string
}

func projectCreationFingerprint(project RuntimeProject) string {
	digest := sha256.Sum256([]byte(project.ID + "\x00" + project.UnblockOn))
	return hex.EncodeToString(digest[:])
}

func (cmd ProjectCreationCommand) Record(ctx context.Context, receipts ReceiptWriter, create func() (RuntimeProject, error)) (RuntimeProject, error) {
	if cmd.RequestID == "" {
		return create()
	}
	var zero RuntimeProject
	if !ValidRuntimeIdentifier(cmd.RequestID) {
		return zero, &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid request ID."}
	}
	key := CommandKey{Project: cmd.Project.ID, Principal: "@owner", Kind: ProjectCreationKind, RequestID: cmd.RequestID}
	fingerprint := projectCreationFingerprint(cmd.Project)
	prior, found, err := receipts.Find(ctx, key)
	if err != nil {
		return zero, err
	}
	if found {
		if prior.Fingerprint != fingerprint {
			return zero, &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with different command parameters."}
		}
		return DecodeProjectCreationReceipt(key, prior)
	}
	project, err := create()
	if err != nil {
		return zero, err
	}
	if project != cmd.Project {
		return zero, errors.New("created project does not match the request")
	}
	body, err := json.Marshal(project)
	if err != nil {
		return zero, err
	}
	if err := receipts.Save(ctx, key, Receipt{Fingerprint: fingerprint, Body: body}); err != nil {
		return zero, err
	}
	return project, nil
}

func DecodeProjectCreationReceipt(key CommandKey, receipt Receipt) (RuntimeProject, error) {
	var project RuntimeProject
	if err := json.Unmarshal(receipt.Body, &project); err != nil {
		return RuntimeProject{}, err
	}
	if key.Kind != ProjectCreationKind || key.Principal != "@owner" || !ValidRuntimeIdentifier(key.Project) || !ValidRuntimeIdentifier(key.RequestID) ||
		project.ID != key.Project || (project.UnblockOn != "review" && project.UnblockOn != "done") || receipt.CredentialFingerprint != "" ||
		receipt.Fingerprint != projectCreationFingerprint(project) {
		return RuntimeProject{}, errors.New("invalid project creation receipt")
	}
	return project, nil
}
