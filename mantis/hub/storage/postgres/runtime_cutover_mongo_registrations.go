// SPDX-License-Identifier: GPL-3.0-only
package postgres

import "mantis.local/mantis/hub/storage"

const mongoRegistrationReceiptBatch = "mongo_registration_receipts"

func mongoStageRegistrations(image storage.RuntimeArchive) mongoStageProjection {
	return runtimeStageRegistrations(image, mongoRegistrationReceiptBatch)
}

func runtimeStageRegistrations(image storage.RuntimeArchive, receiptBatch string) mongoStageProjection {
	registrations := image.Registrations
	invites := make([][]any, 0, len(registrations.Invitations))
	for _, invite := range registrations.Invitations {
		invites = append(invites, []any{image.Tenant, invite.Project, invite.CodeDigest, invite.Scope, invite.Approval, invite.Expires, invite.Used})
	}
	applications := make([][]any, 0, len(registrations.Applications))
	for _, record := range registrations.Applications {
		applications = append(applications, []any{image.Tenant, record.Project, record.ID, record.Name, record.Scope, record.ProofDigest,
			record.State, record.Created, record.Expires, record.Updated})
	}
	receipts := make([][]any, 0, len(registrations.Receipts))
	for _, prior := range registrations.Receipts {
		receipts = append(receipts, scyllaReceiptRow(image.Tenant, prior.CommandKey, prior.Receipt))
	}
	projection := mongoStageProjection{oldDeferred: map[string]int64{
		"agent_enrollments": int64(len(invites)), "agent_registrations": int64(len(applications)), "command_receipts": int64(len(receipts)),
	}}
	for _, batch := range []mongoStageBatch{
		{scyllaStageTable("agent_enrollments", "project_id code_hash scope approval_required expires_at used_at", invites), int64(len(invites))},
		{scyllaStageTable("agent_registrations", "project_id registration_id name scope proof_hash state created_at expires_at updated_at", applications), int64(len(applications))},
		{scyllaReceiptTable(receiptBatch, receipts), int64(len(receipts))},
	} {
		if batch.count != 0 {
			projection.batches = append(projection.batches, batch)
		}
	}
	return projection
}
