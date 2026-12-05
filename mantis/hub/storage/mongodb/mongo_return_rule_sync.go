// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

func (rows *mongoArchiveRows) addMongoReturnRuleSync(source storage.MongoReturnModernRules) error {
	invalid := fault("SOURCE_MISMATCH", "The PostgreSQL return workspace history contains duplicate or invalid coordinates.")
	for _, state := range source.SyncStates {
		p := projectID{Tenant: rows.tenant, Project: state.Project}
		id := makeRuleSyncID(p, state.Principal, state.RuleSyncScope)
		_, principal := rows.agents[agentID{Tenant: rows.tenant, Actor: state.Principal}]
		if _, duplicate := rows.ruleSyncStates[id]; duplicate || !principal || !rows.hasArchiveRuleScope(p, id.Repository) {
			return invalid
		}
		nanos := ruleSubmillis(state.SyncedAt)
		state.SyncedAt = state.SyncedAt.UTC().Truncate(time.Millisecond)
		rows.ruleSyncStates[id] = ruleSyncDocument{ID: id, Value: state, SyncedSubmillis: nanos}
	}
	for _, receipt := range source.SyncReceipts {
		p := projectID{Tenant: rows.tenant, Project: receipt.Project}
		id := projectCommandReceiptID(p, receipt.CommandKey)
		if _, duplicate := rows.ruleSyncReceipts[id]; duplicate || id.Kind != ruleSyncCommand || id.Request == "" {
			return invalid
		}
		rows.ruleSyncReceipts[id] = taskResultReceipt{ID: id, Fingerprint: receipt.Receipt.Fingerprint,
			CredentialFingerprint: receipt.Receipt.CredentialFingerprint, Count: 1, Body: receipt.Receipt.Body}
	}
	return nil
}

func (s *Store) loadMongoReturnRuleEvents(ctx context.Context, tenant string, image *RuntimeArchive, source []storage.MongoReturnRuleSyncEvent) error {
	projects := make(map[string]*RuntimeArchiveProject, len(image.Projects))
	for i := range image.Projects {
		project := &image.Projects[i]
		projects[project.Project.ID] = project
	}
	projected := make(map[eventID]storage.RuntimeProjectEvent, len(source))
	for _, row := range source {
		project := projects[row.Project]
		id := eventID{Scope: projectID{Tenant: tenant, Project: row.Project}, Cursor: row.Cursor}
		if _, duplicate := projected[id]; duplicate || project == nil || row.Kind != "rule.synced" || row.Cursor < 1 || row.At.IsZero() {
			return fault("SOURCE_MISMATCH", "A PostgreSQL return workspace event has invalid coordinates.")
		}
		project.Events = append(project.Events, row.RuntimeProjectEvent)
		event := row.RuntimeProjectEvent
		event.At = event.At.UTC()
		projected[id] = event
	}
	filter := bson.D{{Key: "_id.tenant", Value: tenant}, {Key: "value.kind", Value: "rule.synced"}}
	actual, err := findRuntimeRows[eventDocument](ctx, s.db.Collection(eventCollection), filter, options.Find())
	if err != nil {
		return err
	}
	if len(actual) != len(projected) {
		return mongoReturnCoreMismatch(eventCollection)
	}
	for _, row := range actual {
		expected, exists := projected[row.ID]
		row.Value.At = row.Value.At.UTC()
		if !exists || expected != row.Value {
			return mongoReturnCoreMismatch(eventCollection)
		}
	}
	return nil
}
