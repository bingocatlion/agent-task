// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestMongoReturnDeadlineDoesNotExpireAtFirstMillisecond(t *testing.T) {
	original := time.Date(2026, 12, 4, 15, 30, 0, 123456000, time.UTC)
	lower := original.Truncate(time.Millisecond)
	upper := lower.Add(time.Millisecond)
	project := projectID{Tenant: "team", Project: "demo"}
	task := taskDocument{ID: taskID{Scope: project, Task: "test"}, Value: storage.RuntimeTask{Status: "todo", Revision: 1}}
	digest := strings.Repeat("a", 64)
	docs := map[string][]any{taskCollection: {task}}
	reviews := storage.MongoReturnReviews{
		Submissions: []storage.RuntimeArchiveSubmission{{Project: "demo", TaskID: "test", Author: "worker", CredentialDigest: digest, Revision: 1}},
		Preferences: []storage.RuntimeArchivePreference{{Project: "demo", TaskID: "test", AgentID: "worker", CredentialDigest: digest, Until: original}},
	}
	if _, err := projectMongoReturnReviews(docs, "team", reviews); err != nil {
		t.Fatal(err)
	}
	var restored taskDocument
	roundTripTimelineBSON(t, docs[taskCollection][0], &restored)
	if !restored.Preference.Until.After(lower) || restored.Preference.Until.After(upper) {
		t.Errorf("review preference expiry %s must keep the source boundary %s < expiry <= %s",
			restored.Preference.Until.Format(time.RFC3339Nano), lower.Format(time.RFC3339Nano), upper.Format(time.RFC3339Nano))
	}
	actor := agentID{Tenant: "team", Actor: "worker"}
	grant := grantID{Tenant: "team", Project: "demo", Actor: "worker"}
	archive := mongoArchiveRows{tenant: "team", agents: map[agentID]archivedMongoAgent{actor: {}},
		grants: map[grantID]managedGrant{grant: {CredentialEpoch: 1, Active: true}}, credentials: make(map[credentialID]archivedMongoCredential)}
	tokens := []storage.RuntimeArchiveCredential{{ID: "worker", AgentID: "worker", Project: "demo", GrantEpoch: 1,
		Generation: 1, Digest: digest, Expires: original, Primary: true, Channel: storage.CredentialChannelBoth}}
	if err := addMongoReturnCredentialRows(&archive, tokens); err != nil {
		t.Fatal(err)
	}
	key := credentialID{Tenant: "team", Digest: digest}
	var token archivedMongoCredential
	roundTripTimelineBSON(t, archive.credentials[key], &token)
	if !token.Token.Expires.After(lower) || token.Token.Expires.After(upper) {
		t.Errorf("credential expiry %s must keep the source boundary %s < expiry <= %s",
			token.Token.Expires.Format(time.RFC3339Nano), lower.Format(time.RFC3339Nano), upper.Format(time.RFC3339Nano))
	}
}
