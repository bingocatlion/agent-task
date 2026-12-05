// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestMongoPlanningBSONPreservesSourceTime(t *testing.T) {
	at := time.Date(2026, 12, 5, 0, 15, 0, 123456000, time.UTC)
	var plan planDocument
	roundTripTimelineBSON(t, planDocument{Updated: at}, &plan)
	assertKnowledgeTime(t, "plan", plan.Updated, at)

	var preview planPreviewDocument
	roundTripTimelineBSON(t, planPreviewDocument{Created: at}, &preview)
	assertKnowledgeTime(t, "preview", preview.Created, at)

	var build graphBuildDocument
	roundTripTimelineBSON(t, graphBuildDocument{Created: at}, &build)
	assertKnowledgeTime(t, "graph build", build.Created, at)

	var snapshot graphSnapshotDocument
	roundTripTimelineBSON(t, graphSnapshotDocument{Value: storage.GraphSnapshot{CreatedAt: at}}, &snapshot)
	assertKnowledgeTime(t, "graph snapshot", snapshot.Value.CreatedAt, at)

	var rule legacyRuleDocument
	roundTripTimelineBSON(t, legacyRuleDocument{Created: at}, &rule)
	assertKnowledgeTime(t, "legacy rule", rule.Created, at)

	var head legacyRuleHead
	roundTripTimelineBSON(t, legacyRuleHead{Created: at}, &head)
	assertKnowledgeTime(t, "legacy rule head", head.Created, at)

	var branches repositoryBranchInventory
	roundTripTimelineBSON(t, repositoryBranchInventory{ObservedAt: at}, &branches)
	assertKnowledgeTime(t, "branch observation", branches.ObservedAt, at)
}
