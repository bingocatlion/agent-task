// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoArchivePreservesAgentIdentityBeforeFirstHeartbeat(t *testing.T) {
	tenant, fixture := runtimeArchiveFixture()
	b, err := bson.Marshal(fixture[agentCollection][1])
	if err != nil {
		t.Fatal(err)
	}
	var agent bson.M
	if err := bson.Unmarshal(b, &agent); err != nil {
		t.Fatal(err)
	}
	agent["machine"], agent["model"] = "fixture-mac", "fixture-model"
	fixture[agentCollection][1] = agent
	data := encodeRuntimeArchive(t, fixture)
	image, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)
	if err != nil {
		t.Fatal(err)
	}
	result := image.CutoverProjection(time.Now(), nil).Presence
	if len(result) != 1 || result[0].AgentID != "builder" || result[0].Machine != "fixture-mac" ||
		result[0].Model != "fixture-model" || !result[0].SeenAt.Equal(time.Unix(0, 0)) {
		t.Fatalf("identity metadata should be preserved without a new heartbeat, got %#v", result)
	}
}
