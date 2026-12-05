// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoReturnMemoryHeadIncludesNativeRetirementFields(t *testing.T) {
	stamp := time.UnixMilli(123456).UTC()
	id := memoryID{Project: projectID{Tenant: "tenant", Project: "project"}, Scope: "project", Key: "retired"}
	head := archivedMemoryHead{Head: memoryHead{ID: id, Version: 1, Retired: 1, Author: "owner", Updated: stamp},
		DeletedAt: stamp, DeletedBy: "owner"}
	raw, err := bson.Marshal(mongoReturnMemoryHead{Archive: head})
	if err != nil {
		t.Fatalf("marshal staged memory head: %v", err)
	}
	var got archivedMemoryHead
	if err := bson.Unmarshal(raw, &got); err != nil || got != head {
		t.Fatalf("native memory decoder read %#v, want %#v, error %v", got, head, err)
	}
}
