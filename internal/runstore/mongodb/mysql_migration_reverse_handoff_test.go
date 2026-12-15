// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoReverseNativeWriteBlockRequiresExactGlobalMarker(t *testing.T) {
	for _, tc := range []struct {
		name   string
		marker bson.D
		want   bool
	}{
		{"global majority record shape", bson.D{{Key: "_id", Value: ""}, {Key: "blockNewUserShardedDDL", Value: false}, {Key: "blockUserWrites", Value: true}}, true},
		{"missing fields", bson.D{{Key: "_id", Value: ""}, {Key: "blockUserWrites", Value: true}}, false},
		{"collection instead of global", bson.D{{Key: "_id", Value: "db.collection"}, {Key: "blockNewUserShardedDDL", Value: false}, {Key: "blockUserWrites", Value: true}}, false},
		{"writes unblocked", bson.D{{Key: "_id", Value: ""}, {Key: "blockNewUserShardedDDL", Value: false}, {Key: "blockUserWrites", Value: false}}, false},
		{"incompatible DDL mode", bson.D{{Key: "_id", Value: ""}, {Key: "blockNewUserShardedDDL", Value: true}, {Key: "blockUserWrites", Value: true}}, false},
		{"invalid write flag", bson.D{{Key: "_id", Value: ""}, {Key: "blockNewUserShardedDDL", Value: false}, {Key: "blockUserWrites", Value: "true"}}, false},
		{"unknown marker schema", bson.D{{Key: "_id", Value: ""}, {Key: "blockNewUserShardedDDL", Value: false}, {Key: "blockUserWrites", Value: true}, {Key: "unrecognized", Value: true}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := bson.Marshal(tc.marker)
			if err != nil {
				t.Fatal(err)
			}
			if got := mongoReverseNativeWriteBlock(raw); got != tc.want {
				t.Fatalf("native MongoDB write block accepted=%t, want %t", got, tc.want)
			}
		})
	}
}

func TestMongoReverseNativeWriteBlockReadGrantIsExact(t *testing.T) {
	exact, err := bson.Marshal(bson.D{{Key: "db", Value: mongoWriteBlockDB}, {Key: "collection", Value: mongoWriteBlockCollection}})
	if err != nil {
		t.Fatal(err)
	}
	broad, err := bson.Marshal(bson.D{{Key: "db", Value: mongoWriteBlockDB}, {Key: "collection", Value: ""}})
	if err != nil {
		t.Fatal(err)
	}
	if !allowedMySQLMongoNativeWriteBlockRead(exact, "find") || allowedMySQLMongoNativeWriteBlockRead(broad, "find") ||
		allowedMySQLMongoNativeWriteBlockRead(exact, "update") || allowedMySQLMongoNativeWriteBlockRead(exact, "bypassWriteBlockingMode") {
		t.Fatal("native MongoDB write block inspection accepted a broad or mutating grant")
	}
}
