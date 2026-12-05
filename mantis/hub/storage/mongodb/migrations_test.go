// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoMigrationLedgerRetainsPreparedStateAndRejectsDrift(t *testing.T) {
	plans := []migrationCatalog{{Version: 1, Filename: "001_task_catalog.json", Digest: strings.Repeat("a", 64)}}
	digest := plans[0].Digest
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	prepared := ledgerRecord{Version: 1, SHA256: digest, State: "prepared", PreparedAt: now}
	status, err := inspectLedger([]ledgerRecord{prepared}, plans)
	if err != nil || status.Version != 0 || len(status.Pending) != 1 || status.Pending[0].State != "prepared" {
		t.Fatalf("prepared migration must stay pending: %+v, %v", status, err)
	}
	applied := prepared
	applied.State = "applied"
	applied.AppliedAt = &now
	status, err = inspectLedger([]ledgerRecord{applied}, plans)
	if err != nil || status.Version != 1 || len(status.History) != 1 || len(status.Pending) != 0 {
		t.Fatalf("applied migration must be recorded: %+v, %v", status, err)
	}
	changed := applied
	changed.SHA256 = strings.Repeat("b", 64)
	if _, err := inspectLedger([]ledgerRecord{changed}, plans); err == nil {
		t.Fatal("modified manifest was accepted")
	}
	if _, err := inspectLedger([]ledgerRecord{applied, {Version: 2}}, plans); err == nil {
		t.Fatal("a future migration was accepted")
	}
}

func TestMongoEmptyCatalogAuditDoesNotCreateLedger(t *testing.T) {
	store, commands := mockTaskStore(t, findTasksReply("$cmd.listCollections"))
	status, err := store.Audit(t.Context())
	if err != nil || status.Version != 0 || status.TargetVersion != 30 || len(status.Pending) != 30 || status.Pending[0].State != "pending" {
		t.Fatalf("expected an unapplied migration on an empty database: %+v, %v", status, err)
	}
	if len(*commands) != 1 || (*commands)[0].CommandName != "listCollections" {
		t.Fatal("empty catalog audit must only look for the ledger collection")
	}
}

func TestMongoMigrationUpgradesPreparedAdditiveCatalog(t *testing.T) {
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}
	if plans[0].Digest != "2994c4b0afec484127ac6678b592bb5ebb0a8d4e7fe38c026b719a13ce93db21" ||
		plans[1].Digest != "f1fe3eb9793d1beffc86679ab8601d5eb210e03a3207b989f6556581b06e4605" ||
		plans[2].Digest != "4a317932cc026ac02ace12e63ce7e71e213f5d83899f9f56a096b4efd6903672" ||
		plans[3].Digest != "d032f850d84d6fc4decb1813cde698323e2f2ac52c28a91ff375747705bbf31a" ||
		plans[4].Digest != "331f05767afb826338a4f6b3de0a5277aa658232562bb5fa9c6c562bac7b481c" ||
		plans[5].Digest != "7ef17ce35bbb8c0c579045e48a30ea6bc1b559fe24854fabaca8f5ac5451ec46" ||
		plans[6].Digest != "e05946152f7c521fa9b1e586d682fedac2969264c80f68dba5b8e1a7db7bd6e3" ||
		plans[7].Digest != "2d325868d51697cecf708871a237a6b6a3916ae2348ee7f9e2a4df596ac87701" ||
		plans[8].Digest != "45caf74176b2b5db3a65819cfbdb56e372031b0e174f2388a9890d32ed526079" ||
		plans[9].Digest != "bce35d06be368007308675ac3ca577d6156f60dc4cf0f5ca21c6cdad8e291d27" ||
		plans[10].Digest != "dcfde3a5965bf4b4097ec38f7497dfa3de727952dfa46124656859b5513d717b" ||
		plans[11].Digest != "0223e4470b038fd86740fdbefc8f3164de51ee48385773e4547655333f010ab4" ||
		plans[12].Digest != "52cd02975f385f161c787f6a79d42c8454df973b157625c2ea3a330dd623e313" ||
		plans[13].Digest != "5d9751069fe377a51b1369e3884133f3c0d692c87fc470ad7b145ab14df2a332" ||
		plans[14].Digest != "e0fef9b3cbf9965bf54e48098a3882fb0518a2bb724807d4cb80f47675068a9a" ||
		plans[15].Digest != "4f12a4d35ebd9e09d021e3d86325dcbfad615126248ebee30c7246ddf60284d8" ||
		plans[16].Digest != "69380c6c9d7ec9a1d63d12c65083c5ce0d9e524b3d3bf326a0c57c94e24c341f" ||
		plans[17].Digest != "0bc8149f552fdbcc5fd95cba237bd18a1b4ceec2b28b3a17b3d348607054c5e3" ||
		plans[18].Digest != "6a0e601b475cc30612a02cfd9cf2b5b4e739ac579af2dd744d2803d498f3b5f6" ||
		plans[19].Digest != "28deb239924a8c6ca09543d86f9d26c7a7c32425c135b97ed7eeb4a24c90b0d4" ||
		plans[20].Digest != "3e9fff6fa8f7b01ad2b9f772ea765398ca9c53ff1f4dde263d7e09bd0691921c" ||
		plans[21].Digest != "4a03ba868c850acb00b51b1738e0ad8767b966974ef0b358c579059f2ca89d7c" ||
		plans[22].Digest != "e392508de7d7d6cfbff04e28f06dbd5996142394c97efba174de9d25fdc3b833" ||
		plans[23].Digest != "e7df4c605357487bd1da4b25fd75fcf237d9be2fcc5ab2aa01c10143298493d9" {
		t.Fatal("the exact embedded bytes of an installed migration changed")
	}
	t.Run("002 checkpoint history", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:2], checkpointCollection)
	})
	t.Run("003 review writeback queue", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:3], writebackCollection)
	})
	t.Run("004 repository checklist binding", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:4], repositoryCollection)
	})
	t.Run("005 runtime read indexes", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:5])
	})
	t.Run("006 credential catalog indexes", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:6])
	})
	t.Run("007 Runner binding and dispatch outbox", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:7], runnerBindingCollection, runnerDispatchCollection)
	})
	t.Run("008 automatic Runner policy indexes", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:8])
	})
	t.Run("009 repository branches and permissions", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:9], repositoryBranchCollection, repositoryRefPolicyCollection)
	})
	t.Run("010 graph builds snapshots and key tags", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:10], graphBuildCollection, graphTargetCollection, graphSnapshotCollection, graphKeyCollection)
	})
	t.Run("011 Agent invitations and registration inbox", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:11], enrollmentCollection, registrationCollection)
	})
	t.Run("012 protected plan previews and staged files", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:12], planStageCollection, planPreviewCollection, planBundlePartCollection, planContentKeyCollection)
	})
	t.Run("013 encrypted document revisions", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:13], planDocumentCollection)
	})
	t.Run("014 encrypted plan conflict queue", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:14], planConflictCollection)
	})
	t.Run("015 encrypted memory revisions and retirement", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:15], memoryHeadCollection, memoryRevisionCollection)
	})
	t.Run("016 latest memory paging and protected search", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:16])
	})
	t.Run("017 encrypted workspace conflicts and review inbox", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:17], memoryFileConflictCollection)
	})
	t.Run("018 workspace revision pins and retention candidates", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:18], memoryFilePinCollection)
	})
	t.Run("019 graph object reference index", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:19])
	})
	t.Run("020 legacy rule versions and bindings", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:20], legacyRuleHeadCollection, legacyRuleVersionCollection, legacyRuleBindingCollection)
	})
	t.Run("021 versioned rule sets and drafts", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:21], ruleSetCollection, ruleFileCollection)
	})
	t.Run("022 rule set releases and bindings", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:22], ruleReleaseCollection, ruleReleaseFileCollection, ruleSetBindingCollection)
	})
	t.Run("023 project rule overrides", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:23], ruleOverrideCollection)
	})
	t.Run("024 rule delegation grants", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:24], ruleGrantCollection)
	})
	t.Run("025 workspace rules sync", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:25], ruleSyncCollection)
	})
	t.Run("026 tenant write admission", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:26], tenantWriteCollection)
	})
	t.Run("027 tenant freeze origins", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:27], tenantFreezeOriginCollection)
	})
	t.Run("028 MongoDB source seals", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:28], tenantCutoverSealCollection)
	})
	t.Run("029 MongoDB return destination gate", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:29], mongoReturnGateCollection)
	})
	t.Run("return activation", func(t *testing.T) {
		verifyMongoPreparedUpgrade(t, plans[:30], mongoReturnActivationCollection)
	})

}

func TestMongoMemoryCatalogIndexAuditsItsMixedDirection(t *testing.T) {
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}
	def := plans[15].Indexes[0]
	keys := def.keys()
	if !reflect.DeepEqual(keys[2:], memoryCatalogSort) {
		t.Fatalf("memory catalog index does not match query order: %+v", keys)
	}
	spec := func(keys bson.D) bson.Raw {
		t.Helper()
		raw, err := bson.Marshal(bson.D{{Key: "name", Value: def.Name}, {Key: "key", Value: keys}})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	if !indexMatches(spec(keys), def) {
		t.Fatal("audit rejected the correctly directed index")
	}
	keys[2].Value = 1
	if indexMatches(spec(keys), def) {
		t.Fatal("audit accepted an index with the wrong timestamp order")
	}
}

func verifyMongoPreparedUpgrade(t *testing.T, plans []migrationCatalog, collections ...string) {
	t.Helper()
	target := plans[len(plans)-1]
	stamp := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	history := make([]ledgerRecord, 0, len(plans))
	for _, plan := range plans[:len(plans)-1] {
		history = append(history, ledgerRecord{
			Version: plan.Version, SHA256: plan.Digest, State: appliedState, PreparedAt: stamp, AppliedAt: &stamp,
		})
	}
	prepared := ledgerRecord{Version: target.Version, SHA256: target.Digest, State: preparedState, PreparedAt: stamp}
	sealed := prepared
	sealed.State, sealed.AppliedAt = appliedState, &stamp
	ledger := schemaCollectionReply(plans[0].Ledger, "")
	pending := mockLedgerHistory(history, prepared)
	replies := []bson.D{ledger, pending}
	for _, plan := range plans[:len(plans)-1] {
		replies = append(replies, catalogStructureReplies(plan)...)
	}
	ok := mongoWriteAccepted()
	replies = append(replies, ok, ledger, pending, reflectMongoValue(bson.M{"_id": target.Version}))
	for _, def := range target.Collections {
		replies = append(replies, findTasksReply("$cmd.listCollections"), ok, schemaCollectionReply(def, ""), findTasksReply(def.Name))
	}
	for _, def := range target.Indexes {
		replies = append(replies, ok, schemaIndexReply(def, !def.NonUnique))
	}
	replies = append(replies, bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}, {Key: "nModified", Value: 1}})
	applied := []bson.D{ledger, mockLedgerHistory(history, sealed)}
	for _, plan := range plans {
		applied = append(applied, catalogStructureReplies(plan)...)
	}
	replies = append(replies, applied...)
	store, commands := mockTaskStore(t, replies...)
	status, err := store.migrateCatalogs(t.Context(), plans)
	if err != nil || status.Version != target.Version || len(status.History) != len(plans) ||
		len(status.Recorded) != 1 || status.Recorded[0].Version != target.Version || len(status.Pending) != 0 {
		t.Fatalf("expected to seal only the target version: %+v (%v)", status, err)
	}
	for i, plan := range plans {
		if status.History[i].SHA256 != plan.Digest {
			t.Fatalf("wrong receipt checksum for version %d", plan.Version)
		}
	}
	expected := make(map[string]bool, len(collections))
	for _, collection := range collections {
		expected[collection] = true
	}
	for _, command := range *commands {
		if command.CommandName == "collMod" {
			t.Fatal("the additive upgrade rewrote a collection validator")
		}
		if command.CommandName == "create" {
			name := command.Command.Lookup("create").StringValue()
			if !expected[name] {
				t.Fatal("the upgrade created an unrelated collection")
			}
			delete(expected, name)
		}
	}
	if len(expected) != 0 {
		t.Fatal("expected the migration to create exactly its new collections")
	}
	repeated, commands := mockTaskStore(t, applied...)
	status, err = repeated.migrateCatalogs(t.Context(), plans)
	if err != nil || status.Version != target.Version || len(status.Recorded) != 0 {
		t.Fatalf("completed version did not audit idempotently: %+v (%v)", status, err)
	}
	for _, command := range *commands {
		if command.CommandName != "find" && command.CommandName != "listCollections" && command.CommandName != "listIndexes" {
			t.Fatalf("read-only audit issued %s", command.CommandName)
		}
	}
	if _, err := inspectLedger([]ledgerRecord{sealed}, plans); err == nil {
		t.Fatal("accepted a version receipt without its predecessors")
	}
	history[0].State, history[0].AppliedAt = preparedState, nil
	if _, err := inspectLedger(append(history, sealed), plans); err == nil {
		t.Fatal("accepted a later seal with a prior prepared migration")
	}
}

func TestMongoMigrationResumesPreparedCatalogAndSealsOnce(t *testing.T) {
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}
	plan := plans[0]
	stamp := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	prepared := ledgerRecord{Version: 1, SHA256: plan.Digest, State: preparedState, PreparedAt: stamp}
	applied := prepared
	applied.State, applied.AppliedAt = appliedState, &stamp
	ok := bson.D{{Key: "ok", Value: 1}}
	ledger := schemaCollectionReply(plan.Ledger, "")
	preparedReply := findTasksReply(ledgerCollection, prepared)
	replies := []bson.D{ledger, preparedReply, ledger, findTasksReply(ledgerCollection), ok, ledger, preparedReply,
		reflectMongoValue(bson.M{"_id": plan.Version})}
	for i, def := range plan.Collections {
		if i == 0 {
			// The prototype project collection exists without validation.
			replies = append(replies, unvalidatedCollectionReply(def.Name), findTasksReply(def.Name), ok)
		}
		replies = append(replies, schemaCollectionReply(def, ""), findTasksReply(def.Name))
	}
	for _, def := range plan.Indexes {
		replies = append(replies, ok, schemaIndexReply(def, true))
	}
	replies = append(replies, bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}, {Key: "nModified", Value: 1}})
	replies = append(replies, appliedCatalogReplies(plan, applied)...)
	store, commands := mockTaskStore(t, replies...)
	status, err := store.migrateCatalogs(t.Context(), plans[:1])
	if err != nil || status.Version != 1 || len(status.Recorded) != 1 || status.Recorded[0].SHA256 != plan.Digest {
		t.Fatalf("prepared migration did not seal: %+v, %v", status, err)
	}
	modifications := 0
	var seal bson.Raw
	for _, cmd := range *commands {
		switch cmd.CommandName {
		case "collMod":
			modifications++
		case "update":
			seal = cmd.Command
		}
	}
	if modifications != 1 || len(seal) == 0 {
		t.Fatal("expected one prototype upgrade and one seal update")
	}
	updates, err := seal.Lookup("updates").Array().Values()
	if err != nil || len(updates) != 1 {
		t.Fatal("expected one ledger seal update")
	}
	filter := updates[0].Document().Lookup("q").Document()
	if filter.Lookup("state").StringValue() != preparedState || filter.Lookup("sha256").StringValue() != plan.Digest {
		t.Fatal("ledger seal must condition on the prepared checksum")
	}
	if filter.Lookup("migration_lock.owner").Type == 0 || filter.Lookup("migration_lock.batch").Type == 0 || filter.Lookup("$expr").Type == 0 {
		t.Fatal("ledger seal did not fence outdated migration attempts")
	}
}

func TestMongoMigrationRefusesInvalidLegacyRowsBeforeChangingValidation(t *testing.T) {
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}
	plan := plans[0]
	def := plan.Collections[0]
	store, commands := mockTaskStore(t, unvalidatedCollectionReply(def.Name), findTasksReply(def.Name, bson.D{{Key: "_id", Value: "legacy"}}))
	if err := store.ensureCollection(t.Context(), def, true); err == nil || !strings.Contains(err.Error(), "existing records that fail validation") {
		t.Fatalf("invalid legacy record was accepted: %v", err)
	}
	if len(*commands) != 2 || (*commands)[1].CommandName != "find" {
		t.Fatal("migration modified a collection before checking its old rows")
	}
}

func TestAppliedMongoCatalogAuditsWithoutWritesAndRejectsWeakIndex(t *testing.T) {
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}
	plan := plans[0]
	stamp := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	row := ledgerRecord{Version: 1, SHA256: plan.Digest, State: appliedState, PreparedAt: stamp, AppliedAt: &stamp}
	replies := appliedCatalogReplies(plan, row)
	store, commands := mockTaskStore(t, replies...)
	audit, err := store.auditCatalog(t.Context(), plans[:1])
	if err != nil || audit.Version != 1 || len(audit.Recorded) != 0 {
		t.Fatalf("expected idempotent audit: %+v, %v", audit, err)
	}
	for _, cmd := range *commands {
		if cmd.CommandName != "find" && cmd.CommandName != "listCollections" && cmd.CommandName != "listIndexes" {
			t.Fatalf("applied audit tried %s", cmd.CommandName)
		}
	}
	replies[len(replies)-1] = schemaIndexReply(plan.Indexes[len(plan.Indexes)-1], false)
	drift, _ := mockTaskStore(t, replies...)
	if _, err := drift.Audit(t.Context()); err == nil || !strings.Contains(err.Error(), "index differs") {
		t.Fatalf("weak index was accepted: %v", err)
	}
}

func TestMongoCatalogRefusesWarnOnlyCollectionValidation(t *testing.T) {
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}
	plan := plans[0]
	store, _ := mockTaskStore(t, schemaCollectionReply(plan.Collections[0], "warn"))
	if err := store.ensureCollection(t.Context(), plan.Collections[0], false); err == nil || !strings.Contains(err.Error(), "validator differs") {
		t.Fatalf("weakened validator was accepted: %v", err)
	}
}

func mockLedgerHistory(history []ledgerRecord, latest ledgerRecord) bson.D {
	rows := make([]any, 0, len(history)+1)
	for _, record := range history {
		rows = append(rows, record)
	}
	return findTasksReply(ledgerCollection, append(rows, latest)...)
}

func appliedCatalogReplies(plan migrationCatalog, row ledgerRecord) []bson.D {
	replies := []bson.D{schemaCollectionReply(plan.Ledger, ""), findTasksReply(ledgerCollection, row)}
	return append(replies, catalogStructureReplies(plan)...)
}

func catalogStructureReplies(plan migrationCatalog) []bson.D {
	replies := make([]bson.D, 0, len(plan.Collections)+len(plan.Indexes))
	for _, def := range plan.Collections {
		replies = append(replies, schemaCollectionReply(def, ""))
	}
	for _, def := range plan.Indexes {
		replies = append(replies, schemaIndexReply(def, !def.NonUnique))
	}
	return replies
}

func schemaCollectionReply(def collectionDefinition, action string) bson.D {
	options := bson.D{{Key: "validator", Value: def.validator()}}
	if action != "" {
		options = append(options, bson.E{Key: "validationAction", Value: action})
	}
	return findTasksReply("$cmd.listCollections", bson.D{{Key: "name", Value: def.Name}, {Key: "type", Value: "collection"}, {Key: "options", Value: options}})
}

func unvalidatedCollectionReply(name string) bson.D {
	return findTasksReply("$cmd.listCollections", bson.D{{Key: "name", Value: name}, {Key: "type", Value: "collection"}})
}

func schemaIndexReply(def indexDefinition, unique bool) bson.D {
	return findTasksReply(def.Collection, bson.D{{Key: "name", Value: def.Name}, {Key: "key", Value: def.keys()}, {Key: "unique", Value: unique}})
}
