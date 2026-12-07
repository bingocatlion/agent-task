//go:build mongodb_integration

// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"os"
	"reflect"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"mantis.local/mantis/hub/storage"
)

func verifyMongoPublicationRecovery(t *testing.T, source, reader *Store) {
	// given
	t.Helper()
	ctx := t.Context()
	writer, peer := *source, *reader
	writer.contentKeys = graphFixtureKeyring(t)
	peer.contentKeys = writer.contentKeys
	project := reconciliationProject(t, &writer, "publication-commit-proof")
	input := storage.PlanBundleInput{Project: project.Project, Change: "publish-after-loss",
		Files: map[string]string{"tasks.md": "- [ ] 1.1 Keep the original task ID\n", "proposal.md": "First proposal.\n"}}
	compilations := 0
	compile := func(in storage.PlanBundleInput) (storage.RuntimePlanImport, []storage.ImportFile, []storage.ImportTaskDiff, error) {
		compilations++
		out, files, diff, err := planPreviewFixtureCompiler(in)
		out.ProjectKey = project
		return out, files, diff, err
	}
	prepare := func(bundle storage.PlanBundleInput) storage.ApplyPlanBundleInput {
		t.Helper()
		preview, err := peer.PreviewRuntimePlanBundle(ctx, project, reconciliationOwner, bundle, compile)
		if err != nil {
			t.Fatal(err)
		}
		return storage.ApplyPlanBundleInput{Project: project.Project, Change: bundle.Change, ImportID: preview.ImportID,
			ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}
	}
	request := prepare(input)
	rejected := bson.D{{Key: "errorCode", Value: 50}, {Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	stop := enableReconciliationFault(t, &writer, "commitTransaction", rejected)
	missing, err := writer.ApplyRuntimePlanBundle(ctx, project, reconciliationOwner, request, compile)
	stop()
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	if missing.ImportID != "" || compilations != 2 {
		t.Fatalf("failed commit exposed state or recompiled: %+v (%d)", missing, compilations)
	}

	config, err := mongoClientOptions(os.Getenv("MANTIS_MONGODB_TEST_URI"))
	if err != nil {
		t.Fatal(err)
	}
	var original, newer storage.RuntimePlanPublication
	var atRecovery int
	config.SetMonitor(&event.CommandMonitor{Succeeded: func(_ context.Context, command *event.CommandSucceededEvent) {
		if command.CommandName != "commitTransaction" || command.Reply.Lookup("writeConcernError").Type == 0 {
			return
		}
		var err error
		original, err = peer.ApplyRuntimePlanBundle(ctx, project, reconciliationOwner, request, compile)
		if err != nil || original.PlanVersion != 1 || compilations != 3 {
			t.Fatalf("peer did not find the original committed publication: %+v (%d compilations, %v)", original, compilations, err)
		}
		input.Files["proposal.md"] = "Second proposal.\n"
		newer, err = peer.ApplyRuntimePlanBundle(ctx, project, reconciliationOwner, prepare(input), compile)
		if err != nil || newer.PlanVersion != 2 || len(newer.Tasks) != 1 || newer.Tasks[0].ID != original.Tasks[0].ID {
			t.Fatalf("peer publication changed the original task identity: %+v (%v)", newer, err)
		}
		atRecovery = compilations
	}})
	client, err := mongo.Connect(config)
	if err != nil {
		t.Fatal(err)
	}
	defer disconnectMongo(ctx, client)
	monitored := writer
	monitored.db = client.Database(writer.db.Name(), options.Database().SetReadConcern(readconcern.Majority()).SetWriteConcern(writeconcern.Majority()))
	lost := bson.D{{Key: "writeConcernError", Value: bson.D{{Key: "code", Value: 50}, {Key: "errmsg", Value: "fixture lost the publication result"}}},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	stop = enableReconciliationFault(t, &writer, "commitTransaction", lost)

	// when
	recovered, err := monitored.ApplyRuntimePlanBundle(ctx, project, reconciliationOwner, request, compile)
	stop()

	// then
	if err != nil || !reflect.DeepEqual(recovered, original) || atRecovery == 0 || compilations != atRecovery {
		t.Fatalf("lost publication reply did not restore the original result: %+v (%d compilations, %v)", recovered, compilations, err)
	}
	verifyMongoReceiptWhileLocked(t, &writer, &peer, project, original, func(ctx context.Context, changed bool) (storage.RuntimePlanPublication, error) {
		replay := request
		if changed {
			replay.ExpectedPlanVersion = &newer.PlanVersion
		}
		return peer.ApplyRuntimePlanBundle(ctx, project, reconciliationOwner, replay, compile)
	})
	before, err := peer.SnapshotRuntimeProject(ctx, project, reconciliationOwner)
	if err != nil {
		t.Fatal(err)
	}
	changed := request
	changed.ExpectedPlanVersion = &newer.PlanVersion
	_, err = peer.ApplyRuntimePlanBundle(ctx, project, reconciliationOwner, changed, compile)
	if !storage.IsReceiptParameterConflict(err) || compilations != atRecovery {
		t.Fatalf("altered replay was not rejected without recompiling: %v", err)
	}
	after, err := peer.SnapshotRuntimeProject(ctx, project, reconciliationOwner)
	if err != nil || after.Cursor != before.Cursor {
		t.Fatalf("altered replay advanced the project: %v", err)
	}
	history, err := peer.ListRuntimePlanImports(ctx, project, reconciliationOwner, input.Change)
	if err != nil || len(history) != 2 || history[0].PublishedVersion != 2 || history[1].ImportID != recovered.ImportID {
		t.Fatalf("recovery changed the published plan history: %+v (%v)", history, err)
	}
	t.Log("MongoDB recovered the original plan publication after a peer published the second version")
}
