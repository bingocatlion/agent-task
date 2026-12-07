// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"testing"
)

func TestPlanPublication_RecoversOriginalResultWhenReplyIsLostAfterCommit(t *testing.T) {
	// given
	ctx := t.Context()
	writer, peer, loseCommitReply, owner := openProjectEnrollmentReceiptFixture(t)
	input := inlinePreviewFixture(t, writer, owner, "publication-commit-recovery")
	preview, err := writer.PreviewPlanBundle(ctx, owner, input)
	if err != nil {
		t.Fatal(err)
	}
	apply := ApplyPlanBundleInput{Project: input.Project, Change: input.Change, ImportID: preview.ImportID,
		ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}
	var original, latest PlanImportResult
	faulted := loseCommitReply(func() {
		original, err = peer.ApplyPlanBundle(ctx, owner, apply)
		if err != nil || original.PlanVersion != 1 {
			t.Fatalf("peer did not read the original publication: %+v (%v)", original, err)
		}
		input.Files["design.md"] = "Design published by the peer.\n"
		next, err := peer.PreviewPlanBundle(ctx, owner, input)
		if err != nil {
			t.Fatal(err)
		}
		latest, err = peer.ApplyPlanBundle(ctx, owner, ApplyPlanBundleInput{
			Project: input.Project, Change: input.Change, ImportID: next.ImportID,
			ManifestSHA256: next.ManifestSHA256, ExpectedPlanVersion: &next.ExpectedPlanVersion,
		})
		if err != nil || latest.PlanVersion != 2 {
			t.Fatalf("peer did not publish the second version: %+v (%v)", latest, err)
		}
	})

	// when
	body := postPlanControl(t, faulted, "/openspec/import/apply", apply, http.StatusOK, preview.ImportID)

	// then
	var recovered PlanImportResult
	if err := json.Unmarshal([]byte(body), &recovered); err != nil || !reflect.DeepEqual(recovered, original) {
		t.Fatalf("expected the original publication response: %+v (%v)", recovered, err)
	}
	doc, err := peer.GetDocument(ctx, owner, DocumentRef{DocumentScope: DocumentScope{Project: input.Project, Change: input.Change}, Name: "design.md"})
	if err != nil || doc.Version != 2 || string(doc.Content) != input.Files["design.md"] {
		t.Fatalf("the latest published document changed during recovery: %+v (%v)", doc, err)
	}
	events, err := peer.Events(ctx, owner, input.Project, 0)
	if err != nil {
		t.Fatal(err)
	}
	publications := 0
	for _, event := range events.Items {
		if event.Kind == "plan_imported" {
			publications++
		}
	}
	if publications != 2 || len(recovered.Tasks) != 1 || len(latest.Tasks) != 1 || recovered.Tasks[0].ID != latest.Tasks[0].ID {
		t.Fatalf("expected two publications and one task identity: %d events", publications)
	}
	changed := apply
	changed.ExpectedPlanVersion = &latest.PlanVersion
	postPlanControl(t, peer, "/openspec/import/apply", changed, http.StatusConflict, "CONFLICT")
	pending, err := peer.PlanImportConflicts(ctx, owner, PlanImportHistoryInput{Project: input.Project, Change: input.Change})
	if err != nil || len(pending) != 0 {
		t.Fatalf("altered publication replay entered the OpenSpec review queue: %+v (%v)", pending, err)
	}
}

func TestPlanPublication_ReplaysCommittedResultWhenRequestIsCanceled(t *testing.T) {
	// given
	ctx := t.Context()
	writer, peer, loseCommitReply, owner := openProjectEnrollmentReceiptFixture(t)
	input := inlinePreviewFixture(t, writer, owner, "publication-cancellation")
	preview, err := writer.PreviewPlanBundle(ctx, owner, input)
	if err != nil {
		t.Fatal(err)
	}
	apply := ApplyPlanBundleInput{Project: input.Project, Change: input.Change, ImportID: preview.ImportID,
		ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion}
	requestCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// when
	unknown, err := loseCommitReply(cancel).ApplyPlanBundle(requestCtx, owner, apply)

	// then
	if PublicFault(err).Code != "COMMIT_UNKNOWN" || requestCtx.Err() == nil || unknown.ImportID != "" {
		t.Fatalf("canceled publication returned an unconfirmed result: %+v (%v)", unknown, err)
	}
	replay, err := peer.ApplyPlanBundle(ctx, owner, apply)
	if err != nil || replay.ImportID != preview.ImportID || replay.PlanVersion != 1 {
		t.Fatalf("fresh request did not read the committed publication: %+v (%v)", replay, err)
	}
}
