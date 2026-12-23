// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/projectstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoBusinessReportActorSnapshot(t *testing.T) {
	var mu sync.Mutex
	observe := false
	reads := map[string]string{}
	ctx, runs := testRepo(t, &event.CommandMonitor{Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
		mu.Lock()
		defer mu.Unlock()
		if observe && cmd.CommandName == "find" {
			name := cmd.Command.Lookup("find").StringValue()
			if cmd.Command.Lookup("autocommit").Type == 0 {
				t.Errorf("read outside report snapshot: %s", name)
			}
			reads[name] = cmd.Command.Lookup("lsid").String() + cmd.Command.Lookup("txnNumber").String()
		}
	}})
	stores, _, err := OpenExecutionStores(ctx, runs.db, nil)
	if err != nil {
		t.Fatal(err)
	}
	account := func(name string) domain.User {
		t.Helper()
		user, err := stores.Accounts.RefreshIdentity(domain.User{LoginName: name})
		if err != nil {
			t.Fatal(err)
		}
		return user
	}
	user, owner, admin := account("report-viewer"), account("report-owner"), account("report-admin")
	if err := stores.Accounts.SetUserPlatformRole(admin.ID, domain.PlatformRoleAdmin); err != nil {
		t.Fatal(err)
	}
	for _, d := range []domain.BusinessDomain{
		{ID: "visible", Name: "Visible", Active: true, ViewerIDs: []int64{user.ID}},
		{ID: "hidden", Name: "Hidden", Active: true, ManagerIDs: []int64{owner.ID}},
		{ID: "empty", Name: "Empty", Active: true, ManagerIDs: []int64{user.ID}},
	} {
		if err := stores.BusinessDomains.PutBusinessDomain(d, nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range []struct {
		id, businessDomain string
		owner              int64
	}{
		{"a-visible", "visible", owner.ID}, {"b-hidden", "hidden", user.ID},
		{"c-owned", "", user.ID}, {"d-private", "", owner.ID}, {"e-archived", "visible", owner.ID},
	} {
		if err := stores.Projects.PutProject(domain.Project{ID: p.id, Name: p.id, OwnerID: p.owner}); err != nil {
			t.Fatal(err)
		}
		if p.businessDomain != "" {
			if err := stores.Projects.SetProjectBusinessDomain(p.id, "", p.businessDomain, p.owner, "initial", true); err != nil {
				t.Fatal(err)
			}
		}
		run := fixtureRun(p.id, "run-"+p.id)
		run.Usage.TotalTokens = 10
		if err := runs.insertRun(ctx, run, ""); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC()
	if err := stores.Projects.SetProjectArchived("e-archived", &now, owner.ID); err != nil {
		t.Fatal(err)
	}
	viewer := projectstore.BusinessReportActor{UserID: user.ID, LoginName: user.LoginName}
	operator := projectstore.BusinessReportActor{UserID: admin.ID, LoginName: admin.LoginName}
	filter := domain.AnalyticsFilter{Grain: "day", TimeZone: "UTC"}
	read := func(selection string, actor projectstore.BusinessReportActor, ids ...string) domain.BusinessDomainReport {
		t.Helper()
		in, err := stores.Deliveries.BusinessReportInput(ctx, selection, filter, actor)
		if err != nil || !slices.Equal(in.Filter.ProjectIDs, ids) || in.Filter.ProjectIDs == nil || in.External == nil {
			t.Fatalf("%q scope %v, want %v: %v", selection, in.Filter.ProjectIDs, ids, err)
		}
		var report domain.BusinessDomainReport
		if err := in.PopulateDelivery(&report); err != nil {
			t.Fatal(err)
		}
		if report.Summary.TotalTokens != int64(10*len(ids)) || len(report.Projects) != len(ids) {
			t.Fatalf("%q report outside selected projects: %+v", selection, report)
		}
		return report
	}
	mu.Lock()
	observe = true
	mu.Unlock()
	read("", viewer, "a-visible", "c-owned")
	mu.Lock()
	observe = false
	for _, collection := range []string{accountEntries, businessDomainEntries, projectEntries, issueEntries, runSnapshots, insightExecutions} {
		if reads[collection] == "" || reads[collection] != reads[accountEntries] {
			t.Errorf("%s was not read in the actor snapshot: %v", collection, reads)
		}
	}
	mu.Unlock()
	read("unclassified", viewer, "c-owned")
	read("visible", viewer, "a-visible")
	read("empty", viewer)
	read("all", operator, "a-visible", "b-hidden", "c-owned", "d-private")
	read("unclassified", operator, "c-owned", "d-private")
	deny := func(selection string, actor projectstore.BusinessReportActor, kind apperr.Kind) {
		t.Helper()
		in, err := stores.Deliveries.BusinessReportInput(ctx, selection, filter, actor)
		mustMongoProjectError(t, err, kind)
		if in.Filter.ProjectIDs != nil || in.Projects != nil || in.External != nil {
			t.Fatalf("%q returned partial scope after denial: %+v", selection, in)
		}
	}
	deny("hidden", viewer, apperr.Forbidden)
	deny("absent", viewer, apperr.NotFound)
	deny("all", projectstore.BusinessReportActor{UserID: user.ID, LoginName: owner.LoginName, AllowlistedAdmin: true}, apperr.Forbidden)
	visible, err := stores.BusinessDomains.BusinessDomain("visible")
	if err != nil {
		t.Fatal(err)
	}
	visible.ViewerIDs = nil
	if err := stores.BusinessDomains.PutBusinessDomain(visible, &visible.UpdatedAt); err != nil {
		t.Fatal(err)
	}
	deny("visible", viewer, apperr.Forbidden)
	read("all", viewer, "c-owned")
	if err := stores.Accounts.SetUserPlatformRole(admin.ID, ""); err != nil {
		t.Fatal(err)
	}
	read("all", operator)
	deny("hidden", operator, apperr.Forbidden)
	filter.ProjectIDs = []string{"b-hidden"}
	deny("all", viewer, apperr.Invalid)
}

func TestMongoBusinessReportMigrationArchiveScope(t *testing.T) {
	var reading atomic.Bool
	ctx, runs := testRepo(t, &event.CommandMonitor{Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
		if !reading.Load() {
			return
		}
		switch cmd.CommandName {
		case "insert", "update", "delete", "findAndModify", "bulkWrite":
			t.Errorf("unexpected command in read-only migration report: %s", cmd.CommandName)
		}
	}})
	db := runs.db
	stores, _, err := OpenExecutionStores(ctx, db, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, journalDB := testDatabase(t, nil)
	if err := journalDB.CreateCollection(ctx, mysqlMongoJournal); err != nil {
		t.Fatal(err)
	}
	target := mongoMigrationTarget{execution: db, journal: db.Client().Database(journalDB.Name()).Collection(mysqlMongoJournal), catalogVersion: schemaVersion}
	source := newMySQLMongoIssueDispatchSnapshot(t)
	projectID := source.Project.ID
	const mrOnlyIssueID = "mr-history-without-dispatch-anchor"
	const rosterOnlyIssueID = "roster-without-mr-or-dispatch"
	// A project can have linked MR rows for an Issue that was not in the
	// dispatch archive. Stage that evidence without inventing a dispatch row.
	mrSourceCell := struct {
		ProjectID    string
		IssueID      string
		MRProject    string
		MRIID        int64
		URL          sql.NullString
		State        sql.NullString
		TargetBranch sql.NullString
		RegisteredBy sql.NullInt64
		MergedAt     sql.NullTime
		CheckedAt    sql.NullTime
		CreatedAt    sql.NullTime
		UpdatedAt    sql.NullTime
	}{ProjectID: projectID, IssueID: mrOnlyIssueID, MRProject: "forge/project", MRIID: 9,
		State: sql.NullString{String: "opened", Valid: true}}
	mrPayload, err := json.Marshal([]any{mrSourceCell})
	if err != nil {
		t.Fatal(err)
	}
	coverage, err := json.Marshal([]any{executionstorage.MySQLMongoMRHistoryVersion, "source-project-issue-linked-mr-state", 1})
	if err != nil {
		t.Fatal(err)
	}
	source.ProofRows = append(source.ProofRows,
		executionstorage.MySQLMongoProofRow{Kind: "mr_history_observation", ID: "13:forge/project:9", Encoded: mrPayload},
		executionstorage.MySQLMongoProofRow{Kind: "mr_history_coverage", ID: projectID, Encoded: coverage},
	)
	source.Plan.MRHistoryVersion = executionstorage.MySQLMongoMRHistoryVersion
	source.Plan.Counts.MRHistoryRows = 1
	ids := []string{source.IssueDispatchAnchors[0].ID, mrOnlyIssueID, rosterOnlyIssueID}
	slices.Sort(ids)
	projectCell, err := json.Marshal([]string{projectID})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		source.ProofRows = append(source.ProofRows, executionstorage.MySQLMongoProofRow{Kind: "issue_roster_address", ID: id, Encoded: projectCell})
	}
	rosterCoverage, err := json.Marshal([]any{executionstorage.MySQLMongoIssueRosterVersion, "source-project-current-issue-addresses", len(ids)})
	if err != nil {
		t.Fatal(err)
	}
	source.ProofRows = append(source.ProofRows, executionstorage.MySQLMongoProofRow{Kind: "issue_roster_coverage", ID: projectID, Encoded: rosterCoverage})
	source.Plan.IssueRosterVersion = executionstorage.MySQLMongoIssueRosterVersion
	source.Plan.Counts.IssueRosterRows = len(ids)
	source.Plan.SourceSHA256, err = executionstorage.HashMySQLMongoProjectRowsForVersion(source.Plan.Version, source.ProofRows)
	if err != nil {
		t.Fatal(err)
	}

	const nativeID = "project-native"
	if err := stores.Projects.PutProject(domain.Project{ID: projectID, Name: "Imported project"}); err != nil {
		t.Fatal(err)
	}
	anchor := source.IssueDispatchAnchors[0]
	if _, err := db.Collection(issueEntries).InsertOne(ctx, issueDoc{ID: anchor.ID, ProjectID: projectID, Number: 7, Payload: anchor.Payload}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Collection(issueCounters).InsertOne(ctx, bson.M{"_id": projectID, "value": 7}); err != nil {
		t.Fatal(err)
	}
	native, err := projectMySQLMongoSnapshot(source)
	if err != nil {
		t.Fatal(err)
	}
	migration := MySQLMongoProjectMigration{BatchID: "report-provenance", ProjectID: projectID, SourceSHA256: source.Plan.SourceSHA256}
	receipt, err := transaction(ctx, db.Client(), func(ctx context.Context) (MySQLMongoProjectReceipt, error) {
		return insertMySQLMongoProject(ctx, target, migration, source, native, func(context.Context) error { return nil })
	})
	if err != nil {
		t.Fatal(err)
	}
	checksum, err := hashMySQLMongoReport(receipt)
	if err != nil {
		t.Fatal(err)
	}
	handoff := MySQLMongoHandoffIntent{Stage: migration, VerifiedStageSHA256: checksum}
	verify := func() (mysqlMongoVerifiedStage, error) {
		return transaction(ctx, db.Client(), func(ctx context.Context) (mysqlMongoVerifiedStage, error) {
			return verifyMySQLMongoHandoffStage(ctx, target, handoff, false)
		})
	}
	stage, err := verify()
	if err != nil || stage.MySQLMongoProjectReceipt != receipt {
		t.Fatalf("read verified stage for report: %+v %v", stage.MySQLMongoProjectReceipt, err)
	}
	stores.Deliveries.reportArchive = stage.businessReportArchive()
	if len(stage.proof.history.MR) != 1 || stage.proof.history.MR[0].IssueID != mrOnlyIssueID ||
		stage.proof.history.MR[0].ProjectID != projectID || !slices.Equal(stage.proof.history.IssueIDs, ids) {
		t.Fatalf("stage dropped the verified original addresses: %+v", stage.proof.history)
	}

	viewer, err := stores.Accounts.RefreshIdentity(domain.User{LoginName: "migration-report-viewer"})
	if err != nil {
		t.Fatal(err)
	}
	admin, err := stores.Accounts.RefreshIdentity(domain.User{LoginName: "migration-report-admin"})
	if err != nil {
		t.Fatal(err)
	}
	if err := stores.Accounts.SetUserPlatformRole(admin.ID, domain.PlatformRoleAdmin); err != nil {
		t.Fatal(err)
	}
	for _, d := range []domain.BusinessDomain{
		{ID: "imported", Name: "Imported", Active: true},
		{ID: "native", Name: "Native", Active: true, ViewerIDs: []int64{viewer.ID}},
		{ID: "empty", Name: "Empty", Active: true, ViewerIDs: []int64{viewer.ID}},
	} {
		if err := stores.BusinessDomains.PutBusinessDomain(d, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := stores.Projects.PutProject(domain.Project{ID: nativeID, Name: "Native project", OwnerID: admin.ID}); err != nil {
		t.Fatal(err)
	}
	moveProject := func(project, previous, next string) {
		t.Helper()
		if err := stores.Projects.SetProjectBusinessDomain(project, previous, next, admin.ID, "fixture assignment", false); err != nil {
			t.Fatal(err)
		}
	}
	moveProject(projectID, "", "imported")
	moveProject(nativeID, "", "native")
	run := fixtureRun(nativeID, "native-run")
	run.Usage.TotalTokens = 12
	if err := runs.insertRun(ctx, run, ""); err != nil {
		t.Fatal(err)
	}
	readOnly := projectstore.BusinessReportActor{UserID: viewer.ID, LoginName: viewer.LoginName}
	operator := projectstore.BusinessReportActor{UserID: admin.ID, LoginName: admin.LoginName}
	report := func(selection string, actor projectstore.BusinessReportActor) (domain.BusinessDomainReport, error) {
		reading.Store(true)
		defer reading.Store(false)
		return stores.Deliveries.BusinessDomainReport(ctx, selection, domain.AnalyticsFilter{Grain: "day", TimeZone: "UTC"}, actor)
	}
	nativeOnly := func(selection string, actor projectstore.BusinessReportActor) {
		t.Helper()
		result, err := report(selection, actor)
		if err != nil || len(result.Projects) != 1 || result.Summary.TotalTokens != 12 {
			t.Fatalf("native report %q did not preserve scoped usage: %+v %v", selection, result, err)
		}
	}
	unavailable := func(selection string, actor projectstore.BusinessReportActor) {
		t.Helper()
		result, err := report(selection, actor)
		got, ok := apperr.As(err)
		if !ok || got.Kind != apperr.Unavailable || got.Fields["code"] != "business_report_history_unavailable" || !result.GeneratedAt.IsZero() {
			t.Fatalf("report %q published incomplete migration history: %+v %v", selection, result, err)
		}
	}
	nativeOnly("  native  ", readOnly)
	nativeOnly("all", readOnly)
	nativeOnly("native", operator)
	unavailable("imported", operator)
	unavailable("all", operator)
	_, err = report("imported", readOnly)
	mustMongoProjectError(t, err, apperr.Forbidden)
	if empty, err := report("empty", readOnly); err != nil || len(empty.Projects) != 0 {
		t.Fatalf("empty authorized scope unexpectedly unavailable: %+v %v", empty, err)
	}

	moveProject(projectID, "imported", "native")
	unavailable("native", readOnly)
	moveProject(projectID, "native", "imported")

	// Materialize the previously uncopied Issue at its source address and move
	// it by the supported mutation. Native report access to the destination
	// does not make its original ledger a native observation.
	if err := stores.Issues.PutIssue(domain.Issue{ID: mrOnlyIssueID, ProjectID: projectID, Title: "Issue linked only by the archive"}); err != nil {
		t.Fatal(err)
	}
	if _, err := stores.Issues.PatchIssue(mrOnlyIssueID, func(issue *domain.Issue) error {
		issue.ProjectID = nativeID
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	unavailable("native", readOnly)
	if _, err := stores.Issues.PatchIssue(mrOnlyIssueID, func(issue *domain.Issue) error {
		issue.ProjectID = projectID
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	nativeOnly("native", readOnly)

	if err := stores.Issues.PutIssue(domain.Issue{ID: rosterOnlyIssueID, ProjectID: projectID, Title: "Issue without MR or dispatch"}); err != nil {
		t.Fatal(err)
	}
	if _, err := stores.Issues.PatchIssue(rosterOnlyIssueID, func(issue *domain.Issue) error {
		issue.ProjectID = nativeID
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	unavailable("native", readOnly)
	if _, err := stores.Issues.PatchIssue(rosterOnlyIssueID, func(issue *domain.Issue) error {
		issue.ProjectID = projectID
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	nativeOnly("native", readOnly)

	// This is a supported Issue edit. Current business-domain membership
	// grants access to the moved Issue, but cannot establish its missing ledger.
	if _, err := stores.Issues.PatchIssue(anchor.ID, func(issue *domain.Issue) error {
		issue.ProjectID = nativeID
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	unavailable("native", readOnly)
	unavailable("all", readOnly)

	assertUnverified := func() {
		t.Helper()
		stage, err := verify()
		if err == nil || stage.ProjectID != "" {
			t.Fatalf("unverified journal supplied a report address: %+v %v", stage.MySQLMongoProjectReceipt, err)
		}
	}
	if _, err := target.journal.UpdateOne(ctx, idFilter(mysqlMongoReceiptID), bson.M{"$set": bson.M{"project_id": nativeID}}); err != nil {
		t.Fatal(err)
	}
	assertUnverified()
	if _, err := target.journal.DeleteOne(ctx, idFilter(mysqlMongoReceiptID)); err != nil {
		t.Fatal(err)
	}
	assertUnverified()
	if _, err := target.journal.InsertOne(ctx, mysqlMongoJournalReceipt{ID: mysqlMongoReceiptID, MySQLMongoProjectReceipt: receipt}); err != nil {
		t.Fatal(err)
	}
	if _, err := target.journal.DeleteOne(ctx, bson.M{"kind": "issue_dispatch_anchor"}); err != nil {
		t.Fatal(err)
	}
	assertUnverified()
}

func TestMongoBusinessReportLegacyIssueScopeProof(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	journal := db.Collection(mysqlMongoJournal)
	const projectID = "legacy-project"
	rows := []executionstorage.MySQLMongoProofRow{
		{Kind: "run", ID: "root", Encoded: []byte(`["root"]`)},
		{Kind: "dispatch", ID: "dispatch", Encoded: []byte(`["dispatch"]`)},
		{Kind: "issue_scope", ID: "linked-original", Encoded: []byte(`["legacy-project"]`)},
	}
	version := executionstorage.MySQLMongoProjectExportVersion
	digest, err := executionstorage.HashMySQLMongoProjectRowsForVersion(version, rows)
	if err != nil {
		t.Fatal(err)
	}
	receipt := MySQLMongoProjectReceipt{
		Version: version, OriginalRunID: "root", DispatchCount: 1, ProofRowCount: len(rows),
		MySQLMongoProjectMigration: MySQLMongoProjectMigration{ProjectID: projectID, SourceSHA256: digest},
	}
	for i, row := range rows {
		if _, err := journal.InsertOne(ctx, mysqlMongoJournalProof{Index: int64(i), Kind: row.Kind, SourceID: row.ID, Data: row.Encoded}); err != nil {
			t.Fatal(err)
		}
	}
	proof, err := readMySQLMongoProof(ctx, journal, receipt)
	if err != nil || proof.originalIssueID != "linked-original" {
		t.Fatalf("verified legacy original Issue address: %q %v", proof.originalIssueID, err)
	}

	if _, err := journal.UpdateOne(ctx, idFilter(int64(2)), bson.M{"$set": bson.M{"data": []byte(`["other-project"]`)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := readMySQLMongoProof(ctx, journal, receipt); err == nil || !strings.Contains(err.Error(), "invalid original Issue scope") {
		t.Fatalf("accepted a legacy Issue address from another project: %v", err)
	}
}
