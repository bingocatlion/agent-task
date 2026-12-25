// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/credcrypt"
	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/gitcredentialstore"
	"agentflow/internal/projectstore"
	"agentflow/internal/repositorystore"
	"agentflow/internal/tracker"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionNativeMRTrackerBindsLiveProviderAuthority(t *testing.T) {
	replication := 1
	if os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_REPORT_RF3") == "1" {
		replication = 3
	}
	f := testScyllaIssueDispatchesWithReplication(t, false, replication)
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()
	f.ctx = ctx
	session, peer := f.first.runs.session, f.peer.runs.session
	keyspace := strings.Trim(strings.TrimSuffix(f.first.runs.table, "."+runCommandTable), `"`)
	for _, apply := range []func(context.Context, *gocql.Session, string) (executionstorage.Audit, error){
		ApplyBusinessDomainCatalog, ApplyBusinessDomainAssignmentCatalog, ApplyBusinessReportProjectCatalog, ApplyBusinessReportIssueCatalog,
		ApplyInsightSourcesCatalog, ApplyInsightExecutionWriteCatalog, ApplyInsightSourceHistoryCatalog, ApplyInsightProjectHistoryCatalog,
		ApplyInsightManagementCatalog, ApplyNativeMRObservationsCatalog, ApplyNativeMRDiscoveryCatalog, ApplyBusinessReportRunCatalog,
	} {
		if _, err := apply(ctx, session, keyspace); err != nil {
			t.Fatal(err)
		}
	}
	base, err := AuditCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, base, 37, err)
	openCurrent := func() (*NativeMRObservationsRepo, *NativeMRObservationsRepo, *RepositoriesRepo, *ArtifactsRepo, *ArtifactsRepo) {
		t.Helper()
		old := f.left
		runs, err := OpenRunsRepo(ctx, session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		f.first, err = OpenFixedAdmissionCoordinator(ctx, session, keyspace, runs, f.first.runners)
		if err != nil {
			t.Fatal(err)
		}
		f.left, err = NewIssueDispatches(openBusinessReportIssueFixture(t, ctx, session, keyspace), f.first, old.tasks, nil)
		if err != nil {
			t.Fatal(err)
		}
		f.right.issues = openBusinessReportIssueFixture(t, ctx, peer, keyspace)
		return nativeMRFixtureRepos(t, f, keyspace)
	}
	left, _, repositories, leftBlobs, rightBlobs := openCurrent()
	const host, repositoryPath = "mr-authority.example.invalid", "native-mr/private"
	const reviewURL = "https://" + host + "/" + repositoryPath + "/-/merge_requests/34"
	const secondReviewURL = "https://" + host + "/" + repositoryPath + "/-/merge_requests/35"
	repository, err := repositories.SaveRepository(ctx, domain.Repository{ID: "tracker-fixture-repository", ProjectID: f.project.ID,
		Name: "Tracker fixture", CloneURL: "https://" + host + "/" + repositoryPath + ".git", Provider: domain.RepositoryProviderHTTPS,
		DefaultBranch: "main"}, domain.Repository{}, repositorystore.Actor{UserID: f.owner})
	if err != nil {
		t.Fatal(err)
	}
	input := settleNativeMRFixtureRun(t, f, repository, leftBlobs, rightBlobs, reviewURL)
	secondDispatch, secondDraft := prepareNativeMRFixtureDispatch(t, f, repository, "native-mr-second-issue", "native-mr-second-attempt")
	secondDraft.Repository.WorkBranch = "tracker-fixture-second-work"
	secondDraft.Repositories[0] = secondDraft.Repository
	secondInput := settleNativeMRFixtureDraft(t, f, secondDispatch, secondDraft, leftBlobs, rightBlobs, secondReviewURL)
	poll, err := left.PrepareNativeMRPoll(ctx, input)
	if err != nil {
		logNativeMRFailureStage(t, err)
		t.Fatal(err)
	}
	mergedAt := time.Now().UTC()
	secondLegacy, err := left.PrepareNativeMRPoll(ctx, secondInput)
	if err != nil {
		logNativeMRFailureStage(t, err)
		t.Fatal(err)
	}
	for _, legacy := range []NativeMRPoll{poll, secondLegacy} {
		if err := left.RecordNativeMRObservation(ctx, legacy, legacy.Remote(), legacy.Claim().WorkBranch,
			deliverystore.MRObservation{State: "merged", Target: "main", CheckedAt: mergedAt, MergedAt: mergedAt}); err != nil {
			t.Fatal(err)
		}
	}
	if left.TrackerWitnessAvailable() {
		t.Fatal("predecessor catalog advertised Tracker evidence")
	}
	owner := projectstore.BusinessReportActor{UserID: f.owner, LoginName: "fixed-admission-owner"}
	openReport := func(ledger *NativeMRObservationsRepo) (*BusinessReportExecutionEvidenceRepo, error) {
		t.Helper()
		catalog, err := OpenBusinessReportRunCatalogRepo(ctx, session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		mrs, err := NewBusinessNativeMREvidenceRepo(ledger)
		if err != nil {
			t.Fatal(err)
		}
		history, err := NewInsightProjectHistoryRepo(openInsightWriteFixture(t, ctx, session, keyspace), catalog.scopes)
		if err != nil {
			t.Fatal(err)
		}
		insights, err := NewBusinessInsightEvidenceRepo(history)
		if err != nil {
			t.Fatal(err)
		}
		return NewBusinessReportExecutionEvidenceRepo(catalog, mrs, insights)
	}
	filter := domain.AnalyticsFilter{From: mergedAt.Add(-time.Hour), To: mergedAt.Add(time.Hour)}
	legacyReport, err := openReport(left)
	if err != nil {
		t.Fatal(err)
	}
	if previous, err := legacyReport.ReadBusinessReportExecutionEvidence(ctx, "unclassified", filter, owner); err != nil ||
		len(previous.Delivery.States) != 2 || previous.TrackerEvidence != nil {
		logNativeMRFailureStage(t, err)
		t.Fatalf("older catalog changed its primary MR reporting contract: %v", err)
	}
	if domains, report, err := OpenBusinessDomainHTTPStorage(ctx, session, keyspace, f.left.issues.projects, f.left, repositories, leftBlobs); err != nil || domains != nil || report != nil {
		t.Fatalf("predecessor catalog advertised the business domain routes: %v", err)
	}
	installed, err := ApplyNativeMRTrackerCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, installed, 38, err)
	if !slices.Equal(installed.History[:base.Version], base.History) {
		t.Fatal("Tracker release changed a preceding MR audit")
	}
	primary, poller, repositories, leftBlobs, _ := openCurrent()
	if _, err := openReport(left); !errors.Is(err, errBusinessReportEvidenceUnavailable) {
		t.Fatalf("a stale predecessor MR reader could bypass the audited Tracker requirement: %v", err)
	}
	combined, err := openReport(primary)
	if err != nil {
		t.Fatal(err)
	}
	domains, publicReport, err := OpenBusinessDomainHTTPStorage(ctx, session, keyspace, f.left.issues.projects, f.left, repositories, leftBlobs)
	if err != nil || domains == nil || publicReport == nil {
		t.Fatalf("current catalog failed to open the business domain HTTP stores: %v", err)
	}
	readReport := func() (BusinessReportExecutionEvidence, error) {
		return combined.ReadBusinessReportExecutionEvidence(ctx, "unclassified", filter, owner)
	}
	expectReportUnavailable := func() {
		t.Helper()
		result, err := readReport()
		if !errors.Is(err, errBusinessReportEvidenceUnavailable) || !errors.Is(err, errNativeMRTrackerUnavailable) ||
			result.TrackerEvidence != nil || result.Delivery.States != nil || result.Delivery.Runs != nil || result.External != nil {
			logNativeMRFailureStage(t, err)
			t.Fatalf("incomplete Tracker authority released part of the combined scope: %v", err)
		}
		if aggregate, err := publicReport.BusinessDomainReport(ctx, "unclassified", filter, owner); !errors.Is(err, errNativeMRTrackerUnavailable) ||
			!aggregate.GeneratedAt.IsZero() || len(aggregate.Projects) != 0 {
			t.Fatalf("incomplete Tracker authority exposed an aggregate: %v", err)
		}
	}
	expectReportUnavailable()
	keyring, err := credcrypt.Parse("fixture:MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=")
	if err != nil {
		t.Fatal(err)
	}
	hosts, err := OpenGitHTTPSRepo(ctx, peer, keyspace, f.right.issues.accounts, keyring)
	if err != nil {
		t.Fatal(err)
	}
	const platform = domain.GitPlatformGitLab
	policy := gitcredentialstore.HTTPSHost{Host: host, Platform: platform, Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.40")}}
	if err := hosts.CreatePlatformGitHTTPSHost(ctx, &policy); err != nil {
		t.Fatal(err)
	}
	secret := domain.GitHTTPCredentialSecret{GitHTTPCredential: domain.GitHTTPCredential{Host: host, Name: "Tracker authorized source", Platform: platform},
		Token: "tracker-synthetic-first-credential"}
	if err := hosts.SaveGitHTTPCredential(ctx, f.actor, "", secret); err != nil {
		t.Fatal(err)
	}
	trackerStore, err := NewNativeMRTrackerRepo(keyspace, poller, hosts)
	if err != nil {
		t.Fatal(err)
	}
	readerHosts, err := OpenGitHTTPSRepo(ctx, session, keyspace, f.left.issues.accounts, keyring)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := NewNativeMRTrackerRepo(keyspace, primary, readerHosts)
	if err != nil {
		t.Fatal(err)
	}
	if legacy, err := primary.ReadNativeMRObservation(ctx, "unclassified", owner, input); err != nil || !legacy.MergedAt.Equal(mergedAt) {
		t.Fatalf("installing Tracker evidence discarded the predecessor MR receipt: %v", err)
	}
	read := func() (NativeMRTrackerEvidence, error) {
		return reader.ReadEvidence(ctx, "unclassified", owner, input)
	}
	expectUnavailable := func() {
		t.Helper()
		result, err := read()
		if !errors.Is(err, errNativeMRTrackerUnavailable) || result != (NativeMRTrackerEvidence{}) {
			logNativeMRFailureStage(t, err)
			t.Fatalf("unproved native observation became Tracker evidence: %v", err)
		}
	}
	expectUnavailable()
	providerID, calls := 17, 0
	provider := tracker.NewDirectMRService(nativeMRFixtureTransport(func(request *http.Request) (*http.Response, error) {
		calls++
		if request.Method != http.MethodGet || request.URL.Scheme != "https" || request.URL.Host != host ||
			request.Header.Get("PRIVATE-TOKEN") != secret.Token {
			t.Error("direct provider request did not use the original authorized credential and exact MR")
			return nil, errors.New("unexpected fixture request")
		}
		var iid int
		var branch string
		switch request.URL.EscapedPath() {
		case "/api/v4/projects/native-mr%2Fprivate/merge_requests/34":
			iid, branch = 34, poll.Claim().WorkBranch
		case "/api/v4/projects/native-mr%2Fprivate/merge_requests/35":
			iid, branch = 35, secondDraft.Repository.WorkBranch
		default:
			return nil, errors.New("unexpected fixture MR path")
		}
		body := fmt.Sprintf(`{"source_project_id":%d,"target_project_id":%d,"iid":%d,"state":"merged","source_branch":%q,"target_branch":"main","merged_at":%q}`,
			providerID, providerID, iid, branch, mergedAt.Format(time.RFC3339Nano))
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
	}))
	next := func(expected int) []NativeMRPoll {
		t.Helper()
		cursor := NativeMRDiscoveryCursor{bucket: nativeMRCandidateBucket(input.RunID)}
		polls, err := trackerStore.NextPolls(ctx, &cursor, time.Now().UTC().Add(-NativeMRObservationRefreshAge))
		polls = slices.DeleteFunc(polls, func(p NativeMRPoll) bool { return p.Claim().RunID != input.RunID })
		if err != nil || len(polls) != expected {
			logNativeMRFailureStage(t, err)
			t.Fatalf("unexpected native Tracker recovery candidates: %d %v", len(polls), err)
		}
		return polls
	}
	observe := func(poll NativeMRPoll) tracker.DirectMRObservation {
		t.Helper()
		observation, found, err := provider.ObserveDirectMR(ctx, hosts, poll.Claim())
		if err != nil || !found {
			t.Fatalf("owned, approved provider observation unavailable: %v", err)
		}
		return observation
	}
	poll = next(1)[0]
	observed := observe(poll)
	credentialID := artifactDigest([]byte(host))
	secret.Token = "tracker-synthetic-rotated-credential"
	if err := hosts.SaveGitHTTPCredential(ctx, f.actor, credentialID, secret); err != nil {
		t.Fatal(err)
	}
	if err := trackerStore.Record(ctx, poll, observed); !errors.Is(err, errNativeMRTrackerUnavailable) {
		t.Fatalf("in-flight credential rotation admitted Tracker evidence: %v", err)
	}
	expectUnavailable()
	current := next(1)[0]
	if err := trackerStore.Record(ctx, current, observe(current)); err != nil {
		t.Fatal(err)
	}
	proved, err := read()
	if err != nil || proved.ProjectID != input.ProjectID || proved.RunID != input.RunID || proved.RepositoryID != repository.ID ||
		proved.ProviderRepositoryID != 17 || proved.State.IssueID != input.IssueID || proved.State.MRURL != reviewURL ||
		!proved.State.MergedAt.Equal(mergedAt) || calls != 2 {
		t.Fatalf("Tracker evidence lost the original project, Run, repository, or provider outcome: %v", err)
	}
	expectReportUnavailable()
	refresh := func(input NativeMRRun) {
		t.Helper()
		poll, err := poller.PrepareNativeMRPoll(ctx, input)
		if err != nil {
			t.Fatal(err)
		}
		if err := trackerStore.Record(ctx, poll, observe(poll)); err != nil {
			t.Fatal(err)
		}
	}
	refresh(secondInput)
	assertFullReport := func() {
		t.Helper()
		full, err := readReport()
		if err != nil || len(full.TrackerEvidence) != 2 || len(full.Delivery.States) != 2 || len(full.Delivery.Refs) != 2 {
			logNativeMRFailureStage(t, err)
			t.Fatalf("complete project did not return two native Tracker observations: %v", err)
		}
		for _, run := range []NativeMRRun{input, secondInput} {
			if !slices.ContainsFunc(full.TrackerEvidence, func(proof NativeMRTrackerEvidence) bool {
				return proof.ProjectID == run.ProjectID && proof.RunID == run.RunID && proof.State.IssueID == run.IssueID &&
					proof.RepositoryID == repository.ID && proof.ProviderRepositoryID == 17 && proof.State.MergedAt.Equal(mergedAt)
			}) {
				t.Fatal("project Tracker evidence lost the exact Run, Issue or provider binding")
			}
		}
		aggregate, err := publicReport.BusinessDomainReport(ctx, "unclassified", filter, owner)
		if err != nil || aggregate.DeliveryMetrics.MergedMRs != 2 || aggregate.Delivery.TotalMRs != 2 ||
			len(aggregate.Projects) != 1 || aggregate.Projects[0].ProjectID != f.project.ID || aggregate.Projects[0].Runs != 2 {
			t.Fatalf("aggregate omitted the scoped Run or Tracker counts: %+v, %v", aggregate.Summary, err)
		}
		full.TrackerEvidence[0].RepositoryID = "different-repository"
		if aggregate, err := projectBusinessDomainReport(full, time.Now().UTC()); !errors.Is(err, errBusinessReportEvidenceUnavailable) ||
			!aggregate.GeneratedAt.IsZero() || len(aggregate.Projects) != 0 {
			t.Fatalf("inconsistent Tracker binding reached business aggregates: %v", err)
		}
	}
	assertFullReport()
	next(0)
	wrongActor := projectstore.BusinessReportActor{UserID: f.actor, LoginName: owner.LoginName}
	if result, err := trackerStore.ReadEvidence(ctx, "unclassified", wrongActor, input); !errors.Is(err, errBusinessReportDenied) || result != (NativeMRTrackerEvidence{}) {
		t.Fatalf("mismatched report actor gained Tracker evidence: %v", err)
	}
	if result, err := publicReport.BusinessDomainReport(ctx, "unclassified", filter, wrongActor); !errors.Is(err, errBusinessReportDenied) || len(result.Projects) != 0 {
		t.Fatalf("mismatched report actor gained business aggregates: %v", err)
	}
	providerID = 18
	current, err = poller.PrepareNativeMRPoll(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	if err := trackerStore.Record(ctx, current, observe(current)); !errors.Is(err, errNativeMRTrackerUnavailable) {
		t.Fatalf("a replacement provider repository inherited the frozen Run receipt: %v", err)
	}
	providerID = 17
	snapshot := func() businessReportExecutionRead {
		t.Helper()
		scope, err := combined.catalog.scopes.readScope(ctx, "unclassified", owner)
		if err != nil {
			t.Fatal(err)
		}
		before, err := combined.readScope(ctx, scope.scope, filter)
		if err != nil {
			t.Fatal(err)
		}
		return before
	}
	expectChanged := func(before businessReportExecutionRead) {
		t.Helper()
		if err := combined.revalidate(ctx, before); !errors.Is(err, errNativeMRTrackerUnavailable) {
			t.Fatalf("changed tracker authority survived the combined read bracket: %v", err)
		}
		expectReportUnavailable()
	}
	before := snapshot()
	secret.Token = "tracker-synthetic-next-credential"
	if err := hosts.SaveGitHTTPCredential(ctx, f.actor, credentialID, secret); err != nil {
		t.Fatal(err)
	}
	expectChanged(before)
	refresh(input)
	expectReportUnavailable()
	refresh(secondInput)
	assertFullReport()
	before = snapshot()
	second := secondLegacy.binding.Origin
	applyInsightRosterFixtureCAS(t, ctx, session, "DELETE FROM "+primary.trackerTable+" WHERE provider_project=? AND review_iid=? IF EXISTS",
		second.ProviderProject, int64(second.IID))
	expectChanged(before)
	refresh(secondInput)
	assertFullReport()
	before = snapshot()
	if err := hosts.DeletePlatformGitHTTPSHost(ctx, host, policy.Revision); err != nil {
		t.Fatal(err)
	}
	expectChanged(before)
	expectUnavailable()
}

type nativeMRFixtureTransport func(*http.Request) (*http.Response, error)

func (f nativeMRFixtureTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}
