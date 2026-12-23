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
	repository, err := repositories.SaveRepository(ctx, domain.Repository{ID: "tracker-fixture-repository", ProjectID: f.project.ID,
		Name: "Tracker fixture", CloneURL: "https://" + host + "/" + repositoryPath + ".git", Provider: domain.RepositoryProviderHTTPS,
		DefaultBranch: "main"}, domain.Repository{}, repositorystore.Actor{UserID: f.owner})
	if err != nil {
		t.Fatal(err)
	}
	input := settleNativeMRFixtureRun(t, f, repository, leftBlobs, rightBlobs, reviewURL)
	poll, err := left.PrepareNativeMRPoll(ctx, input)
	if err != nil {
		logNativeMRFailureStage(t, err)
		t.Fatal(err)
	}
	mergedAt := time.Now().UTC()
	if err := left.RecordNativeMRObservation(ctx, poll, poll.Remote(), poll.Claim().WorkBranch,
		deliverystore.MRObservation{State: "merged", Target: "main", CheckedAt: mergedAt, MergedAt: mergedAt}); err != nil {
		t.Fatal(err)
	}
	if left.TrackerWitnessAvailable() {
		t.Fatal("predecessor catalog advertised Tracker evidence")
	}
	installed, err := ApplyNativeMRTrackerCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, installed, 38, err)
	if !slices.Equal(installed.History[:base.Version], base.History) {
		t.Fatal("Tracker release changed a preceding MR audit")
	}
	primary, poller, _, _, _ := openCurrent()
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
	owner := projectstore.BusinessReportActor{UserID: f.owner, LoginName: "fixed-admission-owner"}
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
			request.URL.EscapedPath() != "/api/v4/projects/native-mr%2Fprivate/merge_requests/34" || request.Header.Get("PRIVATE-TOKEN") != secret.Token {
			t.Error("direct provider request did not use the original authorized credential and exact MR")
			return nil, errors.New("unexpected fixture request")
		}
		body := fmt.Sprintf(`{"source_project_id":%d,"target_project_id":%d,"iid":34,"state":"merged","source_branch":%q,"target_branch":"main","merged_at":%q}`,
			providerID, providerID, poll.Claim().WorkBranch, mergedAt.Format(time.RFC3339Nano))
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
	}))
	next := func(expected int) []NativeMRPoll {
		t.Helper()
		cursor := NativeMRDiscoveryCursor{bucket: nativeMRCandidateBucket(input.RunID)}
		polls, err := trackerStore.NextPolls(ctx, &cursor, time.Now().UTC().Add(-NativeMRObservationRefreshAge))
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
	next(0)
	wrongActor := projectstore.BusinessReportActor{UserID: f.actor, LoginName: owner.LoginName}
	if result, err := trackerStore.ReadEvidence(ctx, "unclassified", wrongActor, input); !errors.Is(err, errBusinessReportDenied) || result != (NativeMRTrackerEvidence{}) {
		t.Fatalf("mismatched report actor gained Tracker evidence: %v", err)
	}
	providerID = 18
	current, err = poller.PrepareNativeMRPoll(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	if err := trackerStore.Record(ctx, current, observe(current)); !errors.Is(err, errNativeMRTrackerUnavailable) {
		t.Fatalf("a replacement provider repository inherited the frozen Run receipt: %v", err)
	}
	if err := hosts.DeletePlatformGitHTTPSHost(ctx, host, policy.Revision); err != nil {
		t.Fatal(err)
	}
	expectUnavailable()
}

type nativeMRFixtureTransport func(*http.Request) (*http.Response, error)

func (f nativeMRFixtureTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}
