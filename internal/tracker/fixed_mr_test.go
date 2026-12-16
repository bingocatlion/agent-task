// SPDX-License-Identifier: GPL-3.0-only

package tracker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
)

type fixedMRFixture struct {
	claim               deliverystore.PollClaim
	state, target       string
	mergedAt, checkedAt time.Time
}

func (f *fixedMRFixture) PendingMRPage(context.Context, time.Time, domain.MRDeliveryKey, int) ([]deliverystore.PollClaim, error) {
	return nil, nil
}
func (f *fixedMRFixture) DiscoverMRPage(context.Context, string, int) ([]deliverystore.PollClaim, string, error) {
	return []deliverystore.PollClaim{f.claim}, "", nil
}
func (f *fixedMRFixture) MRClaimAuthorized(_ context.Context, c deliverystore.PollClaim, remote string) (bool, error) {
	return c == f.claim && remote == "https://git.example.org/group/app", nil
}
func (f *fixedMRFixture) RecordMRPoll(_ context.Context, _ deliverystore.PollClaim, _, state, target string, merged, checked time.Time) error {
	f.state, f.target, f.mergedAt, f.checkedAt = state, target, merged, checked
	return nil
}
func (f *fixedMRFixture) MRHostCredential(_ context.Context, owner int64, host, platform string) (domain.GitHTTPCredentialSecret, bool, error) {
	return domain.GitHTTPCredentialSecret{GitHTTPCredential: domain.GitHTTPCredential{Host: host, Platform: platform}, Token: "fixture-only"}, owner == 42 && host == "git.example.org" && platform == domain.GitPlatformGitLab, nil
}
func (*fixedMRFixture) PlatformGitHTTPSAddresses(context.Context, string) ([]netip.Addr, error) {
	panic("fixture must not dial third-party hosts")
}

func TestFixedMRWorkerAuthorityAndShutdown(t *testing.T) {
	f := &fixedMRFixture{claim: deliverystore.PollClaim{ProjectID: "one", RepositoryID: "repo", RunID: "run", WorkBranch: "work/one", Row: domain.MRDeliveryState{IssueID: "issue", RegisteredBy: 42, MRProject: "gitlab:git.example.org/group/app", MRIID: 5, MRURL: "https://git.example.org/group/app/-/merge_requests/5"}}}
	entered := make(chan struct{})
	replies := make(chan string, 4)
	replies <- `{"source_project_id":18,"target_project_id":17,"iid":5,"state":"opened","source_branch":"work/one"}`
	replies <- `{"source_project_id":17,"target_project_id":17,"iid":6,"state":"opened","source_branch":"work/one"}`
	replies <- `{"source_project_id":17,"target_project_id":17,"iid":5,"state":"opened","source_branch":"work/two"}`
	replies <- `{"source_project_id":17,"target_project_id":17,"iid":5,"state":"merged","source_branch":"work/one","target_branch":"main","merged_at":"2026-11-01T10:00:00Z"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.EscapedPath() != "/projects/group%2Fapp/merge_requests/5" || r.Header.Get("PRIVATE-TOKEN") != "fixture-only" {
			t.Errorf("unexpected provider request %s", r.URL)
			w.WriteHeader(403)
			return
		}
		select {
		case reply := <-replies:
			_, _ = w.Write([]byte(reply))
		default:
			close(entered)
			<-r.Context().Done()
		}
	}))
	defer srv.Close()
	s := NewService()
	s.gitHostAPIBase = srv.URL
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := 0; i < 4; i++ {
		if err := s.pollFixedMRs(ctx, f, f); err != nil {
			t.Fatal(err)
		}
		if i < 3 && f.state != "" {
			t.Fatal("unrelated MR recorded")
		}
	}
	if f.state != "merged" || f.target != "main" || f.mergedAt.Format(time.RFC3339) != "2026-11-01T10:00:00Z" || f.checkedAt.IsZero() {
		t.Fatalf("observation %+v", f)
	}
	done := make(chan struct{})
	go func() { s.RunFixedMRPoll(ctx, f, f); close(done) }()
	select {
	case <-entered:
		cancel()
	case <-ctx.Done():
		t.Fatal("worker did not reach provider")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("worker did not join on cancellation")
	}
}
