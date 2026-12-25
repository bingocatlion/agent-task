// SPDX-License-Identifier: GPL-3.0-only

package tracker

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
)

type fixedMRFixture struct {
	check               deliverystore.MainlineCheck
	revisions           int
	revoke              bool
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
func (f *fixedMRFixture) MRHostRevision(context.Context, int64, string, string) (deliverystore.HostRevision, error) {
	f.revisions++
	if f.revoke && f.revisions > 1 {
		return deliverystore.HostRevision{}, nil
	}
	return deliverystore.HostRevision{Approval: "approved", CredentialNS: 123}, nil
}
func (f *fixedMRFixture) RecordMRObservation(_ context.Context, _ deliverystore.PollClaim, _ string, o deliverystore.MRObservation) error {
	f.check = o.Check
	state, target, merged, checked := o.State, o.Target, o.MergedAt, o.CheckedAt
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

func TestFixedMRGitLabMainline(t *testing.T) {
	source, merge, tip, parent := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40), strings.Repeat("d", 40)
	for _, tc := range []string{"ancestor", "nonancestor", "wrong source", "wrong merge", "wrong target", "wrong date", "squash", "fork", "different project", "different default", "wrong parent", "wrong commit", "fast forward", "moving tip", "invalid base", "revoked"} {
		t.Run(tc, func(t *testing.T) {
			i := deliverystore.Integration{Merge: deliverystore.MergeCoordinates{ProjectID: 17, SourceSHA: source, MergeSHA: merge}, Default: "main", Target: "develop"}
			merged := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
			f := &fixedMRFixture{revoke: tc == "revoked", claim: deliverystore.PollClaim{Integration: i, ProjectID: "one", RepositoryID: "repo", RunID: "run", WorkBranch: "work/one", Row: domain.MRDeliveryState{IssueID: "issue", RegisteredBy: 42, MRProject: "gitlab:git.example.org/group/app", MRIID: 5, MRURL: "https://git.example.org/group/app/-/merge_requests/5", State: "merged", TargetBranch: "develop", MergedAt: merged}}}
			tips := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("PRIVATE-TOKEN") != "fixture-only" {
					t.Error("missing configured credential")
					w.WriteHeader(403)
					return
				}
				switch r.URL.EscapedPath() {
				case "/projects/group%2Fapp/merge_requests/5":
					sha, commit, target, at, id := source, merge, "develop", merged, 17
					switch tc {
					case "wrong source":
						sha = parent
					case "wrong merge":
						commit = tip
					case "wrong target":
						target = "main"
					case "wrong date":
						at = merged.Add(time.Second)
					case "fork":
						id = 18
					}
					fmt.Fprintf(w, `{"source_project_id":%d,"target_project_id":17,"iid":5,"state":"merged","source_branch":"work/one","target_branch":%q,"merged_at":%q,"sha":%q,"merge_commit_sha":%q,"squash":%t}`, id, target, at.Format(time.RFC3339), sha, commit, tc == "squash")
				case "/projects/group%2Fapp":
					path, def := "group/app", "main"
					if tc == "different project" {
						path = "group/other"
					}
					if tc == "different default" {
						def = "release"
					}
					fmt.Fprintf(w, `{"id":17,"path_with_namespace":%q,"default_branch":%q}`, path, def)
				case "/projects/17/repository/commits/" + merge:
					commit, head := merge, source
					if tc == "wrong parent" {
						head = tip
					}
					if tc == "wrong commit" {
						commit = tip
					}
					if tc == "fast forward" {
						fmt.Fprintf(w, `{"id":%q,"parent_ids":[%q]}`, commit, head)
						return
					}
					fmt.Fprintf(w, `{"id":%q,"parent_ids":[%q,%q]}`, commit, parent, head)
				case "/projects/17/repository/branches/main":
					tips++
					ref := tip
					if tc == "moving tip" && tips > 1 {
						ref = parent
					}
					fmt.Fprintf(w, `{"name":"main","default":true,"commit":{"id":%q}}`, ref)
				case "/projects/17/repository/merge_base":
					refs := r.URL.Query()["refs[]"]
					if len(refs) != 2 || refs[0] != merge || refs[1] != tip {
						t.Errorf("unexpected refs %v", refs)
					}
					base := merge
					if tc == "nonancestor" {
						base = parent
					}
					if tc == "invalid base" {
						base = merge[:8]
					}
					fmt.Fprintf(w, `{"id":%q}`, base)
				default:
					t.Errorf("unexpected request %s", r.URL)
					w.WriteHeader(404)
				}
			}))
			defer srv.Close()
			s := NewService()
			s.gitHostAPIBase = srv.URL
			if err := s.pollFixedMRs(context.Background(), f, f); err != nil {
				t.Fatal(err)
			}
			if tc == "ancestor" || tc == "nonancestor" {
				if !f.check.Valid(i) || f.check.Tip != tip || (f.check.Base == merge) != (tc == "ancestor") {
					t.Fatalf("unexpected observation %+v", f.check)
				}
			} else if !f.checkedAt.IsZero() {
				t.Fatalf("inconclusive observation recorded %+v", f.check)
			}
		})
	}
}

type fixedSiblingFixture struct {
	fixedMRFixture
	claims   []deliverystore.PollClaim
	recorded []string
}

func (f *fixedSiblingFixture) DiscoverMRPage(context.Context, string, int) ([]deliverystore.PollClaim, string, error) {
	return f.claims, "", nil
}
func (f *fixedSiblingFixture) MRClaimAuthorized(_ context.Context, c deliverystore.PollClaim, remote string) (bool, error) {
	return remote == "https://git.example.org/group/"+c.RepositoryID, nil
}
func (f *fixedSiblingFixture) RecordMRObservation(_ context.Context, c deliverystore.PollClaim, remote string, o deliverystore.MRObservation) error {
	if remote == "https://git.example.org/group/"+c.RepositoryID && o.State == "opened" {
		f.recorded = append(f.recorded, c.RepositoryID)
	}
	return nil
}

func TestFixedMRWorkerRepositorySiblings(t *testing.T) {
	f := &fixedSiblingFixture{}
	for _, id := range []string{"web", "api"} {
		f.claims = append(f.claims, deliverystore.PollClaim{ProjectID: "one", RepositoryID: id, RunID: "run", WorkBranch: "work/" + id, Row: domain.MRDeliveryState{IssueID: "issue", RegisteredBy: 42, MRProject: "gitlab:git.example.org/group/" + id, MRIID: 5, MRURL: "https://git.example.org/group/" + id + "/-/merge_requests/5"}})
	}
	// Both responses name the API branch. Only the API child matches.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.EscapedPath() {
		case "/projects/group%2Fweb/merge_requests/5", "/projects/group%2Fapi/merge_requests/5":
			_, _ = w.Write([]byte(`{"source_project_id":17,"target_project_id":17,"iid":5,"state":"opened","source_branch":"work/api","target_branch":"main"}`))
		default:
			t.Errorf("unexpected path %s", r.URL)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	s := NewService()
	s.gitHostAPIBase = srv.URL
	if err := s.pollFixedMRs(context.Background(), f, f); err != nil || len(f.recorded) != 1 || f.recorded[0] != "api" {
		t.Fatalf("sibling observations %v %v", f.recorded, err)
	}
}

type directMRFixture struct {
	fixedMRFixture
}

func (f *directMRFixture) MRHostAuthorizationKey(_ context.Context, owner int64, host, platform string) (string, error) {
	f.revisions++
	if owner != 42 || host != "git.example.org" || platform != domain.GitPlatformGitLab {
		return "", nil
	}
	if f.revoke && f.revisions > 1 {
		return "rotated", nil
	}
	return "original", nil
}

func TestDirectMRObserverChecksProviderAndLiveCredential(t *testing.T) {
	claim := deliverystore.PollClaim{ProjectID: "one", RepositoryID: "repo", RunID: "run", WorkBranch: "work/one",
		Row: domain.MRDeliveryState{IssueID: "issue", RegisteredBy: 42, MRProject: "gitlab:git.example.org/group/app",
			MRIID: 5, MRURL: "https://git.example.org/group/app/-/merge_requests/5"}}
	for _, scenario := range []struct {
		name, source         string
		fork, revoke, expect bool
	}{{"same_repository", "work/one", false, false, true},
		{"different_branch", "work/two", false, false, false},
		{"fork", "work/one", true, false, false},
		{"credential_rotation", "work/one", false, true, false}} {
		t.Run(scenario.name, func(t *testing.T) {
			f := &directMRFixture{fixedMRFixture: fixedMRFixture{revoke: scenario.revoke}}
			sourceID := 17
			if scenario.fork {
				sourceID = 18
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.EscapedPath() != "/projects/group%2Fapp/merge_requests/5" || r.Header.Get("PRIVATE-TOKEN") != "fixture-only" {
					t.Error("failed exact authenticated provider request")
					w.WriteHeader(http.StatusForbidden)
					return
				}
				fmt.Fprintf(w, `{"source_project_id":%d,"target_project_id":17,"iid":5,"state":"merged","source_branch":%q,"target_branch":"main","merged_at":"2026-11-01T10:00:00Z"}`,
					sourceID, scenario.source)
			}))
			defer server.Close()
			provider := NewService()
			provider.gitHostAPIBase = server.URL
			got, found, err := provider.ObserveDirectMR(t.Context(), f, claim)
			if found != scenario.expect || scenario.expect && err != nil {
				t.Fatalf("wrong eligible provider observation: found=%t err=%v", found, err)
			}
			evidence, exact := got.ForClaim(claim)
			if found && (!exact || evidence.Remote != "https://git.example.org/group/app" || evidence.Source != claim.WorkBranch ||
				evidence.RepositoryID != 17 || evidence.Value.State != "merged" || evidence.Value.Target != "main" || evidence.Value.MergedAt.Format(time.RFC3339) != "2026-11-01T10:00:00Z") {
				t.Fatal("authenticated provider facts were changed")
			}
		})
	}
}
