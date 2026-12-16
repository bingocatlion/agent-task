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

type githubMRFixture struct {
	fixedMRFixture
	host string
}

func (f *githubMRFixture) MRClaimAuthorized(_ context.Context, c deliverystore.PollClaim, remote string) (bool, error) {
	return c == f.claim && remote == "https://"+f.host+"/group/app", nil
}
func (f *githubMRFixture) MRHostCredential(_ context.Context, owner int64, host, platform string) (domain.GitHTTPCredentialSecret, bool, error) {
	return domain.GitHTTPCredentialSecret{GitHTTPCredential: domain.GitHTTPCredential{Host: host, Platform: platform}, Token: "fixture-only"}, owner == 42 && host == f.host && platform == domain.GitPlatformGitHub, nil
}

func TestFixedMRGitHubMainline(t *testing.T) {
	for _, host := range []string{"github.com", "ghe.example.org"} {
		for _, tc := range []string{"ahead", "identical", "behind", "diverged", "fork", "wrong repo", "wrong source", "wrong merge", "wrong parent", "squash", "wrong target", "wrong date", "wrong endpoint", "wrong base", "inconsistent", "missing counts", "short SHA", "moving tip", "moving default", "late failure", "revoked"} {
			t.Run(host+"/"+tc, func(t *testing.T) {
				source, merge, tip, parent := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40), strings.Repeat("d", 40)
				if tc == "identical" {
					tip = merge
				}
				i := deliverystore.Integration{Merge: deliverystore.MergeCoordinates{ProjectID: 17, SourceSHA: source, MergeSHA: merge}, Default: "main", Target: "develop"}
				merged := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
				link := "https://" + host + "/group/app/pull/5"
				project, _, _, ok := domain.ParseDeliveryMRURL(link)
				if !ok {
					t.Fatal("invalid fixture URL")
				}
				f := &githubMRFixture{host: host}
				f.revoke = tc == "revoked"
				f.claim = deliverystore.PollClaim{Integration: i, ProjectID: "one", RepositoryID: "repo", RunID: "run", WorkBranch: "work/one", Row: domain.MRDeliveryState{IssueID: "issue", RegisteredBy: 42, MRProject: project, MRIID: 5, MRURL: link, State: "merged", TargetBranch: "develop", MergedAt: merged}}
				api := "https://" + host + "/api/v3"
				if host == "github.com" {
					api = "https://api.github.com"
				}
				const root = "/repos/group/app"
				tips := 0
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Header.Get("Authorization") != "Bearer fixture-only" || r.Header.Get("Accept") != "application/vnd.github+json" {
						t.Error("unexpected credential")
						w.WriteHeader(403)
						return
					}
					switch r.URL.Path {
					case root + "/pulls/5":
						id, head, commit, target, at := 17, source, merge, "develop", merged
						switch tc {
						case "fork":
							id = 18
						case "wrong source":
							head = parent
						case "wrong merge":
							commit = parent
						case "wrong target":
							target = "other"
						case "wrong date":
							at = merged.Add(time.Second)
						}
						fmt.Fprintf(w, `{"number":5,"state":"closed","html_url":%q,"merged":true,"merged_at":%q,"merge_commit_sha":%q,"head":{"ref":"work/one","sha":%q,"repo":{"id":%d,"full_name":"group/app"}},"base":{"ref":%q,"repo":{"id":17,"full_name":"group/app"}}}`, link, at.Format(time.RFC3339), commit, head, id, target)
					case root:
						id, def := 17, "main"
						if tc == "wrong repo" {
							id = 18
						}
						if tc == "moving default" && tips > 0 {
							def = "release"
						}
						fmt.Fprintf(w, `{"id":%d,"full_name":"group/app","default_branch":%q}`, id, def)
					case root + "/branches/main":
						tips++
						sha := tip
						if tips > 1 {
							if tc == "moving tip" {
								sha = parent
							}
							if tc == "late failure" {
								w.WriteHeader(503)
								return
							}
						}
						fmt.Fprintf(w, `{"name":"main","commit":{"sha":%q}}`, sha)
					case root + "/git/commits/" + merge:
						head := source
						if tc == "wrong parent" {
							head = tip
						}
						if tc == "squash" {
							fmt.Fprintf(w, `{"sha":%q,"parents":[{"sha":%q}]}`, merge, parent)
							return
						}
						fmt.Fprintf(w, `{"sha":%q,"parents":[{"sha":%q},{"sha":%q}]}`, merge, parent, head)
					case root + "/compare/" + merge + "..." + tip:
						if r.URL.Query().Get("per_page") != "1" {
							t.Error("unbounded compare")
						}
						endpoint, base, common, status, ahead, behind := api+r.URL.Path, merge, merge, "ahead", "1", 0
						switch tc {
						case "identical":
							status, ahead = "identical", "0"
						case "behind":
							status, ahead, behind, common = "behind", "0", 1, tip
						case "diverged":
							status, behind, common = "diverged", 1, parent
						case "wrong endpoint":
							endpoint = strings.Replace(endpoint, tip, parent, 1)
						case "wrong base":
							base = parent
						case "inconsistent":
							common = parent
						case "missing counts":
							ahead = "null"
						case "short SHA":
							common = merge[:8]
						}
						fmt.Fprintf(w, `{"url":%q,"base_commit":{"sha":%q},"merge_base_commit":{"sha":%q},"status":%q,"ahead_by":%s,"behind_by":%d}`, endpoint, base, common, status, ahead, behind)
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
				switch tc {
				case "ahead", "identical", "behind", "diverged":
					if !f.check.Valid(i) || f.check.Tip != tip || (f.check.Base == merge) != (tc == "ahead" || tc == "identical") {
						t.Fatalf("unexpected observation %+v", f.check)
					}
				default:
					if !f.checkedAt.IsZero() {
						t.Fatalf("inconclusive response recorded %+v", f.check)
					}
				}
			})
		}
	}
}

type githubPins struct {
	fixedMRFixture
	pins []netip.Addr
}

func (f *githubPins) PlatformGitHTTPSAddresses(context.Context, string) ([]netip.Addr, error) {
	return f.pins, nil
}

func TestFixedMRGitHubAddresses(t *testing.T) {
	ctx := context.Background()
	f := &githubPins{}
	for _, tc := range []struct {
		host, target string
		allowed      bool
	}{
		{"github.com", "api.github.com:443", true},
		{"github.com", "github.com:443", false},
		{"github.com", "api.github.com:444", false},
		{"ghe.example.org", "ghe.example.org:443", false},
		{"ghe.example.org", "api.github.com:443", false},
	} {
		if _, err := fixedMRAddresses(ctx, f, tc.host, domain.GitPlatformGitHub, tc.target); (err == nil) != tc.allowed {
			t.Fatalf("%+v err %v", tc, err)
		}
	}
	f.pins = []netip.Addr{netip.MustParseAddr("10.0.0.8")}
	for host, target := range map[string]string{"github.com": "api.github.com:443", "ghe.example.org": "ghe.example.org:443"} {
		got, err := fixedMRAddresses(ctx, f, host, domain.GitPlatformGitHub, target)
		if err != nil || len(got) != 1 || got[0] != f.pins[0] {
			t.Fatalf("pins %v err %v", got, err)
		}
	}
}
