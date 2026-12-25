package tracker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/gitegress"
)

// GitHTTPCredentialStore is implemented by a ProjectAuthStore that keeps
// users' per-host Git HTTP credentials.
type GitHTTPCredentialStore interface {
	GitHTTPCredentialForHost(ctx context.Context, userID int64, host string) (domain.GitHTTPCredentialSecret, bool)
}

// refreshExternalDelivery refreshes a GitHub Enterprise PR or GitLab MR with
// the Git HTTP credential of the user who registered it. Without one the row
// is left as is: ok is false and there is no error.
func (s *Service) refreshExternalDelivery(store MRDeliveryStore, row domain.MRDeliveryState) (ok bool, err error) {
	platform, host, path, valid := externalTarget(row.MRProject)
	if !valid || row.MRIID <= 0 {
		return false, fmt.Errorf("invalid MR project %q", row.MRProject)
	}
	creds, _ := s.projectAuth.(GitHTTPCredentialStore)
	if creds == nil || row.RegisteredBy <= 0 {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cred, found := creds.GitHTTPCredentialForHost(ctx, row.RegisteredBy, host)
	if !found || cred.Token == "" || cred.Platform != platform {
		return false, nil
	}
	o, err := s.externalObservation(ctx, store.PlatformGitHTTPSAddresses, cred, row, path, false)
	if err != nil {
		return false, err
	}
	return true, store.UpdateMRDeliveryState(row.MRProject, row.MRIID, o.state, o.target, o.mergedAt, time.Now().UTC())
}

type observation struct {
	merge                 deliverystore.MergeCoordinates
	state, source, target string
	mergedAt              time.Time
	repositoryID          int64
}

func (s *Service) externalObservation(ctx context.Context, lookup gitegress.HTTPSHostLookup, cred domain.GitHTTPCredentialSecret, row domain.MRDeliveryState, path string, strict bool) (observation, error) {
	platform, host := cred.Platform, cred.Host
	var merge deliverystore.MergeCoordinates
	var source string
	var state, target string
	var mergedAt time.Time
	var repositoryID int64
	if platform == domain.GitPlatformGitLab {
		var mr struct {
			SHA          string     `json:"sha"`
			MergeSHA     string     `json:"merge_commit_sha"`
			SquashSHA    string     `json:"squash_commit_sha"`
			Squash       *bool      `json:"squash"`
			IID          int        `json:"iid"`
			SourceID     int64      `json:"source_project_id"`
			TargetID     int64      `json:"target_project_id"`
			Source       string     `json:"source_branch"`
			State        string     `json:"state"`
			TargetBranch string     `json:"target_branch"`
			MergedAt     *time.Time `json:"merged_at"`
		}
		if err := s.gitHostGet(ctx, lookup, cred, "/projects/"+url.PathEscape(path)+"/merge_requests/"+strconv.Itoa(row.MRIID), &mr); err != nil {
			return observation{}, err
		}
		if strict && (mr.IID != row.MRIID || mr.Source == "" || mr.SourceID <= 0 || mr.SourceID != mr.TargetID) {
			return observation{}, fmt.Errorf("invalid GitLab MR response")
		}
		source = mr.Source
		repositoryID = mr.TargetID
		if mr.State == "locked" {
			mr.State = "opened"
		}
		state, target = normalizeMRState(mr.State), mr.TargetBranch
		if mr.MergedAt != nil && state == "merged" {
			mergedAt = mr.MergedAt.UTC()
			if strict && mr.Squash != nil && !*mr.Squash && mr.SquashSHA == "" {
				merge = deliverystore.MergeCoordinates{ProjectID: mr.TargetID, SourceSHA: mr.SHA, MergeSHA: mr.MergeSHA}
			}
		}
	} else {
		var p githubPull
		if err := s.gitHostGet(ctx, lookup, cred, "/repos/"+path+"/pulls/"+strconv.Itoa(row.MRIID), &p); err != nil {
			return observation{}, err
		}
		if strict && (p.Number != row.MRIID || p.Head.Ref == "" || p.Head.Repo.FullName != path || p.Base.Repo != p.Head.Repo || p.Base.Repo.ID <= 0 || p.State != "open" && p.State != "closed") {
			return observation{}, fmt.Errorf("invalid GitHub PR response")
		}
		if strict && p.State == "closed" && p.Merged && p.MergedAt != nil && p.URL == row.MRURL {
			merge = deliverystore.MergeCoordinates{ProjectID: p.Base.Repo.ID, SourceSHA: p.Head.SHA, MergeSHA: p.MergeSHA}
		}
		source = p.Head.Ref
		repositoryID = p.Base.Repo.ID
		d := p.delivery(row.MRProject)
		state, target, mergedAt = d.GongfengState, d.TargetBranch, p.mergedAt()
	}
	if state == "" {
		return observation{}, fmt.Errorf("%s returned no state for %s!%d", host, row.MRProject, row.MRIID)
	}
	return observation{merge: merge, state: state, source: source, target: target, mergedAt: mergedAt, repositoryID: repositoryID}, nil
}

func (s *Service) gitHostGet(ctx context.Context, lookup gitegress.HTTPSHostLookup, cred domain.GitHTTPCredentialSecret, path string, out any) error {
	base, client := cred.APIBase(), gitegress.Client(lookup)
	if s.directMRTransport != nil {
		client = &http.Client{Transport: s.directMRTransport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	if cred.Host == "github.com" && s.githubAPIBase != "" {
		base, client = s.githubAPIBase, http.DefaultClient
	}
	if s.gitHostAPIBase != "" {
		base, client = s.gitHostAPIBase, http.DefaultClient
	}
	if base == "" {
		return fmt.Errorf("%s has no API the platform can call", cred.Host)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set(cred.APIAuthHeader())
	if cred.Platform == domain.GitPlatformGitHub {
		req.Header.Set("Accept", "application/vnd.github+json")
		req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	}
	res, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("%s request failed: %w", cred.Host, err)
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("%s returned HTTP %d; check the registering user's Git access token for this host", cred.Host, res.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(out)
}

func externalTarget(project string) (platform, host, path string, valid bool) {
	platform, host, path, valid = domain.ExternalMRProject(project)
	if strings.HasPrefix(project, "github:") {
		info, ok := domain.ParseRepositoryURL("https://github.com/" + strings.TrimPrefix(project, "github:"))
		if ok && info.Project == project {
			platform, host, path, valid = domain.GitPlatformGitHub, "github.com", strings.TrimPrefix(project, "github:"), true
		}
	}
	return
}
