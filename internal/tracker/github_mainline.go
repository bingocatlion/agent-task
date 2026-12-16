// SPDX-License-Identifier: GPL-3.0-only

package tracker

import (
	"context"
	"net/url"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/gitegress"
)

type githubObject struct {
	SHA string `json:"sha"`
}

type githubComparison struct {
	URL       string       `json:"url"`
	Base      githubObject `json:"base_commit"`
	MergeBase githubObject `json:"merge_base_commit"`
	Status    string       `json:"status"`
	Ahead     *int         `json:"ahead_by"`
	Behind    *int         `json:"behind_by"`
}

// The compare URL binds both operands, including the head (not a separate
// field in GitHub's response). Never follow it or infer ancestry from a page
// of commits. Contradictory metadata is not a negative observation.
func (c githubComparison) valid(endpoint, merge, tip string) bool {
	if c.URL != endpoint || c.Base.SHA != merge || !deliverystore.CanonicalSHA(c.MergeBase.SHA) || c.Ahead == nil || c.Behind == nil {
		return false
	}
	ahead, behind := *c.Ahead, *c.Behind
	switch {
	case merge == tip:
		return c.Status == "identical" && ahead == 0 && behind == 0 && c.MergeBase.SHA == merge
	case c.MergeBase.SHA == merge:
		return c.Status == "ahead" && ahead > 0 && behind == 0
	case c.MergeBase.SHA == tip:
		return c.Status == "behind" && ahead == 0 && behind > 0
	default:
		return c.Status == "diverged" && ahead > 0 && behind > 0
	}
}

func (s *Service) gitHubMainline(ctx context.Context, lookup gitegress.HTTPSHostLookup, cred domain.GitHTTPCredentialSecret, path string, i deliverystore.Integration, revision deliverystore.HostRevision) (deliverystore.MainlineCheck, error) {
	var unknown deliverystore.MainlineCheck
	root := "/repos/" + path
	get := func(endpoint string, out any) error { return s.gitHostGet(ctx, lookup, cred, root+endpoint, out) }
	readTip := func() (string, error) {
		var current struct {
			ID       int64  `json:"id"`
			FullName string `json:"full_name"`
			Default  string `json:"default_branch"`
		}
		if err := get("", &current); err != nil || current.ID != i.Merge.ProjectID || current.FullName != path || current.Default != i.Default {
			return "", err
		}
		var branch struct {
			Name   string       `json:"name"`
			Commit githubObject `json:"commit"`
		}
		if err := get("/branches/"+url.PathEscape(i.Default), &branch); err != nil || branch.Name != i.Default || !deliverystore.CanonicalSHA(branch.Commit.SHA) {
			return "", err
		}
		return branch.Commit.SHA, nil
	}
	tip, err := readTip()
	if err != nil || tip == "" {
		return unknown, err
	}
	var commit struct {
		SHA     string         `json:"sha"`
		Parents []githubObject `json:"parents"`
	}
	if err := get("/git/commits/"+i.Merge.MergeSHA, &commit); err != nil || commit.SHA != i.Merge.MergeSHA || len(commit.Parents) != 2 || commit.Parents[1].SHA != i.Merge.SourceSHA {
		return unknown, err
	}
	endpoint := "/compare/" + commit.SHA + "..." + tip
	var comparison githubComparison
	if err := get(endpoint+"?per_page=1", &comparison); err != nil || !comparison.valid(cred.APIBase()+root+endpoint, commit.SHA, tip) {
		return unknown, err
	}
	if again, err := readTip(); err != nil || again != tip {
		return unknown, err
	}
	return deliverystore.MainlineCheck{Authority: revision, Branch: i.Default, Tip: tip, Base: comparison.MergeBase.SHA, Commit: commit.SHA, FirstParent: commit.Parents[0].SHA, SourceParent: commit.Parents[1].SHA, ObservedNS: time.Now().UnixNano()}, nil
}
