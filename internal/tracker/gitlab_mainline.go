// SPDX-License-Identifier: GPL-3.0-only

package tracker

import (
	"context"
	"net/url"
	"strconv"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/gitegress"
)

// Compare immutable object IDs, never branch names. A moving default ref or
// an incomplete response makes this attempt inconclusive.
func (s *Service) gitLabMainline(ctx context.Context, lookup gitegress.HTTPSHostLookup, cred domain.GitHTTPCredentialSecret, path string, i deliverystore.Integration, revision deliverystore.HostRevision) (deliverystore.MainlineCheck, error) {
	var unknown deliverystore.MainlineCheck
	get := func(endpoint string, response any) error { return s.gitHostGet(ctx, lookup, cred, endpoint, response) }
	var project struct {
		ID      int64  `json:"id"`
		Path    string `json:"path_with_namespace"`
		Default string `json:"default_branch"`
	}
	if err := get("/projects/"+url.PathEscape(path), &project); err != nil || project.ID != i.Merge.ProjectID || project.Path != path || project.Default != i.Default {
		return unknown, err
	}
	root := "/projects/" + strconv.FormatInt(project.ID, 10) + "/repository/"
	var commit struct {
		ID      string   `json:"id"`
		Parents []string `json:"parent_ids"`
	}
	if err := get(root+"commits/"+i.Merge.MergeSHA, &commit); err != nil || commit.ID != i.Merge.MergeSHA || len(commit.Parents) != 2 || commit.Parents[1] != i.Merge.SourceSHA {
		return unknown, err
	}
	readTip := func() (string, error) {
		var branch struct {
			Name    string `json:"name"`
			Default bool   `json:"default"`
			Commit  struct {
				ID string `json:"id"`
			} `json:"commit"`
		}
		if err := get(root+"branches/"+url.PathEscape(i.Default), &branch); err != nil || branch.Name != i.Default || !branch.Default || !deliverystore.CanonicalSHA(branch.Commit.ID) {
			return "", err
		}
		return branch.Commit.ID, nil
	}
	tip, err := readTip()
	if err != nil || tip == "" {
		return unknown, err
	}
	query := url.Values{"refs[]": {commit.ID, tip}}
	var base struct {
		ID string `json:"id"`
	}
	if err := get(root+"merge_base?"+query.Encode(), &base); err != nil || !deliverystore.CanonicalSHA(base.ID) {
		return unknown, err
	}
	if current, err := readTip(); err != nil || current != tip {
		return unknown, err
	}
	return deliverystore.MainlineCheck{Authority: revision, Branch: i.Default, Tip: tip, Base: base.ID, Commit: commit.ID, FirstParent: commit.Parents[0], SourceParent: commit.Parents[1], ObservedNS: time.Now().UnixNano()}, nil
}
