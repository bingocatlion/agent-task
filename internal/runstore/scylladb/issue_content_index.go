// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"slices"
	"sync"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

const (
	issueIndexGlobal   = "all"
	issueIndexBuckets  = 8
	issueIndexPageSize = 64
)

func issueProjectScope(project string) string { return "project:" + project }

func issueCandidateBucket(id string) int {
	return int(sha256.Sum256([]byte(id))[0]) % issueIndexBuckets
}

func (r *IssuesRepo) stageIssueCandidates(ctx context.Context, id, project string) error {
	statement := "INSERT INTO " + r.index + " (scope,bucket,issue_id) VALUES (?,?,?)"
	group, write := errgroup.WithContext(ctx)
	for _, scope := range []string{issueIndexGlobal, issueProjectScope(project)} {
		group.Go(func() error {
			return r.query(write, statement, scope, issueCandidateBucket(id), id).Consistency(gocql.LocalQuorum).Idempotent(true).Exec()
		})
	}
	return group.Wait()
}

func (r *IssuesRepo) reserveIssueNumber(ctx context.Context, project string, requested int) (int, error) {
	key := issueProjectScope(project)
	read := "SELECT value,operation_id FROM " + r.counters + " WHERE project_id=?"
	for range issueMutationAttempts {
		var current int64
		var prior gocql.UUID
		err := r.query(ctx, read, key).Consistency(gocql.LocalSerial).Scan(&current, &prior)
		exists := err == nil
		if err != nil && !errors.Is(err, gocql.ErrNotFound) {
			return 0, err
		}
		if exists && (current <= 0 || current > math.MaxInt || prior == (gocql.UUID{})) {
			return 0, errIssueContentInvalid
		}
		next := int64(requested)
		if requested == 0 {
			if current == math.MaxInt {
				return 0, errIssueContentInvalid
			}
			next = current + 1
		} else if next <= current {
			return requested, nil
		}
		op, err := gocql.RandomUUID()
		if err != nil {
			return 0, err
		}
		var applied bool
		if exists {
			applied, err = r.cas(ctx, "UPDATE "+r.counters+" SET value=?,operation_id=? WHERE project_id=? IF value=? AND operation_id=?",
				next, op, key, current, prior)
		} else {
			applied, err = r.cas(ctx, "INSERT INTO "+r.counters+" (project_id,value,operation_id) VALUES (?,?,?) IF NOT EXISTS", key, next, op)
		}
		if err != nil {
			proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			var observed int64
			var decision gocql.UUID
			readErr := r.query(proof, read, key).Consistency(gocql.LocalSerial).Scan(&observed, &decision)
			cancel()
			if readErr == nil && observed == next && decision == op {
				return int(next), nil
			}
			return 0, errors.Join(ErrIssueContentCommitUnknown, err)
		}
		if applied {
			return int(next), nil
		}
	}
	return 0, apperr.New(apperr.Conflict, "issue number changed while saving")
}

func (r *IssuesRepo) Issues() []domain.Issue {
	issues, err := r.ListIssues(context.Background(), "")
	if err != nil {
		return []domain.Issue{}
	}
	return issues
}

func (r *IssuesRepo) ListIssues(ctx context.Context, project string) ([]domain.Issue, error) {
	if project == "" {
		return r.ListIssuesForProjects(ctx, nil)
	}
	return r.ListIssuesForProjects(ctx, []string{project})
}

// ListIssuesForProjects verifies each bounded candidate page with its current
// issue authority. Nil reads the global catalog; an empty set reads nothing.
func (r *IssuesRepo) ListIssuesForProjects(ctx context.Context, projects []string) ([]domain.Issue, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	scopes := make([]string, 0, len(projects))
	if projects == nil {
		scopes = []string{issueIndexGlobal}
	} else {
		projectSet := slices.Clone(projects)
		slices.Sort(projectSet)
		for _, project := range slices.Compact(projectSet) {
			if project != "" && !validProjectID(project) {
				return nil, apperr.New(apperr.Invalid, "invalid requirement project scope")
			}
			scopes = append(scopes, issueProjectScope(project))
		}
	}
	group, read := errgroup.WithContext(ctx)
	group.SetLimit(issueIndexBuckets)
	var lock sync.Mutex
	unique := map[string]domain.Issue{}
	for _, scope := range scopes {
		for bucket := range issueIndexBuckets {
			group.Go(func() error {
				return r.walkIssueCandidates(read, scope, bucket, func(issue domain.Issue) {
					lock.Lock()
					unique[issue.ID] = issue
					lock.Unlock()
				})
			})
		}
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	issues := make([]domain.Issue, 0, len(unique))
	for _, issue := range unique {
		issues = append(issues, issue)
	}
	slices.SortFunc(issues, func(a, b domain.Issue) int {
		if project := cmp.Compare(a.ProjectID, b.ProjectID); project != 0 {
			return project
		}
		if number := cmp.Compare(b.Number, a.Number); number != 0 {
			return number
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return issues, nil
}

func (r *IssuesRepo) walkIssueCandidates(ctx context.Context, scope string, bucket int, visit func(domain.Issue)) error {
	query := "SELECT issue_id FROM " + r.index + " WHERE scope=? AND bucket=? AND issue_id>? LIMIT ?"
	last := ""
	for {
		iter := r.query(ctx, query, scope, bucket, last, issueIndexPageSize).Consistency(gocql.LocalQuorum).Iter()
		ids := make([]string, 0, issueIndexPageSize)
		var id string
		for iter.Scan(&id) {
			ids = append(ids, id)
		}
		if err := iter.Close(); err != nil {
			return err
		}
		for _, id := range ids {
			row, found, err := r.issueRecord(ctx, id, issuePayload)
			if err != nil {
				return err
			}
			if !found || row.deletionState == issueDeletionComplete || scope != issueIndexGlobal && issueProjectScope(row.project) != scope {
				continue
			}
			issue, err := row.issue()
			if err != nil {
				return err
			}
			visit(issue)
		}
		if len(ids) < issueIndexPageSize {
			return nil
		}
		last = ids[len(ids)-1]
	}
}

func (r *IssuesRepo) IssueProjectIDs(ids []string) (map[string]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	group, read := errgroup.WithContext(ctx)
	group.SetLimit(issueIndexBuckets)
	projects := make(map[string]string, len(ids))
	var lock sync.Mutex
	for _, id := range ids {
		group.Go(func() error {
			row, found, err := r.issueRecord(read, id, 0)
			if found && row.deletionState != issueDeletionComplete {
				lock.Lock()
				projects[id] = row.project
				lock.Unlock()
			}
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	return projects, nil
}
