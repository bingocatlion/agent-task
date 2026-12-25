// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"strconv"

	"agentflow/internal/apperr"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

const businessReportIssueBuckets = 8

var errBusinessReportIssueCatalog = apperr.New(apperr.Unavailable, "项目需求目录完整性不可验证").
	With("code", "business_report_issue_catalog_unavailable")

type businessReportIssueIndex struct {
	session *gocql.Session
	table   string
}

func newBusinessReportIssueIndex(session *gocql.Session, keyspace string) *businessReportIssueIndex {
	return &businessReportIssueIndex{session: session, table: qualifiedTable(keyspace, businessReportIssueTable)}
}

func businessReportIssueBucket(id string) int {
	return int(sha256.Sum256([]byte(id))[0]) % businessReportIssueBuckets
}

func (r *businessReportIssueIndex) bucket(project string, bucket int) businessReportCandidateBucket {
	return businessReportCandidateBucket{
		session: r.session, table: r.table, partition: "scope", idColumn: "issue_id", key: project + ":" + strconv.Itoa(bucket),
		validID:     func(id string) bool { return validProjectID(id) && businessReportIssueBucket(id) == bucket },
		unavailable: errBusinessReportIssueCatalog,
	}
}

func (r *businessReportIssueIndex) initializeProject(ctx context.Context, project string) error {
	if !validProjectID(project) {
		return errBusinessReportIssueCatalog
	}
	group, groupCtx := errgroup.WithContext(ctx)
	for bucket := range businessReportIssueBuckets {
		group.Go(func() error { return r.bucket(project, bucket).initialize(groupCtx) })
	}
	return group.Wait()
}

func (r *businessReportIssueIndex) prepareCandidate(ctx context.Context, project, issue string) error {
	if !validProjectID(project) {
		return errBusinessReportIssueCatalog
	}
	return r.bucket(project, businessReportIssueBucket(issue)).prepareCandidate(ctx, issue)
}

func (r *businessReportIssueIndex) contains(ctx context.Context, project string, bucket int, issue string) (bool, error) {
	return r.bucket(project, bucket).contains(ctx, issue)
}

func (r *businessReportIssueIndex) walkBucket(ctx context.Context, project string, bucket int, visit func(string)) error {
	return r.bucket(project, bucket).walk(ctx, visit)
}
