// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"

	"github.com/gocql/gocql"
)

const (
	businessReportProjectBuckets   = 32
	businessReportProjectLedger    = 0
	businessReportProjectCandidate = 1
	businessReportProjectCountKey  = "coverage"
)

// businessReportProjectIndex is an append-only candidate directory. Each
// bucket's count and a newly claimed project ID share one conditional write.
// The count proves when an empty page represents an empty bucket instead of
// lost candidate data. Candidates are never a source of project authority.
type businessReportProjectIndex struct {
	session *gocql.Session
	table   string
}

func newBusinessReportProjectIndex(session *gocql.Session, keyspace string) *businessReportProjectIndex {
	return &businessReportProjectIndex{session: session, table: qualifiedTable(keyspace, businessReportProjectTable)}
}

func businessReportProjectBucket(id string) int {
	return int(sha256.Sum256([]byte(id))[0]) % businessReportProjectBuckets
}

func (r *businessReportProjectIndex) bucket(bucket int) businessReportCandidateBucket {
	return businessReportCandidateBucket{session: r.session, table: r.table, partition: "bucket", idColumn: "project_id", key: bucket,
		validID:     func(id string) bool { return validProjectID(id) && businessReportProjectBucket(id) == bucket },
		unavailable: errBusinessReportProjectCatalog}
}

func (r *businessReportProjectIndex) initializeBucket(ctx context.Context, bucket int) error {
	return r.bucket(bucket).initialize(ctx)
}

func (r *businessReportProjectIndex) contains(ctx context.Context, bucket int, id string) (bool, error) {
	return r.bucket(bucket).contains(ctx, id)
}

func (r *businessReportProjectIndex) prepareCandidate(ctx context.Context, id string) error {
	return r.bucket(businessReportProjectBucket(id)).prepareCandidate(ctx, id)
}

func (r *businessReportProjectIndex) walkBucket(ctx context.Context, bucket int, visit func(string)) error {
	return r.bucket(bucket).walk(ctx, visit)
}
