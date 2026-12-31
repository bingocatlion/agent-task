// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"errors"
	"strconv"

	"agentflow/internal/apperr"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

const businessReportRunBuckets = 8

var errBusinessReportRunCatalog = apperr.New(apperr.Unavailable, "项目运行目录完整性不可验证").
	With("code", "business_report_run_catalog_unavailable")

type businessReportRunIndex struct {
	session      *gocql.Session
	table        string
	publishGates [256]*semaphore.Weighted
}

func newBusinessReportRunIndex(session *gocql.Session, keyspace string) *businessReportRunIndex {
	index := &businessReportRunIndex{session: session, table: qualifiedTable(keyspace, businessReportRunTable)}
	for stripe := range index.publishGates {
		index.publishGates[stripe] = semaphore.NewWeighted(1)
	}
	return index
}

func businessReportRunBucket(address string) int {
	return int(sha256.Sum256([]byte(address))[0]) % businessReportRunBuckets
}

func (r *businessReportRunIndex) bucket(project string, bucket int) businessReportCandidateBucket {
	return businessReportCandidateBucket{
		session: r.session, table: r.table, partition: "scope", idColumn: "command_id", key: project + ":" + strconv.Itoa(bucket),
		validID: func(id string) bool {
			_, err := commandAddress(runIDPrefix + id)
			return err == nil && businessReportRunBucket(id) == bucket
		},
		unavailable: errBusinessReportRunCatalog,
	}
}

func (r *businessReportRunIndex) initializeProject(ctx context.Context, project string) error {
	if !validProjectID(project) {
		return errBusinessReportRunCatalog
	}
	group, groupCtx := errgroup.WithContext(ctx)
	for bucket := range businessReportRunBuckets {
		group.Go(func() error { return r.bucket(project, bucket).initialize(groupCtx) })
	}
	return group.Wait()
}

func (r *businessReportRunIndex) prepareCandidate(ctx context.Context, project, address string) error {
	if !validProjectID(project) {
		return errBusinessReportRunCatalog
	}
	bucket := businessReportRunBucket(address)
	projectHash := sha256.Sum256([]byte(project))
	stripe := (int(projectHash[0])*businessReportRunBuckets + bucket) % len(r.publishGates)
	gate := r.publishGates[stripe]
	// Serialize local publishers that compete for one project bucket's
	// counter. Replicas and other writers still arbitrate through the LWT.
	mark := fixedAdmissionSubmitTimer(ctx)
	if err := gate.Acquire(ctx, 1); err != nil {
		return errors.Join(errBusinessReportRunCatalog, err)
	}
	defer gate.Release(1)
	mark("command_report_publish_wait")
	return r.bucket(project, bucket).prepareCandidate(ctx, address)
}
