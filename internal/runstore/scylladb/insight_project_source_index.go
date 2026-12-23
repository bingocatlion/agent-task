// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"slices"
	"strconv"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

const (
	insightProjectSourceBuckets     = 8
	insightProjectHistoryMaxSources = 128
)

type insightProjectSourceIndex struct {
	session *gocql.Session
	table   string
}

func newInsightProjectSourceIndex(session *gocql.Session, keyspace string) *insightProjectSourceIndex {
	return &insightProjectSourceIndex{session: session, table: qualifiedTable(keyspace, insightProjectSourceTable)}
}

func insightProjectSourceBucket(id string) int {
	return int(sha256.Sum256([]byte(id))[0]) % insightProjectSourceBuckets
}

func (r *insightProjectSourceIndex) bucket(project string, bucket int) businessReportCandidateBucket {
	return businessReportCandidateBucket{
		session: r.session, table: r.table, partition: "scope", idColumn: "source_id", key: project + ":" + strconv.Itoa(bucket),
		validID:     func(id string) bool { return validProjectID(id) && insightProjectSourceBucket(id) == bucket },
		unavailable: errInsightProjectHistoryUnavailable,
	}
}

func (r *insightProjectSourceIndex) sourceBucket(project, source string) businessReportCandidateBucket {
	return r.bucket(project, insightProjectSourceBucket(source))
}

func (r *insightProjectSourceIndex) initializeProject(ctx context.Context, project string) error {
	group, groupCtx := errgroup.WithContext(ctx)
	for bucket := range insightProjectSourceBuckets {
		group.Go(func() error { return r.bucket(project, bucket).initialize(groupCtx) })
	}
	return group.Wait()
}

func (r *insightProjectSourceIndex) readSourceIDs(ctx context.Context, project string) ([]string, error) {
	var ids []string
	var remaining int64 = insightProjectHistoryMaxSources
	reserve := func(count int64) error {
		if count > remaining {
			return errInsightProjectHistoryUnavailable
		}
		remaining -= count
		return nil
	}
	for bucket := range insightProjectSourceBuckets {
		if err := r.bucket(project, bucket).walkWithBudget(ctx, reserve, func(id string) { ids = append(ids, id) }); err != nil {
			return nil, err
		}
	}
	slices.Sort(ids)
	return ids, nil
}
