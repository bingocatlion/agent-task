// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"errors"
	"strconv"
	"sync"
	"time"

	"agentflow/internal/apperr"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

const (
	businessReportRunBuckets              = 8
	businessReportRunBatchLimit           = 8
	packedBusinessReportRunCoalesceWindow = 2 * time.Millisecond
)

var errBusinessReportRunCatalog = apperr.New(apperr.Unavailable, "项目运行目录完整性不可验证").
	With("code", "business_report_run_catalog_unavailable")

type businessReportRunIndex struct {
	session        *gocql.Session
	table          string
	coalesceWindow time.Duration
	publishLanes   [256]businessReportRunPublishLane
}

func newBusinessReportRunIndex(session *gocql.Session, keyspace string) *businessReportRunIndex {
	return &businessReportRunIndex{session: session, table: qualifiedTable(keyspace, businessReportRunTable)}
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
	if err := ctx.Err(); err != nil {
		return errors.Join(errBusinessReportRunCatalog, err)
	}
	bucket := businessReportRunBucket(address)
	projectHash := sha256.Sum256([]byte(project))
	stripe := (int(projectHash[0])*businessReportRunBuckets + bucket) % len(r.publishLanes)
	lane := &r.publishLanes[stripe]
	observe := fixedAdmissionSubmitObserver(ctx)
	request := businessReportRunPublishRequest{
		ctx: ctx, bucket: r.bucket(project, bucket), address: address, queuedAt: time.Now(),
		timed: observe != nil, done: make(chan businessReportRunPublishResult, 1),
	}
	if !request.bucket.validID(address) {
		return errBusinessReportRunCatalog
	}
	lane.mu.Lock()
	lane.pending = append(lane.pending, request)
	if !lane.active {
		lane.active = true
		go lane.publish(r.coalesceWindow)
	}
	lane.mu.Unlock()
	select {
	case <-ctx.Done():
		return errors.Join(errBusinessReportRunCatalog, ctx.Err())
	case result := <-request.done:
		if observe != nil {
			observe("command_report_publish_wait", result.wait)
			for _, stage := range []string{"command_report_bucket_read", "command_report_entry_read", "command_report_cas"} {
				observe(stage, result.timings[stage])
			}
		}
		return result.err
	}
}

type businessReportRunPublishLane struct {
	mu      sync.Mutex
	active  bool
	pending []businessReportRunPublishRequest

	// Only the active publisher owns the hint. nextBatch releases ownership
	// under mu when the lane empties.
	countedScope any
	counted      int64
}

type businessReportRunPublishRequest struct {
	ctx      context.Context
	bucket   businessReportCandidateBucket
	address  string
	queuedAt time.Time
	timed    bool
	done     chan businessReportRunPublishResult
}

type businessReportRunPublishResult struct {
	err     error
	wait    time.Duration
	timings map[string]time.Duration
}

func (lane *businessReportRunPublishLane) nextBatch(coalesceWindow time.Duration) []businessReportRunPublishRequest {
	lane.mu.Lock()
	defer lane.mu.Unlock()
	if len(lane.pending) == 0 {
		lane.active = false
		return nil
	}
	// Keep each LWT within one CQL partition. A stripe may also hold
	// an unrelated project bucket, whose work stays in arrival order.
	first := lane.pending[0]
	key := first.bucket.key
	count := 1
	for count < min(businessReportRunBatchLimit, len(lane.pending)) && lane.pending[count].bucket.key == key {
		count++
	}
	if coalesceWindow > 0 && count == len(lane.pending) && count < businessReportRunBatchLimit {
		delay := time.Until(first.queuedAt.Add(coalesceWindow))
		if delay > 0 {
			// This is the only publisher. Other goroutines can append while it waits.
			lane.mu.Unlock()
			time.Sleep(delay)
			lane.mu.Lock()
			for count < min(businessReportRunBatchLimit, len(lane.pending)) && lane.pending[count].bucket.key == key {
				count++
			}
		}
	}
	batch := lane.pending[:count:count]
	lane.pending = lane.pending[count:]
	if len(lane.pending) == 0 {
		lane.pending = nil
	}
	return batch
}

func (lane *businessReportRunPublishLane) publish(coalesceWindow time.Duration) {
	for batch := lane.nextBatch(coalesceWindow); len(batch) > 0; batch = lane.nextBatch(coalesceWindow) {
		live := batch[:0]
		ids := make([]string, 0, len(batch))
		timed := false
		for _, request := range batch {
			if request.ctx.Err() == nil {
				live = append(live, request)
				ids = append(ids, request.address)
				timed = timed || request.timed
			}
		}
		if len(live) == 0 {
			continue
		}
		started := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
		var timings map[string]time.Duration
		if timed {
			timings = make(map[string]time.Duration, 3)
			ctx = WithFixedAdmissionSubmitTiming(ctx, func(stage string, duration time.Duration) {
				timings[stage] = duration
			})
		}
		bucket := live[0].bucket
		countHint := int64(-1)
		if lane.countedScope == bucket.key {
			countHint = lane.counted
		}
		count, err := bucket.prepareCandidates(ctx, ids, countHint)
		lane.countedScope, lane.counted = bucket.key, count
		cancel()
		for _, request := range live {
			result := businessReportRunPublishResult{err: err, wait: started.Sub(request.queuedAt), timings: timings}
			if err != nil && len(live) > 1 && request.ctx.Err() == nil {
				// A failed shared attempt can have confirmed only some
				// candidates. Recover each outcome in the same lane.
				retryCtx := WithFixedAdmissionSubmitTiming(request.ctx, nil)
				result.err = request.bucket.prepareCandidate(retryCtx, request.address)
			}
			request.done <- result
		}
	}
}
