// SPDX-License-Identifier: GPL-3.0-only
package engine

import (
	"fmt"
	"regexp"
	"testing"
	"time"
)

func TestRunIdentityConcurrentSameClockTick(t *testing.T) {
	// The original UnixNano allocator returned the same ID for every call here.
	now := time.Unix(0, 1797399458466214000).UTC()
	pattern := regexp.MustCompile(fmt.Sprintf("^run-%d[0-9]{18}$", now.UnixMilli()))
	const calls = 100
	type result struct {
		id  string
		err error
	}
	start := make(chan struct{})
	results := make(chan result, calls)
	for range calls {
		go func() {
			<-start
			id, err := newRunID(now)
			results <- result{id, err}
		}()
	}
	close(start)
	seen := make(map[string]bool, calls)
	for range calls {
		got := <-results
		if got.err != nil || !pattern.MatchString(got.id) || seen[got.id] {
			t.Fatalf("same-tick allocation: ID=%q duplicate=%t err=%v", got.id, seen[got.id], got.err)
		}
		seen[got.id] = true
		if key := fmt.Sprintf("rt-%d-%s-push", now.UnixNano(), safeRunnerPath(got.id)); len(key) > 64 {
			t.Fatalf("derived task ID exceeds SQL width: %q", key)
		}
	}
}
