// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/gocql/gocql"
	"mantis.local/mantis/hub/storage"
)

func TestCQLReadErrorPreservesTransientAvailabilityWithoutLeakingDriverDetails(t *testing.T) {
	unavailable := &gocql.RequestErrUnavailable{Required: 2, Alive: 1}
	unavailable.ErrorFrame.Code = gocql.ErrCodeUnavailable
	unavailable.ErrorFrame.Message = "coordinator-private-details"
	readTimeout := &gocql.RequestErrReadTimeout{}
	readTimeout.ErrorFrame.Code = gocql.ErrCodeReadTimeout
	const message = "could not read the ScyllaDB tenant commit head"
	for _, test := range []struct {
		name, code string
		input      error
	}{
		{"unavailable replica quorum", "STORAGE_UNAVAILABLE", fmt.Errorf("wrapper: %w", unavailable)},
		{"coordinator read timeout", "STORAGE_UNAVAILABLE", readTimeout},
		{"no connected host", "STORAGE_UNAVAILABLE", gocql.ErrNoConnections},
		{"unexpected protocol error", "", errors.New("coordinator-private-details")},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := cqlReadError(t.Context(), test.input, message)
			var fault *storage.TaskClaimError
			if test.code == "" {
				if errors.As(err, &fault) || err.Error() != message {
					t.Fatalf("unexpected CQL error was classified as a public storage fault: %v", err)
				}
				return
			}
			if !errors.As(err, &fault) || fault.Code != test.code || fault.Message != message {
				t.Fatalf("expected sanitized %s, got: %v", test.code, err)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := cqlReadError(ctx, unavailable, message); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled read error = %v, want context.Canceled", err)
	}
}
