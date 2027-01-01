// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"sync"
	"time"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

const (
	fixedAdmissionOpeningHintTTL   = 5 * time.Second
	fixedAdmissionOpeningHintLimit = 128
)

// An opening hint selects the project and account reads for a new request.
// The closing LOCAL_SERIAL read must prove uninterrupted Runner authority,
// including across at most one consecutive update that left it unchanged.
type fixedAdmissionOpeningHints struct {
	mu   sync.Mutex
	rows map[string]fixedAdmissionOpeningHint
}

type fixedAdmissionOpeningHint struct {
	opening fixedAdmissionTargetOpening
	expires time.Time
}

func (h *fixedAdmissionOpeningHints) recent(id string, now time.Time) (fixedAdmissionTargetOpening, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	hint, ok := h.rows[id]
	if !ok || !now.Before(hint.expires) {
		delete(h.rows, id)
		return fixedAdmissionTargetOpening{}, false
	}
	return hint.opening, true
}

func (h *fixedAdmissionOpeningHints) remember(row runnerRow, now time.Time) {
	if row.state != runnerRegistryActive || row.status != domain.RunnerStatusOnline ||
		row.ownerID <= 0 || row.version <= 0 || row.operation == (gocql.UUID{}) {
		return
	}
	opening := fixedTargetOpeningProjection(row)

	h.mu.Lock()
	defer h.mu.Unlock()
	current, exists := h.rows[row.id]
	if exists && current.opening.version > row.version {
		return
	}
	if h.rows == nil {
		h.rows = make(map[string]fixedAdmissionOpeningHint)
	} else if !exists && len(h.rows) == fixedAdmissionOpeningHintLimit {
		clear(h.rows)
	}
	h.rows[row.id] = fixedAdmissionOpeningHint{opening: opening, expires: now.Add(fixedAdmissionOpeningHintTTL)}
}
