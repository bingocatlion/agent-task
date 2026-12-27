// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/hex"
	"errors"
	"math"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

type familyChildLocator struct {
	Root    string           `json:"root"`
	Project string           `json:"project"`
	Attempt runFamilyAttempt `json:"attempt"`
}

func validFamilyChildID(id string) bool {
	encoded, ok := strings.CutPrefix(id, runstore.NativeRunnerChildRunPrefix)
	if !ok || len(encoded) != 40 {
		return false
	}
	decoded, err := hex.DecodeString(encoded)
	return err == nil && hex.EncodeToString(decoded) == encoded
}

func (locator familyChildLocator) valid(child string) bool {
	_, err := commandAddress(locator.Root)
	return err == nil && validProjectID(locator.Project) && (locator.Attempt.Parent == locator.Root || validFamilyChildID(locator.Attempt.Parent)) &&
		locator.Attempt.Node != "" && len(locator.Attempt.Node) <= 191 && locator.Attempt.Number > 0 &&
		locator.Attempt.Number <= math.MaxInt32 && validFamilyChildID(child) && locator.Attempt.childID() == child
}

func (s runFamilyAuthority) stageChildLocator(ctx context.Context, locator familyChildLocator) error {
	child := locator.Attempt.childID()
	if s.children == "" || !locator.valid(child) {
		return runstore.ErrRunChildConflict
	}
	q := "INSERT INTO " + s.children + " (child_id,root_id,project_id,parent_id,node_id,attempt) VALUES (?,?,?,?,?,?) IF NOT EXISTS"
	applied, err := s.session.Query(q, child, locator.Root, locator.Project, locator.Attempt.Parent, locator.Attempt.Node, locator.Attempt.Number).
		WithContext(ctx).Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).MapScanCAS(make(map[string]any))
	if applied && err == nil {
		return nil
	}
	stored, readErr := s.readChildLocator(ctx, child)
	if readErr == nil && stored == locator {
		return nil
	}
	if readErr == nil {
		return runstore.ErrRunChildConflict
	}
	return errors.Join(ErrRunCommitUnknown, err, readErr)
}

func (s runFamilyAuthority) readChildLocator(ctx context.Context, child string) (familyChildLocator, error) {
	if s.children == "" || !validFamilyChildID(child) {
		return familyChildLocator{}, runstore.ErrRunDispatchNotFound
	}
	var locator familyChildLocator
	q := "SELECT root_id,project_id,parent_id,node_id,attempt FROM " + s.children + " WHERE child_id=?"
	err := s.session.Query(q, child).WithContext(ctx).Consistency(gocql.LocalSerial).
		Scan(&locator.Root, &locator.Project, &locator.Attempt.Parent, &locator.Attempt.Node, &locator.Attempt.Number)
	if errors.Is(err, gocql.ErrNotFound) {
		return familyChildLocator{}, runstore.ErrRunDispatchNotFound
	}
	if err != nil {
		return familyChildLocator{}, err
	}
	if !locator.valid(child) {
		return familyChildLocator{}, runstore.ErrRunChildConflict
	}
	return locator, nil
}

// readChild returns scoped published history through the root authority.
// Workers must also call readAttached for executable lineage and live lease.
func (s runFamilyAuthority) readChild(ctx context.Context, child, project string) (domain.Run, error) {
	if !validProjectID(project) {
		return domain.Run{}, runstore.ErrRunDispatchNotFound
	}
	locator, err := s.readChildLocator(ctx, child)
	if err != nil {
		return domain.Run{}, err
	}
	if locator.Project != project {
		return domain.Run{}, runstore.ErrRunDispatchNotFound
	}
	return s.readLocatedFamilyChild(ctx, child, locator)
}

func (s runFamilyAuthority) readLocatedFamilyChild(ctx context.Context, child string, locator familyChildLocator) (domain.Run, error) {
	head, err := s.readHead(ctx, locator.Root)
	if errors.Is(err, gocql.ErrNotFound) {
		return domain.Run{}, runstore.ErrRunDispatchNotFound
	}
	if err != nil {
		return domain.Run{}, err
	}
	if head.project != locator.Project {
		return domain.Run{}, runstore.ErrRunChildConflict
	}
	record, err := s.readReceipt(ctx, locator.Root, child)
	if errors.Is(err, gocql.ErrNotFound) || err == nil && record.Sealed {
		return domain.Run{}, runstore.ErrRunDispatchNotFound
	}
	if err != nil {
		return domain.Run{}, err
	}
	if record.Attempt != locator.Attempt {
		return domain.Run{}, runstore.ErrRunChildConflict
	}
	parent, err := s.readGraph(ctx, head, record.Attempt.Parent)
	if err != nil {
		return domain.Run{}, err
	}
	return s.readFamilyChild(ctx, head, parent, record.Attempt, child, record.Workflow)
}

func (r *RunsRepo) loadFamilyChild(ctx context.Context, id string) (domain.Run, error) {
	locator, err := r.families.readChildLocator(ctx, id)
	if err != nil {
		return domain.Run{}, err
	}
	run, err := r.families.readLocatedFamilyChild(ctx, id, locator)
	assignLease(&run, runstore.Lease{})
	return run, err
}
