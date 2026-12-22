// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
	"modernc.org/sqlite"
	sqlitecodes "modernc.org/sqlite/lib"
)

const (
	cutoverVersion       = 43
	cutoverTriggerPrefix = "mantis_cutover_fence_"
	cutoverWriteBlocked  = "MANTIS_STORAGE_FROZEN"
)

var cutoverIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

type CutoverState struct {
	Epoch            int64                     `json:"epoch"`
	Phase            string                    `json:"phase"`
	CutoverID        string                    `json:"cutover_id,omitempty"`
	ChangedAt        *time.Time                `json:"changed_at,omitempty"`
	Seal             *storage.CutoverSeal      `json:"seal,omitempty"`
	ReturnStage      *storage.ReturnStage      `json:"return_stage,omitempty"`
	ReturnActivation *storage.ReturnActivation `json:"return_activation,omitempty"`
}

type cutoverReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func readCutover(ctx context.Context, tx cutoverReader) (CutoverState, error) {
	var state CutoverState
	var changed int64
	err := tx.QueryRowContext(ctx, "SELECT epoch,phase,cutover_id,changed_at FROM storage_cutover WHERE id=1").
		Scan(&state.Epoch, &state.Phase, &state.CutoverID, &changed)
	if err == nil && changed > 0 {
		at := time.UnixMilli(changed).UTC()
		state.ChangedAt = &at
	}
	return state, err
}

// FrozenImageCutover identifies an immutable snapshot eligible for staging.
func FrozenImageCutover(ctx context.Context, db *sql.DB, version int) (*storage.SnapshotCutover, error) {
	if version < cutoverVersion {
		return nil, nil
	}
	state, err := readCutover(ctx, db)
	if err != nil || state.Phase != "frozen" {
		return nil, err
	}
	if version >= cutoverSealVersion {
		state, err = readCutoverSeal(ctx, db, state)
		if err != nil || state.Seal != nil {
			return nil, err
		}
	}
	if version >= cutoverReturnStageVersion {
		staged, err := readReturnStage(ctx, db)
		if err != nil || staged != nil {
			return nil, err
		}
	}
	return &storage.SnapshotCutover{Epoch: state.Epoch, CutoverID: state.CutoverID}, nil
}

// IsCutoverWriteBlocked recognizes the persistent database fence on stale writers.
func IsCutoverWriteBlocked(err error) bool {
	var problem *sqlite.Error
	return errors.Is(err, errCutoverFrozen) || errors.As(err, &problem) && problem.Code() == sqlitecodes.SQLITE_CONSTRAINT_TRIGGER &&
		strings.Contains(problem.Error(), cutoverWriteBlocked)
}

// Cutover reads an audited phase, including the legacy writable state.
func (s Schema) Cutover(ctx context.Context) (CutoverState, error) {
	return s.auditCutover(ctx, nil)
}

func (s Schema) auditCutover(ctx context.Context, verify func(context.Context, *sql.Tx, CutoverState) error) (CutoverState, error) {
	scripts, err := LoadMigrations()
	if err != nil {
		return CutoverState{}, err
	}
	var out CutoverState
	_, err = s.transact(ctx, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (storage.MigrationStatus, error) {
		status, err := inspectMigrations(ctx, tx, scripts)
		if err != nil {
			return status, err
		}
		out, err = readAuditedCutoverState(ctx, tx, status.Version)
		if err == nil && verify != nil {
			err = verify(ctx, tx, out)
		}
		return status, err
	})
	return out, err
}

func readAuditedCutoverState(ctx context.Context, tx *sql.Tx, version int) (CutoverState, error) {
	if version < cutoverVersion {
		return CutoverState{Epoch: 1, Phase: "writable"}, nil
	}
	out, err := readCutover(ctx, tx)
	if err == nil && version >= cutoverSealVersion {
		out, err = readCutoverSeal(ctx, tx, out)
	}
	if err == nil && version >= cutoverReturnStageVersion {
		out.ReturnStage, err = readReturnStage(ctx, tx)
		if err == nil && out.ReturnStage != nil {
			if out.Phase != "frozen" || out.Seal != nil || out.Epoch != out.ReturnStage.PostgresReturn.Epoch ||
				out.CutoverID != out.ReturnStage.PostgresReturn.CutoverID {
				return out, errors.New("SQLite return staging receipt conflicts with its write fence")
			}
			out.Phase = "return-staged"
		}
	}
	if err == nil && version >= cutoverReturnActivationVersion {
		out.ReturnActivation, _, err = readReturnActivation(ctx, tx)
		if err == nil && out.ReturnActivation != nil && (out.ReturnStage != nil || out.Epoch <= out.ReturnActivation.Stage.PostgresReturn.Epoch) {
			err = errors.New("SQLite return activation conflicts with the current authority epoch")
		}
	}
	return out, err
}

// reconcileCutoverWrite confirms a lost commit response in an audited read-only snapshot.
func (s Schema) reconcileCutoverWrite(ctx context.Context, out CutoverState, err error,
	verify func(context.Context, *sql.Tx, CutoverState) error) (CutoverState, error) {
	var commitErr *schemaCommitError
	if !errors.As(err, &commitErr) {
		return out, err
	}
	if ctx.Err() == nil {
		checkCtx, cancel := context.WithTimeout(ctx, busyTimeout)
		defer cancel()
		if current, err := s.auditCutover(checkCtx, verify); err == nil {
			return current, nil
		}
	}
	return CutoverState{}, &storage.TaskClaimError{Code: "COMMIT_UNKNOWN", Message: "Inspect the original SQLite database and retry with the same operation and arguments."}
}

// ChangeCutover installs or removes all writer fences with the source phase.
// The source can be unfrozen by aborting an as-yet untransferred cutover epoch.
func (s Schema) ChangeCutover(ctx context.Context, action, id string, epoch int64) (CutoverState, error) {
	if (action != "freeze" && action != "abort") || !cutoverIDPattern.MatchString(id) || epoch < 1 {
		return CutoverState{}, errors.New("supply a cutover id and positive expected epoch for freeze or abort")
	}
	phase := "frozen"
	if action == "abort" {
		phase = "writable"
	}
	scripts, err := LoadMigrations()
	if err != nil {
		return CutoverState{}, err
	}
	var out CutoverState
	_, err = s.transact(ctx, nil, func(tx *sql.Tx) (storage.MigrationStatus, error) {
		status, err := inspectMigrations(ctx, tx, scripts)
		if err != nil {
			return status, err
		}
		if status.Version < cutoverVersion || (action == "freeze" && status.Version != status.TargetVersion) {
			return status, errors.New("apply the current Hub migrations before changing the cutover phase")
		}
		out, err = s.changeCutoverInTx(ctx, tx, status.Version, phase, id, epoch)
		return status, err
	})
	return s.reconcileCutoverWrite(ctx, out, err, func(ctx context.Context, tx *sql.Tx, current CutoverState) error {
		if current.Epoch-1 != epoch || current.Phase != phase || current.CutoverID != id {
			return errors.New("the current SQLite phase does not confirm this cutover transition")
		}
		if phase == "frozen" {
			_, err := requireCutoverSourceWitness(ctx, tx)
			return err
		}
		return nil
	})
}

func (s Schema) changeCutoverInTx(ctx context.Context, tx *sql.Tx, version int, phase, id string, epoch int64) (CutoverState, error) {
	current, err := readCutover(ctx, tx)
	if err != nil {
		return current, err
	}
	if version >= cutoverReturnStageVersion {
		staged, err := readReturnStage(ctx, tx)
		if err != nil {
			return current, err
		}
		if staged != nil {
			return current, errors.New("the SQLite reverse target is staged and cannot resume as a source")
		}
	}
	if version >= cutoverSealVersion {
		state, err := readCutoverSeal(ctx, tx, current)
		if err != nil {
			return current, err
		}
		if state.Seal != nil {
			return state, errors.New("the SQLite source epoch is sealed")
		}
	}
	if current.Epoch-1 == epoch && current.Phase == phase && current.CutoverID == id {
		return current, nil
	}
	if current.Epoch != epoch {
		return current, errors.New("the cutover epoch changed; inspect the source state")
	}
	if current.Phase == phase || (phase == "writable" && current.CutoverID != id) {
		return current, errors.New("the cutover id or phase does not match the source state")
	}
	if phase == "frozen" {
		if err := requireManagedConsoleCutoverSupport(ctx, tx, version); err != nil {
			return current, err
		}
		if err := requireTaskHierarchyCutoverSupport(ctx, tx, version); err != nil {
			return current, err
		}
		if err := requireTaskLinkCutoverSupport(ctx, tx, version); err != nil {
			return current, err
		}
		if err := requireTaskQuestionCutoverSupport(ctx, tx, version); err != nil {
			return current, err
		}
		if err := requireDrainedCutover(ctx, tx); err != nil {
			return current, err
		}
	}
	if phase == "writable" && version >= cutoverSealVersion {
		if _, err := requireCutoverSourceWitness(ctx, tx); err != nil {
			return current, err
		}
	}
	if err := changeCutoverFences(ctx, tx, phase == "frozen"); err != nil {
		return current, err
	}
	now := s.now().UTC().Truncate(time.Millisecond)
	if version >= cutoverSealVersion {
		var witness string
		if phase == "frozen" {
			_, witness, err = cutoverSourceWitness(ctx, tx, true)
			if err != nil {
				return current, err
			}
		}
		_, err = tx.ExecContext(ctx, `UPDATE storage_cutover SET epoch=epoch+1,phase=?,cutover_id=?,changed_at=?,source_witness=? WHERE id=1`,
			phase, id, now.UnixMilli(), witness)
	} else {
		_, err = tx.ExecContext(ctx, `UPDATE storage_cutover SET epoch=epoch+1,phase=?,cutover_id=?,changed_at=? WHERE id=1`,
			phase, id, now.UnixMilli())
	}
	if err != nil {
		return current, err
	}
	return CutoverState{Epoch: epoch + 1, Phase: phase, CutoverID: id, ChangedAt: &now}, nil
}

func requireDrainedCutover(ctx context.Context, tx *sql.Tx) error {
	var unsettled bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM tasks WHERE status='doing')
		OR EXISTS(SELECT 1 FROM dispatches WHERE status IN ('submitting','unresolved','running'))
		OR EXISTS(SELECT 1 FROM runner_dispatch_outbox)`).Scan(&unsettled)
	if err != nil {
		return err
	}
	if unsettled {
		return errors.New("drain active task leases and unsettled Runner dispatches before freezing the source")
	}
	pending, err := HasPendingKnowledgeRetention(ctx, tx)
	if err == nil && pending {
		return errors.New("finish pending knowledge retention batches before freezing the source")
	}
	return err
}

var errCutoverFrozen = errors.New("the Hub source database is frozen for cutover")

// RequireCutoverWritable gates side effects outside the SQL database while the
// caller holds its SQLite writer transaction.
func RequireCutoverWritable(ctx context.Context, tx *sql.Tx) error {
	state, err := readCutover(ctx, tx)
	if err == nil && state.Phase == "frozen" {
		err = errCutoverFrozen
	}
	return err
}

func changeCutoverFences(ctx context.Context, tx *sql.Tx, install bool) error {
	objects, err := schemaObjects(ctx, tx)
	if err != nil {
		return err
	}
	for _, trigger := range cutoverFences(objects) {
		query := trigger.definition
		if !install {
			query = "DROP TRIGGER " + quoteCutoverName(trigger.name)
		}
		if _, err := tx.ExecContext(ctx, query); err != nil {
			return err
		}
	}
	return nil
}

func cutoverFences(objects []schemaObject) []schemaObject {
	var expected []schemaObject
	for _, table := range objects {
		if table.kind != "table" || (table.name == "storage_cutover" || table.name == "storage_cutover_seal") {
			continue
		}
		for _, operation := range []string{"INSERT", "UPDATE", "DELETE"} {
			name := cutoverTriggerPrefix + strings.ToLower(operation) + "_" + table.name
			sql := fmt.Sprintf("CREATE TRIGGER %s BEFORE %s ON %s BEGIN SELECT RAISE(ABORT, '%s'); END",
				quoteCutoverName(name), operation, quoteCutoverName(table.name), cutoverWriteBlocked)
			expected = append(expected, schemaObject{kind: "trigger", name: name, table: table.name, definition: sql})
		}
	}
	return expected
}

func quoteCutoverName(raw string) string {
	return `"` + strings.ReplaceAll(raw, `"`, `""`) + `"`
}

func checkCutoverFences(ctx context.Context, tx *sql.Tx, objects []schemaObject) error {
	state, err := readCutover(ctx, tx)
	if err != nil {
		return fmt.Errorf("verify SQLite cutover phase: %w", err)
	}
	found := make(map[string]schemaObject)
	for _, object := range objects {
		if strings.HasPrefix(object.name, cutoverTriggerPrefix) {
			found[object.name] = object
		}
	}
	if state.Phase == "frozen" {
		for _, expected := range cutoverFences(objects) {
			if found[expected.name] != expected {
				return fmt.Errorf("SQLite cutover is missing the expected writer fence %q", expected.name)
			}
			delete(found, expected.name)
		}
	}
	if len(found) > 0 {
		return errors.New("SQLite cutover has unexpected writer fences")
	}
	return nil
}
