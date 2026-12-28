// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"agentflow/internal/domain"
	"agentflow/migrations"
)

const (
	ScyllaMySQLFamilyReturnStageTable   = "execution_scylladb_family_return_stage"
	ScyllaMySQLFamilyReturnArchiveLimit = 512 << 20
	familyReturnChunkSize               = 128 << 10
	familyReturnStageKind               = "scylladb-mysql-family-return-stage"
)

var errFamilyReturnStage = errors.New("MySQL family return stage differs from its approved source, authority or archive")

var familyReturnStageRelations = mysqlReverseRelationsFor([]reverseManifestRelation{{
	name: ScyllaMySQLFamilyReturnStageTable, columns: "position:i payload:x", order: "position",
}})

type ScyllaMySQLFamilyReturnStageIntent struct {
	Candidate                                                                 MySQLReverseCandidate
	FenceSHA256, PlanSHA256, ArchiveSHA256, ProjectionSHA256, AuthoritySHA256 string
	PreservePredecessor                                                       bool
}

type ScyllaMySQLFamilyReturnSourceEvidence struct {
	OriginalServerUUID, ReturnedServerUUID string
	Dependencies                           ScyllaMySQLFamilyDependencies
	Workflows                              []domain.WorkflowDefinition
	Rows                                   []MySQLReverseStageRow
	DeletedRunIDs                          []string
	ReadRetainedHistory                    func(context.Context) (ScyllaMySQLRetainedExecutionHistory, error)
}

// ScyllaMySQLFamilyReturnSource calls use only while the confirmed source
// fence and both predecessor MySQL snapshots remain pinned.
type ScyllaMySQLFamilyReturnSource func(context.Context, func(ScyllaMySQLFamilyReturnSourceEvidence, func(context.Context) error) error) error

type ScyllaMySQLFamilyReturnStageReceipt struct {
	Kind                    string    `json:"kind"`
	Version                 int       `json:"version"`
	CandidateIdentitySHA256 string    `json:"candidateIdentitySha256"`
	OriginalMySQLSHA256     string    `json:"originalMySqlSha256"`
	ReturnedMySQLSHA256     string    `json:"returnedMySqlSha256"`
	FenceSHA256             string    `json:"fenceSha256"`
	PlanSHA256              string    `json:"planSha256"`
	ArchiveSHA256           string    `json:"archiveSha256"`
	ProjectionSHA256        string    `json:"projectionSha256"`
	AuthoritySHA256         string    `json:"authoritySha256"`
	ReleaseSHA256           string    `json:"releaseSha256"`
	ArchiveBytes            int       `json:"archiveBytes"`
	ArchiveChunks           int       `json:"archiveChunks"`
	StagedAt                time.Time `json:"stagedAt"`
	AbortedAt               time.Time `json:"abortedAt,omitempty"`
}

// ProcessScyllaMySQLFamilyReturnStage writes an offline archive transaction
// when archive is provided. With no archive it independently reads a staged
// decision, or appends an abort decision when abort is true. Abort preserves
// the original audit bytes and permanently prevents staging a second archive.
func ProcessScyllaMySQLFamilyReturnStage(ctx context.Context, db *sql.DB, intent ScyllaMySQLFamilyReturnStageIntent,
	archive io.Reader, pin string, abort bool, source ScyllaMySQLFamilyReturnSource,
) (ScyllaMySQLFamilyReturnStageReceipt, error) {
	var result ScyllaMySQLFamilyReturnStageReceipt
	if err := validateFamilyReturnStageIntent(intent); err != nil {
		return result, err
	}
	if source == nil || db == nil || archive != nil && (abort || pin != "") || archive == nil && !migrationDigestPattern.MatchString(pin) {
		return result, fmt.Errorf("family archive stage inputs: %w", errFamilyReturnStage)
	}
	processed := false
	err := source(ctx, func(evidence ScyllaMySQLFamilyReturnSourceEvidence, recheck func(context.Context) error) error {
		if processed || recheck == nil || !familyReturnDestinationIsolated(intent.Candidate, evidence) {
			return fmt.Errorf("family archive stage destination isolation: %w", errFamilyReturnStage)
		}
		processed = true
		var err error
		result, err = processFamilyReturnStage(ctx, db, intent, archive, pin, abort, evidence, recheck)
		return err
	})
	if err != nil {
		return ScyllaMySQLFamilyReturnStageReceipt{}, sanitizeMySQLReverseCandidateError(err)
	}
	if !processed || result.Kind != familyReturnStageKind {
		return ScyllaMySQLFamilyReturnStageReceipt{}, errFamilyReturnStage
	}
	return result, nil
}

func processFamilyReturnStage(ctx context.Context, db *sql.DB, intent ScyllaMySQLFamilyReturnStageIntent,
	archive io.Reader, pin string, abort bool, evidence ScyllaMySQLFamilyReturnSourceEvidence, recheck func(context.Context) error,
) (ScyllaMySQLFamilyReturnStageReceipt, error) {
	var zero ScyllaMySQLFamilyReturnStageReceipt
	write := archive != nil || abort
	conn, unlock, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return zero, err
	}
	defer unlock()
	checkFence := func(q mysqlReverseQueries) error {
		candidate := intent.Candidate
		account := candidate.ReaderAccount
		if write {
			account = candidate.WriterAccount
		}
		relation := quoteMySQLReverseName(candidate.Database) + "." + quoteMySQLReverseName(ScyllaMySQLFamilyReturnStageTable)
		return checkScyllaMySQLCandidateScope(ctx, q, candidate, account, write, func(_ string, privileges, object string) bool {
			return write && object == relation && mysqlReverseCandidateInsertGrant(privileges)
		})
	}
	if err := checkFence(conn); err != nil {
		return zero, fmt.Errorf("family archive stage target account: %w", err)
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: !write})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	if err := checkMySQLReverseRowCatalog(ctx, tx, familyReturnStageRelations); err != nil {
		return zero, err
	}
	if err := checkFamilyReturnSideEffects(ctx, tx); err != nil {
		return zero, err
	}
	want, err := familyReturnVerifiedStageBaseline(ctx, tx, intent, evidence)
	if err != nil {
		return zero, fmt.Errorf("family archive stage target authority: %w", err)
	}
	stored, aborted, err := readFamilyReturnStage(ctx, tx, want)
	if err != nil {
		return zero, err
	}
	if stored.Kind == "" {
		if archive == nil {
			return zero, errFamilyReturnStage
		}
		want.ArchiveBytes, want.ArchiveChunks, err = insertFamilyReturnArchive(ctx, tx, archive, intent.ArchiveSHA256)
		if err != nil {
			return zero, fmt.Errorf("family archive stage write: %w", err)
		}
		want.StagedAt = time.Now().UTC().Truncate(time.Microsecond)
		if err := insertFamilyReturnReceipt(ctx, tx, 0, want); err != nil {
			return zero, err
		}
		stored, _, err = readFamilyReturnStage(ctx, tx, want)
		if err != nil || stored != want {
			return zero, fmt.Errorf("family archive stage readback: %w", errors.Join(errFamilyReturnStage, err))
		}
	} else if archive != nil && !aborted.AbortedAt.IsZero() {
		return zero, errors.New("MySQL family return stage was aborted")
	}
	stageSHA, err := mysqlReverseReceiptSHA256(stored)
	if err != nil || pin != "" && stageSHA != pin {
		return zero, errFamilyReturnStage
	}
	if abort && aborted.AbortedAt.IsZero() {
		if err := checkFamilyMaterializationAbort(ctx, tx, stageSHA); err != nil {
			return zero, err
		}
		aborted = stored
		aborted.AbortedAt = time.Now().UTC().Truncate(time.Microsecond)
		if err := insertFamilyReturnReceipt(ctx, tx, -1, aborted); err != nil {
			return zero, err
		}
		if original, observed, err := readFamilyReturnStage(ctx, tx, want); err != nil || original != stored || observed != aborted {
			return zero, errors.Join(errFamilyReturnStage, err)
		}
	}
	if err := checkFence(tx); err != nil {
		return zero, fmt.Errorf("family archive stage final target account: %w", err)
	}
	if err := recheck(ctx); err != nil {
		return zero, fmt.Errorf("family archive stage final source evidence: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return zero, errors.Join(errors.New("MySQL family return stage commit outcome requires exact receipt replay"), err)
	}
	if !aborted.AbortedAt.IsZero() {
		return aborted, nil
	}
	return stored, nil
}

func insertFamilyReturnReceipt(ctx context.Context, tx *sql.Tx, position int, receipt ScyllaMySQLFamilyReturnStageReceipt) error {
	body, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	return insertFamilyReturnCell(ctx, tx, position, body)
}

func insertFamilyReturnCell(ctx context.Context, tx *sql.Tx, position int, body []byte) error {
	result, err := tx.ExecContext(ctx, familyReturnStageRelations[0].insert, position, body)
	if err != nil {
		return err
	}
	if count, err := result.RowsAffected(); err != nil || count != 1 {
		return errFamilyReturnStage
	}
	return nil
}

func insertFamilyReturnArchive(ctx context.Context, tx *sql.Tx, archive io.Reader, wantDigest string) (int, int, error) {
	buffer := make([]byte, familyReturnChunkSize)
	hash := sha256.New()
	var size, chunks int
	for {
		n, err := io.ReadFull(archive, buffer)
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			return 0, 0, err
		}
		if n == 0 {
			break
		}
		if size+n > ScyllaMySQLFamilyReturnArchiveLimit {
			return 0, 0, errFamilyReturnStage
		}
		size, chunks = size+n, chunks+1
		hash.Write(buffer[:n])
		if err := insertFamilyReturnCell(ctx, tx, chunks, buffer[:n]); err != nil {
			return 0, 0, err
		}
	}
	if size == 0 || hex.EncodeToString(hash.Sum(nil)) != wantDigest {
		return 0, 0, errFamilyReturnStage
	}
	return size, chunks, nil
}

func readFamilyReturnStage(ctx context.Context, tx *sql.Tx, want ScyllaMySQLFamilyReturnStageReceipt) (ScyllaMySQLFamilyReturnStageReceipt, ScyllaMySQLFamilyReturnStageReceipt, error) {
	var staged, aborted, zero ScyllaMySQLFamilyReturnStageReceipt
	rows, err := tx.QueryContext(ctx, "SELECT `position`, payload FROM "+ScyllaMySQLFamilyReturnStageTable+" ORDER BY `position`")
	if err != nil {
		return zero, zero, err
	}
	defer rows.Close()
	hash := sha256.New()
	var size, chunks, previousChunk int
	for rows.Next() {
		var pos int
		var body []byte
		if err := rows.Scan(&pos, &body); err != nil {
			return zero, zero, err
		}
		switch pos {
		case -1, 0:
			receipt := &staged
			if pos == -1 {
				receipt = &aborted
			}
			if len(body) > 4096 || json.Unmarshal(body, receipt) != nil || receipt.Kind != familyReturnStageKind {
				return zero, zero, errFamilyReturnStage
			}
			canonical, err := json.Marshal(receipt)
			if err != nil || !bytes.Equal(body, canonical) {
				return zero, zero, errFamilyReturnStage
			}
		default:
			if pos != chunks+1 || chunks > 0 && previousChunk != familyReturnChunkSize ||
				len(body) == 0 || len(body) > familyReturnChunkSize || size+len(body) > ScyllaMySQLFamilyReturnArchiveLimit {
				return zero, zero, errFamilyReturnStage
			}
			size, chunks, previousChunk = size+len(body), chunks+1, len(body)
			hash.Write(body)
		}
	}
	if err := rows.Err(); err != nil {
		return zero, zero, err
	}
	if staged == zero && aborted == zero && chunks == 0 {
		return zero, zero, nil
	}
	want.ArchiveBytes, want.ArchiveChunks, want.StagedAt = size, chunks, staged.StagedAt
	if size == 0 || staged != want || staged.StagedAt.IsZero() || hex.EncodeToString(hash.Sum(nil)) != want.ArchiveSHA256 {
		return zero, zero, errFamilyReturnStage
	}
	if aborted != zero {
		if aborted.AbortedAt.IsZero() || aborted.AbortedAt.Before(staged.StagedAt) {
			return zero, zero, errFamilyReturnStage
		}
		want.AbortedAt = aborted.AbortedAt
		if aborted != want {
			return zero, zero, errFamilyReturnStage
		}
	}
	return staged, aborted, nil
}

func validateFamilyReturnStageIntent(intent ScyllaMySQLFamilyReturnStageIntent) error {
	if err := intent.Candidate.validate(); err != nil {
		return err
	}
	for _, digest := range []string{intent.FenceSHA256, intent.PlanSHA256, intent.ArchiveSHA256, intent.ProjectionSHA256, intent.AuthoritySHA256} {
		if !migrationDigestPattern.MatchString(digest) {
			return errFamilyReturnStage
		}
	}
	return nil
}

func familyReturnDestinationIsolated(candidate MySQLReverseCandidate, evidence ScyllaMySQLFamilyReturnSourceEvidence) bool {
	return evidence.OriginalServerUUID != evidence.ReturnedServerUUID &&
		mysqlReverseServerUUID.MatchString(evidence.OriginalServerUUID) && mysqlReverseServerUUID.MatchString(evidence.ReturnedServerUUID) &&
		candidate.ServerUUID != evidence.OriginalServerUUID && candidate.ServerUUID != evidence.ReturnedServerUUID
}

func checkFamilyReturnSideEffects(ctx context.Context, tx *sql.Tx) error {
	var sideEffects bool
	if err := tx.QueryRowContext(ctx, `SELECT
		EXISTS (SELECT 1 FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE CONSTRAINT_SCHEMA=DATABASE()) OR
		EXISTS (SELECT 1 FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA=DATABASE()) OR
		EXISTS (SELECT 1 FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA=DATABASE()) OR
		EXISTS (SELECT 1 FROM information_schema.EVENTS WHERE EVENT_SCHEMA=DATABASE())`).Scan(&sideEffects); err != nil {
		return err
	}
	if sideEffects {
		return errFamilyReturnStage
	}
	return nil
}

func familyReturnVerifiedStageBaseline(ctx context.Context, tx *sql.Tx, intent ScyllaMySQLFamilyReturnStageIntent,
	evidence ScyllaMySQLFamilyReturnSourceEvidence,
) (ScyllaMySQLFamilyReturnStageReceipt, error) {
	var zero ScyllaMySQLFamilyReturnStageReceipt
	if err := checkScyllaMySQLFamilyAuthority(ctx, tx, evidence.Dependencies); err != nil {
		return zero, err
	}
	if err := checkMySQLScyllaFamilyWorkflows(ctx, tx, evidence.Workflows); err != nil {
		return zero, err
	}
	dependency, err := evidence.Dependencies.Digest()
	if err != nil || evidence.Dependencies.Projects == nil || evidence.Dependencies.Accounts == nil || evidence.Workflows == nil {
		return zero, errFamilyReturnStage
	}
	authority, err := newScyllaMySQLFamilyAuthorityReceipt(intent.Candidate, intent.PlanSHA256, intent.ArchiveSHA256, dependency, evidence.Dependencies, evidence.Workflows)
	if err != nil {
		return zero, err
	}
	authoritySHA, err := mysqlReverseReceiptSHA256(authority)
	if err != nil || authoritySHA != intent.AuthoritySHA256 {
		return zero, errFamilyReturnStage
	}
	want := ScyllaMySQLFamilyReturnStageReceipt{Kind: familyReturnStageKind, Version: 1, CandidateIdentitySHA256: authority.CandidateIdentitySHA256,
		OriginalMySQLSHA256: mysqlReverseHash(evidence.OriginalServerUUID), ReturnedMySQLSHA256: mysqlReverseHash(evidence.ReturnedServerUUID),
		FenceSHA256: intent.FenceSHA256, PlanSHA256: intent.PlanSHA256, ArchiveSHA256: intent.ArchiveSHA256,
		ProjectionSHA256: intent.ProjectionSHA256, AuthoritySHA256: authoritySHA, ReleaseSHA256: mysqlReverseHash(migrations.ExecutionMySQLScyllaFamilyReturnStageRelease)}
	return want, nil
}
