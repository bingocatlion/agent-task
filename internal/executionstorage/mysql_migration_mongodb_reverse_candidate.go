// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

const (
	mongoMySQLReverseCandidateJournal = "execution_mongodb_reverse_migration_batches"
	MongoMySQLReverseDigestFormat     = "mongodb-mysql-typed-settled-history-v1"
	mongoMySQLReverseStageKind        = "mongodb-mysql-reverse-stage"
)

// MongoMySQLReverseSourceProof binds the typed input to the sealed MongoDB
// candidate and the same frozen MySQL instance used in the forward handoff.
type MongoMySQLReverseSourceProof struct {
	ProjectID                   string `json:"projectId"`
	ForwardBatchID              string `json:"forwardBatchId"`
	OriginalMySQLIdentitySHA256 string `json:"originalMySqlIdentitySha256"`
	OriginalMySQLSHA256         string `json:"originalMySqlSha256"`
	MongoCandidateSHA256        string `json:"mongoCandidateSha256"`
	MongoReplicaSetID           string `json:"mongoReplicaSetId"`
	AuthorizationSHA256         string `json:"authorizationSha256"`
	FenceSHA256                 string `json:"fenceSha256"`
	SourceSHA256                string `json:"sourceSha256"`
}

func (proof MongoMySQLReverseSourceProof) validate() error {
	if proof.ProjectID == "" || proof.ForwardBatchID == "" || strings.TrimSpace(proof.ProjectID) != proof.ProjectID ||
		strings.TrimSpace(proof.ForwardBatchID) != proof.ForwardBatchID || strings.ContainsAny(proof.ProjectID+proof.ForwardBatchID, "\x00\t\r\n") {
		return errors.New("MongoDB reverse stage requires the exact authorized project and forward batch")
	}
	for _, digest := range []string{proof.OriginalMySQLIdentitySHA256, proof.OriginalMySQLSHA256, proof.MongoCandidateSHA256,
		proof.AuthorizationSHA256, proof.FenceSHA256, proof.SourceSHA256} {
		if !migrationDigestPattern.MatchString(digest) {
			return errors.New("MongoDB reverse stage requires exact source, authorization, fence and typed plan SHA-256 values")
		}
	}
	replicaSetID, err := hex.DecodeString(proof.MongoReplicaSetID)
	if err != nil || len(replicaSetID) != 12 || proof.MongoReplicaSetID == strings.Repeat("0", 24) ||
		strings.ToLower(proof.MongoReplicaSetID) != proof.MongoReplicaSetID {
		return errors.New("MongoDB reverse stage requires the exact replica-set ID")
	}
	return nil
}

func (proof MongoMySQLReverseSourceProof) DigestBinding(snapshotSHA256 string) []string {
	return []string{MongoMySQLReverseDigestFormat, proof.ProjectID, proof.ForwardBatchID, proof.OriginalMySQLIdentitySHA256,
		proof.OriginalMySQLSHA256, proof.AuthorizationSHA256, proof.FenceSHA256, snapshotSHA256}
}

type MongoMySQLReverseCandidateIntent struct {
	Candidate MySQLReverseCandidate
	Source    MongoMySQLReverseSourceProof
}

func (intent MongoMySQLReverseCandidateIntent) Validate() error {
	if err := intent.Source.validate(); err != nil {
		return err
	}
	return intent.Candidate.validate()
}

type MongoMySQLReverseCandidateReceipt struct {
	Kind                      string                       `json:"kind"`
	Version                   int                          `json:"version"`
	Source                    MongoMySQLReverseSourceProof `json:"source"`
	OriginalMySQLServerSHA256 string                       `json:"originalMySqlServerSha256"`
	MongoSnapshotSHA256       string                       `json:"mongoSnapshotSha256"`
	CandidateIdentitySHA256   string                       `json:"candidateIdentitySha256"`
	DigestFormat              string                       `json:"digestFormat"`
	Counts                    map[string]int               `json:"counts"`
	CompletedAt               time.Time                    `json:"completedAt"`
}

type MongoMySQLReverseCandidateInput struct {
	Proof               MongoMySQLReverseSourceProof
	OriginalServerUUID  string
	MongoSnapshotSHA256 string
	Counts              map[string]int
	Rows                []MySQLReverseStageRow
}

// MongoMySQLReverseCandidateSource invokes its consumer while the original
// MySQL read lock is held. recheck must verify the complete sealed MongoDB
// snapshot and both source fences again before the consumer commits.
type MongoMySQLReverseCandidateSource func(context.Context,
	func(MongoMySQLReverseCandidateInput, func(context.Context) error) error) error

func StageMongoMySQLReverseCandidate(ctx context.Context, candidate *sql.DB, intent MongoMySQLReverseCandidateIntent,
	source MongoMySQLReverseCandidateSource,
) (MongoMySQLReverseCandidateReceipt, error) {
	receipt, err := processMongoMySQLReverseCandidate(ctx, candidate, intent, source, true)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

func VerifyMongoMySQLReverseCandidate(ctx context.Context, candidate *sql.DB, intent MongoMySQLReverseCandidateIntent) (MongoMySQLReverseCandidateReceipt, error) {
	receipt, err := processMongoMySQLReverseCandidate(ctx, candidate, intent, nil, false)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

func processMongoMySQLReverseCandidate(ctx context.Context, candidate *sql.DB, intent MongoMySQLReverseCandidateIntent,
	source MongoMySQLReverseCandidateSource, staging bool,
) (MongoMySQLReverseCandidateReceipt, error) {
	var zero MongoMySQLReverseCandidateReceipt
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	if candidate == nil {
		return zero, errors.New("MongoDB reverse stage requires a dedicated MySQL candidate connection")
	}
	conn, release, err := lockMySQL(ctx, candidate, 0)
	if err != nil {
		return zero, err
	}
	defer release()
	if err := checkMongoMySQLCandidateFence(ctx, conn, intent.Candidate, staging, false); err != nil {
		return zero, err
	}
	steps, err := mysqlPlan()
	if err != nil {
		return zero, err
	}
	audit, err := inspectMySQL(ctx, conn, steps)
	if err != nil {
		return zero, err
	}
	if audit.Version != audit.TargetVersion || len(audit.Pending) != 0 {
		return zero, errors.New("MongoDB reverse stage requires the complete initialized MySQL release catalog")
	}
	isolation := sql.LevelRepeatableRead
	if staging {
		isolation = sql.LevelReadCommitted
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: isolation, ReadOnly: !staging})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	relations := mysqlReverseRelations()
	if err := checkMySQLReverseRowCatalog(ctx, tx, relations); err != nil {
		return zero, err
	}
	if err := checkMySQLReverseJournalTable(ctx, tx, mongoMySQLReverseCandidateJournal); err != nil {
		return zero, err
	}
	receipt, found, err := readMongoMySQLReverseCandidateReceipt(ctx, tx)
	if err != nil {
		return zero, err
	}
	if found {
		if err := verifyMongoMySQLCandidateReceipt(ctx, tx, relations, intent, receipt); err != nil {
			return zero, err
		}
		if err := tx.Commit(); err != nil {
			return zero, err
		}
		if err := checkMongoMySQLCandidateFence(ctx, conn, intent.Candidate, staging, false); err != nil {
			return zero, err
		}
		return receipt, nil
	}
	if !staging {
		return zero, errors.New("MongoDB reverse MySQL candidate has no committed staging receipt")
	}
	if source == nil {
		return zero, errors.New("a new MongoDB reverse MySQL stage requires the sealed MongoDB and frozen original MySQL sources")
	}
	if err := checkMySQLReverseCandidateJournalClosure(ctx, tx, relations, mongoMySQLReverseCandidateJournal, true); err != nil {
		return zero, err
	}
	if err := checkMongoMySQLCandidateFence(ctx, tx, intent.Candidate, true, true); err != nil {
		return zero, err
	}
	committed := false
	err = source(ctx, func(input MongoMySQLReverseCandidateInput, recheck func(context.Context) error) error {
		defer func() {
			if !committed {
				_ = tx.Rollback()
			}
		}()
		if committed {
			return errors.New("MongoDB reverse source published its typed input more than once")
		}
		if recheck == nil {
			return errors.New("MongoDB reverse source requires a final full fence recheck")
		}
		var err error
		receipt, err = stageMongoMySQLCandidateRows(ctx, tx, relations, intent, input)
		if err != nil {
			return err
		}
		if err := checkMongoMySQLCandidateFence(ctx, tx, intent.Candidate, true, true); err != nil {
			return err
		}
		if err := recheck(ctx); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit MongoDB reverse MySQL candidate; retry the exact stage to reconcile: %v", sanitizeMySQLReverseCandidateError(err))
		}
		committed = true
		return nil
	})
	if err != nil {
		return zero, err
	}
	if !committed {
		return zero, errors.New("MongoDB reverse source did not publish a complete typed stage")
	}
	return receipt, nil
}

func stageMongoMySQLCandidateRows(ctx context.Context, tx *sql.Tx, relations []mysqlReverseRelation,
	intent MongoMySQLReverseCandidateIntent, input MongoMySQLReverseCandidateInput,
) (MongoMySQLReverseCandidateReceipt, error) {
	var zero MongoMySQLReverseCandidateReceipt
	if input.Proof != intent.Source || !mysqlReverseServerUUID.MatchString(input.OriginalServerUUID) ||
		!migrationDigestPattern.MatchString(input.MongoSnapshotSHA256) {
		return zero, errors.New("MongoDB reverse source differs from the exact stage intent")
	}
	if input.OriginalServerUUID == intent.Candidate.ServerUUID {
		return zero, errors.New("MongoDB reverse MySQL candidate must be a separate server from the frozen original")
	}
	digest, counts, ordered, err := BindMySQLReverseStageRows(input.Proof.DigestBinding(input.MongoSnapshotSHA256), input.Rows)
	if err != nil {
		return zero, err
	}
	if digest != intent.Source.SourceSHA256 || !maps.Equal(counts, input.Counts) {
		return zero, errors.New("MongoDB reverse candidate received rows outside the exact typed source manifest")
	}
	for _, row := range ordered {
		if err := insertMySQLReverseRow(ctx, tx, relations, row); err != nil {
			return zero, err
		}
	}
	receipt := MongoMySQLReverseCandidateReceipt{Kind: mongoMySQLReverseStageKind, Version: 1, Source: input.Proof,
		OriginalMySQLServerSHA256: mysqlReverseHash(input.OriginalServerUUID), MongoSnapshotSHA256: input.MongoSnapshotSHA256,
		CandidateIdentitySHA256: mysqlReverseCandidateIdentity(intent.Candidate), DigestFormat: MongoMySQLReverseDigestFormat,
		Counts: counts, CompletedAt: time.Now().UTC().Truncate(time.Microsecond)}
	packed, err := json.Marshal(receipt)
	if err != nil {
		return zero, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO `+quoteMySQLReverseName(mongoMySQLReverseCandidateJournal)+`
		(slot, receipt) VALUES (1, CAST(? AS JSON))`, string(packed)); err != nil {
		return zero, err
	}
	stored, found, err := readMongoMySQLReverseCandidateReceipt(ctx, tx)
	if err != nil {
		return zero, err
	}
	storedJSON, err := json.Marshal(stored)
	if err != nil || !found || !bytes.Equal(storedJSON, packed) {
		return zero, errors.New("MongoDB reverse MySQL candidate did not preserve the exact staging receipt")
	}
	if err := verifyMongoMySQLCandidateReceipt(ctx, tx, relations, intent, stored); err != nil {
		return zero, err
	}
	return receipt, nil
}

func readMongoMySQLReverseCandidateReceipt(ctx context.Context, conn mysqlReverseQueries) (MongoMySQLReverseCandidateReceipt, bool, error) {
	var receipt MongoMySQLReverseCandidateReceipt
	found, err := readStrictMongoMySQLReverseReceipt(ctx, conn, mongoMySQLReverseCandidateJournal, &receipt)
	return receipt, found, err
}

func readStrictMongoMySQLReverseReceipt(ctx context.Context, conn mysqlReverseQueries, journal string, receipt any) (bool, error) {
	var raw json.RawMessage
	found, err := readMySQLReverseJournalReceipt(ctx, conn, journal, &raw)
	if err != nil || !found {
		return found, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(receipt); err != nil {
		return false, errors.New("MongoDB reverse MySQL candidate has an invalid journal receipt")
	}
	return true, nil
}

func verifyMongoMySQLCandidateReceipt(ctx context.Context, tx *sql.Tx, relations []mysqlReverseRelation,
	intent MongoMySQLReverseCandidateIntent, receipt MongoMySQLReverseCandidateReceipt,
) error {
	if receipt.Kind != mongoMySQLReverseStageKind || receipt.Version != 1 || receipt.Source != intent.Source ||
		receipt.DigestFormat != MongoMySQLReverseDigestFormat || receipt.CandidateIdentitySHA256 != mysqlReverseCandidateIdentity(intent.Candidate) ||
		receipt.OriginalMySQLServerSHA256 == mysqlReverseHash(intent.Candidate.ServerUUID) ||
		!migrationDigestPattern.MatchString(receipt.OriginalMySQLServerSHA256) ||
		!migrationDigestPattern.MatchString(receipt.MongoSnapshotSHA256) || receipt.CompletedAt.IsZero() {
		return errors.New("MongoDB reverse MySQL candidate has a different immutable stage intent or invalid source provenance")
	}
	if err := checkMySQLReverseCandidateJournalClosure(ctx, tx, relations, mongoMySQLReverseCandidateJournal, false); err != nil {
		return err
	}
	digest, counts, err := digestMySQLReverseBoundRows(ctx, tx, relations, intent.Source.DigestBinding(receipt.MongoSnapshotSHA256))
	if err != nil {
		return err
	}
	if digest != intent.Source.SourceSHA256 || !maps.Equal(counts, receipt.Counts) {
		return errors.New("MongoDB reverse MySQL candidate content differs from the exact typed MongoDB manifest")
	}
	return nil
}

func checkMongoMySQLCandidateFence(ctx context.Context, conn mysqlReverseQueries, candidate MySQLReverseCandidate, staging, writing bool) error {
	account := candidate.ReaderAccount
	if staging {
		account = candidate.WriterAccount
	}
	return checkMongoMySQLCandidateScope(ctx, conn, candidate, account, writing, func(grant, privileges, object string) bool {
		return mongoMySQLCandidateGrant(grant, privileges, object, candidate.Database, staging)
	})
}

func checkMongoMySQLCandidateScope(ctx context.Context, conn mysqlReverseQueries, candidate MySQLReverseCandidate,
	account string, writing bool, operationGrant func(grant, privileges, object string) bool,
) error {
	if err := checkMySQLReverseCandidateMaintenance(ctx, conn, candidate, account, writing); err != nil {
		return err
	}
	canInspectSchemas, canInspectTables := false, false
	if err := checkMySQLReverseGrants(ctx, conn, func(grant string) bool {
		privileges, object, ok := mysqlReverseGrantParts(grant)
		if ok && privileges == "SHOW DATABASES" && object == "*.*" {
			canInspectSchemas = true
			return true
		}
		if ok && privileges == "SELECT" && object == quoteMySQLReverseName(candidate.Database)+".*" {
			canInspectTables = true
		}
		return ok && operationGrant(grant, privileges, object)
	}); err != nil {
		return err
	}
	if !canInspectSchemas || !canInspectTables {
		return errors.New("MongoDB reverse MySQL candidate requires complete schema and table inventory visibility")
	}
	var isolated, foreignJournal bool
	if err := conn.QueryRowContext(ctx, `SELECT NOT EXISTS (SELECT 1 FROM information_schema.SCHEMATA
		WHERE SCHEMA_NAME NOT IN ('mysql','information_schema','performance_schema','sys') AND SCHEMA_NAME <> DATABASE()),
		EXISTS (SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN (?, ?))`,
		mysqlReverseJournal, mysqlReverseHandoffJournal).Scan(&isolated, &foreignJournal); err != nil {
		return err
	}
	if !isolated || foreignJournal {
		return errors.New("MongoDB reverse MySQL candidate requires an isolated execution database with no PostgreSQL reverse journal")
	}
	return nil
}

func mongoMySQLCandidateGrant(grant, privileges, object, database string, staging bool) bool {
	if privileges == "USAGE" || strings.HasPrefix(object, quoteMySQLReverseName(database)+".") {
		return mysqlReverseCandidateJournalGrant(grant, database, mongoMySQLReverseCandidateJournal, staging)
	}
	switch object {
	case "`performance_schema`.`threads`", "`performance_schema`.`replication_connection_configuration`":
		return privileges == "SELECT"
	case "`mysql`.`user`":
		metadata := []string{"account_locked", "create_user_priv", "grant_priv", "host", "super_priv", "user"}
		if !strings.HasPrefix(privileges, "SELECT (") || !strings.HasSuffix(privileges, ")") {
			return false
		}
		columns := strings.Split(strings.TrimSuffix(strings.TrimPrefix(privileges, "SELECT ("), ")"), ", ")
		for i, column := range columns {
			columns[i] = strings.ToLower(strings.Trim(column, "`"))
		}
		slices.Sort(columns)
		return slices.Equal(columns, metadata)
	default:
		return false
	}
}
