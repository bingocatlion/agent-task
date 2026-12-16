// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"maps"

	"github.com/gocql/gocql"
)

const scyllaRuntimeRestorePublishedKind = "sql065-restore-published"

type MySQLScyllaRuntimeRestorePublication struct {
	Kind                    string            `json:"kind"`
	Version                 int               `json:"version"`
	ProjectID               string            `json:"projectId"`
	BatchID                 gocql.UUID        `json:"batchId"`
	SourceIdentitySHA256    string            `json:"sourceIdentitySha256"`
	SourceSHA256            string            `json:"sourceSha256"`
	PlanSHA256              string            `json:"planSha256"`
	ReadbackSHA256          string            `json:"readbackSha256"`
	PreparationSHA256       string            `json:"preparationSha256"`
	Dispatches              map[string]string `json:"dispatches"`
	RuntimeWriterAuthorized bool              `json:"runtimeWriterAuthorized"`
}

type MySQLScyllaRuntimeRestorePublicationIntent struct {
	Restore                MySQLScyllaRuntimeRestoreCommitIntent
	Readback               MySQLScyllaRuntimeRestoreReadbackReceipt
	VerifiedReadbackSHA256 string
}

// PublishMySQLScyllaRuntimeRestore exposes only the independently verified
// imported batch. The dedicated role must now have access to just the proof
// table. The original project's publication row is never updated.
func PublishMySQLScyllaRuntimeRestore(ctx context.Context, candidate MySQLScyllaCandidate, auditorPassword, publisherPassword string,
	original, returned *sql.DB, handoff MySQLScyllaHandoffIntent, registration RecoveryRegistration,
	intent MySQLScyllaRuntimeRestorePublicationIntent,
) (MySQLScyllaRuntimeRestorePublication, error) {
	if publisherPassword == "" || publisherPassword == auditorPassword {
		return MySQLScyllaRuntimeRestorePublication{}, errScyllaRuntimeRestoreRole
	}
	return withRuntimeRestorePublication(ctx, candidate, auditorPassword, publisherPassword, original, returned, handoff, registration, intent, true)
}

func VerifyMySQLScyllaRuntimeRestorePublication(ctx context.Context, candidate MySQLScyllaCandidate, auditorPassword string,
	original, returned *sql.DB, handoff MySQLScyllaHandoffIntent, registration RecoveryRegistration,
	intent MySQLScyllaRuntimeRestorePublicationIntent,
) (MySQLScyllaRuntimeRestorePublication, error) {
	return withRuntimeRestorePublication(ctx, candidate, auditorPassword, "", original, returned, handoff, registration, intent, false)
}

func withRuntimeRestorePublication(ctx context.Context, candidate MySQLScyllaCandidate, auditorPassword, publisherPassword string,
	original, returned *sql.DB, handoff MySQLScyllaHandoffIntent, registration RecoveryRegistration,
	intent MySQLScyllaRuntimeRestorePublicationIntent, writable bool,
) (MySQLScyllaRuntimeRestorePublication, error) {
	var publication MySQLScyllaRuntimeRestorePublication
	err := withMySQLScyllaRuntimeHistoricalRestore(ctx, candidate, auditorPassword, original, returned, handoff, registration, intent.Restore, writable,
		func(ctx context.Context, auditor *mySQLScyllaTarget, prepared scyllaRuntimeRestorePrepared, checkFences func(context.Context) error) error {
			plan, inventory := prepared.plan, prepared.native
			journal, err := newScyllaRuntimeRestoreJournal(plan, intent.Restore.Restorer)
			if err != nil {
				return err
			}
			publication, err = inventory.newRuntimeRestorePublication(plan, journal, intent.Readback, intent.VerifiedReadbackSHA256)
			if err != nil {
				return err
			}
			check := func(ctx context.Context) error {
				if err := checkFences(ctx); err != nil {
					return err
				}
				return auditor.checkRuntimeRestoreAuditor(ctx, plan)
			}
			verify := func(requirePublished bool) error {
				return inventory.verifyRuntimeNativeRows(ctx, plan, intent.Restore.VerifiedPlanSHA256, check,
					func(ctx context.Context, capture scyllaReverseRowCapture) (map[string]gocql.UUID, error) {
						return journal.scanPublication(ctx, inventory, auditor, plan, true, &publication, requirePublished, capture)
					})
			}
			if writable {
				if err := verify(false); err != nil {
					return err
				}
				if err := publication.writeWithRuntimePublisher(ctx, auditor, plan, publisherPassword, check); err != nil {
					return err
				}
			}
			if err := verify(true); err != nil {
				return err
			}
			return publication.verifyDispatchReadback(ctx, auditor.runs, plan.Binding.Source.Keyspace, plan.Runs)
		})
	if err != nil {
		return MySQLScyllaRuntimeRestorePublication{}, err
	}
	return publication, nil
}

func (publication MySQLScyllaRuntimeRestorePublication) writeWithRuntimePublisher(ctx context.Context, auditor *mySQLScyllaTarget,
	plan MySQLScyllaRuntimeRestorePlan, password string, checkFences func(context.Context) error,
) error {
	config := auditor.candidate.Administrator
	config.Username, config.Password = auditor.handoff.returnRestorer, password
	session, err := OpenConnection(ctx, config)
	if err != nil {
		return err
	}
	defer session.Close()
	resource := "<table " + config.Keyspace + "." + mySQLStageRowsTable + ">"
	want := map[[2]string]bool{{resource, "SELECT"}: true, {resource, "MODIFY"}: true}
	if err := checkFences(ctx); err != nil {
		return err
	}
	if err := checkScyllaRuntimeRestorerGrants(ctx, session, config.Username, want); err != nil {
		return err
	}
	_, version := scyllaReturnSnapshotVersions(plan.Binding.Source.Format)
	writer := &mySQLScyllaTarget{candidate: auditor.candidate, runs: versionedRunsRepo(session, config.Keyspace, version)}
	if err := publication.write(ctx, writer); err != nil {
		return err
	}
	if err := checkScyllaRuntimeRestorerGrants(ctx, session, config.Username, want); err != nil {
		return err
	}
	return checkFences(ctx)
}

func (publication MySQLScyllaRuntimeRestorePublication) verifyDispatchReadback(ctx context.Context, repo *RunsRepo, keyspace string, runs []MySQLScyllaRuntimeRestoreRun) error {
	artifacts := &ArtifactsRepo{runs: repo, blobs: qualifiedTable(keyspace, artifactBlobTable), chunks: qualifiedTable(keyspace, artifactChunkTable)}
	for _, expected := range runs {
		run, err := repo.RunForDispatch(publication.ProjectID, expected.DispatchKey, expected.Fingerprint)
		if err != nil || run.ID != expected.RunID || len(run.Artifacts) != expected.Artifacts {
			return errors.New("SQL 065 did not read back the original published dispatch and artifact references")
		}
		approvals := 0
		for _, node := range run.Nodes {
			if node.Approval != nil {
				approvals++
			}
		}
		if approvals != expected.Approvals {
			return errors.New("SQL 065 did not read back the original published approval evidence")
		}
		for _, reference := range run.Artifacts {
			artifact, reader, err := artifacts.OpenArtifactContent(ctx, run.ID, reference.ID)
			if err != nil {
				return errors.New("SQL 065 could not open the original published artifact")
			}
			digest := sha256.New()
			size, streamErr := io.Copy(digest, reader)
			if closeErr := reader.Close(); streamErr != nil || closeErr != nil || artifact.ID != reference.ID || artifact.RunID != run.ID ||
				artifact.BlobID != reference.BlobID || size != reference.Size || hex.EncodeToString(digest.Sum(nil)) != reference.SHA256 {
				return errors.New("SQL 065 did not read back the original published artifact identity and bytes")
			}
		}
	}
	return nil
}

func (i *scyllaRuntimeRestoreNativeInventory) newRuntimeRestorePublication(plan MySQLScyllaRuntimeRestorePlan,
	journal scyllaRuntimeRestoreJournal, readback MySQLScyllaRuntimeRestoreReadbackReceipt, verifiedReadbackSHA string,
) (MySQLScyllaRuntimeRestorePublication, error) {
	var zero MySQLScyllaRuntimeRestorePublication
	digest, err := hashMySQLScyllaReport(readback)
	if err != nil || !validMySQLHistorySHA256(verifiedReadbackSHA) || digest != verifiedReadbackSHA ||
		readback.Kind != "scylladb-mysql-runtime-restore-readback" || readback.Version != 1 || readback.RuntimeWriterAuthorized ||
		readback.Binding != plan.Binding || readback.AuthoritySHA256 != plan.AuthoritySHA256 || readback.AuditSHA256 != plan.AuditSHA256 ||
		readback.SourceBindingSHA256 != plan.SourceBindingSHA256 || readback.PlanSHA256 != plan.PlanSHA256 ||
		readback.NativeBaselineSHA256 != plan.NativeBaselineSHA256 || readback.NativeRowsSHA256 != plan.NativeRowsSHA256 ||
		readback.ArchivedHistorySHA256 != plan.ArchivedHistorySHA256 || readback.PreparationSHA256 != journal.sha ||
		!maps.Equal(readback.NativeRowCounts, plan.NativeRowCounts) || !maps.Equal(readback.ArchivedHistoryRows, plan.ArchivedHistoryRows) ||
		len(i.dispatches) == 0 || len(i.dispatches) != len(plan.Runs) {
		return zero, errors.New("SQL 065 historical publication requires the exact independently verified complete readback")
	}
	publication := i.runtimeRestorePublication(plan, journal, verifiedReadbackSHA)
	if _, err := publication.wire(); err != nil {
		return zero, err
	}
	return publication, nil
}

func (i *scyllaRuntimeRestoreNativeInventory) runtimeRestorePublication(plan MySQLScyllaRuntimeRestorePlan,
	journal scyllaRuntimeRestoreJournal, readbackSHA string,
) MySQLScyllaRuntimeRestorePublication {
	return MySQLScyllaRuntimeRestorePublication{Kind: scyllaRuntimeRestorePublishedKind, Version: 1,
		ProjectID: plan.Binding.Source.ProjectID, BatchID: journal.batch, SourceIdentitySHA256: plan.Binding.CandidateIdentitySHA256,
		SourceSHA256: plan.CandidateRowsSHA256, PlanSHA256: plan.PlanSHA256, ReadbackSHA256: readbackSHA,
		PreparationSHA256: journal.sha, Dispatches: maps.Clone(i.dispatches)}
}

func (publication MySQLScyllaRuntimeRestorePublication) valid() bool {
	if publication.Kind != scyllaRuntimeRestorePublishedKind || publication.Version != 1 || publication.RuntimeWriterAuthorized ||
		!validProjectID(publication.ProjectID) || publication.BatchID == (gocql.UUID{}) ||
		!validMySQLHistorySHA256(publication.SourceIdentitySHA256) || !validMySQLHistorySHA256(publication.SourceSHA256) ||
		!validMySQLHistorySHA256(publication.PlanSHA256) || !validMySQLHistorySHA256(publication.ReadbackSHA256) ||
		!validMySQLHistorySHA256(publication.PreparationSHA256) || len(publication.Dispatches) == 0 || len(publication.Dispatches) > mySQLStageMaxRows {
		return false
	}
	for address, digest := range publication.Dispatches {
		if _, err := commandAddress(runIDPrefix + address); err != nil || !validMySQLHistorySHA256(digest) {
			return false
		}
	}
	return true
}

func (r *RunsRepo) requireSQL065HistoricalPublication(ctx context.Context, command runCommand) error {
	origin := command.mySQLOrigin
	if r.mySQLStageRows == "" || origin == nil || origin.Unkeyed || command.state != commandActive {
		return errMySQLRunImportInvalid
	}
	var project, digest string
	var body []byte
	query := "SELECT source_id,digest,data FROM " + r.mySQLStageRows + " WHERE batch_id=? AND kind=? AND position=0"
	err := r.query(ctx, query, origin.BatchID, scyllaRuntimeRestorePublishedKind).Consistency(gocql.LocalSerial).Scan(&project, &digest, &body)
	if errors.Is(err, gocql.ErrNotFound) {
		return errMySQLRunImportInvalid
	}
	if err != nil {
		return catalogFailure(ctx, "could not read SQL 065 historical publication")
	}
	return verifySQL065HistoricalPublication(command, project, digest, body)
}

func (publication MySQLScyllaRuntimeRestorePublication) wire() ([]byte, error) {
	body, err := json.Marshal(publication)
	if err != nil || !publication.valid() || len(body) > maxRunGraphBytes {
		return nil, errScyllaRuntimeRestorePlan
	}
	return body, nil
}

func (publication MySQLScyllaRuntimeRestorePublication) write(ctx context.Context, target *mySQLScyllaTarget) error {
	body, err := publication.wire()
	if err != nil {
		return err
	}
	return target.stageRow(ctx, publication.BatchID, scyllaRuntimeRestorePublishedKind, 0, publication.ProjectID, body)
}

func (publication MySQLScyllaRuntimeRestorePublication) match(row ScyllaMySQLReverseNativeRow) (bool, error) {
	if row.Table != mySQLStageRowsTable || row.text("kind") != scyllaRuntimeRestorePublishedKind {
		return false, nil
	}
	body, err := publication.wire()
	if err != nil || !bytes.Equal(row.cell("batch_id"), publication.BatchID[:]) || len(row.cell("position")) != 8 ||
		row.number("position") != 0 || row.text("source_id") != publication.ProjectID ||
		row.text("digest") != artifactDigest(body) || !bytes.Equal(row.cell("data"), body) {
		return false, errScyllaRuntimeRestorePlan
	}
	return true, nil
}

func verifySQL065HistoricalPublication(command runCommand, project, digest string, body []byte) error {
	origin := command.mySQLOrigin
	if origin == nil || origin.Unkeyed || command.state != commandActive || project != command.projectID ||
		len(body) > maxRunGraphBytes || artifactDigest(body) != digest {
		return errMySQLRunImportInvalid
	}
	var publication MySQLScyllaRuntimeRestorePublication
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&publication) != nil || decoder.Decode(new(any)) != io.EOF || !publication.valid() ||
		publication.ProjectID != project || publication.BatchID != origin.BatchID ||
		publication.SourceIdentitySHA256 != origin.SourceIdentitySHA256 || publication.SourceSHA256 != origin.SourceSHA256 ||
		publication.Dispatches[command.address] != mySQLDispatchIdentityDigest(command) {
		return errMySQLRunImportInvalid
	}
	canonical, err := publication.wire()
	if err != nil || !bytes.Equal(body, canonical) {
		return errMySQLRunImportInvalid
	}
	return nil
}
