// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const (
	mySQLRunAliasTable          = "mantis_execution_mysql_run_aliases"
	mySQLRunPublicationTable    = "mantis_execution_mysql_run_publications"
	mySQLDispatchOriginVersion  = 1
	mySQLProjectOriginVersion   = 2
	maxMySQLDispatchOriginBytes = 1024
)

var (
	errMySQLRunImportPending = errors.New("ScyllaDB MySQL dispatch import has not been published")
	errMySQLRunImportInvalid = errors.New("invalid ScyllaDB MySQL dispatch import evidence")
)

// A historical command retains the original SQL dispatch identity in the
// same partition that exclusively owns its project and dispatch key.
type mySQLDispatchOrigin struct {
	Version              int        `json:"version"`
	OriginalRunID        string     `json:"originalRunId"`
	CreatedAtNS          int64      `json:"createdAtNs"`
	BatchID              gocql.UUID `json:"batchId"`
	SourceIdentitySHA256 string     `json:"sourceIdentitySha256"`
	SourceSHA256         string     `json:"sourceSha256"`
	Unkeyed              bool       `json:"unkeyed,omitempty"`
}

func validMySQLRunID(id string) bool {
	return id != "" && len(id) <= utf8.UTFMax*64 && utf8.ValidString(id) && utf8.RuneCountInString(id) <= 64 &&
		strings.TrimSpace(id) == id && !strings.ContainsRune(id, 0) && !strings.HasPrefix(id, runIDPrefix)
}

func validMySQLHistorySHA256(digest string) bool {
	return digest != "" && canonicalSHA256(digest) == digest
}

func decodeMySQLDispatchOrigin(raw []byte, command runCommand) (*mySQLDispatchOrigin, error) {
	var origin mySQLDispatchOrigin
	if len(raw) > maxMySQLDispatchOriginBytes || json.Unmarshal(raw, &origin) != nil ||
		(origin.Version != mySQLDispatchOriginVersion && origin.Version != mySQLProjectOriginVersion) || origin.BatchID == (gocql.UUID{}) || origin.CreatedAtNS <= 0 ||
		!validMySQLHistorySHA256(origin.SourceIdentitySHA256) || !validMySQLHistorySHA256(origin.SourceSHA256) ||
		command.version != 1 {
		return nil, errMySQLRunImportInvalid
	}
	if origin.Unkeyed {
		if origin.Version != mySQLProjectOriginVersion || !validProjectID(command.projectID) ||
			!validMySQLRunID(origin.OriginalRunID) || command.state != commandActive || command.key != "" || command.fingerprint != "" ||
			command.address != mySQLUnkeyedRunAddress(command.projectID, origin.OriginalRunID) {
			return nil, errMySQLRunImportInvalid
		}
		return &origin, nil
	}
	if !dispatchKeyPattern.MatchString(command.key) {
		return nil, errMySQLRunImportInvalid
	}
	switch command.state {
	case commandSealed:
		if origin.OriginalRunID != "" || command.fingerprint != "" {
			return nil, errMySQLRunImportInvalid
		}
	case commandActive, commandDeleted:
		if !validMySQLRunID(origin.OriginalRunID) || !validMySQLHistorySHA256(command.fingerprint) {
			return nil, errMySQLRunImportInvalid
		}
	default:
		return nil, errMySQLRunImportInvalid
	}
	return &origin, nil
}

// An unkeyed SQL Run occupies a private address domain. The native dispatch
// hash starts with a four-byte project length, while this frame starts with '['.
func mySQLUnkeyedRunAddress(project, originalRunID string) string {
	frame, _ := json.Marshal([]string{"mysql-scylla-unkeyed-run-v2", project, originalRunID})
	sum := sha256.Sum256(frame)
	return commandDigest.EncodeToString(sum[:])
}

func (command runCommand) publicRunID() (string, error) {
	if command.mySQLOrigin != nil && command.mySQLOrigin.Unkeyed {
		return command.mySQLOrigin.OriginalRunID, nil
	}
	id, err := runIDForCommand(command.projectID, command.key)
	if err != nil || id != runIDPrefix+command.address {
		return "", errors.New("invalid ScyllaDB run command coordinates")
	}
	if command.mySQLOrigin != nil {
		return command.mySQLOrigin.OriginalRunID, nil
	}
	return id, nil
}

type mySQLRunAlias struct {
	address          string
	batch, operation gocql.UUID
}

func (r *RunsRepo) readMySQLRunAlias(ctx context.Context, id string) (mySQLRunAlias, error) {
	if r.mySQLRunAliases == "" || !validMySQLRunID(id) {
		return mySQLRunAlias{}, runstore.ErrRunDispatchNotFound
	}
	var alias mySQLRunAlias
	query := "SELECT command_id,batch_id,operation_id FROM " + r.mySQLRunAliases + " WHERE run_id=?"
	err := r.query(ctx, query, id).Consistency(gocql.LocalSerial).Scan(&alias.address, &alias.batch, &alias.operation)
	if errors.Is(err, gocql.ErrNotFound) {
		return mySQLRunAlias{}, runstore.ErrRunDispatchNotFound
	}
	if err != nil {
		return mySQLRunAlias{}, catalogFailure(ctx, "could not read ScyllaDB MySQL Run ID")
	}
	if _, err := commandAddress(runIDPrefix + alias.address); err != nil ||
		alias.batch == (gocql.UUID{}) || alias.operation == (gocql.UUID{}) {
		return mySQLRunAlias{}, errMySQLRunImportInvalid
	}
	return alias, nil
}

func (alias mySQLRunAlias) matches(command runCommand, id string) bool {
	return command.mySQLOrigin != nil && command.mySQLOrigin.OriginalRunID == id &&
		alias.address == command.address && alias.batch == command.mySQLOrigin.BatchID && alias.operation == command.operation
}

func mySQLDispatchIdentityDigest(command runCommand) string {
	origin := command.mySQLOrigin
	fields := []any{"mysql-dispatch-origin", origin.Version, command.projectID, command.key,
		command.address, command.state, command.fingerprint, command.operation.String(), origin.OriginalRunID,
		origin.CreatedAtNS, origin.BatchID.String(), origin.SourceIdentitySHA256, origin.SourceSHA256,
		command.run.Status, command.run.Generation}
	if origin.Version == mySQLProjectOriginVersion {
		fields = append(fields, origin.Unkeyed)
	}
	identity, _ := json.Marshal(fields)
	return artifactDigest(identity)
}

// The project receipt is a final visibility fence for all of its prepared
// keys. A multi-partition batch cannot provide this guarantee in ScyllaDB.
func (r *RunsRepo) requireMySQLRunPublication(ctx context.Context, command runCommand) error {
	origin := command.mySQLOrigin
	if origin == nil {
		return nil
	}
	var batch gocql.UUID
	var sourceIdentity, sourceSHA string
	var manifest []byte
	query := "SELECT batch_id,source_identity_sha256,source_sha256,dispatch_manifest FROM " +
		r.mySQLRunPublications + " WHERE project_id=?"
	err := r.query(ctx, query, command.projectID).Consistency(gocql.LocalSerial).Scan(&batch, &sourceIdentity, &sourceSHA, &manifest)
	if errors.Is(err, gocql.ErrNotFound) {
		return errMySQLRunImportPending
	}
	if err != nil {
		return catalogFailure(ctx, "could not read ScyllaDB MySQL import publication")
	}
	if batch != origin.BatchID {
		return r.requireSQL065HistoricalPublication(ctx, command)
	}
	var dispatches map[string]string
	if sourceIdentity != origin.SourceIdentitySHA256 || sourceSHA != origin.SourceSHA256 ||
		len(manifest) > maxRunGraphBytes || json.Unmarshal(manifest, &dispatches) != nil || dispatches[command.address] != mySQLDispatchIdentityDigest(command) {
		return errMySQLRunImportInvalid
	}
	return nil
}

func (r *RunsRepo) requireMySQLDispatchVisibility(ctx context.Context, command runCommand) error {
	if err := r.requireMySQLRunPublication(ctx, command); err != nil {
		return err
	}
	if command.mySQLOrigin == nil || command.mySQLOrigin.OriginalRunID == "" {
		return nil
	}
	id := command.mySQLOrigin.OriginalRunID
	alias, err := r.readMySQLRunAlias(ctx, id)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) || err == nil && !alias.matches(command, id) {
		return errMySQLRunImportInvalid
	}
	return err
}

// Native IDs keep their original single-partition lookup. A MySQL ID must
// also match its exact alias and the project's publication receipt.
func (r *RunsRepo) readPublicRunCommand(ctx context.Context, id, projection string, readNative bool) (runCommand, error) {
	if address, err := commandAddress(id); err == nil {
		command, err := r.readCommandProjectionWithNative(ctx, address, projection, readNative)
		if command.mySQLOrigin != nil {
			return runCommand{}, runstore.ErrRunDispatchNotFound
		}
		return command, err
	}
	alias, err := r.readMySQLRunAlias(ctx, id)
	if err != nil {
		return runCommand{}, err
	}
	command, err := r.readCommandProjectionWithNative(ctx, alias.address, projection, readNative)
	if err != nil {
		return runCommand{}, err
	}
	if !alias.matches(command, id) {
		return runCommand{}, runstore.ErrRunDispatchNotFound
	}
	if err := r.requireMySQLRunPublication(ctx, command); err != nil {
		if errors.Is(err, errMySQLRunImportPending) {
			err = runstore.ErrRunDispatchNotFound
		}
		return runCommand{}, err
	}
	return command, nil
}

// HistoricalDispatchSettled verifies the original settled MySQL dispatch
// proof without requiring a Runner ticket minted by the ScyllaDB scheduler.
func (r *RunsRepo) HistoricalDispatchSettled(ctx context.Context, run domain.Run) (bool, error) {
	if r.mySQLRunAliases == "" || !validMySQLRunID(run.ID) {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	command, err := r.readPublicRunCommand(ctx, run.ID, "", false)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return command.mySQLOrigin != nil && command.state == commandActive && command.projectID == run.ExecutionContext.ProjectID &&
		command.run.Status == run.Status && domain.TerminalRunStatus(command.run.Status), nil
}
