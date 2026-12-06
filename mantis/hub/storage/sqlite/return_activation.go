// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"time"

	"mantis.local/mantis/hub/storage"
)

const cutoverReturnActivationVersion = 53

type returnDestination struct {
	stage      storage.ReturnStage
	activation *storage.ReturnActivation
	ownerProof string
	witness    string
}

// PrepareReturnSeal keeps the destination writer lock through source sealing.
func (s Schema) PrepareReturnSeal(ctx context.Context, owner, keys, graphDir string,
	seal func(storage.ReturnStage, string) error) error {
	tx, err := beginStartupWrite(ctx, s.db)
	if err != nil {
		return err
	}
	// The local transaction only holds the lock. The witness is persisted to
	// disk separately, and the authoritative seal commits in PostgreSQL.
	defer func() { _ = tx.Rollback() }()
	_, target, err := inspectReturnDestination(ctx, tx, owner, keys, graphDir, true)
	if err != nil {
		return err
	}
	return seal(target.stage, target.witness)
}

// ActivateReturn commits the activation marker and releases the local writer
// fence in the same transaction. The PostgreSQL source remains sealed.
func (s Schema) ActivateReturn(ctx context.Context, owner, keys, graphDir string,
	proof func(storage.CutoverReturn) (storage.ReturnSeal, error)) (storage.ReturnActivation, error) {
	var out storage.ReturnActivation
	_, err := s.transact(ctx, nil, func(tx *sql.Tx) (storage.MigrationStatus, error) {
		status, target, err := inspectReturnDestination(ctx, tx, owner, keys, graphDir, false)
		if err != nil {
			return status, err
		}
		seal, err := proof(target.stage.PostgresReturn)
		if err != nil {
			return status, err
		}
		if !seal.Matches(target.stage, target.witness) {
			return status, errors.New("the PostgreSQL seal is for a different SQLite destination, checksum or witness")
		}
		if target.activation != nil {
			out = *target.activation
			if out.Seal != seal {
				return status, errors.New("the SQLite activation receipt does not match the PostgreSQL source seal")
			}
			return status, nil
		}
		out = storage.ReturnActivation{Stage: target.stage, Seal: seal, ActivatedAt: s.now().UTC().Truncate(time.Millisecond)}
		return status, activateReturnInTx(ctx, tx, out, target.ownerProof)
	})
	if err == nil {
		return out, nil
	}
	current, err := s.reconcileCutoverWrite(ctx, CutoverState{}, err, func(ctx context.Context, tx *sql.Tx, current CutoverState) error {
		expected := out.Stage.PostgresReturn
		durable := current.ReturnActivation
		if durable == nil || current.Phase != "writable" || current.Epoch-1 != expected.Epoch || current.CutoverID != expected.CutoverID ||
			durable.Stage.PostgresReturn != expected || durable.Seal != out.Seal || !durable.ActivatedAt.Equal(out.ActivatedAt) {
			return errors.New("the current SQLite authority does not confirm this return activation")
		}
		if _, err := readReturnDestination(ctx, tx, owner); err != nil {
			return err
		}
		witness, err := returnWitness(ctx, tx, durable.Stage.TargetID, false)
		if err != nil {
			return err
		}
		if !durable.Seal.Matches(durable.Stage, witness) {
			return errors.New("the SQLite activation receipt does not match the local destination witness")
		}
		return nil
	})
	if err != nil {
		return storage.ReturnActivation{}, err
	}
	return *current.ReturnActivation, nil
}

func inspectReturnDestination(ctx context.Context, tx *sql.Tx, owner, keys, graphDir string,
	allowCreateWitness bool) (storage.MigrationStatus, returnDestination, error) {
	scripts, err := LoadMigrations()
	if err != nil {
		return storage.MigrationStatus{}, returnDestination{}, err
	}
	status, err := inspectMigrations(ctx, tx, scripts)
	if err != nil {
		return status, returnDestination{}, err
	}
	if status.Version < cutoverReturnActivationVersion || status.Version != status.TargetVersion {
		return status, returnDestination{}, errors.New("restage the PostgreSQL return with the current Hub before releasing write authority")
	}
	target, err := readReturnDestination(ctx, tx, owner)
	if err != nil {
		return status, returnDestination{}, err
	}
	if target.activation == nil {
		if err := VerifyReturnContent(ctx, tx, keys, graphDir); err != nil {
			return status, returnDestination{}, err
		}
	}
	target.witness, err = returnWitness(ctx, tx, target.stage.TargetID, allowCreateWitness && target.activation == nil)
	return status, target, err
}

func readReturnDestination(ctx context.Context, tx *sql.Tx, owner string) (returnDestination, error) {
	activation, proof, err := readReturnActivation(ctx, tx)
	if err != nil {
		return returnDestination{}, err
	}
	if activation != nil {
		if err := verifyReturnOwnerCredential(owner, activation.Stage.PostgresReturn, proof); err != nil {
			return returnDestination{}, err
		}
		return returnDestination{stage: activation.Stage, activation: activation, ownerProof: proof}, nil
	}
	stage, err := readReturnStage(ctx, tx)
	if err != nil {
		return returnDestination{}, err
	}
	state, err := readCutover(ctx, tx)
	if err != nil {
		return returnDestination{}, err
	}
	if stage == nil || len(stage.Deferred) != 0 || stage.PostgresReturn.Epoch == math.MaxInt64 ||
		state.Phase != "frozen" || state.Epoch != stage.PostgresReturn.Epoch || state.CutoverID != stage.PostgresReturn.CutoverID {
		return returnDestination{}, errors.New("SQLite requires a fully staged return with the matching frozen epoch")
	}
	authority, err := readStagedReturnAuthority(ctx, tx, *stage)
	if err != nil {
		return returnDestination{}, err
	}
	if err := verifyReturnOwnerCredential(owner, stage.PostgresReturn, authority.OwnerProof); err != nil {
		return returnDestination{}, err
	}
	if err := verifyReturnTargetRows(ctx, tx, *stage, authority); err != nil {
		return returnDestination{}, err
	}
	return returnDestination{stage: *stage, ownerProof: authority.OwnerProof}, nil
}

func activateReturnInTx(ctx context.Context, tx *sql.Tx, out storage.ReturnActivation, proof string) error {
	receipt, err := json.Marshal(out)
	if err != nil {
		return err
	}
	if err := changeCutoverFences(ctx, tx, false); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO storage_return_activation(id,receipt,owner_proof) VALUES(1,?,?)`, string(receipt), proof); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM storage_return_stage WHERE id=1`); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE storage_cutover SET phase='writable',epoch=epoch+1,changed_at=? WHERE id=1`, out.ActivatedAt.UnixMilli())
	return err
}

func readReturnActivation(ctx context.Context, db cutoverReader) (*storage.ReturnActivation, string, error) {
	var receipt, proof string
	err := db.QueryRowContext(ctx, `SELECT receipt,owner_proof FROM storage_return_activation WHERE id=1`).Scan(&receipt, &proof)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, "", nil
	}
	if err != nil {
		return nil, "", err
	}
	var activation storage.ReturnActivation
	if json.Unmarshal([]byte(receipt), &activation) != nil || !validReturnStage(activation.Stage) ||
		!activation.Seal.Matches(activation.Stage, activation.Seal.WitnessSHA256) ||
		!cutoverDigest.MatchString(activation.Stage.TargetSHA256) || !cutoverDigest.MatchString(activation.Seal.WitnessSHA256) ||
		!cutoverDigest.MatchString(proof) || activation.ActivatedAt.IsZero() {
		return nil, "", errors.New("invalid SQLite return activation receipt")
	}
	return &activation, proof, nil
}

func verifyReturnLocation(ctx context.Context, db *sql.DB) error {
	var recorded bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='storage_return_activation')`).
		Scan(&recorded); err != nil || !recorded {
		return err
	}
	activation, _, err := readReturnActivation(ctx, db)
	if err != nil || activation == nil {
		return err
	}
	witness, err := returnWitness(ctx, db, activation.Stage.TargetID, false)
	if err != nil {
		return err
	}
	if witness != activation.Seal.WitnessSHA256 {
		return errors.New("the activated SQLite return does not belong to this destination")
	}
	return nil
}
