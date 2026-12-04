// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"

	"mantis.local/mantis/hub/storage"
)

func (s Schema) VerifyReturnOwner(ctx context.Context, credential string) error {
	state, err := s.Cutover(ctx)
	if err != nil {
		return err
	}
	if state.ReturnActivation != nil {
		activation, proof, err := readReturnActivation(ctx, s.db)
		if err != nil {
			return err
		}
		if activation == nil {
			return errors.New("the SQLite return activation receipt is missing")
		}
		return verifyReturnOwnerCredential(credential, activation.Stage.PostgresReturn, proof)
	}
	if state.ReturnStage == nil {
		return nil
	}
	authority, err := readStagedReturnAuthority(ctx, s.db, *state.ReturnStage)
	if err != nil {
		return err
	}
	if err := verifyReturnOwnerCredential(credential, state.ReturnStage.PostgresReturn, authority.OwnerProof); err != nil {
		return err
	}
	return VerifyReturnTargetRows(ctx, s.db, *state.ReturnStage)
}

func verifyReturnOwnerCredential(credential string, source storage.CutoverReturn, proof string) error {
	digest := sha256.Sum256([]byte(credential))
	expected := storage.ReturnOwnerProof(source, hex.EncodeToString(digest[:]))
	if subtle.ConstantTimeCompare([]byte(proof), []byte(expected)) != 1 {
		return errors.New("the configured Owner credential does not match the PostgreSQL return source")
	}
	return nil
}

func readStagedReturnAuthority(ctx context.Context, db cutoverReader, stage storage.ReturnStage) (storage.ReturnAuthority, error) {
	if stage.Reconciled["runtime_owners"] != 1 || !cutoverDigest.MatchString(stage.TargetSHA256) {
		return storage.ReturnAuthority{}, errors.New("restage this PostgreSQL return before using it with the current Hub")
	}
	var out storage.ReturnAuthority
	if err := db.QueryRowContext(ctx, `SELECT owner_proof,source_key_ledger_sha256 FROM storage_return_stage WHERE id=1`).
		Scan(&out.OwnerProof, &out.KeyLedgerSHA256); err != nil {
		return out, err
	}
	out.KeyLedgerRows = stage.Reconciled["plan_content_keys"]
	if !cutoverDigest.MatchString(out.OwnerProof) || !cutoverDigest.MatchString(out.KeyLedgerSHA256) || out.KeyLedgerRows < 0 {
		return out, errors.New("the SQLite return stage authority records are invalid")
	}
	return out, nil
}
