// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func returnAuthority(ctx context.Context, tx pgx.Tx, source storage.CutoverReturn) (storage.ReturnAuthority, error) {
	digest, err := readRuntimeOwnerDigest(ctx, tx, source.Tenant)
	if errors.Is(err, pgx.ErrNoRows) {
		return storage.ReturnAuthority{}, errors.New("the PostgreSQL return source must have an active Owner credential")
	}
	if err != nil {
		return storage.ReturnAuthority{}, err
	}
	decoded, err := hex.DecodeString(digest)
	if err != nil || len(decoded) != sha256.Size {
		return storage.ReturnAuthority{}, errors.New("the PostgreSQL return source Owner verifier is invalid")
	}
	rows, err := tx.Query(ctx, `SELECT project_id,key_id,encode(verification_tag,'hex') FROM mantis.plan_content_keys
		WHERE tenant_id=$1 ORDER BY project_id,key_id`, source.Tenant)
	if err != nil {
		return storage.ReturnAuthority{}, err
	}
	defer rows.Close()
	hash := sha256.New()
	encoder := json.NewEncoder(hash)
	out := storage.ReturnAuthority{OwnerProof: storage.ReturnOwnerProof(source, digest)}
	for rows.Next() {
		var entry [3]string
		if err := rows.Scan(&entry[0], &entry[1], &entry[2]); err != nil {
			return storage.ReturnAuthority{}, err
		}
		if err := encoder.Encode(entry); err != nil {
			return storage.ReturnAuthority{}, err
		}
		out.KeyLedgerRows++
	}
	out.KeyLedgerSHA256 = hex.EncodeToString(hash.Sum(nil))
	return out, rows.Err()
}
