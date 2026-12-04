package sqlite

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
)

type receipts struct{ tx *sql.Tx }

func Receipts(tx *sql.Tx) storage.ReceiptWriter { return receipts{tx: tx} }

func (r receipts) Find(ctx context.Context, key storage.CommandKey) (storage.Receipt, bool, error) {
	var receipt storage.Receipt
	err := r.tx.QueryRowContext(ctx, `SELECT fingerprint,credential_fingerprint,body FROM command_receipts
		WHERE project=? AND principal=? AND kind=? AND request_id=?`,
		key.Project, key.Principal, key.Kind, key.RequestID).
		Scan(&receipt.Fingerprint, &receipt.CredentialFingerprint, &receipt.Body)
	if errors.Is(err, sql.ErrNoRows) {
		return receipt, false, nil
	}
	return receipt, err == nil, err
}

func (r receipts) Save(ctx context.Context, key storage.CommandKey, receipt storage.Receipt) error {
	_, err := r.tx.ExecContext(ctx, `INSERT INTO command_receipts(project,principal,kind,request_id,fingerprint,credential_fingerprint,body)
		VALUES(?,?,?,?,?,?,?)`, key.Project, key.Principal, key.Kind, key.RequestID, receipt.Fingerprint,
		receipt.CredentialFingerprint, receipt.Body)
	return err
}
