// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"slices"

	"github.com/go-sql-driver/mysql"
)

// ConnectScyllaMySQLFamilyRuntime opens only the account named for this role
// in the terminal decision. Every new connection checks the same decision;
// only startup contacts the frozen predecessors and the sealed ScyllaDB.
func ConnectScyllaMySQLFamilyRuntime(ctx context.Context, dsn string, caPEM []byte, role, authoritySHA string,
	catalog []string, verifySource func(context.Context, string) error,
) (*sql.DB, error) {
	if !migrationDigestPattern.MatchString(authoritySHA) || verifySource == nil || role != "api" && role != "worker" {
		return nil, ErrScyllaMySQLFamilyRuntimeAuthority
	}
	config, err := newScyllaMySQLRuntimeTLSConfig(dsn, caPEM)
	if err != nil {
		return nil, err
	}
	connector, err := mysql.NewConnector(config)
	if err != nil {
		return nil, ErrScyllaMySQLRuntimeSession
	}
	tlsIdentity := scyllaMySQLRuntimeTLSIdentity(config.TLS.ServerName, caPEM)
	catalog = slices.Clone(catalog)
	db := openScyllaMySQLRuntimePool(connector, func(ctx context.Context, conn *sql.Conn) error {
		_, err := checkScyllaMySQLFamilyRuntimeSession(ctx, conn, role, authoritySHA, tlsIdentity, catalog)
		return err
	})
	if err := verifyScyllaMySQLFamilyRuntimeStartup(ctx, db, role, authoritySHA, tlsIdentity, catalog, verifySource); err != nil {
		db.Close()
		return nil, sanitizeMySQLReverseCandidateError(err)
	}
	return db, nil
}

func verifyScyllaMySQLFamilyRuntimeStartup(ctx context.Context, db *sql.DB, role, authoritySHA, tlsIdentity string,
	catalog []string, verifySource func(context.Context, string) error,
) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	before, err := checkScyllaMySQLFamilyRuntimeSession(ctx, conn, role, authoritySHA, tlsIdentity, catalog)
	if err != nil {
		return err
	}
	if err := verifySource(ctx, before.SourceFenceSHA256); err != nil {
		return err
	}
	after, err := checkScyllaMySQLFamilyRuntimeSession(ctx, conn, role, authoritySHA, tlsIdentity, catalog)
	if err != nil || after != before {
		return ErrScyllaMySQLFamilyRuntimeAuthority
	}
	return nil
}

func checkScyllaMySQLFamilyRuntimeSession(ctx context.Context, conn *sql.Conn, role, authoritySHA, tlsIdentity string,
	catalog []string,
) (ScyllaMySQLFamilyRuntimeAuthority, error) {
	var zero ScyllaMySQLFamilyRuntimeAuthority
	var uuid, database, account string
	var safe bool
	if err := conn.QueryRowContext(ctx, `SELECT @@GLOBAL.server_uuid, DATABASE(), CURRENT_USER(),
		CURRENT_ROLE() = 'NONE' AND @@GLOBAL.mandatory_roles = '' AND
		NOT @@GLOBAL.read_only AND NOT @@GLOBAL.super_read_only AND
		@@GLOBAL.event_scheduler IN ('OFF','DISABLED') AND @@GLOBAL.innodb_flush_log_at_trx_commit=1
		AND (NOT @@GLOBAL.log_bin OR @@GLOBAL.sync_binlog=1)`).Scan(&uuid, &database, &account, &safe); err != nil || !safe {
		return zero, ErrScyllaMySQLRuntimeSession
	}
	var status, cipher string
	if err := conn.QueryRowContext(ctx, `SHOW SESSION STATUS LIKE 'Ssl_cipher'`).Scan(&status, &cipher); err != nil || status != "Ssl_cipher" || cipher == "" {
		return zero, ErrScyllaMySQLRuntimeSession
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	journal, err := readFamilyMaterializationJournal(ctx, tx)
	if err != nil {
		return zero, err
	}
	identity := mysqlReverseCandidateIdentity(MySQLReverseCandidate{ServerUUID: uuid, Database: database})
	grants, err := scyllaMySQLFamilyRuntimeRole(journal, role, authoritySHA, tlsIdentity, identity, account, catalog)
	if err != nil {
		return zero, err
	}
	if err := checkScyllaMySQLCurrentRuntimeGrants(ctx, tx, database, grants); err != nil {
		return zero, err
	}
	if err := tx.Commit(); err != nil {
		return zero, err
	}
	return journal.authority, nil
}

func scyllaMySQLFamilyRuntimeRole(journal scyllaFamilyMaterializationJournal, role, authoritySHA, tlsIdentity, identity, account string,
	catalog []string,
) (ScyllaMySQLFirstWriteRoleGrants, error) {
	var zero ScyllaMySQLFirstWriteRoleGrants
	authority := journal.authority
	if !authority.matches(journal.applied) || journal.rolledBack.Kind != "" || authority.CandidateIdentitySHA256 != identity || authority.TLSIdentitySHA256 != tlsIdentity {
		return zero, ErrScyllaMySQLFamilyRuntimeAuthority
	}
	digest, err := mysqlReverseReceiptSHA256(authority)
	if err != nil || digest != authoritySHA {
		return zero, ErrScyllaMySQLFamilyRuntimeAuthority
	}
	plan, err := planScyllaMySQLFamilyRuntimeGrants(catalog, authority.APIAccount, authority.WorkerAccount)
	if err != nil {
		return zero, err
	}
	grantSHA, err := mysqlReverseReceiptSHA256(plan)
	if err != nil || grantSHA != authority.GrantManifestSHA256 {
		return zero, ErrScyllaMySQLFamilyRuntimeAuthority
	}
	switch {
	case role == "api" && plan.API.Account == account:
		return plan.API, nil
	case role == "worker" && plan.Worker.Account == account:
		return plan.Worker, nil
	default:
		return zero, ErrScyllaMySQLRuntimeSession
	}
}
