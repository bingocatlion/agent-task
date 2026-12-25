// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"errors"

	"github.com/gocql/gocql"
)

// MaintainMySQLScyllaCutoverBusinessDomains installs the v30 directory in an
// offline candidate. With no administrator password, it independently reads
// back the applied receipt and requires the administrator to be locked again.
func MaintainMySQLScyllaCutoverBusinessDomains(ctx context.Context, candidate MySQLScyllaCandidate,
	auditorRole, auditorPassword, apiRole, verifiedCutoverSHA256 string, original, returned *sql.DB,
) (MySQLScyllaCutoverBusinessDomainReceipt, error) {
	var result MySQLScyllaCutoverBusinessDomainReceipt
	if candidate.validateIdentity() != nil || original == nil || returned == nil || original == returned ||
		!mySQLStageRolePattern.MatchString(auditorRole) || !mySQLStageRolePattern.MatchString(apiRole) || auditorRole == apiRole ||
		auditorPassword == "" || candidate.Administrator.Password == auditorPassword || !validMySQLHistorySHA256(verifiedCutoverSHA256) {
		return result, errors.New("ScyllaDB report directory maintenance requires a bound auditor, API role, cutover digest and both frozen MySQL stores")
	}
	install := candidate.Administrator.Password != ""
	cfg := candidate.Administrator
	if !install {
		cfg.Username, cfg.Password = auditorRole, auditorPassword
	}
	session, err := OpenConnection(ctx, cfg)
	if err != nil {
		return result, errors.New("ScyllaDB report directory maintenance connection failed")
	}
	defer session.Close()
	target := &mySQLScyllaTarget{candidate: candidate, admin: session, runs: versionedRunsRepo(session, cfg.Keyspace, catalogMySQLIssueDispatchVersion)}
	plan, err := readCutoverBusinessDomainPlan()
	if err != nil {
		return result, err
	}
	catalog, state, err := target.readCutoverBusinessDomainState(ctx, plan)
	if err != nil {
		return result, err
	}
	evidence, err := target.loadCutoverEvidence(ctx, catalog, auditorRole, auditorPassword, verifiedCutoverSHA256, apiRole, "api")
	if err != nil {
		return result, err
	}
	step := plan[scyllaCutoverBusinessDomainVersion-1]
	batch, err := cutoverBusinessDomainBatch(verifiedCutoverSHA256, step.Migration)
	if err != nil {
		return result, err
	}
	db := catalogDB{session: session, keyspace: cfg.Keyspace}
	err = target.withCutoverEvidence(ctx, original, returned, evidence, func(ctx context.Context, recheck func(context.Context, scyllaCutoverCatalogExtension) error) error {
		for {
			if err := recheck(ctx, state); err != nil {
				return err
			}
			if state.record.version != 0 && state.record.batch != batch {
				return errors.New("ScyllaDB report directory belongs to a different cutover migration batch")
			}
			if state.record.state == catalogApplied {
				result = state.receipt(verifiedCutoverSHA256)
				return nil
			}
			if !install {
				return errors.New("ScyllaDB report directory verification requires an applied v30 release")
			}
			var err error
			expected := state
			preparing := state.record.version == 0
			creating := !preparing && state.tableID == (gocql.UUID{})
			switch {
			case preparing:
				expected.record, err = db.prepareWithBatch(ctx, step, batch)
				if err == nil && (expected.record.batch != batch || expected.record.state != catalogPrepared) {
					err = errors.New("ScyllaDB report directory preparation belongs to a different phase or batch")
				}
			case creating:
				err = db.ensureMigrationSchema(ctx, plan, step)
			default:
				err = db.seal(ctx, state.record)
			}
			if err != nil {
				return err
			}
			_, observed, err := target.readCutoverBusinessDomainState(ctx, plan)
			if err != nil {
				return err
			}
			switch {
			case creating:
				if observed.tableID == (gocql.UUID{}) {
					return errors.New("ScyllaDB report directory table was not created")
				}
				expected.tableID = observed.tableID
			case !preparing:
				expected.record.state = catalogApplied
				expected.record.appliedAt = observed.record.appliedAt
			}
			if observed != expected {
				return errors.New("ScyllaDB report directory changed during installation")
			}
			state = observed
		}
	}, func(ctx context.Context) error {
		if err := target.checkCutoverBusinessDomainMaintenance(ctx, evidence.decision, install); err != nil {
			return err
		}
		return db.requireExecutionOffline(ctx, "cutover report directory")
	})
	if err != nil {
		return MySQLScyllaCutoverBusinessDomainReceipt{}, err
	}
	return result, nil
}

func (target *mySQLScyllaTarget) checkCutoverBusinessDomainMaintenance(ctx context.Context, decision MySQLScyllaCutoverDecision, install bool) error {
	if err := target.checkReturnIngress(ctx); err != nil {
		return err
	}
	admin, auditor := target.candidate.Administrator.Username, target.handoff.returnAuditor
	checkInventory := func() error {
		rows, err := target.admin.QueryWithContext(ctx, "LIST ROLES").Iter().SliceMap()
		if err != nil {
			return err
		}
		locked := map[string]bool{decision.Plan.APIRole: true, decision.Plan.WorkerRole: true}
		maintenance := make([]map[string]any, 0, len(rows))
		for _, row := range rows {
			name, _ := row["role"].(string)
			if locked[name] {
				if row["super"] != false || row["login"] != false {
					return errors.New("ScyllaDB report directory requires both runtime logins disabled")
				}
				delete(locked, name)
				continue
			}
			if name == admin {
				if row["login"] != install {
					return errors.New("ScyllaDB report directory requires the administrator login only during installation")
				}
				row["login"] = false
			}
			maintenance = append(maintenance, row)
		}
		if len(locked) != 0 || !target.validCutoverMaintenanceInventory(maintenance, scyllaCutoverVerify, decision.DecisionRole) {
			return errors.New("ScyllaDB report directory requires the exact offline cutover role inventory")
		}
		return nil
	}
	if err := checkInventory(); err != nil {
		return err
	}
	if err := target.checkReturnAuditorGrants(ctx, auditor); err != nil {
		return err
	}
	clients := target.admin.QueryWithContext(ctx, "SELECT username FROM system.clients").Consistency(gocql.One).Iter()
	var username string
	for clients.Scan(&username) {
		if username != auditor && !(install && username == admin) {
			return errors.Join(errors.New("ScyllaDB report directory requires all runtime and unrelated clients to drain"), clients.Close())
		}
	}
	if err := clients.Close(); err != nil {
		return err
	}
	return checkInventory()
}
