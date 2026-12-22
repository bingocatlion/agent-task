// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeCatalog = (*Schema)(nil)

func (s *Schema) BootstrapRuntimeOwner(ctx context.Context, tenant, credential string) error {
	if !identifier.MatchString(tenant) || len(credential) < storage.MinScyllaOwnerCredentialLength {
		return claimFault("VALIDATION", "A tenant identifier and Owner credential are required.")
	}
	if len(credential) < 32 {
		stage, err := s.CutoverTarget(ctx)
		if err != nil {
			return err
		}
		if stage.Tenant == tenant && stage.Phase == "staged" && stage.MongoSource != nil {
			return s.authenticateFrozenRuntimeOwner(ctx, tenant, credential)
		}
		if stage.ScyllaSeal == nil || stage.Phase != "active" || stage.Tenant != tenant {
			return claimFault("VALIDATION", "A tenant identifier and Owner credential are required.")
		}
		return requireScyllaCutoverOwner(ctx, s.pool, tenant, credential)
	}
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		return bootstrapRuntimeOwner(ctx, tx, tenant, credential)
	})
	if !returnIsFrozen(err) {
		var frozen *storage.TaskClaimError
		if !errors.As(err, &frozen) || frozen.Code != "STORAGE_FROZEN" || frozen.Message != stagedTargetFrozenMessage {
			return err
		}
		stage, auditErr := s.CutoverTarget(ctx)
		if auditErr != nil {
			return auditErr
		}
		if stage.Tenant != tenant || stage.MongoSource == nil || (stage.Phase != "staged" && stage.Phase != "copy-frozen") {
			return err
		}
	}
	return s.authenticateFrozenRuntimeOwner(ctx, tenant, credential)
}

func (s *Schema) authenticateFrozenRuntimeOwner(ctx context.Context, tenant, credential string) error {
	return authenticateFrozenRuntimeOwner(ctx, s.pool, tenant, credential)
}

func authenticateFrozenRuntimeOwner(ctx context.Context, db catalog, tenant, credential string) error {
	// A frozen database may serve only its existing Owner and Agent grants.
	digest, err := readRuntimeOwnerDigest(ctx, db, tenant)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if subtle.ConstantTimeCompare([]byte(digest), []byte(credentialDigest(credential))) != 1 {
		return claimFault("FORBIDDEN", "Configured Owner credential does not match this frozen tenant.")
	}
	return nil
}

func readRuntimeOwnerDigest(ctx context.Context, db catalog, tenant string) (string, error) {
	var digest string
	err := db.QueryRow(ctx, `SELECT t.token_hash FROM mantis.runtime_owners o
	JOIN mantis.agents a ON a.tenant_id=o.tenant_id AND a.id=o.agent_id
	JOIN mantis.agent_tokens t ON t.tenant_id=o.tenant_id AND t.token_id=o.token_id AND t.agent_id=o.agent_id
	WHERE o.tenant_id=$1 AND a.disabled_at IS NULL AND t.revoked_at IS NULL AND t.expires_at>clock_timestamp()`, tenant).
		Scan(&digest)
	return digest, err
}

func bootstrapRuntimeOwner(ctx context.Context, tx pgx.Tx, tenant, credential string) error {
	if _, err := tx.Exec(ctx, `INSERT INTO mantis.tenants(id) VALUES($1) ON CONFLICT DO NOTHING`, tenant); err != nil {
		return err
	}
	var locked string
	if err := tx.QueryRow(ctx, `SELECT id FROM mantis.tenants WHERE id=$1 FOR NO KEY UPDATE`, tenant).Scan(&locked); err != nil {
		return err
	}
	existing, err := readRuntimeOwnerDigest(ctx, tx, tenant)
	digest := credentialDigest(credential)
	if err == nil {
		if subtle.ConstantTimeCompare([]byte(existing), []byte(digest)) != 1 {
			return claimFault("FORBIDDEN", "Configured Owner credential does not match this tenant.")
		}
		return nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	var configured bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.runtime_owners WHERE tenant_id=$1)`, tenant).Scan(&configured); err != nil {
		return err
	}
	if configured {
		return claimFault("FORBIDDEN", "The configured tenant Owner credential is inactive.")
	}
	owner, err := provisionRuntimeOwnerAgent(ctx, tx, tenant)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO mantis.agent_tokens(tenant_id,token_id,agent_id,token_hash,expires_at)
		VALUES($1,$2,$2,$3,TIMESTAMPTZ '9999-12-31 00:00:00+00')`, tenant, owner, digest); err != nil {
		return errors.New("could not provision the tenant Owner credential")
	}
	if _, err := tx.Exec(ctx, `INSERT INTO mantis.runtime_owners(tenant_id,agent_id,token_id) VALUES($1,$2,$2)`, tenant, owner); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO mantis.project_grants(tenant_id,project_id,agent_id,scope,is_owner)
		SELECT tenant_id,id,$2,'admin',true FROM mantis.projects WHERE tenant_id=$1`, tenant, owner)
	return err
}

func provisionRuntimeOwnerAgent(ctx context.Context, tx pgx.Tx, tenant string) (string, error) {
	// Staging reserves the source Owner ID without any credential or project
	// grant. Preserve it so private memories and receipts retain their owner.
	const sourceOwner = "owner"
	var available bool
	err := tx.QueryRow(ctx, `SELECT name='Owner' AND disabled_at IS NULL
		AND NOT EXISTS(SELECT 1 FROM mantis.agent_tokens WHERE tenant_id=$1 AND agent_id=$2)
		AND NOT EXISTS(SELECT 1 FROM mantis.project_grants WHERE tenant_id=$1 AND agent_id=$2)
		FROM mantis.agents WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, tenant, sourceOwner).Scan(&available)
	if err == nil {
		if !available {
			return "", errors.New("the reserved cutover Owner identity is not available")
		}
		return sourceOwner, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", err
	}
	owner := generateTaskToken("hub-owner-")
	_, err = tx.Exec(ctx, `INSERT INTO mantis.agents(tenant_id,id,name) VALUES($1,$2,'Owner')`, tenant, owner)
	return owner, err
}

func lookupRuntimeActor(ctx context.Context, tx pgx.Tx, tenant, raw string) (storage.RuntimeActor, time.Time, error) {
	return findRuntimeActor(ctx, tx, tenant, raw, false)
}

func findRuntimeActor(ctx context.Context, tx pgx.Tx, tenant, raw string, authenticationOnly bool) (storage.RuntimeActor, time.Time, error) {
	id, project, policy, expiry, err := lockAgentCredential(ctx, tx, tenant, credentialDigest(raw), authenticationOnly)
	if err != nil {
		return storage.RuntimeActor{}, time.Time{}, err
	}
	out := storage.RuntimeActor{ID: id, CredentialPolicy: policy}
	if err := tx.QueryRow(ctx, `SELECT a.name,EXISTS(SELECT 1 FROM mantis.runtime_owners o JOIN mantis.agent_tokens t
		ON t.tenant_id=o.tenant_id AND t.token_id=o.token_id AND t.agent_id=o.agent_id
		WHERE o.tenant_id=a.tenant_id AND o.agent_id=a.id AND t.token_hash=$3)
		FROM mantis.agents a WHERE a.tenant_id=$1 AND a.id=$2`, tenant, id, credentialDigest(raw)).Scan(&out.Name, &out.Owner); err != nil {
		return out, expiry, err
	}
	if out.Owner {
		out.Scope = "admin"
		return out, expiry, nil
	}
	out.Project = project
	err = tx.QueryRow(ctx, `SELECT scope,reviewer FROM mantis.project_grants
		WHERE tenant_id=$1 AND agent_id=$2 AND project_id=$3 AND enabled AND NOT is_owner FOR SHARE`,
		tenant, id, project).Scan(&out.Scope, &out.Reviewer)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, expiry, claimFault("UNAUTHORIZED", "An active project grant is required.")
	}
	return out, expiry, err
}

func (s *Schema) AuthenticateRuntime(ctx context.Context, tenant, token string) (storage.RuntimeActor, error) {
	// Transport authentication needs one consistent snapshot. Domain commands
	// still revalidate and lock the token and grant in their own transactions.
	var actor storage.RuntimeActor
	var channel string
	err := s.pool.QueryRow(ctx, `WITH direct_credential AS MATERIALIZED (
		SELECT t.tenant_id,t.agent_id,t.token_id,t.expires_at,t.channel,t.permission_policy,a.name,
			COALESCE(t.project_id,a.home_project,'') AS project_id
		FROM mantis.agent_tokens t JOIN mantis.agents a ON (a.tenant_id,a.id)=(t.tenant_id,t.agent_id)
		WHERE t.tenant_id=$1 AND t.token_hash=$2 AND t.revoked_at IS NULL AND a.disabled_at IS NULL
			AND t.expires_at>clock_timestamp()
	) SELECT c.agent_id,c.name,c.project_id,c.channel,c.permission_policy,
		EXISTS(SELECT 1 FROM mantis.runtime_owners o WHERE (o.tenant_id,o.agent_id,o.token_id)=(c.tenant_id,c.agent_id,c.token_id)),
		COALESCE(g.scope,''),COALESCE(g.reviewer,false)
	FROM direct_credential c`+managedConsoleCredentialReadJoins+`
	LEFT JOIN mantis.project_grants g ON (g.tenant_id,g.agent_id,g.project_id)=(c.tenant_id,c.agent_id,c.project_id)
		AND g.enabled AND NOT g.is_owner
	WHERE `+managedConsoleDeadlineSQL+`>clock_timestamp()`, tenant, credentialDigest(token)).
		Scan(&actor.ID, &actor.Name, &actor.Project, &channel, &actor.CredentialPolicy, &actor.Owner, &actor.Scope, &actor.Reviewer)
	if errors.Is(err, pgx.ErrNoRows) {
		return storage.RuntimeActor{}, claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	if err != nil {
		return storage.RuntimeActor{}, err
	}
	if !storage.AllowsCredentialChannel(ctx, channel) {
		return storage.RuntimeActor{}, claimFault("FORBIDDEN", "This credential is not allowed on the requested channel.")
	}
	if actor.Owner {
		actor.Project, actor.Scope, actor.Reviewer = "", "admin", false
	} else if actor.Scope == "" {
		return storage.RuntimeActor{}, claimFault("UNAUTHORIZED", "An active project grant is required.")
	}
	return actor, nil
}

func requireRuntimeOwner(ctx context.Context, tx pgx.Tx, tenant, token string) (storage.RuntimeActor, error) {
	actor, _, err := lookupRuntimeActor(ctx, tx, tenant, token)
	if err == nil && !actor.Owner {
		err = claimFault("FORBIDDEN", "Owner permission is required.")
	}
	return actor, err
}

func (s *Schema) CreateRuntimeProject(ctx context.Context, key storage.ProjectKey, token, unblock string) (storage.RuntimeProject, error) {
	return s.CreateRuntimeProjectWithReceipt(ctx, key, token, storage.ProjectCreationCommand{
		Project: storage.RuntimeProject{ID: key.Project, UnblockOn: unblock},
	})
}

const projectCreationLockNamespace = 0x4d50524a

func (s *Schema) CreateRuntimeProjectWithReceipt(ctx context.Context, key storage.ProjectKey, token string, cmd storage.ProjectCreationCommand) (storage.RuntimeProject, error) {
	return s.createRuntimeProjectOn(ctx, s.pool, key, token, cmd)
}

func (s *Schema) createRuntimeProjectOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, token string, cmd storage.ProjectCreationCommand) (storage.RuntimeProject, error) {
	var out storage.RuntimeProject
	if cmd.Project.ID != key.Project {
		return out, claimFault("VALIDATION", "The new project must match the command coordinates.")
	}
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		owner, err := requireRuntimeOwner(ctx, tx, key.Tenant, token)
		if err != nil {
			return err
		}
		if cmd.RequestID != "" {
			// The project row cannot serve as a write lock until the first request creates it.
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2 || chr(31) || $3))`,
				projectCreationLockNamespace, key.Tenant, key.Project); err != nil {
				return err
			}
		}
		out, err = cmd.Record(ctx, commandReceipts{tx: tx, tenant: key.Tenant}, func() (storage.RuntimeProject, error) {
			return insertRuntimeProject(ctx, tx, key, cmd, owner.ID)
		})
		return err
	})
	if err != nil {
		out = storage.RuntimeProject{}
	}
	return recoverTaskCommandReceipt(ctx, s.pool, cmd.RequestID, out, err, func(tx pgx.Tx) (storage.RuntimeProject, error) {
		if _, err := requireRuntimeOwner(ctx, tx, key.Tenant, token); err != nil {
			return storage.RuntimeProject{}, err
		}
		return cmd.Record(ctx, commandReceipts{tx, key.Tenant}, func() (storage.RuntimeProject, error) {
			return storage.RuntimeProject{}, errUnknownTaskCommit
		})
	})
}

func insertRuntimeProject(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, cmd storage.ProjectCreationCommand, owner string) (storage.RuntimeProject, error) {
	var empty storage.RuntimeProject
	insert, err := tx.Exec(ctx, `INSERT INTO mantis.projects(tenant_id,id,deps_unblock_on) VALUES($1,$2,$3) ON CONFLICT DO NOTHING`,
		key.Tenant, key.Project, cmd.Project.UnblockOn)
	if err != nil {
		return empty, err
	}
	if insert.RowsAffected() == 0 {
		return empty, claimFault("CONFLICT", "Project already exists.")
	}
	if _, err := tx.Exec(ctx, `INSERT INTO mantis.project_grants(tenant_id,project_id,agent_id,scope,is_owner) VALUES($1,$2,$3,'admin',true)`,
		key.Tenant, key.Project, owner); err != nil {
		return empty, err
	}
	if cmd.RequestID != "" {
		_, at, err := lockTaskProject(ctx, tx, key)
		if err != nil {
			return empty, err
		}
		if _, err := appendTaskEvent(ctx, tx, key, "", owner, "project_created", "active", at); err != nil {
			return empty, err
		}
	}
	return cmd.Project, nil
}

const runtimeProjectsSQL = `/* runtime project list */ ` + projectSnapshotCredentialSQL + `$2` + projectSnapshotReaderSQL + `
	SELECT ` + projectSnapshotActorColumns + `, CASE
		WHEN active AND permission_policy='' AND (is_owner OR scope IS NOT NULL)
			AND (channel='both' OR (channel IN ('rest','mcp') AND channel=$3))
		THEN (SELECT jsonb_agg(projects ORDER BY projects."ID") FROM (
			SELECT p.id AS "ID",p.deps_unblock_on AS "UnblockOn" FROM mantis.projects p
			WHERE p.tenant_id=$1 AND (authorized.is_owner OR p.id=authorized.project_id)
		) projects)
	END FROM authorized`

func (s *Schema) RuntimeProjects(ctx context.Context, tenant, token string) ([]storage.RuntimeProject, error) {
	// Keep the credential, grant and visible project list in one statement.
	// Scoped contexts still use the exact policy path when explicitly allowed.
	var body []byte
	row := s.pool.QueryRow(ctx, runtimeProjectsSQL, tenant, credentialDigest(token), storage.CredentialRequestChannel(ctx))
	actor, _, err := scanRuntimeSnapshotActor(ctx, nil, row, &body)
	if err != nil {
		return nil, err
	}
	if actor.CredentialPolicy != "" {
		return s.runtimeProjectsWithPolicy(ctx, tenant, token)
	}
	if body == nil {
		return []storage.RuntimeProject{}, nil
	}
	var out []storage.RuntimeProject
	err = json.Unmarshal(body, &out)
	return out, err
}

func (s *Schema) runtimeProjectsWithPolicy(ctx context.Context, tenant, token string) ([]storage.RuntimeProject, error) {
	var out []storage.RuntimeProject
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		actor, _, err := lookupRuntimeActor(ctx, tx, tenant, token)
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT id,deps_unblock_on FROM mantis.projects WHERE tenant_id=$1 AND ($2 OR id=$3) ORDER BY id`, tenant, actor.Owner, actor.Project)
		if err != nil {
			return err
		}
		out, err = pgx.CollectRows(rows, pgx.RowToStructByPos[storage.RuntimeProject])
		return err
	})
	return out, err
}

func (s *Schema) CreateRuntimeAgent(ctx context.Context, in storage.RuntimeAgentDraft) (storage.RuntimeActor, time.Time, error) {
	issued, err := s.CreateRuntimeAgentWithReceipt(ctx, storage.RuntimeAgentCreation{RuntimeAgentDraft: in})
	return issued.Actor, issued.Expires, err
}

func (s *Schema) CreateRuntimeAgentWithReceipt(ctx context.Context, in storage.RuntimeAgentCreation) (storage.RuntimeIssuedCredential, error) {
	return s.createRuntimeAgentWithReceiptOn(ctx, s.pool, in)
}

func (s *Schema) createRuntimeAgentWithReceiptOn(ctx context.Context, writer transactionStarter, in storage.RuntimeAgentCreation) (storage.RuntimeIssuedCredential, error) {
	if in.Session != nil {
		if err := validateRuntimeSessionRegistration(in, *in.Session); err != nil {
			return storage.RuntimeIssuedCredential{}, err
		}
	}
	return runKeyedReceiptCommand(ctx, s, writer, in.Tenant, in.RequestID, func(tx pgx.Tx, receipts storage.ReceiptWriter) (storage.RuntimeIssuedCredential, error) {
		owner, err := requireRuntimeOwner(ctx, tx, in.Tenant, in.OwnerCredential)
		if err != nil {
			return storage.RuntimeIssuedCredential{}, err
		}
		_, at, err := lockTaskProject(ctx, tx, in.ProjectKey)
		if err != nil {
			return storage.RuntimeIssuedCredential{}, err
		}
		return in.Record(ctx, receipts, storage.CredentialRotationKey(in.OwnerCredential),
			func(prior storage.RuntimeIssuedCredential) (bool, error) {
				active, err := createdPrimaryCredentialActive(ctx, tx, in.ProjectKey, prior, at)
				if err != nil || !active || in.Session == nil {
					return active, err
				}
				return runtimeSessionMatches(ctx, tx, in.ProjectKey, prior.Actor.ID, *in.Session)
			}, func() (storage.RuntimeIssuedCredential, error) {
				actor, expires, err := insertRuntimeAgent(ctx, tx, in.RuntimeAgentDraft)
				if err == nil && in.Session != nil {
					err = insertRuntimeSession(ctx, tx, in.ProjectKey, actor.ID, owner.ID, *in.Session, at)
				}
				if err == nil && in.RequestID != "" {
					_, err = appendTaskEvent(ctx, tx, in.ProjectKey, "", actor.ID, "agent_created", "active", at)
				}
				return storage.InitialAgentCredential(actor, in.Credential, expires), err
			})
	})
}

func createdPrimaryCredentialActive(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, prior storage.RuntimeIssuedCredential, at time.Time) (bool, error) {
	var active bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(
		SELECT 1 FROM mantis.agents a
		JOIN mantis.project_grants g ON (g.tenant_id,g.agent_id,g.project_id)=(a.tenant_id,a.id,a.home_project)
		JOIN mantis.agent_tokens t ON (t.tenant_id,t.agent_id)=(a.tenant_id,a.id)
		WHERE a.tenant_id=$1 AND a.id=$2 AND a.home_project=$3 AND a.name=$4 AND a.disabled_at IS NULL
		AND g.enabled AND NOT g.is_owner AND g.scope=$5 AND g.reviewer=$6
		AND t.token_id=$2 AND COALESCE(t.project_id,a.home_project)=$3 AND t.token_hash=$7
		AND t.generation=1 AND NOT t.independent AND t.channel='both' AND t.revoked_at IS NULL AND t.expires_at>$8
		AND NOT EXISTS(SELECT 1 FROM mantis.agent_tokens newer WHERE newer.tenant_id=$1 AND newer.agent_id=$2
			AND NOT newer.independent AND newer.generation>1))`, key.Tenant, prior.Actor.ID, key.Project,
		prior.Actor.Name, prior.Actor.Scope, prior.Actor.Reviewer, credentialDigest(prior.Token), at).Scan(&active)
	return active, err
}

// insertRuntimeAgent records the identity, first credential and project grant together.
func insertRuntimeAgent(ctx context.Context, tx pgx.Tx, in storage.RuntimeAgentDraft) (storage.RuntimeActor, time.Time, error) {
	out := storage.RuntimeActor{ID: in.ID, Project: in.Project, Name: in.Name, Scope: in.Scope, Reviewer: in.Reviewer}
	if _, err := tx.Exec(ctx, `INSERT INTO mantis.agents(tenant_id,id,name) VALUES($1,$2,$3)`, in.Tenant, in.ID, in.Name); err != nil {
		return storage.RuntimeActor{}, time.Time{}, err
	}
	var expires time.Time
	if err := tx.QueryRow(ctx, `INSERT INTO mantis.agent_tokens(tenant_id,token_id,agent_id,token_hash,expires_at)
		VALUES($1,$2,$2,$3,clock_timestamp()+make_interval(secs => $4)) RETURNING expires_at`,
		in.Tenant, in.ID, credentialDigest(in.Credential), storage.AgentCredentialLifetime.Seconds()).Scan(&expires); err != nil {
		return storage.RuntimeActor{}, time.Time{}, err
	}
	_, err := tx.Exec(ctx, `INSERT INTO mantis.project_grants(tenant_id,project_id,agent_id,scope,reviewer) VALUES($1,$2,$3,$4,$5)`,
		in.Tenant, in.Project, in.ID, in.Scope, in.Reviewer)
	return out, expires.UTC(), err
}

func (s *Schema) ListRuntimeAgents(ctx context.Context, key storage.ProjectKey, credential string) ([]storage.RuntimeProjectAgent, error) {
	var out []storage.RuntimeProjectAgent
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		if _, err := readProjectSnapshotCursor(ctx, tx, key, credential); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `WITH observed AS MATERIALIZED (SELECT clock_timestamp() AS at)
			SELECT a.id,a.name,g.scope,g.reviewer,COALESCE(p.machine,''),COALESCE(p.model,''),COALESCE(task.id,''),
				NULLIF(p.last_heartbeat_at,to_timestamp(0)),COALESCE(token.expires_at,to_timestamp(0)),
				CASE WHEN a.disabled_at IS NOT NULL OR NOT COALESCE(token.active,false) THEN 'disabled'
					WHEN task.id IS NOT NULL THEN 'doing'
					WHEN p.last_heartbeat_at>observed.at-interval '5 minutes' THEN 'online' ELSE 'offline' END
			FROM mantis.project_grants g
			JOIN mantis.agents a ON (a.tenant_id,a.id)=(g.tenant_id,g.agent_id)
			CROSS JOIN observed
			LEFT JOIN mantis.agent_presence p ON (p.tenant_id,p.agent_id)=(a.tenant_id,a.id)
			LEFT JOIN LATERAL (
				SELECT c.expires_at,(c.revoked_at IS NULL AND `+managedConsoleSubjectDeadlineSQL+`>observed.at) AS active
				FROM mantis.agent_tokens c`+managedConsoleCredentialReadJoins+`
				WHERE (c.tenant_id,c.agent_id)=(a.tenant_id,a.id) AND COALESCE(c.project_id,a.home_project)=g.project_id
				ORDER BY active DESC,c.generation DESC,c.token_id LIMIT 1
			) token ON true
			LEFT JOIN LATERAL (
				SELECT t.id FROM mantis.tasks t WHERE t.tenant_id=g.tenant_id AND t.project_id=g.project_id
					AND t.holder_id=a.id AND t.status='doing' AND t.lease_until>observed.at ORDER BY t.lease_until DESC,t.id LIMIT 1
			) task ON true
			WHERE g.tenant_id=$1 AND g.project_id=$2 AND g.enabled AND NOT g.is_owner ORDER BY a.name,a.id`, key.Tenant, key.Project)
		if err != nil {
			return err
		}
		out, err = pgx.CollectRows(rows, pgx.RowToStructByPos[storage.RuntimeProjectAgent])
		return err
	})
	return out, err
}
