package hub

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
	"mantis.local/mantis/hub/storage/sqlite"
)

const DefaultLease = storage.DefaultTaskLease
const DefaultPreference = storage.DefaultTaskPreference
const tokenLifetime = storage.AgentCredentialLifetime

type Store struct {
	db                   *sql.DB
	schema               storage.SchemaOps
	lease                time.Duration
	preference           time.Duration
	now                  func() time.Time
	graphBlobs           graphblob.Store
	graphMaintenancePath string
	publicURL            string
	contentKeys          func() (*storage.ContentKeyring, error)
}
type Options struct {
	Lease          time.Duration
	Preference     time.Duration
	Now            func() time.Time
	PublicURL      string
	ContentKeyFile string
}

func Open(path string, options Options) (*Store, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	publicURL, err := canonicalRuleBaseURL(options.PublicURL)
	if err != nil {
		return nil, err
	}
	if options.Lease == 0 {
		options.Lease = DefaultLease
	}
	if options.Preference == 0 {
		options.Preference = DefaultPreference
	}
	if options.Lease < time.Millisecond || options.Preference < time.Millisecond {
		return nil, errors.New("durations must be positive")
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	if options.ContentKeyFile == "" {
		options.ContentKeyFile = os.Getenv("MANTIS_CONTENT_KEY_FILE")
	}
	db, err := sqlite.Open(absolute)
	if err != nil {
		return nil, err
	}
	return &Store{db: db, schema: sqlite.NewSchema(db, options.Now), lease: options.Lease, preference: options.Preference, now: options.Now,
		graphBlobs: graphblob.Local{Directory: absolute + ".graphs"}, graphMaintenancePath: absolute + ".graph-maintenance.sqlite", publicURL: publicURL,
		contentKeys: sync.OnceValues(func() (*storage.ContentKeyring, error) { return storage.LoadContentKeys(options.ContentKeyFile) })}, nil
}

func (s *Store) Close() error { return s.db.Close() }

func inTx[T any](ctx context.Context, db *sql.DB, run func(*sql.Tx) (T, error)) (T, error) {
	return inTxOptions(ctx, db, nil, run)
}

func inTxOptions[T any](ctx context.Context, db *sql.DB, options *sql.TxOptions, run func(*sql.Tx) (T, error)) (T, error) {
	var zero T
	tx, err := db.BeginTx(ctx, options)
	if err != nil {
		return zero, err
	}
	defer func() { _ = tx.Rollback() }()
	value, err := run(tx)
	if err != nil {
		return zero, err
	}
	if err := tx.Commit(); err != nil {
		return zero, &transactionCommitError{cause: err}
	}
	return value, nil
}

// authorizedRead checks the presented credential in the same snapshot that
// supplies the result. A deferred WAL reader does not claim the writer slot.
func authorizedRead[T any](ctx context.Context, s *Store, actor Actor, run func(*sql.Tx) (T, error)) (T, error) {
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (T, error) {
		if err := s.authorizeReadIdentity(ctx, tx, actor); err != nil {
			var zero T
			return zero, err
		}
		return run(tx)
	})
}

func (s *Store) authorizeReadIdentity(ctx context.Context, tx *sql.Tx, actor Actor) error {
	if actor.Owner {
		return nil
	}
	return requireActive(ctx, tx, actor, s.now().UnixMilli())
}

func (s *Store) authorizeReadProjectTx(ctx context.Context, tx *sql.Tx, actor Actor, project string) error {
	if err := projectAccess(actor, project); err != nil {
		return err
	}
	if err := s.authorizeReadIdentity(ctx, tx, actor); err != nil {
		return err
	}
	return requireProject(ctx, tx, project)
}

type transactionCommitError struct{ cause error }

func (e *transactionCommitError) Error() string { return e.cause.Error() }
func (e *transactionCommitError) Unwrap() error { return e.cause }

var identifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

func validID(s string) bool { return identifier.MatchString(s) }
func hash(s string) string  { d := sha256.Sum256([]byte(s)); return hex.EncodeToString(d[:]) }
func randomID(prefix string) string {
	var b [32]byte
	_, _ = rand.Read(b[:]) // Go 1.24 and later fail-stop if the system RNG fails.
	return prefix + hex.EncodeToString(b[:])
}

func validOwnerKey(key string) bool {
	return len(key) >= 32 && len(key) <= 512 && !strings.ContainsAny(key, " \r\n\t")
}
func projectAccess(actor Actor, project string) error {
	if !validID(project) {
		return fault("VALIDATION", "A valid project identifier is required.")
	}
	if !actor.Owner && actor.Project != project {
		return fault("FORBIDDEN", "Project access denied.")
	}
	return nil
}
func ownerOnly(actor Actor) error {
	if !actor.Owner {
		return fault("FORBIDDEN", "Owner permission is required.")
	}
	return nil
}
func workerAccess(actor Actor, project string) error {
	if actor.Owner || actor.Scope == "read" {
		return fault("FORBIDDEN", "An Agent credential with write access is required.")
	}
	return projectAccess(actor, project)
}

func (s *Store) Authenticate(ctx context.Context, key, ownerKey string) (Actor, error) {
	if !validOwnerKey(key) {
		return Actor{}, fault("UNAUTHORIZED", "A valid bearer credential is required.")
	}
	digest := hash(key)
	if subtle.ConstantTimeCompare([]byte(digest), []byte(hash(ownerKey))) == 1 {
		return Actor{ID: "owner", Name: "Owner", Owner: true, rotationReceiptKey: storage.CredentialRotationKey(key)}, nil
	}
	return s.authenticateAgent(ctx, key, digest)
}

func (s *Store) authenticateAgent(ctx context.Context, key, digest string) (Actor, error) {
	identity, err := sqlite.ReadAgentIdentity(ctx, s.db, digest, s.now().UnixMilli())
	a := runtimeActor(identity.RuntimeActor, "")
	a.credentialHash, a.claimReceiptKey = digest, claimReceiptKey(key)
	if errors.Is(err, sql.ErrNoRows) {
		err = fault("UNAUTHORIZED", "The credential is invalid, expired or revoked.")
	}
	if err == nil && !storage.AllowsCredentialChannel(ctx, identity.Channel) {
		return Actor{}, fault("FORBIDDEN", "This credential is not allowed on the requested channel.")
	}
	return a, err
}

func (s *Store) CreateProject(ctx context.Context, actor Actor, p Project) (Project, error) {
	cmd, err := projectCreationCommand(actor, p)
	if err != nil {
		return Project{}, err
	}
	project, err := runKeyedReceiptCommand(ctx, s, actor, cmd.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (storage.RuntimeProject, error) {
		return cmd.Record(ctx, receipts, func() (storage.RuntimeProject, error) {
			inserted, err := sqlite.InsertProject(ctx, tx, cmd.Project)
			if err != nil {
				return storage.RuntimeProject{}, err
			}
			if !inserted {
				return storage.RuntimeProject{}, fault("CONFLICT", "Project already exists.")
			}
			if cmd.RequestID != "" {
				err = event(ctx, tx, cmd.Project.ID, "", actor.ID, "project_created", "active", s.now().UnixMilli())
			}
			return cmd.Project, err
		})
	})
	if err != nil {
		return Project{}, err
	}
	return Project{ID: project.ID, UnblockOn: project.UnblockOn}, nil
}

func projectCreationCommand(actor Actor, p Project) (storage.ProjectCreationCommand, error) {
	var zero storage.ProjectCreationCommand
	if err := ownerOnly(actor); err != nil {
		return zero, err
	}
	if err := projectAccess(actor, p.ID); err != nil {
		return zero, err
	}
	if err := validateOptionalCommandRequestID(p.RequestID); err != nil {
		return zero, err
	}
	if p.UnblockOn == "" {
		p.UnblockOn = "review"
	}
	if p.UnblockOn != "review" && p.UnblockOn != "done" {
		return zero, fault("VALIDATION", "Unknown dependency policy.")
	}
	return storage.ProjectCreationCommand{Project: storage.RuntimeProject{ID: p.ID, UnblockOn: p.UnblockOn}, RequestID: p.RequestID}, nil
}

func (s *Store) Projects(ctx context.Context, actor Actor) ([]Project, error) {
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) ([]Project, error) {
		rows, err := sqlite.ListProjects(ctx, tx, actor.Owner, actor.Project)
		if err != nil {
			return nil, err
		}
		out := make([]Project, 0, len(rows))
		for _, row := range rows {
			out = append(out, Project{ID: row.ID, UnblockOn: row.UnblockOn})
		}
		return out, nil
	})
}

func (s *Store) CreateAgent(ctx context.Context, actor Actor, in AgentInput) (IssuedAgent, error) {
	return s.createAgent(ctx, actor, in, false)
}

func (s *Store) RevokeAgent(ctx context.Context, actor Actor, agentID string) error {
	return s.revokeAgent(ctx, actor, agentID, "")
}

func (s *Store) revokeAgent(ctx context.Context, actor Actor, agentID, requestID string) error {
	if err := ownerOnly(actor); err != nil {
		return err
	}
	if err := validateOptionalCommandRequestID(requestID); err != nil {
		return err
	}
	cmd := storage.RuntimeAgentDeactivation{AgentID: agentID, RequestID: requestID}
	_, err := runKeyedReceiptCommand(ctx, s, actor, requestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (empty, error) {
		var home string
		if requestID != "" {
			var err error
			home, err = sqlite.ReadAgentHome(ctx, tx, agentID)
			if errors.Is(err, sql.ErrNoRows) {
				err = fault("NOT_FOUND", "Agent not found.")
			}
			if err != nil {
				return empty{}, err
			}
		}
		return empty{}, cmd.Record(ctx, home, receipts, func() error {
			return s.deactivateAgent(ctx, tx, actor.ID, agentID)
		})
	})
	return err
}

func (s *Store) deactivateAgent(ctx context.Context, tx *sql.Tx, owner, agent string) error {
	now := s.now().UnixMilli()
	project, changed, err := sqlite.DeactivateAgent(ctx, tx, agent, now)
	if errors.Is(err, sql.ErrNoRows) {
		return fault("NOT_FOUND", "Agent not found.")
	}
	if err != nil || !changed {
		return err
	}
	if err := sqlite.RevokeAgentRunnerDispatches(ctx, tx, owner, agent, now); err != nil {
		return err
	}
	return event(ctx, tx, project, "", agent, "agent_revoked", "disabled", now)
}

func requireProject(ctx context.Context, tx *sql.Tx, project string) error {
	err := sqlite.CheckProjectExists(ctx, tx, project)
	if errors.Is(err, sql.ErrNoRows) {
		return fault("NOT_FOUND", "Project not found.")
	}
	return err
}

// Re-check the actor inside mutation transactions to serialize against
// revocation, credential rotation and scope changes.
func requireActive(ctx context.Context, tx *sql.Tx, actor Actor, now int64) error {
	authority := storage.RuntimeActor{ID: actor.ID, Project: actor.Project, Scope: actor.Scope, Reviewer: actor.Reviewer}
	policy, err := sqlite.ReadAgentCredentialPolicy(ctx, tx, authority, actor.credentialHash, now)
	if errors.Is(err, sql.ErrNoRows) {
		return fault("UNAUTHORIZED", "The Agent credential is no longer valid.")
	}
	if err != nil {
		return err
	}
	if !storage.AllowsCredentialOperation(ctx, policy, actor.Project) {
		return credentialPermissionDenied()
	}
	if actor.mcpWindow != nil {
		return checkMCPWindow(ctx, tx, actor, now)
	}
	return nil
}
