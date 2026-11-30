package hub

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

//go:embed migrations/001_init.sql
var initialSQL string

//go:embed migrations/002_dispatches.sql
var dispatchSQL string

const schemaVersion = 2

const DefaultLease = 30 * time.Minute
const DefaultPreference = 60 * time.Minute
const tokenLifetime = 30 * 24 * time.Hour

type Store struct {
	db         *sql.DB
	lease      time.Duration
	preference time.Duration
	now        func() time.Time
}
type Options struct {
	Lease      time.Duration
	Preference time.Duration
	Now        func() time.Time
}

func Open(path string, options Options) (*Store, error) {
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
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	file, createErr := os.OpenFile(abs, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if createErr == nil {
		if err := file.Close(); err != nil {
			return nil, err
		}
	} else if !errors.Is(createErr, os.ErrExist) {
		return nil, createErr
	}
	info, err := os.Lstat(abs)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || (runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0) {
		return nil, errors.New("Hub database must be a private regular file (chmod 600)")
	}
	uriPath := filepath.ToSlash(abs)
	if runtime.GOOS == "windows" && !strings.HasPrefix(uriPath, "/") {
		uriPath = "/" + uriPath
	}
	dsn := url.URL{Scheme: "file", Path: uriPath, RawQuery: "_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_txlock=immediate"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return &Store{db: db, lease: options.Lease, preference: options.Preference, now: options.Now}, nil
}

func (s *Store) Close() error { return s.db.Close() }

// Init explicitly applies the initial schema before the server is started.
func (s *Store) Init(ctx context.Context) error {
	_, err := inTx(ctx, s.db, func(tx *sql.Tx) (struct{}, error) {
		var version int
		err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version)
		if err != nil {
			return struct{}{}, err
		}
		if version == 0 {
			if _, err := tx.ExecContext(ctx, initialSQL); err != nil {
				return struct{}{}, err
			}
			version = 1
		}
		if version == 1 {
			_, err := tx.ExecContext(ctx, dispatchSQL)
			return struct{}{}, err
		}
		if version != schemaVersion {
			return struct{}{}, fmt.Errorf("unsupported Hub schema version %d", version)
		}
		return struct{}{}, err
	})
	return err
}

func (s *Store) Ready(ctx context.Context) error {
	var version int
	if err := s.db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if version != schemaVersion {
		return errors.New("unsupported or uninitialized Hub schema; run init")
	}
	return nil
}

func inTx[T any](ctx context.Context, db *sql.DB, run func(*sql.Tx) (T, error)) (T, error) {
	var zero T
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return zero, err
	}
	defer func() { _ = tx.Rollback() }()
	value, err := run(tx)
	if err != nil {
		return zero, err
	}
	if err := tx.Commit(); err != nil {
		return zero, err
	}
	return value, nil
}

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
		return Actor{ID: "owner", Name: "Owner", Owner: true}, nil
	}
	a := Actor{credentialHash: digest}
	now := s.now().UnixMilli()
	err := s.db.QueryRowContext(ctx, `UPDATE agents SET last_used=? WHERE token_hash=? AND revoked IS NULL AND expires>?
		RETURNING id,project,name,scope`, now, digest, now).Scan(&a.ID, &a.Project, &a.Name, &a.Scope)
	if errors.Is(err, sql.ErrNoRows) {
		err = fault("UNAUTHORIZED", "The credential is invalid, expired or revoked.")
	}
	return a, err
}

func (s *Store) CreateProject(ctx context.Context, actor Actor, p Project) (Project, error) {
	if err := ownerOnly(actor); err != nil {
		return Project{}, err
	}
	if err := projectAccess(actor, p.ID); err != nil {
		return Project{}, err
	}
	if p.UnblockOn == "" {
		p.UnblockOn = "review"
	}
	if p.UnblockOn != "review" && p.UnblockOn != "done" {
		return Project{}, fault("VALIDATION", "Unknown dependency policy.")
	}
	res, err := s.db.ExecContext(ctx, `INSERT INTO projects(id,unblock_on) VALUES(?,?) ON CONFLICT(id) DO NOTHING`, p.ID, p.UnblockOn)
	if err != nil {
		return Project{}, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return Project{}, err
	}
	if n == 0 {
		return Project{}, fault("CONFLICT", "Project already exists.")
	}
	return p, nil
}

func (s *Store) Projects(ctx context.Context, actor Actor) ([]Project, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,unblock_on FROM projects WHERE ? OR id=? ORDER BY id`, actor.Owner, actor.Project)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Project{}
	for rows.Next() {
		var p Project
		if err := rows.Scan(&p.ID, &p.UnblockOn); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (s *Store) CreateAgent(ctx context.Context, actor Actor, in AgentInput) (IssuedAgent, error) {
	if err := ownerOnly(actor); err != nil {
		return IssuedAgent{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return IssuedAgent{}, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (IssuedAgent, error) {
		return s.issueInTx(ctx, tx, in)
	})
}

func (s *Store) RevokeAgent(ctx context.Context, actor Actor, agentID string) error {
	if err := ownerOnly(actor); err != nil {
		return err
	}
	res, err := s.db.ExecContext(ctx, `UPDATE agents SET revoked=? WHERE id=?`, s.now().UnixMilli(), agentID)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fault("NOT_FOUND", "Agent not found.")
	}
	return nil
}

func requireProject(ctx context.Context, tx *sql.Tx, project string) error {
	var x int
	err := tx.QueryRowContext(ctx, "SELECT 1 FROM projects WHERE id=?", project).Scan(&x)
	if errors.Is(err, sql.ErrNoRows) {
		return fault("NOT_FOUND", "Project not found.")
	}
	return err
}

// Re-check the actor inside mutation transactions to serialize against revocation.
func requireActive(ctx context.Context, tx *sql.Tx, actor Actor, now int64) error {
	var x int
	err := tx.QueryRowContext(ctx, `SELECT 1 FROM agents WHERE id=? AND project=? AND token_hash=? AND revoked IS NULL AND expires>?`, actor.ID, actor.Project, actor.credentialHash, now).Scan(&x)
	if errors.Is(err, sql.ErrNoRows) {
		return fault("UNAUTHORIZED", "The Agent credential is no longer valid.")
	}
	return err
}
