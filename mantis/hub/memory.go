package hub

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

const maxMemoryBytes = 256 * 1024

type MemoryQuery struct {
	Project string `json:"project"`
	Scope   string `json:"scope,omitempty"`
	TaskID  string `json:"task_id,omitempty"`
	Key     string `json:"key,omitempty"`
	Text    string `json:"text,omitempty"`
}
type MemoryInput struct {
	MemoryQuery
	Body            string `json:"body"`
	ExpectedVersion *int   `json:"expected_version,omitempty"`
	ClaimToken      string `json:"claim_token,omitempty"`
	RequestID       string `json:"request_id,omitempty"`
}
type Memory struct {
	MemoryQuery
	Body    string    `json:"body"`
	Owner   string    `json:"owner,omitempty"`
	Author  string    `json:"author"`
	Version int       `json:"version"`
	Created time.Time `json:"created_at"`
}

func memoryQueryRef(in MemoryQuery) MemoryRef {
	return MemoryRef{Project: in.Project, Scope: in.Scope, TaskID: in.TaskID, Key: in.Key}
}

func runtimeMemory(row storage.RuntimeMemoryRecord) Memory {
	out := newMemory(row.MemoryRef)
	out.Version, out.Author, out.Created, out.Body = row.Version, row.Author, row.Created, row.Body
	return out
}

var secretPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\b(?:bearer\s+|(?:api[_ -]?key|password|secret|access[_ -]?token)\s*[:=]\s*)[^\s,"';]{8,}`),
	regexp.MustCompile(`\b(?:mt_|claim_|enroll_|recovery_)[a-fA-F0-9]{48,}\b`),
	regexp.MustCompile(`(?s)-----BEGIN [^-\n]*PRIVATE KEY-----.*?-----END [^-\n]*PRIVATE KEY-----`),
}

func sanitizeMemory(body string) string {
	for _, p := range secretPatterns {
		body = p.ReplaceAllString(body, "[REDACTED]")
	}
	return body
}

func validMemoryKey(key string) bool {
	return storage.ValidMemoryKey(key)
}

func (s *Store) PutMemory(ctx context.Context, actor Actor, in MemoryInput) (Memory, error) {
	if err := writeAccess(actor, in.Project); err != nil {
		return Memory{}, err
	}
	ref, err := prepareMemoryWrite(actor, &in)
	if err != nil {
		return Memory{}, err
	}
	ctx = storage.WithMemoryCredentialOperation(ctx, ref, storage.CredentialMemoryWrite)
	draft := storage.RuntimeMemoryWrite{MemoryRef: ref, Body: in.Body, ExpectedVersion: in.ExpectedVersion,
		ClaimToken: in.ClaimToken, RequestID: in.RequestID}
	return runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (Memory, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return Memory{}, err
		}
		now := s.now().UnixMilli()
		if !actor.Owner {
			if err := requireActive(ctx, tx, actor, now); err != nil {
				return Memory{}, err
			}
		}
		if in.Scope == "task" {
			_, err := s.documentScope(ctx, tx, DocumentScope{Project: in.Project, TaskID: in.TaskID})
			if err != nil {
				return Memory{}, err
			}
			if !actor.Owner {
				if err := s.requireLease(ctx, tx, actor, LeaseInput{Project: in.Project, TaskID: in.TaskID, ClaimToken: in.ClaimToken}, now); err != nil {
					return Memory{}, err
				}
			}
		}
		out, err := draft.RecordRevision(ctx, receipts, actor.ID, actor.Owner,
			func(ref MemoryRef) (storage.RuntimeMemoryRecord, error) {
				row, err := s.readVisibleMemory(ctx, tx, ref)
				if errors.Is(err, sql.ErrNoRows) {
					return storage.RuntimeMemoryRecord{}, receiptResultError{fault("NOT_FOUND", "Memory version not found.")}
				}
				return row.record(), err
			}, func() (storage.RuntimeMemoryRecord, error) {
				row, err := s.writeMemoryRevision(ctx, tx, actor, draft, now)
				return row.record(), err
			})
		return runtimeMemory(out), err
	})
}

// record converts an application response to the shared storage value.
func (m Memory) record() storage.RuntimeMemoryRecord {
	return storage.RuntimeMemoryRecord{MemoryRef: m.ref(), Body: m.Body, Author: m.Author, Created: m.Created}
}

// writeMemoryRevision applies a new mutation after current authorization and replay checks.
func (s *Store) writeMemoryRevision(ctx context.Context, tx *sql.Tx, actor Actor, in storage.RuntimeMemoryWrite, now int64) (Memory, error) {
	if in.Scope == "task" && !actor.Owner {
		if err := s.renew(ctx, tx, in.TaskID, actor.ID, now, PresenceInput{}); err != nil {
			return Memory{}, err
		}
	}
	head, retired, err := s.readMemoryHead(ctx, tx, in.MemoryRef)
	if err != nil {
		return Memory{}, err
	}
	if in.ExpectedVersion != nil && *in.ExpectedVersion != head.Version {
		return Memory{}, fault("CONFLICT", "Memory version changed.")
	}
	if retired > 0 && in.ExpectedVersion == nil {
		return Memory{}, fault("CONFLICT", "Supply the current version when writing a previously deleted memory.")
	}
	if head.Version > retired && head.Body == in.Body {
		return head, nil
	}
	return s.appendMemoryVersion(ctx, tx, in.MemoryRef, actor.ID, in.Body, head.Version+1, now)
}

func prepareMemoryWrite(actor Actor, in *MemoryInput) (MemoryRef, error) {
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return MemoryRef{}, err
	}
	ref, err := normalizeMemoryRef(actor, memoryQueryRef(in.MemoryQuery))
	if err != nil {
		return ref, err
	}
	in.Scope = ref.Scope
	if len(in.Body) > maxMemoryBytes || (in.Body == "" && in.Scope != "file") {
		return ref, fault("VALIDATION", "Invalid memory key, scope or content.")
	}
	in.Body, in.Text = sanitizeMemory(in.Body), ""
	return ref, nil
}

func (s *Store) appendMemoryVersion(ctx context.Context, tx *sql.Tx, ref MemoryRef, author, body string, version int, now int64) (Memory, error) {
	p, err := s.memoryContentWriter(ctx, tx)
	if err != nil {
		return Memory{}, err
	}
	ref.Version = version
	ciphertext, err := p.sealMemoryBody(ref, body)
	if err != nil {
		return Memory{}, err
	}
	row := sqlite.EncryptedMemoryRevision{MemoryRef: ref, Author: author, Created: time.UnixMilli(now).UTC(),
		Ciphertext: ciphertext, Size: len(body)}
	if err := sqlite.InsertMemoryRevision(ctx, tx, row); err != nil {
		return Memory{}, err
	}
	if err := event(ctx, tx, ref.Project, ref.TaskID, author, "memory_saved", "", now); err != nil {
		return Memory{}, err
	}
	out := newMemory(ref)
	out.Body, out.Author, out.Version, out.Created = body, author, version, row.Created
	return out, nil
}

func (s *Store) SearchMemory(ctx context.Context, actor Actor, in MemoryQuery) ([]Memory, error) {
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return s.memoryResults(ctx, actor, in, false)
}

func (s *Store) MemoryHistory(ctx context.Context, actor Actor, in MemoryQuery) ([]Memory, error) {
	if in.Scope == "" || !validMemoryKey(in.Key) {
		return nil, fault("VALIDATION", "Specify the memory scope and key.")
	}
	if actor.credentialPolicy != "" {
		ref, err := normalizeMemoryRef(actor, memoryQueryRef(in))
		if err != nil {
			return nil, err
		}
		ctx = storage.WithMemoryCredentialOperation(ctx, ref, storage.CredentialMemoryRead)
	}
	return s.memoryResults(ctx, actor, in, true)
}

func (s *Store) memoryResults(ctx context.Context, actor Actor, in MemoryQuery, history bool) ([]Memory, error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if in.Scope == "file" && !actor.Owner {
		return nil, fault("FORBIDDEN", "Backup access requires the Owner.")
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) ([]Memory, error) {
		if err := s.authorizeReadProjectTx(ctx, tx, actor, in.Project); err != nil {
			return nil, err
		}
		p, err := s.readContentProtection(ctx, tx)
		if err != nil {
			return nil, err
		}
		rows, err := sqlite.SearchMemory(ctx, tx, sqlite.MemorySearchQuery{
			Ref: memoryQueryRef(in), Text: in.Text, ActorID: actor.ID, ProjectOwner: actor.Owner, History: history,
		}, p.openMemoryBody)
		if err != nil {
			return nil, err
		}
		out := make([]Memory, 0, len(rows))
		for _, row := range rows {
			out = append(out, runtimeMemory(row))
		}
		return out, nil
	})
}
