// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
	"mantis.local/mantis/hub/storage/sqlite"
)

type MemoryFilePinInput = storage.MemoryFilePin

func validateMemoryFilePin(actor Actor, in MemoryFilePinInput) (MemoryRef, error) {
	ref, err := memoryFileReference(actor, in.MemoryFileRef)
	if err != nil {
		return MemoryRef{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return MemoryRef{}, err
	}
	if in.Version <= 0 || in.Pinned == nil {
		return MemoryRef{}, fault("VALIDATION", "Supply an exact file version and a pinned flag.")
	}
	return ref, validateOptionalCommandRequestID(in.RequestID)
}

// PinMemoryFile records the original Owner acknowledgment with the protection change.
func (s *Store) PinMemoryFile(ctx context.Context, actor Actor, in MemoryFilePinInput) (MemoryFilePinInput, error) {
	ref, err := validateMemoryFilePin(actor, in)
	if err != nil {
		return MemoryFilePinInput{}, err
	}
	return runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (MemoryFilePinInput, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return MemoryFilePinInput{}, err
		}
		return in.Record(ctx, receipts, func() error {
			if *in.Pinned {
				if _, err := s.readVisibleMemory(ctx, tx, ref); err != nil {
					if errors.Is(err, sql.ErrNoRows) {
						return fault("NOT_FOUND", "Memory file version was not found.")
					}
					return err
				}
			}
			if err := sqlite.SetMemoryFilePin(ctx, tx, ref, *in.Pinned); err != nil {
				return err
			}
			if in.RequestID != "" {
				return event(ctx, tx, in.Project, "", actor.ID, storage.MemoryFilePinEvent, in.Status(), s.now().UnixMilli())
			}
			return nil
		})
	})
}

type KnowledgeRetentionInput struct {
	Project          string `json:"project"`
	FileKeepVersions int    `json:"file_keep_versions,omitempty"`
	FileMaxAgeHours  int    `json:"file_max_age_hours,omitempty"`
	BlobMinAgeHours  int    `json:"blob_min_age_hours,omitempty"`
	RequestID        string `json:"request_id,omitempty"`
	Limit            int    `json:"limit,omitempty"`
	Apply            bool   `json:"apply,omitempty"`
}

type KnowledgeRetentionReport struct {
	Project      string `json:"project"`
	Applied      bool   `json:"applied"`
	FileVersions int    `json:"file_versions"`
	GraphObjects int    `json:"graph_objects"`
}

func (in KnowledgeRetentionInput) files() storage.MemoryFileRetentionInput {
	return storage.MemoryFileRetentionInput{Project: in.Project, FileKeepVersions: in.FileKeepVersions,
		FileMaxAgeHours: in.FileMaxAgeHours, Limit: in.Limit, Apply: in.Apply}
}

func (in *KnowledgeRetentionInput) normalize() error {
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return err
	}
	policy := in.files()
	if err := normalizeMemoryFileRetention(&policy); err != nil {
		return err
	}
	in.FileKeepVersions, in.FileMaxAgeHours, in.Limit = policy.FileKeepVersions, policy.FileMaxAgeHours, policy.Limit
	if in.BlobMinAgeHours == 0 {
		in.BlobMinAgeHours = 24
	}
	if in.BlobMinAgeHours < 1 || in.BlobMinAgeHours > 24*365*100 {
		return fault("VALIDATION", "Provide positive retention settings and a batch limit from 1 through 1000.")
	}
	return nil
}

func (s *Store) RetainKnowledge(ctx context.Context, actor Actor, in KnowledgeRetentionInput) (KnowledgeRetentionReport, error) {
	if err := ownerOnly(actor); err != nil {
		return KnowledgeRetentionReport{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return KnowledgeRetentionReport{}, err
	}
	if err := in.normalize(); err != nil {
		return KnowledgeRetentionReport{}, err
	}
	if in.Apply {
		return s.applyKnowledgeRetention(ctx, actor, in)
	}
	return withGraphMaintenance(ctx, s, func() (KnowledgeRetentionReport, error) {
		if err := s.graphProtectionReady(ctx); err != nil {
			return KnowledgeRetentionReport{}, err
		}
		return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (KnowledgeRetentionReport, error) {
			files, graphs, err := s.planKnowledgeRetention(ctx, tx, in)
			return KnowledgeRetentionReport{Project: in.Project, FileVersions: len(files), GraphObjects: len(graphs)}, err
		})
	})
}

func (s *PostgresRuntime) knowledgeMaintenance() storage.RuntimeKnowledgeMaintenance {
	backend, _ := s.schema.(storage.RuntimeKnowledgeMaintenance)
	return backend
}

func (s *PostgresRuntime) retainKnowledge(ctx context.Context, actor Actor, in KnowledgeRetentionInput) (KnowledgeRetentionReport, error) {
	if err := ownerOnly(actor); err != nil {
		return KnowledgeRetentionReport{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return KnowledgeRetentionReport{}, err
	}
	if err := in.normalize(); err != nil {
		return KnowledgeRetentionReport{}, err
	}
	out, err := s.knowledgeMaintenance().RetainRuntimeKnowledge(ctx, s.projectKey(in.Project), actor.runtimeCredential,
		in.runtimePolicy())
	return KnowledgeRetentionReport{Project: in.Project, Applied: in.Apply, FileVersions: out.FileVersions, GraphObjects: out.GraphObjects}, err
}

func (in KnowledgeRetentionInput) runtimePolicy() storage.RuntimeKnowledgeRetention {
	return storage.RuntimeKnowledgeRetention{MemoryFileRetentionInput: in.files(), BlobMinAgeHours: in.BlobMinAgeHours, RequestID: in.RequestID}
}

func (s *Store) planKnowledgeRetention(ctx context.Context, tx *sql.Tx, in KnowledgeRetentionInput) ([]int64, []expiredGraphObject, error) {
	if err := requireProject(ctx, tx, in.Project); err != nil {
		return nil, nil, err
	}
	now := s.now()
	fileCutoff := now.Add(-time.Duration(in.FileMaxAgeHours) * time.Hour)
	versions, err := sqlite.ListExpiredMemoryFileVersions(ctx, tx, in.files(), fileCutoff.UnixMilli())
	if err != nil {
		return nil, nil, err
	}
	blobCutoff := now.Add(-time.Duration(in.BlobMinAgeHours) * time.Hour)
	graphs, err := s.expiredGraphObjects(ctx, tx, in.Project, blobCutoff, in.Limit)
	return versions, graphs, err
}

type expiredGraphObject struct {
	repo      string
	candidate graphblob.Candidate
}

func (s *Store) expiredGraphObjects(ctx context.Context, tx *sql.Tx, project string, cutoff time.Time, limit int) ([]expiredGraphObject, error) {
	repos, err := sqlite.ListRepositories(ctx, tx, project)
	if err != nil {
		return nil, err
	}
	var out []expiredGraphObject
	for _, binding := range repos {
		repo := binding.ID
		candidates, err := s.graphBlobs.List(ctx, repo)
		if err != nil {
			return nil, err
		}
		for _, candidate := range candidates {
			if !candidate.ModifiedAt().Before(cutoff) {
				continue
			}
			var active bool
			if digest := candidate.ContentDigest(); digest != "" {
				active, err = sqlite.GraphObjectReferenced(ctx, tx, repo, digest)
				if err != nil {
					return nil, err
				}
			}
			if !active {
				out = append(out, expiredGraphObject{repo: repo, candidate: candidate})
				if len(out) == limit {
					return out, nil
				}
			}
		}
	}
	return out, nil
}
