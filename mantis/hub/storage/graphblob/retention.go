// SPDX-License-Identifier: GPL-3.0-only
package graphblob

import (
	"context"
	"errors"
	"time"
)

// RetentionTarget records an observed version without allowing its name to be opened directly.
type RetentionTarget struct {
	Repository, Name, Digest, Identity string
	Size                               int64
	Modified                           time.Time
}

// ReserveRetentionTarget records the storage adapter's stable identity for later reconciliation.
func ReserveRetentionTarget(repository string, observed Candidate) (RetentionTarget, error) {
	file, ok := observed.(IdentifiedJournalCandidate)
	if !ok || file.RetentionIdentity() == "" {
		return RetentionTarget{}, errors.New("graph blob does not have a stable retention identity")
	}
	return RetentionTarget{Repository: repository, Name: file.RetentionName(), Digest: file.ContentDigest(),
		Identity: file.RetentionIdentity(), Size: file.RetentionSize(), Modified: file.ModifiedAt()}, nil
}

// ReconcileRetention removes only the reserved versions under the caller's maintenance lock.
// directory maps a logical repository to its blob namespace when they differ.
func ReconcileRetention(ctx context.Context, blobs JournalStore, targets []RetentionTarget, directory func(string) string,
	referenced func(context.Context, string, string) (bool, error),
) (int, error) {
	files := make(map[string]map[string]IdentifiedJournalCandidate)
	changed := make(map[string]bool)
	retired := 0
	for _, target := range targets {
		if target.Digest != "" {
			keep, err := referenced(ctx, target.Repository, target.Digest)
			if err != nil {
				return 0, err
			}
			if keep {
				continue
			}
		}
		namespace := target.Repository
		if directory != nil {
			namespace = directory(namespace)
		}
		current, listed := files[namespace]
		if !listed {
			var err error
			current, err = listRetentionCandidates(ctx, blobs, namespace)
			if err != nil {
				return 0, err
			}
			files[namespace] = current
		}
		if candidate := current[target.Name]; candidate != nil {
			if candidate.RetentionIdentity() != target.Identity || candidate.ContentDigest() != target.Digest ||
				candidate.RetentionSize() != target.Size || !candidate.ModifiedAt().Equal(target.Modified) {
				continue
			}
			removed, err := blobs.RemoveCandidate(ctx, namespace, candidate)
			if err != nil {
				return 0, err
			}
			if !removed {
				continue
			}
		}
		// An earlier attempt may have removed this version before committing the receipt.
		retired++
		changed[namespace] = true
	}
	for namespace := range changed {
		if err := blobs.SyncRepository(ctx, namespace); err != nil {
			return 0, err
		}
	}
	return retired, nil
}

// listRetentionCandidates indexes the present objects by their adapter-defined locators.
func listRetentionCandidates(ctx context.Context, blobs JournalStore, directory string) (map[string]IdentifiedJournalCandidate, error) {
	files, err := blobs.List(ctx, directory)
	if err != nil {
		return nil, err
	}
	out := make(map[string]IdentifiedJournalCandidate, len(files))
	for _, file := range files {
		candidate, ok := file.(IdentifiedJournalCandidate)
		if !ok || candidate.RetentionIdentity() == "" || out[candidate.RetentionName()] != nil {
			return nil, errors.New("graph blob list does not provide distinct retention identities")
		}
		out[candidate.RetentionName()] = candidate
	}
	return out, nil
}
