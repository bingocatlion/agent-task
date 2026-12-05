// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"strconv"

	"mantis.local/mantis/hub/storage"
)

const (
	// Bound immutable leaf size independently of the total accepted bundle size.
	planPartBytes = 256 << 10
	// JSON may escape each source byte into six bytes. Leave room for manifest options.
	maxPlanPayloadBytes = 6*storage.MaxPlanBundleBytes + maxPlanManifestBytes
)

type planEncryptedParts struct {
	Size   int
	Digest string
}

func (s *TenantStore) putPlanParts(tx *runtimeMutation, project, base string, data []byte) (planEncryptedParts, error) {
	var empty planEncryptedParts
	if len(data) == 0 || len(data) > maxPlanPayloadBytes {
		return empty, runtimeFault("TOO_LARGE", "Encoded OpenSpec data exceeds the storage limit.")
	}
	for offset, i := 0, 0; offset < len(data); offset, i = offset+planPartBytes, i+1 {
		key := base + "/" + strconv.Itoa(i)
		part, err := s.contentKeys.Seal(tx.snapshot.tenant, project, []byte(key), data[offset:min(len(data), offset+planPartBytes)])
		if err != nil {
			return empty, err
		}
		if err := tx.put(key, part); err != nil {
			return empty, err
		}
	}
	return planEncryptedParts{Size: len(data), Digest: contentRef(data)}, nil
}

func readPlanParts(ctx context.Context, view Snapshot, project, base string, spec planEncryptedParts) ([]byte, error) {
	if err := view.store.requireKnowledgeKeys(); err != nil {
		return nil, err
	}
	return openPlanParts(view.store.contentKeys, view.tenant, project, base, spec, func(key string) ([]byte, bool, error) {
		return record[[]byte](ctx, view, key)
	})
}

func openPlanParts(keys *storage.ContentKeyring, tenant, project, base string, spec planEncryptedParts,
	read func(string) ([]byte, bool, error),
) ([]byte, error) {
	if spec.Size < 1 || spec.Size > maxPlanPayloadBytes || !validNodeRef(spec.Digest) {
		return nil, ErrNodeIntegrity
	}
	data := make([]byte, 0, spec.Size)
	for i := 0; len(data) < spec.Size; i++ {
		key := base + "/" + strconv.Itoa(i)
		sealed, found, err := read(key)
		if err != nil {
			return nil, err
		}
		if !found || len(sealed) > planPartBytes+128 {
			return nil, ErrNodeIntegrity
		}
		part, err := keys.Open(tenant, project, []byte(key), sealed)
		if err != nil {
			return nil, err
		}
		if len(part) != min(spec.Size-len(data), planPartBytes) {
			return nil, ErrNodeIntegrity
		}
		data = append(data, part...)
	}
	if contentRef(data) != spec.Digest {
		return nil, ErrNodeIntegrity
	}
	return data, nil
}
