// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
)

type MemoryFileRef = storage.MemoryFileRef

type MemoryFileInput struct {
	MemoryFileRef
	Content         string `json:"content"`
	ExpectedVersion *int   `json:"expected_version,omitempty"`
	RequestID       string `json:"request_id,omitempty"`
}

func memoryFileReference(actor Actor, in MemoryFileRef) (MemoryRef, error) {
	if err := ownerOnly(actor); err != nil {
		return MemoryRef{}, err
	}
	if !validID(in.Machine) || !in.ValidPath() {
		return MemoryRef{}, fault("VALIDATION", "Supply a machine identifier and a supported logical backup path.")
	}
	return in.Address(), nil
}

// memoryInput produces the shared backup command and its stable request coordinates.
func (in MemoryFileInput) memoryInput(actor Actor) (MemoryInput, error) {
	ref, err := memoryFileReference(actor, in.MemoryFileRef)
	if err != nil {
		return MemoryInput{}, err
	}
	if in.Version != 0 || !utf8.ValidString(in.Content) {
		return MemoryInput{}, fault("VALIDATION", "Use valid UTF-8 text and an optional expected version for a backup.")
	}
	return MemoryInput{MemoryQuery: MemoryQuery{Project: ref.Project, Scope: ref.Scope, Key: ref.Key},
		Body: in.Content, ExpectedVersion: in.ExpectedVersion, RequestID: in.RequestID}, nil
}

// PutMemoryFile writes a workspace revision through the normal protected memory command.
func (s *Store) PutMemoryFile(ctx context.Context, actor Actor, in MemoryFileInput) (Memory, error) {
	draft, err := in.memoryInput(actor)
	if err != nil {
		return Memory{}, err
	}
	return s.PutMemory(ctx, actor, draft)
}

func (s *Store) GetMemoryFile(ctx context.Context, actor Actor, in MemoryFileRef) (Memory, error) {
	ref, err := memoryFileReference(actor, in)
	if err != nil {
		return Memory{}, err
	}
	return s.GetMemory(ctx, actor, ref)
}
