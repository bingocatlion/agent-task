package hub

import (
	"context"

	"mantis.local/mantis/hub/storage"
)

func (s *Store) StorageIdentity(ctx context.Context, actor Actor) (storage.Identity, error) {
	if err := ownerOnly(actor); err != nil {
		return storage.Identity{}, err
	}
	return s.schema.Identity(ctx)
}
