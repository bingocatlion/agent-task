package hub

import (
	"context"
	"fmt"

	"mantis.local/mantis/hub/storage"
)

type MigrationRecord = storage.MigrationRecord
type MigrationStatus = storage.MigrationStatus

// Init preserves the existing initialization API for embedded callers.
func (s *Store) Init(ctx context.Context) error {
	_, err := s.Migrate(ctx)
	return err
}

// Ready checks that the physical schema and ledger match the selected backend.
func (s *Store) Ready(ctx context.Context) error {
	status, err := s.MigrationStatus(ctx)
	if err != nil {
		return err
	}
	if status.Version != status.TargetVersion {
		return fmt.Errorf("Hub schema version %d requires upgrade to %d", status.Version, status.TargetVersion)
	}
	if err := s.contentProtectionReady(ctx); err != nil {
		return err
	}
	return s.graphProtectionReady(ctx)
}

func (s *Store) MigrationStatus(ctx context.Context) (MigrationStatus, error) {
	return s.schema.Audit(ctx)
}

func (s *Store) Migrate(ctx context.Context) (MigrationStatus, error) {
	if _, err := s.contentKeys(); err != nil {
		return MigrationStatus{}, err
	}
	status, err := s.schema.Migrate(ctx)
	if err != nil {
		return status, err
	}
	if err := s.migrateContentProtection(ctx); err != nil {
		return status, err
	}
	if err := s.migrateGraphProtection(ctx); err != nil {
		return status, err
	}
	return status, s.graphProtectionReady(ctx)
}
