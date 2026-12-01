package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"

	"mantis.local/mantis/hub"
)

// auditDatabase applies pending SQL and logs each committed receipt before serving traffic.
func auditDatabase(ctx context.Context, store *hub.Store) error {
	status, err := store.Migrate(ctx)
	if err != nil {
		return fmt.Errorf("Hub database migration audit failed: %w", err)
	}
	for _, record := range status.Recorded {
		slog.Info("Hub SQL migration recorded", "version", record.Version, "filename", record.Filename,
			"sha256", record.SHA256, "origin", record.Origin, "recorded_at", record.RecordedAt)
	}
	slog.Info("Hub database migration audit passed", "schema_version", status.Version, "sql_versions", len(status.History))
	return nil
}

// databaseStatus exposes the verified SQL history without applying migrations.
func databaseStatus(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("db-status", flag.ContinueOnError)
	db := flags.String("db", defaultDB, "Existing SQLite database file")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if _, err := os.Lstat(*db); err != nil {
		return err
	}
	store, err := hub.Open(*db, hub.Options{})
	if err != nil {
		return err
	}
	defer store.Close()
	status, err := store.MigrationStatus(ctx)
	if err != nil {
		return fmt.Errorf("Hub database migration audit failed: %w", err)
	}
	return json.NewEncoder(os.Stdout).Encode(status)
}
