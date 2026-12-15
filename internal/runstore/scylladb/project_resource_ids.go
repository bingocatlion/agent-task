// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"

	"github.com/gocql/gocql"
)

// A resource locator reserves an ID across projects. The project record is
// always the authority for the resource and can reject an orphaned locator.
func (r *ProjectsRepo) reserveProjectResource(ctx context.Context, key, projectID string) (bool, error) {
	query := "INSERT INTO " + r.resourceIDs + " (resource_id, project_id) VALUES (?, ?) IF NOT EXISTS"
	applied, err := r.session.QueryWithContext(ctx, query, key, projectID).Consistency(gocql.LocalQuorum).
		SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).
		RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).MapScanCAS(make(map[string]any))
	if err != nil {
		return false, catalogFailure(ctx, "could not reserve a ScyllaDB execution project resource ID")
	}
	return applied, nil
}

func (r *ProjectsRepo) projectResourceProject(ctx context.Context, key string) (string, bool, error) {
	query := "SELECT project_id FROM " + r.resourceIDs + " WHERE resource_id = ?"
	var projectID string
	err := r.session.QueryWithContext(ctx, query, key).Consistency(gocql.LocalSerial).Scan(&projectID)
	if errors.Is(err, gocql.ErrNotFound) {
		return "", false, nil
	}
	if err != nil || !validProjectID(projectID) {
		return "", false, catalogFailure(ctx, "could not read a ScyllaDB execution project resource ID")
	}
	return projectID, true, nil
}
