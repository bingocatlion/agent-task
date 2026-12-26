// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

var _ runstore.HTTPStore = (*RunsRepo)(nil)

func (r *RunsRepo) RunHeader(id string) (domain.Run, error) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	var snapshot runSnapshot
	err := r.db.Collection(runSnapshots).FindOne(ctx, idFilter(id)).Decode(&snapshot)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Run{}, nil
	}
	if err != nil {
		return domain.Run{}, err
	}
	return snapshot.decodeHeader()
}

func (r *RunsRepo) RunWorkflowProjectID(id string) (string, error) {
	run, err := r.RunHeader(id)
	return strings.TrimSpace(run.WorkflowSnapshot.ProjectID), err
}

// RunView returns the run detail without loading artifact bodies or log tails.
func (r *RunsRepo) RunView(id string) (domain.Run, bool) {
	run, found, err := r.RunViewContext(context.Background(), id)
	return run, found && err == nil
}

func (r *RunsRepo) RunViewContext(ctx context.Context, id string) (domain.Run, bool, error) {
	run, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (domain.Run, error) {
		return r.readRunWithSelectedEvents(ctx, id)
	})
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Run{}, false, nil
	}
	if err != nil {
		return domain.Run{}, false, err
	}
	return run, true, nil
}
