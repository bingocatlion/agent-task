// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"encoding/json"
	"errors"

	"agentflow/internal/insightstore"
)

// frozenInsightReplayFactsDigest compares typed report facts after a source
// relationship has been established independently. URLs, presentation names,
// source-local user identifiers and arrival times are transport metadata.
func frozenInsightReplayFactsDigest(row insightstore.Execution) (string, error) {
	v := row.Value
	if !validFrozenInsightIdentity(row.ProjectID) || !validFrozenInsightIdentity(row.SourceID) ||
		!validFrozenInsightIdentity(v.ID) || !validFrozenInsightIdentity(v.ExternalExecutionID) || !validFrozenInsightIdentity(v.Workflow.ID) ||
		v.Type != "workflow_execution" || (v.Status != "succeeded" && v.Status != "failed" && v.Status != "cancelled") ||
		v.StartedAt.IsZero() || v.FinishedAt.Before(v.StartedAt) || len(v.Usage) == 0 || len(v.Usage) > 64 ||
		(v.ExternalUserID == "" && row.UserID != 0) || (v.ExternalUserID != "" && row.UserID <= 0) {
		return "", errors.New("frozen Insight replay evidence requires exact scoped facts and attribution")
	}
	// Use the same projection for the archived facts and a future native
	// replay. Leave usage ordering, duration presence, and exact clocks intact.
	v.URL, v.Workflow.Name, v.ExternalUserID = "", "", ""
	v.StartedAt, v.FinishedAt = v.StartedAt.UTC(), v.FinishedAt.UTC()
	body, err := json.Marshal([]any{"mantis-frozen-insight-replay-facts-v1", row.ProjectID, row.UserID, v})
	if err != nil {
		return "", errors.New("could not encode frozen Insight replay facts")
	}
	return digestBytes(body), nil
}
