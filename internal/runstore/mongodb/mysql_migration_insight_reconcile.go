// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/insightstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const maxReconciledNativeInsightExecutions = 10_000

type MySQLMongoInsightReconciledMetrics struct {
	SourceCount            int   `json:"sourceCount"`
	ArchivedExecutionCount int   `json:"archivedExecutionCount"`
	NativeExecutionCount   int   `json:"nativeExecutionCount"`
	OverlapExecutionCount  int   `json:"overlapExecutionCount"`
	ExecutionCount         int   `json:"executionCount"`
	TotalTokens            int64 `json:"totalTokens"`
}

func reconcileInsightAliasSnapshot(ctx context.Context, executions *mongo.Collection, proposal MySQLMongoInsightAliasProposal,
	stage mysqlMongoVerifiedStage, original MySQLMongoFrozenInsightIdentityExport, mappings []MySQLMongoInsightAliasMapping,
	proofs map[string]MySQLMongoInsightProvisionReceipt, snapshot *json.Encoder,
) (MySQLMongoInsightReconciledMetrics, error) {
	var zero MySQLMongoInsightReconciledMetrics
	archived, err := executionstorage.ProjectFrozenInsightReport(proposal.ProjectID, domain.AnalyticsFilter{Grain: "all", TimeZone: "UTC"},
		stage.proof.history.Insight, original.Coverage)
	if err != nil {
		return zero, err
	}
	report := MySQLMongoInsightReconciledMetrics{SourceCount: archived.SourceCount, ArchivedExecutionCount: archived.ExecutionCount,
		ExecutionCount: archived.ExecutionCount, TotalTokens: archived.TotalTokens}
	liveSourceByArchived := make(map[string]string, len(mappings))
	expectedOverlap := 0
	for _, mapping := range mappings {
		liveSourceByArchived[mapping.ArchivedSourceID] = mapping.LiveSourceID
		expectedOverlap += mapping.OverlapCount
	}
	archivedNativeKeys := make(map[string]struct{}, len(original.Executions))
	for _, identity := range original.Executions {
		if live := liveSourceByArchived[identity.SourceID]; live != "" {
			archivedNativeKeys[insightKey(live, identity.RecordID)] = struct{}{}
		}
	}

	// All native sources in this isolated candidate were checked with the
	// exact provision proofs. Scan the entire bounded collection so a row
	// with tampered scope indexes cannot go missing from the totals.
	find := options.Find().SetLimit(maxReconciledNativeInsightExecutions + 1)
	if snapshot != nil {
		find.SetSort(bson.D{{Key: "_id", Value: 1}})
	}
	cursor, err := executions.Find(ctx, bson.D{}, find)
	if err != nil {
		return zero, err
	}
	defer cursor.Close(ctx)
	seenExecutionKeys := make(map[string]struct{})
	for cursor.Next(ctx) {
		if report.NativeExecutionCount == maxReconciledNativeInsightExecutions {
			return zero, errors.New("Insight reconciliation exceeded its complete native execution bound")
		}
		var doc insightExecutionDoc
		if err := cursor.Decode(&doc); err != nil {
			return zero, errors.New("Insight reconciliation could not read a native execution")
		}
		proof, found := proofs[doc.SourceID]
		if !found {
			return zero, errors.New("Insight reconciliation found a native execution without an approved source")
		}
		value, err := readInsightAliasExecution(doc, proof)
		if err != nil {
			return zero, err
		}
		if _, seen := seenExecutionKeys[doc.ExecutionKey]; seen {
			return zero, errors.New("Insight reconciliation found a repeated native execution key")
		}
		seenExecutionKeys[doc.ExecutionKey] = struct{}{}
		if snapshot != nil {
			facts, err := executionstorage.FrozenInsightReplayFactsDigest(insightstore.Execution{ID: doc.ID, SourceID: doc.SourceID,
				ProjectID: doc.ProjectID, UserID: doc.UserID, Value: value})
			if err != nil {
				return zero, err
			}
			if err := snapshot.Encode([]any{doc.ID, doc.ExecutionKey, doc.SourceID, doc.ReceivedAtNS, facts}); err != nil {
				return zero, err
			}
		}
		report.NativeExecutionCount++
		if _, archived := archivedNativeKeys[doc.ID]; archived {
			// The alias verifier already compared both immutable keys and
			// the typed facts in this transaction's snapshot.
			report.OverlapExecutionCount++
			continue
		}
		normalized := value
		if insightstore.NormalizeExecution(&normalized, time.Unix(0, doc.ReceivedAtNS)) != "" ||
			!normalized.StartedAt.Equal(value.StartedAt) || !normalized.FinishedAt.Equal(value.FinishedAt) {
			return zero, errors.New("Insight reconciliation found a native execution outside the ingest contract")
		}
		for _, item := range value.Usage {
			// Native ingest validation already bounded each token count.
			tokens := item.InputTokens + item.OutputTokens
			if tokens > math.MaxInt64-report.TotalTokens {
				return zero, errors.New("Insight reconciliation token totals exceed the supported range")
			}
			report.TotalTokens += tokens
		}
		report.ExecutionCount++
	}
	if err := cursor.Err(); err != nil {
		return zero, err
	}
	if report.OverlapExecutionCount != expectedOverlap {
		return zero, errors.New("Insight reconciliation execution overlap differs from its authenticated snapshot proof")
	}
	return report, nil
}
