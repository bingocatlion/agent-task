// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"encoding/json"
	"fmt"

	"agentflow/internal/domain"
)

type timelineCounters struct {
	Revision  int   `bson:"revision"`
	Log       int64 `bson:"log"`
	Telemetry int64 `bson:"telemetry"`
}

func timelineCountersFor(run domain.Run) timelineCounters {
	return timelineCounters{Revision: run.Revision, Log: run.LogSequence, Telemetry: run.TelemetrySequence}
}

type entryTimeline struct {
	NodeID    string `bson:"node_id"`
	Adapter   string `bson:"adapter,omitempty"`
	Category  string `bson:"category,omitempty"`
	EventType string `bson:"event_type,omitempty"`
	EventNS   *int64 `bson:"event_ns,omitempty"`
}

func timelineFor(value any) *entryTimeline {
	switch value := value.(type) {
	case domain.RunEvent:
		meta := entryTimeline{NodeID: value.NodeID, EventType: value.Type}
		if !value.Timestamp.IsZero() {
			eventNS := value.Timestamp.UnixNano()
			meta.EventNS = &eventNS
		}
		return &meta
	case domain.LogRecord:
		return &entryTimeline{NodeID: value.Context.NodeID}
	case domain.TelemetryEvent:
		return &entryTimeline{NodeID: value.NodeID, Adapter: value.Source.Adapter, Category: value.Category}
	default:
		return nil
	}
}

func timelineFromPayload[T any](row runEntry) (*entryTimeline, error) {
	var value T
	if err := json.Unmarshal(row.Payload, &value); err != nil {
		return nil, fmt.Errorf("decode %s projection at position %d: %w", row.Kind, row.Position, err)
	}
	return timelineFor(value), nil
}

// The stream shape keeps the same rune limits as the relational RunView,
// including the extra rune the API uses to decide whether to add an ellipsis.
func streamNodePayload(node *domain.NodeRun) ([]byte, error) {
	if node == nil {
		return json.Marshal(node)
	}
	copy := *node
	copy.Output = firstRunes(node.Output, 2501)
	copy.Error = firstRunes(node.Error, 1201)
	copy.Feedback = firstRunes(node.Feedback, 801)
	copy.Activity = firstRunes(node.Activity, 301)
	return json.Marshal(copy)
}

func firstRunes(s string, limit int) string {
	for i := range s {
		if limit == 0 {
			return s[:i]
		}
		limit--
	}
	return s
}
