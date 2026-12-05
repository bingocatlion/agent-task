// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

type archivedPlanConflict struct {
	Conflict          planConflictDocument `bson:",inline"`
	ReviewedAt        *time.Time           `bson:"reviewed_at,omitempty"`
	ReviewedBy        *string              `bson:"reviewed_by,omitempty"`
	ReviewedSubmillis int                  `bson:"reviewed_submillis,omitempty"`
}

func (archive RuntimeArchive) PlanConflictCount() int { return len(archive.planConflicts) }

func (rows *mongoArchiveRows) projectPlanConflicts(ctx context.Context, image *RuntimeArchive) error {
	projects := make(map[projectID]bool)
	for _, id := range sortedArchivePlanIDs(rows.planConflicts) {
		if err := ctx.Err(); err != nil {
			return err
		}
		row := rows.planConflicts[id]
		conflict := row.Conflict
		_, project := rows.projects[id.Plan.Scope]
		if !project || !identifier.MatchString(id.Plan.Change) || !identifier.MatchString(id.Reference) || conflict.LastSeen.IsZero() ||
			!validConflictDetails(conflict.Phase, conflict.SourceID, conflict.Code) ||
			!rows.validArchivePlanCipher(id.Plan.Scope, conflict.Content, maxPlanConflictMessage) {
			return errors.New("MongoDB archive OpenSpec conflict has invalid scope, metadata or key registration")
		}
		seenAt, err := restoreTimelineTime(conflict.LastSeen, conflict.LastSeenSubmillis)
		if err != nil {
			return err
		}
		reviewedAt, err := restoreOptionalTimelineTime(row.ReviewedAt, row.ReviewedSubmillis)
		if err != nil {
			return err
		}
		if (reviewedAt == nil) != (row.ReviewedBy == nil) ||
			reviewedAt != nil && (reviewedAt.Before(seenAt) || *row.ReviewedBy != archiveOwner) {
			return errors.New("MongoDB archive OpenSpec conflict has invalid review provenance")
		}
		projects[id.Plan.Scope] = true
		row.Conflict.LastSeen, row.Conflict.LastSeenSubmillis = seenAt, 0
		row.ReviewedAt, row.ReviewedSubmillis = reviewedAt, 0
		image.planConflicts = append(image.planConflicts, row)
	}
	image.planConflictKeys = make(map[contentKeyID]contentKeyDocument)
	for id, row := range rows.planKeys {
		_, hasDocuments := image.documentKeys[id]
		_, hasMemory := image.memoryKeys[id]
		_, hasDraft := image.planDrafts.keys[id]
		if projects[id.Project] && !hasDocuments && !hasMemory && !hasDraft {
			image.planConflictKeys[id] = row
			image.Unmapped[planContentKeyCollection]--
		}
	}
	if image.Unmapped[planContentKeyCollection] == 0 {
		delete(image.Unmapped, planContentKeyCollection)
	}
	return nil
}

func (archive RuntimeArchive) planConflictTable(keys *storage.ContentKeyring) storage.RuntimeArchivePlanConflicts {
	if len(archive.planConflicts) == 0 {
		return storage.RuntimeArchivePlanConflicts{}
	}
	source := Store{contentKeys: keys}
	rows := make([]func() ([]any, error), 0, len(archive.planConflicts))
	for _, row := range archive.planConflicts {
		rows = append(rows, func() ([]any, error) {
			conflict := row.Conflict
			binding := conflictContentBinding(conflict.Phase, conflict.SourceID, conflict.Code)
			body, err := source.openPlanBytes(conflict.ID, planConflictContent, binding, conflict.Content)
			if err != nil {
				return nil, err
			}
			if !validConflictMessage(string(body)) {
				clear(body)
				return nil, errors.New("MongoDB archive OpenSpec conflict message is invalid")
			}
			var reviewed, reviewer any
			if row.ReviewedAt != nil {
				reviewed, reviewer = row.ReviewedAt.UTC(), *row.ReviewedBy
			}
			id := conflict.ID
			return []any{archive.Tenant, id.Plan.Scope.Project, id.Plan.Change, id.Reference, conflict.Phase, conflict.SourceID,
				conflict.Code, "", body, conflict.LastSeen.UTC(), reviewed, reviewer}, nil
		})
	}
	const table = "plan_import_conflicts"
	return storage.RuntimeArchivePlanConflicts{Rows: int64(len(rows)), SourceKeys: int64(len(archive.planConflictKeys)),
		Table: storage.CutoverTable{Name: table, Relation: table,
			Columns: strings.Fields("tenant_id project_id change_key id phase source_id code message message_ciphertext last_seen reviewed_at reviewed_by"),
			Open: func(ctx context.Context) (storage.CutoverRows, error) {
				if keys == nil {
					return nil, errors.New("MongoDB OpenSpec conflict archive requires the original content keyring")
				}
				return &archiveProjectionRows{ctx: ctx, rows: rows}, nil
			}}}
}
