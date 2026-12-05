// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	planUpdatedSubmillisField    = "updated_submillis"
	planLastSeenSubmillisField   = "last_seen_submillis"
	planReviewedSubmillisField   = "reviewed_submillis"
	branchObservedSubmillisField = "observed_submillis"
)

type planBSONFields planDocument

type planBSON struct {
	Plan      planBSONFields `bson:",inline"`
	Remainder int            `bson:"updated_submillis,omitempty"`
}

func (doc planDocument) MarshalBSON() ([]byte, error) {
	return bson.Marshal(planBSON{Plan: planBSONFields(doc), Remainder: timelineRemainder(doc.Updated)})
}

func (doc *planDocument) UnmarshalBSON(raw []byte) error {
	var stored planBSON
	if err := bson.Unmarshal(raw, &stored); err != nil {
		return err
	}
	stamp, err := restoreTimelineTime(stored.Plan.Updated, stored.Remainder)
	if err != nil {
		return err
	}
	stored.Plan.Updated = stamp
	*doc = planDocument(stored.Plan)
	return nil
}

type branchInventoryBSONFields repositoryBranchInventory

type branchInventoryBSON struct {
	Row       branchInventoryBSONFields `bson:",inline"`
	Remainder int                       `bson:"observed_submillis,omitempty"`
}

func (doc repositoryBranchInventory) MarshalBSON() ([]byte, error) {
	return bson.Marshal(branchInventoryBSON{Row: branchInventoryBSONFields(doc), Remainder: timelineRemainder(doc.ObservedAt)})
}

func (doc *repositoryBranchInventory) UnmarshalBSON(raw []byte) error {
	var stored branchInventoryBSON
	if err := bson.Unmarshal(raw, &stored); err != nil {
		return err
	}
	stamp, err := restoreTimelineTime(stored.Row.ObservedAt, stored.Remainder)
	if err != nil {
		return err
	}
	stored.Row.ObservedAt = stamp
	*doc = repositoryBranchInventory(stored.Row)
	return nil
}

func marshalCreationBSON[T any](row T, created time.Time) ([]byte, error) {
	return bson.Marshal(knowledgeCreationBSON[T]{Row: row, Remainder: timelineRemainder(created)})
}

func readCreationBSON[T any](raw []byte, created func(*T) *time.Time) (T, error) {
	var stored knowledgeCreationBSON[T]
	if err := bson.Unmarshal(raw, &stored); err != nil {
		return stored.Row, err
	}
	field := created(&stored.Row)
	stamp, err := restoreTimelineTime(*field, stored.Remainder)
	if err == nil {
		*field = stamp
	}
	return stored.Row, err
}

type planPreviewBSONFields planPreviewDocument

func (doc planPreviewDocument) MarshalBSON() ([]byte, error) {
	return marshalCreationBSON(planPreviewBSONFields(doc), doc.Created)
}

func (doc *planPreviewDocument) UnmarshalBSON(raw []byte) error {
	row, err := readCreationBSON(raw, func(row *planPreviewBSONFields) *time.Time { return &row.Created })
	if err == nil {
		*doc = planPreviewDocument(row)
	}
	return err
}

type graphBuildBSONFields graphBuildDocument

func (doc graphBuildDocument) MarshalBSON() ([]byte, error) {
	return marshalCreationBSON(graphBuildBSONFields(doc), doc.Created)
}

func (doc *graphBuildDocument) UnmarshalBSON(raw []byte) error {
	row, err := readCreationBSON(raw, func(row *graphBuildBSONFields) *time.Time { return &row.Created })
	if err == nil {
		*doc = graphBuildDocument(row)
	}
	return err
}

type graphSnapshotBSONFields graphSnapshotDocument

func (doc graphSnapshotDocument) MarshalBSON() ([]byte, error) {
	return marshalCreationBSON(graphSnapshotBSONFields(doc), doc.Value.CreatedAt)
}

func (doc *graphSnapshotDocument) UnmarshalBSON(raw []byte) error {
	row, err := readCreationBSON(raw, func(row *graphSnapshotBSONFields) *time.Time { return &row.Value.CreatedAt })
	if err == nil {
		*doc = graphSnapshotDocument(row)
	}
	return err
}

type legacyRuleBSONFields legacyRuleDocument

func (doc legacyRuleDocument) MarshalBSON() ([]byte, error) {
	return marshalCreationBSON(legacyRuleBSONFields(doc), doc.Created)
}

func (doc *legacyRuleDocument) UnmarshalBSON(raw []byte) error {
	row, err := readCreationBSON(raw, func(row *legacyRuleBSONFields) *time.Time { return &row.Created })
	if err == nil {
		*doc = legacyRuleDocument(row)
	}
	return err
}

type legacyRuleHeadBSONFields legacyRuleHead

func (doc legacyRuleHead) MarshalBSON() ([]byte, error) {
	return marshalCreationBSON(legacyRuleHeadBSONFields(doc), doc.Created)
}

func (doc *legacyRuleHead) UnmarshalBSON(raw []byte) error {
	row, err := readCreationBSON(raw, func(row *legacyRuleHeadBSONFields) *time.Time { return &row.Created })
	if err == nil {
		*doc = legacyRuleHead(row)
	}
	return err
}
