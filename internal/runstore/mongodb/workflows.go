// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/workflowstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	workflowEntries   = "execution_workflows"
	workflowRevisions = "execution_workflow_revisions"
)

var _ workflowstore.Store = (*WorkflowsRepo)(nil)
var _ workflowstore.SnapshotStore = (*WorkflowsRepo)(nil)
var _ workflowstore.ContextReader = (*WorkflowsRepo)(nil)
var _ workflowstore.Templates = (*WorkflowsRepo)(nil)
var _ workflowstore.BundleReader = (*WorkflowsRepo)(nil)

type WorkflowLookups = workflowstore.Lookups

type WorkflowsRepo struct {
	db           *mongo.Database
	lookups      WorkflowLookups
	snapshotRead bool
	currentReads workflowSnapshotReads
}

func OpenWorkflowsRepo(ctx context.Context, db *mongo.Database, lookups WorkflowLookups) (*WorkflowsRepo, error) {
	db = executionDatabase(db)
	primary, err := readReplicaPrimary(ctx, db)
	if err != nil {
		return nil, err
	}
	if _, err := auditDispatchSchema(ctx, db); err != nil {
		return nil, err
	}
	return newWorkflowsRepo(db, primary, lookups), nil
}

func newWorkflowsRepo(db *mongo.Database, primary executionReplicaPrimary, lookups WorkflowLookups) *WorkflowsRepo {
	return &WorkflowsRepo{db: db, lookups: lookups, snapshotRead: primary.MaxWireVersion == mongoSnapshotReadWireVersion}
}

type workflowKey struct {
	ID      string `bson:"workflow_id"`
	Generic bool   `bson:"generic"`
}

type workflowDoc struct {
	ID          workflowKey `bson:"_id"`
	Deleted     bool        `bson:"deleted"`
	Generation  int64       `bson:"generation"`
	Revision    int         `bson:"revision"`
	UpdatedAtNS int64       `bson:"updated_at_ns"`
	Payload     []byte      `bson:"payload,omitempty"`
}

func (doc workflowDoc) definition() (domain.WorkflowDefinition, error) {
	if doc.Deleted {
		return domain.WorkflowDefinition{}, mongo.ErrNoDocuments
	}
	if doc.ID.Generic {
		template, err := doc.template()
		return template.Workflow, err
	}
	var wf domain.WorkflowDefinition
	if err := json.Unmarshal(doc.Payload, &wf); err != nil || wf.ID != doc.ID.ID || wf.Revision != doc.Revision {
		return domain.WorkflowDefinition{}, errors.New("invalid MongoDB workflow definition")
	}
	wf.Generic = false
	return workflowstore.NormalizeDefinition(wf), nil
}

func (doc workflowDoc) template() (workflowstore.GenericTemplate, error) {
	var template workflowstore.GenericTemplate
	if !doc.ID.Generic || doc.Deleted {
		return template, mongo.ErrNoDocuments
	}
	if err := json.Unmarshal(doc.Payload, &template); err != nil || template.Workflow.ID != doc.ID.ID ||
		template.Workflow.Revision != doc.Revision {
		return workflowstore.GenericTemplate{}, errors.New("invalid MongoDB generic workflow bundle")
	}
	template.Workflow = workflowstore.NormalizeDefinition(workflowstore.NormalizeGeneric(template.Workflow))
	return template, nil
}

func (r *WorkflowsRepo) readWorkflowDoc(ctx context.Context, key workflowKey) (workflowDoc, error) {
	var doc workflowDoc
	err := r.db.Collection(workflowEntries).FindOne(ctx, idFilter(key)).Decode(&doc)
	return doc, err
}

func (r *WorkflowsRepo) lockWorkflowDoc(ctx context.Context, key workflowKey) (workflowDoc, error) {
	var doc workflowDoc
	update := bson.D{{Key: "$inc", Value: bson.D{{Key: "write_guard", Value: 1}}}}
	err := r.db.Collection(workflowEntries).FindOneAndUpdate(ctx, idFilter(key), update).Decode(&doc)
	return doc, err
}

func (r *WorkflowsRepo) resolveWorkflowDoc(ctx context.Context, id string) (workflowDoc, error) {
	physical := workflowKey{ID: id}
	genericID := strings.TrimSpace(id)
	if genericID == "" {
		return r.readWorkflowDoc(ctx, physical)
	}
	// Both embedded keys use the unique _id index. A generic entry owns
	// its ID even when it is a tombstone, so select it before decoding.
	keys := []workflowKey{{ID: genericID, Generic: true}, physical}
	filter := idFilter(bson.D{{Key: "$in", Value: keys}})
	order := options.FindOne().SetHint("_id_").SetSort(bson.D{{Key: "_id.generic", Value: -1}})
	var doc workflowDoc
	err := r.db.Collection(workflowEntries).FindOne(ctx, filter, order).Decode(&doc)
	return doc, err
}

func (r *WorkflowsRepo) Workflow(id string) (domain.WorkflowDefinition, bool) {
	wf, found, _ := r.WorkflowContext(context.Background(), id)
	return wf, found
}

func (r *WorkflowsRepo) WorkflowContext(ctx context.Context, id string) (domain.WorkflowDefinition, bool, error) {
	read := func(ctx context.Context) (domain.WorkflowDefinition, error) {
		doc, err := r.resolveWorkflowDoc(ctx, id)
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		return doc.definition()
	}
	var wf domain.WorkflowDefinition
	var err error
	switch {
	case !r.snapshotRead:
		wf, err = transaction(ctx, r.db.Client(), read)
	case ctx != context.Background():
		// Keep explicit caller contexts on their original path, including
		// sessions, deadlines and command-monitoring values.
		wf, err = readExecutionSnapshot(ctx, r.db.Client(), read)
	default:
		ctx, cancel := context.WithTimeout(ctx, operationTimeout)
		defer cancel()
		wf, err = r.currentReads.definition(ctx, id, r.readWorkflowSnapshot)
	}
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.WorkflowDefinition{}, false, nil
	}
	return wf, err == nil, err
}

func (r *WorkflowsRepo) readWorkflowSnapshot(ctx context.Context, id string) (workflowDoc, error) {
	return readExecutionSnapshot(ctx, r.db.Client(), func(ctx context.Context) (workflowDoc, error) {
		return r.resolveWorkflowDoc(ctx, id)
	})
}

func (r *WorkflowsRepo) GenericWorkflowByID(id string) (domain.WorkflowDefinition, bool) {
	template, ok := r.GenericTemplateByWorkflow(id)
	return template.Workflow, ok
}

func (r *WorkflowsRepo) GenericTemplateByWorkflow(id string) (workflowstore.GenericTemplate, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	doc, err := r.readWorkflowDoc(ctx, workflowKey{ID: strings.TrimSpace(id), Generic: true})
	if err != nil {
		return workflowstore.GenericTemplate{}, false
	}
	template, err := doc.template()
	return template, err == nil
}

func (r *WorkflowsRepo) GenericTemplates() []workflowstore.GenericTemplate {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	docs, err := r.workflowDocs(ctx, true)
	if err != nil {
		return []workflowstore.GenericTemplate{}
	}
	templates := make([]workflowstore.GenericTemplate, 0, len(docs))
	for _, doc := range docs {
		if template, err := doc.template(); err == nil {
			templates = append(templates, template)
		}
	}
	return templates
}

func (r *WorkflowsRepo) Workflows() []domain.WorkflowDefinition {
	workflows, err := r.readWorkflows(context.Background(), false)
	if err != nil {
		return []domain.WorkflowDefinition{}
	}
	return workflows
}

// WorkflowsContext refuses incomplete catalog data before applying report visibility.
func (r *WorkflowsRepo) WorkflowsContext(ctx context.Context) ([]domain.WorkflowDefinition, error) {
	return r.readWorkflows(ctx, true)
}

func (r *WorkflowsRepo) readWorkflows(ctx context.Context, requireComplete bool) ([]domain.WorkflowDefinition, error) {
	return transaction(ctx, r.db.Client(), func(ctx context.Context) ([]domain.WorkflowDefinition, error) {
		generic, err := r.workflowDocs(ctx, true)
		if err != nil {
			return nil, err
		}
		regular, err := r.workflowDocs(ctx, false)
		if err != nil {
			return nil, err
		}
		reserved := make(map[string]bool, len(generic))
		for _, doc := range generic {
			reserved[doc.ID.ID] = true
		}
		out := make([]domain.WorkflowDefinition, 0, len(generic)+len(regular))
		for _, doc := range append(regular, generic...) {
			if !doc.ID.Generic && reserved[doc.ID.ID] {
				continue
			}
			wf, err := doc.definition()
			if err != nil {
				if requireComplete {
					return nil, err
				}
				continue
			}
			out = append(out, wf)
		}
		return out, nil
	})
}

func (r *WorkflowsRepo) workflowDocs(ctx context.Context, generic bool) ([]workflowDoc, error) {
	filter := bson.D{{Key: "_id.generic", Value: generic}, {Key: "deleted", Value: false}}
	order := bson.D{{Key: "_id.workflow_id", Value: 1}}
	if !generic {
		order = bson.D{{Key: "updated_at_ns", Value: -1}, {Key: "_id.workflow_id", Value: -1}}
	}
	rows, err := r.db.Collection(workflowEntries).Find(ctx, filter, options.Find().SetSort(order))
	if err != nil {
		return nil, err
	}
	var docs []workflowDoc
	err = rows.All(ctx, &docs)
	return docs, err
}

func (r *WorkflowsRepo) validateWorkflow(ctx context.Context, wf domain.WorkflowDefinition) error {
	return workflowstore.ValidateForPersistence(ctx, wf, r.lookups)
}
