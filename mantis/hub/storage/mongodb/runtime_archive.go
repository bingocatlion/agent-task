// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"io"
	"maps"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

// RuntimeArchive projects one tenant in a BSON backup. It does not establish
// that the source has been frozen or authorize a target to accept writes.
type RuntimeArchive struct {
	Tenant              string
	CatalogVersion      int
	TenantSHA256        string
	WriteFreeze         *TenantWriteFreeze
	Seal                *storage.MongoCutoverSeal
	Projects            []RuntimeArchiveProject
	Authority           storage.RuntimeArchiveAuthority
	Registrations       storage.RuntimeArchiveRegistrations `json:"-"`
	Runner              storage.RuntimeArchiveRunner        `json:"-"`
	Leases              []storage.RuntimeArchiveLease
	Submissions         []storage.RuntimeArchiveSubmission
	Preferences         []storage.RuntimeArchivePreference      `json:"-"`
	PendingWritebacks   []storage.RuntimeArchiveWritebackIntent `json:"-"`
	WritebackReceipts   []storage.RuntimeArchiveWriteback       `json:"-"`
	CheckpointHistory   []storage.RuntimeArchiveCheckpoint      `json:"-"`
	CommandReceipts     []storage.RuntimeArchiveCommandReceipt  `json:"-"`
	ClaimReceipts       []storage.RuntimeArchiveClaimReceipt    `json:"-"`
	CredentialReceipts  []storage.RuntimeArchiveReceipt         `json:"-"`
	PresenceReceipts    []storage.RuntimeArchiveReceipt         `json:"-"`
	ChecklistReceipts   []storage.RuntimeArchiveReceipt         `json:"-"`
	ProvisionReceipts   []storage.RuntimeArchiveReceipt         `json:"-"`
	RuleEditReceipts    []storage.RuntimeArchiveReceipt         `json:"-"`
	RunnerReceipts      []storage.RuntimeArchiveReceipt         `json:"-"`
	PlanControlReceipts []storage.RuntimeArchiveReceipt         `json:"-"`
	RecoveryReceipts    []storage.RuntimeArchiveReceipt         `json:"-"`
	Unmapped            map[string]int
	LegacyRules         []storage.Rule                             `json:"-"`
	LegacyRuleReceipts  []storage.RuntimeArchiveRuleCatalogReceipt `json:"-"`
	RuleSets            []storage.RuntimeArchiveRuleSet            `json:"-"`
	RuleGrants          []storage.RuntimeArchiveRuleGrant          `json:"-"`
	RuleSyncStates      []storage.RuleSyncReceipt                  `json:"-"`
	RuleSyncReceipts    []storage.RuntimeArchiveReceipt            `json:"-"`
	RepositoryReceipts  []storage.RuntimeArchiveReceipt            `json:"-"`
	Presence            []storage.RuntimeArchivePresence           `json:"-"`
	planDrafts          mongoPlanArchive
	planConflicts       []archivedPlanConflict
	planConflictKeys    map[contentKeyID]contentKeyDocument
	graphSnapshots      []graphSnapshotDocument
	graphKeys           map[contentKeyID]contentKeyDocument
	OpenGraphObject     func(context.Context, storage.SnapshotFile) (io.ReadCloser, error) `json:"-"`
	documents           []documentRevision
	documentKeys        map[contentKeyID]contentKeyDocument
	documentReceipts    []storage.RuntimeArchiveReceipt
	memoryRevisions     []memoryRevision
	memoryHeadCount     int
	memoryTombstones    []archivedMemoryHead
	memoryKeys          map[contentKeyID]contentKeyDocument
	memoryReceipts      []storage.RuntimeArchiveReceipt
	memoryFileConflicts []archivedMemoryFileConflict
	memoryFilePins      []archivedMemoryFilePin
	memoryFileReceipts  []storage.RuntimeArchiveReceipt
	retentionReceipts   []storage.RuntimeArchiveReceipt
}

// RuntimeArchiveProject preserves the authoritative board and event order.
type RuntimeArchiveProject struct {
	Project           storage.RuntimeProject
	Cursor            int64
	LeaseClock        time.Time
	DependencyVersion int64
	RuleVariables     *storage.RuntimeArchiveRuleVariables `json:"-"`
	LegacyBindings    []storage.RuleBinding                `json:"-"`
	RuleBindings      []storage.RuleSetBinding             `json:"-"`
	RuleOverrides     []storage.RuntimeArchiveRuleOverride `json:"-"`
	Repositories      []storage.RuntimeRepository
	RepositoryRefs    []storage.RuntimeArchiveRepositoryRefs `json:"-"`
	GraphBuilds       []storage.RuntimeArchiveGraphBuild     `json:"-"`
	GraphTargets      []storage.RuntimeArchiveGraphTarget    `json:"-"`
	Plans             []RuntimeArchivePlan
	Tasks             []RuntimeArchiveTask
	Events            []storage.RuntimeProjectEvent
}

type RuntimeArchivePlan struct {
	storage.RuntimeArchivePlan
	ImportVersion int64
}

// Position and Ordinal are the current queue coordinates, including edits.
type RuntimeArchiveTask struct {
	storage.RuntimeTask
	Position        int64
	Ordinal         int
	Fingerprint     string `json:"-"`
	DependencyEdges []storage.RuntimeDependencyEdge
}

type archivedMongoProject struct {
	State             projectState `bson:",inline"`
	DependencyVersion int64        `bson:"dependency_version,omitempty"`
}

type mongoArchiveRows struct {
	mongoRuleArchiveRows
	planDrafts          mongoPlanArchive
	planConflicts       map[planResourceID]archivedPlanConflict
	graphArchive        mongoArchiveGraphs
	tenant              string
	digest              tenantCatalogDigest
	projects            map[projectID]archivedMongoProject
	repositories        map[repositoryID]repositoryBinding
	branchInventories   map[repositoryID]repositoryBranchInventory
	refPolicies         map[repositoryID]repositoryRefPolicy
	repositoryReceipts  map[receiptID]taskResultReceipt
	plans               map[planID]planDocument
	tasks               map[taskID]taskDocument
	checkpoints         map[checkpointID]checkpointDocument
	writebacks          map[writebackID]writebackIntent
	edges               map[dependencyID]dependencyEdge
	events              map[eventID]eventDocument
	agents              map[agentID]archivedMongoAgent
	grants              map[grantID]managedGrant
	credentials         map[credentialID]archivedMongoCredential
	writeLanes          map[mongoWriteLaneID]mongoWriteLane
	freezeOrigin        *mongoFreezeOrigin
	returnActivation    *storage.MongoReturnActivation
	cutoverSeals        map[mongoFreezeOriginID]mongoCutoverSealDocument
	commandReceipts     map[receiptID]taskResultReceipt
	credentialReceipts  map[receiptID]taskResultReceipt
	presenceReceipts    map[receiptID]taskResultReceipt
	checklistReceipts   map[receiptID]taskResultReceipt
	provisionReceipts   map[receiptID]taskResultReceipt
	ruleEditReceipts    map[receiptID]taskResultReceipt
	runnerReceipts      map[receiptID]taskResultReceipt
	planControlReceipts map[receiptID]taskResultReceipt
	recoveryReceipts    map[receiptID]taskResultReceipt
	writebackReceipts   map[receiptID]taskResultReceipt
	receiptItems        map[receiptID][]receiptItem
	documents           map[documentID]documentRevision
	planKeys            map[contentKeyID]contentKeyDocument
	documentReceipts    map[receiptID]taskResultReceipt
	memoryHeads         map[memoryID]archivedMemoryHead
	memoryRevisions     map[memoryRevisionID]memoryRevision
	memoryReceipts      map[receiptID]taskResultReceipt
	memoryFileConflicts map[memoryFileConflictID]memoryFileConflict
	memoryFilePins      map[memoryRevisionID]archivedMemoryFilePin
	memoryFileReceipts  map[receiptID]taskResultReceipt
	retentionReceipts   map[receiptID]taskResultReceipt
	legacyRuleHeads     map[legacyRuleID]legacyRuleHead
	legacyRuleVersions  map[legacyRuleVersionID]legacyRuleDocument
	legacyRuleBindings  map[legacyRuleBindingID]legacyRuleBinding
	legacyRuleReceipts  map[receiptID]taskResultReceipt
	unmapped            map[string]int
	graphs              []storage.SnapshotFile

	enrollments          map[enrollmentID]enrollmentDocument
	registrations        map[registrationID]registrationDocument
	registrationReceipts map[receiptID]taskResultReceipt
	runnerBindings       map[runnerBindingID]runnerBinding
	runnerDispatches     map[runnerDispatchID]runnerDispatch
}

// ProjectCatalogRuntime verifies and projects a tenant using local archive bytes.
// The graph references describe the entire backup for manifest authentication.
func ProjectCatalogRuntime(ctx context.Context, src io.ReaderAt, size int64, tenant string) (
	RuntimeArchive, storage.MigrationStatus, []storage.SnapshotFile, error,
) {
	var empty RuntimeArchive
	if !identifier.MatchString(tenant) {
		return empty, storage.MigrationStatus{}, nil, errors.New("MongoDB runtime archive requires a valid tenant")
	}
	rows := mongoArchiveRows{mongoRuleArchiveRows: newMongoRuleArchiveRows(),
		planDrafts:    newMongoPlanArchive(),
		planConflicts: make(map[planResourceID]archivedPlanConflict),
		graphArchive:  newMongoGraphArchive(),
		tenant:        tenant, digest: newTenantCatalogDigest(tenant), projects: make(map[projectID]archivedMongoProject),
		repositories: make(map[repositoryID]repositoryBinding), branchInventories: make(map[repositoryID]repositoryBranchInventory),
		refPolicies: make(map[repositoryID]repositoryRefPolicy), repositoryReceipts: make(map[receiptID]taskResultReceipt),
		plans: make(map[planID]planDocument), tasks: make(map[taskID]taskDocument),
		checkpoints: make(map[checkpointID]checkpointDocument), writebacks: make(map[writebackID]writebackIntent),
		edges: make(map[dependencyID]dependencyEdge), events: make(map[eventID]eventDocument), agents: make(map[agentID]archivedMongoAgent),
		grants: make(map[grantID]managedGrant), credentials: make(map[credentialID]archivedMongoCredential),
		commandReceipts: make(map[receiptID]taskResultReceipt), credentialReceipts: make(map[receiptID]taskResultReceipt),
		presenceReceipts:    make(map[receiptID]taskResultReceipt),
		checklistReceipts:   make(map[receiptID]taskResultReceipt),
		provisionReceipts:   make(map[receiptID]taskResultReceipt),
		ruleEditReceipts:    make(map[receiptID]taskResultReceipt),
		runnerReceipts:      make(map[receiptID]taskResultReceipt),
		planControlReceipts: make(map[receiptID]taskResultReceipt),
		recoveryReceipts:    make(map[receiptID]taskResultReceipt),
		writebackReceipts:   make(map[receiptID]taskResultReceipt),
		documents:           make(map[documentID]documentRevision), planKeys: make(map[contentKeyID]contentKeyDocument),
		documentReceipts: make(map[receiptID]taskResultReceipt),
		memoryHeads:      make(map[memoryID]archivedMemoryHead), memoryRevisions: make(map[memoryRevisionID]memoryRevision),
		memoryReceipts:      make(map[receiptID]taskResultReceipt),
		memoryFileConflicts: make(map[memoryFileConflictID]memoryFileConflict), memoryFilePins: make(map[memoryRevisionID]archivedMemoryFilePin),
		memoryFileReceipts: make(map[receiptID]taskResultReceipt),
		retentionReceipts:  make(map[receiptID]taskResultReceipt),
		legacyRuleHeads:    make(map[legacyRuleID]legacyRuleHead), legacyRuleVersions: make(map[legacyRuleVersionID]legacyRuleDocument),
		legacyRuleBindings: make(map[legacyRuleBindingID]legacyRuleBinding),
		legacyRuleReceipts: make(map[receiptID]taskResultReceipt),
		receiptItems:       make(map[receiptID][]receiptItem),
		writeLanes:         make(map[mongoWriteLaneID]mongoWriteLane), cutoverSeals: make(map[mongoFreezeOriginID]mongoCutoverSealDocument),
		unmapped:    make(map[string]int),
		enrollments: make(map[enrollmentID]enrollmentDocument), registrations: make(map[registrationID]registrationDocument),
		registrationReceipts: make(map[receiptID]taskResultReceipt),
		runnerBindings:       make(map[runnerBindingID]runnerBinding), runnerDispatches: make(map[runnerDispatchID]runnerDispatch)}
	status, err := inspectCatalogSnapshot(ctx, src, size, rows.visit)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	authority, err := rows.projectAuthority(ctx)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	registrations, err := rows.projectRegistrations(ctx)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	projects, leases, err := rows.projectRuntime(ctx)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	runner, err := rows.projectRunner(ctx)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	submissions, err := rows.projectSubmissions(ctx)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	preferences, pendingWritebacks, err := rows.projectCollaboration(ctx)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	checkpoints, err := rows.projectCheckpoints(ctx)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	commandReceipts, claimReceipts, err := rows.projectCommandReceipts(ctx)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	credentialReceipts, err := rows.projectCredentialReceipts(ctx)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	presenceReceipts, err := rows.projectControlReceiptRows(ctx, rows.presenceReceipts)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	for _, prior := range presenceReceipts {
		if err := storage.ValidateIdentityPresenceReceipt(prior.CommandKey, prior.Receipt); err != nil {
			return empty, storage.MigrationStatus{}, nil, err
		}
	}
	checklistReceipts, err := rows.projectControlReceiptRows(ctx, rows.checklistReceipts)
	if err == nil {
		err = storage.ValidateChecklistImportReceiptSet(checklistReceipts)
	}
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	provisioningReceipts, err := rows.projectControlReceiptRows(ctx, rows.provisionReceipts)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	for _, prior := range provisioningReceipts {
		if err := storage.ValidateProvisioningReceipt(prior.CommandKey, prior.Receipt); err != nil {
			return empty, storage.MigrationStatus{}, nil, err
		}
	}
	ruleEditReceipts, err := rows.projectControlReceiptRows(ctx, rows.ruleEditReceipts)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	for _, prior := range ruleEditReceipts {
		if err := storage.ValidateRuleProjectEditReceipt(prior.CommandKey, prior.Receipt); err != nil {
			return empty, storage.MigrationStatus{}, nil, err
		}
	}
	runnerReceipts, err := rows.projectControlReceiptRows(ctx, rows.runnerReceipts)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	for _, prior := range runnerReceipts {
		if err := storage.ValidateRunnerArchiveReceipt(prior.CommandKey, prior.Receipt); err != nil {
			return empty, storage.MigrationStatus{}, nil, err
		}
	}
	planControlReceipts, err := rows.projectPlanControlReceipts(ctx)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	recoveryReceipts, err := rows.projectControlReceiptRows(ctx, rows.recoveryReceipts)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	for _, prior := range recoveryReceipts {
		if err := storage.ValidateTaskRecoveryPreparationReceipt(prior.CommandKey, prior.Receipt); err != nil {
			return empty, storage.MigrationStatus{}, nil, err
		}
	}
	writebackReceipts, err := rows.projectWritebackReceipts(ctx)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	freeze, err := rows.projectWriteFreeze()
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	if freeze != nil && freeze.Phase != tenantWriteOpen && len(leases) != 0 {
		return empty, storage.MigrationStatus{}, nil, errors.New("MongoDB archive claims to be frozen but still contains held tasks")
	}
	if freeze != nil && freeze.Phase == tenantWriteFrozen && freeze.SourceID == "" && status.Version >= tenantFreezeOriginVersion {
		return empty, storage.MigrationStatus{}, nil, errors.New("MongoDB archive freeze has no original source identity")
	}
	var seal *storage.MongoCutoverSeal
	if freeze != nil && freeze.Phase == tenantWriteSealed {
		row := rows.cutoverSeals[mongoFreezeOriginID{Tenant: tenant}]
		if !row.matches(tenantWriteState{TenantWriteFreeze: *freeze}) || row.Source.CatalogVersion > status.Version {
			return empty, storage.MigrationStatus{}, nil, errors.New("MongoDB sealed archive has a missing or invalid source seal")
		}
		seal = &row.MongoCutoverSeal
	} else if len(rows.cutoverSeals) != 0 {
		return empty, storage.MigrationStatus{}, nil, errors.New("MongoDB archive seal is missing sealed write admission lanes")
	}
	image := RuntimeArchive{Tenant: tenant, CatalogVersion: status.Version, TenantSHA256: rows.digest.finish(status.Version), WriteFreeze: freeze, Seal: seal, Projects: projects,
		Authority: authority, Registrations: registrations, Runner: runner, Leases: leases, Submissions: submissions, Preferences: preferences, PendingWritebacks: pendingWritebacks,
		CheckpointHistory: checkpoints, CommandReceipts: commandReceipts, ClaimReceipts: claimReceipts,
		CredentialReceipts: credentialReceipts, PresenceReceipts: presenceReceipts, ChecklistReceipts: checklistReceipts, ProvisionReceipts: provisioningReceipts,
		RuleEditReceipts: ruleEditReceipts, RunnerReceipts: runnerReceipts, PlanControlReceipts: planControlReceipts, RecoveryReceipts: recoveryReceipts,
		WritebackReceipts: writebackReceipts, Unmapped: maps.Clone(rows.unmapped)}
	if err := rows.projectDocuments(ctx, &image); err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	if err := rows.projectMemories(ctx, &image); err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	if err := rows.projectPlanDrafts(ctx, &image); err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	if err := rows.projectPlanConflicts(ctx, &image); err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	if err := rows.projectMemoryFiles(ctx, &image); err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	image.retentionReceipts, err = rows.projectRetentionReceipts(ctx)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	if err := rows.projectLegacyRules(ctx, &image); err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	image.LegacyRuleReceipts, err = rows.projectLegacyRuleReceipts(ctx, image.LegacyRules)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	if err := rows.projectModernRules(ctx, &image); err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	if err := rows.projectRepositoryRefs(ctx, &image); err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	if err := rows.projectGraphs(ctx, &image); err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	image.Presence, err = rows.projectPresence(ctx)
	if err != nil {
		return empty, storage.MigrationStatus{}, nil, err
	}
	return image, status, rows.graphs, nil
}

func archiveRowTenant(collection string, row bson.Raw) (string, error) {
	if err := uniqueArchiveFields(row); err != nil {
		return "", err
	}
	coordinate, ok := row.Lookup("_id").DocumentOK()
	if !ok {
		return "", errors.New("MongoDB archive row has no compound identity")
	}
	if err := uniqueArchiveFields(coordinate); err != nil {
		return "", err
	}
	if collection == receiptItemCollection {
		coordinate, ok = coordinate.Lookup("receipt").DocumentOK()
		if !ok {
			return "", errors.New("MongoDB archive receipt item has no compound receipt identity")
		}
		if err := uniqueArchiveFields(coordinate); err != nil {
			return "", err
		}
	}
	tenant, _ := coordinate.Lookup("tenant").StringValueOK()
	if !identifier.MatchString(tenant) {
		return "", errors.New("MongoDB archive row has no valid tenant coordinate")
	}
	return tenant, nil
}

func uniqueArchiveFields(raw bson.Raw) error {
	fields, err := raw.Elements()
	if err != nil {
		return errors.New("MongoDB archive has malformed BSON fields")
	}
	seen := make(map[string]struct{}, len(fields))
	for _, field := range fields {
		name := field.Key()
		if _, found := seen[name]; found {
			return errors.New("MongoDB archive contains a duplicate BSON field")
		}
		seen[name] = struct{}{}
	}
	return nil
}

func (rows *mongoArchiveRows) visit(collection string, raw bson.Raw) error {
	if collection == mongoReturnActivationCollection {
		var row mongoReturnActivationDocument
		if err := uniqueArchiveFields(raw); err != nil {
			return err
		}
		if err := bson.Unmarshal(raw, &row); err != nil || rows.returnActivation != nil {
			return errors.New("MongoDB archive contains an invalid return activation")
		}
		active, err := row.activation()
		if err != nil {
			return err
		}
		rows.returnActivation = &active
		return nil
	}
	if collection == mongoReturnGateCollection {
		var gate mongoReturnGate
		if err := uniqueArchiveFields(raw); err != nil {
			return err
		}
		if err := bson.Unmarshal(raw, &gate); err != nil || !gate.valid() {
			return errors.New("MongoDB archive contains an invalid return gate")
		}
		if gate.Reservation != nil && (rows.returnActivation == nil || rows.returnActivation.Reservation != *gate.Reservation) {
			return errors.New("MongoDB archive is reserved for a PostgreSQL return")
		}
		if gate.Reservation == nil && rows.returnActivation != nil {
			return errors.New("MongoDB archive activation has no original reservation")
		}
		return nil
	}
	tenant, err := archiveRowTenant(collection, raw)
	if err != nil {
		return err
	}
	if collection == graphSnapshotCollection {
		file, err := archiveGraphFile(raw)
		if err != nil {
			return err
		}
		rows.graphs = append(rows.graphs, file)
	}
	if tenant != rows.tenant {
		return nil
	}
	rows.digest.add(collection, raw)
	switch collection {
	case tenantWriteCollection:
		return collectArchiveRow(raw, rows.writeLanes, func(row mongoWriteLane) mongoWriteLaneID { return row.ID })
	case tenantCutoverSealCollection:
		return collectArchiveRow(raw, rows.cutoverSeals, func(row mongoCutoverSealDocument) mongoFreezeOriginID { return row.ID })
	case tenantFreezeOriginCollection:
		if rows.freezeOrigin != nil {
			return errors.New("MongoDB archive contains duplicate freeze origins")
		}
		var origin mongoFreezeOrigin
		if err := bson.Unmarshal(raw, &origin); err != nil {
			return err
		}
		rows.freezeOrigin = &origin
		return nil
	case projectCollection:
		return collectArchiveRow(raw, rows.projects, func(row archivedMongoProject) projectID { return row.State.ID })
	case repositoryCollection:
		return collectArchiveRow(raw, rows.repositories, func(row repositoryBinding) repositoryID { return row.ID })
	case repositoryBranchCollection:
		return collectArchiveRow(raw, rows.branchInventories, func(row repositoryBranchInventory) repositoryID { return row.ID })
	case repositoryRefPolicyCollection:
		return collectArchiveRow(raw, rows.refPolicies, func(row repositoryRefPolicy) repositoryID { return row.ID })
	case graphBuildCollection:
		return collectArchiveRow(raw, rows.graphArchive.builds, func(row graphBuildDocument) graphBuildID { return row.ID })
	case graphTargetCollection:
		return collectArchiveRow(raw, rows.graphArchive.targets, func(row graphTarget) graphTargetID { return row.ID })
	case graphSnapshotCollection:
		return collectArchiveRow(raw, rows.graphArchive.snapshots, func(row graphSnapshotDocument) graphSnapshotID { return row.ID })
	case graphKeyCollection:
		return collectArchiveRow(raw, rows.graphArchive.keys, func(row contentKeyDocument) contentKeyID { return row.ID })
	case planCollection:
		return collectArchiveRow(raw, rows.plans, func(row planDocument) planID { return row.ID })
	case planPreviewCollection:
		return collectArchiveRow(raw, rows.planDrafts.previews, func(row planPreviewDocument) planResourceID { return row.ID })
	case planStageCollection:
		return collectArchiveRow(raw, rows.planDrafts.stages, func(row planStageDocument) planResourceID { return row.ID })
	case planBundlePartCollection:
		return collectArchiveRow(raw, rows.planDrafts.parts, func(row planBundlePart) planBundlePartID { return row.ID })
	case planConflictCollection:
		return collectArchiveRow(raw, rows.planConflicts, func(row archivedPlanConflict) planResourceID { return row.Conflict.ID })
	case taskCollection:
		return collectArchiveRow(raw, rows.tasks, func(row taskDocument) taskID { return row.ID })
	case checkpointCollection:
		return collectArchiveRow(raw, rows.checkpoints, func(row checkpointDocument) checkpointID { return row.ID })
	case planDocumentCollection:
		return collectArchiveRow(raw, rows.documents, func(row documentRevision) documentID { return row.ID })
	case planContentKeyCollection:
		return collectArchiveRow(raw, rows.planKeys, func(row contentKeyDocument) contentKeyID { return row.ID })
	case memoryHeadCollection:
		return collectArchiveRow(raw, rows.memoryHeads, func(row archivedMemoryHead) memoryID { return row.Head.ID })
	case memoryRevisionCollection:
		return collectArchiveRow(raw, rows.memoryRevisions, func(row memoryRevision) memoryRevisionID { return row.ID })
	case memoryFileConflictCollection:
		return collectArchiveRow(raw, rows.memoryFileConflicts, func(row memoryFileConflict) memoryFileConflictID { return row.ID })
	case memoryFilePinCollection:
		return collectArchiveRow(raw, rows.memoryFilePins, func(row archivedMemoryFilePin) memoryRevisionID { return row.ID })
	case legacyRuleHeadCollection:
		return collectArchiveRow(raw, rows.legacyRuleHeads, func(row legacyRuleHead) legacyRuleID { return row.ID })
	case legacyRuleVersionCollection:
		return collectArchiveRow(raw, rows.legacyRuleVersions, func(row legacyRuleDocument) legacyRuleVersionID { return row.ID })
	case legacyRuleBindingCollection:
		return collectArchiveRow(raw, rows.legacyRuleBindings, func(row legacyRuleBinding) legacyRuleBindingID { return row.ID })
	case ruleSetCollection:
		return collectArchiveRow(raw, rows.ruleSets, func(row ruleSetDocument) ruleSetID { return row.ID })
	case ruleFileCollection:
		return collectArchiveRow(raw, rows.ruleFiles, func(row ruleFileDocument) ruleFileVersionID { return row.ID })
	case ruleReleaseCollection:
		return collectArchiveRow(raw, rows.ruleReleases, func(row ruleReleaseDocument) ruleReleaseID { return row.ID })
	case ruleReleaseFileCollection:
		return collectArchiveRow(raw, rows.ruleReleaseFiles, func(row ruleReleaseFile) ruleReleaseFileID { return row.ID })
	case ruleSetBindingCollection:
		return collectArchiveRow(raw, rows.ruleBindings, func(row ruleSetBindingDocument) ruleSetBindingID { return row.ID })
	case ruleOverrideCollection:
		return collectArchiveRow(raw, rows.ruleOverrides, func(row ruleOverrideDocument) ruleOverrideID { return row.ID })
	case ruleGrantCollection:
		return collectArchiveRow(raw, rows.ruleGrants, func(row ruleGrantDocument) ruleGrantID { return row.ID })
	case ruleSyncCollection:
		return collectArchiveRow(raw, rows.ruleSyncStates, func(row ruleSyncDocument) ruleSyncID { return row.ID })
	case writebackCollection:
		return collectArchiveRow(raw, rows.writebacks, func(row writebackIntent) writebackID { return row.ID })
	case dependencyCollection:
		return collectArchiveRow(raw, rows.edges, func(row dependencyEdge) dependencyID { return row.ID })
	case eventCollection:
		return collectArchiveRow(raw, rows.events, func(row eventDocument) eventID { return row.ID })
	case receiptCollection, receiptItemCollection:
		return rows.visitCommandReceipt(collection, raw)
	case enrollmentCollection:
		return collectArchiveRow(raw, rows.enrollments, func(row enrollmentDocument) enrollmentID { return row.ID })
	case registrationCollection:
		return collectArchiveRow(raw, rows.registrations, func(row registrationDocument) registrationID { return row.ID })
	case runnerBindingCollection:
		return collectArchiveRow(raw, rows.runnerBindings, func(row runnerBinding) runnerBindingID { return row.ID })
	case runnerDispatchCollection:
		return collectArchiveRow(raw, rows.runnerDispatches, func(row runnerDispatch) runnerDispatchID { return row.ID })
	case agentCollection:
		if _, valid := raw.Lookup("active").BooleanOK(); !valid {
			return errors.New("MongoDB archive Agent has no active state")
		}
		if !validArchivePresenceFields(raw) {
			return errors.New("MongoDB archive Agent has malformed presence fields")
		}
		return collectArchiveRow(raw, rows.agents, func(row archivedMongoAgent) agentID { return row.Identity.ID })
	case grantCollection:
		if _, valid := raw.Lookup("active").BooleanOK(); !valid {
			return errors.New("MongoDB archive grant has no active state")
		}
		return collectArchiveRow(raw, rows.grants, func(row managedGrant) grantID { return row.ID })
	case credentialCollection:
		if _, valid := raw.Lookup("active").BooleanOK(); !valid {
			return errors.New("MongoDB archive credential has no active state")
		}
		return collectArchiveRow(raw, rows.credentials, func(row archivedMongoCredential) credentialID { return row.Token.ID })
	default:
		rows.unmapped[collection]++
		return nil
	}
}

func (rows *mongoArchiveRows) projectWriteFreeze() (*TenantWriteFreeze, error) {
	if len(rows.writeLanes) == 0 {
		if rows.freezeOrigin != nil {
			return nil, errors.New("MongoDB archive freeze origin has no write admission lanes")
		}
		return nil, nil
	}
	lanes := make([]mongoWriteLane, 0, len(rows.writeLanes))
	for i := range tenantWriteLanes {
		if row, found := rows.writeLanes[mongoWriteLaneID{Tenant: rows.tenant, Lane: i}]; found {
			lanes = append(lanes, row)
		}
	}
	if len(lanes) != len(rows.writeLanes) {
		return nil, errors.New("MongoDB archive has foreign or out-of-range write admission lanes")
	}
	state, err := foldTenantWriteLanes(rows.tenant, lanes)
	if err != nil {
		return nil, err
	}
	if rows.freezeOrigin != nil {
		if !rows.freezeOrigin.matches(state) {
			return nil, errors.New("MongoDB archive freeze origin disagrees with write admission")
		}
		if state.Phase != tenantWriteOpen {
			state.SourceID = rows.freezeOrigin.SourceID
		}
	}
	return &state.TenantWriteFreeze, nil
}

func collectArchiveRow[K comparable, V any](raw bson.Raw, dst map[K]V, coordinate func(V) K) error {
	var row V
	if err := bson.Unmarshal(raw, &row); err != nil {
		// Driver decoding errors can contain credential coordinates or content.
		return errors.New("MongoDB archive row has invalid BSON fields")
	}
	key := coordinate(row)
	if _, exists := dst[key]; exists {
		return errors.New("MongoDB archive has duplicate logical coordinates")
	}
	dst[key] = row
	return nil
}

type archiveProjectionRows struct {
	ctx  context.Context
	rows []func() ([]any, error)
	pos  int
}

func (r *archiveProjectionRows) Next() bool {
	if r.ctx.Err() != nil || r.pos == len(r.rows) {
		return false
	}
	r.pos++
	return true
}

func (r *archiveProjectionRows) Values() ([]any, error) { return r.rows[r.pos-1]() }
func (r *archiveProjectionRows) Err() error             { return r.ctx.Err() }
func (r *archiveProjectionRows) Close() error           { return nil }
