// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/repoidentity"
)

type archiveProject struct {
	source          runtimeProject
	repositories    map[string]storage.RuntimeRepository
	plans           map[string]runtimePlan
	tasks           map[string]storage.RuntimeTask
	dependencyEdges map[string][]storage.RuntimeDependencyEdge
	events          []storage.RuntimeProjectEvent
}

// ProjectRuntimeArchive verifies the source graph independently of any live
// server. It preserves creation coordinates and effective task order.
func ProjectRuntimeArchive(ctx context.Context, archive TenantArchive) (storage.RuntimeArchive, error) {
	return ProjectRuntimeArchiveWithContentKeys(ctx, archive, nil)
}

// ProjectRuntimeArchiveWithGraphKeys supplies the original keyring for opening archived graph objects.
func ProjectRuntimeArchiveWithGraphKeys(ctx context.Context, archive TenantArchive, graphKeys *storage.ContentKeyring) (storage.RuntimeArchive, error) {
	return ProjectRuntimeArchiveWithContentKeys(ctx, archive, graphKeys)
}

// ProjectRuntimeArchiveWithContentKeys verifies graph and knowledge envelopes using the source keyring.
func ProjectRuntimeArchiveWithContentKeys(ctx context.Context, archive TenantArchive, keys *storage.ContentKeyring) (storage.RuntimeArchive, error) {
	var empty storage.RuntimeArchive
	verified, err := archive.verifyContents(ctx)
	if err != nil {
		return empty, err
	}
	records := make(map[string][]byte)
	projects := make(map[string]*archiveProject)
	for ref, body := range verified.nodes {
		if err := ctx.Err(); err != nil {
			return empty, err
		}
		node, err := decodeTreeNode(ref, body)
		if err != nil {
			return empty, err
		}
		if node.Branch != nil {
			continue
		}
		if _, duplicate := records[node.Key]; duplicate {
			return empty, ErrNodeIntegrity
		}
		records[node.Key] = node.Value
		family, id, _ := strings.Cut(node.Key, "/")
		if family != "project" {
			continue
		}
		source, err := decodeArchiveValue[runtimeProject](node.Value)
		if err != nil || !storage.ValidRuntimeIdentifier(id) || source.ID != id || source.Cursor < 0 ||
			source.TaskEventPagesFrom < 0 || source.TaskEventPagesFrom > source.Cursor ||
			(source.UnblockOn != "done" && source.UnblockOn != "review") {
			return empty, ErrNodeIntegrity
		}
		projects[id] = &archiveProject{source: source, repositories: make(map[string]storage.RuntimeRepository),
			plans: make(map[string]runtimePlan), tasks: make(map[string]storage.RuntimeTask),
			dependencyEdges: make(map[string][]storage.RuntimeDependencyEdge)}
	}
	if err := expandTaskCreationEventBlocks(ctx, records, projects); err != nil {
		return empty, err
	}
	out := storage.RuntimeArchive{CatalogVersion: archive.CatalogVersion, ArchiveSHA256: archive.ManifestSHA256, CommittedAt: archive.CommittedAt, Tenant: archive.Tenant, Root: archive.Root, Revision: archive.Revision,
		StorageEpoch: archive.StorageEpoch, Unmapped: make(map[string]int)}
	unusedTaskHistory := make(map[string]bool)
	authorityRecords := make(map[string][]byte)
	registrationRecords := make(map[string][]byte)
	executionRecords := make(map[string][]byte)
	historyRecords := make(map[string][]byte)
	activityRecords := make(map[string][]byte)
	indexRecords := make(map[string][]byte)
	repositoryRefRecords := make(map[string][]byte)
	graphRecords := make(map[string][]byte)
	graphReceipts := make(map[string][]byte)
	runnerRecords := make(map[string][]byte)
	knowledgeRecords := make(map[string][]byte)
	planRecords := make(map[string][]byte)
	legacyRuleRecords := make(map[string][]byte)
	ruleRecords := make(map[string][]byte)
	ruleSyncRecords := make(map[string][]byte)
	ruleBindings := make(map[string][]byte)
	ruleGrants := make(map[string][]byte)
	overrideRefs := make(map[string][]byte)
	overrides := make(map[string][]byte)
	for key, body := range records {
		if err := ctx.Err(); err != nil {
			return empty, err
		}
		family, coordinate, _ := strings.Cut(key, "/")
		if archivePlanFamily(family) {
			if keys == nil {
				out.Unmapped[family]++
			} else {
				planRecords[key] = body
			}
			continue
		}
		if storage.IsChecklistImportReceiptKind(family) {
			project, request, _ := strings.Cut(coordinate, "/")
			receipt, err := decodeArchiveValue[storage.Receipt](body)
			if err != nil || projects[project] == nil {
				return empty, ErrNodeIntegrity
			}
			out.ChecklistReceipts = append(out.ChecklistReceipts, storage.RuntimeArchiveReceipt{CommandKey: storage.CommandKey{
				Project: project, Principal: "@owner", Kind: family, RequestID: request}, Receipt: receipt})
			continue
		}
		if family == storage.ProjectCreationKind || family == storage.EnrollmentIssuanceKind {
			project, request, _ := strings.Cut(coordinate, "/")
			key := storage.CommandKey{Project: project, Principal: "@owner", Kind: family, RequestID: request}
			receipt, err := decodeArchiveValue[storage.Receipt](body)
			if err != nil || projects[project] == nil || storage.ValidateProvisioningReceipt(key, receipt) != nil {
				return empty, ErrNodeIntegrity
			}
			out.ProvisionReceipts = append(out.ProvisionReceipts, storage.RuntimeArchiveReceipt{CommandKey: key, Receipt: receipt})
			continue
		}
		if storage.IsRuleProjectEditReceipt(family) {
			project, request, _ := strings.Cut(coordinate, "/")
			principal := "@owner"
			if family == storage.RuleOverrideWriteKind {
				principal, request, _ = strings.Cut(request, "/")
			}
			key := storage.CommandKey{Project: project, Principal: principal, Kind: family, RequestID: request}
			receipt, err := decodeArchiveValue[storage.Receipt](body)
			if err != nil || projects[project] == nil || storage.ValidateRuleProjectEditReceipt(key, receipt) != nil {
				return empty, ErrNodeIntegrity
			}
			out.RuleEditReceipts = append(out.RuleEditReceipts, storage.RuntimeArchiveReceipt{CommandKey: key, Receipt: receipt})
			continue
		}
		if storage.IsRunnerArchiveReceipt(family) {
			project, request, _ := strings.Cut(coordinate, "/")
			principal := "@owner"
			if family == storage.RunnerEmptyReservationKind {
				principal = storage.RunnerEmptyReservationPrincipal
			}
			key := storage.CommandKey{Project: project, Principal: principal, Kind: family, RequestID: request}
			receipt, err := decodeArchiveValue[storage.Receipt](body)
			if err != nil || projects[project] == nil || storage.ValidateRunnerArchiveReceipt(key, receipt) != nil {
				return empty, ErrNodeIntegrity
			}
			out.RunnerReceipts = append(out.RunnerReceipts, storage.RuntimeArchiveReceipt{CommandKey: key, Receipt: receipt})
			continue
		}
		if storage.IsRuleCatalogReceipt(family) {
			ruleRecords[key] = body
			continue
		}
		switch family {
		case "project":
		case projectDirectoryKey:
			ids, err := decodeArchiveValue[[]string](body)
			if err != nil || key != projectDirectoryKey || !slices.Equal(ids, slices.Sorted(maps.Keys(projects))) {
				return empty, ErrNodeIntegrity
			}
		case "presence", "preference":
			activityRecords[key] = body
		case taskDirectoryFamily, leaseBucketFamily, repositoryCoordinateFamily:
			indexRecords[key] = body
		case branchInventoryFamily, refPolicyFamily, refGrantFamily:
			repositoryRefRecords[key] = body
		case graphBuildFamily, graphTargetFamily, graphCommitFamily:
			graphRecords[key] = body
		case graphSnapshotFamily, graphKeyFamily:
			// These were validated and collected with the encrypted objects.
		case legacyRuleHeadFamily, legacyRuleVersionFamily, legacyRuleBindingFamily, storage.LegacyRulePublishKind:
			legacyRuleRecords[key] = body
		case ruleSetDirectoryKey, "rule-set", "rule-file", "rule-release", "rule-release-receipt":
			ruleRecords[key] = body
		case ruleSyncStateFamily, ruleSyncIndexFamily:
			ruleSyncRecords[key] = body
		case ruleBindingFamily:
			ruleBindings[coordinate] = body
		case runtimeRuleGrantFamily:
			ruleGrants[coordinate] = body
		case ruleOverrideIndexFamily:
			overrideRefs[key] = body
		case ruleOverrideFamily:
			overrides[key] = body
		case "runner-binding", "runner-bindings", "runner-dispatch", "runner-pending", "runner-task", "runner-tasks",
			"runner-policy", "runner-policies", "runner-auto-last":
			runnerRecords[key] = body
		case "memory-catalog", "memory-search":
			// The destination rebuilds derived memory indexes from the authoritative revisions.
		case "knowledge-retention":
			out.Unmapped[family]++
		case taskOrderFamily:
			id, _, _ := strings.Cut(coordinate, "/")
			if projects[id] == nil {
				return empty, ErrNodeIntegrity
			}
			unusedTaskHistory[key] = true
		case "agent", "grant", "credential", "credential-generation":
			authorityRecords[key] = body
		case runtimeEnrollmentFamily, registrationFamily, registrationIndexFamily, storage.DirectEnrollmentKind,
			storage.RegistrationSubmissionKind, storage.RegistrationDecisionKind, storage.RegistrationClaimKind:
			registrationRecords[key] = body
		case storage.IdentityPresenceReceiptKind:
			project, rest, _ := strings.Cut(coordinate, "/")
			agent, request, _ := strings.Cut(rest, "/")
			receipt, err := decodeArchiveValue[storage.Receipt](body)
			key := storage.CommandKey{Project: project, Principal: agent, Kind: family, RequestID: request}
			if err != nil || projects[project] == nil || storage.ValidateIdentityPresenceReceipt(key, receipt) != nil {
				return empty, ErrNodeIntegrity
			}
			out.PresenceReceipts = append(out.PresenceReceipts, storage.RuntimeArchiveReceipt{CommandKey: key, Receipt: receipt})
		case storage.CredentialIssuanceKind, storage.CredentialRotationKind, storage.CredentialRenewalKind,
			storage.CredentialRevocationKind, storage.ProjectGrantKind, storage.AgentCreationKind, storage.AgentDeactivationKind:
			project, request, _ := strings.Cut(coordinate, "/")
			receipt, err := decodeArchiveValue[storage.Receipt](body)
			if err != nil || projects[project] == nil || !storage.ValidRuntimeIdentifier(request) ||
				!validNodeRef(receipt.Fingerprint) || receipt.CredentialFingerprint != "" {
				return empty, ErrNodeIntegrity
			}
			switch family {
			case storage.CredentialRevocationKind:
				if storage.ValidateCredentialRevocationReceipt(receipt) != nil {
					return empty, ErrNodeIntegrity
				}
			case storage.AgentDeactivationKind:
				// Validate against the complete authority map after collecting all records.
			default:
				if len(receipt.Body) < 32 {
					return empty, ErrNodeIntegrity
				}
			}
			if family == storage.CredentialRenewalKind {
				meta, err := decodeArchiveValue[storage.RuntimeCredentialMetadata](receipt.Body)
				if err != nil || meta.Actor.Project != project || !storage.ValidRuntimeIdentifier(meta.Actor.ID) ||
					!storage.ValidRuntimeIdentifier(meta.TokenID) || meta.Generation < 1 || meta.Expires.IsZero() {
					return empty, ErrNodeIntegrity
				}
			}
			entry := storage.RuntimeArchiveReceipt{CommandKey: storage.CommandKey{
				Project: project, Principal: "@owner", Kind: family, RequestID: request}, Receipt: receipt}
			if family == storage.CredentialIssuanceKind {
				out.CredentialIssuances = append(out.CredentialIssuances, entry)
			} else {
				out.CredentialLifecycle = append(out.CredentialLifecycle, entry)
			}
		case "task", "plan", "repository", "event", "plan-import", taskDependencyFamily:
			id, recordID, _ := strings.Cut(coordinate, "/")
			project := projects[id]
			if project == nil || !storage.ValidRuntimeIdentifier(recordID) {
				return empty, ErrNodeIntegrity
			}
			if family == "plan-import" {
				unusedTaskHistory[key] = true
				continue
			}
			if err := project.addRecord(family, recordID, body); err != nil {
				return empty, err
			}
		default:
			if family == "receipt" && strings.HasPrefix(coordinate, ruleSyncCommand+"/") {
				ruleSyncRecords[key] = body
			} else if family == "receipt" && archiveRepositoryReceipt(coordinate) {
				repositoryRefRecords[key] = body
			} else if family == "receipt" && archiveGraphReceipt(coordinate) {
				graphReceipts[key] = body
			} else if family == "receipt" && strings.HasPrefix(coordinate, storage.TaskRecoveryPreparationKind+"/") {
				fields := strings.Split(coordinate, "/")
				if len(fields) != 4 || projects[fields[1]] == nil {
					return empty, ErrNodeIntegrity
				}
				key := storage.CommandKey{Kind: fields[0], Project: fields[1], Principal: fields[2], RequestID: fields[3]}
				receipt, err := decodeArchiveValue[storage.Receipt](body)
				if err != nil || storage.ValidateTaskRecoveryPreparationReceipt(key, receipt) != nil {
					return empty, ErrNodeIntegrity
				}
				out.RecoveryReceipts = append(out.RecoveryReceipts, storage.RuntimeArchiveReceipt{CommandKey: key, Receipt: receipt})
			} else if archiveKnowledgeFamily(family, coordinate) {
				if keys == nil {
					out.Unmapped[family]++
				} else {
					knowledgeRecords[key] = body
				}
			} else if archiveExecutionFamily(family, coordinate) {
				executionRecords[key] = body
			} else if archiveHistoryFamily(family, coordinate) {
				historyRecords[key] = body
			} else {
				if family == "receipt" {
					out.Unmapped[family]++
				} else {
					out.Unmapped["unknown"]++
				}
			}
		}
	}
	slices.SortFunc(out.CredentialIssuances, func(a, b storage.RuntimeArchiveEncryptedReceipt) int {
		if order := cmp.Compare(a.Project, b.Project); order != 0 {
			return order
		}
		return cmp.Compare(a.RequestID, b.RequestID)
	})
	slices.SortFunc(out.CredentialLifecycle, func(a, b storage.RuntimeArchiveReceipt) int {
		return cmp.Or(cmp.Compare(a.Project, b.Project), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.RequestID, b.RequestID))
	})
	if err := storage.ValidateChecklistImportReceiptSet(out.ChecklistReceipts); err != nil {
		return empty, err
	}
	slices.SortFunc(out.ChecklistReceipts, func(a, b storage.RuntimeArchiveReceipt) int {
		return cmp.Or(cmp.Compare(a.Project, b.Project), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.RequestID, b.RequestID))
	})
	slices.SortFunc(out.ProvisionReceipts, func(a, b storage.RuntimeArchiveReceipt) int {
		return cmp.Or(cmp.Compare(a.Project, b.Project), cmp.Compare(a.RequestID, b.RequestID))
	})
	slices.SortFunc(out.RuleEditReceipts, func(a, b storage.RuntimeArchiveReceipt) int {
		return cmp.Or(cmp.Compare(a.Project, b.Project), cmp.Compare(a.Principal, b.Principal),
			cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.RequestID, b.RequestID))
	})
	slices.SortFunc(out.RunnerReceipts, func(a, b storage.RuntimeArchiveReceipt) int {
		return cmp.Or(cmp.Compare(a.Project, b.Project), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.RequestID, b.RequestID))
	})
	for _, prior := range out.RuleEditReceipts {
		if prior.Principal != "@owner" && authorityRecords["agent/"+prior.Principal] == nil {
			return empty, ErrNodeIntegrity
		}
	}
	for _, id := range slices.Sorted(maps.Keys(projects)) {
		project, err := projects[id].projectRuntime(ctx, records, unusedTaskHistory)
		if err != nil {
			return empty, err
		}
		out.Projects = append(out.Projects, project)
	}
	if len(unusedTaskHistory) != 0 {
		return empty, ErrNodeIntegrity
	}
	out.Authority, err = projectArchiveAuthority(ctx, authorityRecords, projects, out.CommittedAt)
	if err != nil {
		return empty, err
	}
	out.Registrations, err = projectArchiveEnrollments(ctx, registrationRecords, authorityRecords, projects)
	if err != nil {
		return empty, err
	}
	for _, prior := range out.RecoveryReceipts {
		if authorityRecords["agent/"+prior.Principal] == nil {
			return empty, ErrNodeIntegrity
		}
	}
	for _, prior := range out.CredentialLifecycle {
		if prior.Kind == storage.AgentDeactivationKind {
			saved, err := storage.DecodeAgentDeactivationReceipt(prior.CommandKey, prior.Receipt)
			if err != nil {
				return empty, ErrNodeIntegrity
			}
			agent, err := decodeArchiveValue[runtimeAgent](authorityRecords["agent/"+saved.AgentID])
			if err != nil || agent.Home != prior.Project {
				return empty, ErrNodeIntegrity
			}
			continue
		}
		if prior.Kind != storage.ProjectGrantKind {
			continue
		}
		saved, err := storage.DecodeProjectGrantReceipt(prior.CommandKey, prior.Receipt)
		if err != nil {
			return empty, ErrNodeIntegrity
		}
		grant, err := decodeArchiveValue[runtimeGrant](authorityRecords[grantKey(prior.Project, saved.AgentID)])
		if err != nil || !saved.MatchesGrant(grant.AgentProjectGrant) {
			return empty, ErrNodeIntegrity
		}
	}
	if err := projectArchiveKnowledge(ctx, &out, knowledgeRecords, projects, keys); err != nil {
		return empty, err
	}
	if err := projectArchiveRepositoryRefs(ctx, &out, repositoryRefRecords); err != nil {
		return empty, err
	}
	if err := projectArchiveGraphs(ctx, &out, graphRecords, graphReceipts, verified, keys); err != nil {
		return empty, err
	}
	if err := projectArchiveLegacyRules(ctx, &out, legacyRuleRecords); err != nil {
		return empty, err
	}
	ruleAuthors := make(map[string]storage.RuntimeArchiveAgent, len(out.Authority.Agents))
	for _, agent := range out.Authority.Agents {
		ruleAuthors[agent.ID] = agent
	}
	out.RuleSets, err = projectArchiveRuleSets(ctx, ruleRecords, ruleAuthors)
	if err != nil {
		return empty, err
	}
	if err := projectArchiveRuleBindings(ctx, &out, projects, ruleBindings); err != nil {
		return empty, err
	}
	if err := projectArchiveRuleGrants(ctx, &out, ruleGrants, ruleAuthors); err != nil {
		return empty, err
	}
	if err := projectArchiveRuleOverrides(ctx, &out, overrideRefs, overrides, ruleAuthors); err != nil {
		return empty, err
	}
	if err := projectArchiveRuleSync(ctx, &out, ruleSyncRecords, projects); err != nil {
		return empty, err
	}
	out.Execution, err = projectArchiveExecution(ctx, out, records, executionRecords, projects)
	if err != nil {
		return empty, err
	}
	out.History, err = projectArchiveHistory(ctx, historyRecords, projects, out.Authority)
	if err != nil {
		return empty, err
	}
	out.Runner, err = projectArchiveRunner(ctx, &out, runnerRecords, projects)
	if err != nil {
		return empty, err
	}
	out.Presence, out.Preferences, err = projectArchiveActivity(ctx, archive.CommittedAt, activityRecords, projects, out.Authority)
	if err != nil {
		return empty, err
	}
	out.Indexes, err = compareArchiveIndexes(ctx, out.Projects, indexRecords)
	if err != nil {
		return empty, err
	}
	if err := projectArchivePlans(ctx, &out, keys, projects, planRecords); err != nil {
		return empty, err
	}
	return out, nil
}

func decodeArchiveValue[T any](body []byte) (T, error) {
	var value T
	if err := json.Unmarshal(body, &value); err != nil {
		return value, ErrNodeIntegrity
	}
	return value, nil
}

func (p *archiveProject) addRecord(family, id string, body []byte) error {
	switch family {
	case "task":
		task, err := decodeArchiveValue[storage.RuntimeTask](body)
		if err != nil || task.ID != id || task.Project != p.source.ID || task.Version < 1 {
			return ErrNodeIntegrity
		}
		p.tasks[id] = task
	case taskDependencyFamily:
		edges, err := decodeArchiveValue[[]storage.RuntimeDependencyEdge](body)
		if err != nil || len(edges) == 0 {
			return ErrNodeIntegrity
		}
		p.dependencyEdges[id] = edges
	case "plan":
		plan, err := decodeArchiveValue[runtimePlan](body)
		if err != nil || plan.Change != id || plan.TaskCount < 0 || plan.Updated.IsZero() || plan.ImportVersion < 0 ||
			(plan.Digest != "" && !validNodeRef(plan.Digest)) {
			return ErrNodeIntegrity
		}
		p.plans[id] = plan
	case "repository":
		repository, err := decodeArchiveValue[storage.RuntimeRepository](body)
		if err != nil || repository.ID != id || repository.Project != p.source.ID ||
			repository.Remote == "" || !repoidentity.OpenSpecRoot(repository.OpenSpecRoot) {
			return ErrNodeIntegrity
		}
		p.repositories[id] = repository
	case "event":
		event, err := decodeArchiveValue[storage.RuntimeProjectEvent](body)
		if err != nil || eventKey(p.source.ID, event.Cursor) != "event/"+p.source.ID+"/"+id ||
			event.Cursor < 1 || event.Cursor > p.source.Cursor || event.Kind == "" || event.At.IsZero() {
			return ErrNodeIntegrity
		}
		p.events = append(p.events, event)
	}
	return nil
}

func (p *archiveProject) projectRuntime(ctx context.Context, records map[string][]byte,
	unusedTaskHistory map[string]bool) (storage.RuntimeArchiveProject, error) {
	var empty storage.RuntimeArchiveProject
	out := storage.RuntimeArchiveProject{Project: p.source.RuntimeProject, Cursor: p.source.Cursor}
	if state := p.source.RuleVariables; state != nil {
		if _, err := projectRuleVariables(p.source); err != nil {
			return empty, err
		}
		out.RuleVariables = &storage.RuntimeArchiveRuleVariables{Name: state.Name, Raw: state.Raw, Revision: state.Revision}
	}
	if len(p.source.Repositories) != len(p.repositories) || len(p.source.Plans) != len(p.plans) || int64(len(p.events)) != p.source.Cursor {
		return empty, ErrNodeIntegrity
	}
	usedRepositories := make(map[string]bool)
	for _, id := range p.source.Repositories {
		repository, found := p.repositories[id]
		if !found || usedRepositories[id] {
			return empty, ErrNodeIntegrity
		}
		usedRepositories[id] = true
		out.Repositories = append(out.Repositories, repository)
	}
	planCounts := make(map[string]int)
	for taskID := range p.dependencyEdges {
		if _, found := p.tasks[taskID]; !found {
			return empty, ErrNodeIntegrity
		}
	}
	for _, task := range p.tasks {
		if task.Change != "" {
			if _, found := p.plans[task.Change]; !found {
				return empty, ErrNodeIntegrity
			}
			planCounts[task.Change]++
		}
		edges, found := p.dependencyEdges[task.ID]
		if !found {
			edges = initialDependencyEdges(task)
		}
		if err := validateRuntimeDependencyEdges(task, edges); err != nil {
			return empty, err
		}
		for _, edge := range edges {
			if _, found := p.tasks[edge.PrerequisiteID]; !found {
				return empty, ErrNodeIntegrity
			}
		}
	}
	usedPlans := make(map[string]bool)
	for _, id := range p.source.Plans {
		plan, found := p.plans[id]
		if !found || usedPlans[id] || (plan.RepositoryID != "" && !usedRepositories[plan.RepositoryID]) || plan.TaskCount != planCounts[id] {
			return empty, ErrNodeIntegrity
		}
		usedPlans[id] = true
		out.Plans = append(out.Plans, storage.RuntimeArchivePlan{RuntimePlan: plan.RuntimePlan,
			ImportVersion: plan.version(), RepositoryID: plan.RepositoryID, InputSHA256: plan.Digest, ChecklistKeys: plan.Keys})
	}
	slices.SortFunc(p.events, func(a, b storage.RuntimeProjectEvent) int { return cmp.Compare(a.Cursor, b.Cursor) })
	out.Events = p.events
	tasks, err := p.projectTaskOrder(ctx, records, unusedTaskHistory)
	if err != nil {
		return empty, err
	}
	out.Tasks = tasks
	return out, nil
}

func (p *archiveProject) projectTaskOrder(ctx context.Context, records map[string][]byte,
	unusedTaskHistory map[string]bool) ([]storage.RuntimeArchiveTask, error) {
	byID := make(map[string]storage.RuntimeArchiveTask, len(p.tasks))
	positions := make([]taskPosition, 0, len(p.tasks))
	get := func(_ context.Context, key string) ([]byte, bool, error) {
		found := unusedTaskHistory[key]
		delete(unusedTaskHistory, key)
		return records[key], found, nil
	}
	for index, event := range p.events {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if event.Cursor != int64(index)+1 {
			return nil, ErrNodeIntegrity
		}
		if _, found := p.tasks[event.TaskID]; event.TaskID != "" && !found {
			return nil, ErrNodeIntegrity
		}
		var ids []string
		switch event.Kind {
		case "task_created":
			ids = []string{event.TaskID}
		case "plan_imported":
			key := checklistBatchKey(p.source.ID, event.Cursor)
			body, found, _ := get(ctx, key)
			if !found {
				return nil, ErrNodeIntegrity
			}
			var err error
			ids, err = decodeArchiveValue[[]string](body)
			if err != nil {
				return nil, err
			}
		case taskReorderedEvent:
			if err := replayTaskOrderEvent(ctx, p.source.ID, event, positions, get); err != nil {
				return nil, err
			}
		}
		for ordinal, id := range ids {
			task, found := p.tasks[id]
			if _, duplicate := byID[id]; !found || duplicate {
				return nil, ErrNodeIntegrity
			}
			positions = append(positions, taskPosition{TaskID: id, Cursor: event.Cursor, Ordinal: ordinal})
			byID[id] = storage.RuntimeArchiveTask{RuntimeTask: task, CreatedCursor: event.Cursor,
				Ordinal: ordinal, DependencyEdges: p.dependencyEdges[task.ID]}
		}
	}
	if len(positions) != len(p.tasks) {
		return nil, ErrNodeIntegrity
	}
	ordered := make([]storage.RuntimeArchiveTask, 0, len(positions))
	for _, slot := range positions {
		ordered = append(ordered, byID[slot.TaskID])
	}
	return ordered, nil
}
