// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"net/http"

	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) Handler() http.Handler {
	return s.ManagedRunnerHandler("", nil, nil)
}

func (s *PostgresRuntime) ManagedRunnerHandler(platform string, process RunnerDispatchProcessor, verify RunnerDispatchVerifier) http.Handler {
	session := mcpHubSession{instructions: postgresHubInstructions, readRules: s.readPromptRules, readResume: s.readMCPResumeContext}
	hasRuleRenderer := s.ruleRenderer() != nil
	if hasRuleRenderer {
		session.rulesResource = s.mcpRulesResource
	}
	registry := newMCPRegistry(s.discoverRuntimeRuleGrants, session.instructions, nil)
	registerHubSession(registry.server, session)
	s.registerTaskTools(registry)
	if s.taskLinks() != nil {
		registerTaskLinkTools(registry, s)
	}
	if hasRuleRenderer {
		tool(registry, readerTool, "get_rules", "Render the effective rules for a project, repository, or task.", s.rules)
	}
	if s.legacyRules() != nil {
		s.registerLegacyRuleTools(registry)
	}
	if hasRuleRenderer && s.ruleWorkspaces() != nil {
		s.registerRuleWorkspaceTools(registry)
	}
	if s.rulePublishing() != nil {
		s.registerRulePublicationTools(registry)
	}
	if s.ruleBindings() != nil {
		s.registerRuleBindingTools(registry)
	}
	if s.projectRuleEdits() != nil {
		s.registerProjectRuleEditTools(registry)
	}
	if s.ruleGrants() != nil {
		s.registerRuleGrantTools(registry)
	}
	if s.features != nil {
		s.registerTeamTools(registry)
	} else {
		registerAgentCoreTools(registry, s.createAgent, s.revokeAgent, s.pollEvents)
		if s.enrollments() != nil {
			registerDirectEnrollmentAdminTool(registry, s)
		}
		if s.registrations() != nil {
			registerEnrollmentAdminTools(registry, s)
		}
		if s.independentCredentials() != nil {
			registerIndependentCredentialTools(registry, s)
		}
		if s.primaryCredentials() != nil {
			registerPrimaryCredentialTools(registry, s.rotateRuntimeCredential, s.renewRuntimeCredential)
		}
		if s.projectGrants() != nil {
			registerProjectGrantAdminTools(registry, s)
		}
	}

	root, rest := http.NewServeMux(), http.NewServeMux()
	root.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mcpHandler := registry.handler()
	if s.taskLinks() != nil {
		mcpHandler = withTaskLinkPeer(mcpHandler)
	}
	root.Handle(hubMCPPath, withHubActor(accessMCP, mcpHandler, s.authenticate))
	root.Handle(APIPrefix+"/", withHubActor(accessREST, rest, s.authenticate))
	s.registerTaskRoutes(rest, registry)
	s.registerKnowledgeOperations(rest, registry)
	if s.taskLinks() != nil {
		registerTaskLinkRoutes(rest, s)
	} else {
		registerUnavailableTaskLinkRoutes(rest)
	}
	if hasRuleRenderer {
		rest.HandleFunc("POST "+APIPrefix+"/rules/resolve", action(s.rules))
	}
	if s.legacyRules() != nil {
		s.registerLegacyRuleRoutes(rest)
	}
	if hasRuleRenderer && s.ruleWorkspaces() != nil {
		s.registerRuleWorkspaceRoutes(rest)
	}
	if s.rulePublishing() != nil {
		s.registerRulePublicationRoutes(rest)
	}
	if s.ruleBindings() != nil {
		s.registerRuleBindingRoutes(rest)
	}
	if s.projectRuleEdits() != nil {
		s.registerProjectRuleEditRoutes(rest)
	}
	if s.ruleGrants() != nil {
		s.registerRuleGrantRoutes(rest)
	}
	if s.independentCredentials() != nil {
		registerIndependentCredentials(rest, s)
	}
	if s.primaryCredentials() != nil {
		s.registerCredentialRoutes(rest)
	}
	if s.projectGrants() != nil {
		registerProjectGrantRoutes(rest, s)
	}
	if _, ok := s.schema.(storage.RuntimeAgentPresence); ok {
		rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/agents", read(func(ctx context.Context, actor Actor, r *http.Request) ([]Presence, error) {
			return s.listAgents(ctx, actor, r.PathValue("project"))
		}))
	}
	if s.runnerExecutions() != nil {
		s.registerRunnerRoutes(rest, platform, process, verify)
	}
	if s.registrations() != nil {
		registerEnrollmentRoutes(root, rest, s)
	} else if s.enrollments() != nil {
		registerDirectEnrollmentRoutes(root, rest, s)
	}
	if s.planBundles() != nil {
		s.registerPlanBundleRoutes(rest)
		s.registerPlanBundleTools(registry)
	}
	return root
}

func (s *PostgresRuntime) registerKnowledgeOperations(rest *http.ServeMux, registry *mcpRegistry) {
	if s.documents() != nil {
		rest.HandleFunc("POST "+APIPrefix+"/documents/list", action(s.listPlanDocuments))
		rest.HandleFunc("POST "+APIPrefix+"/documents", credentialAction("put_document", s.putDocument))
		rest.HandleFunc("POST "+APIPrefix+"/documents/get", credentialAction("get_document", s.getPlanDocument))
		tool(registry, readerTool, "list_documents", "List accessible document metadata.", s.listPlanDocuments)
		tool(registry, writerTool, "put_document", "Store a versioned project, change or task document.", s.putDocument)
		tool(registry, readerTool, "get_document", "Read a version of an accessible document.", s.getPlanDocument)
	}
	if s.memories() != nil {
		rest.HandleFunc("POST "+APIPrefix+"/memory/files", action(s.putMemoryFile))
		rest.HandleFunc("POST "+APIPrefix+"/memory/files/get", action(s.getMemoryFile))
		tool(registry, ownerTool, "memory_file_put", "Back up a supported text file under a machine and logical path.", s.putMemoryFile)
		tool(registry, ownerTool, "memory_file_get", "Read a specified or current revision of an authorized file backup.", s.getMemoryFile)
		rest.HandleFunc("POST "+APIPrefix+"/memory", credentialAction("memory_put", s.putMemory))
		rest.HandleFunc("POST "+APIPrefix+"/memory/get", credentialAction("memory_get", s.getMemory))
		rest.HandleFunc("POST "+APIPrefix+"/memory/history", credentialAction("memory_history", s.memoryHistory))
		rest.HandleFunc("POST "+APIPrefix+"/memory/delete", credentialAction("memory_delete", s.deleteMemory))
		tool(registry, writerTool, "memory_put", "Write a new project, task or private memory revision.", s.putMemory)
		tool(registry, readerTool, "memory_get", "Read a visible memory revision.", s.getMemory)
		tool(registry, readerTool, "memory_history", "List visible revisions of a memory key.", s.memoryHistory)
		tool(registry, writerTool, "memory_delete", "Delete visible revisions of a memory with a version check.", s.deleteMemory)
	}
	if s.memoryFiles() != nil {
		rest.HandleFunc("POST "+APIPrefix+"/memory/files/head", action(s.memoryFileHead))
		rest.HandleFunc("POST "+APIPrefix+"/memory/files/sync", action(s.syncMemoryFile))
		rest.HandleFunc("POST "+APIPrefix+"/memory/files/conflicts/list", action(s.memoryFileConflicts))
		rest.HandleFunc("POST "+APIPrefix+"/memory/files/conflicts/get", action(s.memoryFileConflict))
		rest.HandleFunc("POST "+APIPrefix+"/memory/files/conflicts/resolve", action(s.resolveMemoryFileConflict))
		tool(registry, ownerTool, "memory_file_head", "Read the current memory file version, digest and deletion state.", s.memoryFileHead)
		tool(registry, ownerTool, "memory_file_sync", "Publish a memory file against its observed version or stage it for conflict review.", s.syncMemoryFile)
		tool(registry, ownerTool, "memory_file_conflicts", "List pending memory file conflicts for Owner review.", s.memoryFileConflicts)
		tool(registry, ownerTool, "memory_file_conflict", "Read the base, current and incoming copies of a memory file conflict.", s.memoryFileConflict)
		tool(registry, ownerTool, "memory_file_conflict_resolve", "Record a reviewed decision against the current memory file version.", s.resolveMemoryFileConflict)
	}
	if s.memoryFileReceipts() != nil {
		rest.HandleFunc("POST "+APIPrefix+"/memory/files/sync/receipt", action(s.memoryFileSyncReceipt))
		tool(registry, ownerTool, "memory_file_sync_receipt", "Read the original workspace sync receipt using its request ID and input digest.", s.memoryFileSyncReceipt)
		rest.HandleFunc("POST "+APIPrefix+"/memory/files/conflicts/resolve/receipt", action(s.memoryFileResolutionReceipt))
		tool(registry, ownerTool, "memory_file_resolution_receipt", "Read the original memory file decision receipt using its request ID and input digest.", s.memoryFileResolutionReceipt)
	}
	if s.memoryFileRetention() != nil {
		rest.HandleFunc("POST "+APIPrefix+"/memory/files/pin", action(s.pinMemoryFile))
		rest.HandleFunc("POST "+APIPrefix+"/memory/files/retention", action(s.retainMemoryFiles))
		tool(registry, ownerTool, "memory_file_pin", "Set whether an exact file revision is protected from retention cleanup.", s.pinMemoryFile)
		tool(registry, ownerTool, "prune_memory_files", "Preview or prune expired workspace file revisions.", s.retainMemoryFiles)
	}
	if s.knowledgeMaintenance() != nil {
		rest.HandleFunc("POST "+APIPrefix+"/knowledge/retention", action(s.retainKnowledge))
		tool(registry, ownerTool, "prune_project_knowledge", "Preview retention cleanup or explicitly apply it to an authorized project.", s.retainKnowledge)
	}
	if s.memoryReader() != nil {
		rest.HandleFunc("POST "+APIPrefix+"/memory/list", action(s.listMemory))
		rest.HandleFunc("POST "+APIPrefix+"/memory/search", action(s.searchMemory))
		rest.HandleFunc("POST "+APIPrefix+"/memory/export", action(s.exportMemory))
		tool(registry, readerTool, "memory_list", "List authorized memory summaries with a continuation cursor.", s.listMemory)
		tool(registry, readerTool, "memory_search", "Search the latest visible memory entries.", s.searchMemory)
		tool(registry, readerTool, "memory_export", "Export an authorized page of latest memory as JSONL or Markdown.", s.exportMemory)
	}
	if s.memorySearchIndex() != nil {
		rest.HandleFunc("POST "+APIPrefix+"/memory/search/rebuild", action(s.rebuildMemorySearch))
		tool(registry, ownerTool, "rebuild_memory_search", "Rebuild the persistent memory search projection from authorized project revisions. Reuse request_id to recover the completed rebuild report.", s.rebuildMemorySearch)
	}
}

func (s *PostgresRuntime) registerTaskTools(registry *mcpRegistry) {
	tool(registry, readerTool, "whoami", "Return the current Hub identity. Supply request_id with machine or model to retry a presence update safely.", s.reportIdentityInput)
	tool(registry, ownerTool, "create_project", "Create a Hub project with its prerequisite policy.", s.createProject)
	tool(registry, ownerTool, "import_openspec_checklist", "Import one parsed tasks.md checklist. Reuse request_id after a lost response.", s.importPlan)
	tool(registry, readerTool, "list_projects", "List projects visible to the current identity.", func(ctx context.Context, actor Actor, _ empty) ([]Project, error) {
		return s.projects(ctx, actor)
	})
	tool(registry, readerTool, "list_tasks", "List authorized tasks in a project.", s.listTasks)
	readTask := func(ctx context.Context, actor Actor, in taskInput) (TaskDetail, error) {
		return s.getTask(ctx, actor, in.Project, in.TaskID)
	}
	tool(registry, readerTool, "get_task", "Read authorized task details.", readTask)
	tool(registry, readerTool, "get_resume_context", "Read the current task checkpoint and notes.", readTask)
	tool(registry, readerTool, "get_latest_snapshot", "Read the latest authorized task snapshot and its version.", s.latestTaskSnapshot)
	tool(registry, readerTool, "list_snapshots", "Read paginated snapshot metadata for a task.", s.listTaskSnapshots)
	tool(registry, writerTool, "create_task", "Create a task with a stable request ID.", s.createTask)
	tool(registry, writerTool, "create_tasks", "Atomically create tasks and link their prerequisite references.", s.createTasks)
	tool(registry, writerTool, "update_task", "Update an unclaimed task using its current edit version.", s.updateTask)
	tool(registry, writerTool, "reorder_task", "Reorder tasks within the same queue group using both current task versions.", s.reorderTask)
	tool(registry, writerTool, "add_dependency", "Add a prerequisite using the current task version.", s.addTaskDependency)
	tool(registry, writerTool, "remove_dependency", "Remove a prerequisite using the current task version.", s.removeTaskDependency)
	tool(registry, workerTool, "next_task", "Claim the next eligible task.", s.nextTask)
	tool(registry, workerTool, "claim_task", "Claim a particular task.", s.claimTask)
	tool(registry, workerTool, "heartbeat", "Renew the active task lease. Reuse request_id to recover the original renewal receipt.", s.heartbeat)
	tool(registry, writerTool, "add_note", "Append a note and renew the active Agent lease when provided. Reuse request_id to retry the same note after a lost response.", s.addTaskNote)
	tool(registry, writerTool, "release_task", "Release a held lease or force release an inspected lease as Owner.", s.releaseTask)
	tool(registry, workerTool, "save_snapshot", "Save an active task checkpoint. Reuse request_id to recover the original receipt after a lost response.", s.saveSnapshot)
	tool(registry, workerTool, "prepare_resume", "Issue a short-lived lease recovery credential.", s.prepareResume)
	tool(registry, workerTool, "resume_task", "Exchange a recovery credential for the current task.", s.resumeTask)
	tool(registry, workerTool, "handoff", "Commit an active task handoff with a stable request ID.", s.handoff)
	tool(registry, reviewerTool, "review_task", "Review an inspected task submission.", s.review)
	tool(registry, reviewerTool, "review_tasks", "Review inspected submissions and return independent item results.", s.reviewBatch)
	tool(registry, ownerTool, "create_reviewer", "Issue a project-bound Reviewer credential.", s.createReviewer)
	tool(registry, ownerTool, "link_repo", "Register a project-scoped Git repository and OpenSpec root. Reuse request_id after a lost response.", s.linkRepository)
	tool(registry, readerTool, "list_repositories", "List repository bindings in an authorized project.", func(ctx context.Context, actor Actor, in projectRef) ([]RepositoryBinding, error) {
		return s.repositories(ctx, actor, in.Project, "")
	})
	registerRepositoryBranchTools(registry, s)
	registerRepositoryGraphTools(registry, s)
	tool(registry, readerTool, "list_changes", "List the imported changes for a project.", func(ctx context.Context, actor Actor, in projectRef) ([]Plan, error) {
		return s.plans(ctx, actor, in.Project, "")
	})
	tool(registry, readerTool, "list_plans", "List imported plans in one project.", func(ctx context.Context, actor Actor, in Project) ([]Plan, error) {
		return s.plans(ctx, actor, in.ID, "")
	})
	tool(registry, readerTool, "get_change", "Read one OpenSpec change summary by its project and change key.", s.getChange)
	registerWritebackTools(registry, s)
}

func (s *PostgresRuntime) registerTaskRoutes(rest *http.ServeMux, registry *mcpRegistry) {
	rest.HandleFunc("GET "+APIPrefix+"/whoami", readResponse(func(ctx context.Context, actor Actor, _ *http.Request) (IdentityReport, error) {
		return s.reportIdentity(ctx, actor, PresenceInput{})
	}))
	rest.HandleFunc("POST "+APIPrefix+"/whoami", action(s.reportIdentityInput))
	rest.HandleFunc("GET "+APIPrefix+"/capabilities", readResponse(func(ctx context.Context, actor Actor, _ *http.Request) (Capabilities, error) {
		capabilities, err := registry.capabilities(ctx, actor)
		capabilities.TaskQuestions = s.taskQuestions() != nil
		capabilities.TaskLinks = s.taskLinks() != nil
		capabilities.TaskHierarchy = s.hierarchy != nil
		if s.independentCredentials() != nil && actor.Owner {
			capabilities.IndependentCredentials = true
			capabilities.CredentialChannels = true
			capabilities.CredentialPermissions = true
		}
		if s.features != nil && actor.Owner {
			capabilities.RegistrationApproval = true
		}
		if s.projectGrants() != nil && actor.Owner {
			capabilities.AgentProjectGrants = true
		}
		if s.primaryCredentials() != nil && actor.Owner {
			capabilities.CredentialLifecycle = true
		}
		return capabilities, err
	}))
	rest.HandleFunc("GET "+APIPrefix+"/storage/identity", read(func(ctx context.Context, _ Actor, _ *http.Request) (storage.Identity, error) {
		return s.schema.Identity(ctx)
	}))
	rest.HandleFunc("GET "+APIPrefix+"/projects", read(func(ctx context.Context, actor Actor, _ *http.Request) ([]Project, error) {
		return s.projects(ctx, actor)
	}))
	rest.HandleFunc("POST "+APIPrefix+"/projects", action(s.createProject))
	rest.HandleFunc("POST "+APIPrefix+"/agents", action(s.createAgent))
	rest.HandleFunc("POST "+APIPrefix+"/reviewers", action(s.createReviewer))
	rest.HandleFunc("DELETE "+APIPrefix+"/agents/{id}", read(func(ctx context.Context, actor Actor, r *http.Request) (empty, error) {
		return empty{}, s.revokeAgent(ctx, actor, r.PathValue("id"), r.URL.Query().Get("request_id"))
	}))
	rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/tasks", compressProjectJSON(read(func(ctx context.Context, actor Actor, r *http.Request) ([]Task, error) {
		return s.listTasks(ctx, actor, listTaskInput{Project: r.PathValue("project"), Change: r.URL.Query().Get("change")})
	})))
	rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/tasks/{task}", readCredentialTask(s.getTask))
	registerBoardBootstrap(rest, s.reportIdentity, s.projects, s.snapshotProject)
	registerProjectEventRoutes(rest, s.snapshotProject, s.pollEvents, s.streamEvents)
	registerWritebackRoutes(rest, s)
	rest.HandleFunc("POST "+APIPrefix+"/repositories", action(s.linkRepository))
	rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/repositories", read(func(ctx context.Context, actor Actor, r *http.Request) ([]RepositoryBinding, error) {
		return s.repositories(ctx, actor, r.PathValue("project"), "")
	}))
	rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/repositories/{id}", read(func(ctx context.Context, actor Actor, r *http.Request) (RepositoryBinding, error) {
		return s.repository(ctx, actor, r.PathValue("project"), r.PathValue("id"))
	}))
	registerRepositoryBranchRoutes(rest, s)
	registerRepositoryGraphRoutes(rest, s)
	rest.HandleFunc("POST "+APIPrefix+"/openspec/import", action(s.importPlan))
	rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/plans", read(func(ctx context.Context, actor Actor, r *http.Request) ([]Plan, error) {
		return s.plans(ctx, actor, r.PathValue("project"), "")
	}))
	rest.HandleFunc("POST "+APIPrefix+"/tasks/create", action(s.createTask))
	rest.HandleFunc("POST "+APIPrefix+"/tasks/create-batch", action(s.createTasks))
	rest.HandleFunc("POST "+APIPrefix+"/tasks/update", credentialAction("update_task", s.updateTask))
	rest.HandleFunc("POST "+APIPrefix+"/tasks/reorder", action(s.reorderTask))
	rest.HandleFunc("POST "+APIPrefix+"/tasks/dependencies/add", action(s.addTaskDependency))
	rest.HandleFunc("POST "+APIPrefix+"/tasks/dependencies/remove", action(s.removeTaskDependency))
	rest.HandleFunc("POST "+APIPrefix+"/tasks/next", action(s.nextTask))
	rest.HandleFunc("POST "+APIPrefix+"/tasks/claim", credentialAction("claim_task", s.claimTask))
	rest.HandleFunc("POST "+APIPrefix+"/tasks/heartbeat", credentialAction("heartbeat", s.heartbeat))
	rest.HandleFunc("POST "+APIPrefix+"/tasks/notes", credentialAction("add_note", s.addTaskNote))
	if s.taskQuestions() != nil {
		registerTaskQuestionRoutes(rest, s)
		registerTaskQuestionTools(registry, s)
	} else {
		registerUnavailableTaskQuestionRoutes(rest)
	}
	if s.sessionInstances() != nil {
		registerRuntimeSessionTools(registry, s)
	}
	rest.HandleFunc("POST "+APIPrefix+"/tasks/release", credentialAction("release_task", s.releaseTask))
	rest.HandleFunc("POST "+APIPrefix+"/tasks/snapshot", credentialAction("save_snapshot", s.saveSnapshot))
	rest.HandleFunc("POST "+APIPrefix+"/tasks/resume/prepare", credentialAction("prepare_resume", s.prepareResume))
	rest.HandleFunc("POST "+APIPrefix+"/tasks/resume", credentialAction("resume_task", s.resumeTask))
	rest.HandleFunc("POST "+APIPrefix+"/tasks/handoff", credentialAction("handoff", s.handoff))
	rest.HandleFunc("POST "+APIPrefix+"/tasks/review", credentialAction("review_task", s.review))
	rest.HandleFunc("POST "+APIPrefix+"/tasks/review-batch", action(s.reviewBatch))
	registerPendingReviewRoute(rest, s.tenant, s.pendingReviews)
}

func (s *PostgresRuntime) registerTeamTools(registry *mcpRegistry) {
	registerAgentAdministrationTools(registry, mcpAgentAdministration{
		enrollmentService: s, independentCredentials: s, agentProjectGrants: s,
		listAgents: s.listAgents, createAgent: s.createAgent, rotate: s.rotateRuntimeCredential, renew: s.renewRuntimeCredential,
		revoke: s.revokeAgent, events: s.pollEvents,
	})
}

func (s *PostgresRuntime) registerPlanBundleTools(registry *mcpRegistry) {
	tool(registry, ownerTool, "start_openspec_stage", "Register a file manifest for a segmented OpenSpec import.", s.startPlanStage)
	tool(registry, ownerTool, "put_openspec_stage_file", "Upload one immutable OpenSpec file from a registered manifest.", s.putPlanStageFile)
	tool(registry, ownerTool, "preview_openspec_stage", "Build an immutable preview from a complete staged OpenSpec manifest.", s.previewPlanStage)
	tool(registry, ownerTool, "preview_openspec", "Preview an OpenSpec bundle without publishing tasks. Reuse request_id to recover the original preview.", s.previewPlanBundle)
	tool(registry, ownerTool, "apply_openspec", "Publish an inspected OpenSpec bundle using its manifest fingerprint.", s.applyPlanBundle)
	tool(registry, ownerTool, "list_openspec_imports", "Read recent OpenSpec import previews and publication receipts for an authorized change.", s.planImportHistory)
	tool(registry, ownerTool, "list_openspec_import_conflicts", "List pending import conflicts that require an Owner to review the source or version.", s.listPlanConflicts)
	tool(registry, ownerTool, "review_openspec_import_conflict", "Record that an Owner reviewed an import conflict.", s.reviewPlanConflict)
}

func (s *PostgresRuntime) registerRunnerRoutes(rest *http.ServeMux, platform string, process RunnerDispatchProcessor, verify RunnerDispatchVerifier) {
	if backend, ok := s.runnerExecutions().(storage.RunnerDispatches); ok {
		rest.HandleFunc("POST "+APIPrefix+"/dispatches/auto-policy", action(func(ctx context.Context, actor Actor, in AutoDispatchPolicy) (AutoDispatchPolicy, error) {
			return s.putRunnerAutoPolicy(ctx, backend, actor, in)
		}))
		rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/dispatch-auto", read(func(ctx context.Context, actor Actor, r *http.Request) (AutoDispatchPolicy, error) {
			return s.runnerAutoPolicy(ctx, backend, actor, r.PathValue("project"))
		}))
	}
	rest.HandleFunc("POST "+APIPrefix+"/dispatches/bindings", action(s.putDispatchBinding))
	rest.HandleFunc("POST "+APIPrefix+"/dispatches/submit", action(func(ctx context.Context, actor Actor, in DispatchInput) (Dispatch, error) {
		return s.submitRunnerDispatch(ctx, actor, in, platform, process)
	}))
	rest.HandleFunc("POST "+APIPrefix+"/dispatches/reconcile", action(func(ctx context.Context, actor Actor, in DispatchControlInput) (Dispatch, error) {
		return s.controlRunnerDispatch(ctx, actor, in, platform, process, verify)
	}))
	rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/tasks/{task}/dispatch", read(func(ctx context.Context, actor Actor, r *http.Request) (TaskDispatchView, error) {
		return s.taskDispatch(ctx, actor, r.PathValue("project"), r.PathValue("task"))
	}))
	if backend, ok := s.schema.(runtimeExecutionProjects); ok {
		rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/execution-projects", read(func(ctx context.Context, actor Actor, r *http.Request) ([]ExecutionProject, error) {
			project := r.PathValue("project")
			if err := projectAccess(actor, project); err != nil {
				return nil, err
			}
			targets, err := backend.ListRuntimeRunnerTargets(ctx, s.projectKey(project), actor.runtimeCredential)
			return workbenchProjects(targets), err
		}))
	}
	if _, ok := s.schema.(runtimeRunnerViews); ok {
		rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/dispatches", read(func(ctx context.Context, actor Actor, r *http.Request) ([]ProjectDispatchView, error) {
			return s.projectDispatches(ctx, actor, r.PathValue("project"))
		}))
	}
	if backend, ok := s.schema.(runtimeDispatchLinks); ok {
		rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/dispatches/{request}", read(func(ctx context.Context, actor Actor, r *http.Request) (DispatchLink, error) {
			return s.dispatchLink(ctx, backend, actor, r.PathValue("project"), r.PathValue("request"))
		}))
	}
}

func (s *PostgresRuntime) registerPlanBundleRoutes(rest *http.ServeMux) {
	rest.HandleFunc("POST "+APIPrefix+"/openspec/stages", action(s.startPlanStage))
	rest.HandleFunc("POST "+APIPrefix+"/openspec/stages/files", action(s.putPlanStageFile))
	rest.HandleFunc("POST "+APIPrefix+"/openspec/stages/preview", action(s.previewPlanStage))
	rest.HandleFunc("POST "+APIPrefix+"/openspec/import/preview", action(s.previewPlanBundle))
	rest.HandleFunc("POST "+APIPrefix+"/openspec/import/apply", action(s.applyPlanBundle))
	rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/changes/{change}/imports", read(func(ctx context.Context, actor Actor, r *http.Request) ([]PlanImportHistoryEntry, error) {
		return s.planImportHistory(ctx, actor, PlanImportHistoryInput{Project: r.PathValue("project"), Change: r.PathValue("change")})
	}))
	rest.HandleFunc("GET "+APIPrefix+"/projects/{project}/changes/{change}/import-conflicts", read(func(ctx context.Context, actor Actor, r *http.Request) ([]PlanImportConflict, error) {
		return s.listPlanConflicts(ctx, actor, PlanImportHistoryInput{Project: r.PathValue("project"), Change: r.PathValue("change")})
	}))
	rest.HandleFunc("POST "+APIPrefix+"/openspec/import/conflicts/review", action(s.reviewPlanConflict))
}
