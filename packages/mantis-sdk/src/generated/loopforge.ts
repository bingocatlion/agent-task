// Generated from LoopForge 40a2b33152f689469191c2e103c34ac411ac4d41. Do not edit by hand.
// Upstream API schema copyright is subject to the LoopForge MIT license.
export interface paths {
    "/api/evolution/overview": {
        parameters: {
            query: {
                projectId: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Read project evolution overview
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        get: operations["getEvolutionOverview"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/diagnose": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Diagnose recent project runs
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        post: operations["diagnoseEvolution"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/findings": {
        parameters: {
            query: {
                projectId: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * List project findings
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        get: operations["listEvolutionFindings"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/findings/{id}/runs": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        /**
         * Read finding run evidence
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        get: operations["getEvolutionFindingRuns"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/findings/{id}/dismiss": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Dismiss a finding
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        post: operations["dismissEvolutionFinding"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/findings/{id}/snooze": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Snooze a finding
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        post: operations["snoozeEvolutionFinding"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/proposals": {
        parameters: {
            query: {
                projectId: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * List project proposals
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        get: operations["listEvolutionProposals"];
        put?: never;
        /**
         * Generate a private project asset candidate or queue intent
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        post: operations["createEvolutionProposal"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/proposals/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        /**
         * Read proposal content and validation
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        get: operations["getEvolutionProposal"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/proposals/{id}/replays/{rid}/compare": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
                rid: string;
            };
            cookie?: never;
        };
        /**
         * Compare source and replay nodes
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        get: operations["compareEvolutionReplay"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/proposals/{id}/approve": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Start a private project trial or release a candidate
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        post: operations["approveEvolutionProposal"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/proposals/{id}/canary/traffic": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Adjust the project trial traffic share
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        post: operations["adjustEvolutionTraffic"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/proposals/{id}/reject": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Reject a candidate or stop its trial
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        post: operations["rejectEvolutionProposal"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/queue/{id}/start": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Generate a queued improvement using the latest asset
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        post: operations["startEvolutionQueueItem"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/queue/{id}/reject": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Cancel a queued improvement
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        post: operations["rejectEvolutionQueueItem"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/policies": {
        parameters: {
            query: {
                projectId: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * List project evolution policies
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        get: operations["listEvolutionPolicies"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/policies/{kind}/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                kind: "agent" | "rule";
                id: string;
            };
            cookie?: never;
        };
        get?: never;
        /**
         * Set autonomy level; L3 requires deployment opt-in
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        put: operations["putEvolutionPolicy"];
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/assets/{kind}/{id}/versions": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                kind: "agent" | "rule";
                id: string;
            };
            cookie?: never;
        };
        /**
         * Read asset versions and live content
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        get: operations["getEvolutionAssetVersions"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/assets/{kind}/{id}/rollback": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                kind: "agent" | "rule";
                id: string;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Manually restore an asset version
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        post: operations["rollbackEvolutionAsset"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/evolution/samples": {
        parameters: {
            query: {
                projectId: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * List project regression samples
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        get: operations["listEvolutionSamples"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{id}/feedback": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Record run feedback
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        post: operations["createEvolutionFeedback"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{id}/pin-sample": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Pin a successful run as a regression sample
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        post: operations["pinEvolutionSample"];
        /**
         * Remove a pinned regression sample
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        delete: operations["unpinEvolutionSample"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{id}/asset-pins": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        /**
         * Read asset hashes recorded at run start
         * @description See docs/api/evolution.md for access, first-release replay restrictions and deployment requirements.
         */
        get: operations["getRunAssetPins"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{id}/wait": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        /**
         * Wait for a LOOP result or human action
         * @description Reads the current status of one LOOP. Returns as soon as it is succeeded,
         *     failed, cancelled, waiting or paused. If the wait window expires first,
         *     the current status is returned with timedOut=true.
         */
        get: operations["waitForRun"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{id}/control": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        /**
         * Read run mode and valid next actions
         * @description Requires project membership. Separates execution progress, verification results and explicit delivery acceptance. Returns mode (sop or workspace), status, waitingReason, allowedActions and acceptance evidence. Workspaces and historical role-group records allow no LOOP actions.
         */
        get: operations["getRunControl"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/health": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Check service health */
        get: operations["getHealth"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/assistant/chat": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Ask the Studio AI assistant or generate platform resource drafts
         * @description Uses the signed-in user's credential for the selected CLI. The model can
         *     request bounded source lookups and project HTTP MCP calls (`mcpCalls`).
         *     The CLI itself cannot call MCP, modify the source snapshot, push, or
         *     deploy. The server invokes TAPD/Gongfeng-style HTTP MCP that the user
         *     can already see in the current project, using the user's credentials,
         *     and redacts secrets from results. Drafts may use any public MCP write
         *     tool (agents, workflows including script nodes, sandboxes, Dockerfiles,
         *     schedule jobs, publish, start run, and so on) plus assistant_tasks_save.
         *     The browser applies those drafts with a separate MCP tools/call after
         *     the user confirms. Assistant scheduled prompts are saved with
         *     PUT /api/assistant/tasks and are isolated per project. Send
         *     `Accept: text/event-stream` to receive thought events and a final
         *     result event; otherwise the response is a single JSON object.
         */
        post: operations["chatAssistant"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/assistant/models": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List models available to the Studio assistant */
        get: operations["listAssistantModels"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/assistant/sessions": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * List personal conversations and authorized shared LOOP discussions
         * @description Conversations persist in MySQL `assistant_sessions`. Personal conversations belong to the caller; shared LOOP conversations belong to a run and require project access. LOOP designer conversations are listed only with `surface=sop-designer`.
         */
        get: operations["listAssistantSessions"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/assistant/sessions/{id}/read": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Record the reply the caller has seen in a conversation
         * @description Clears the conversation's unread mark for the caller on every device. Only the conversation's latest reply is recorded; an older generationId changes nothing and returns recorded=false. Stored in MySQL `assistant_session_reads`.
         */
        post: operations["markAssistantSessionRead"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{id}/conversation": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        /**
         * Open the shared conversation for one LOOP run
         * @description Requires project access. Every authorized member receives the same session, including user authorId/authorName and role speakerAgentId/speakerName. First open preserves existing run discussions. Model/tool calls use the caller's own credentials.
         */
        get: operations["getRunConversation"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/assistant/sessions/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        /** Load one assistant conversation */
        get: operations["getAssistantSession"];
        /**
         * Update one assistant conversation
         * @description Persists draft execution receipts. Shared sessions require the last updatedAt, preserve existing message bodies and attribution, and reject edits during generation. Stored in MySQL `assistant_sessions`.
         */
        put: operations["putAssistantSession"];
        post?: never;
        /**
         * Delete one assistant conversation
         * @description Also removes the matching CodeBuddy CLI transcript under the user's private HOME.
         */
        delete: operations["deleteAssistantSession"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/assistant/sessions/{id}/title": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        get?: never;
        /**
         * Rename a conversation, including during generation
         * @description Available to the owner of a private conversation and authorized members of a project conversation. Shared flow-run conversations keep their assigned titles.
         */
        put: operations["renameAssistantSession"];
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/assistant/sessions/{id}/sandbox": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        get?: never;
        /**
         * Select the Docker sandbox of an ordinary conversation
         * @description The conversation owner must have project edit access. Select a project-owned or shared Docker sandbox; empty lets Main Bot choose when it opens the workspace, falling back to the platform generic-docker sandbox; never a host shell. A non-empty selection overrides Main Bot's choice. Generation in progress or a bound workspace returns 409. Existing workspace snapshots are immutable.
         */
        put: operations["setAssistantSessionSandbox"];
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/assistant/sessions/{id}/fork": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Edit a user message and create a conversation branch
         * @description Preserves the original conversation and all previously executed changes. Shared LOOP branches remain visible to project members. Inherited drafts are read-only history. Stop an active generation before branching.
         */
        post: operations["forkAssistantSession"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/assistant/tasks": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * List the current user's assistant scheduled prompts
         * @description These tasks make the Studio assistant run a user-written prompt on an
         *     interval, scoped to one Studio project. They persist in MySQL
         *     `assistant_tasks` and are not TAPD/Gongfeng LOOP schedule jobs. Each run
         *     starts a fresh session on the selected CLI.
         *     During execution the server may invoke that project's HTTP MCP servers
         *     (for example TAPD) on the model's `mcpCalls`.
         */
        get: operations["listAssistantTasks"];
        /** Create or update an assistant scheduled prompt */
        put: operations["saveAssistantTask"];
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/assistant/tasks/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        post?: never;
        /** Delete an assistant scheduled prompt */
        delete: operations["deleteAssistantTask"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/assistant/tasks/{id}/run": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** Run an assistant scheduled prompt immediately */
        post: operations["runAssistantTask"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/capabilities": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List public REST and MCP operations */
        get: operations["getCapabilities"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/openapi.yaml": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Read this OpenAPI 3.1 contract */
        get: operations["getOpenAPI"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/auth/photo/{spec}/{username}": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Fetch a user avatar from the configured SSO photo service */
        get: operations["getEmployeePhoto"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/auth/tokens": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List tokens owned by the logged-in user */
        get: operations["listPersonalTokens"];
        put?: never;
        /** Create a personal REST API and MCP token */
        post: operations["createPersonalToken"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/auth/tokens/{tokenId}": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        post?: never;
        /** Revoke one token owned by the logged-in user */
        delete: operations["revokePersonalToken"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/bootstrap": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Load the complete Studio bootstrap catalog */
        get: operations["getBootstrap"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/users": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List users with credential values redacted */
        get: operations["listUsers"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/users/{id}/credentials": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        /**
         * Update model credentials for the current authenticated user
         * @description Git access tokens are managed through /api/users/{id}/git-http-credentials.
         */
        put: operations["updateOwnCredentials"];
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/platform/accounts": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List accounts for platform administrators */
        get: operations["listPlatformAccounts"];
        put?: never;
        /**
         * Create a password account
         * @description Platform administrators only. Browser requests must be same-origin; API tokens are accepted. The account joins the welcome project.
         */
        post: operations["createPlatformAccount"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/platform/accounts/{id}/password": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        /**
         * Set a new password for a password account
         * @description Platform administrators only. Accounts that sign in through GitHub or a gateway are refused with 400, so this never adds a password login to them.
         */
        put: operations["resetPlatformAccountPassword"];
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/platform/codebuddy-key": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Show the shared CodeBuddy API Key settings
         * @description Platform administrators only. The key itself is never returned.
         */
        get: operations["getPlatformCodeBuddyKey"];
        /**
         * Share a CodeBuddy API Key with users who have none
         * @description Platform administrators only; browser requests must be same-origin. Users without their own key chat and run LOOPs on this key, limited to models (the first is the default). It replaces the AGENTFLOW_ASSISTANT_SPONSOR_LOGIN account while configured.
         */
        put: operations["savePlatformCodeBuddyKey"];
        post?: never;
        /** Stop sharing the CodeBuddy API Key */
        delete: operations["clearPlatformCodeBuddyKey"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/platform/git-ssh-hosts": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List Git SSH host keys registered by platform administrators */
        get: operations["listPlatformGitSSHHosts"];
        put?: never;
        /**
         * Register a verified Git SSH host for the whole platform
         * @description Platform administrators only. Browser requests must be same-origin.
         */
        post: operations["createPlatformGitSSHHost"];
        /**
         * Remove a Git SSH host registration by its stored hostname
         * @description Platform administrators can remove a record marked invalid in the list by supplying its stored hostname and revision. Browser requests must be same-origin.
         */
        delete: operations["deleteStoredPlatformGitSSHHost"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/platform/git-ssh-hosts/preview": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Read SHA256 fingerprints for proposed Git SSH host keys
         * @description Platform administrators can preview supplied keys or read a single key presented by an SSH host. Preview leaves the registry unchanged. Verify the fingerprint with the Git provider before saving the returned public key.
         */
        post: operations["previewPlatformGitSSHHost"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/platform/git-ssh-hosts/{host}": {
        parameters: {
            query?: never;
            header: {
                /** @description Quote the revision returned when the registration was read or saved. */
                "If-Match": string;
            };
            path: {
                /** @example git.example.org:2222 */
                host: string;
            };
            cookie?: never;
        };
        get?: never;
        /**
         * Replace the keys of a registered Git SSH host
         * @description Platform administrators only. Browser requests must be same-origin.
         */
        put: operations["updatePlatformGitSSHHost"];
        post?: never;
        /**
         * Remove a platform Git SSH host registration
         * @description Platform administrators only. Browser requests must be same-origin.
         */
        delete: operations["deletePlatformGitSSHHost"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/git-https-hosts": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List authorized HTTPS Git instances for the signed-in user */
        get: operations["listGitHTTPSHostChoices"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/git-http-hosts": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List explicitly authorized plaintext Git instances for the signed-in user */
        get: operations["listGitHTTPHostChoices"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/platform/git-http-hosts": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List plaintext Git host authorizations */
        get: operations["listPlatformGitHTTPHosts"];
        put?: never;
        /** Authorize a plaintext Git host and port */
        post: operations["createPlatformGitHTTPHost"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/platform/git-http-hosts/{host}": {
        parameters: {
            query?: never;
            header: {
                /** @description Quote the revision returned when the authorization was read or saved. */
                "If-Match": string;
            };
            path: {
                /** @example git.example.org:8080 */
                host: string;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        post?: never;
        /** Revoke authorization for a plaintext Git host */
        delete: operations["deletePlatformGitHTTPHost"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/platform/git-https-hosts": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List Git HTTPS host authorizations */
        get: operations["listPlatformGitHTTPSHosts"];
        put?: never;
        /** Authorize a Git HTTPS host and its confirmed addresses */
        post: operations["createPlatformGitHTTPSHost"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/platform/git-https-hosts/preview": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** Review assigned or resolved IP addresses for a Git HTTPS host */
        post: operations["previewPlatformGitHTTPSHost"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/platform/git-https-hosts/{host}": {
        parameters: {
            query?: never;
            header: {
                /** @description Quote the revision returned when the authorization was read or saved. */
                "If-Match": string;
            };
            path: {
                /** @example gitlab.example.org:8443 */
                host: string;
            };
            cookie?: never;
        };
        get?: never;
        /** Update the provider and approved addresses of a Git HTTPS host */
        put: operations["updatePlatformGitHTTPSHost"];
        post?: never;
        /** Revoke a platform Git HTTPS host authorization */
        delete: operations["deletePlatformGitHTTPSHost"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/business-domains": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["listBusinessDomains"];
        /** @description Platform admins create and enable/disable domains and assign managers. Domain managers may edit names, descriptions and viewers. Duplicate names or concurrent updates return 409. */
        put: operations["saveBusinessDomain"];
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/business-domain-report": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** @description Aggregate only. Queries always resolve current project attribution; historical runs follow the current domain. All means the caller's authorized reporting scope. Unclassified projects are visible to their owners and platform admins. */
        get: operations["getBusinessDomainReport"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/projects/{projectId}/business-domain": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                projectId: string;
            };
            cookie?: never;
        };
        get?: never;
        /** @description Owners can assign an unclassified project. Platform admins can transfer or clear an assignment. Target must be active. Compare-and-swap protects against concurrent reassignment. */
        put: operations["assignProjectBusinessDomain"];
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/projects/{projectId}/business-domain/history": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                projectId: string;
            };
            cookie?: never;
        };
        get: operations["getProjectBusinessDomainHistory"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/projects": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["listProjects"];
        /** @description When replacing members of an existing project, send membersVersion from the last project read. Omit members to preserve the current roster. */
        put: operations["upsertProject"];
        post: operations["createProject"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/projects/{projectId}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                projectId: string;
            };
            cookie?: never;
        };
        get: operations["getProject"];
        put?: never;
        post?: never;
        /** @description Delete (archive) a project; owner or platform admin. The project leaves project lists and syncs, its requirements, runs and settings are kept and the id stays taken. 409 while it has unfinished runs or enabled schedule jobs. */
        delete: operations["deleteProject"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/projects/{projectId}/restore": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                projectId: string;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** @description Restore a deleted project; owner or platform admin. */
        post: operations["restoreProject"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/projects/{projectId}/join-requests": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                projectId: string;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** @description Ask to join a project. One pending request per user and project; owners, members and open projects (no owner and no members) are refused. */
        post: operations["createProjectJoinRequest"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/project-join-requests": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** @description The caller's own requests plus every request of projects the caller owns or maintains (platform admins see all), newest first. */
        get: operations["listProjectJoinRequests"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/project-join-requests/{requestId}/approve": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                requestId: number;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** @description Approve a pending request and add the applicant as a member; project owner, maintainer or platform admin. Archived projects cannot be reviewed. */
        post: operations["approveProjectJoinRequest"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/project-join-requests/{requestId}/reject": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                requestId: number;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** @description Reject a pending request; project owner, maintainer or platform admin. */
        post: operations["rejectProjectJoinRequest"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/project-join-requests/{requestId}/withdraw": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                requestId: number;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** @description Withdraw the caller's own pending request. */
        post: operations["withdrawProjectJoinRequest"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/repositories": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["listRepositories"];
        put: operations["upsertRepository"];
        post: operations["createRepository"];
        delete: operations["deleteRepository"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/repositories/{repositoryId}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                repositoryId: string;
            };
            cookie?: never;
        };
        get: operations["getRepository"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/issues": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["listIssues"];
        put: operations["upsertIssue"];
        post: operations["createIssue"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/issues/import-tapd": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Import one TAPD story, bug or task from a pasted link
         * @description Imports the work item as-is. Clarification is optional and never started automatically; the item can be dispatched right away.
         */
        post: operations["importTAPDIssue"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/issues/{issueId}/resync-tapd": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Re-sync one TAPD-sourced issue from TAPD
         * @description Pulls the linked TAPD story/bug/task again and refreshes the local issue content (title/description/status/priority). Local assignee, clarification state, base branch and repository bindings are preserved. Only issues with source=tapd are accepted.
         */
        post: operations["resyncTAPDIssue"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/issues/{issueId}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        get: operations["getIssue"];
        put?: never;
        post?: never;
        /**
         * Delete a local requirement
         * @description Deletes the issue, clarification, comments and failed/cancelled tasks, runs, logs, artifacts, previews and execution environments. Successful or active executions prevent deletion. The external tracker record is retained and sync may import the issue again.
         */
        delete: operations["deleteIssue"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/issues/{issueId}/comments": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["createIssueComment"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/issues/{issueId}/runs": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        get: operations["listIssueRuns"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/issues/{issueId}/clarify-models": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        /** @description List model choices for the issue assignee or project owner who runs the clarification. Requires project write access. */
        get: operations["listIssueClarificationModels"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/issues/{issueId}/chat-clarify": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        /** @description Attach to an in-flight server-side clarification job and replay thought events over SSE. */
        get: operations["attachIssueClarify"];
        put?: never;
        /** @description Starts a server-side clarification job that keeps running after the client disconnects. Returns JSON normally, or an SSE stream when Accept is text/event-stream. */
        post: operations["chatClarifyIssue"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/issues/{issueId}/chat-clarify/cancel": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** @description Cancel one issue's in-flight server-side clarification job. */
        post: operations["cancelIssueClarify"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/issues/{issueId}/clarification": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** @description Persists one work item's multi-turn clarification. When ready, appends the summary to its linked Gongfeng Issue or TAPD story as a comment without starting its LOOP. */
        post: operations["saveIssueClarification"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/issues/{issueId}/reopen": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["reopenIssue"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/issues/{issueId}/dispatch": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["dispatchIssue"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/chat-clarify": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** @description Clarify an unsaved issue; supports JSON or SSE based on Accept. */
        post: operations["chatClarifyDraft"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/chat-clarify/cancel": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["cancelChatClarification"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/tasks": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["listTasks"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/tasks/{taskId}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                taskId: string;
            };
            cookie?: never;
        };
        get: operations["getTask"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/agents": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["listAgents"];
        put: operations["upsertAgent"];
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/agents/{agentId}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                agentId: components["parameters"]["AgentId"];
            };
            cookie?: never;
        };
        get: operations["getAgent"];
        put?: never;
        post?: never;
        /** Delete an Agent definition that is not shared and not referenced by any workflow */
        delete: operations["deleteAgent"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/agents/{agentId}/revisions": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                agentId: components["parameters"]["AgentId"];
            };
            cookie?: never;
        };
        get: operations["listAgentRevisions"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/agents/{agentId}/revisions/{revisionId}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                agentId: components["parameters"]["AgentId"];
                revisionId: components["parameters"]["RevisionId"];
            };
            cookie?: never;
        };
        get: operations["getAgentRevision"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/agents/{agentId}/revisions/{revisionId}/restore": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                agentId: components["parameters"]["AgentId"];
                revisionId: components["parameters"]["RevisionId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["restoreAgentRevision"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/rules": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["listRules"];
        put: operations["upsertRule"];
        post?: never;
        /** Delete a Rule that is not shared and not referenced by any agent */
        delete: operations["deleteRule"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/skills": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["listSkills"];
        put: operations["upsertSkill"];
        post?: never;
        /** Delete a Skill that is not shared and not referenced by any agent */
        delete: operations["deleteSkill"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/skillhub/skills": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Search public SkillHub skills through the platform proxy
         * @description Only whitelisted query parameters are forwarded. SkillHub failures map to 429 (rate limited), 502 (unavailable) or 504 (timeout).
         */
        get: operations["listSkillhubSkills"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/skillhub/categories": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Active SkillHub top-level categories, cached for 10 minutes */
        get: operations["listSkillhubCategories"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/skillhub/skills/{slug}": {
        parameters: {
            query?: {
                /** @description SkillHub publisher handle; slugs are only unique within a namespace */
                namespace?: components["parameters"]["SkillhubNamespace"];
            };
            header?: never;
            path: {
                slug: components["parameters"]["SkillhubSlug"];
            };
            cookie?: never;
        };
        get: operations["getSkillhubSkill"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/skillhub/skills/{slug}/versions": {
        parameters: {
            query?: {
                /** @description SkillHub publisher handle; slugs are only unique within a namespace */
                namespace?: components["parameters"]["SkillhubNamespace"];
            };
            header?: never;
            path: {
                slug: components["parameters"]["SkillhubSlug"];
            };
            cookie?: never;
        };
        get: operations["listSkillhubSkillVersions"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/skillhub/skills/{slug}/files": {
        parameters: {
            query?: {
                /** @description SkillHub publisher handle; slugs are only unique within a namespace */
                namespace?: components["parameters"]["SkillhubNamespace"];
                /** @description Defaults to the latest version */
                version?: components["parameters"]["SkillhubVersion"];
            };
            header?: never;
            path: {
                slug: components["parameters"]["SkillhubSlug"];
            };
            cookie?: never;
        };
        get: operations["listSkillhubSkillFiles"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/skillhub/skills/{slug}/file": {
        parameters: {
            query: {
                /** @description SkillHub publisher handle; slugs are only unique within a namespace */
                namespace?: components["parameters"]["SkillhubNamespace"];
                /** @description Defaults to the latest version */
                version?: components["parameters"]["SkillhubVersion"];
                path: string;
            };
            header?: never;
            path: {
                slug: components["parameters"]["SkillhubSlug"];
            };
            cookie?: never;
        };
        /**
         * Text preview of one package file
         * @description The server follows the signed download redirect itself; signed storage URLs are never returned. Files over 1MB or non UTF-8 content return previewable=false.
         */
        get: operations["previewSkillhubSkillFile"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/skillhub/skills/{slug}/evaluation": {
        parameters: {
            query?: {
                /** @description SkillHub publisher handle; slugs are only unique within a namespace */
                namespace?: components["parameters"]["SkillhubNamespace"];
            };
            header?: never;
            path: {
                slug: components["parameters"]["SkillhubSlug"];
            };
            cookie?: never;
        };
        get: operations["getSkillhubSkillEvaluation"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/skillhub/install": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Download a SkillHub package and store it as a project skill
         * @description Files and the skill row are written in one transaction; any failure leaves no partial skill. The new skill records source {provider, namespace, slug, version, homepage, installedAt, updatedAt} and its files are read-only.
         */
        post: operations["installSkillhubSkill"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/skillhub/update": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Replace a SkillHub-sourced skill's files with another version
         * @description Keeps id, name, description, sharing and agent bindings; a failure leaves the existing files untouched.
         */
        post: operations["updateSkillhubSkill"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/knowledge/connectors": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * List the current user's personal knowledge connectors
         * @description Returns user-owned personal knowledge connectors (Obsidian, Notion, SiYuan, Feishu, WeKnora, MCP) with secrets redacted.
         */
        get: operations["listKnowledgeConnectors"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/mcp-servers": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["listMcpServers"];
        put: operations["upsertMcpServer"];
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/mcp-servers/import": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["importMcpServers"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/mcp-servers/{id}/files": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["uploadMcpFiles"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/mcp-servers/{id}/files/{path}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
                path: string;
            };
            cookie?: never;
        };
        get: operations["downloadMcpFile"];
        put?: never;
        post?: never;
        delete: operations["deleteMcpFile"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/executors": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** @description Returns the read-only built-in CLI catalog. Executors are not user-configurable. */
        get: operations["listExecutors"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/executor-models": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** @description Returns, per built-in CLI, the selectable model IDs, the default model and the reasoning-effort levels. An Agent's model should be one of these IDs. `configured` reports whether a LOOP run can use the CLI for the caller, and `personal` whether the caller saved their own key for it. */
        get: operations["listExecutorModels"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/sandboxes": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["listSandboxProfiles"];
        put: operations["upsertSandboxProfile"];
        post?: never;
        /** Delete a sandbox profile that is not shared and not referenced by any workflow */
        delete: operations["deleteSandbox"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/workflows": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["listWorkflows"];
        put: operations["upsertWorkflow"];
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/workflows/{workflowId}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                workflowId: components["parameters"]["WorkflowId"];
            };
            cookie?: never;
        };
        get: operations["getWorkflow"];
        put?: never;
        post?: never;
        delete: operations["deleteWorkflow"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/workflows/{workflowId}/revisions": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                workflowId: components["parameters"]["WorkflowId"];
            };
            cookie?: never;
        };
        get: operations["listWorkflowRevisions"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/workflows/{workflowId}/revisions/{revisionId}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                workflowId: components["parameters"]["WorkflowId"];
                revisionId: components["parameters"]["RevisionId"];
            };
            cookie?: never;
        };
        get: operations["getWorkflowRevision"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/workflows/{workflowId}/revisions/{revisionId}/restore": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                workflowId: components["parameters"]["WorkflowId"];
                revisionId: components["parameters"]["RevisionId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["restoreWorkflowRevision"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/workflows/{workflowId}/publish": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                workflowId: components["parameters"]["WorkflowId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["publishWorkflow"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/workflows/{workflowId}/clone": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                workflowId: components["parameters"]["WorkflowId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["cloneWorkflow"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/workflow-metrics": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["listWorkflowMetrics"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/analytics": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["getAnalytics"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/observability/spec": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["getObservabilitySpec"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["listRuns"];
        put?: never;
        post: operations["startRun"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get: operations["getRun"];
        put?: never;
        post?: never;
        delete: operations["deleteRun"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/preview/download": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        /** @description Download the archived static build as a ZIP with original files and relative paths. Available after workspace cleanup and until preview expiry; does not require a preview session. Supports HTTP Range requests. */
        get: operations["downloadRunPreview"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/telemetry": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get: operations["listRunTelemetry"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/logs": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get: operations["listRunLogs"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/logs.txt": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get: operations["downloadRunLogs"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/workspace/terminal": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Open, poll, type into, resize or close a workspace PTY
         * @description Requires project write membership and an active human editor lease. Shells run on the workspace owner with a sanitized environment; a disconnected client is reclaimed after 15 seconds. Terminal data is transient and output is base64 encoded.
         */
        post: operations["controlRunWorkspaceTerminal"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/workspace": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        /** Inspect availability and Git changes for the read-only Run workspace */
        get: operations["getRunWorkspace"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/workspace/restore": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        /** Inspect background workspace restoration independently of LOOP execution */
        get: operations["getRunWorkspaceRestoreStatus"];
        put?: never;
        post: operations["restoreRunWorkspace"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/workspace/tree": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        /** List safe, non-sensitive files in a Run workspace */
        get: operations["listRunWorkspaceTree"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/workspace/file": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        /** Preview one text file from a Run workspace */
        get: operations["getRunWorkspaceFile"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/workspace/diff": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        /** Read the working-tree diff against HEAD */
        get: operations["getRunWorkspaceDiff"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/workspace/search": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        /** Search text content in safe, bounded workspace files */
        get: operations["searchRunWorkspace"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/stream": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get: operations["streamRun"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/artifacts/{artifactId}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
                artifactId: components["parameters"]["ArtifactId"];
            };
            cookie?: never;
        };
        get: operations["getRunArtifact"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/approve": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["approveRunNode"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/pass": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Pass a failed script node
         * @description Marks a failed script or command node as succeeded and continues downstream without re-executing it. Agent nodes must use retry with optional human context instead.
         */
        post: operations["passFailedRunNode"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/reject": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["rejectRunNode"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/retry": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** @description With Prefer respond-async, a reclaimed workspace returns 202 workspaceRestore while restoring. Poll GET /api/runs/{runId}/workspace/restore, then repeat the decision when ready. Only 200 confirms the retry started. */
        post: operations["retryRunNode"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/decline-retry": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["declineRunRetry"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/cancel": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["cancelRun"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/pause": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["pauseRun"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/resume": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** @description Prefer respond-async separates background workspace restoration from resuming execution, using the same polling flow as retry. */
        post: operations["resumePausedRun"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/refresh-sop": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["refreshPausedRunSOP"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/eval": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get: operations["getRunEval"];
        put?: never;
        /** @description Evaluates a finished run using the requesting account's personal CLI credentials. */
        post: operations["startRunEval"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/evals": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get: operations["listRunEvals"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/eval/stream": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get: operations["streamRunEval"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/runs/{runId}/eval/apply": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["applyRunEval"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/sync/config": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["getSyncConfig"];
        put: operations["updateSyncConfig"];
        post: operations["createSyncConfig"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/sync/now": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["startSync"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/sync/logs": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["listSyncLogs"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/sync/status": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["getSyncStatus"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/sync/create": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        post: operations["createExternalIssue"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/notification-bots": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List configured project notification Bots and bound chats */
        get: operations["listNotificationBots"];
        put?: never;
        /**
         * Create a notification Bot (WeCom, Feishu or DingTalk)
         * @description `channel` is `wecom` (default for clients that omit it), `feishu` or
         *     `dingtalk`. New Bots default to `writeApproval=readonly`; Feishu and
         *     DingTalk accept only `readonly`. Feishu and DingTalk credentials are
         *     verified before anything is stored. DingTalk requires `tenantKey`
         *     (the enterprise CorpId): the first private message from that
         *     enterprise locks it, another enterprise moves the Bot to
         *     `tenantState=conflict`. Secrets are sealed with
         *     AGENTFLOW_CREDENTIAL_KEYS.
         */
        post: operations["createNotificationBot"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/notification-bots/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        /**
         * Update a notification Bot
         * @description Channel, project and (for Feishu) the App ID are immutable. Send the
         *     `configVersion` read from the Bot; a concurrent change returns
         *     `409 config_changed`.
         */
        put: operations["updateNotificationBot"];
        post?: never;
        /**
         * Delete a notification Bot
         * @description Cancels unsent work, moves in-flight sends to `reply_unknown` /
         *     `send_unknown`, and revokes the configuration's chat bindings.
         */
        delete: operations["deleteNotificationBot"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/notification-bots/{id}/interactions": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Inspect Bot connection and recent chat interactions */
        get: operations["inspectBotInteractions"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/notification-bots/{id}/tenant": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Read the enterprise confirmation state of a Feishu Bot
         * @description Returns `tenantState` (`awaiting_confirmation`, `locked`, `conflict`),
         *     the candidate observed on the first trusted event, `configVersion`,
         *     and the platform's enterprise query (`queried`) or `queryError`.
         */
        get: operations["getNotificationBotTenant"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/notification-bots/{id}/tenant/confirm": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** Lock the candidate enterprise scope, or restart discovery */
        post: operations["confirmNotificationBotTenant"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/bot-interactions/pending": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * List a project's chat replies awaiting manual review
         * @description Includes records of deleted Bots for project managers.
         */
        get: operations["listPendingBotInteractions"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/bot-interactions/{interactionId}/confirm": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** Mark a reply_unknown reply as received */
        post: operations["confirmBotInteraction"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/bot-interactions/{interactionId}/resend": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Send a saved reply again as a new delivery generation
         * @description Accepts `reply_unknown` or `reply_failed`; the recipient may receive a duplicate.
         */
        post: operations["resendBotInteraction"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/bot-interactions/{interactionId}/push-resend": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Send an expired DingTalk reply as a proactive private message
         * @description Accepts `reply_failed` with `terminalReason=route_expired` on a DingTalk Bot. The original sender must still be bound to the same platform user, keep project permission and have passed a trial proactive send. The saved reply is sent again as a new generation with a new key.
         */
        post: operations["pushResendBotInteraction"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/notification-bots/{id}/targets/verify": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Send a trial proactive message to a bound member (Feishu, DingTalk)
         * @description Records `targetVerifiedAt` on the member's binding when the platform confirms delivery. Does not change the notification recipient.
         */
        post: operations["verifyBotPushTarget"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/notification-bots/{id}/sessions": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * List selectable notification targets
         * @description WeCom lists chats from wecom-cli. Feishu and DingTalk list members bound in a private chat with this Bot (after the enterprise is confirmed); `verifiedAt` marks a successful trial send.
         */
        get: operations["listNotificationBotSessions"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/notification-bots/{id}/test": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Send a test notification to the saved target
         * @description For Feishu and DingTalk this repeats the trial send and refreshes the target verification.
         */
        post: operations["testNotificationBot"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/notification-deliveries": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * List notification deliveries of a project
         * @description Content is never returned. `contentSource=purged` marks deliveries whose rendered text was removed by the retention cleanup; they cannot be retried.
         */
        get: operations["listNotificationDeliveries"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/notification-deliveries/{deliveryId}/retry": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Send a failed, unauthorized, unavailable-target or send_unknown delivery again
         * @description Starts a new delivery generation with a new send key. Deliveries with invalid or purged content are refused.
         */
        post: operations["retryNotificationDelivery"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/notification-deliveries/{deliveryId}/confirm": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** Mark a send_unknown notification as received */
        post: operations["confirmNotificationDelivery"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/bot-drafts/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Read a Bot write draft awaiting confirmation
         * @description Only the platform user bound to the chat sender can read it; other users get 404. Status is `pending`, `executing`, `executed`, `failed`, `needs_review`, `expired` or `cancelled`. Pending drafts list `newIssues` (index, title, workflowId) and the selectable `workflows` of the project.
         */
        get: operations["getBotDraft"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/bot-drafts/{id}/confirm": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Confirm and execute a Bot write draft
         * @description Re-checks the Bot (enabled, chat on, confirm mode), the sender binding, project permission, expiry and the frozen parameters, then moves the draft from `pending` to `executing` once. Any other state returns the current draft without executing. `choices` set the LOOP of new requirements (only LOOPs listed in the draft's `workflows`) and whether to start it after creation; results report `已启动` or `未启动`.
         */
        post: operations["confirmBotDraft"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/bot-drafts/{id}/cancel": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** Cancel a pending WeCom Bot write draft */
        post: operations["cancelBotDraft"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/bot-bindings": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List the logged-in user's chat identity bindings (WeCom, Feishu) */
        get: operations["listBotUserBindings"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/bot-bindings/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        post?: never;
        /** Revoke the logged-in user's chat identity binding */
        delete: operations["revokeBotUserBinding"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/bot-bindings/claim": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** Nominate the logged-in account; the original chat sender must confirm */
        post: operations["claimBotUserBinding"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/bot-bindings/status": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** Read identity challenge status without logging its token in the URL */
        post: operations["botUserBindingStatus"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/notification-preview": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** Preview a notification using sample context without sending or calling AI */
        post: operations["previewNotification"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/schedule-jobs": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get: operations["listScheduleJobs"];
        put: operations["upsertScheduleJob"];
        post: operations["createScheduleJob"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/schedule-jobs/{jobId}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                jobId: components["parameters"]["JobId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        post?: never;
        delete: operations["deleteScheduleJob"];
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/schedule-jobs/{jobId}/run": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                jobId: components["parameters"]["JobId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * @description Starts the job on the server and returns 202 with lastStatus=running.
         *     Closing the client does not cancel the run. Poll GET /api/schedule-jobs
         *     until lastStatus is success, failed, or waiting.
         */
        post: operations["runScheduleJob"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/schedule-jobs/{jobId}/enabled": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                jobId: components["parameters"]["JobId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * @description Starts or stops the job's schedule. Only `enabled` changes: the prompt,
         *     key binding (runAsUserId) and session mode stay as saved, and a run in
         *     progress finishes either way. Requires write access to the job's project.
         */
        post: operations["setScheduleJobEnabled"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/schedule-job-executions": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** @description Execution history of the schedule jobs the caller may read, newest first. */
        get: operations["listScheduleJobExecutions"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/schedule-job-executions/dashboard": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * @description One page of a project's execution dashboard, filtered, counted and paged on the server.
         *     `total` counts the executions matching the filters. `overview` follows the job filter
         *     only and compares the last 7×24 hours (the current hour included) with the 7×24 hours
         *     before, counted by the hour an execution started. Finished executions come from hourly
         *     statistics kept 30 days, independent of the 200 executions a job keeps; running ones
         *     are counted from the history. `records` and `recentFailed` cover the whole project.
         */
        get: operations["scheduleJobExecutionDashboard"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/shared-schedule-tasks": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** List latest published shared AI task versions */
        get: operations["listSharedScheduleTasks"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/shared-schedule-tasks/{id}/versions": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        /** List immutable versions in descending order */
        get: operations["listSharedScheduleVersions"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/api/schedule-jobs/{id}/publish": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Publish a credential-free version from an independent AI task
         * @description Requires source project write access. Trigger configs and subscriptions cannot be republished. Publishing never changes existing subscriptions.
         */
        post: operations["publishSharedScheduleVersion"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
}
export type webhooks = Record<string, never>;
export interface components {
    schemas: {
        NotificationBotInput: {
            projectId?: string;
            name: string;
            /** @enum {string} */
            channel?: "wecom" | "feishu" | "dingtalk";
            /** @description WeCom Bot ID, Feishu App ID or DingTalk Client ID */
            botId: string;
            /** @description Empty keeps the stored secret */
            secret?: string;
            enabled?: boolean;
            interactionEnabled?: boolean;
            model?: string;
            /**
             * @description auto is WeCom only
             * @enum {string}
             */
            writeApproval?: "readonly" | "auto";
            /** @description WeCom notification target */
            targetId?: string;
            /** @description Expected version for updates */
            configVersion?: number;
            /** @description DingTalk enterprise CorpId; required on create, changeable until the enterprise is locked */
            tenantKey?: string;
        };
        BotManualAction: {
            /** @description Client-generated key; a repeated key returns the same result */
            actionKey: string;
            reason?: string;
        };
        AssistantDefaults: {
            /** @description A configured personal executor. */
            executor?: string;
            /** @description Concrete model ID on the executor. */
            model?: string;
            /** @description The selected model's reasoning effort. */
            effort?: string;
            /**
             * @description Initial confirmation mode for new conversations.
             * @enum {string}
             */
            approval?: "confirm" | "assisted" | "auto";
        };
        OpenObject: {
            [key: string]: unknown;
        };
        RuleAsset: {
            id: string;
            name: string;
            /** @description Owning project */
            projectId?: string;
            /** @description Visible to every project */
            shared?: boolean;
            description?: string;
            /** @description Rule text injected into bound roles */
            content: string;
            priority?: number;
            /** @description Apply to every node of the workflows in workflowIds */
            global?: boolean;
            workflowIds?: string[];
        } & {
            [key: string]: unknown;
        };
        SkillAsset: {
            id: string;
            name: string;
            projectId?: string;
            shared?: boolean;
            description?: string;
            /** @description SKILL.md body */
            content: string;
            /** @description Extra text files keyed by relative path */
            files?: {
                [key: string]: string;
            };
        } & {
            [key: string]: unknown;
        };
        MCPServerAsset: {
            id: string;
            name: string;
            projectId?: string;
            /** @enum {string} */
            scope?: "project" | "personal";
            description?: string;
            /** @enum {string} */
            transport: "stdio" | "http";
            /** @description stdio executable */
            command?: string;
            args?: string[];
            /** @description http endpoint */
            url?: string;
            environment?: {
                [key: string]: string;
            };
            headers?: {
                [key: string]: string;
            };
            installScript?: string;
            workingDirectory?: string;
            pathEntries?: string[];
            /** @enum {string} */
            authType?: "" | "github-token";
            timeoutSec?: number;
        } & {
            [key: string]: unknown;
        };
        /** @description Execution environment for LOOP runs and conversation workspaces; the built-in shared generic-docker profile is the default. driver=native runs on whichever execution machine, cloud runner or platform host executes the work, with that machine's own toolchains; its repositories are shared clones of that machine's repository cache. A stored local profile reads as native. */
        SandboxProfile: {
            id: string;
            name: string;
            /** @description Free-form notes shown in the sandbox catalog; not sent to execution machines */
            description?: string;
            /** @description Tool and version hints used when an Agent chooses a sandbox */
            toolchain?: string;
            /** @description Owning project (required) */
            projectId: string;
            /** @description Visible to every project */
            shared?: boolean;
            /** @enum {string} */
            driver: "native" | "docker";
            /** @description driver=docker (required): the image recipe, stored with the sandbox. Ignored for other drivers. */
            dockerfile?: {
                /** @description Dockerfile text */
                content: string;
                /** @description Build-context files keyed by relative path */
                files?: {
                    [key: string]: string;
                };
            };
            /** @description driver=docker only */
            readOnlyRootFS?: boolean;
            /**
             * @description Docker only. Requests privileged workspace containers on an execution host that allows them.
             * @default false
             */
            privileged: boolean;
            /**
             * Format: int64
             * @description Docker CPU limit in millicores. 1000 is one CPU, 0 or omitted inherits machine settings, and the minimum configured limit is 10.
             */
            cpuMillicores?: number;
            /**
             * Format: int64
             * @description Docker memory limit in MiB. 0 or omitted inherits machine settings, and the minimum configured limit is 6.
             */
            memoryMiB?: number;
            /**
             * Format: int64
             * @description Docker writable layer limit in MiB. 0 or omitted inherits machine settings. Skipped if the Docker storage backend lacks quota support.
             */
            storageMiB?: number;
            /** @description Variables added to every command; a native sandbox keeps the execution machine's PATH unless this sets one */
            environment?: {
                [key: string]: string;
            };
        } & {
            [key: string]: unknown;
        };
        APIToken: {
            id: string;
            /** Format: int64 */
            userId: number;
            name: string;
            /** @description Non-secret display prefix */
            prefix: string;
            /** Format: date-time */
            lastUsedAt?: string;
            /** Format: date-time */
            expiresAt?: string;
            /** Format: date-time */
            createdAt: string;
            /** Format: date-time */
            revokedAt?: string;
        };
        Error: {
            error: string;
        };
        Ok: {
            /** @constant */
            ok: true;
        };
        Status: {
            status: string;
        };
        Health: {
            /** @constant */
            status: "ok";
        };
        BusinessDomain: {
            /** @description Stable ID; all and unclassified are reserved */
            id: string;
            name: string;
            description?: string;
            active: boolean;
            managerIds: number[];
            viewerIds: number[];
            /** Format: date-time */
            readonly createdAt?: string;
            /** Format: date-time */
            readonly updatedAt?: string;
        };
        BusinessDomainAssignment: {
            /** Format: int64 */
            id?: number;
            projectId?: string;
            fromDomainId?: string;
            toDomainId?: string;
            /** Format: int64 */
            actorId?: number;
            reason?: string;
            /** Format: date-time */
            createdAt?: string;
        };
        BusinessDomainReport: {
            /** @constant */
            attribution?: "current";
            /** Format: date-time */
            generatedAt?: string;
            /** Format: date-time */
            from?: string;
            /** Format: date-time */
            to?: string;
            summary?: components["schemas"]["AnalyticsCostSummary"];
            /** @description Existing AnalyticsDeliverySummary */
            delivery?: Record<string, never>;
            trend?: Record<string, never>[];
            /** @description Project ID, name, businessDomainId and AnalyticsProjectUsage */
            projects?: Record<string, never>[];
            /** @description ID, name, active, projectCount, runs, success, failed, tokens, costCny, legacy USD equivalent costUsd, costKnown, uniqueIssues and delivered */
            businessDomains?: Record<string, never>[];
            deliveryMetrics?: components["schemas"]["BusinessDeliveryMetrics"];
            deliveryTrend?: {
                /** @description Day, ISO week or month in the reporting timezone */
                date?: string;
                completedIssues?: number;
                mergedMrs?: number;
                cycleSamples?: number;
                /** Format: int64 */
                averageCycleDurationMs?: number;
                executionSamples?: number;
                /**
                 * Format: int64
                 * @description Average completion duration excluding waits; requires executionSamples greater than zero
                 */
                averageExecutionDurationMs?: number;
            }[];
            timeZone?: string;
            /** @enum {string} */
            grain?: "day" | "week" | "month";
        };
        /** @description Also included as deliveryMetrics on each project and business domain. Completion, merge and Run creation windows are independent. No individual issue or Run details are returned. */
        BusinessDeliveryMetrics: {
            /** @description One sample per unique repository and MR IID, filtered by its own merge time */
            completionToMergeSamples?: number;
            /**
             * Format: int64
             * @description Mean of the latest matched successful completion to each individual MR actual merge; multiple MRs for one issue are separate samples
             */
            averageCompletionToMergeMs?: number;
            /** @description Merged items without matched completion events or complete delivery MR evidence */
            completionToMergeMissingIssues?: number;
            /** @description Merged MRs missing completion events or matching delivery evidence */
            completionToMergeMissingMrs?: number;
            /** @description MRs merged before matching flow completion, excluded from latency averages */
            mergedBeforeCompletionMrs?: number;
            /** @description Items merged before their flow finished; excluded from the latency average */
            mergedBeforeCompletionIssues?: number;
            /** @description Current done/closed/completed work items whose completion time falls in the requested window; includes Issues */
            completedIssues?: number;
            /** @description Unique work MRs by actual merged_at, including integration branches, excluding baseline promotion MRs */
            mergedMrs?: number;
            /** @description Merged MRs in scope with no merge timestamp, excluded from dated counts */
            mergedMrsMissingTime?: number;
            /** @description Currently completed historical items with no usable time, excluded from dated completion counts */
            completionTimeMissingIssues?: number;
            /** @description Included historical items whose time is inferred from their latest successful top-level Run */
            estimatedCompletionIssues?: number;
            cycleSamples?: number;
            /**
             * Format: int64
             * @description Completion elapsed time including waits; averaged over cycleSamples
             */
            averageCycleDurationMs?: number;
            /** @description Completed items with node execution events for every related attempt and child LOOP */
            executionSamples?: number;
            /**
             * Format: int64
             * @description Union of actual node execution intervals per item; excludes waits and double counting of parallel or nested execution; averaged over executionSamples
             */
            averageExecutionDurationMs?: number;
            /**
             * Format: int64
             * @deprecated
             */
            p50CycleDurationMs?: number;
            /**
             * Format: int64
             * @deprecated
             * @description Nearest-rank percentile over individual work items, never an average of project percentiles
             */
            p95CycleDurationMs?: number;
            /** Format: int64 */
            completedTokens?: number;
            /** Format: int64 */
            averageTokensPerCompletedIssue?: number;
            /** Format: date-time */
            latestCompletedAt?: string;
        };
        Project: {
            /** @description Current main business domain. Use the dedicated assignment endpoint to change it. */
            readonly businessDomainId?: string;
            id: string;
            key?: string;
            name: string;
            description?: string;
            color?: string;
            workflowId?: string;
            defaultRepositoryId?: string;
            /** Format: int64 */
            ownerId?: number;
            members?: components["schemas"]["ProjectMember"][];
            /** @description Opaque membership snapshot token. Required when replacing members of an existing project; stale tokens return 409. */
            membersVersion?: string;
            tapdWorkspaceId?: string;
            tapdIterationId?: string;
            /** Format: date-time */
            readonly createdAt?: string;
            /** Format: date-time */
            readonly updatedAt?: string;
        };
        ProjectMember: {
            /** Format: int64 */
            userId: number;
            /** @enum {string} */
            role: "maintainer" | "member" | "viewer";
        };
        ProjectJoinRequest: {
            /** Format: int64 */
            id: number;
            projectId: string;
            /** Format: int64 */
            userId: number;
            /**
             * @description Requested role while pending, granted role once approved.
             * @enum {string}
             */
            role: "maintainer" | "member" | "viewer";
            reason?: string;
            /** @enum {string} */
            status: "pending" | "approved" | "rejected" | "withdrawn";
            /** Format: int64 */
            reviewerId?: number;
            /** Format: date-time */
            createdAt?: string;
            /** Format: date-time */
            updatedAt?: string;
            /** Format: date-time */
            reviewedAt?: string;
        };
        PlatformAccount: {
            /** Format: int64 */
            userId?: number;
            loginName?: string;
            chineseName?: string;
            admin?: boolean;
            /** @description False for accounts that sign in through GitHub or a gateway */
            password?: boolean;
            codeBuddyApiKeyConfigured?: boolean;
            /** Format: date-time */
            createdAt?: string;
        };
        PlatformGitSSHHost: {
            /** @example git.example.org:2222 */
            host: string;
            /** @description One OpenSSH public key per line. */
            publicKeys: string;
            readonly fingerprints?: string[];
            /** @description Set on a stored record with an invalid hostname or public keys. The list omits its key contents. */
            readonly invalid?: boolean;
            /** @description The stored hostname does not identify a canonical SSH endpoint. Remove this record before registering the correct host. */
            readonly invalidHost?: boolean;
            /** @description Opaque revision for conditional updates and removals. */
            readonly revision?: string;
        };
        GitHTTPSHostChoice: {
            /**
             * @description Git hostname or IPv6 address. An IPv6 address with a port uses brackets.
             * @example [fd00::2]:8443
             */
            host: string;
            /** @enum {string} */
            platform: "github" | "gitlab" | "other";
        };
        PlatformGitHTTPHost: {
            /**
             * @description Plaintext Git hostname or IP address. The default port is 80.
             * @example 10.0.0.5:8080
             */
            host: string;
            /** @description Opaque revision for conditional removal. */
            readonly revision?: string;
        };
        PlatformGitHTTPSHost: components["schemas"]["GitHTTPSHostChoice"] & {
            /** @description Approved IPv4 or IPv6 addresses for the host. */
            addresses: string[];
            /** @description Opaque revision for conditional updates and removals. */
            readonly revision?: string;
        };
        PlatformCodeBuddyKey: {
            configured?: boolean;
            internetEnvironment?: string;
            /** @description Allowed models */
            models?: string[];
            /** Format: date-time */
            updatedAt?: string;
            updatedBy?: string;
            /** @description Account named by AGENTFLOW_ASSISTANT_SPONSOR_LOGIN */
            legacySponsor?: string;
            legacySponsorModel?: string;
            /** @description Models offered in the requested network environment (GET only) */
            catalog?: {
                id?: string;
                name?: string;
                family?: string;
                credits?: string;
            }[];
        };
        User: {
            /** Format: int64 */
            id: number;
            staffId?: number;
            loginName: string;
            chineseName?: string;
            deptId?: number;
            deptName?: string;
            avatarUrl?: string;
            readonly gitHubCredentialConfigured?: boolean;
            readonly codeBuddyApiKeyConfigured?: boolean;
            codeBuddyBaseUrl?: string;
            readonly codexApiKeyConfigured?: boolean;
            codexBaseUrl?: string;
            readonly claudeCodeApiKeyConfigured?: boolean;
            claudeCodeBaseUrl?: string;
            codeBuddyInternetEnvironment?: string;
        };
        RepositoryInput: {
            id?: string;
            projectId: string;
            name?: string;
            /** @description GitHub web/SSH/clone URL; derives name and repository identity */
            repoUrl?: string;
            /** @description Alias of repoUrl */
            url?: string;
            webUrl?: string;
            cloneUrl?: string;
            /** @description Legacy wire field for repository identity; GitHub uses github:owner/repo. Prefer repoUrl. */
            gongfengProjectId?: string;
            defaultBranch?: string;
            integrateBranch?: string;
            /**
             * @description GitHub is inferred from repoUrl; legacy provider values remain compatible
             * @example github
             */
            provider?: string;
            pipelineProjectId?: number;
            pipelineDefId?: number;
        } | unknown | unknown | unknown | unknown | unknown;
        Repository: {
            id?: string;
            projectId: string;
            /**
             * @description Inferred from the repository URL: github, gongfeng, https, or ssh. Unknown HTTPS hosts use Git transport without a hosting API adapter.
             * @example github
             */
            provider?: string;
            name: string;
            gongfengProjectId: string;
            /** Format: uri */
            webUrl?: string;
            cloneUrl?: string;
            defaultBranch?: string;
            localPath?: string;
            pipelineProjectId?: number;
            pipelineDefId?: number;
            pipelineUrlPattern?: string;
            integrateBranch?: string;
            workBranchNaming?: components["schemas"]["WorkBranchNaming"];
            /** Format: date-time */
            readonly createdAt?: string;
            /** Format: date-time */
            readonly updatedAt?: string;
        };
        /** @description Naming settings for newly created SOP work branches. Repositories without settings use the feature/ prefix. */
        WorkBranchNaming: {
            /** @enum {string} */
            mode: "prefix" | "ai";
            /**
             * @description Literal prefix in prefix mode. An empty or omitted prefix within this mode produces a name without a prefix.
             * @example feat/
             */
            prefix?: string;
            /**
             * @description Built-in CLI executor ID. Required in AI mode.
             * @example codebuddy
             */
            executorId?: string;
            /**
             * @description Concrete model ID. Required in AI mode.
             * @example hy4std
             */
            model?: string;
            /** @description Optional repository naming instructions for AI mode. */
            prompt?: string;
        };
        IssueListPage: {
            items: components["schemas"]["Issue"][];
            total: number;
            offset: number;
            limit: number;
            hasMore: boolean;
        };
        Issue: {
            /** @description Whether manual closure is permitted; active clarification, tasks or runs prevent closure. */
            readonly closureAllowed?: boolean;
            /**
             * Format: date-time
             * @description Observed transition to a completed state. Preserved on edits and tracker polling, cleared on reopen; historical unknown timestamps remain unknown.
             */
            readonly completedAt?: string;
            /** @description Whether deletion is currently permitted, computed from complete task and run history on list and detail responses. */
            readonly deletionAllowed?: boolean;
            /** @description Present when deletion is blocked. Uses complete execution history; clarification and unfinished work take precedence over historical success and completed issue status. The DELETE conflict response uses the same reason. */
            readonly deletionBlock?: {
                /** @enum {string} */
                code: "clarifying" | "active" | "succeeded" | "completed";
                /** @description Human-readable explanation suitable for direct display. */
                reason: string;
                /** @description Existing run responsible for the restriction, including legacy task-linked runs outside the current run list. */
                runId?: string;
                /** @description Task responsible for the restriction when there is no corresponding blocking run. */
                taskId?: string;
            };
            id?: string;
            projectId: string;
            readonly number?: number;
            title: string;
            description?: string;
            /** @enum {string} */
            status?: "backlog" | "todo" | "in_progress" | "in_review" | "done" | "blocked" | "cancelled" | "closed";
            priority?: string;
            /** @enum {string} */
            assigneeType?: "member" | "agent";
            assigneeId?: string;
            /** Format: int64 */
            assigneeUserId?: number;
            /** @description LOOP to deliver the requirement with; empty binds the project default LOOP. To deliver without any LOOP, set sopMode to none instead. */
            workflowId?: string;
            /**
             * @description none delivers the requirement without a LOOP (clarified and changed in conversations; scheduled LOOPs never claim it) and clears workflowId. sop removes that opt-out, so workflowId or the project default applies again and scheduled LOOPs may claim it (an automationState sent in the same save still wins). Empty or omitted keeps the stored mode on edits.
             * @enum {string}
             */
            sopMode?: "" | "none" | "sop";
            repositoryId?: string;
            /** @description Existing work branch to continue directly for a single repository; empty creates a new work branch from the configured main branch; an omitted field preserves the selection on edits */
            baseBranch?: string;
            repositoryIds?: string[];
            /** @description Existing work branches keyed by bound repository ID; overrides baseBranch. Empty or unlisted branches create new branches. Omitted preserves selections for retained repositories on edits; an empty object clears all selections. */
            repositoryBranches?: {
                [key: string]: string;
            };
            latestTaskId?: string;
            automationState?: string;
            deliveryState?: string;
            deliveryMrUrl?: string;
            /** @description 所有交付 MR 的聚合状态（merged / integrated / opened / closed / unknown） */
            deliveryMrState?: string;
            /** @description 每个交付仓库一个 MR；deliveryMrUrl 为第一项 */
            deliveryMrs?: {
                repositoryId?: string;
                repository?: string;
                project?: string;
                iid?: number;
                url?: string;
                state?: string;
                targetBranch?: string;
            }[];
            /** Format: date-time */
            deliveryUpdatedAt?: string;
            /** @enum {string} */
            kind?: "requirement" | "issue";
            clarification?: components["schemas"]["ClarificationAssessment"];
            /** @enum {string} */
            source?: "local" | "gongfeng" | "tapd";
            externalRef?: components["schemas"]["ExternalRef"];
            /** Format: date-time */
            readonly createdAt?: string;
            /** Format: date-time */
            readonly updatedAt?: string;
        };
        /** @description Optional AI clarification state. It carries no score and never gates LOOP dispatch. */
        ClarificationAssessment: {
            summary?: string;
            /** @enum {string} */
            status?: "in_progress" | "ready" | "needs_user";
            history?: components["schemas"]["ClarificationMessage"][];
            questions?: components["schemas"]["ClarificationQuestion"][];
            /** @enum {string} */
            writeBackStatus?: "pending" | "succeeded" | "failed" | "skipped";
            writeBackError?: string;
            writeBackFingerprint?: string;
            /** Format: date-time */
            writeBackAt?: string;
        };
        ClarificationMessage: {
            /** @enum {string} */
            role: "user" | "assistant";
            content: string;
        };
        ClarificationQuestion: {
            id: string;
            question: string;
            options?: string[];
            multiSelect?: boolean;
        };
        ExternalRef: {
            source?: string;
            externalId?: string;
            externalIid?: number;
            externalUrl?: string;
            externalState?: string;
            externalType?: string;
            /** Format: date-time */
            syncedAt?: string;
        };
        IssueComment: {
            readonly id?: string;
            readonly issueId?: string;
            authorType?: string;
            authorId?: string;
            body?: string;
            /** Format: date-time */
            readonly createdAt?: string;
        };
        Task: {
            id: string;
            issueId: string;
            agentId?: string;
            workflowId: string;
            runId?: string;
            /** @enum {string} */
            status: "queued" | "dispatched" | "running" | "completed" | "failed" | "cancelled";
            /** @enum {string} */
            dispatchMode?: "primary" | "scheduled" | "rerun";
            scheduleJobId?: string;
            triggerOrigin?: string;
            repository?: components["schemas"]["RepositoryContext"];
            /** Format: date-time */
            createdAt?: string;
            /** Format: date-time */
            updatedAt?: string;
        };
        RepositoryContext: {
            repositoryId?: string;
            provider?: string;
            name?: string;
            /** @description Frozen checkout baseline and MR target; configured main branch when continuing an existing work branch */
            baseBranch?: string;
            /** @description Generated work branch, or the explicitly selected existing branch to continue */
            workBranch?: string;
            /** @description Requires workBranch to exist on the remote; never creates a replacement branch */
            requireExistingWorkBranch?: boolean;
            integrateBranch?: string;
        } & {
            [key: string]: unknown;
        };
        AgentDefinition: {
            id: string;
            name: string;
            version?: number;
            description?: string;
            /** @description The role's single free-form brief (who it is, what to do, order, limits). Runtime placeholders such as {{input}}, {{repository}}, {{artifacts}}, {{feedback}} and {{upstream}} are substituted per run; deliverable, gate and retry sections are added from artifactOutputs, verification and node policy. */
            prompt?: string;
            rules?: string[];
            skills?: string[];
            mcpServers?: string[];
            hooks?: components["schemas"]["AgentHook"][];
            executorId?: string;
            model?: string;
            loop?: components["schemas"]["OpenObject"];
            /** Format: date-time */
            updatedAt?: string;
        } & {
            [key: string]: unknown;
        };
        AgentHook: {
            id: string;
            name: string;
            /** @enum {string} */
            event: "SessionStart" | "UserPromptSubmit" | "PreToolUse" | "PostToolUse" | "Stop";
            matcher?: string;
            /** @enum {string} */
            language: "shell" | "python";
            script: string;
            timeoutSec?: number;
            /**
             * @description Run once in the task workspace or once per repository checkout.
             * @enum {string}
             */
            executionScope?: "run" | "repositories";
        };
        WorkflowDefinition: {
            /** @description Single LOOP Bot; all nodes automatically notify waiting/failed and LOOP completion. Template and AI instruction customize completion only */
            notifications?: components["schemas"]["NotificationBinding"][];
            id: string;
            name: string;
            version?: number;
            revision?: number;
            /** @enum {string} */
            status?: "draft" | "published" | "archived";
            owner?: string;
            tags?: string[];
            description?: string;
            /** @description Required for a fixed workflow. A run snapshot contains the concrete profile ID. */
            sandboxProfileId?: string;
            /** @description Select a sandbox for each new run from the target project's own and shared profiles. */
            autoSelectSandbox?: boolean;
            /** @description Platform-provided, project-independent template. Generic templates are served from the platform catalog. They can run directly by reference in a project, or be cloned for project-specific editing. Platform administrators can edit catalog templates; other users cannot. Repository binding is optional: without a repository, tasks run in their own workspace and deliver artifacts; creating a PR requires a target repository and credentials. Cloning also creates the referenced roles in the target project. */
            generic?: boolean;
            /** @description External capabilities the LOOP needs at run time (for example a GitHub token or a project-scoped GitHub MCP). Studio renders them as a preflight checklist so users learn about the dependency before the first run. */
            requirements?: components["schemas"]["WorkflowRequirement"][];
            nodes: components["schemas"]["WorkflowNode"][];
            edges: components["schemas"]["WorkflowEdge"][];
            /** Format: date-time */
            createdAt?: string;
            /** Format: date-time */
            updatedAt?: string;
        } & {
            [key: string]: unknown;
        };
        WorkflowRequirement: {
            /** @description Stable id the client maps to a live check. */
            key: string;
            /** @description Node that depends on the capability (for example a code delivery node). */
            nodeId?: string;
            label: string;
            hint?: string;
            /**
             * @description Where the user fixes the dependency.
             * @enum {string}
             */
            setup?: "settings" | "mcp";
        } & {
            [key: string]: unknown;
        };
        NotificationBinding: {
            /** @description Platform Bot reference from notification_bots_list */
            botId: string;
            events: ("succeeded" | "failed" | "waiting")[];
            /**
             * @description Run scope supports succeeded and failed only. Scheduled tasks use no scope.
             * @enum {string}
             */
            scope?: "node" | "run";
            /** @description Free Markdown with business/output/AI variables */
            template?: string;
            /**
             * @description Waiting reminders cancel if resolved before sending by default; event records are sent even after resolution.
             * @enum {string}
             */
            waitingPolicy?: "actionable" | "event";
            /** @enum {string} */
            contentMode?: "template" | "ai";
            /** @description Writing instructions for the independent LOOP report or the existing scheduled task model call */
            aiInstruction?: string;
        };
        WorkflowNode: {
            notifications?: components["schemas"]["NotificationBinding"][];
            id: string;
            name: string;
            /** @enum {string} */
            type: "agent" | "script" | "command" | "approval" | "sop";
            agentId?: string;
            executorId?: string;
            /** @enum {string} */
            scriptLanguage?: "shell" | "python";
            script?: string;
            /**
             * @deprecated
             * @description Legacy shell-command field; normalized to a shell script node when saved.
             */
            command?: string;
            maxAttempts?: number;
            maxReworks?: number;
            position?: components["schemas"]["OpenObject"];
        } & {
            [key: string]: unknown;
        };
        WorkflowEdge: {
            id: string;
            source: string;
            target: string;
            when?: string;
        };
        DefinitionRevision: {
            id: string;
            /** @enum {string} */
            kind: "workflow" | "agent";
            entityId: string;
            version: number;
            revision: number;
            name: string;
            summary?: string;
            payload: {
                [key: string]: unknown;
            };
            /** Format: date-time */
            createdAt: string;
        };
        Run: {
            id: string;
            workflowId: string;
            /** @description workspace identifies an idle conversation workspace; absent for LOOP runs and historical role-group records. */
            readonly kind?: string;
            workflowSnapshot?: components["schemas"]["WorkflowDefinition"];
            /** @enum {string} */
            status: "queued" | "running" | "waiting" | "succeeded" | "failed" | "cancelled";
            /**
             * @description Server-managed admission state; failed, paused, and cancelled runs that already started retain their concurrency slot.
             * @enum {string}
             */
            readonly admissionState?: "queued" | "held" | "unstarted" | "released";
            /** Format: date-time */
            readonly queueEnteredAt?: string;
            /** @description Personal-runner executions do not consume project concurrency slots. */
            readonly concurrencyExempt?: boolean;
            input?: string;
            repository?: components["schemas"]["RepositoryContext"];
            executionContext?: components["schemas"]["OpenObject"];
            nodes?: {
                [key: string]: components["schemas"]["NodeRun"] | null;
            };
            events?: components["schemas"]["OpenObject"][];
            usage?: components["schemas"]["TokenUsage"];
            toolCalls?: number;
            artifacts?: components["schemas"]["Artifact"][];
            artifactCount?: number;
            /** Format: date-time */
            createdAt?: string;
            /** Format: date-time */
            updatedAt?: string;
            revision?: number;
        } & {
            [key: string]: unknown;
        };
        RunWorkspace: {
            available: boolean;
            /** @enum {boolean} */
            readOnly: true;
            runStatus: string;
            reason?: string;
            warning?: string;
            changes?: components["schemas"]["WorkspaceChange"][];
        };
        WorkspaceChange: {
            path: string;
            repository?: string;
            index: string;
            worktree: string;
        };
        WorkspaceEntry: {
            path: string;
            name: string;
            /** @enum {string} */
            type: "file" | "directory";
            /** Format: int64 */
            size?: number;
            /** Format: date-time */
            modifiedAt?: string;
        };
        WorkspaceSearchResult: {
            path: string;
            line: number;
            preview: string;
        };
        NodeRun: {
            nodeId?: string;
            status?: string;
            attempt?: number;
            reworkCount?: number;
            output?: string;
            error?: string;
            activity?: string;
            feedback?: string;
            usage?: components["schemas"]["TokenUsage"];
            toolCalls?: number;
        } & {
            [key: string]: unknown;
        };
        TokenUsage: {
            /** Format: int64 */
            inputTokens?: number;
            /** Format: int64 */
            outputTokens?: number;
            /** Format: int64 */
            cacheReadTokens?: number;
            /** Format: int64 */
            cacheWriteTokens?: number;
            /** Format: int64 */
            totalTokens?: number;
            costUsd?: number;
        };
        Artifact: {
            id: string;
            runId: string;
            nodeId: string;
            attempt: number;
            name: string;
            path?: string;
            mediaType: string;
            /** Format: int64 */
            size: number;
            sha256: string;
            content?: string;
            /** Format: date-time */
            createdAt?: string;
        };
        TelemetryPage: {
            runId: string;
            /** Format: int64 */
            sequence: number;
            events: components["schemas"]["TelemetryEvent"][];
            /** Format: int64 */
            nextAfter?: number;
            /** Format: int64 */
            nextBefore?: number;
            hasMore: boolean;
        };
        TelemetryEvent: {
            id?: string;
            runId?: string;
            nodeId?: string;
            /** Format: int64 */
            sequence?: number;
            /** Format: date-time */
            timestamp?: string;
            category?: string;
            name?: string;
            phase?: string;
            level?: string;
            message?: string;
        } & {
            [key: string]: unknown;
        };
        LogPage: {
            runId: string;
            /** Format: int64 */
            sequence: number;
            logs: components["schemas"]["LogRecord"][];
            /** Format: int64 */
            nextAfter?: number;
            /** Format: int64 */
            nextBefore?: number;
            hasMore: boolean;
        };
        LogRecord: {
            id?: string;
            /** Format: int64 */
            sequence?: number;
            /** Format: date-time */
            timestamp?: string;
            level?: string;
            /** @enum {string} */
            stream?: "stdout" | "stderr" | "worker" | "platform";
            body?: string;
        } & {
            [key: string]: unknown;
        };
        ChatClarifyRequest: {
            projectId: string;
            repositoryId?: string;
            repositoryIds?: string[];
            /** @description Existing work branch to analyze and continue directly for a single repository; empty analyzes the configured main branch before creating a new work branch */
            baseBranch?: string;
            /** @description Existing work branches to analyze keyed by bound repository ID; overrides baseBranch. Empty or unlisted branches analyze each repository's configured main branch. */
            repositoryBranches?: {
                [key: string]: string;
            };
            title?: string;
            description?: string;
            message?: string;
            history?: {
                role: string;
                content: string;
            }[];
        };
        ClarifyResult: {
            result: string;
            parsed: components["schemas"]["OpenObject"];
            repository: components["schemas"]["OpenObject"];
        };
        SyncConfig: {
            playbookSeedRev?: number;
            gongfengProjectId?: string;
            gongfengMcpUrl?: string;
            tapdWorkspaceId?: string;
            tapdIterationId?: string;
            tapdMcpUrl?: string;
            autoSyncEnabled?: boolean;
            autoSyncIntervalSec?: number;
            /** Format: date-time */
            readonly lastSyncAt?: string;
            readonly lastSyncStatus?: string;
            readonly lastSyncError?: string;
        };
        SyncLog: {
            id?: string;
            /** @enum {string} */
            direction?: "pull" | "push";
            /** @enum {string} */
            source?: "gongfeng" | "tapd";
            action?: string;
            /** @enum {string} */
            status?: "success" | "failed";
            count?: number;
            message?: string;
            /** Format: date-time */
            startedAt?: string;
            /** Format: date-time */
            finishedAt?: string;
        };
        ScheduleJob: {
            /** @description Published shared AI task id; requires skipDispatch=true and a pinned version */
            sharedTaskId?: string;
            /** @description Explicit immutable version; changing it is a manual upgrade */
            sharedTaskVersion?: number;
            /** @description Project-local parameter values; validated against the pinned version */
            parameterValues?: {
                [key: string]: string;
            };
            /** @description Optional Bot notifications for execution success/failure */
            notifications?: components["schemas"]["NotificationBinding"][];
            id?: string;
            name: string;
            enabled?: boolean;
            projectId?: string;
            /**
             * @description Compatibility field; jobs no longer pull TAPD/Gongfeng themselves.
             * @enum {string}
             */
            source?: "gongfeng" | "tapd";
            tapdWorkspaceId?: string;
            tapdIterationId?: string;
            /** @description Required for trigger jobs. Ignored when skipDispatch is true. */
            workflowId?: string;
            /** @description When true, prefer the issue's bound LOOP and fall back to workflowId. */
            useIssueWorkflow?: boolean;
            /** @description When true, this is an AI scheduled job: run assistantPrompt only. When false, this is a trigger job that scans issues and dispatches LOOP. The two kinds are exclusive. */
            skipDispatch?: boolean;
            /** @description Used when cron is empty. Common values are 300, 900, 3600, 86400. */
            intervalSec?: number;
            /** @description Optional 5-field cron (minute hour day month weekday) in Asia/Shanghai. When set, intervalSec is ignored. */
            cron?: string;
            /** @description User-written prompt executed at schedule time. Required for independent AI jobs. Subscriptions resolve their pinned shared version. Cleared on trigger jobs. */
            assistantPrompt?: string;
            /** @description Model id from GET /api/assistant/models?schedule=1. */
            assistantModel?: string;
            /**
             * @description AI jobs only. Minutes allowed for each execution, including tool calls and waits. Omitted or 0 uses 30. Expiry stops the AI turn and records a failed execution. Dispatched LOOPs continue independently.
             * @default 30
             */
            timeoutMinutes: number;
            /**
             * Format: int64
             * @description Project owner recorded for jobs saved without a run-as identity.
             */
            ownerUserId?: number;
            /**
             * Format: int64
             * @description User bound by the server to the last saver. Codex and Claude Code use configured account login on their online default personal Runner. Other configurations and offline Runners use the saver's personal API Key. CodeBuddy can use the shared key for allowed models if the personal key is missing. A bound user must retain write access to the project. Zero uses legacy owner selection.
             */
            readonly runAsUserId?: number;
            /** @description Display name of runAsUserId. */
            readonly runAsName?: string;
            /**
             * @description AI jobs only. Empty opens a new Studio conversation per execution; "fixed" keeps continuing one pinned conversation (fixedSessionId, server-managed).
             * @enum {string}
             */
            sessionMode?: "" | "fixed";
            /**
             * @description AI jobs that open a conversation per execution keep only their newest sessionKeep conversations; older ones are deleted after each execution (the execution records stay). -1 keeps all. Omitted or 0 saves the default 50; other values are rejected with 400. Ignored in fixed mode.
             * @enum {integer}
             */
            sessionKeep?: 10 | 50 | 100 | -1;
            /** Format: date-time */
            readonly lastRunAt?: string;
            /**
             * @description running means this instance is still executing the job (closing Studio does not cancel it).
             * @enum {string}
             */
            readonly lastStatus?: "running" | "success" | "failed" | "waiting";
            readonly lastError?: string;
            /** @description Candidate issues scanned in the project */
            readonly lastPulled?: number;
            readonly lastDispatched?: number;
            readonly lastAssistantMessage?: string;
            /** @description Trace ID of the latest execution; matches ScheduleJobExecution.traceId and the scheduler log lines. */
            readonly lastTraceId?: string;
            /** Format: date-time */
            readonly createdAt?: string;
            /** Format: date-time */
            readonly updatedAt?: string;
        };
        /** @description Executions started in one window. total = finished + running; avgMs averages finished executions with a duration. */
        ScheduleExecutionWindow: {
            total?: number;
            finished?: number;
            success?: number;
            failed?: number;
            running?: number;
            /** Format: int64 */
            avgMs?: number;
            /** @description Finished executions that reported usage; missing usage is not counted as zero. */
            metered?: number;
            /** @description Sum of each execution's reported total (or input plus output); cache details are not added again. */
            tokens?: {
                /** Format: int64 */
                total?: number;
                /** Format: int64 */
                input?: number;
                /** Format: int64 */
                output?: number;
                /** Format: int64 */
                cacheRead?: number;
                /** Format: int64 */
                cacheWrite?: number;
            };
            /**
             * Format: int64
             * @description Average tokens over metered executions only.
             */
            avgTokens?: number;
            /** @description Executions whose cost could be estimated. */
            priced?: number;
            /**
             * Format: double
             * @description Sum of estimated costs in CNY.
             */
            costCny?: number;
        };
        /** @description One execution of a schedule job. Each job keeps its latest 200 executions. */
        ScheduleJobExecution: {
            id?: string;
            jobId?: string;
            jobName?: string;
            /** @enum {string} */
            jobKind?: "assistant" | "trigger";
            projectId?: string;
            /** @description 32-hex trace ID, also written to every scheduler log line of this execution. */
            traceId?: string;
            /** @enum {string} */
            triggerOrigin?: "timer" | "manual_run";
            /** @enum {string} */
            status?: "running" | "success" | "failed" | "waiting";
            error?: string;
            pulled?: number;
            dispatched?: number;
            assistantMessage?: string;
            /** @description Model used by this execution's AI generation. */
            model?: string;
            /** @description Optional usage for this execution including retries and usage before failure, excluding prior turns and downstream LOOPs. Absence means unreported. */
            usage?: components["schemas"]["TokenUsage"];
            /**
             * Format: double
             * @description Optional estimated cost in CNY, only present when pricing is known.
             */
            costCny?: number;
            /** @description Studio conversation an AI execution ran in. */
            sessionId?: string;
            /** @description Computed on each read, never stored. True when sessionId names a conversation that no longer exists (trimmed by the job's sessionKeep or the retention period, or deleted by hand). Running executions are never marked. */
            sessionGone?: boolean;
            runs?: {
                issueId?: string;
                issueTitle?: string;
                runId?: string;
            }[];
            /** Format: date-time */
            startedAt?: string;
            /** Format: date-time */
            finishedAt?: string;
            durationMs?: number;
        };
        WorkflowMetrics: {
            workflowId?: string;
            totalRuns?: number;
            activeRuns?: number;
            waitingRuns?: number;
            succeededRuns?: number;
            failedRuns?: number;
            closureRate?: number;
            successRate?: number;
            /** Format: int64 */
            averageDurationMs?: number;
            /** Format: int64 */
            totalTokens?: number;
        } & {
            [key: string]: unknown;
        };
        /** @description Operational summary. Costs are public standard token estimates except HY reported charges; raw billing facts are unchanged. All analytics breakdowns, trends, traces and delivery rows additionally expose costCny; legacy costUsd fields are USD equivalents of the CNY statistic. */
        AnalyticsCostSummary: {
            /** @constant */
            costCurrency?: "CNY";
            /** @constant */
            usdToCny?: 7;
            costPricingVersion?: string;
            totalCostCny?: number;
            /** @description Recognized amount, including recognized parts of incompletely priced runs */
            costReportedCny?: number;
            costCoveragePct?: number;
            costUnknownRuns?: number;
        } & {
            [key: string]: unknown;
        };
        AnalyticsDeliveryMR: {
            project?: string;
            iid?: number;
            url?: string;
            /** @description State of this individual MR, including merged or integrated */
            state?: string;
            targetBranch?: string;
        } & {
            [key: string]: unknown;
        };
        AnalyticsDelivery: {
            /** @description Project of the requirement; with issueNumber forms the <project key>-<number> key */
            projectId?: string;
            /** @description Platform requirement number shown as <project key>-<number> */
            issueNumber?: number;
            /** @description All associated MRs; singular mrUrl, mrIid and mrState remain primary-link compatibility fields */
            mrs?: components["schemas"]["AnalyticsDeliveryMR"][];
        } & {
            [key: string]: unknown;
        };
        AnalyticsDeliverySummary: {
            issues?: number;
            /** @description Requirements with an MR, used by the requirement funnel */
            withMr?: number;
            /** @description Unique repository and MR IID pairs */
            totalMrs?: number;
            /** @description Individual MRs landed on mainline */
            mrMerged?: number;
            /** @description Individual MRs landed on an integration branch */
            mrIntegrated?: number;
            /** @description Requirements with a mainline MR, used by the requirement funnel */
            issuesWithMergedMr?: number;
        } & {
            [key: string]: unknown;
        };
        AnalyticsSnapshot: {
            filter: components["schemas"]["OpenObject"];
            summary: components["schemas"]["AnalyticsCostSummary"];
            trend: components["schemas"]["OpenObject"][];
            workflows: components["schemas"]["OpenObject"][];
            agents: components["schemas"]["OpenObject"][];
            executors: components["schemas"]["OpenObject"][];
            models: components["schemas"]["OpenObject"][];
            nodes: components["schemas"]["OpenObject"][];
            failures: components["schemas"]["OpenObject"][];
            coverage: components["schemas"]["OpenObject"];
            deliveries?: components["schemas"]["AnalyticsDelivery"][];
            delivery: components["schemas"]["AnalyticsDeliverySummary"];
            demo: components["schemas"]["OpenObject"];
            runTraces?: components["schemas"]["OpenObject"][];
        } & {
            [key: string]: unknown;
        };
        Bootstrap: {
            projects: components["schemas"]["Project"][];
            repositories: components["schemas"]["Repository"][];
            users: components["schemas"]["User"][];
            agents: components["schemas"]["AgentDefinition"][];
            rules: components["schemas"]["OpenObject"][];
            skills: components["schemas"]["OpenObject"][];
            mcpServers: components["schemas"]["OpenObject"][];
            executors: components["schemas"]["OpenObject"][];
            sandboxes: components["schemas"]["SandboxProfile"][];
            workflows: components["schemas"]["WorkflowDefinition"][];
            syncConfig: components["schemas"]["SyncConfig"];
            scheduleJobs: components["schemas"]["ScheduleJob"][];
            schedulerEnabled: boolean;
            storage: components["schemas"]["OpenObject"];
        } & {
            [key: string]: unknown;
        };
        ScheduleParameter: {
            name: string;
            label: string;
            /** @enum {string} */
            type: "string" | "integer" | "number" | "boolean";
            required?: boolean;
            default?: string;
        };
        SharedScheduleVersion: {
            id?: string;
            version?: number;
            sourceProjectId?: string;
            sourceProjectName?: string;
            sourceJobId?: string;
            name?: string;
            description?: string;
            prompt?: string;
            model?: string;
            cron?: string;
            intervalSec?: number;
            parameters?: components["schemas"]["ScheduleParameter"][];
            changeNote?: string;
            /** Format: date-time */
            createdAt?: string;
        };
    };
    responses: {
        /** @description Invalid request */
        BadRequest: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /** @description Basic authentication required */
        Unauthorized: {
            headers: {
                "WWW-Authenticate"?: string;
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /** @description Operation is disabled or forbidden */
        Forbidden: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /** @description Resource not found */
        NotFound: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /** @description Resource state conflict */
        Conflict: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /** @description SkillHub rejected the package (422), rate limited (429), is unavailable (502) or timed out (504) */
        SkillhubUnavailable: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /** @description Internal server error */
        ServerError: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /** @description Upstream analysis timed out */
        GatewayTimeout: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /** @description Operation succeeded */
        Ok: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Ok"];
            };
        };
        /** @description Status result */
        Status: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Status"];
            };
        };
        /** @description Project */
        Project: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Project"];
            };
        };
        /** @description Project join request */
        ProjectJoinRequest: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["ProjectJoinRequest"];
            };
        };
        /** @description Project list */
        ProjectList: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Project"][];
            };
        };
        /** @description Repository */
        Repository: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Repository"];
            };
        };
        /** @description Issue */
        Issue: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Issue"];
            };
        };
        /** @description Workflow definition */
        Workflow: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["WorkflowDefinition"];
            };
        };
        /** @description Workflow definitions */
        WorkflowList: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["WorkflowDefinition"][];
            };
        };
        /** @description Run */
        Run: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Run"];
            };
        };
        /** @description Run summaries */
        RunList: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Run"][];
            };
        };
        /** @description Definition revisions */
        RevisionList: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["DefinitionRevision"][];
            };
        };
        /** @description Asset definitions */
        AssetList: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["OpenObject"][];
            };
        };
        /** @description JSON clarification result or SSE event stream */
        ClarifyResult: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["ClarifyResult"];
                "text/event-stream": string;
            };
        };
        /** @description Sync configuration */
        SyncConfig: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["SyncConfig"];
            };
        };
        /** @description Schedule job */
        ScheduleJob: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["ScheduleJob"];
            };
        };
        /** @description Schedule jobs */
        ScheduleJobList: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["ScheduleJob"][];
            };
        };
    };
    parameters: {
        SkillhubSlug: string;
        /** @description SkillHub publisher handle; slugs are only unique within a namespace */
        SkillhubNamespace: string;
        /** @description Defaults to the latest version */
        SkillhubVersion: string;
        IssueId: string;
        AgentId: string;
        AssetIdQuery: string;
        WorkflowId: string;
        RevisionId: string;
        RunId: string;
        ArtifactId: string;
        JobId: string;
        RepositoryIdQuery: string;
        NodeIdQuery: string;
        After: number;
        Before: number;
        Limit: number;
    };
    requestBodies: {
        Project: {
            content: {
                "application/json": components["schemas"]["Project"] & {
                    tapdClear?: boolean;
                };
            };
        };
        Repository: {
            content: {
                "application/json": components["schemas"]["RepositoryInput"];
            };
        };
        Issue: {
            content: {
                "application/json": components["schemas"]["Issue"] & {
                    /** @enum {string} */
                    syncTarget?: "gongfeng" | "tapd";
                };
            };
        };
        ChatClarify: {
            content: {
                "application/json": components["schemas"]["ChatClarifyRequest"];
            };
        };
        Agent: {
            content: {
                "application/json": components["schemas"]["AgentDefinition"];
            };
        };
        RuleAsset: {
            content: {
                "application/json": components["schemas"]["RuleAsset"];
            };
        };
        SkillAsset: {
            content: {
                "application/json": components["schemas"]["SkillAsset"];
            };
        };
        MCPServerAsset: {
            content: {
                "application/json": components["schemas"]["MCPServerAsset"];
            };
        };
        SandboxProfile: {
            content: {
                "application/json": components["schemas"]["SandboxProfile"];
            };
        };
        Workflow: {
            content: {
                "application/json": components["schemas"]["WorkflowDefinition"];
            };
        };
        NodeAction: {
            content: {
                "application/json": {
                    nodeId: string;
                };
            };
        };
        SyncConfig: {
            content: {
                "application/json": components["schemas"]["SyncConfig"];
            };
        };
        ScheduleJob: {
            content: {
                "application/json": components["schemas"]["ScheduleJob"];
            };
        };
    };
    headers: never;
    pathItems: never;
}
export type $defs = Record<string, never>;
export interface operations {
    getEvolutionOverview: {
        parameters: {
            query: {
                projectId: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    diagnoseEvolution: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": components["schemas"]["OpenObject"];
            };
        };
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listEvolutionFindings: {
        parameters: {
            query: {
                projectId: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"][];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    getEvolutionFindingRuns: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    dismissEvolutionFinding: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": components["schemas"]["OpenObject"];
            };
        };
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    snoozeEvolutionFinding: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": components["schemas"]["OpenObject"];
            };
        };
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listEvolutionProposals: {
        parameters: {
            query: {
                projectId: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"][];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    createEvolutionProposal: {
        parameters: {
            query: {
                projectId: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": components["schemas"]["OpenObject"];
            };
        };
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            /** @description Candidate generation started or later intent queued */
            202: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    getEvolutionProposal: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    compareEvolutionReplay: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
                rid: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    approveEvolutionProposal: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": components["schemas"]["OpenObject"];
            };
        };
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    adjustEvolutionTraffic: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": components["schemas"]["OpenObject"];
            };
        };
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    rejectEvolutionProposal: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": components["schemas"]["OpenObject"];
            };
        };
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    startEvolutionQueueItem: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": components["schemas"]["OpenObject"];
            };
        };
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    rejectEvolutionQueueItem: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": components["schemas"]["OpenObject"];
            };
        };
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listEvolutionPolicies: {
        parameters: {
            query: {
                projectId: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"][];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    putEvolutionPolicy: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                kind: "agent" | "rule";
                id: string;
            };
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": components["schemas"]["OpenObject"];
            };
        };
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    getEvolutionAssetVersions: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                kind: "agent" | "rule";
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    rollbackEvolutionAsset: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                kind: "agent" | "rule";
                id: string;
            };
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": components["schemas"]["OpenObject"];
            };
        };
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listEvolutionSamples: {
        parameters: {
            query: {
                projectId: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"][];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    createEvolutionFeedback: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": components["schemas"]["OpenObject"];
            };
        };
        responses: {
            /** @description Successful operation */
            201: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    pinEvolutionSample: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": components["schemas"]["OpenObject"];
            };
        };
        responses: {
            /** @description Successful operation */
            201: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    unpinEvolutionSample: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    getRunAssetPins: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Successful operation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"][];
                };
            };
            403: components["responses"]["Forbidden"];
            /** @description Unsupported scope, disabled L3, stale baseline or conflicting state */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    waitForRun: {
        parameters: {
            query?: {
                /** @description Seconds to wait. Zero reads the current status immediately. */
                timeoutSec?: number;
            };
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Latest LOOP status */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        runId: string;
                        projectId: string;
                        status: string;
                        /** @description Status is succeeded, failed, or cancelled */
                        terminal: boolean;
                        /** @description The wait window ended while the run was still active or queued */
                        timedOut: boolean;
                    };
                };
            };
            /** @description Invalid timeoutSec */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            /** @description Run not found */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description The run is a conversation workspace */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    getRunControl: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Current control state */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            403: components["responses"]["Forbidden"];
            /** @description Run not found */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    getHealth: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Service is healthy */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Health"];
                };
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    chatAssistant: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    projectId?: string;
                    sessionId?: string;
                    model?: string;
                    /** Format: date-time */
                    updatedAt?: string;
                    /**
                     * @description Entry that sends the turn; omit for the workbench.
                     *     `sop-designer` is the LOOP canvas's AI orchestrator: it
                     *     needs `projectId`, always runs in confirm mode, offers
                     *     only read-only platform tools and accepts one
                     *     `workflows_save` draft per turn. Its conversation is
                     *     private to the caller, stays out of the workbench list
                     *     and cannot be continued from the workbench. The server
                     *     owns the transcript: send only the new user message.
                     *     On a canvas with nodes the draft body may be
                     *     `{"operations":[…]}` (add_node, update_node, remove_node,
                     *     add_edge, remove_edge, update_workflow); the server
                     *     applies them to `canvas` and returns the full workflow.
                     * @enum {string}
                     */
                    surface?: "sop-designer";
                    /** @description LOOP the canvas edits (sop-designer only) */
                    workflowId?: string;
                    /** @description Current canvas workflow (sop-designer only, up to 256 KiB). Injected into the turn as data without layout, not stored in the transcript; edit operations are applied to it */
                    canvas?: {
                        [key: string]: unknown;
                    };
                    /** @description Existing LOOPs the user named, injected as data (sop-designer only) */
                    referenceWorkflowIds?: string[];
                    messages: {
                        /** @enum {string} */
                        role: "user" | "assistant";
                        content: string;
                        authorId?: number;
                        authorName?: string;
                        speakerAgentId?: string;
                        speakerName?: string;
                    }[];
                };
            };
        };
        responses: {
            /** @description Assistant reply, optional source citations, and unsaved drafts */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        message: string;
                        sessionId?: string;
                        drafts: {
                            /** @description Public MCP write tool or assistant_tasks_save */
                            tool: string;
                            path?: {
                                [key: string]: unknown;
                            };
                            query?: {
                                [key: string]: unknown;
                            };
                            body?: Record<string, never>;
                        }[];
                        sources?: {
                            path?: string;
                            line?: number;
                            text?: string;
                        }[];
                        /** @description Internal follow-up requests; the HTTP response is the final answer after the server executes them. */
                        mcpCalls?: {
                            server: string;
                            tool?: string;
                            arguments?: {
                                [key: string]: unknown;
                            };
                        }[];
                    };
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            /** @description The user already has a generation in progress */
            429: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description The model failed or returned an invalid draft */
            502: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Generation cancelled or timed out */
            504: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listAssistantModels: {
        parameters: {
            query?: {
                /** @description Include built-in models for CLIs configured to use account login on the signed-in user's default execution machine. */
                schedule?: 1;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Model catalog */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        default: string;
                        preferences?: components["schemas"]["AssistantDefaults"];
                        engines?: {
                            id?: string;
                            name?: string;
                            configured?: boolean;
                            personal?: boolean;
                            /** @description Configuration field name */
                            credential?: string;
                        }[];
                        models: {
                            id: string;
                            name: string;
                            family: string;
                            engine?: string;
                            /** @example x0.79 */
                            credits?: string;
                        }[];
                    };
                };
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    listAssistantSessions: {
        parameters: {
            query?: {
                /** @description `sop-designer` lists only the caller's LOOP designer conversations instead of the workbench history */
                surface?: "sop-designer";
                /** @description With `surface=sop-designer`, only the conversations of this LOOP */
                workflowId?: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Recent conversations without message bodies */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        id?: string;
                        title?: string;
                        projectId?: string;
                        model?: string;
                        shared?: boolean;
                        runId?: string;
                        generationStatus?: string;
                        /** @description Latest reply of the conversation */
                        generationId?: string;
                        /** @description The latest reply completed after the caller last opened the conversation (sidebar blue dot). Only for conversations the caller takes part in; replies that ended before read tracking existed are never unread. */
                        unread?: boolean;
                        /** Format: date-time */
                        updatedAt?: string;
                    }[];
                };
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    markAssistantSessionRead: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    generationId: string;
                };
            };
        };
        responses: {
            /** @description `{ok: true, recorded: boolean}` */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Missing or invalid generationId */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            404: components["responses"]["NotFound"];
        };
    };
    getRunConversation: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Shared conversation with messages and updatedAt */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            404: components["responses"]["NotFound"];
        };
    };
    getAssistantSession: {
        parameters: {
            query?: {
                /** @description Omit for the complete stored conversation. Both recent (last 40 messages) and transcript (all messages) may return an activityRef in place of a large execution trace. Echo that reference when continuing the conversation. Use title for title metadata alone. */
                view?: "recent" | "transcript" | "activity" | "title";
                /** @description Stored message index for the activity view. Add messagesOffset to the position in a recent window. */
                index?: number;
                /** @description The activityRef returned for that message, required with view=activity. */
                ref?: string;
            };
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Conversation, title metadata, or the requested execution trace */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            /** @description The referenced execution trace has changed */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    putAssistantSession: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    id?: string;
                    title?: string;
                    projectId?: string;
                    /** @description Initial Docker sandbox choice; empty follows project default */
                    sandboxProfileId?: string;
                    model?: string;
                    messages?: {
                        role?: string;
                        content?: string;
                    }[];
                };
            };
        };
        responses: {
            /** @description Conversation saved */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    deleteAssistantSession: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Conversation and CLI transcript deleted */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    renameAssistantSession: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    /** @description Leading and trailing whitespace is trimmed */
                    title: string;
                };
            };
        };
        responses: {
            /** @description Saved title */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        title: string;
                        /** @enum {boolean} */
                        titleEdited: true;
                    };
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            404: components["responses"]["NotFound"];
            /** @description The conversation's project binding changed */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    setAssistantSessionSandbox: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    sandboxProfileId: string;
                };
            };
        };
        responses: {
            /** @description Updated conversation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            400: components["responses"]["BadRequest"];
            403: components["responses"]["Forbidden"];
            /** @description Generation active or workspace environment already frozen */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    forkAssistantSession: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    messageIndex: number;
                    content: string;
                    /** Format: date-time */
                    updatedAt: string;
                };
            };
        };
        responses: {
            /** @description Created branch with parentSessionId, rootSessionId and forkMessageIndex */
            201: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Invalid message or attachment */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Conversation or project access denied */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            404: components["responses"]["NotFound"];
            /** @description Source conversation changed or generation still active */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listAssistantTasks: {
        parameters: {
            query?: {
                /** @description When set, only tasks belonging to this project are returned. */
                projectId?: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Assistant-owned scheduled prompts */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    saveAssistantTask: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    id?: string;
                    name: string;
                    prompt: string;
                    notifications?: components["schemas"]["NotificationBinding"][];
                    /** @description Used when cron is empty. Minimum 60 seconds. */
                    intervalSec?: number;
                    /** @description Optional 5-field cron (minute hour day month weekday) in Asia/Shanghai. When set */
                    cron?: string;
                    enabled?: boolean;
                    /** @description Model ID on the selected CLI. Prefix non-CodeBuddy models with the CLI ID. */
                    model?: string;
                    /** @description Studio project that owns this assistant task */
                    projectId: string;
                };
            };
        };
        responses: {
            /** @description Saved task */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    deleteAssistantTask: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Task deleted */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    runAssistantTask: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Execution started */
            202: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            /** @description The user already has a generation in progress */
            429: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    getCapabilities: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Public operation manifest and MCP transports */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        operations: {
                            name: string;
                            description: string;
                            method: string;
                            path: string;
                            readOnly: boolean;
                        }[];
                        mcp: {
                            streamableHttp?: string;
                            stdioCommand?: string;
                        };
                    };
                };
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    getOpenAPI: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description OpenAPI YAML */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/yaml": string;
                };
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    getEmployeePhoto: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Photo dimension (48, 100, 150, 500) */
                spec: 48 | 100 | 150 | 500;
                /** @description User login name (with or without .png) */
                username: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Avatar image binary */
            200: {
                headers: {
                    "Cache-Control"?: string;
                    [name: string]: unknown;
                };
                content: {
                    "image/png": string;
                };
            };
            400: components["responses"]["BadRequest"];
            404: components["responses"]["NotFound"];
            /** @description SSO photo service error */
            502: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listPersonalTokens: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Token metadata; plaintext and hashes are never returned */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["APIToken"][];
                };
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    createPersonalToken: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    name: string;
                    /** @default 90 */
                    expiresInDays?: number;
                };
            };
        };
        responses: {
            /** @description Plaintext token is returned once in this response */
            201: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        token?: string;
                        metadata?: components["schemas"]["APIToken"];
                    };
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    revokePersonalToken: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                tokenId: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Token revoked */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    getBootstrap: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Bootstrap state */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Bootstrap"];
                };
            };
            401: components["responses"]["Unauthorized"];
            500: components["responses"]["ServerError"];
        };
    };
    listUsers: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description User directory */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["User"][];
                };
            };
        };
    };
    updateOwnCredentials: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: number;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    assistantDefaults?: components["schemas"]["AssistantDefaults"];
                    codeBuddyApiKey?: string;
                    codeBuddyApiKeyClear?: boolean;
                    /** @description HTTP(S) CodeBuddy gateway base URL. Omitted preserves the value; empty uses the official endpoint for the selected edition. */
                    codeBuddyBaseUrl?: string;
                    /** @description Edition that issued the CodeBuddy key: empty for International, "internal" for China, "ioa" for iOA ("public" and "China" are also accepted). Any other value is rejected with 400. */
                    codeBuddyInternetEnvironment?: string;
                    /** @description Blank preserves the stored key. */
                    codexApiKey?: string;
                    codexApiKeyClear?: boolean;
                    /** @description HTTP(S) Responses API base URL. Omitted preserves the value; empty uses the official endpoint. */
                    codexBaseUrl?: string;
                    /** @description Blank preserves the stored key. */
                    claudeCodeApiKey?: string;
                    claudeCodeApiKeyClear?: boolean;
                    /** @description HTTP(S) Anthropic-compatible service URL. Omitted preserves the value; empty uses the official endpoint. */
                    claudeCodeBaseUrl?: string;
                };
            };
        };
        responses: {
            /** @description Redacted saved user */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["User"];
                };
            };
            403: components["responses"]["Unauthorized"];
        };
    };
    listPlatformAccounts: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Accounts, oldest first, and whether self sign-up is enabled */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        accounts?: components["schemas"]["PlatformAccount"][];
                        signupEnabled?: boolean;
                    };
                };
            };
            /** @description Platform administrator access required */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    createPlatformAccount: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    loginName: string;
                    password: string;
                    /** @description Also grant platform administration */
                    admin?: boolean;
                };
            };
        };
        responses: {
            /** @description Created account */
            201: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["PlatformAccount"];
                };
            };
            /** @description Invalid login name or password */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Platform administrator access or same-origin request required */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Login name already taken */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    resetPlatformAccountPassword: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: number;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    password: string;
                };
            };
        };
        responses: {
            /** @description Account */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["PlatformAccount"];
                };
            };
            /** @description Invalid password or not a password account */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Platform administrator access or same-origin request required */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Unknown account */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    getPlatformCodeBuddyKey: {
        parameters: {
            query?: {
                /** @description Network environment whose models to list in catalog; defaults to the saved one. */
                environment?: "" | "internal" | "ioa";
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Shared key status and the models offered in the environment */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["PlatformCodeBuddyKey"];
                };
            };
            /** @description Platform administrator access required */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    savePlatformCodeBuddyKey: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    /** @description Blank keeps the stored key. */
                    apiKey?: string;
                    /** @description Empty for International, "internal" for China, "ioa" for iOA. */
                    internetEnvironment?: string;
                    models: string[];
                };
            };
        };
        responses: {
            /** @description Saved settings */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["PlatformCodeBuddyKey"];
                };
            };
            /** @description Missing key or models */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Platform administrator access or same-origin request required */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    clearPlatformCodeBuddyKey: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Settings after clearing */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["PlatformCodeBuddyKey"];
                };
            };
            /** @description Platform administrator access or same-origin request required */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listPlatformGitSSHHosts: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Platform registrations */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["PlatformGitSSHHost"][];
                };
            };
            403: components["responses"]["Forbidden"];
        };
    };
    createPlatformGitSSHHost: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["PlatformGitSSHHost"];
            };
        };
        responses: {
            /** @description Saved registration */
            201: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["PlatformGitSSHHost"];
                };
            };
            /** @description Invalid SSH host or public keys */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            403: components["responses"]["Forbidden"];
            /** @description The host and port are already registered */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    deleteStoredPlatformGitSSHHost: {
        parameters: {
            query: {
                /** @description The host field as returned by the list, including any invalid characters in a corrupt record. */
                host: string;
            };
            header: {
                /** @description Quote the revision returned when the registration was read. */
                "If-Match": string;
            };
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Registration removed */
            204: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Invalid host parameter or revision */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            403: components["responses"]["Forbidden"];
            /** @description The registration has changed or been removed */
            412: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description The current registration revision is required */
            428: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    previewPlatformGitSSHHost: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["PlatformGitSSHHost"] | {
                    /** @example git.example.org:2222 */
                    host: string;
                    probe: {
                        /** @description Use an online Runner owned by the requesting administrator. Omit to use the platform server. */
                        runnerId?: string;
                    };
                };
            };
        };
        responses: {
            /** @description Normalized host, public keys, and proposed fingerprints */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["PlatformGitSSHHost"];
                };
            };
            /** @description Invalid host or keys or multiple preview sources */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            403: components["responses"]["Forbidden"];
            /** @description Runner not found */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Runner cannot read an SSH host public key at this time */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Unable to read a valid public key from the SSH host */
            502: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Runner unavailable */
            503: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Runner did not respond in time */
            504: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    updatePlatformGitSSHHost: {
        parameters: {
            query?: never;
            header: {
                /** @description Quote the revision returned when the registration was read or saved. */
                "If-Match": string;
            };
            path: {
                /** @example git.example.org:2222 */
                host: string;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    /** @description One OpenSSH public key per line. */
                    publicKeys: string;
                };
            };
        };
        responses: {
            /** @description Updated registration */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["PlatformGitSSHHost"];
                };
            };
            /** @description Invalid SSH host or public keys */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            403: components["responses"]["Forbidden"];
            /** @description The registration has changed or been removed */
            412: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description The current registration revision is required */
            428: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    deletePlatformGitSSHHost: {
        parameters: {
            query?: never;
            header: {
                /** @description Quote the revision returned when the registration was read or saved. */
                "If-Match": string;
            };
            path: {
                /** @example git.example.org:2222 */
                host: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Registration removed */
            204: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            403: components["responses"]["Forbidden"];
            /** @description The registration has changed or been removed */
            412: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description The current registration revision is required */
            428: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listGitHTTPSHostChoices: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Host and provider options for personal access tokens */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["GitHTTPSHostChoice"][];
                };
            };
            403: components["responses"]["Forbidden"];
        };
    };
    listGitHTTPHostChoices: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Endpoint and provider choices for personal access tokens */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        /** @example http://git.example.org:8080 */
                        host: string;
                        /** @enum {string} */
                        platform: "other";
                    }[];
                };
            };
            403: components["responses"]["Forbidden"];
        };
    };
    listPlatformGitHTTPHosts: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Authorized hosts and ports */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["PlatformGitHTTPHost"][];
                };
            };
            403: components["responses"]["Forbidden"];
        };
    };
    createPlatformGitHTTPHost: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["PlatformGitHTTPHost"];
            };
        };
        responses: {
            /** @description Saved authorization */
            201: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["PlatformGitHTTPHost"];
                };
            };
            /** @description Invalid HTTP host */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            403: components["responses"]["Forbidden"];
            /** @description The HTTP host and port are already authorized */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    deletePlatformGitHTTPHost: {
        parameters: {
            query?: never;
            header: {
                /** @description Quote the revision returned when the authorization was read or saved. */
                "If-Match": string;
            };
            path: {
                /** @example git.example.org:8080 */
                host: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Authorization revoked */
            204: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Invalid host or revision */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            403: components["responses"]["Forbidden"];
            /** @description The registration has changed or been removed */
            412: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description The current registration revision is required */
            428: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listPlatformGitHTTPSHosts: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Host authorizations and approved addresses */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["PlatformGitHTTPSHost"][];
                };
            };
            403: components["responses"]["Forbidden"];
        };
    };
    createPlatformGitHTTPSHost: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["PlatformGitHTTPSHost"];
            };
        };
        responses: {
            /** @description Saved authorization */
            201: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["PlatformGitHTTPSHost"];
                };
            };
            /** @description Invalid host or addresses */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            403: components["responses"]["Forbidden"];
            /** @description The host and port are already authorized */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    previewPlatformGitHTTPSHost: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["GitHTTPSHostChoice"] & {
                    /** @description IP addresses to validate for review. Omit to resolve the hostname with DNS. */
                    addresses?: string[];
                };
            };
        };
        responses: {
            /** @description Normalized host, provider, and IP addresses */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["PlatformGitHTTPSHost"];
                };
            };
            /** @description Invalid host */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            403: components["responses"]["Forbidden"];
            /** @description No valid addresses could be resolved */
            502: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    updatePlatformGitHTTPSHost: {
        parameters: {
            query?: never;
            header: {
                /** @description Quote the revision returned when the authorization was read or saved. */
                "If-Match": string;
            };
            path: {
                /** @example gitlab.example.org:8443 */
                host: string;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    /** @enum {string} */
                    platform: "github" | "gitlab" | "other";
                    addresses: string[];
                };
            };
        };
        responses: {
            /** @description Updated authorization */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["PlatformGitHTTPSHost"];
                };
            };
            /** @description Invalid addresses or revision */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            403: components["responses"]["Forbidden"];
            /** @description The authorization has changed or been removed */
            412: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description The current authorization revision is required */
            428: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    deletePlatformGitHTTPSHost: {
        parameters: {
            query?: never;
            header: {
                /** @description Quote the revision returned when the authorization was read or saved. */
                "If-Match": string;
            };
            path: {
                /** @example gitlab.example.org:8443 */
                host: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Authorization removed */
            204: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            403: components["responses"]["Forbidden"];
            /** @description The authorization has changed or been removed */
            412: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description The current authorization revision is required */
            428: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listBusinessDomains: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Domain catalog, per-domain canManage/canView, canAdmin and userId */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        items?: {
                            domain?: components["schemas"]["BusinessDomain"];
                            canManage?: boolean;
                            canView?: boolean;
                        }[];
                        canAdmin?: boolean;
                        /** Format: int64 */
                        userId?: number;
                    };
                };
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    saveBusinessDomain: {
        parameters: {
            query?: {
                /** @description Reject an existing ID with 409 instead of updating it. */
                createOnly?: boolean;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["BusinessDomain"];
            };
        };
        responses: {
            /** @description Saved domain */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["BusinessDomain"];
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            /** @description Caller cannot manage this domain or change protected grants */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Duplicate name or concurrent update */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    getBusinessDomainReport: {
        parameters: {
            query?: {
                /** @description Domain ID, all, or unclassified */
                businessDomainId?: string;
                from?: string;
                to?: string;
                grain?: "day" | "week" | "month";
                /** @description IANA timezone for delivery and MR trend buckets, for example Asia/Shanghai. Run usage trends retain their existing UTC buckets. */
                timeZone?: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Current-attribution summary, delivery summary, trend, project contributions and business-domain distribution; excludes run, user and log details */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["BusinessDomainReport"];
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            /** @description Domain aggregate access not granted */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            404: components["responses"]["NotFound"];
        };
    };
    assignProjectBusinessDomain: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                projectId: string;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    /** @description Empty string clears the assignment */
                    businessDomainId: string;
                    /** @description Previously observed assignment; empty for unclassified */
                    expectedDomainId: string;
                    reason?: string;
                };
            };
        };
        responses: {
            200: components["responses"]["Project"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            /** @description Owner or platform admin access required */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            404: components["responses"]["NotFound"];
            /** @description Project assignment changed; refresh before retrying */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    getProjectBusinessDomainHistory: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                projectId: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Last 100 assignment changes, newest first */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["BusinessDomainAssignment"][];
                };
            };
            401: components["responses"]["Unauthorized"];
            /** @description Project owner or platform admin access required */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            404: components["responses"]["NotFound"];
        };
    };
    listProjects: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["ProjectList"];
            401: components["responses"]["Unauthorized"];
        };
    };
    upsertProject: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: components["requestBodies"]["Project"];
        responses: {
            200: components["responses"]["Project"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            /** @description The member list has changed or membersVersion is missing. Reload the project before retrying. */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    createProject: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: components["requestBodies"]["Project"];
        responses: {
            200: components["responses"]["Project"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    getProject: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                projectId: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Project"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    deleteProject: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                projectId: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Project"];
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            404: components["responses"]["NotFound"];
            409: components["responses"]["Conflict"];
        };
    };
    restoreProject: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                projectId: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Project"];
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            404: components["responses"]["NotFound"];
        };
    };
    createProjectJoinRequest: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                projectId: string;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    /**
                     * @default member
                     * @enum {string}
                     */
                    role?: "member" | "viewer";
                    reason?: string;
                };
            };
        };
        responses: {
            200: components["responses"]["ProjectJoinRequest"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            /** @description Already a member or a pending request exists */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listProjectJoinRequests: {
        parameters: {
            query?: {
                projectId?: string;
                status?: "pending" | "approved" | "rejected" | "withdrawn";
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Join requests */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["ProjectJoinRequest"][];
                };
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    approveProjectJoinRequest: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                requestId: number;
            };
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": {
                    /**
                     * @description Granted role; defaults to the requested role. Only owners and platform admins grant maintainer.
                     * @enum {string}
                     */
                    role?: "maintainer" | "member" | "viewer";
                };
            };
        };
        responses: {
            200: components["responses"]["ProjectJoinRequest"];
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            404: components["responses"]["NotFound"];
            /** @description Request is no longer pending or the applicant is already a project owner or member */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    rejectProjectJoinRequest: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                requestId: number;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["ProjectJoinRequest"];
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            404: components["responses"]["NotFound"];
            /** @description Request is no longer pending */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    withdrawProjectJoinRequest: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                requestId: number;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["ProjectJoinRequest"];
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            404: components["responses"]["NotFound"];
            /** @description Request is no longer pending */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listRepositories: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Repository list */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Repository"][];
                };
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    upsertRepository: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: components["requestBodies"]["Repository"];
        responses: {
            200: components["responses"]["Repository"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    createRepository: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: components["requestBodies"]["Repository"];
        responses: {
            200: components["responses"]["Repository"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    deleteRepository: {
        parameters: {
            query: {
                id: components["parameters"]["RepositoryIdQuery"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Status"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    getRepository: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                repositoryId: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Repository"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    listIssues: {
        parameters: {
            query?: {
                /** @description When set, only issues belonging to this project are returned. */
                projectId?: string;
                /** @description Filter by issue status. Comma-separated values are OR-matched. */
                status?: string;
                /** @description Filter by source (local, gongfeng, tapd). Comma-separated values are OR-matched. */
                source?: string;
                /** @description Case-insensitive match against title, id, number, or external id. */
                q?: string;
                /** @description When omitted, the response is Issue[]. When set, the response is a page object and limit is capped at 200. */
                limit?: number;
                offset?: number;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Issue list, or a page when limit is set */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Issue"][] | components["schemas"]["IssueListPage"];
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    upsertIssue: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: components["requestBodies"]["Issue"];
        responses: {
            200: components["responses"]["Issue"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    createIssue: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: components["requestBodies"]["Issue"];
        responses: {
            200: components["responses"]["Issue"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    importTAPDIssue: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    projectId: string;
                    /** @description TAPD story/bug/task detail URL or shared title and link; multiple different work items are rejected */
                    url: string;
                    /** @description Existing work branch to continue directly for a single repository; empty creates a new work branch from its configured main branch; omitted preserves the selection when reimporting with the same repositories */
                    baseBranch?: string;
                    /** @description Existing work branches keyed by bound repository ID; overrides baseBranch. Empty or unlisted branches create new work branches from each repository's configured main branch. Omitted preserves selections for retained repositories on reimport; an empty object clears all selections. */
                    repositoryBranches?: {
                        [key: string]: string;
                    };
                    /** @description LOOP to bind on import; omitted uses the project default requirement workflow */
                    workflowId?: string;
                    /** @description Primary repository; at least one of repositoryId or repositoryIds is required */
                    repositoryId?: string;
                    /** @description Repositories to bind; import is rejected if none are selected */
                    repositoryIds?: string[];
                };
            };
        };
        responses: {
            200: components["responses"]["Issue"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    resyncTAPDIssue: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Issue"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    getIssue: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Issue and comments */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        issue: components["schemas"]["Issue"];
                        comments: components["schemas"]["IssueComment"][];
                    };
                };
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    deleteIssue: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Local issue deleted */
            204: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            /** @description Issue has successful execution history or is clarifying or executing a LOOP */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    createIssueComment: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["IssueComment"];
            };
        };
        responses: {
            200: components["responses"]["Ok"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    listIssueRuns: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["RunList"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    listIssueClarificationModels: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Executors and models available for issue clarification */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": paths["/api/assistant/models"]["get"]["responses"]["200"]["content"]["application/json"];
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            404: components["responses"]["NotFound"];
        };
    };
    attachIssueClarify: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Server-Sent Events stream */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            404: components["responses"]["NotFound"];
        };
    };
    chatClarifyIssue: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        requestBody: components["requestBodies"]["ChatClarify"];
        responses: {
            200: components["responses"]["ClarifyResult"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            500: components["responses"]["ServerError"];
            504: components["responses"]["GatewayTimeout"];
        };
    };
    cancelIssueClarify: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Cancellation result */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        cancelled?: boolean;
                    };
                };
            };
            404: components["responses"]["NotFound"];
        };
    };
    saveIssueClarification: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    summary?: string;
                    ready?: boolean;
                    history?: components["schemas"]["ClarificationMessage"][];
                    questions?: components["schemas"]["ClarificationQuestion"][];
                    retry?: boolean;
                };
            };
        };
        responses: {
            200: components["responses"]["Issue"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    reopenIssue: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Issue"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            409: components["responses"]["Conflict"];
        };
    };
    dispatchIssue: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                issueId: components["parameters"]["IssueId"];
            };
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": {
                    /** @default false */
                    rerun?: boolean;
                    workflowId?: string;
                    /** @description Explicit Runner for fixed execution. */
                    runnerId?: string;
                    /** @description Stable caller-generated key for this dispatch intent. */
                    dispatchKey?: string;
                };
            };
        };
        responses: {
            /** @description Original task receipt for a committed or replayed dispatch */
            201: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Task"];
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            404: components["responses"]["NotFound"];
            409: components["responses"]["Conflict"];
            /** @description The original execution was retired. */
            410: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description The dispatch association could not be verified. */
            503: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    chatClarifyDraft: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: components["requestBodies"]["ChatClarify"];
        responses: {
            200: components["responses"]["ClarifyResult"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            500: components["responses"]["ServerError"];
            504: components["responses"]["GatewayTimeout"];
        };
    };
    cancelChatClarification: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Cancellation result */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        cancelled: boolean;
                    };
                };
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    listTasks: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Task list */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Task"][];
                };
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    getTask: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                taskId: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Task */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Task"];
                };
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    listAgents: {
        parameters: {
            query?: {
                /** @description Return roles owned by this project plus roles explicitly shared by other projects. */
                projectId?: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Agent definitions */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["AgentDefinition"][];
                };
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    upsertAgent: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: components["requestBodies"]["Agent"];
        responses: {
            /** @description Stored agent */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["AgentDefinition"];
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    getAgent: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                agentId: components["parameters"]["AgentId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Agent definition */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["AgentDefinition"];
                };
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    deleteAgent: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                agentId: components["parameters"]["AgentId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Agent deleted */
            204: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            409: components["responses"]["Conflict"];
        };
    };
    listAgentRevisions: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                agentId: components["parameters"]["AgentId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["RevisionList"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    getAgentRevision: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                agentId: components["parameters"]["AgentId"];
                revisionId: components["parameters"]["RevisionId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Agent definition revision */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["DefinitionRevision"];
                };
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    restoreAgentRevision: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                agentId: components["parameters"]["AgentId"];
                revisionId: components["parameters"]["RevisionId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Restored agent */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["AgentDefinition"];
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    listRules: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["AssetList"];
            401: components["responses"]["Unauthorized"];
        };
    };
    upsertRule: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: components["requestBodies"]["RuleAsset"];
        responses: {
            200: components["responses"]["Ok"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    deleteRule: {
        parameters: {
            query: {
                id: components["parameters"]["AssetIdQuery"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Rule deleted */
            204: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            409: components["responses"]["Conflict"];
        };
    };
    listSkills: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["AssetList"];
            401: components["responses"]["Unauthorized"];
        };
    };
    upsertSkill: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: components["requestBodies"]["SkillAsset"];
        responses: {
            200: components["responses"]["Ok"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    deleteSkill: {
        parameters: {
            query: {
                id: components["parameters"]["AssetIdQuery"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Skill deleted */
            204: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            409: components["responses"]["Conflict"];
        };
    };
    listSkillhubSkills: {
        parameters: {
            query?: {
                keyword?: string;
                category?: string;
                sortBy?: "downloads" | "score" | "updated_at";
                page?: number;
                pageSize?: number;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description {total, page, pageSize, items:[{slug, namespace, name, description, iconUrl, category, version, ownerName, homepage, downloads, stars, labels, verified, updatedAt}]} */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            429: components["responses"]["SkillhubUnavailable"];
            502: components["responses"]["SkillhubUnavailable"];
            504: components["responses"]["SkillhubUnavailable"];
        };
    };
    listSkillhubCategories: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description {items:[{key, name}]} */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            401: components["responses"]["Unauthorized"];
            502: components["responses"]["SkillhubUnavailable"];
        };
    };
    getSkillhubSkill: {
        parameters: {
            query?: {
                /** @description SkillHub publisher handle; slugs are only unique within a namespace */
                namespace?: components["parameters"]["SkillhubNamespace"];
            };
            header?: never;
            path: {
                slug: components["parameters"]["SkillhubSlug"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description {skill, latestVersion, owner, securityReports} */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            404: components["responses"]["NotFound"];
            502: components["responses"]["SkillhubUnavailable"];
        };
    };
    listSkillhubSkillVersions: {
        parameters: {
            query?: {
                /** @description SkillHub publisher handle; slugs are only unique within a namespace */
                namespace?: components["parameters"]["SkillhubNamespace"];
            };
            header?: never;
            path: {
                slug: components["parameters"]["SkillhubSlug"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description {versions:[{version, changelog, createdAt, securityReports?:{<vendor>:{status, statusText, reportUrl, safe}}}]} */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            404: components["responses"]["NotFound"];
        };
    };
    listSkillhubSkillFiles: {
        parameters: {
            query?: {
                /** @description SkillHub publisher handle; slugs are only unique within a namespace */
                namespace?: components["parameters"]["SkillhubNamespace"];
                /** @description Defaults to the latest version */
                version?: components["parameters"]["SkillhubVersion"];
            };
            header?: never;
            path: {
                slug: components["parameters"]["SkillhubSlug"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description {version, files:[{path, size, sha256}]} */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            404: components["responses"]["NotFound"];
        };
    };
    previewSkillhubSkillFile: {
        parameters: {
            query: {
                /** @description SkillHub publisher handle; slugs are only unique within a namespace */
                namespace?: components["parameters"]["SkillhubNamespace"];
                /** @description Defaults to the latest version */
                version?: components["parameters"]["SkillhubVersion"];
                path: string;
            };
            header?: never;
            path: {
                slug: components["parameters"]["SkillhubSlug"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description {path, size, previewable:true, content} or {path, previewable:false, reason} */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            400: components["responses"]["BadRequest"];
            404: components["responses"]["NotFound"];
        };
    };
    getSkillhubSkillEvaluation: {
        parameters: {
            query?: {
                /** @description SkillHub publisher handle; slugs are only unique within a namespace */
                namespace?: components["parameters"]["SkillhubNamespace"];
            };
            header?: never;
            path: {
                slug: components["parameters"]["SkillhubSlug"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description {available:true, dimensions, summary, userSummary, updatedAt} or {available:false} when SkillHub has no evaluation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    installSkillhubSkill: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    slug: string;
                    namespace?: string;
                    /** @description Defaults to the latest version */
                    version?: string;
                    projectId: string;
                    /** @description Defaults to slug */
                    id?: string;
                    name?: string;
                };
            };
        };
        responses: {
            /** @description Installed SkillDefinition */
            201: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            400: components["responses"]["BadRequest"];
            404: components["responses"]["NotFound"];
            409: components["responses"]["Conflict"];
            422: components["responses"]["SkillhubUnavailable"];
            502: components["responses"]["SkillhubUnavailable"];
            504: components["responses"]["SkillhubUnavailable"];
        };
    };
    updateSkillhubSkill: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    skillId: string;
                    /** @description Defaults to the latest version */
                    version?: string;
                };
            };
        };
        responses: {
            /** @description Updated SkillDefinition */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            400: components["responses"]["BadRequest"];
            404: components["responses"]["NotFound"];
            422: components["responses"]["SkillhubUnavailable"];
            502: components["responses"]["SkillhubUnavailable"];
        };
    };
    listKnowledgeConnectors: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["AssetList"];
            401: components["responses"]["Unauthorized"];
        };
    };
    listMcpServers: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["AssetList"];
            401: components["responses"]["Unauthorized"];
        };
    };
    upsertMcpServer: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: components["requestBodies"]["MCPServerAsset"];
        responses: {
            200: components["responses"]["Ok"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    importMcpServers: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": unknown;
            };
        };
        responses: {
            /** @description Import result */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        imported: number;
                        servers: components["schemas"]["OpenObject"][];
                    };
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    uploadMcpFiles: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "multipart/form-data": {
                    files?: string[];
                    paths?: string[];
                };
            };
        };
        responses: {
            /** @description Updated MCP definition */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    downloadMcpFile: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
                path: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description MCP file content */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    deleteMcpFile: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
                path: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Updated MCP definition */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    listExecutors: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["AssetList"];
            401: components["responses"]["Unauthorized"];
        };
    };
    listExecutorModels: {
        parameters: {
            query?: {
                /** @description Resolve `configured` against the execution machine a LOOP in this project uses, which is the caller's project default before the personal default. Omit it for personal LOOPs. */
                projectId?: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Model catalog keyed by CLI id */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
        };
    };
    listSandboxProfiles: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["AssetList"];
            401: components["responses"]["Unauthorized"];
        };
    };
    upsertSandboxProfile: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: components["requestBodies"]["SandboxProfile"];
        responses: {
            200: components["responses"]["Ok"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
        };
    };
    deleteSandbox: {
        parameters: {
            query: {
                id: components["parameters"]["AssetIdQuery"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Sandbox profile deleted */
            204: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            409: components["responses"]["Conflict"];
        };
    };
    listWorkflows: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["WorkflowList"];
            401: components["responses"]["Unauthorized"];
        };
    };
    upsertWorkflow: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: components["requestBodies"]["Workflow"];
        responses: {
            200: components["responses"]["Workflow"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            409: components["responses"]["Conflict"];
        };
    };
    getWorkflow: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                workflowId: components["parameters"]["WorkflowId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Workflow"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    deleteWorkflow: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                workflowId: components["parameters"]["WorkflowId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Workflow deleted */
            204: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            409: components["responses"]["Conflict"];
        };
    };
    listWorkflowRevisions: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                workflowId: components["parameters"]["WorkflowId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["RevisionList"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    getWorkflowRevision: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                workflowId: components["parameters"]["WorkflowId"];
                revisionId: components["parameters"]["RevisionId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Workflow revision */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["DefinitionRevision"];
                };
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    restoreWorkflowRevision: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                workflowId: components["parameters"]["WorkflowId"];
                revisionId: components["parameters"]["RevisionId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Workflow"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    publishWorkflow: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                workflowId: components["parameters"]["WorkflowId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Workflow"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    cloneWorkflow: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                workflowId: components["parameters"]["WorkflowId"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    id: string;
                    name: string;
                    owner?: string;
                    /** @description Target project. Empty or omitted retains the source project; generic templates require a target project. */
                    projectId?: string;
                    /** @description Use this fixed sandbox in the copy. */
                    sandboxProfileId?: string;
                    /** @description Choose a sandbox at runtime. With neither option supplied, inherit the source LOOP setting. */
                    autoSelectSandbox?: boolean;
                };
            };
        };
        responses: {
            201: components["responses"]["Workflow"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    listWorkflowMetrics: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Workflow metrics */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["WorkflowMetrics"][];
                };
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    getAnalytics: {
        parameters: {
            query?: {
                projectId?: string;
                workflowId?: string;
                from?: string;
                to?: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Analytics snapshot */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["AnalyticsSnapshot"];
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    getObservabilitySpec: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Public observability vocabulary and adapters */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OpenObject"];
                };
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    listRuns: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["RunList"];
            401: components["responses"]["Unauthorized"];
        };
    };
    startRun: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    workflowId: string;
                    input?: string;
                    projectId?: string;
                };
            };
        };
        responses: {
            201: components["responses"]["Run"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
        };
    };
    getRun: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Run"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    deleteRun: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Status"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    downloadRunPreview: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Complete static site ZIP attachment */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/zip": string;
                };
            };
            /** @description Requested range of the ZIP attachment */
            206: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/zip": string;
                };
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            /** @description Preview has not finished archiving */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Preview has expired or been deleted */
            410: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            500: components["responses"]["ServerError"];
        };
    };
    listRunTelemetry: {
        parameters: {
            query?: {
                nodeId?: components["parameters"]["NodeIdQuery"];
                adapter?: string;
                after?: components["parameters"]["After"];
                before?: components["parameters"]["Before"];
                limit?: components["parameters"]["Limit"];
            };
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Cursor-paged telemetry */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["TelemetryPage"];
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    listRunLogs: {
        parameters: {
            query?: {
                nodeId?: components["parameters"]["NodeIdQuery"];
                after?: components["parameters"]["After"];
                before?: components["parameters"]["Before"];
                limit?: components["parameters"]["Limit"];
            };
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Cursor-paged logs */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["LogPage"];
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    downloadRunLogs: {
        parameters: {
            query?: {
                nodeId?: components["parameters"]["NodeIdQuery"];
            };
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Plain-text worker log export */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "text/plain": string;
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    controlRunWorkspaceTerminal: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    /** @enum {string} */
                    operation: "open" | "read" | "input" | "resize" | "close";
                    id?: string;
                    data?: string;
                    cols?: number;
                    rows?: number;
                };
            };
        };
        responses: {
            /** @description Terminal identifier and new output */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        id?: string;
                        /** Format: byte */
                        data?: string;
                        exited?: boolean;
                    };
                };
            };
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            /** @description Execution not stopped */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    getRunWorkspace: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Workspace availability and change summary */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RunWorkspace"];
                };
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    getRunWorkspaceRestoreStatus: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Restore status (idle, restoring, ready or failed), optional startedAt and error */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            403: components["responses"]["Forbidden"];
            404: components["responses"]["NotFound"];
        };
    };
    restoreRunWorkspace: {
        parameters: {
            query?: never;
            header?: {
                Prefer?: string;
            };
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Ok"];
            /** @description Background restoration accepted; poll GET on this path */
            202: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            403: components["responses"]["Forbidden"];
            409: components["responses"]["Conflict"];
        };
    };
    listRunWorkspaceTree: {
        parameters: {
            query?: {
                path?: string;
            };
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Flat workspace tree, capped at 4000 entries */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        entries: components["schemas"]["WorkspaceEntry"][];
                        truncated: boolean;
                    };
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            /** @description Workspace is unavailable because its owner instance or remote Runner cannot currently be reached */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Workspace is no longer available */
            410: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    getRunWorkspaceFile: {
        parameters: {
            query: {
                path: string;
            };
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Text file content, limited to 1 MiB */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        path: string;
                        content: string;
                        /** Format: int64 */
                        size: number;
                    };
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            /** @description Workspace is unavailable because its owner instance or remote Runner cannot currently be reached */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Workspace is no longer available */
            410: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    getRunWorkspaceDiff: {
        parameters: {
            query?: {
                path?: string;
            };
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Git diff plus base and working-tree content for a file, capped at 1 MiB */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        diff: string;
                        /** @description File content at HEAD when path is provided */
                        original?: string;
                        /** @description Current workspace content when path is provided */
                        modified?: string;
                        truncated: boolean;
                    };
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            /** @description Workspace is unavailable because its owner instance or remote Runner cannot currently be reached */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Workspace is no longer available */
            410: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    searchRunWorkspace: {
        parameters: {
            query: {
                q: string;
            };
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Up to 100 matching lines from at most 20 MiB of text files */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        results: components["schemas"]["WorkspaceSearchResult"][];
                        truncated: boolean;
                    };
                };
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            /** @description Workspace is unavailable because its owner instance or remote Runner cannot currently be reached */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Workspace is no longer available */
            410: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    streamRun: {
        parameters: {
            query?: {
                after?: components["parameters"]["After"];
                logsAfter?: number;
            };
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description SSE run updates with run, telemetryDelta, and logDelta payloads */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "text/event-stream": string;
                };
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            500: components["responses"]["ServerError"];
        };
    };
    getRunArtifact: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
                artifactId: components["parameters"]["ArtifactId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Artifact content using its stored media type */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "text/plain": string;
                    "text/markdown": string;
                    "application/json": unknown;
                };
            };
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    approveRunNode: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody: components["requestBodies"]["NodeAction"];
        responses: {
            200: components["responses"]["Ok"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            409: components["responses"]["Conflict"];
        };
    };
    passFailedRunNode: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody: components["requestBodies"]["NodeAction"];
        responses: {
            200: components["responses"]["Ok"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            409: components["responses"]["Conflict"];
        };
    };
    rejectRunNode: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    nodeId: string;
                    targetId?: string;
                    reason: string;
                };
            };
        };
        responses: {
            200: components["responses"]["Ok"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            409: components["responses"]["Conflict"];
        };
    };
    retryRunNode: {
        parameters: {
            query?: never;
            header?: {
                Prefer?: string;
            };
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    nodeId: string;
                    reason?: string;
                };
            };
        };
        responses: {
            200: components["responses"]["Ok"];
            /** @description Workspace restoration accepted (Prefer respond-async); poll restore status before repeating the decision */
            202: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            409: components["responses"]["Conflict"];
        };
    };
    declineRunRetry: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody: components["requestBodies"]["NodeAction"];
        responses: {
            200: components["responses"]["Ok"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    cancelRun: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Ok"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    pauseRun: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Ok"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    resumePausedRun: {
        parameters: {
            query?: never;
            header?: {
                Prefer?: string;
            };
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    context?: string;
                };
            };
        };
        responses: {
            200: components["responses"]["Ok"];
            /** @description Workspace restoration accepted; poll restore status before resuming */
            202: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            409: components["responses"]["Conflict"];
        };
    };
    refreshPausedRunSOP: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Ok"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    getRunEval: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Ok"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    startRunEval: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": {
                    model?: string;
                };
            };
        };
        responses: {
            202: components["responses"]["Ok"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            409: components["responses"]["Conflict"];
        };
    };
    listRunEvals: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Ok"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    streamRunEval: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Ok"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    applyRunEval: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                runId: components["parameters"]["RunId"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    evalId?: string;
                    recommendationIds?: string[];
                };
            };
        };
        responses: {
            200: components["responses"]["Ok"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            409: components["responses"]["Conflict"];
        };
    };
    getSyncConfig: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["SyncConfig"];
            401: components["responses"]["Unauthorized"];
        };
    };
    updateSyncConfig: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: components["requestBodies"]["SyncConfig"];
        responses: {
            200: components["responses"]["SyncConfig"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    createSyncConfig: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: components["requestBodies"]["SyncConfig"];
        responses: {
            200: components["responses"]["SyncConfig"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    startSync: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Sync accepted */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        status: string;
                        syncing: boolean;
                    };
                };
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    listSyncLogs: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Sync logs */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["SyncLog"][];
                };
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    getSyncStatus: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Sync status, config, and recent logs */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        syncing: boolean;
                        config: components["schemas"]["SyncConfig"];
                        logs: components["schemas"]["SyncLog"][];
                    };
                };
            };
            401: components["responses"]["Unauthorized"];
        };
    };
    createExternalIssue: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    issueId: string;
                    /** @enum {string} */
                    target: "gongfeng" | "tapd";
                };
            };
        };
        responses: {
            200: components["responses"]["Issue"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    listNotificationBots: {
        parameters: {
            query: {
                projectId: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Public Bot records, without credentials */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": Record<string, never>[];
                };
            };
            /** @description Project membership required */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    createNotificationBot: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["NotificationBotInput"];
            };
        };
        responses: {
            /** @description Stored Bot, without credentials */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Invalid input, `credential_invalid`, `tenant_required` or `immutable_field` */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description `receive_slot_taken` (application already receives in another configuration) or `channel_not_ready` */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description `credential_key_missing` or `bot_maintenance` */
            503: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    updateNotificationBot: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["NotificationBotInput"];
            };
        };
        responses: {
            /** @description Stored Bot */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Invalid input or `immutable_field` */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description `config_changed`, `receive_slot_taken` or `channel_not_ready` */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description `credential_key_missing` or `bot_maintenance` */
            503: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    deleteNotificationBot: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Deleted */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description `bot_maintenance` */
            503: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    inspectBotInteractions: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Connection status, recent conversations and messages; credentials excluded. Messages whose text was removed by the retention cleanup carry `bodyPurgedAt` and empty `content`/`reply`; they cannot be sent again. DingTalk messages carry `pushResendAvailable`. */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Bot management permission required */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    getNotificationBotTenant: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Confirmation state */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description `channel_not_ready` (WeCom has no enterprise confirmation) */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    confirmNotificationBotTenant: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    tenantKey?: string;
                    configVersion: number;
                    rediscover?: boolean;
                };
            };
        };
        responses: {
            /** @description Stored Bot with `tenantState=locked` (or `awaiting_confirmation` after rediscover) */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Same-origin browser request and Bot management permission required */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description `config_changed` or `tenant_candidate_mismatch` */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listPendingBotInteractions: {
        parameters: {
            query: {
                projectId: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Interactions in `reply_unknown` or `reply_failed` */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Bot creator or project maintainer required */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    confirmBotInteraction: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                interactionId: string;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["BotManualAction"];
            };
        };
        responses: {
            /** @description Interaction now `replied` with `receiptSource=manual`; a repeated actionKey returns the same result */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description `state_conflict` */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    resendBotInteraction: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                interactionId: string;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["BotManualAction"];
            };
        };
        responses: {
            /** @description Interaction back in `ready` with `deliveryGeneration` + 1; a repeated actionKey returns the same generation */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description `bot_deleted`, `route_expired` or `state_conflict` */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    pushResendBotInteraction: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                interactionId: string;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["BotManualAction"];
            };
        };
        responses: {
            /** @description Interaction back in `ready` with `sendRoute=push` and `deliveryGeneration` + 1; a repeated actionKey returns the same result */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description `push_target_unverified`, `bot_deleted` or `state_conflict` */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    verifyBotPushTarget: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    /** @description Sender ID of the bound member (Feishu open_id */
                    targetId: string;
                };
            };
        };
        responses: {
            /** @description Verified target */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description `push_target_unverified` or `push_target_unavailable` */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description `push_trial_failed`; `outcome` is `rejected`, `not_delivered` or `unknown` */
            502: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listNotificationBotSessions: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description `{sessions, total}` */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description `push_target_unavailable` (enterprise not confirmed) */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    testNotificationBot: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Test sent */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description `push_target_unavailable` */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description `push_trial_failed` */
            502: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listNotificationDeliveries: {
        parameters: {
            query: {
                projectId: string;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Deliveries, newest first */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    retryNotificationDelivery: {
        parameters: {
            query: {
                projectId: string;
            };
            header?: never;
            path: {
                deliveryId: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Delivery back in `pending` */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description The delivery cannot be retried */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    confirmNotificationDelivery: {
        parameters: {
            query: {
                projectId: string;
            };
            header?: never;
            path: {
                deliveryId: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description `{"ok": true}`; delivery now `sent` with `receiptSource=manual` */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Only `send_unknown` deliveries can be confirmed */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    getBotDraft: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Draft summary, operations and results */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Unknown draft or another user's draft */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    confirmBotDraft: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: {
            content: {
                "application/json": {
                    choices?: {
                        /** @description Position of the draft in the operation list */
                        index?: number;
                        workflowId?: string;
                        start?: boolean;
                    }[];
                };
            };
        };
        responses: {
            /** @description Draft after the confirmation (or its current state) */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Cross-origin request */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description `draft_invalidated`; the draft was cancelled and `draft` carries the reason */
            409: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    cancelBotDraft: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Draft in its current state */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listBotUserBindings: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Bindings belonging to the interactive browser user */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Interactive browser login required */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    revokeBotUserBinding: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Revoked; outstanding challenges invalidated */
            204: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Interactive browser login required */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Same-origin browser request required */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Binding does not belong to the current user */
            404: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    claimBotUserBinding: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    token: string;
                };
            };
        };
        responses: {
            /** @description Login name, status, browser-only confirmation command, and channel, Bot, project and masked sender of the link */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Expired, invalid or already claimed challenge */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Interactive browser login required; Bearer tokens rejected */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Same-origin browser request required */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    botUserBindingStatus: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    token: string;
                };
            };
        };
        responses: {
            /** @description Current challenge status and login name; no confirmation code */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Expired, invalid or claimed by another account */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Interactive browser login required */
            401: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    previewNotification: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    projectId: string;
                    binding: components["schemas"]["NotificationBinding"];
                    /** @enum {string} */
                    sourceType?: "run" | "schedule_job" | "assistant_task";
                };
            };
        };
        responses: {
            /** @description Preview content and its source */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            /** @description Invalid template */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listScheduleJobs: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["ScheduleJobList"];
            401: components["responses"]["Unauthorized"];
        };
    };
    upsertScheduleJob: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: components["requestBodies"]["ScheduleJob"];
        responses: {
            200: components["responses"]["ScheduleJob"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    createScheduleJob: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: components["requestBodies"]["ScheduleJob"];
        responses: {
            200: components["responses"]["ScheduleJob"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
        };
    };
    deleteScheduleJob: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                jobId: components["parameters"]["JobId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            200: components["responses"]["Ok"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
        };
    };
    runScheduleJob: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                jobId: components["parameters"]["JobId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            202: components["responses"]["ScheduleJob"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            404: components["responses"]["NotFound"];
            409: components["responses"]["Conflict"];
        };
    };
    setScheduleJobEnabled: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                jobId: components["parameters"]["JobId"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    enabled: boolean;
                };
            };
        };
        responses: {
            200: components["responses"]["ScheduleJob"];
            400: components["responses"]["BadRequest"];
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            404: components["responses"]["NotFound"];
        };
    };
    listScheduleJobExecutions: {
        parameters: {
            query?: {
                projectId?: string;
                jobId?: string;
                status?: "running" | "success" | "failed" | "waiting";
                traceId?: string;
                limit?: number;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Executions */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["ScheduleJobExecution"][];
                };
            };
            401: components["responses"]["Unauthorized"];
            /** @description jobId belongs to a project the caller cannot read */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    scheduleJobExecutionDashboard: {
        parameters: {
            query: {
                projectId: string;
                jobId?: string;
                status?: "running" | "success" | "failed" | "waiting";
                /** @description Only executions started at or after this time */
                since?: string;
                /** @description Case-insensitive search in job name and ID */
                q?: string;
                offset?: number;
                limit?: number;
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Dashboard page */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": {
                        items?: components["schemas"]["ScheduleJobExecution"][];
                        total?: number;
                        overview?: {
                            current?: components["schemas"]["ScheduleExecutionWindow"];
                            previous?: components["schemas"]["ScheduleExecutionWindow"];
                            /** Format: date-time */
                            since?: string;
                        };
                        /** @description Executions kept for the project */
                        records?: number;
                        /** @description Failed executions of the project in the current window */
                        recentFailed?: number;
                    };
                };
            };
            /** @description projectId missing or since is not RFC 3339 */
            400: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
            401: components["responses"]["Unauthorized"];
            /** @description jobId belongs to a project the caller cannot read */
            403: {
                headers: {
                    [name: string]: unknown;
                };
                content?: never;
            };
        };
    };
    listSharedScheduleTasks: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Latest immutable definition for each shared task, without credentials or project notifications */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["SharedScheduleVersion"][];
                };
            };
        };
    };
    listSharedScheduleVersions: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Published versions, retained while subscriptions can reference them */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["SharedScheduleVersion"][];
                };
            };
            404: components["responses"]["NotFound"];
        };
    };
    publishSharedScheduleVersion: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                id: string;
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": {
                    name?: string;
                    description?: string;
                    /** @description Template with {{params.name}} placeholders; defaults to source task prompt */
                    prompt?: string;
                    parameters?: components["schemas"]["ScheduleParameter"][];
                    changeNote?: string;
                    /** @description 0 for first publication, otherwise the latest published version */
                    baseVersion: number;
                };
            };
        };
        responses: {
            /** @description Newly published immutable version */
            201: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["SharedScheduleVersion"];
                };
            };
            400: components["responses"]["BadRequest"];
            403: components["responses"]["Forbidden"];
            404: components["responses"]["NotFound"];
            409: components["responses"]["Conflict"];
        };
    };
}
