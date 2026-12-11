package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/openspecfile"
)

type apiClient struct{ base, token string }

var cliHTTP = &http.Client{Timeout: 20 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func newClient(raw, token string) (apiClient, error) {
	u, err := url.Parse(raw)
	if err != nil || u == nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return apiClient{}, errors.New("invalid Hub URL")
	}
	if u.Scheme != "https" {
		ip := net.ParseIP(u.Hostname())
		if u.Scheme != "http" || (u.Hostname() != "localhost" && (ip == nil || !ip.IsLoopback())) {
			return apiClient{}, errors.New("use HTTPS for remote Hub connections")
		}
	}
	return apiClient{strings.TrimRight(u.String(), "/"), token}, nil
}

func (c apiClient) call(ctx context.Context, method, path string, input, out any) error {
	var body io.Reader
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+hub.APIPrefix+path, body)
	if err != nil {
		return err
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := cliHTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	dec := json.NewDecoder(io.LimitReader(resp.Body, 16<<20))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var fault hub.Fault
		if err := dec.Decode(&fault); err != nil || fault.Code == "" {
			return fmt.Errorf("Hub returned HTTP %d", resp.StatusCode)
		}
		return &fault
	}
	return dec.Decode(out)
}

// postWithReceipt retries the same keyed request after an ambiguous response.
func (c apiClient) postWithReceipt(ctx context.Context, path string, input, out any) error {
	return c.callWithReceipt(ctx, http.MethodPost, path, input, out)
}

func (c apiClient) callWithReceipt(ctx context.Context, method, path string, input, out any) error {
	err := c.call(ctx, method, path, input, out)
	if err == nil || ctx.Err() != nil {
		return err
	}
	var rejected *hub.Fault
	if errors.As(err, &rejected) && rejected.Code != "COMMIT_UNKNOWN" {
		return err
	}
	if retryErr := c.call(ctx, method, path, input, out); retryErr != nil {
		return errors.Join(err, retryErr)
	}
	return nil
}

// Decode each attempt separately so an incomplete acknowledgment cannot
// inherit fields from an earlier response or bypass request reconciliation.
type checkedReceipt[T any] struct {
	value   T
	matches func(T) bool
}

func (receipt *checkedReceipt[T]) UnmarshalJSON(raw []byte) error {
	var value T
	if err := json.Unmarshal(raw, &value); err != nil {
		return err
	}
	if !receipt.matches(value) {
		return errors.New("Hub returned a receipt that does not match the original request")
	}
	receipt.value = value
	return nil
}

func checkedJSONReceipt[T any](matches func(T) bool) *checkedReceipt[json.RawMessage] {
	// Keep the server's full JSON response, including fields added by a newer Hub.
	return &checkedReceipt[json.RawMessage]{matches: func(raw json.RawMessage) bool {
		var value T
		return json.Unmarshal(raw, &value) == nil && matches(value)
	}}
}

func cliRequestID(value, prefix string) string {
	if value != "" {
		return value
	}
	return prefix + "-" + rand.Text()
}

func command(ctx context.Context, name string, args []string) error {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	base := flags.String("url", "http://"+defaultAddr, "Hub URL")
	project := flags.String("project", "", "Project ID")
	change := flags.String("change", "", "OpenSpec change key")
	repository := flags.String("repository", "", "Project repository binding ID")
	remote := flags.String("remote", "", "HTTPS or SSH remote for link-repo")
	gitRemote := flags.String("git-remote", "origin", "Configured Git remote for repository operations")
	branch := flags.String("branch", "", "Graph branch, or the observed default branch when omitted")
	graphRequest := flags.String("graph-request-id", "", "Stable request ID for retrying graph preparation")
	graphCommit := flags.String("graph-commit", "", "Original Git commit for retrying graph preparation with -branch and -graph-request-id")
	indexDefault := flags.Bool("index-default", false, "Build a graph for the observed default branch after synchronization")
	openspecRoot := flags.String("openspec-root", "openspec", "Repository-relative OpenSpec root")
	file := flags.String("file", "tasks.md", "Path to tasks.md")
	agentName := flags.String("name", "", "Agent name")
	id := flags.String("id", "", "Task or Agent ID")
	note := flags.String("note", "", "Review feedback")
	stageID := flags.String("mvp-stage", "", "Project MVP stage ID for checklist import")
	stageName := flags.String("mvp-stage-name", "", "Display name of the MVP stage")
	goal := flags.String("goal", "", "Plan objective")
	dir := flags.String("dir", "", "Local workspace or memory directory")
	machine := flags.String("machine", "", "Machine name for memory backup or workspace rule status")
	stateDir := flags.String("state-dir", "", "Directory for the local memory synchronization state")
	applyRetention := flags.Bool("apply", false, "Apply knowledge retention cleanup after calculating eligible data")
	keepFileVersions := flags.Int("file-keep-versions", 0, "Minimum retained file revisions per key (default 50)")
	fileMaxAgeHours := flags.Int("file-max-age-hours", 0, "Maximum file revision age in hours (default 4320)")
	blobMinAgeHours := flags.Int("blob-min-age-hours", 0, "Minimum age for an unreferenced graph object in hours (default 24)")
	indexRequest := flags.String("index-request-id", "", "Stable request ID for retrying a memory search rebuild")
	retentionRequest := flags.String("retention-request-id", "", "Stable cleanup request ID")
	scope := flags.String("scope", "write", "Agent credential scope")
	code := flags.String("code", "", "Single-use enrollment code; prefer MANTIS_ENROLL_CODE")
	requireApproval := flags.Bool("require-approval", false, "Issue an enrollment code that requires Owner approval")
	graceSeconds := flags.Int64("grace-seconds", 0, "rotation grace window in seconds")
	lifetimeSeconds := flags.Int64("lifetime-seconds", 0, "credential lifetime measured from now, in seconds")
	credentialLabel := flags.String("label", "", "label for an independent credential")
	credentialChannel := flags.String("channel", "", "restrict an independent credential to rest, mcp, or both")
	credentialProject := flags.String("credential-project", "", "bind an independent credential to this project instead of the Agent's home project")
	permissionsFile := flags.String("permissions-file", "", "JSON array of exact resource permissions for a new independent credential")
	grantReviewer := flags.Bool("reviewer", false, "give the project grant independent approval access; requires -scope read")
	grantVersion := flags.Int64("expected-version", -1, "required project grant revision; use 0 for a new grant")
	grantRequest := flags.String("grant-request-id", "", "Stable request ID for retrying project grant changes")
	credentialID := flags.String("credential-id", "", "credential ID to revoke")
	beforeGeneration := flags.Int64("before-generation", 0, "optional cursor for older credentials")
	seq := flags.Bool("sequential", false, "Make each task depend on the preceding task in the same group")
	dryRun := flags.Bool("dry-run", false, "Preview an OpenSpec bundle, approved checklist, or managed rule change without writing")
	force := flags.Bool("force", false, "Replace a locally edited managed block in rules-sync")
	claudeMode := flags.String("claude-mode", "", "Claude rule delivery: inline or import")
	rulesFormat := flags.String("rules-format", "", "Rules query format: merged_markdown or files")
	bundle := flags.Bool("bundle", false, "Import all supported files in the OpenSpec change directory")
	importID := flags.String("import-id", "", "Inspected OpenSpec preview ID")
	importRequest := flags.String("import-request-id", "", "Stable request ID for retrying an OpenSpec import")
	manifestSHA := flags.String("manifest-sha256", "", "Inspected OpenSpec manifest SHA-256")
	planVersion := flags.Int64("plan-version", -1, "Inspected OpenSpec plan version")
	watch := flags.Duration("watch", 0, "Repeat synchronization at this interval")
	unblock := flags.String("unblock-on", "review", "Unblock dependent work on review or done")
	target := flags.String("target", "codex", "Rule renderer: codex, claude, or cursor")
	version := flags.Int("version", 0, "Pin a rule version; use 0 for latest")
	priority := flags.Int("priority", 0, "Rule priority; earlier rules have smaller values")
	verdict := flags.String("verdict", "approve", "Approve or reject")
	reviewRevision := flags.Int("expected-submission-revision", 0, "Review the inspected submission revision")
	reviewRequest := flags.String("review-request-id", "", "Stable request ID for retrying a review")
	linkRequest := flags.String("repository-request-id", "", "Stable request ID for retrying a repository link")
	ruleRequest := flags.String("rule-request-id", "", "Stable request ID for retrying a legacy rule publication or binding")
	backupRequest := flags.String("backup-request-id", "", "Stable request ID for retrying a one-shot workspace backup")
	projectRequest := flags.String("project-request-id", "", "Stable request ID for retrying project creation")
	registrationRequest := flags.String("registration-request-id", "", "Stable request ID for retrying enrollment issuance, redemption or registration")
	credentialRequest := flags.String("credential-request-id", "", "Stable request ID for retrying credential issuance, rotation, renewal or revocation")
	agentRequest := flags.String("agent-request-id", "", "Stable request ID for retrying Agent creation or deactivation")
	if err := flags.Parse(args); err != nil {
		return err
	}
	token := os.Getenv("MANTIS_TOKEN")
	if token == "" {
		token = os.Getenv("MANTIS_OWNER_TOKEN")
	}
	c, err := newClient(*base, token)
	if err != nil {
		return err
	}
	var result any
	callReceipt := func(method, path string, input any, requestFlag, requestID string, output any) error {
		if requestID == "" {
			return c.call(ctx, method, path, input, output)
		}
		if err := c.callWithReceipt(ctx, method, path, input, output); err != nil {
			return fmt.Errorf("%s (-%s %q): %w", name, requestFlag, requestID, err)
		}
		return nil
	}
	callKeyed := func(method, path string, input any, requestFlag, requestID string) error {
		return callReceipt(method, path, input, requestFlag, requestID, &result)
	}
	callCheckedPost := func(path string, input any, requestFlag, requestID string, receipt *checkedReceipt[json.RawMessage]) error {
		if err := callReceipt(http.MethodPost, path, input, requestFlag, requestID, receipt); err != nil {
			return err
		}
		result = receipt.value
		return nil
	}
	p := url.PathEscape(*project)
	switch name {
	case "project":
		requestID := cliRequestID(*projectRequest, name)
		err = callKeyed(http.MethodPost, "/projects",
			hub.Project{ID: *project, UnblockOn: *unblock, RequestID: requestID}, "project-request-id", requestID)
	case "agent":
		requestID := cliRequestID(*agentRequest, name)
		expectedScope := *scope
		if expectedScope == "" {
			expectedScope = "write"
		}
		err = callCheckedPost("/agents", hub.AgentInput{Project: *project, Name: *agentName, Scope: *scope, RequestID: requestID},
			"agent-request-id", requestID, issuedAgentAcknowledgment("", *project, *agentName, expectedScope))
	case "enrollment":
		path := "/agents/enrollment"
		if *requireApproval {
			path += "/approval"
		}
		requestID := cliRequestID(*registrationRequest, name)
		receipt := checkedJSONReceipt(func(got hub.EnrollCode) bool {
			return hubSecretHasFormat(got.Code, "enroll_") && !got.Expires.IsZero()
		})
		err = callCheckedPost(path, hub.AgentInput{Project: *project, Scope: *scope, RequestID: requestID},
			"registration-request-id", requestID, receipt)
	case "enroll":
		if *code == "" {
			*code = os.Getenv("MANTIS_ENROLL_CODE")
		}
		input := hub.EnrollInput{Code: *code, Name: *agentName, RequestID: *registrationRequest}
		if input.RequestID != "" {
			input.Proof = os.Getenv("MANTIS_REGISTRATION_PROOF")
		}
		c.token = ""
		err = callCheckedPost("/agents/enroll", input, "registration-request-id", input.RequestID,
			issuedAgentAcknowledgment("", "", input.Name, ""))
	case "register":
		if *code == "" {
			*code = os.Getenv("MANTIS_ENROLL_CODE")
		}
		c.token = ""
		receipt := checkedJSONReceipt(func(got hub.RegistrationReference) bool { return storage.ValidRuntimeIdentifier(got.ID) })
		err = callCheckedPost("/agents/registrations", hub.BeginRegistrationInput{
			EnrollInput: hub.EnrollInput{Code: *code, Name: *agentName}, Proof: os.Getenv("MANTIS_REGISTRATION_PROOF"), RequestID: *registrationRequest,
		}, "registration-request-id", *registrationRequest, receipt)
	case "registration-claim":
		c.token = ""
		err = callCheckedPost("/agents/registrations/claim", hub.ClaimRegistrationInput{
			RegistrationReference: hub.RegistrationReference{ID: *id}, Proof: os.Getenv("MANTIS_REGISTRATION_PROOF"), RequestID: *registrationRequest,
		}, "registration-request-id", *registrationRequest, issuedAgentAcknowledgment(*id, "", "", ""))
	case "registrations":
		err = c.call(ctx, http.MethodGet, "/projects/"+p+"/registrations", nil, &result)
	case "registration-decide":
		requestID := cliRequestID(*registrationRequest, name)
		expectedState := map[string]string{"approve": "approved", "reject": "rejected"}[*verdict]
		receipt := checkedJSONReceipt(func(got hub.AgentRegistration) bool {
			return expectedState != "" && got.ID == *id && got.Project == *project && got.State == expectedState && !got.Expires.IsZero()
		})
		err = callCheckedPost("/projects/"+p+"/registrations/"+url.PathEscape(*id)+"/decision",
			hub.RegistrationDecision{Decision: *verdict, RequestID: requestID}, "registration-request-id", requestID, receipt)
	case "rotate":
		path := "/agents/" + url.PathEscape(*id)
		requestID := cliRequestID(*credentialRequest, name)
		if *graceSeconds == 0 && *lifetimeSeconds == 0 && *credentialRequest == "" {
			err = callCheckedPost(path+"/rotate?request_id="+url.QueryEscape(requestID), nil, "credential-request-id", requestID,
				issuedAgentAcknowledgment(*id, "", "", ""))
			break
		}
		err = callCheckedPost(path+"/credentials/rotate",
			hub.RotateCredentialInput{GraceSeconds: *graceSeconds, LifetimeSeconds: *lifetimeSeconds, RequestID: requestID},
			"credential-request-id", requestID, primaryCredentialAcknowledgment(*id, true))
	case "credential-renew":
		requestID := cliRequestID(*credentialRequest, name)
		err = callCheckedPost("/agents/"+url.PathEscape(*id)+"/credentials/renew",
			hub.RenewCredentialInput{LifetimeSeconds: *lifetimeSeconds, RequestID: requestID}, "credential-request-id", requestID,
			primaryCredentialAcknowledgment(*id, false))
	case "credential-issue":
		input := hub.IssueCredentialInput{Label: *credentialLabel, Channel: *credentialChannel, Project: *credentialProject,
			LifetimeSeconds: *lifetimeSeconds, RequestID: cliRequestID(*credentialRequest, name)}
		if *permissionsFile != "" {
			data, err := os.ReadFile(*permissionsFile)
			if err != nil {
				return err
			}
			decoder := json.NewDecoder(bytes.NewReader(data))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&input.Permissions); err != nil || len(input.Permissions) == 0 || !json.Valid(data) {
				return errors.New("permissions file must contain one non-empty JSON permission array")
			}
		}
		err = callCheckedPost("/agents/"+url.PathEscape(*id)+"/credentials", input, "credential-request-id", input.RequestID,
			independentCredentialAcknowledgment(*id, input))
	case "credential-list":
		path := "/agents/" + url.PathEscape(*id) + "/credentials"
		if *beforeGeneration != 0 {
			path += "?before_generation=" + strconv.FormatInt(*beforeGeneration, 10)
		}
		err = c.call(ctx, http.MethodGet, path, nil, &result)
	case "credential-revoke":
		if *credentialID == "" {
			return errors.New("credential-revoke requires -credential-id")
		}
		path := "/agents/" + url.PathEscape(*id) + "/credentials/" + url.PathEscape(*credentialID)
		requestID := cliRequestID(*credentialRequest, name)
		err = callKeyed(http.MethodDelete, path+"?request_id="+url.QueryEscape(requestID), nil, "credential-request-id", requestID)
	case "project-grant-list":
		if *id == "" {
			return errors.New("project-grant-list requires -id")
		}
		err = c.call(ctx, http.MethodGet, "/agents/"+url.PathEscape(*id)+"/project-grants", nil, &result)
	case "project-grant-put", "project-grant-revoke":
		explicitProject := false
		flags.Visit(func(value *flag.Flag) { explicitProject = explicitProject || value.Name == "project" })
		if *id == "" || !explicitProject || *project == "" || *grantVersion < 0 {
			return fmt.Errorf("%s requires -id, -project and -expected-version", name)
		}
		path := "/agents/" + url.PathEscape(*id) + "/project-grants/" + url.PathEscape(*project)
		requestID := cliRequestID(*grantRequest, name)
		input := map[string]any{"expected_version": *grantVersion, "request_id": requestID}
		method := http.MethodDelete
		if name == "project-grant-put" {
			method = http.MethodPut
			input["scope"], input["reviewer"] = *scope, *grantReviewer
		}
		err = callKeyed(method, path, input, "grant-request-id", requestID)
	case "rules-publish", "rules-bind":
		requestID := cliRequestID(*ruleRequest, "rule")
		if name == "rules-publish" {
			body, readErr := os.ReadFile(*file)
			if readErr != nil {
				return readErr
			}
			literal := string(body)
			if !utf8.Valid(body) {
				// Preserve the JSON encoder's replacement of invalid UTF-8 bytes.
				literal = string([]rune(literal))
			}
			input := hub.RuleInput{Slug: *id, Body: literal, RequestID: requestID}
			receipt := checkedJSONReceipt(func(got hub.Rule) bool {
				return got.Slug == input.Slug && got.Body == input.Body && got.Version > 0 && got.Author != "" && !got.Created.IsZero()
			})
			err = callCheckedPost("/rules", input, "rule-request-id", requestID, receipt)
		} else {
			input := hub.RuleBinding{Project: *project, Slug: *id, Priority: *priority, RequestID: requestID}
			if *version != 0 {
				input.Version = version
			}
			receipt := checkedJSONReceipt(func(got hub.RuleBinding) bool {
				if got.Project != input.Project || got.Slug != input.Slug || got.Priority != input.Priority {
					return false
				}
				if input.Version == nil {
					return got.Version == nil
				}
				return got.Version != nil && *got.Version == *input.Version
			})
			err = callCheckedPost("/rules/bind", input, "rule-request-id", requestID, receipt)
		}
	case "rules-get":
		err = c.call(ctx, http.MethodPost, "/rules/resolve", hub.RuleQuery{Project: *project, Target: *target, RepositoryID: *repository,
			Format: *rulesFormat, ClaudeMode: *claudeMode}, &result)
	case "rules-sync", "rules-diff", "rules-status":
		if name == "rules-sync" && *dryRun {
			name = "rules-diff"
		}
		result, err = managedRuleCommand(ctx, c, name, hub.RuleQuery{Project: *project, Target: *target, RepositoryID: *repository,
			ClaudeMode: *claudeMode}, *dir, *gitRemote, *machine, *force)
	case "backup":
		return backup(ctx, c, *project, *machine, *dir, *watch, *backupRequest)
	case "memory-sync":
		return syncWorkspaceMemory(ctx, c, *project, *machine, *dir, *stateDir, *watch)
	case "memory-index-rebuild":
		requestID := cliRequestID(*indexRequest, name)
		err = callKeyed(http.MethodPost, "/memory/search/rebuild",
			hub.MemorySearchRebuild{Project: *project, RequestID: requestID}, "index-request-id", requestID)
	case "prune-memory-files", "prune-knowledge":
		requestID := *retentionRequest
		if *applyRetention {
			requestID = cliRequestID(requestID, name)
		}
		path := "/memory/files/retention"
		var input any = hub.MemoryFileRetentionInput{Project: *project, FileKeepVersions: *keepFileVersions,
			FileMaxAgeHours: *fileMaxAgeHours, Apply: *applyRetention, RequestID: requestID}
		if name == "prune-knowledge" {
			path = "/knowledge/retention"
			input = hub.KnowledgeRetentionInput{Project: *project, FileKeepVersions: *keepFileVersions,
				FileMaxAgeHours: *fileMaxAgeHours, BlobMinAgeHours: *blobMinAgeHours, Apply: *applyRetention, RequestID: requestID}
		}
		if *applyRetention {
			err = callKeyed(http.MethodPost, path, input, "retention-request-id", requestID)
		} else {
			err = c.call(ctx, http.MethodPost, path, input, &result)
		}
	case "restore":
		return restore(ctx, c, *project, *machine, *dir, *file)
	case "revoke":
		requestID := cliRequestID(*agentRequest, name)
		path := "/agents/" + url.PathEscape(*id) + "?request_id=" + url.QueryEscape(requestID)
		err = callKeyed(http.MethodDelete, path, nil, "agent-request-id", requestID)
	case "list":
		err = c.call(ctx, http.MethodGet, "/projects/"+p+"/tasks", nil, &result)
	case "review":
		input := hub.ReviewInput{Project: *project, TaskID: *id, Verdict: *verdict, Note: *note, RequestID: *reviewRequest}
		if *reviewRevision != 0 {
			input.ExpectedRevision = reviewRevision
		}
		result, err = reviewTask(ctx, c, input)
	case "link-repo":
		requestID := cliRequestID(*linkRequest, name)
		err = callKeyed(http.MethodPost, "/repositories", hub.RepositoryInput{
			Project: *project, Remote: *remote, OpenSpecRoot: *openspecRoot, RequestID: requestID,
		}, "repository-request-id", requestID)
	case "sync-branches":
		ref := hub.RepositoryRef{Project: *project, RepositoryID: *repository}
		if *indexDefault || *watch != 0 {
			return syncRepositoryGraph(ctx, c, ref, *dir, *gitRemote, *indexDefault, *watch)
		}
		result, err = observeAndSyncBranches(ctx, c, ref, *dir, *gitRemote)
	case "index-graph":
		ref := hub.RepositoryRef{Project: *project, RepositoryID: *repository}
		result, err = indexRepositoryGraph(ctx, c, ref, *dir, *gitRemote, graphSelection{
			branch: *branch, commit: *graphCommit, requestID: *graphRequest,
		})
	case "import":
		if *bundle || *dryRun {
			input := hub.PlanBundleInput{Project: *project, Change: *change, Goal: *goal, Sequential: *seq, RequestID: *importRequest}
			if *stageID != "" || *stageName != "" {
				input.MVPStage = &hub.MVPStage{ID: *stageID, Name: *stageName}
			}
			result, err = importPlanBundle(ctx, c, input, *file, *repository, *dryRun)
			break
		}
		buf, readErr := os.ReadFile(*file)
		if readErr != nil {
			return readErr
		}
		items, parseErr := openspecfile.Parse(buf, *seq)
		if parseErr != nil {
			return parseErr
		}
		input := hub.ImportInput{Project: *project, Change: *change, Goal: *goal, RequestID: cliRequestID(*importRequest, name)}
		if *stageID != "" || *stageName != "" {
			input.MVPStage = &hub.MVPStage{ID: *stageID, Name: *stageName}
		}
		for _, i := range items {
			input.Entries = append(input.Entries, i.Entry)
		}
		if *repository != "" {
			if err := boundImportSource(ctx, c, *file, &input, *repository, buf); err != nil {
				return err
			}
		}
		err = callKeyed(http.MethodPost, "/openspec/import", input, "import-request-id", input.RequestID)
	case "apply-import":
		input := hub.ApplyPlanBundleInput{Project: *project, Change: *change, ImportID: *importID,
			ManifestSHA256: *manifestSHA, ExpectedPlanVersion: planVersion}
		result, err = applyPlanBundleWithClient(ctx, c, input)
	case "import-history":
		err = c.call(ctx, http.MethodGet, "/projects/"+p+"/changes/"+url.PathEscape(*change)+"/imports", nil, &result)
	case "import-conflicts":
		err = c.call(ctx, http.MethodGet, "/projects/"+p+"/changes/"+url.PathEscape(*change)+"/import-conflicts", nil, &result)
	case "sync":
		if *dryRun {
			if *watch != 0 {
				return errors.New("sync preview cannot use watch")
			}
			pending, err := pendingWritebacks(ctx, c, *project, *change)
			if err != nil {
				return err
			}
			if _, err := checkPendingSource(ctx, *file, pending); err != nil {
				return err
			}
			plan, err := openspecfile.PreviewWriteback(*file, pending)
			if err != nil {
				var conflict *openspecfile.Conflict
				if errors.As(err, &conflict) {
					return errors.Join(err, json.NewEncoder(os.Stdout).Encode(conflict))
				}
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(plan)
		}
		return synchronize(ctx, c, *project, *change, *file, *watch)
	default:
		return fmt.Errorf("unknown Hub command %q", name)
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}

// reviewTask binds a CLI decision to the inspected revision and a repeatable request ID.
func reviewTask(ctx context.Context, c apiClient, input hub.ReviewInput) (hub.TaskDetail, error) {
	if input.ExpectedRevision == nil {
		var task hub.TaskDetail
		path := "/projects/" + url.PathEscape(input.Project) + "/tasks/" + url.PathEscape(input.TaskID)
		if err := c.call(ctx, http.MethodGet, path, nil, &task); err != nil {
			return hub.TaskDetail{}, err
		}
		if task.SubmissionRevision <= 0 {
			return hub.TaskDetail{}, errors.New("task does not have a submission revision to review")
		}
		input.ExpectedRevision = &task.SubmissionRevision
	}
	if input.RequestID == "" {
		payload, err := json.Marshal(input)
		if err != nil {
			return hub.TaskDetail{}, err
		}
		input.RequestID = fmt.Sprintf("review-%x", sha256.Sum256(payload))
	}
	var result hub.TaskDetail
	if err := c.postWithReceipt(ctx, "/tasks/review", input, &result); err != nil {
		return hub.TaskDetail{}, fmt.Errorf("review (-expected-submission-revision %d -review-request-id %q): %w",
			*input.ExpectedRevision, input.RequestID, err)
	}
	return result, nil
}

// pendingWritebacks reads the approved coordinates for a single change.
func pendingWritebacks(ctx context.Context, c apiClient, project, change string) ([]hub.PendingTask, error) {
	var pending []hub.PendingTask
	path := "/projects/" + url.PathEscape(project) + "/changes/" + url.PathEscape(change) + "/pending"
	err := c.call(ctx, http.MethodGet, path, nil, &pending)
	return pending, err
}

func synchronize(ctx context.Context, c apiClient, project, change, file string, interval time.Duration) error {
	sync := func() error {
		pending, err := pendingWritebacks(ctx, c, project, change)
		if err != nil {
			return err
		}
		changed := 0
		if len(pending) > 0 {
			origin, err := checkPendingSource(ctx, file, pending)
			if err != nil {
				return err
			}
			plan, err := openspecfile.PreviewWriteback(file, pending)
			if err == nil {
				changed, err = plan.Apply()
			}
			if err != nil {
				var conflict *openspecfile.Conflict
				if errors.As(err, &conflict) {
					return errors.Join(err, reportWriteback(ctx, c, "/openspec/conflict", bindSyncReport(hub.SyncInput{
						Project: project, Change: change, FileSHA256: conflict.Fingerprint,
						Tasks: conflict.Tasks, Mismatches: conflict.Mismatches,
					}, origin)))
				}
				return err
			}
			if err := reportWriteback(ctx, c, "/openspec/ack", bindSyncReport(hub.SyncInput{
				Project: project, Change: change, FileSHA256: plan.AfterSHA256, Tasks: pending,
			}, origin)); err != nil {
				return err
			}
		}
		if changed > 0 || len(pending) > 0 || interval == 0 {
			return json.NewEncoder(os.Stdout).Encode(map[string]int{"written": changed, "acknowledged": len(pending)})
		}
		return nil
	}
	return repeat(ctx, interval, sync)
}

// reportWriteback derives a stable request identity from the confirmed file
// image and approval coordinates, including when a prior response was lost.
func reportWriteback(ctx context.Context, c apiClient, path string, input hub.SyncInput) error {
	if input.FileSHA256 != "" {
		encoded, err := json.Marshal(input)
		if err != nil {
			return err
		}
		input.ConfirmationID = fmt.Sprintf("writeback-%x", sha256.Sum256(append([]byte(path+"\x00"), encoded...)))
	}
	var receipt hub.SyncReceipt
	if err := c.call(ctx, http.MethodPost, path, input, &receipt); err != nil {
		var rejected *hub.Fault
		if input.ConfirmationID == "" || ctx.Err() != nil || (errors.As(err, &rejected) && rejected.Code != "COMMIT_UNKNOWN") {
			return err
		}
		if retryErr := c.call(ctx, http.MethodPost, path, input, &receipt); retryErr != nil {
			return errors.Join(err, retryErr)
		}
	}
	if receipt.Acknowledged != len(input.Tasks) || receipt.ConfirmationID != input.ConfirmationID || receipt.FileSHA256 != input.FileSHA256 {
		return errors.New("Hub returned a different checklist confirmation receipt")
	}
	return nil
}

func repeat(ctx context.Context, interval time.Duration, operation func() error) error {
	if interval < 0 {
		return errors.New("watch interval cannot be negative")
	}
	if interval == 0 {
		return operation()
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := operation(); err != nil && ctx.Err() == nil {
			slog.Warn("Hub synchronization will retry", "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
