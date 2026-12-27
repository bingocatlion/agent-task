package repo

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/workflowstore"

	"gorm.io/gorm"
)

// BaselineAlignResolverAgent is the shared platform role for scheduled
// baseline alignment. No project hooks or issue-fix verification gates.
func BaselineAlignResolverAgent() domain.AgentDefinition {
	return domain.AgentDefinition{
		ID:          domain.BaselineAlignAgentID,
		Name:        "基线对齐执行员",
		Version:     1,
		ProjectID:   "platform",
		Shared:      true,
		Description: "全平台共用：把默认分支合入集成分支并解决冲突。不跑项目测试，不写修复报告，不发 MR。",
		Prompt:      "你只做基线对齐，不是需求修复。\n1. 在当前工作分支执行 git fetch 并 merge 默认分支\n2. 逐块解决冲突，保留双方有效实现；拿不准时选对业务影响更小的一侧并在提交说明里写清\n3. git add 冲突文件并创建合并提交，提交说明列出冲突文件与取舍\n4. 不要 push，不要改默认分支，不要跑项目单测或 E2E，不要写 fix-plan.md / fix-report.md / review-report.md\n5. 结束后用几句话说明每个冲突文件的取舍即可",
	}
}

func (r *CatalogRepo) evolutionAsset(tx *gorm.DB, kind, id string) (string, []byte, error) {
	table := "agents"
	if kind == domain.EvoAssetRule {
		table = "rules"
	} else if kind != domain.EvoAssetAgent {
		return "", nil, errors.New("unsupported evolution asset")
	}
	var row struct{ Payload []byte }
	if err := r.locking(tx.Table(table).Where("id = ?", id)).Take(&row).Error; err != nil {
		return "", nil, err
	}
	if kind == domain.EvoAssetAgent {
		var asset domain.AgentDefinition
		if err := json.Unmarshal(row.Payload, &asset); err != nil {
			return "", nil, err
		}
		return asset.Prompt, row.Payload, nil
	}
	var asset domain.RuleDefinition
	if err := json.Unmarshal(row.Payload, &asset); err != nil {
		return "", nil, err
	}
	return asset.Content, row.Payload, nil
}

func (r *CatalogRepo) writeEvolutionAsset(tx *gorm.DB, kind, id, content string, original []byte) error {
	table := "agents"
	var payload []byte
	now := time.Now().UTC()
	if kind == domain.EvoAssetAgent {
		var asset domain.AgentDefinition
		if err := json.Unmarshal(original, &asset); err != nil {
			return err
		}
		asset.Prompt, asset.UpdatedAt = content, now
		payload = mustJSON(asset)
	} else if kind == domain.EvoAssetRule {
		table = "rules"
		var asset domain.RuleDefinition
		if err := json.Unmarshal(original, &asset); err != nil {
			return err
		}
		asset.Content, asset.UpdatedAt = content, now
		payload = mustJSON(asset)
	} else {
		return errors.New("unsupported evolution asset")
	}
	result := tx.Table(table).Where("id = ? AND CAST(payload AS CHAR) = CAST(? AS CHAR)", id, string(original)).Updates(map[string]any{"payload": payload, "updated_at": timePtr(now)})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return ErrEvoStale
	}
	return nil
}

// ---------- Agents ----------

func (r *CatalogRepo) Agents() []domain.AgentDefinition {
	out := payloadList[domain.AgentDefinition](r.DB, "agents", "")
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (r *CatalogRepo) Agent(id string) (domain.AgentDefinition, bool) {
	return payloadOne[domain.AgentDefinition](r.DB, "agents", id)
}

func (r *CatalogRepo) PutAgent(v domain.AgentDefinition) error {
	return r.catalogWrite(func(tx *CatalogRepo) error {
		old, _, err := lockedAsset[domain.AgentDefinition](tx, "agents", v.ID)
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		return tx.writeAgent(v, old, false)
	})
}

func (r *CatalogRepo) writeAgent(v, old domain.AgentDefinition, create bool) error {
	if strings.TrimSpace(v.ID) == "" || strings.TrimSpace(v.Name) == "" {
		return errors.New("agent id and name are required")
	}
	if v.Loop.Enabled {
		if v.Loop.MaxIterations < 1 || v.Loop.MaxIterations > 12 {
			return errors.New("agent loop maxIterations must be between 1 and 12")
		}
		if v.Loop.ExitCondition == "" {
			v.Loop.ExitCondition = "all_gates_pass"
		}
	}
	for _, output := range v.ArtifactOutputs {
		clean := filepath.Clean(strings.TrimSpace(output.Path))
		if output.Name == "" || clean == "." || filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
			return fmt.Errorf("invalid agent artifact contract %q", output.Name)
		}
	}
	validStages := map[string]bool{"before_execution": true, "after_execution": true, "before_publish": true, "on_failure": true}
	for _, point := range v.Interventions {
		if point.ID == "" || point.Name == "" || !validStages[point.Stage] {
			return fmt.Errorf("invalid agent intervention point %q", point.ID)
		}
	}
	validHookEvents := map[string]bool{"SessionStart": true, "UserPromptSubmit": true, "PreToolUse": true, "PostToolUse": true, "Stop": true}
	hookIDs := map[string]bool{}
	for index := range v.Hooks {
		hook := &v.Hooks[index]
		hook.ID = strings.TrimSpace(hook.ID)
		hook.Name = strings.TrimSpace(hook.Name)
		hook.Event = strings.TrimSpace(hook.Event)
		hook.Language = strings.ToLower(strings.TrimSpace(hook.Language))
		hook.Script = strings.TrimSpace(hook.Script)
		if hook.ID == "" || hook.ID == "." || hook.ID == ".." || filepath.Base(hook.ID) != hook.ID || strings.ContainsAny(hook.ID, " \\/") {
			return fmt.Errorf("invalid agent hook id %q", hook.ID)
		}
		if hookIDs[hook.ID] {
			return fmt.Errorf("duplicate agent hook %q", hook.ID)
		}
		hookIDs[hook.ID] = true
		if hook.Name == "" || !validHookEvents[hook.Event] {
			return fmt.Errorf("invalid agent hook %q", hook.ID)
		}
		if hook.Language != "shell" && hook.Language != "python" {
			return fmt.Errorf("agent hook %q has invalid language %q", hook.ID, hook.Language)
		}
		if hook.Script == "" {
			return fmt.Errorf("agent hook %q script is required", hook.ID)
		}
		if hook.TimeoutSec == 0 {
			hook.TimeoutSec = 10
		}
		if hook.TimeoutSec < 1 || hook.TimeoutSec > 600 {
			return fmt.Errorf("agent hook %q timeoutSec must be between 1 and 600", hook.ID)
		}
	}
	v.UpdatedAt = time.Now().UTC()
	v.Rules = normalizeRefs(v.Rules, "rules/")
	v.Skills = normalizeRefs(v.Skills, "skills/")
	if old.ID != "" {
		v.ProjectID = domain.KeepCatalogProjectID(v.ProjectID, old.ProjectID)
		if err := r.snapshotRevision("agent", old.ID, old.Name, old.Version, 0, old); err != nil {
			return err
		}
	}
	values := map[string]any{
		"id": v.ID, "name": v.Name, "payload": mustJSON(v), "updated_at": timePtr(v.UpdatedAt),
	}
	if create {
		return createCatalogAsset(r.DB, "agents", values)
	}
	return upsert(r.DB, "agents", values)
}

// ---------- Rules / Skills / MCP servers ----------

func (r *CatalogRepo) Rules() []domain.RuleDefinition {
	out := payloadList[domain.RuleDefinition](r.DB, "rules", "")
	sort.Slice(out, func(i, j int) bool { return out[i].Priority > out[j].Priority })
	return out
}

func (r *CatalogRepo) Rule(id string) (domain.RuleDefinition, bool) {
	return payloadOne[domain.RuleDefinition](r.DB, "rules", id)
}

func (r *CatalogRepo) PutRule(v domain.RuleDefinition) error {
	return upsert(r.DB, "rules", ruleValues(v))
}

func ruleValues(v domain.RuleDefinition) map[string]any {
	v.UpdatedAt = time.Now().UTC()
	return map[string]any{
		"id": v.ID, "name": v.Name, "payload": mustJSON(v), "updated_at": timePtr(v.UpdatedAt),
	}
}

func (r *CatalogRepo) DeleteRule(id string) error {
	if _, ok := r.Rule(id); !ok {
		return fmt.Errorf("rule not found")
	}
	return r.DB.Table("rules").Where("id = ?", id).Delete(nil).Error
}

func (r *CatalogRepo) Skills() []domain.SkillDefinition {
	return payloadList[domain.SkillDefinition](r.DB, "skills", "")
}

func (r *CatalogRepo) Skill(id string) (domain.SkillDefinition, bool) {
	return payloadOne[domain.SkillDefinition](r.DB, "skills", id)
}

func (r *CatalogRepo) PutSkill(v domain.SkillDefinition) error {
	v.UpdatedAt = time.Now().UTC()
	return upsert(r.DB, "skills", map[string]any{
		"id": v.ID, "name": v.Name, "payload": mustJSON(v), "updated_at": timePtr(v.UpdatedAt),
	})
}

func (r *CatalogRepo) DeleteSkill(id string) error {
	return r.catalogWrite(func(tx *CatalogRepo) error {
		_, canonical, err := lockedAsset[domain.SkillDefinition](tx, "skills", id)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return errors.New("skill not found")
		}
		if err != nil {
			return err
		}
		if err := tx.DeleteSkillFiles(canonical); err != nil {
			return err
		}
		return tx.DB.Table("skills").Where("id = ?", canonical).Delete(nil).Error
	})
}

func (r *CatalogRepo) MCPServers() []domain.MCPServerDefinition {
	servers := payloadList[domain.MCPServerDefinition](r.DB, "mcp_servers", "")
	for i := range servers {
		servers[i].Scope = strings.TrimSpace(servers[i].Scope)
	}
	return servers
}

func (r *CatalogRepo) MCPServer(id string) (domain.MCPServerDefinition, bool) {
	server, found := payloadOne[domain.MCPServerDefinition](r.DB, "mcp_servers", id)
	server.Scope = strings.TrimSpace(server.Scope)
	return server, found
}

func (r *CatalogRepo) PutMCPServer(v domain.MCPServerDefinition) error {
	// Import and definition-only writes preserve existing attachment metadata.
	return r.catalogWrite(func(tx *CatalogRepo) error {
		v.Scope = strings.TrimSpace(v.Scope)
		current, canonical, err := lockedAsset[domain.MCPServerDefinition](tx, "mcp_servers", v.ID)
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if canonical != "" {
			v.ID = canonical
			if v.FileRefs == nil {
				v.FileRefs = current.FileRefs
			}
		}
		if err := domain.ValidateMCPServer(v); err != nil {
			return err
		}
		row := mcpDefinitionRow(&v)
		return upsert(tx.DB, "mcp_servers", map[string]any{"id": row.ID, "name": row.Name, "payload": row.Payload, "updated_at": row.Updated})
	})
}

func mcpDefinitionRow(v *domain.MCPServerDefinition) mcpServerRow {
	v.UpdatedAt = time.Now().UTC()
	return mcpServerRow{ID: v.ID, Name: v.Name, Payload: mustJSON(*v), Updated: timePtr(v.UpdatedAt)}
}

var ErrMCPServerChanged = assetstore.ErrMCPServerChanged
var ErrMCPImportDuplicateID = assetstore.ErrMCPImportDuplicateID

type MCPServerChange = assetstore.MCPServerChange

// SaveMCPServers checks the authorized scope and owner under the write lock.
// An import either saves every definition or leaves the catalog untouched.
func (r *CatalogRepo) SaveMCPServers(changes ...MCPServerChange) ([]domain.MCPServerDefinition, error) {
	var saved []domain.MCPServerDefinition
	err := r.catalogWrite(func(tx *CatalogRepo) error {
		// A retried transaction starts with an empty result and ID set.
		saved = make([]domain.MCPServerDefinition, 0, len(changes))
		writtenIDs := make(map[string]struct{}, len(changes))
		for _, change := range changes {
			v, err := tx.saveMCPServer(tx.DB, change, writtenIDs)
			if err != nil {
				return err
			}
			writtenIDs[v.ID] = struct{}{}
			saved = append(saved, v)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return saved, nil
}

func (r *CatalogRepo) saveMCPServer(tx *gorm.DB, change MCPServerChange, writtenIDs map[string]struct{}) (domain.MCPServerDefinition, error) {
	v := change.Definition
	v.Scope = strings.TrimSpace(v.Scope)
	var row mcpServerRow
	err := r.locking(tx).Where("id = ?", v.ID).Take(&row).Error
	switch {
	case errors.Is(err, gorm.ErrRecordNotFound):
		if change.Previous.ID != "" {
			return v, ErrMCPServerChanged
		}
	case err != nil:
		return v, err
	default:
		// The DB found a row for this ID (possibly via a collation-equivalent
		// match). If this transaction already wrote that row, the batch contains
		// duplicate IDs that the application-level ToLower check could not catch.
		if _, dup := writtenIDs[row.ID]; dup {
			return v, ErrMCPImportDuplicateID
		}
		var current domain.MCPServerDefinition
		if err := json.Unmarshal(row.Payload, &current); err != nil {
			return v, err
		}
		current.Scope = strings.TrimSpace(current.Scope)
		previous := change.Previous
		if previous.ID == "" || current.Scope != previous.Scope || current.ProjectID != previous.ProjectID ||
			current.OwnerUserID != previous.OwnerUserID || current.MarketID != previous.MarketID {
			return v, ErrMCPServerChanged
		}
		v.ID = row.ID
		if v.Scope == current.Scope && v.ProjectID == current.ProjectID && v.OwnerUserID == current.OwnerUserID {
			domain.RestoreMaskedMCPSecrets(&v, current)
		}
		// The attachment API owns the manifest. A definition sent by an
		// older editor may carry a file list that predates a completed upload.
		v.FileRefs = current.FileRefs
	}
	if err := domain.ValidateMCPServer(v); err != nil {
		return v, err
	}
	newRow := mcpDefinitionRow(&v)
	if row.ID != "" {
		err = tx.Model(&mcpServerRow{}).Where("id = ?", row.ID).Updates(map[string]any{
			"name": newRow.Name, "payload": newRow.Payload, "updated_at": newRow.Updated,
		}).Error
	} else {
		err = tx.Create(&newRow).Error
	}
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		err = ErrMCPServerChanged
	}
	return v, err
}

func (r *CatalogRepo) DeleteMCPServer(id string) error {
	return r.catalogWrite(func(tx *CatalogRepo) error {
		_, canonical, err := lockedAsset[domain.MCPServerDefinition](tx, "mcp_servers", id)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return errors.New("MCP not found")
		}
		if err != nil {
			return err
		}
		if err := tx.DB.Where("mcp_id = ?", canonical).Delete(&mcpFileRow{}).Error; err != nil {
			return err
		}
		return tx.DB.Table("mcp_servers").Where("id = ?", canonical).Delete(nil).Error
	})
}

func (r *CatalogRepo) DeleteAgent(id string) error {
	if _, ok := payloadOne[domain.AgentDefinition](r.DB, "agents", id); !ok {
		return fmt.Errorf("agent not found")
	}
	return r.DB.Table("agents").Where("id = ?", id).Delete(nil).Error
}

// ---------- Executors ----------

func (r *CatalogRepo) Executors() []domain.ExecutorDefinition {
	return payloadList[domain.ExecutorDefinition](r.DB, "executors", "")
}

func (r *CatalogRepo) Executor(id string) (domain.ExecutorDefinition, bool) {
	return payloadOne[domain.ExecutorDefinition](r.DB, "executors", id)
}

func (r *CatalogRepo) PutExecutor(v domain.ExecutorDefinition) error {
	if strings.TrimSpace(v.ID) == "" || strings.TrimSpace(v.Name) == "" || strings.TrimSpace(v.Kind) == "" {
		return errors.New("executor id, name and kind are required")
	}
	return upsert(r.DB, "executors", map[string]any{
		"id": v.ID, "name": v.Name, "kind": v.Kind, "payload": mustJSON(v),
	})
}

// BuiltInExecutors is the complete user-selectable CLI catalog. Executor
// definitions remain persisted for historical snapshots and compatibility,
// but they are no longer a user-managed runtime asset.
func BuiltInExecutors() []domain.ExecutorDefinition {
	return []domain.ExecutorDefinition{
		{ID: "codebuddy", Name: "CodeBuddy", Kind: "codebuddy", Binary: "codebuddy", Args: []string{"-p", "--output-format", "stream-json", "--include-partial-messages", "-y", "--setting-sources", "none"}, Protocol: "stream-json"},
		domain.BuiltInCodexExecutor(),
		{ID: "claude", Name: "Claude Code", Kind: "claude-code", Binary: "claude", Args: []string{"-p", "--output-format", "stream-json", "--permission-mode", "dontAsk"}, Protocol: "stream-json"},
		{ID: "opencode", Name: "OpenCode", Kind: "opencode", Binary: "opencode", Protocol: "stream-json"},
		{ID: "cursor", Name: "Cursor CLI", Kind: "cursor", Binary: "cursor-agent", Protocol: "stream-json"},
		{ID: "agy", Name: "Antigravity", Kind: "agy", Binary: "agy", Protocol: "stream-json"},
		{ID: "kimi", Name: "Kimi Code", Kind: "kimi", Binary: "kimi", Protocol: "stream-json"},
		{ID: "pi", Name: "Pi", Kind: "pi", Binary: "pi", Protocol: "stream-json"},
		{ID: "dsh", Name: "DeepSeek Harness", Kind: "dsh", Binary: "dsh", Protocol: "stream-json"},
		{ID: "zcode", Name: "ZCode", Kind: "zcode", Binary: "zcode", Protocol: "stream-json"},
	}
}

func BuiltInExecutor(id string) (domain.ExecutorDefinition, bool) {
	for _, executor := range BuiltInExecutors() {
		if executor.ID == strings.TrimSpace(id) {
			return executor, true
		}
	}
	return domain.ExecutorDefinition{}, false
}

func BuiltInExecutorForKind(kind string) (domain.ExecutorDefinition, bool) {
	for _, executor := range BuiltInExecutors() {
		if executor.Kind == strings.TrimSpace(kind) {
			return executor, true
		}
	}
	return domain.ExecutorDefinition{}, false
}

// ---------- Sandboxes ----------

func (r *CatalogRepo) Sandboxes() []domain.SandboxProfile {
	profiles := payloadList[domain.SandboxProfile](r.DB, "sandboxes", "")
	profiles = slices.DeleteFunc(profiles, func(profile domain.SandboxProfile) bool {
		return isDefaultSandboxID(profile.ID) && !platformSandboxOwner(profile.ProjectID)
	})
	for i := range profiles {
		profiles[i] = platformSandboxProfile(profiles[i])
	}
	for _, profile := range profiles {
		if profile.ID == DefaultSandboxProfileID {
			return profiles
		}
	}
	if profile, ok := r.Sandbox(DefaultSandboxProfileID); ok {
		profiles = append(profiles, profile)
	}
	return profiles
}

func (r *CatalogRepo) Sandbox(id string) (domain.SandboxProfile, bool) {
	profile, found, _ := r.LookupWorkflowSandbox(context.Background(), id)
	return profile, found
}

// LookupWorkflowSandbox distinguishes an unknown profile from a failed
// catalog read when another workflow storage backend validates references.
func (r *CatalogRepo) LookupWorkflowSandbox(ctx context.Context, id string) (domain.SandboxProfile, bool, error) {
	isDefault := isDefaultSandboxID(id)
	if isDefault {
		id = DefaultSandboxProfileID
	}
	var profile domain.SandboxProfile
	var row struct {
		Payload         []byte
		PlatformDefault bool
	}
	err := r.DB.WithContext(ctx).Table("sandboxes").Select("payload, id = ? AS platform_default", DefaultSandboxProfileID).
		Where("id = ?", id).Take(&row).Error
	// A missing row may use the built-in default. Database failures or invalid
	// stored configuration must not silently switch a run's execution policy.
	if errors.Is(err, gorm.ErrRecordNotFound) {
		if reserved, err := r.IsReservedSandboxID(id); err != nil {
			return domain.SandboxProfile{}, false, err
		} else if reserved {
			return GenericDockerSandbox(), true, nil
		}
		return domain.SandboxProfile{}, false, nil
	}
	if err != nil {
		return domain.SandboxProfile{}, false, err
	}
	if err := json.Unmarshal(row.Payload, &profile); err != nil {
		return domain.SandboxProfile{}, false, err
	}
	if isDefault || row.PlatformDefault {
		if !platformSandboxOwner(profile.ProjectID) {
			// A project profile on an installation awaiting migration cannot
			// replace the platform-wide default.
			return GenericDockerSandbox(), true, nil
		}
		profile.ID = DefaultSandboxProfileID
	}
	return platformSandboxProfile(profile), true, nil
}

func isDefaultSandboxID(id string) bool {
	return strings.EqualFold(strings.TrimSpace(id), DefaultSandboxProfileID)
}

// IsReservedSandboxID recognizes the default ID and its MySQL equivalents.
// The catalog uses utf8mb4_unicode_ci for its primary keys.
func (r *CatalogRepo) IsReservedSandboxID(id string) (bool, error) {
	if isDefaultSandboxID(id) {
		return true, nil
	}
	if id == "" || !r.isMySQL() {
		return false, nil
	}
	var reserved bool
	err := r.DB.Raw("SELECT CONVERT(? USING utf8mb4) COLLATE utf8mb4_unicode_ci = ?", id, DefaultSandboxProfileID).Scan(&reserved).Error
	return reserved, err
}

// Stored platform defaults are projectless, including operator overrides.
func platformSandboxOwner(projectID string) bool {
	return projectID == ""
}

// platformSandboxProfile keeps the built-in generic Docker sandbox shared:
// conversation workspaces fall back to it, and rows seeded before it carried
// the shared flag would otherwise hide it from every project. A row still
// marked local reads as native, never as the runtime's unisolated driver.
func platformSandboxProfile(profile domain.SandboxProfile) domain.SandboxProfile {
	if isDefaultSandboxID(profile.ID) && platformSandboxOwner(profile.ProjectID) {
		profile.ID = DefaultSandboxProfileID
		profile.ProjectID = "platform"
		profile.Shared = true
	}
	if strings.TrimSpace(profile.Driver) == domain.SandboxDriverLocal {
		profile = normalizeSandboxProfile(profile)
	}
	return profile
}

func (r *CatalogRepo) PutSandbox(v domain.SandboxProfile) error {
	if strings.TrimSpace(v.ID) == "" || strings.TrimSpace(v.Name) == "" {
		return errors.New("sandbox id and name are required")
	}
	reserved, err := r.IsReservedSandboxID(v.ID)
	if err != nil {
		return err
	}
	if reserved {
		if v.ProjectID != "" && v.ProjectID != "platform" {
			return fmt.Errorf("沙箱标识 %s 保留给平台默认沙箱", DefaultSandboxProfileID)
		}
		v.ID, v.ProjectID = DefaultSandboxProfileID, ""
	}
	if err := domain.ValidateEnvironmentVariables(v.Environment); err != nil {
		return fmt.Errorf("sandbox environment: %w", err)
	}
	if strings.TrimSpace(v.Driver) == domain.SandboxDriverLocal {
		return errors.New("local 沙箱已移除，请改用 native 沙箱")
	}
	stored := normalizeSandboxProfile(v)
	if err := domain.ValidateSandboxAssets(stored); err != nil {
		return err
	}
	return upsert(r.DB, "sandboxes", map[string]any{
		"id": stored.ID, "name": stored.Name, "payload": mustJSON(stored),
	})
}

func (r *CatalogRepo) DeleteSandbox(id string) error {
	reserved, err := r.IsReservedSandboxID(id)
	if err != nil {
		return err
	}
	if reserved {
		return errors.New("默认运行沙箱不能删除；可编辑配置或新建其他沙箱")
	}
	if _, ok := r.Sandbox(id); !ok {
		return fmt.Errorf("sandbox not found")
	}
	return r.DB.Table("sandboxes").Where("id = ?", id).Delete(nil).Error
}

// SandboxForDelete captures the persisted payload used to authorize a delete.
func (r *CatalogRepo) SandboxForDelete(ctx context.Context, id string) (assetstore.SandboxDeleteSnapshot, bool, error) {
	reserved, err := r.IsReservedSandboxID(id)
	if err != nil {
		return assetstore.SandboxDeleteSnapshot{}, false, err
	}
	if reserved {
		profile, found, err := r.LookupWorkflowSandbox(ctx, id)
		return assetstore.SandboxDeleteSnapshot{Profile: profile}, found, err
	}

	var row sandboxRow
	err = r.DB.WithContext(ctx).Select("id", "payload").Where("id = ?", id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return assetstore.SandboxDeleteSnapshot{}, false, nil
	}
	if err != nil {
		return assetstore.SandboxDeleteSnapshot{}, false, err
	}
	var profile domain.SandboxProfile
	if err := json.Unmarshal(row.Payload, &profile); err != nil {
		return assetstore.SandboxDeleteSnapshot{}, false, err
	}
	if profile.ID != row.ID {
		return assetstore.SandboxDeleteSnapshot{}, false, errors.New("sandbox payload ID differs from its stored ID")
	}
	return assetstore.SandboxDeleteSnapshot{
		Profile: platformSandboxProfile(profile), Revision: fmt.Sprintf("%x", sha256.Sum256(row.Payload)),
	}, true, nil
}

// DeleteSandboxForSnapshot compares the authorized payload under the same
// transaction that removes the row. It also works on catalogs predating a
// separate sandbox revision column.
func (r *CatalogRepo) DeleteSandboxForSnapshot(ctx context.Context, snapshot assetstore.SandboxDeleteSnapshot) error {
	id := snapshot.Profile.ID
	reserved, err := r.IsReservedSandboxID(id)
	if err != nil {
		return err
	}
	if reserved {
		return errors.New("默认运行沙箱不能删除；可编辑配置或新建其他沙箱")
	}
	if id == "" || snapshot.Revision == "" {
		return assetstore.ErrChanged
	}
	return r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var row sandboxRow
		err := r.locking(tx).Select("id", "payload").Where("id = ?", id).Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return assetstore.ErrChanged
		}
		if err != nil {
			return err
		}
		if row.ID != id || snapshot.Revision != fmt.Sprintf("%x", sha256.Sum256(row.Payload)) {
			return assetstore.ErrChanged
		}
		result := tx.Where("id = ?", row.ID).Delete(&sandboxRow{})
		if result.Error == nil && result.RowsAffected != 1 {
			return assetstore.ErrChanged
		}
		return result.Error
	})
}

// ---------- Workflows ----------

// Workflows lists project LOOPs plus stored generic templates. A leftover
// workflows-table row occupying a generic id is filtered out so the template
// stays authoritative. Generic templates always sort after the stored LOOPs
// (master semantics: the stored list is sorted by UpdatedAt, generics are
// appended).
func (r *CatalogRepo) Workflows() []domain.WorkflowDefinition {
	generic := r.GenericWorkflows()
	reserved := make(map[string]bool, len(generic))
	for _, template := range generic {
		reserved[template.ID] = true
	}
	stored := payloadList[domain.WorkflowDefinition](r.DB, "workflows", "")
	out := make([]domain.WorkflowDefinition, 0, len(stored)+len(generic))
	for _, workflow := range stored {
		workflow = workflowstore.NormalizeDefinition(workflow)
		if reserved[workflow.ID] {
			continue
		}
		out = append(out, workflow)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UpdatedAt.After(out[j].UpdatedAt) })
	return append(out, generic...)
}

// Workflow resolves a custom LOOP or a generic_templates row. Generic ids stay
// reserved so a leftover workflows-table collision cannot shadow the template.
func (r *CatalogRepo) Workflow(id string) (domain.WorkflowDefinition, bool) {
	if wf, ok := r.GenericWorkflowByID(id); ok {
		return wf, true
	}
	workflow, ok := payloadOne[domain.WorkflowDefinition](r.DB, "workflows", id)
	if !ok {
		return domain.WorkflowDefinition{}, false
	}
	return workflowstore.NormalizeDefinition(workflow), ok
}

// storedWorkflow reads only the physical workflows table, ignoring the
// generic-template fallback. Writers use it for existence checks so a legacy
// colliding row stays writable and never conflicts with template revisions.
func (r *CatalogRepo) storedWorkflow(id string) (domain.WorkflowDefinition, bool) {
	workflow, ok := payloadOne[domain.WorkflowDefinition](r.DB, "workflows", id)
	if !ok {
		return domain.WorkflowDefinition{}, false
	}
	return workflowstore.NormalizeDefinition(workflow), ok
}

// ---------- Repositories ----------

// NormalizeRepositoryWorkBranchNaming resolves the repository's CLI and stores
// a raw model ID, so a model qualifier cannot select a different CLI at runtime.
func NormalizeRepositoryWorkBranchNaming(naming domain.WorkBranchNaming) (domain.WorkBranchNaming, error) {
	if naming.Mode != domain.WorkBranchNamingAI || strings.TrimSpace(naming.ExecutorID) == "" {
		return naming.Normalize()
	}
	executor, ok := BuiltInExecutor(naming.ExecutorID)
	if !ok {
		return domain.WorkBranchNaming{}, fmt.Errorf("AI 分支命名不支持执行器 %q", naming.ExecutorID)
	}
	prefix, model, qualified := strings.Cut(strings.TrimSpace(naming.Model), ":")
	if modelExecutor, known := BuiltInExecutorForKind(prefix); qualified && known {
		if modelExecutor.Kind != executor.Kind {
			return domain.WorkBranchNaming{}, fmt.Errorf("模型 ID 与所选 CLI 不匹配")
		}
		next, _, nested := strings.Cut(strings.TrimSpace(model), ":")
		if _, known := BuiltInExecutorForKind(next); nested && known {
			return domain.WorkBranchNaming{}, fmt.Errorf("请填写模型的原始 ID")
		}
		naming.Model = model
	}
	return naming.Normalize()
}

func (r *CatalogRepo) Repositories() []domain.Repository {
	out := payloadList[domain.Repository](r.DB, "repositories", "")
	sort.Slice(out, func(i, j int) bool {
		if out[i].ProjectID == out[j].ProjectID {
			return out[i].Name < out[j].Name
		}
		return out[i].ProjectID < out[j].ProjectID
	})
	return out
}

func (r *CatalogRepo) Repository(id string) (domain.Repository, bool) {
	return payloadOne[domain.Repository](r.DB, "repositories", id)
}

func (r *CatalogRepo) PutRepository(v domain.Repository) error {
	if _, ok := r.projects.Project(v.ProjectID); !ok {
		return fmt.Errorf("project not found")
	}
	now := time.Now().UTC()
	if old, ok := r.Repository(v.ID); ok {
		v.CreatedAt = old.CreatedAt
	} else {
		v.CreatedAt = now
	}
	v.UpdatedAt = now
	return upsert(r.DB, "repositories", map[string]any{
		"id": v.ID, "project_id": v.ProjectID, "name": v.Name, "payload": mustJSON(v),
		"created_at": timePtr(v.CreatedAt), "updated_at": timePtr(v.UpdatedAt),
	})
}

func (r *CatalogRepo) DeleteRepository(id string) error {
	return r.DB.Table("repositories").Where("id = ?", id).Delete(nil).Error
}

// ---------- Sync config / Schedule jobs ----------

func (r *CatalogRepo) SyncConfig() domain.SyncConfig {
	cfg, _ := payloadOne[domain.SyncConfig](r.DB, "sync_config", mysqlSyncConfigID)
	return cfg
}

func (r *CatalogRepo) PutSyncConfig(cfg domain.SyncConfig) error {
	current := r.SyncConfig()
	cfg.PlaybookSeedRev = current.PlaybookSeedRev
	return upsert(r.DB, "sync_config", map[string]any{
		"id": mysqlSyncConfigID, "payload": mustJSON(cfg), "updated_at": timePtr(time.Now().UTC()),
	})
}

// ---------- Definition revisions ----------

const maxRevisionsPerEntity = 20

// snapshotRevision archives the previous version of a definition before it is
// overwritten.
func (r *CatalogRepo) snapshotRevision(kind, entityID, name string, version, revision int, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	item := domain.DefinitionRevision{
		ID:        fmt.Sprintf("%s-%s-%d-%d-%d", kind, entityID, version, revision, time.Now().UTC().UnixNano()),
		Kind:      kind,
		EntityID:  entityID,
		Version:   version,
		Revision:  revision,
		Name:      name,
		Summary:   fmt.Sprintf("%s v%d #%d", name, version, revision),
		Payload:   raw,
		CreatedAt: time.Now().UTC(),
	}
	if err := upsert(r.DB, "definition_revisions", map[string]any{
		"id": item.ID, "kind": item.Kind, "entity_id": item.EntityID, "version": item.Version,
		"revision": item.Revision, "name": item.Name, "payload": mustJSON(item), "created_at": timePtr(item.CreatedAt),
	}); err != nil {
		return err
	}
	var dropped []string
	// MySQL 要求 OFFSET 必须搭配 LIMIT（master 原实现为
	// LIMIT 18446744073709551615 OFFSET ?）；gorm 在仅有 Offset 时会生成
	// 非法 SQL。sqlite 不接受超出 int64 的 LIMIT 字面量，故按方言分别处理。
	if r.isMySQL() {
		if err := r.DB.Raw(
			"SELECT id FROM definition_revisions WHERE kind = ? AND entity_id = ? "+
				"ORDER BY created_at DESC LIMIT 18446744073709551615 OFFSET ?",
			kind, entityID, maxRevisionsPerEntity).Scan(&dropped).Error; err != nil {
			return err
		}
	} else {
		if err := r.DB.Table("definition_revisions").Select("id").
			Where("kind = ? AND entity_id = ?", kind, entityID).
			Order("created_at DESC").
			Limit(math.MaxInt64).Offset(maxRevisionsPerEntity).
			Scan(&dropped).Error; err != nil {
			return err
		}
	}
	for _, id := range dropped {
		if err := r.DB.Table("definition_revisions").Where("id = ?", id).Delete(nil).Error; err != nil {
			return err
		}
	}
	return nil
}

func (r *CatalogRepo) Revisions(kind, entityID string) []domain.DefinitionRevision {
	out := payloadList[domain.DefinitionRevision](r.DB, "definition_revisions", "kind = ? AND entity_id = ?", kind, entityID)
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	return out
}

func (r *CatalogRepo) Revision(id string) (domain.DefinitionRevision, bool) {
	return payloadOne[domain.DefinitionRevision](r.DB, "definition_revisions", id)
}

func (r *CatalogRepo) RestoreAgentRevision(id string) (domain.AgentDefinition, error) {
	rev, ok := r.Revision(id)
	if !ok || rev.Kind != "agent" {
		return domain.AgentDefinition{}, fmt.Errorf("revision not found")
	}
	var agent domain.AgentDefinition
	if err := json.Unmarshal(rev.Payload, &agent); err != nil {
		return domain.AgentDefinition{}, err
	}
	if current, found := r.Agent(agent.ID); found {
		agent.Version = current.Version + 1
	}
	return agent, r.PutAgent(agent)
}

// ---------- Production LOOP ids ----------

const (
	issueFixWorkflowID    = issuestore.IssueFixWorkflowID
	requirementWorkflowID = issuestore.RequirementWorkflowID
)

// DefaultWorkflowID returns the production LOOP to bind when an issue has none.
func DefaultWorkflowID(source, kind string) string {
	return issuestore.DefaultWorkflowID(source, kind)
}

// ProjectIssueWorkflowID is the conventional per-project defect LOOP id.
func ProjectIssueWorkflowID(projectID string) string {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return ""
	}
	return projectID + "-issue-fix"
}

// normalizeSandboxProfile keeps only what a driver uses; the removed local
// driver becomes native.
func normalizeSandboxProfile(profile domain.SandboxProfile) domain.SandboxProfile {
	profile.Driver = strings.TrimSpace(profile.Driver)
	profile.DockerfileID = ""
	// Each driver keeps only its own recipe, so switching drivers drops the
	// other one instead of failing the save.
	if profile.Driver != domain.SandboxDriverDocker {
		profile.Dockerfile = nil
		profile.Privileged = false
	}
	switch profile.Driver {
	case domain.SandboxDriverLocal, domain.SandboxDriverNative, domain.SandboxDriverSeatbelt, domain.SandboxDriverBwrap:
		profile.Driver = domain.SandboxDriverNative
		profile.ReadOnlyRootFS = false
	}
	return profile
}
