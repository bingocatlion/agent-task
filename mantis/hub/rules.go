package hub

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type RuleInput = storage.RuleInput
type RuleBinding = storage.RuleBinding
type RuleQuery struct {
	Project      string `json:"project"`
	Target       string `json:"target,omitempty"`
	RepositoryID string `json:"repository_id,omitempty"`
	TaskID       string `json:"task_id,omitempty"`
	Format       string `json:"format,omitempty"`
	ClaudeMode   string `json:"claude_mode,omitempty"`
}
type Rule = storage.Rule
type EffectiveRules struct {
	Filename string               `json:"filename"`
	Content  string               `json:"content"`
	Rules    []Rule               `json:"rules"`
	Blocks   []EffectiveRuleBlock `json:"blocks,omitempty"`
	Digest   string               `json:"rules_digest"`
	Files    []RuleOutputFile     `json:"files,omitempty"`
}

func (s *Store) PublishRule(ctx context.Context, actor Actor, in RuleInput) (Rule, error) {
	if err := ownerOnly(actor); err != nil {
		return Rule{}, err
	}
	if err := validateRuleInput(in); err != nil {
		return Rule{}, err
	}
	return runKeyedRuleCatalogCommand(ctx, s.db, in.RequestID, func(tx *sql.Tx, receipts storage.RuleCatalogReceiptWriter) (Rule, error) {
		return in.RecordPublication(ctx, receipts, func(input RuleInput) (Rule, error) {
			out := Rule{RuleInput: input, Author: actor.ID, Created: s.now().UTC()}
			version, err := sqlite.InsertLegacyRule(ctx, tx, out)
			out.Version = version
			return out, err
		})
	})
}

func validateRuleInput(in RuleInput) error {
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return err
	}
	if !validID(in.Slug) || strings.TrimSpace(in.Body) == "" || len(in.Body) > 64*1024 {
		return fault("VALIDATION", "Supply a rule slug and a body up to 64 KiB.")
	}
	return nil
}
func (s *Store) BindRule(ctx context.Context, actor Actor, in RuleBinding) (RuleBinding, error) {
	if err := ownerOnly(actor); err != nil {
		return RuleBinding{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return RuleBinding{}, err
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return RuleBinding{}, err
	}
	return runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (RuleBinding, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return RuleBinding{}, err
		}
		return in.Record(ctx, receipts, func(binding RuleBinding) (RuleBinding, error) {
			err := sqlite.CheckLegacyRuleVersion(ctx, tx, binding)
			if errors.Is(err, sql.ErrNoRows) {
				return RuleBinding{}, fault("NOT_FOUND", "Rule or pinned version not found.")
			}
			if err != nil {
				return RuleBinding{}, err
			}
			return binding, sqlite.SaveLegacyRuleBinding(ctx, tx, binding)
		})
	})
}

func (s *Store) Rules(ctx context.Context, actor Actor, in RuleQuery) (EffectiveRules, error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return EffectiveRules{}, err
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (EffectiveRules, error) {
		var task *Task
		if in.TaskID != "" {
			if err := s.allowTaskContext(ctx, tx, actor, taskInput{Project: in.Project, TaskID: in.TaskID}); err != nil {
				return EffectiveRules{}, err
			}
			item, err := readSQLiteTask(ctx, tx, in.Project, in.TaskID)
			if err != nil {
				return EffectiveRules{}, err
			}
			task = &item
		} else if !actor.Owner {
			if err := requireActive(ctx, tx, actor, s.now().UnixMilli()); err != nil {
				return EffectiveRules{}, err
			}
		}
		return s.renderProjectRules(ctx, tx, actor, in, task)
	})
}

func ruleOutputFilename(in *RuleQuery, hasTask bool) (string, error) {
	if in.Target == "" {
		in.Target = "codex"
	}
	files := map[string]string{"codex": "AGENTS.md", "claude": "CLAUDE.md", "cursor": ".cursor/rules/mantis.mdc"}
	f, ok := files[in.Target]
	if !ok {
		return "", fault("VALIDATION", "Use codex, claude, or cursor.")
	}
	if in.Format != "" && in.Format != "merged_markdown" && in.Format != "files" {
		return "", fault("VALIDATION", "Use merged_markdown or files as the rules format.")
	}
	if in.Format == "files" && hasTask {
		return "", fault("VALIDATION", "Use merged_markdown for task-specific rules.")
	}
	if in.ClaudeMode != "" && (in.Target != "claude" || in.Format != "files" ||
		(in.ClaudeMode != "inline" && in.ClaudeMode != "import")) {
		return "", fault("VALIDATION", "Use inline or import with the Claude files format.")
	}
	return f, nil
}

func (s *Store) renderProjectRules(ctx context.Context, tx *sql.Tx, actor Actor, in RuleQuery, task *Task) (EffectiveRules, error) {
	f, err := ruleOutputFilename(&in, task != nil || in.TaskID != "")
	if err != nil {
		return EffectiveRules{}, err
	}
	labels := []string{}
	if task != nil {
		labels = normalizeTaskLabels(task.Labels)
		origin, err := sqlite.ReadPlanSource(ctx, tx, in.Project, task.Change)
		if err != nil {
			return EffectiveRules{}, err
		}
		if origin != nil {
			if in.RepositoryID != "" && in.RepositoryID != origin.RepositoryID {
				return EffectiveRules{}, fault("VALIDATION", "The selected task belongs to a different repository.")
			}
			in.RepositoryID = origin.RepositoryID
		}
	}
	if err := requireRuleRepository(ctx, tx, in.Project, in.RepositoryID); err != nil {
		return EffectiveRules{}, err
	}
	legacy, err := sqlite.ReadBoundRules(ctx, tx, in.Project)
	if err != nil {
		return EffectiveRules{}, err
	}
	out := EffectiveRules{Filename: f, Rules: []Rule{}}
	var content strings.Builder
	writeRuleHeader(in, &content)
	for _, r := range legacy {
		appendLegacyRule(&out, &content, r)
	}
	if err := s.appendReleasedRules(ctx, tx, actor, in, labels, &out, &content); err != nil {
		return EffectiveRules{}, err
	}
	return finalizeRuleOutput(in, out, content.String()), nil
}

func appendLegacyRule(out *EffectiveRules, content *strings.Builder, rule Rule) {
	out.Rules = append(out.Rules, rule)
	content.WriteString("## " + rule.Slug + "\n\n" + strings.TrimSpace(rule.Body) + "\n\n")
}

func writeRuleHeader(in RuleQuery, content *strings.Builder) {
	if in.Target == "cursor" {
		content.WriteString("---\ndescription: Mantis project rules\nalwaysApply: true\n---\n\n")
	}
}

func finalizeRuleOutput(in RuleQuery, out EffectiveRules, content string) EffectiveRules {
	out.Content = content
	out.Digest = hash(out.Content)
	if in.Format == "files" {
		if in.ClaudeMode == "import" && out.Content != "" {
			imported := strings.ReplaceAll(out.Content, "\r\n", "\n")
			out.Files = append(out.Files, RuleOutputFile{Filename: ".hub/rules/claude.md", Content: imported, Digest: hash(imported)})
			out.Content = "@.hub/rules/claude.md\n"
		}
		out.Files = append(out.Files, RuleOutputFile{Filename: out.Filename, Content: out.Content, Digest: hash(out.Content)})
		slices.SortFunc(out.Files, func(a, b RuleOutputFile) int { return strings.Compare(a.Filename, b.Filename) })
		out.Digest = RuleFilesDigest(out.Files)
	}
	return out
}
