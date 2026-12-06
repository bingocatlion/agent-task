// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"net/url"
	"regexp"
	"strings"
	"unicode/utf8"

	minijinja "github.com/mitsuhiko/minijinja/minijinja-go/v3"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

var ruleVariableName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)

type ProjectRuleVariablesInput = storage.ProjectRuleVariablesInput
type ProjectRuleVariables = storage.ProjectRuleVariables

func encodeRuleVariables(vars map[string]any) (string, error) {
	for name := range vars {
		if !ruleVariableName.MatchString(name) {
			return "", fault("VALIDATION", "Use identifiers for top-level rule variables.")
		}
		switch name {
		case "project", "repo", "hub", "agent":
			return "", fault("VALIDATION", "Built-in rule variables cannot be replaced.")
		}
	}
	if len(vars) == 0 {
		return "{}", nil
	}
	raw, err := json.Marshal(vars)
	if err != nil || len(raw) > 32*1024 {
		return "", fault("VALIDATION", "Rule variables must be JSON and at most 32 KiB.")
	}
	return string(raw), nil
}

func readProjectRuleVariables(ctx context.Context, tx *sql.Tx, project string) (ProjectRuleVariables, error) {
	out, err := sqlite.ReadProjectRuleVariables(ctx, tx, project)
	if errors.Is(err, sql.ErrNoRows) {
		return ProjectRuleVariables{}, fault("NOT_FOUND", "Project not found.")
	}
	return out, err
}

func (s *Store) GetProjectRuleVariables(ctx context.Context, actor Actor, in projectRef) (ProjectRuleVariables, error) {
	if err := ownerOnly(actor); err != nil {
		return ProjectRuleVariables{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return ProjectRuleVariables{}, err
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (ProjectRuleVariables, error) {
		return readProjectRuleVariables(ctx, tx, in.Project)
	})
}

func (s *Store) SetProjectRuleVariables(ctx context.Context, actor Actor, in ProjectRuleVariablesInput) (ProjectRuleVariables, error) {
	if err := ownerOnly(actor); err != nil {
		return ProjectRuleVariables{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return ProjectRuleVariables{}, err
	}
	raw, err := prepareProjectRuleVariables(&in)
	if err != nil {
		return ProjectRuleVariables{}, err
	}
	return runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (ProjectRuleVariables, error) {
		return in.Record(ctx, receipts, raw, func() (ProjectRuleVariables, error) {
			current, err := readProjectRuleVariables(ctx, tx, in.Project)
			if err != nil {
				return ProjectRuleVariables{}, err
			}
			if current.Revision != *in.ExpectedRevision {
				return ProjectRuleVariables{}, fault("VERSION_CONFLICT", "Project rule variables changed. Read their current revision.")
			}
			if err := sqlite.UpdateProjectRuleVariables(ctx, tx, in.Project, in.Name, raw); err != nil {
				return ProjectRuleVariables{}, err
			}
			if err := event(ctx, tx, in.Project, "", actor.ID, "project.rules_changed", "variables", s.now().UnixMilli()); err != nil {
				return ProjectRuleVariables{}, err
			}
			return readProjectRuleVariables(ctx, tx, in.Project)
		})
	})
}

func prepareProjectRuleVariables(in *ProjectRuleVariablesInput) (string, error) {
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return "", err
	}
	in.Name = strings.TrimSpace(in.Name)
	if in.ExpectedRevision == nil || *in.ExpectedRevision < 0 || len(in.Name) > 256 || !utf8.ValidString(in.Name) {
		return "", fault("VALIDATION", "Supply the expected rule variable revision and an optional project name.")
	}
	return encodeRuleVariables(in.Variables)
}

func canonicalRuleBaseURL(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" ||
		u.User != nil || u.RawQuery != "" || u.ForceQuery || strings.Contains(raw, "#") {
		return "", errors.New("Hub public URL must be an HTTP(S) base URL without user info, query, or fragment")
	}
	return strings.TrimRight(u.String(), "/"), nil
}

type ruleTemplateContext struct {
	builtins map[string]any
	project  map[string]any
}

func (s *Store) ruleTemplateContext(ctx context.Context, tx *sql.Tx, actor Actor, in RuleQuery) (ruleTemplateContext, error) {
	project, err := readProjectRuleVariables(ctx, tx, in.Project)
	if err != nil {
		return ruleTemplateContext{}, err
	}
	repo := map[string]string{}
	if in.RepositoryID != "" {
		access, err := s.readRefAccess(ctx, tx, actor, RepositoryRef{Project: in.Project, RepositoryID: in.RepositoryID})
		if err != nil {
			return ruleTemplateContext{}, err
		}
		branch, err := sqlite.ReadRuleTemplateDefaultBranch(ctx, tx, in.RepositoryID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return ruleTemplateContext{}, err
		}
		if branch != "" && access.allowsBranch(branch) {
			repo["default_branch"] = branch
		}
	}
	return newRuleTemplateContext(in, project.Name, s.publicURL, repo, project.Variables), nil
}

func newRuleTemplateContext(in RuleQuery, name, publicURL string, repo map[string]string, project map[string]any) ruleTemplateContext {
	kind := in.Target
	if kind == "claude" {
		kind = "claude_code"
	}
	hub := map[string]string{}
	if publicURL != "" {
		hub["url"] = publicURL
	}
	return ruleTemplateContext{project: project, builtins: map[string]any{
		"project": map[string]string{"key": in.Project, "name": name},
		"repo":    repo, "hub": hub, "agent": map[string]string{"kind": kind},
	}}
}

func newRuleTemplateEnvironment() *minijinja.Environment {
	env := minijinja.NewEnvironment()
	env.SetUndefinedBehavior(minijinja.UndefinedStrict)
	env.SetRecursionLimit(64)
	fuel := uint64(25000)
	env.SetFuel(&fuel)
	return env
}

func ruleTemplateEnabled(body string, requested *bool) (bool, error) {
	if requested != nil && !*requested {
		return false, nil
	}
	if !strings.Contains(body, "{{") && !strings.Contains(body, "{%") && !strings.Contains(body, "{#") {
		return false, nil
	}
	if _, err := newRuleTemplateEnvironment().TemplateFromString(body); err != nil {
		return false, fault("RULE_TEMPLATE", "The rule body has invalid MiniJinja syntax.")
	}
	return true, nil
}

func renderRuleTemplate(ctx context.Context, env *minijinja.Environment, body, defaults, path string, runtime ruleTemplateContext) (string, error) {
	var vars map[string]any
	if err := json.Unmarshal([]byte(defaults), &vars); err != nil {
		return "", err
	}
	maps.Copy(vars, runtime.project)
	maps.Copy(vars, runtime.builtins)
	tmpl, err := env.TemplateFromNamedString(path, body)
	if err != nil {
		return "", fault("RULE_TEMPLATE", "Invalid template in rule "+path+".")
	}
	rendered, err := tmpl.RenderCtx(ctx, vars)
	if err != nil || len(rendered) > 256*1024 {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", fault("RULE_TEMPLATE", "Unable to render rule "+path+". Check required variables, template references, and rendering limits.")
	}
	return rendered, nil
}
