package hub

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
)

type RuleInput struct {
	Slug string `json:"slug"`
	Body string `json:"body"`
}
type RuleBinding struct {
	Project  string `json:"project"`
	Slug     string `json:"slug"`
	Version  *int   `json:"version,omitempty"`
	Priority int    `json:"priority,omitempty"`
}
type RuleQuery struct {
	Project string `json:"project"`
	Target  string `json:"target,omitempty"`
}
type Rule struct {
	RuleInput
	Version int       `json:"version"`
	Author  string    `json:"author"`
	Created time.Time `json:"created_at"`
}
type EffectiveRules struct {
	Filename string `json:"filename"`
	Content  string `json:"content"`
	Rules    []Rule `json:"rules"`
}

func (s *Store) PublishRule(ctx context.Context, actor Actor, in RuleInput) (Rule, error) {
	if err := ownerOnly(actor); err != nil {
		return Rule{}, err
	}
	if !validID(in.Slug) || strings.TrimSpace(in.Body) == "" || len(in.Body) > 64*1024 {
		return Rule{}, fault("VALIDATION", "Supply a rule slug and a body up to 64 KiB.")
	}
	out := Rule{RuleInput: in, Author: actor.ID, Created: s.now().UTC()}
	err := s.db.QueryRowContext(ctx, `INSERT INTO rules(slug,version,body,author,created)
		VALUES(?,(SELECT COALESCE(MAX(version),0)+1 FROM rules WHERE slug=?),?,?,?) RETURNING version`,
		in.Slug, in.Slug, in.Body, actor.ID, out.Created.UnixMilli()).Scan(&out.Version)
	return out, err
}
func (s *Store) BindRule(ctx context.Context, actor Actor, in RuleBinding) (RuleBinding, error) {
	if err := ownerOnly(actor); err != nil {
		return RuleBinding{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return RuleBinding{}, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (RuleBinding, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return RuleBinding{}, err
		}
		var existing int
		err := tx.QueryRowContext(ctx, "SELECT version FROM rules WHERE slug=? AND (? IS NULL OR version=?) ORDER BY version DESC LIMIT 1", in.Slug, in.Version, in.Version).Scan(&existing)
		if errors.Is(err, sql.ErrNoRows) {
			return RuleBinding{}, fault("NOT_FOUND", "Rule or pinned version not found.")
		}
		if err != nil {
			return RuleBinding{}, err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO rule_bindings(project,slug,version,position) VALUES(?,?,?,?)
			ON CONFLICT(project,slug) DO UPDATE SET version=excluded.version,position=excluded.position`, in.Project, in.Slug, in.Version, in.Priority)
		return in, err
	})
}
func (s *Store) Rules(ctx context.Context, actor Actor, in RuleQuery) (EffectiveRules, error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return EffectiveRules{}, err
	}
	files := map[string]string{"": "AGENTS.md", "codex": "AGENTS.md", "claude": "CLAUDE.md", "cursor": ".cursor/rules/mantis.mdc"}
	f, ok := files[in.Target]
	if !ok {
		return EffectiveRules{}, fault("VALIDATION", "Use codex, claude, or cursor.")
	}
	rows, err := s.db.QueryContext(ctx, `SELECT r.slug,r.version,r.body,r.author,r.created FROM rule_bindings b
		JOIN rules r ON r.slug=b.slug AND r.version=COALESCE(b.version,(SELECT MAX(x.version) FROM rules x WHERE x.slug=b.slug))
		WHERE b.project=? ORDER BY b.position,b.slug`, in.Project)
	if err != nil {
		return EffectiveRules{}, err
	}
	defer rows.Close()
	out := EffectiveRules{Filename: f, Rules: []Rule{}}
	var content strings.Builder
	if in.Target == "cursor" {
		content.WriteString("---\ndescription: Mantis project rules\nalwaysApply: true\n---\n\n")
	}
	for rows.Next() {
		var r Rule
		var at int64
		if err := rows.Scan(&r.Slug, &r.Version, &r.Body, &r.Author, &at); err != nil {
			return EffectiveRules{}, err
		}
		r.Created = time.UnixMilli(at).UTC()
		out.Rules = append(out.Rules, r)
		content.WriteString("## " + r.Slug + "\n\n" + strings.TrimSpace(r.Body) + "\n\n")
	}
	out.Content = content.String()
	return out, rows.Err()
}
