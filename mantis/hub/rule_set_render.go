// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"slices"
	"strings"

	minijinja "github.com/mitsuhiko/minijinja/minijinja-go/v3"
	"mantis.local/mantis/hub/storage/sqlite"
)

type RuleBlockSource struct {
	RuleDelivery
	RuleSet         string   `json:"rule_set,omitempty"`
	RepositoryID    string   `json:"repository_id,omitempty"`
	Release         int      `json:"release"`
	Version         int      `json:"version"`
	Target          string   `json:"target"`
	MergeMode       string   `json:"merge_mode"`
	Layer           string   `json:"layer"`
	Priority        int      `json:"priority"`
	AppliesToLabels []string `json:"applies_to_labels,omitempty"`
}

type EffectiveRuleBlock struct {
	LogicalPath string            `json:"logical_path"`
	Sources     []RuleBlockSource `json:"sources"`
}

type mergedRuleBlock struct {
	EffectiveRuleBlock
	bodies []ruleRenderBody
}

type ruleRenderBody struct {
	body, defaults string
	template       bool
}

func readReleasedRuleBlocks(ctx context.Context, tx *sql.Tx, in RuleQuery, labels []string) (map[string]mergedRuleBlock, error) {
	scope := RuleSetScope{Project: in.Project, RepositoryID: in.RepositoryID}
	rows, err := sqlite.ReadReleasedRuleBlocks(ctx, tx, scope, in.Target, labels)
	if err != nil {
		return nil, err
	}
	blocks := map[string]mergedRuleBlock{}
	layers := [...]string{"global", "project", "repository", "override", "override"}
	for _, row := range rows {
		file, set := row.File, row.Selection
		src := RuleBlockSource{RuleDelivery: file.RuleDelivery, RuleSet: set.RuleSet, RepositoryID: set.RepositoryID,
			Release: set.Release, Version: file.Version, Target: file.Target, MergeMode: file.MergeMode,
			Layer: layers[row.Layer], Priority: set.Priority, AppliesToLabels: file.AppliesToLabels}
		if len(file.AppliesToLabels) > 0 {
			src.Layer = "task"
		}
		mergeRuleBlock(blocks, file.LogicalPath, src, ruleRenderBody{body: file.Body, defaults: row.Defaults, template: file.Template})
	}
	return blocks, nil
}

func mergeRuleBlock(blocks map[string]mergedRuleBlock, path string, src RuleBlockSource, body ruleRenderBody) {
	if src.MergeMode == "remove" {
		delete(blocks, path)
		return
	}
	block := blocks[path]
	block.LogicalPath = path
	if src.MergeMode == "replace" {
		block.bodies = nil
		block.Sources = nil
	}
	block.bodies = append(block.bodies, body)
	block.Sources = append(block.Sources, src)
	blocks[path] = block
}

func (s *Store) appendReleasedRules(ctx context.Context, tx *sql.Tx, actor Actor, in RuleQuery,
	labels []string, out *EffectiveRules, content *strings.Builder) error {
	blocks, err := readReleasedRuleBlocks(ctx, tx, in, labels)
	if err != nil {
		return err
	}
	return appendRuleBlocks(ctx, in, blocks, out, content, func() (ruleTemplateContext, error) {
		return s.ruleTemplateContext(ctx, tx, actor, in)
	})
}

func appendRuleBlocks(ctx context.Context, in RuleQuery, blocks map[string]mergedRuleBlock,
	out *EffectiveRules, content *strings.Builder, templateContext func() (ruleTemplateContext, error)) error {
	var err error
	paths := make([]string, 0, len(blocks))
	for path := range blocks {
		paths = append(paths, path)
	}
	slices.Sort(paths)
	var env *minijinja.Environment
	var runtime ruleTemplateContext
	native := map[string]*strings.Builder{}
	for _, path := range paths {
		block := blocks[path]
		out.Blocks = append(out.Blocks, block.EffectiveRuleBlock)
		mainHeading := false
		for i, snippet := range block.bodies {
			body := snippet.body
			if snippet.template {
				if env == nil {
					runtime, err = templateContext()
					if err != nil {
						return err
					}
					env = newRuleTemplateEnvironment()
				}
				body, err = renderRuleTemplate(ctx, env, body, snippet.defaults, path, runtime)
				if err != nil {
					return err
				}
			}
			delivery := block.Sources[i].RuleDelivery
			if filename, scoped := nativeRuleFilename(in.Target, path, delivery); in.Format == "files" && scoped {
				file := native[filename]
				if file == nil {
					file = &strings.Builder{}
					file.WriteString(nativeRuleFrontMatter(in.Target, delivery) + "## " + path + "\n\n")
					native[filename] = file
				}
				file.WriteString(strings.ReplaceAll(strings.TrimSpace(body), "\r\n", "\n") + "\n\n")
				continue
			}
			if !mainHeading {
				content.WriteString("## " + path + "\n\n")
				mainHeading = true
			}
			content.WriteString(deliveryHint(delivery) + strings.TrimSpace(body) + "\n\n")
		}
	}
	for filename, file := range native {
		raw := file.String()
		out.Files = append(out.Files, RuleOutputFile{Filename: filename, Content: raw, Digest: hash(raw)})
	}
	return nil
}
