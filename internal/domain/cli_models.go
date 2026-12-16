// SPDX-License-Identifier: GPL-3.0-only

package domain

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	maxCLIModels        = 100
	maxCLIModelNameRune = 64
)

// NormalizeCLIModels validates and copies a manually saved model catalog.
func NormalizeCLIModels(models []CLIModel) ([]CLIModel, error) {
	if len(models) > maxCLIModels {
		return nil, fmt.Errorf("模型目录最多 %d 个", maxCLIModels)
	}
	out := make([]CLIModel, 0, len(models))
	seen := map[string]bool{}
	for _, model := range models {
		id, name := strings.TrimSpace(model.ID), strings.TrimSpace(model.Name)
		if err := ValidateCLIModelID(id); err != nil {
			return nil, err
		}
		if seen[id] {
			return nil, fmt.Errorf("模型 ID %s 重复", id)
		}
		seen[id] = true
		if utf8.RuneCountInString(name) > maxCLIModelNameRune {
			return nil, fmt.Errorf("显示名称长度不能超过 %d 个字符", maxCLIModelNameRune)
		}
		for _, r := range name {
			if r < ' ' || r == 0x7f {
				return nil, errors.New("显示名称不能包含控制字符")
			}
		}
		if name == id {
			name = ""
		}
		efforts, defaultEffort, err := normalizeCLIModelEfforts(model.Efforts, model.DefaultEffort)
		if err != nil {
			return nil, fmt.Errorf("模型 %s：%w", id, err)
		}
		reasoningEfforts, err := normalizeCLIReasoningEfforts(model.ReasoningEfforts)
		if err != nil {
			return nil, fmt.Errorf("模型 %s：%w", id, err)
		}
		discoveredEfforts, err := normalizeCLIReasoningEfforts(model.DiscoveredReasoningEfforts)
		if err != nil {
			return nil, fmt.Errorf("模型 %s：%w", id, err)
		}
		out = append(out, CLIModel{
			ID: id, Name: name, Efforts: efforts, DefaultEffort: defaultEffort,
			ReasoningEfforts: reasoningEfforts, DiscoveredReasoningEfforts: discoveredEfforts,
		})
	}
	return out, nil
}

func normalizeCLIReasoningEfforts(raw *[]string) (*[]string, error) {
	if raw == nil {
		return nil, nil
	}
	levels := make([]string, 0, len(*raw))
	for _, level := range *raw {
		level = strings.TrimSpace(level)
		supported := false
		for _, allowed := range ExecutorEffortLevels {
			if slices.Contains(allowed, level) {
				supported = true
				break
			}
		}
		if !supported {
			return nil, fmt.Errorf("不支持思考强度 %q", level)
		}
		if !slices.Contains(levels, level) {
			levels = append(levels, level)
		}
	}
	return &levels, nil
}

// normalizeCLIModelEfforts checks the effort→model ID mapping of a Cursor
// model family: efforts are Cursor's levels and every target is a valid
// model ID. A default outside the mapping is dropped.
func normalizeCLIModelEfforts(efforts map[string]string, defaultEffort string) (map[string]string, string, error) {
	if len(efforts) == 0 {
		return nil, "", nil
	}
	levels := ExecutorEffortLevels["cursor"]
	out := make(map[string]string, len(efforts))
	for effort, raw := range efforts {
		effort, raw = strings.TrimSpace(effort), strings.TrimSpace(raw)
		if !slices.Contains(levels, effort) {
			return nil, "", fmt.Errorf("不支持思考强度 %q", effort)
		}
		if err := ValidateCLIModelID(raw); err != nil {
			return nil, "", err
		}
		out[effort] = raw
	}
	defaultEffort = strings.TrimSpace(defaultEffort)
	if _, ok := out[defaultEffort]; !ok {
		defaultEffort = ""
	}
	return out, defaultEffort, nil
}
