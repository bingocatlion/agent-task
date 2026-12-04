// SPDX-License-Identifier: GPL-3.0-only
package hub

import "context"

type taskRuleBaseline struct {
	RulesTarget      string `json:"rules_target,omitempty"`
	KnownRulesDigest string `json:"known_rules_digest,omitempty"`
}

func (in *taskRuleBaseline) normalize() error {
	if in.RulesTarget == "" {
		in.RulesTarget = "codex"
	}
	if !validSessionRuleTarget(in.RulesTarget) || (in.KnownRulesDigest != "" && !canonicalSnapshotDigest(in.KnownRulesDigest)) {
		return fault("VALIDATION", "Use a supported rule target and a SHA-256 digest for the previous rules.")
	}
	return nil
}

type taskRuleNotice struct {
	RulesTarget  string `json:"rules_target"`
	RulesDigest  string `json:"rules_digest,omitempty"`
	RulesChanged *bool  `json:"rules_changed,omitempty"`
	RulesError   *Fault `json:"rules_error,omitempty"`
}

type nextTaskRuleInput struct {
	ClaimInput
	taskRuleBaseline
}

type claimRuleResult struct {
	*Claim
	taskRuleNotice
}

type heartbeatRuleInput struct {
	HeartbeatInput
	taskRuleBaseline
}

type heartbeatRuleResult struct {
	TaskDetail
	taskRuleNotice
}

func (s *Store) claimNextWithRules(ctx context.Context, actor Actor, in nextTaskRuleInput) (*claimRuleResult, error) {
	if err := in.taskRuleBaseline.normalize(); err != nil {
		return nil, err
	}
	claim, err := s.ClaimNext(ctx, actor, in.ClaimInput)
	if err != nil || claim == nil {
		return nil, err
	}
	return &claimRuleResult{Claim: claim, taskRuleNotice: s.readTaskRuleNotice(ctx, actor, claim.Task, in.taskRuleBaseline)}, nil
}

func (s *Store) heartbeatWithRules(ctx context.Context, actor Actor, in heartbeatRuleInput) (heartbeatRuleResult, error) {
	if err := in.taskRuleBaseline.normalize(); err != nil {
		return heartbeatRuleResult{}, err
	}
	detail, err := s.HeartbeatWithProgress(ctx, actor, in.HeartbeatInput)
	if err != nil {
		return heartbeatRuleResult{}, err
	}
	return heartbeatRuleResult{TaskDetail: detail, taskRuleNotice: s.readTaskRuleNotice(ctx, actor, detail.Task, in.taskRuleBaseline)}, nil
}

// Read current rules after the lease command commits. A rendering failure
// cannot roll back work, and retrying a keyed claim uses the current rules.
func (s *Store) readTaskRuleNotice(ctx context.Context, actor Actor, task Task, in taskRuleBaseline) taskRuleNotice {
	return readTaskRuleNotice(ctx, actor, task, in, s.Rules)
}

func readTaskRuleNotice(ctx context.Context, actor Actor, task Task, in taskRuleBaseline,
	resolve func(context.Context, Actor, RuleQuery) (EffectiveRules, error)) taskRuleNotice {
	out := taskRuleNotice{RulesTarget: in.RulesTarget}
	if actor.credentialPolicy != "" {
		return out
	}
	rules, err := resolve(ctx, actor, RuleQuery{Project: task.Project, TaskID: task.ID, Target: in.RulesTarget})
	if err != nil {
		out.RulesError = PublicFault(err)
		return out
	}
	out.RulesDigest = rules.Digest
	if in.KnownRulesDigest != "" {
		changed := in.KnownRulesDigest != rules.Digest
		out.RulesChanged = &changed
	}
	return out
}
