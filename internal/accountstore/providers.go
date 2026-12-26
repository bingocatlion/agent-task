// SPDX-License-Identifier: GPL-3.0-only
package accountstore

import "agentflow/internal/domain"

// ProviderAccounts owns personal CLI credentials and assistant preferences.
// Public account reads remain on Store.Identity.
type ProviderAccounts interface {
	EvaluationAccounts
	UpdateUserCredentials(id int64, update UserCredentialUpdate) (domain.User, error)
}

type UserCredentialUpdate struct {
	AssistantDefaults            *domain.AssistantDefaults `json:"assistantDefaults"`
	CodeBuddyAPIKey              string                    `json:"codeBuddyApiKey"`
	CodeBuddyAPIKeyClear         bool                      `json:"codeBuddyApiKeyClear"`
	CodeBuddyBaseURL             *string                   `json:"codeBuddyBaseUrl"`
	CodeBuddyInternetEnvironment *string                   `json:"codeBuddyInternetEnvironment"`
	CodeBuddyModels              *[]domain.CLIModel        `json:"codeBuddyModels"`
	CodexAPIKey                  string                    `json:"codexApiKey"`
	CodexAPIKeyClear             bool                      `json:"codexApiKeyClear"`
	CodexBaseURL                 *string                   `json:"codexBaseUrl"`
	CodexModels                  *[]domain.CLIModel        `json:"codexModels"`
	ClaudeCodeAPIKey             string                    `json:"claudeCodeApiKey"`
	ClaudeCodeAPIKeyClear        bool                      `json:"claudeCodeApiKeyClear"`
	ClaudeCodeBaseURL            *string                   `json:"claudeCodeBaseUrl"`
	ClaudeCodeModels             *[]domain.CLIModel        `json:"claudeCodeModels"`
	// AgentCLICredentials updates the agent CLIs by kind; absent fields keep
	// the stored value. CodeBuddy, Codex and Claude Code stay on their own columns.
	AgentCLICredentials map[string]AgentCLICredentialUpdate `json:"agentCliCredentials"`
}

type AgentCLICredentialUpdate struct {
	APIKey      string             `json:"apiKey"`
	APIKeyClear bool               `json:"apiKeyClear"`
	BaseURL     *string            `json:"baseUrl"`
	Protocol    *string            `json:"protocol"`
	Models      *[]domain.CLIModel `json:"models"`
	// DiscoveredForKey prevents a refresh for an old key from replacing the
	// new key's models.
	DiscoveredForKey string `json:"-"`
}
