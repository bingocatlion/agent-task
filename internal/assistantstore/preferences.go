// SPDX-License-Identifier: GPL-3.0-only

package assistantstore

import "agentflow/internal/domain"

// Preferences stores the Main Bot configuration in the account repository's
// database. User IDs are meaningful only within that database.
type Preferences interface {
	ReadAssistantPreferences(userID int64) (domain.AssistantPreferences, error)
	PutAssistantPreferences(userID int64, preferences domain.AssistantPreferences) (domain.AssistantPreferences, error)
}
