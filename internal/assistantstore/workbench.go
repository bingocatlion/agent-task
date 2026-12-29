// SPDX-License-Identifier: GPL-3.0-only

package assistantstore

// Workbench keeps user-owned history, running generations and personal
// schedules in the same account authority.
type Workbench interface {
	History
	Generations
	ScheduledTasks
}
