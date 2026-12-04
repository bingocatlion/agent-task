// SPDX-License-Identifier: GPL-3.0-only
package domain

const NotificationSourceHub = "hub_event"

// HubEventNotice identifies a committed event within a Hub authority and project.
type HubEventNotice struct {
	Source  string `json:"source"`
	Project string `json:"project"`
	Cursor  int64  `json:"cursor"`
	Kind    string `json:"kind"`
	Status  string `json:"status"`
}
