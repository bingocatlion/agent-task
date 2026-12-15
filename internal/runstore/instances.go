// SPDX-License-Identifier: GPL-3.0-only

package runstore

import "time"

// Instance advertises where a control-plane process can receive a wakeup and
// which host owns its workspaces. Registration expires without heartbeats.
type Instance struct {
	InstanceID    string
	Role          string
	ControlURL    string
	WorkspaceHost string
}

// InstanceRegistry locates live processes without depending on a storage
// engine. WorkspaceHostAlive errs on the side of retaining the current host
// during a storage outage to avoid losing its uncommitted workspace.
type InstanceRegistry interface {
	HeartbeatEngineInstance(instance Instance, ttl time.Duration) error
	DeleteEngineInstance(instanceID string) error
	EngineInstanceControlURL(instanceID string) string
	HasLiveWorker() bool
	LiveWorkerControlURLs() []string
	WorkspaceHostAlive(host string) bool
	WorkspaceHostControlURL(host string) string
}
