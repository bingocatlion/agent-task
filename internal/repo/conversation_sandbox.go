package repo

import (
	"context"
	"strings"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
)

// ConversationSandbox validates an explicit choice without silently substituting
// a different toolchain or exposing another project's environment. A
// conversation workspace runs in a Docker sandbox with a Dockerfile, or in the
// execution machine's native lightweight sandbox.
func (r *CatalogRepo) ConversationSandbox(projectID, id string) (domain.SandboxProfile, error) {
	return assetstore.LookupConversationSandbox(context.Background(), r, projectID, id)
}

// ResolveConversationSandbox validates the chosen sandbox, or the platform
// generic Docker sandbox when nothing was chosen. An invalid choice is
// reported instead of being replaced.
func (r *CatalogRepo) ResolveConversationSandbox(projectID, chosen string) (domain.SandboxProfile, error) {
	id := strings.TrimSpace(chosen)
	if id == "" {
		id = GenericDockerSandboxID
	}
	return r.ConversationSandbox(projectID, id)
}

// ConversationSandboxes lists every sandbox a conversation of projectID may
// use.
func (r *CatalogRepo) ConversationSandboxes(projectID string) []domain.SandboxProfile {
	return assetstore.ConversationSandboxes(r.Sandboxes(), projectID)
}
