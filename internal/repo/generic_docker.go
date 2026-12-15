package repo

import (
	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
)

// GenericDockerSandbox is the shared docker profile bound by the generic LOOP.
func GenericDockerSandbox() domain.SandboxProfile {
	return assetstore.GenericDockerSandbox()
}
