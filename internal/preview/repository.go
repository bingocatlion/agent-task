package preview

import (
	"agentflow/internal/domain"
	"agentflow/internal/previewstore"
)

// Repository combines preview storage with the run lookup used by the service.
type Repository interface {
	previewstore.Store
	RunReader
}

type RunReader interface {
	Run(id string) (domain.Run, bool)
}

// Repositories binds the preview adapter to an independent run reader.
type Repositories struct {
	previewstore.Store
	RunReader
}
