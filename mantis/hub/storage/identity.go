package storage

// Identity captures what a live process is actually using for acceptance.
type Identity struct {
	Engine        string `json:"engine"`
	EngineVersion string `json:"engine_version"`
	SchemaVersion int    `json:"schema_version"`
	TargetVersion int    `json:"target_version"`
}
