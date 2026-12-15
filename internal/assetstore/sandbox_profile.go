// SPDX-License-Identifier: GPL-3.0-only

package assetstore

import (
	"strings"

	"agentflow/internal/domain"
)

// NormalizeSandboxProfile keeps the fields of a stored driver and maps
// historical native driver names to the portable native profile.
func NormalizeSandboxProfile(profile domain.SandboxProfile) domain.SandboxProfile {
	profile.Driver, profile.DockerfileID = strings.TrimSpace(profile.Driver), ""
	if profile.Driver != domain.SandboxDriverDocker {
		profile.Dockerfile, profile.Privileged = nil, false
	}
	switch profile.Driver {
	case domain.SandboxDriverLocal, domain.SandboxDriverNative, domain.SandboxDriverSeatbelt, domain.SandboxDriverBwrap:
		profile.Driver, profile.ReadOnlyRootFS = domain.SandboxDriverNative, false
	}
	return profile
}
