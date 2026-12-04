// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"encoding/json"
	"errors"
	"io"
	"strings"

	"mantis.local/mantis/hub"
)

const maxHubPolicySize = 16 << 10 // Limits the deployment configuration read from the environment.

func readRequestGuard(raw string) (*hub.RequestGuard, error) {
	policy := hub.DefaultRequestPolicy()
	if raw = strings.TrimSpace(raw); raw != "" {
		if raw[0] != '{' || len(raw) > maxHubPolicySize {
			return nil, errors.New("MANTIS_HUB_POLICY must be a JSON object no larger than 16 KiB")
		}
		decoder := json.NewDecoder(strings.NewReader(raw))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&policy); err != nil {
			return nil, errors.New("MANTIS_HUB_POLICY contains unsupported fields or values")
		}
		var extra any
		if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
			return nil, errors.New("MANTIS_HUB_POLICY must contain exactly one JSON object")
		}
	}
	return hub.NewRequestGuard(policy)
}
