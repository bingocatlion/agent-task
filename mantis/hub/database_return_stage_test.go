// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"encoding/json"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestReturnPlanPublicationJSON_RejectsDivergentArchivedReceipts(t *testing.T) {
	tests := map[string]json.RawMessage{
		"unreadable response": []byte(`{`),
		"different candidate": []byte(`{"import_id":"different","plan_version":2}`),
		"different version":   []byte(`{"import_id":"return-candidate","plan_version":3}`),
	}
	for name, body := range tests {
		t.Run(name, func(t *testing.T) {
			publication := storage.RuntimePlanPublication{ImportID: "return-candidate", PlanVersion: 2, ImportedResponse: body}
			if output, err := returnPlanPublicationJSON(publication); err == nil || output != "" {
				t.Fatal("the invalid archived receipt was accepted")
			}
		})
	}
}
