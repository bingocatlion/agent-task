// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"time"
)

type timedHubResponse struct {
	response      http.ResponseWriter
	timing        taskCreationTimingRequest
	encodeStarted time.Time
	wroteHeader   bool
}

func (w *timedHubResponse) writeHeader() {
	end := time.Now()
	bodyRead := w.timing.requestBody.elapsed
	headers := w.response.Header()
	headers.Add("Server-Timing", hubTiming("hub_system", end.Sub(w.timing.started)-bodyRead))
	headers.Add("Server-Timing", hubTiming("hub_auth", w.timing.authentication))
	headers.Add("Server-Timing", hubTiming("hub_request_body_read", bodyRead))
	headers.Add("Server-Timing", hubTiming("hub_response_encode", end.Sub(w.encodeStarted)))
	w.response.WriteHeader(http.StatusOK)
	w.wroteHeader = true
}

func (w *timedHubResponse) Write(p []byte) (int, error) {
	// The Encoder passes the JSON here after encoding, before writing to the client.
	w.writeHeader()
	return w.response.Write(p)
}

func writeTimedHubJSON(w http.ResponseWriter, value any, timing taskCreationTimingRequest) {
	setJSONHeaders(w.Header())
	body := &timedHubResponse{response: w, timing: timing, encodeStarted: time.Now()}
	if err := json.NewEncoder(body).Encode(value); err != nil {
		if !body.wroteHeader {
			body.writeHeader()
		}
		slog.Debug("hub response closed", "status", http.StatusOK)
	}
}
