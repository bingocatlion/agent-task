// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
)

// executionRequestTiming runs before authentication on the execution capacity
// routes. JSON rendering reaches the writer after encoding and before the
// response is compressed or sent. Body reads may block on the client upload.
func executionRequestTiming(now func() time.Time, nativeDispatch bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		if !executionCapacityRoute(c.Request.Method, c.FullPath()) {
			c.Next()
			return
		}

		w := &executionTimingWriter{ResponseWriter: c.Writer, now: now, started: now()}
		w.nativeDispatch = nativeDispatch && c.FullPath() == "/api/runs/dispatch"
		if w.nativeDispatch {
			w.stage, w.stageStarted = "execution_authentication", w.started
		}
		if c.Request.Body != nil && c.Request.Body != http.NoBody {
			w.body = &executionTimingBody{ReadCloser: c.Request.Body, now: now}
			c.Request.Body = w.body
		}
		c.Writer = w
		c.Next()
		// Gin can defer committing an empty response until the chain returns.
		w.recordTiming()
	}
}

func finishExecutionAuthentication(c *gin.Context) {
	if timing := nativeDispatchTiming(c); timing != nil {
		timing.finishStage()
	}
	c.Next()
}

func nativeDispatchTiming(c *gin.Context) *executionTimingWriter {
	if w, ok := c.Writer.(*executionTimingWriter); ok && w.nativeDispatch {
		return w
	}
	return nil
}

// Match registered route templates so wait, stream, and artifact endpoints
// do not become part of the capacity surface.
func executionCapacityRoute(method, path string) bool {
	switch path {
	case "/api/runs/dispatch", "/api/runs/:id/approve":
		return method == http.MethodPost
	case "/api/runs/:id", "/api/runs/by-dispatch-key/:key":
		return method == http.MethodGet
	default:
		return false
	}
}

type executionTimingBody struct {
	io.ReadCloser
	now     func() time.Time
	elapsed time.Duration
}

func (b *executionTimingBody) Read(p []byte) (int, error) {
	started := b.now()
	n, err := b.ReadCloser.Read(p)
	b.elapsed += b.now().Sub(started)
	return n, err
}

type executionTimingWriter struct {
	gin.ResponseWriter
	now            func() time.Time
	started        time.Time
	body           *executionTimingBody
	recorded       bool
	nativeDispatch bool
	stage          string
	stageStarted   time.Time
}

func (w *executionTimingWriter) recordTiming() {
	if w.recorded {
		return
	}
	finished := w.now()
	w.finishStageAt(finished)
	w.recorded = true
	elapsed := finished.Sub(w.started)
	var bodyRead time.Duration
	if w.body != nil {
		bodyRead = w.body.elapsed
	}
	w.addStage("execution_system", elapsed-bodyRead)
	w.addStage("execution_request_body_read", bodyRead)
}

func (w *executionTimingWriter) beginStage(stage string) {
	w.stage, w.stageStarted = stage, w.now()
}

func (w *executionTimingWriter) finishStage() {
	w.finishStageAt(w.now())
}

func (w *executionTimingWriter) finishStageAt(finished time.Time) {
	if w.stage != "" {
		w.addStage(w.stage, finished.Sub(w.stageStarted))
		w.stage = ""
	}
}

func (w *executionTimingWriter) addStage(stage string, duration time.Duration) {
	w.Header().Add("Server-Timing", stage+";dur="+executionTimingMilliseconds(duration))
}

func (w *executionTimingWriter) markTime() time.Time {
	if w == nil {
		return time.Time{}
	}
	return w.now()
}

func (w *executionTimingWriter) recordElapsed(stage string, started time.Time) {
	if w != nil {
		w.addStage(stage, w.now().Sub(started))
	}
}

func executionTimingMilliseconds(duration time.Duration) string {
	return strconv.FormatFloat(float64(duration)/float64(time.Millisecond), 'f', 3, 64)
}

func (w *executionTimingWriter) Write(p []byte) (int, error) {
	w.recordTiming()
	return w.ResponseWriter.Write(p)
}

func (w *executionTimingWriter) WriteString(s string) (int, error) {
	w.recordTiming()
	return w.ResponseWriter.WriteString(s)
}

func (w *executionTimingWriter) WriteHeaderNow() {
	w.recordTiming()
	w.ResponseWriter.WriteHeaderNow()
}

func (w *executionTimingWriter) Flush() {
	w.recordTiming()
	w.ResponseWriter.Flush()
}

func (w *executionTimingWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}
