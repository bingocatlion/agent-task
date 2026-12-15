// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"compress/gzip"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestExecutionRequestTimingBoundary(t *testing.T) {
	for _, encoding := range []string{"identity", "gzip"} {
		t.Run(encoding, func(t *testing.T) {
			clock := time.Unix(0, 0)
			now := func() time.Time { return clock }
			g := gin.New()
			g.Use(gzipMaybe(), executionRequestTiming(now, false), func(c *gin.Context) {
				clock = clock.Add(4 * time.Millisecond)
				c.Writer.Header().Add("Server-Timing", "existing;dur=4")
				c.Next()
			})
			g.POST("/api/runs/dispatch", func(c *gin.Context) {
				var input struct{ Input string }
				if !decode(c, &input) {
					return
				}
				if input.Input != "hello" {
					t.Fatalf("decoded input = %q", input.Input)
				}
				clock = clock.Add(10 * time.Millisecond)
				c.Header("Cache-Control", "no-store")
				c.JSON(http.StatusAccepted, executionTimingMarshaler(func() ([]byte, error) {
					clock = clock.Add(3 * time.Millisecond)
					return []byte(`{"accepted":true}`), nil
				}))
			})

			req := httptest.NewRequest(http.MethodPost, "/api/runs/dispatch", nil)
			req.Header.Set("Accept-Encoding", encoding)
			input := strings.NewReader(`{"input":"hello"}`)
			req.Body = io.NopCloser(executionTimingReader(func(p []byte) (int, error) {
				clock = clock.Add(80*time.Millisecond + 250*time.Microsecond)
				return input.Read(p)
			}))
			recorder := &executionTimingRecorder{
				ResponseRecorder: httptest.NewRecorder(),
				write: func() {
					clock = clock.Add(time.Second)
				},
			}
			g.ServeHTTP(recorder, req)
			response := recorder.Result()
			defer response.Body.Close()
			if response.StatusCode != http.StatusAccepted || response.Header.Get("Cache-Control") != "no-store" {
				t.Fatalf("dispatch response status %d, headers %v", response.StatusCode, response.Header)
			}
			want := []string{"existing;dur=4", "execution_system;dur=17.000", "execution_request_body_read;dur=80.250"}
			if got := response.Header.Values("Server-Timing"); !slices.Equal(got, want) {
				t.Fatalf("Server-Timing = %v, want %v", got, want)
			}
			var body io.Reader = response.Body
			if encoding == "gzip" {
				if response.Header.Get("Content-Encoding") != "gzip" {
					t.Fatalf("missing gzip encoding: %v", response.Header)
				}
				gz, err := gzip.NewReader(body)
				if err != nil {
					t.Fatal(err)
				}
				defer gz.Close()
				body = gz
			}
			if got, err := io.ReadAll(body); err != nil || string(got) != `{"accepted":true}` {
				t.Fatalf("dispatch body = %q, err = %v", got, err)
			}
		})
	}
}

func TestExecutionRequestTimingReadError(t *testing.T) {
	clock := time.Unix(0, 0)
	g := gin.New()
	g.Use(executionRequestTiming(func() time.Time { return clock }, false))
	g.POST("/api/runs/:id/approve", func(c *gin.Context) {
		clock = clock.Add(time.Millisecond)
		var input struct{ Reason string }
		if decode(c, &input) {
			t.Fatal("decode succeeded despite read error")
		}
	})
	req := httptest.NewRequest(http.MethodPost, "/api/runs/run-1/approve", nil)
	req.Body = io.NopCloser(executionTimingReader(func([]byte) (int, error) {
		clock = clock.Add(50 * time.Millisecond)
		return 0, errors.New("upload interrupted")
	}))
	recorder := httptest.NewRecorder()
	g.ServeHTTP(recorder, req)
	if recorder.Code != http.StatusBadRequest || !strings.Contains(recorder.Body.String(), "upload interrupted") {
		t.Fatalf("approve response status %d, body %q", recorder.Code, recorder.Body.String())
	}
	want := []string{"execution_system;dur=1.000", "execution_request_body_read;dur=50.000"}
	if got := recorder.Result().Header.Values("Server-Timing"); !slices.Equal(got, want) {
		t.Fatalf("Server-Timing = %v, want %v", got, want)
	}
}

func TestExecutionRequestTimingRouteScope(t *testing.T) {
	clock := time.Unix(0, 0)
	g := gin.New()
	g.Use(executionRequestTiming(func() time.Time { return clock }, false), func(c *gin.Context) {
		if c.GetHeader("Authorization") == "" {
			clock = clock.Add(9 * time.Millisecond)
			c.AbortWithStatus(http.StatusUnauthorized)
			return
		}
		c.Next()
	})
	statusOnly := func(c *gin.Context) {
		clock = clock.Add(2 * time.Millisecond)
		c.Status(http.StatusNoContent)
	}
	g.GET("/api/runs/:id", statusOnly)
	g.GET("/api/runs/by-dispatch-key/:key", statusOnly)
	g.GET("/api/runs/:id/wait", statusOnly)
	g.GET("/api/runs/:id/stream", statusOnly)
	g.GET("/api/runs/:id/artifacts/:name", statusOnly)
	g.DELETE("/api/runs/:id", statusOnly)

	for _, tc := range []struct {
		method, path, authorization string
		status                      int
		wantTiming                  []string
	}{
		{http.MethodGet, "/api/runs/run-1", "Bearer test", http.StatusNoContent, []string{"execution_system;dur=2.000", "execution_request_body_read;dur=0.000"}},
		{http.MethodGet, "/api/runs/by-dispatch-key/fixture-key?projectId=fixture", "", http.StatusUnauthorized, []string{"execution_system;dur=9.000", "execution_request_body_read;dur=0.000"}},
		{http.MethodGet, "/api/runs/run-1/wait", "Bearer test", http.StatusNoContent, nil},
		{http.MethodGet, "/api/runs/run-1/stream", "Bearer test", http.StatusNoContent, nil},
		{http.MethodGet, "/api/runs/run-1/artifacts/report", "Bearer test", http.StatusNoContent, nil},
		{http.MethodDelete, "/api/runs/run-1", "Bearer test", http.StatusNoContent, nil},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			req.Header.Set("Authorization", tc.authorization)
			recorder := httptest.NewRecorder()
			g.ServeHTTP(recorder, req)
			if recorder.Code != tc.status || recorder.Body.Len() != 0 {
				t.Fatalf("response status %d, body %q", recorder.Code, recorder.Body.String())
			}
			if got := recorder.Result().Header.Values("Server-Timing"); !slices.Equal(got, tc.wantTiming) {
				t.Fatalf("Server-Timing = %v, want %v", got, tc.wantTiming)
			}
		})
	}
}

func TestExecutionRequestTimingNativeDispatchStages(t *testing.T) {
	for _, tc := range []struct {
		name       string
		authorized bool
		status     int
		want       []string
	}{
		{"reject", false, http.StatusUnauthorized, []string{
			"execution_authentication;dur=4.000", "execution_system;dur=4.000", "execution_request_body_read;dur=0.000",
		}},
		{"dispatch", true, http.StatusCreated, []string{
			"execution_authentication;dur=4.000", "execution_dispatch_writer;dur=3.000",
			"execution_dispatch_replay_lookup;dur=5.000", "execution_dispatch_prepare;dur=8.000",
			"execution_dispatch_enqueue;dur=13.000", "execution_system;dur=28.000", "execution_request_body_read;dur=40.000",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := time.Unix(0, 0)
			g := gin.New()
			g.Use(executionRequestTiming(func() time.Time { return clock }, true), func(c *gin.Context) {
				clock = clock.Add(4 * time.Millisecond)
				if !tc.authorized {
					c.AbortWithStatus(http.StatusUnauthorized)
					return
				}
				c.Next()
			}, finishExecutionAuthentication)
			g.POST("/api/runs/dispatch", func(c *gin.Context) {
				var input struct{ Input string }
				if !decode(c, &input) {
					return
				}
				timing := nativeDispatchTiming(c)
				if timing == nil {
					t.Fatal("native dispatch timing was not attached")
				}
				timing.beginStage("execution_dispatch_prepare")
				started := timing.markTime()
				clock = clock.Add(3 * time.Millisecond)
				timing.recordElapsed("execution_dispatch_writer", started)
				started = timing.markTime()
				clock = clock.Add(5 * time.Millisecond)
				timing.recordElapsed("execution_dispatch_replay_lookup", started)
				timing.finishStage()
				clock = clock.Add(13 * time.Millisecond)
				timing.addStage("execution_dispatch_enqueue", 13*time.Millisecond)
				c.JSON(http.StatusCreated, executionTimingMarshaler(func() ([]byte, error) {
					clock = clock.Add(3 * time.Millisecond)
					return []byte(`{"accepted":true}`), nil
				}))
			})
			req := httptest.NewRequest(http.MethodPost, "/api/runs/dispatch", nil)
			input := strings.NewReader(`{"input":"hello"}`)
			req.Body = io.NopCloser(executionTimingReader(func(p []byte) (int, error) {
				clock = clock.Add(40 * time.Millisecond)
				return input.Read(p)
			}))
			recorder := httptest.NewRecorder()
			g.ServeHTTP(recorder, req)
			if recorder.Code != tc.status {
				t.Fatalf("response status = %d, want %d", recorder.Code, tc.status)
			}
			if got := recorder.Result().Header.Values("Server-Timing"); !slices.Equal(got, tc.want) {
				t.Fatalf("Server-Timing = %v, want %v", got, tc.want)
			}
		})
	}
}

type executionTimingMarshaler func() ([]byte, error)

func (m executionTimingMarshaler) MarshalJSON() ([]byte, error) { return m() }

type executionTimingReader func([]byte) (int, error)

func (r executionTimingReader) Read(p []byte) (int, error) { return r(p) }

type executionTimingRecorder struct {
	*httptest.ResponseRecorder
	write func()
}

func (r *executionTimingRecorder) Write(p []byte) (int, error) {
	r.write()
	return r.ResponseRecorder.Write(p)
}
