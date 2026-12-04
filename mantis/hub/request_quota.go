// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"container/list"
	"context"
	"errors"
	"math"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"sync"
	"time"
)

// RequestQuota governs both request admission and the number of active handlers.
type RequestQuota struct {
	Rate       int `json:"rate"`       // Tokens replenished per second.
	Burst      int `json:"burst"`      // Maximum accumulated tokens.
	Concurrent int `json:"concurrent"` // Ordinary active requests.
	Streams    int `json:"streams"`    // Active project event subscriptions.
}

// RequestPolicy applies to one Hub HTTP listener and its configured tenant.
type RequestPolicy struct {
	Tenant         RequestQuota `json:"tenant"`
	IP             RequestQuota `json:"ip"`
	Token          RequestQuota `json:"token"`
	Enrollment     RequestQuota `json:"enrollment"`
	AllowedOrigins []string     `json:"allowed_origins,omitempty"`
}

// DefaultRequestPolicy permits an active team and local clients sharing an IP.
func DefaultRequestPolicy() RequestPolicy {
	return RequestPolicy{
		Tenant:     RequestQuota{Rate: 1024, Burst: 2048, Concurrent: 128, Streams: 128},
		IP:         RequestQuota{Rate: 512, Burst: 1024, Concurrent: 96, Streams: 64},
		Token:      RequestQuota{Rate: 100, Burst: 200, Concurrent: 32, Streams: 8},
		Enrollment: RequestQuota{Rate: 8, Burst: 32, Concurrent: 8, Streams: 1},
	}
}

const (
	maxQuotaValue   = 1_000_000       // Bounds the configured refill and concurrency counters.
	maxTrackedKeys  = 8192            // Bounds memory per IP, Token and public enrollment table.
	quotaIdleWindow = 5 * time.Minute // Idle entries are reclaimable after this time and full refill.
)

type requestClass uint8

const (
	commandRequest requestClass = iota
	streamRequest
)

type quotaBucket struct {
	quota  RequestQuota
	at     time.Time
	tokens float64
	active [2]int
}

func (b *quotaBucket) wait(now time.Time, class requestClass) int {
	if !b.at.IsZero() && now.After(b.at) {
		b.tokens = min(float64(b.quota.Burst), b.tokens+now.Sub(b.at).Seconds()*float64(b.quota.Rate))
	}
	b.at = now
	limit := b.quota.Concurrent
	if class == streamRequest {
		limit = b.quota.Streams
	}
	if b.active[class] >= limit {
		return 1
	}
	if b.tokens >= 1 {
		return 0
	}
	return int(math.Ceil((1 - b.tokens) / float64(b.quota.Rate)))
}

type trackedQuota struct {
	key  string
	seen time.Time
	quotaBucket
}

type quotaTable struct {
	quota   RequestQuota
	entries map[string]*list.Element
	recent  list.List
}

func (table *quotaTable) bucket(key string, now time.Time) *quotaBucket {
	if element := table.entries[key]; element != nil {
		entry := element.Value.(*trackedQuota)
		entry.seen = now
		table.recent.MoveToFront(element)
		return &entry.quotaBucket
	}
	if len(table.entries) >= maxTrackedKeys {
		refill := time.Second * time.Duration((table.quota.Burst+table.quota.Rate-1)/table.quota.Rate)
		expireBefore := now.Add(-max(quotaIdleWindow, refill))
		for element := table.recent.Back(); element != nil; element = element.Prev() {
			old := element.Value.(*trackedQuota)
			if old.seen.After(expireBefore) {
				break
			}
			if old.active == [2]int{} {
				table.recent.Remove(element)
				delete(table.entries, old.key)
				break
			}
		}
		if len(table.entries) == maxTrackedKeys {
			return nil
		}
	}
	entry := &trackedQuota{key: key, seen: now, quotaBucket: quotaBucket{quota: table.quota, tokens: float64(table.quota.Burst)}}
	if table.entries == nil {
		table.entries = make(map[string]*list.Element)
	}
	table.entries[key] = table.recent.PushFront(entry)
	return &entry.quotaBucket
}

// RequestGuard shares quota state across public REST, authenticated REST and MCP.
type RequestGuard struct {
	mu                      sync.Mutex
	now                     func() time.Time
	tenant                  quotaBucket
	ip, tokens, enrollments quotaTable
	origins                 map[string]struct{}
}

func NewRequestGuard(policy RequestPolicy) (*RequestGuard, error) {
	for _, quota := range []RequestQuota{policy.Tenant, policy.IP, policy.Token, policy.Enrollment} {
		for _, setting := range []int{quota.Rate, quota.Burst, quota.Concurrent, quota.Streams} {
			if setting < 1 || setting > maxQuotaValue {
				return nil, errors.New("Hub request quota values must be between 1 and 1000000")
			}
		}
	}
	origins, err := parseAllowedOrigins(policy.AllowedOrigins)
	if err != nil {
		return nil, err
	}
	return &RequestGuard{
		now: time.Now, tenant: quotaBucket{quota: policy.Tenant, tokens: float64(policy.Tenant.Burst)},
		ip: quotaTable{quota: policy.IP}, tokens: quotaTable{quota: policy.Token},
		enrollments: quotaTable{quota: policy.Enrollment}, origins: origins,
	}, nil
}

type requestAdmissionKey struct{}

type requestAdmission struct {
	guard *RequestGuard
	class requestClass
}

func admitQuota(class requestClass, now time.Time, buckets ...*quotaBucket) ([]*quotaBucket, int) {
	wait := 0
	for _, bucket := range buckets {
		if bucket == nil {
			wait = max(wait, 1)
			continue
		}
		wait = max(wait, bucket.wait(now, class))
	}
	if wait != 0 {
		return nil, wait
	}
	for _, bucket := range buckets {
		bucket.tokens--
		bucket.active[class]++
	}
	return buckets, 0
}

func (g *RequestGuard) leave(class requestClass, buckets ...*quotaBucket) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, bucket := range buckets {
		bucket.active[class]--
	}
}

func (g *RequestGuard) enterRequest(r *http.Request, class requestClass) ([]*quotaBucket, int) {
	ip := peerIP(r.RemoteAddr)
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	if wait := g.tenant.wait(now, class); wait != 0 {
		return nil, wait
	}
	ipBucket := g.ip.bucket(ip, now)
	if isPublicEnrollment(r) {
		return admitQuota(class, now, &g.tenant, ipBucket, g.enrollments.bucket(ip, now))
	}
	return admitQuota(class, now, &g.tenant, ipBucket)
}

func (a requestAdmission) enterToken(token string) ([]*quotaBucket, int) {
	digest := hash(token)
	g := a.guard
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	return admitQuota(a.class, now, g.tokens.bucket(digest, now))
}

func peerIP(address string) string {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		host = address
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.WithZone("").Unmap().String()
	}
	return "unknown"
}

func writeRequestLimit(w http.ResponseWriter, retryAfter int) {
	w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
	writeFault(w, fault("RATE_LIMITED", "Hub request quota exceeded. Retry after the indicated interval."))
}

// permitHubCredential shares Token budget across authenticated transports.
func permitHubCredential(w http.ResponseWriter, r *http.Request, token string) (func(), bool) {
	a, ok := r.Context().Value(requestAdmissionKey{}).(requestAdmission)
	if !ok {
		return func() {}, true
	}
	permits, retryAfter := a.enterToken(token)
	if retryAfter > 0 {
		writeRequestLimit(w, retryAfter)
		return nil, false
	}
	return func() { a.guard.leave(a.class, permits...) }, true
}

func (g *RequestGuard) wrapAdmission(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		class := commandRequest
		if (r.Method == http.MethodGet || r.Method == http.MethodHead) && isProjectStream(r.URL.Path) {
			class = streamRequest
		}
		permits, retryAfter := g.enterRequest(r, class)
		if retryAfter > 0 {
			writeRequestLimit(w, retryAfter)
			return
		}
		defer g.leave(class, permits...)
		ctx := context.WithValue(r.Context(), requestAdmissionKey{}, requestAdmission{guard: g, class: class})
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
