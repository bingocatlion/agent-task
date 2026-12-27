// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runnertaskstore"
)

type familyProtocolProbe struct {
	runnertaskstore.Store
	runnertaskstore.FamilyRunnerTasks
	offer  runnertaskstore.FamilyOffer
	claim  runnertaskstore.FamilyClaim
	runner string
	done   domain.RunnerTask
}

func (*familyProtocolProbe) FamilyTasksEnabled() bool { return true }
func (p *familyProtocolProbe) OfferFamilyTask(_ context.Context, runner domain.Runner, _ int64) (runnertaskstore.FamilyOffer, int64, error) {
	p.runner = runner.ID
	return p.offer, 8, nil
}
func (p *familyProtocolProbe) ClaimFamilyTask(_ context.Context, runner domain.Runner, claim runnertaskstore.FamilyClaim, _ time.Duration) (domain.RunnerTask, error) {
	p.runner, p.claim = runner.ID, claim
	return domain.RunnerTask{ID: claim.TaskID, RunnerID: runner.ID, Status: domain.RunnerTaskLeased}, nil
}
func (p *familyProtocolProbe) CompleteFamilyTask(_ context.Context, runner domain.Runner, claim runnertaskstore.FamilyClaim, report domain.RunnerTask) error {
	if claim != p.claim || runner.ID != p.runner {
		return runnertaskstore.ErrLeaseLost
	}
	p.done = report
	return nil
}

func TestFixedRunnerFamilyRoutesUseAuthenticatedClaimCoordinates(t *testing.T) {
	storage, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(storage.Close)
	token, digest, err := newRunnerSessionToken()
	if err != nil {
		t.Fatal(err)
	}
	runner := domain.Runner{ID: "family-protocol-test", Name: "Family Runner", OS: "darwin", SessionTokenHash: digest}
	if err := storage.RegisterRunner(runner, false); err != nil {
		t.Fatal(err)
	}
	offer := runnertaskstore.FamilyOffer{RootID: "original-root", TaskID: domain.RunnerFamilyScriptTaskPrefix + "123", Generation: 5}
	probe := &familyProtocolProbe{Store: storage, offer: offer}
	h := NewFixedRunnerLeaseHandler(storage, probe)
	const offers = "/runners/family-tasks/offer"
	const base = "/runners/family-tasks/"
	rec := requestWithHeaders(t, h, http.MethodPost, offers, map[string]int{"after": 0}, nil)
	if rec.Code != http.StatusUnauthorized || probe.runner != "" {
		t.Fatalf("unauthenticated offer reached the repository: %d", rec.Code)
	}
	headers := map[string]string{"Authorization": "Bearer " + token}
	rec = requestWithHeaders(t, h, http.MethodPost, offers, map[string]int{"after": 0}, headers)
	var discovered struct {
		Offer runnertaskstore.FamilyOffer `json:"offer"`
		Next  int64                       `json:"next"`
	}
	if rec.Code != http.StatusOK || probe.runner != runner.ID || json.Unmarshal(rec.Body.Bytes(), &discovered) != nil ||
		discovered.Offer != offer || discovered.Next != 8 || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("authenticated offer: %d %s", rec.Code, rec.Body.String())
	}
	rec = requestWithHeaders(t, h, http.MethodPost, base+offer.TaskID+"/claim", nil, headers)
	if rec.Code != http.StatusBadRequest || probe.claim.TaskID != "" {
		t.Fatalf("claim with missing coordinates reached the repository: %d", rec.Code)
	}
	const operation = "093ac002-5018-4adc-a000-123456789012"
	headers[domain.RunnerFamilyRootHeader], headers[domain.RunnerFamilyGenerationHeader], headers[domain.RunnerFamilyOperationHeader] = offer.RootID, "5", operation
	rec = requestWithHeaders(t, h, http.MethodPost, base+offer.TaskID+"/claim", nil, headers)
	if rec.Code != http.StatusOK || probe.claim != (runnertaskstore.FamilyClaim{FamilyOffer: offer, Operation: operation}) {
		t.Fatalf("claim did not carry the original coordinates: %d, %+v", rec.Code, probe.claim)
	}
	report := map[string]any{"status": domain.RunnerTaskFailed, "error": "fixture failure"}
	rec = requestWithHeaders(t, h, http.MethodPost, base+offer.TaskID+"/complete", report, headers)
	if rec.Code != http.StatusNoContent || probe.done.Error != "fixture failure" {
		t.Fatalf("completion did not reach the same claim: %d", rec.Code)
	}
	headers[domain.RunnerFamilyOperationHeader] = "different"
	rec = requestWithHeaders(t, h, http.MethodPost, base+offer.TaskID+"/complete", report, headers)
	if rec.Code != http.StatusConflict {
		t.Fatalf("a different claim did not receive a conflict: %d", rec.Code)
	}
	ordinary := NewFixedRunnerLeaseHandler(storage, storage)
	rec = requestWithHeaders(t, ordinary, http.MethodPost, offers, map[string]int{"after": 0}, headers)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("ordinary backend exposed family task endpoints: %d", rec.Code)
	}
}
