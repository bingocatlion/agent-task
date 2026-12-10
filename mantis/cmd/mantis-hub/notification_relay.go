// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/internal/filelock"
)

var hubNoticeID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

type hubNoticeBinding struct {
	Source          string `json:"source"`
	Project         string `json:"project"`
	PlatformProject string `json:"platform_project"`
	Bot             string `json:"bot"`
}

func (b hubNoticeBinding) platformPath() string {
	return "/api/notification-bots/" + url.PathEscape(b.Bot) + "/hub-events?projectId=" + url.QueryEscape(b.PlatformProject)
}

func (b hubNoticeBinding) receiptPath(cursor int64) string {
	params := url.Values{"source": {b.Source}, "hubProject": {b.Project}, "cursor": {strconv.FormatInt(cursor, 10)}}
	return b.platformPath() + "&" + params.Encode()
}

type hubNoticeCheckpoint struct {
	Binding hubNoticeBinding `json:"binding"`
	Cursor  int64            `json:"cursor"`
}

type hubNoticePayload struct {
	Source  string `json:"source"`
	Project string `json:"project"`
	Cursor  int64  `json:"cursor"`
	Kind    string `json:"kind"`
	Status  string `json:"status"`
}

type hubNoticeReceipt struct {
	ID        string `json:"id"`
	Status    string `json:"status"`
	EventType string `json:"eventType"`
}

type hubProviderReceipt struct {
	hubNoticeReceipt
	SentAt             *time.Time `json:"sentAt,omitempty"`
	ReceiptSource      string     `json:"receiptSource,omitempty"`
	DeliveryGeneration int64      `json:"deliveryGeneration,omitempty"`
	PlatformMessageID  string     `json:"platformMessageId,omitempty"`
	Archived           bool       `json:"archived,omitempty"`
}

type hubNoticeEvidence struct {
	Binding     hubNoticeBinding   `json:"binding"`
	Cursor      int64              `json:"cursor"`
	TaskID      string             `json:"task_id,omitempty"`
	Kind        string             `json:"hub_event_kind"`
	Status      string             `json:"hub_event_status"`
	CommittedAt time.Time          `json:"hub_event_at"`
	Receipt     hubProviderReceipt `json:"receipt"`
}

func (b hubNoticeBinding) receiptID(cursor int64) string {
	// The platform hashes these event coordinates to deduplicate its outbox.
	key := strings.Join([]string{"hub_event", strings.TrimSpace(b.PlatformProject), b.Bot, b.Source, b.Project,
		strconv.FormatInt(cursor, 10)}, "\x00")
	return fmt.Sprintf("%x", sha256.Sum256([]byte(key)))
}

func (b hubNoticeBinding) checkReceipt(cursor int64, receipt hubNoticeReceipt) error {
	if receipt.ID != b.receiptID(cursor) || strings.TrimSpace(receipt.Status) == "" {
		return fmt.Errorf("notification receipt does not match event %d and its destination", cursor)
	}
	return nil
}

func notificationRelayCommand(ctx context.Context, args []string) (err error) {
	binding := hubNoticeBinding{}
	flags := flag.NewFlagSet("notification-relay", flag.ContinueOnError)
	base := flags.String("url", "http://"+defaultAddr, "Hub base URL")
	platform := flags.String("platform-url", os.Getenv("MANTIS_LOOPFORGE_URL"), "Execution platform base URL")
	flags.StringVar(&binding.Project, "project", "", "Hub project ID")
	flags.StringVar(&binding.PlatformProject, "platform-project", "", "Execution platform project ID")
	flags.StringVar(&binding.Bot, "bot", "", "Execution platform notification bot configuration ID")
	flags.StringVar(&binding.Source, "source", "", "Stable Hub authority and history ID")
	state := flags.String("state", "", "Persistent checkpoint file")
	initial := flags.Int64("after", -1, "Last event to skip when creating the checkpoint")
	watch := flags.Duration("watch", 5*time.Second, "Polling interval, 0 to process one page")
	receiptCursor := flags.String("receipt-cursor", "", "Read the receipt for this Hub event without relaying")
	verifyProvider := flags.Bool("verify-provider-receipt", false, "Match the Hub event and its provider receipt for -receipt-cursor")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if !hubNoticeID.MatchString(binding.Source) || !hubNoticeID.MatchString(binding.Project) ||
		binding.PlatformProject == "" || binding.Bot == "" {
		return errors.New("supply the Hub source and project and the destination project and bot")
	}
	if *verifyProvider && *receiptCursor == "" {
		return errors.New("set -receipt-cursor with -verify-provider-receipt")
	}
	botToken := os.Getenv("MANTIS_NOTIFICATION_PLATFORM_TOKEN")
	if botToken == "" {
		return errors.New("set MANTIS_NOTIFICATION_PLATFORM_TOKEN")
	}
	botClient, err := newClient(*platform, botToken)
	if err != nil {
		return err
	}
	if *receiptCursor == "" && *state == "" {
		return errors.New("supply the notification checkpoint file with -state")
	}
	var hubClient apiClient
	if *receiptCursor == "" || *verifyProvider {
		hubToken := os.Getenv("MANTIS_TOKEN")
		if hubToken == "" {
			return errors.New("set MANTIS_TOKEN")
		}
		hubClient, err = newClient(*base, hubToken)
		if err != nil {
			return err
		}
	}
	if *receiptCursor != "" {
		cursor, err := strconv.ParseInt(*receiptCursor, 10, 64)
		if err != nil || cursor <= 0 {
			return errors.New("-receipt-cursor must be a positive integer")
		}
		var receipt json.RawMessage
		if err := callLoopForge(ctx, botClient, http.MethodGet, binding.receiptPath(cursor), nil, http.StatusOK, &receipt); err != nil {
			return fmt.Errorf("event %d notification receipt: %w", cursor, err)
		}
		if *verifyProvider {
			var provider hubProviderReceipt
			if err := json.Unmarshal(receipt, &provider); err != nil {
				return err
			}
			evidence, err := binding.verifyProviderReceipt(ctx, hubClient, cursor, provider)
			if err != nil {
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(evidence)
		}
		var coordinates hubNoticeReceipt
		if err := json.Unmarshal(receipt, &coordinates); err != nil {
			return err
		}
		if err := binding.checkReceipt(cursor, coordinates); err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(receipt)
	}
	stateRoot, err := os.OpenRoot(filepath.Dir(*state))
	if err != nil {
		return fmt.Errorf("open notification checkpoint directory: %w", err)
	}
	defer func() { err = errors.Join(err, stateRoot.Close()) }()
	stateName := filepath.Base(*state)
	guard, err := filelock.Try(ctx, stateRoot, stateName+".lock", true)
	if errors.Is(err, filelock.ErrBusy) {
		return fmt.Errorf("notification checkpoint is in use by another relay: %w", err)
	}
	if err != nil {
		return fmt.Errorf("lock notification checkpoint: %w", err)
	}
	defer func() { err = errors.Join(err, guard.Close()) }()
	checkpoint := hubNoticeCheckpoint{Binding: binding, Cursor: *initial}
	data, err := stateRoot.ReadFile(stateName)
	missing := errors.Is(err, os.ErrNotExist)
	switch {
	case err == nil:
		checkpoint = hubNoticeCheckpoint{Cursor: -1}
		if err := json.Unmarshal(data, &checkpoint); err != nil {
			return fmt.Errorf("invalid notification checkpoint: %w", err)
		}
		if checkpoint.Binding != binding || checkpoint.Cursor < 0 {
			return errors.New("notification checkpoint belongs to another binding or is invalid")
		}
	case missing:
		if *initial < 0 {
			return errors.New("set -after explicitly when creating a notification checkpoint")
		}
	default:
		return err
	}
	return repeat(ctx, *watch, func() error {
		before := checkpoint.Cursor
		after, err := relayHubNotificationPage(ctx, hubClient, botClient, binding, before)
		if err != nil {
			return err
		}
		if after != before || missing {
			next := hubNoticeCheckpoint{Binding: binding, Cursor: after}
			if err := saveHubNoticeCheckpoint(stateRoot, stateName, next); err != nil {
				return err
			}
			checkpoint = next
			missing = false
		}
		return nil
	})
}

func (b hubNoticeBinding) verifyProviderReceipt(ctx context.Context, client apiClient, cursor int64, receipt hubProviderReceipt) (hubNoticeEvidence, error) {
	var evidence hubNoticeEvidence
	if err := b.checkReceipt(cursor, receipt.hubNoticeReceipt); err != nil {
		return evidence, err
	}
	if receipt.Status != "sent" || receipt.ReceiptSource != "platform" || receipt.Archived ||
		receipt.DeliveryGeneration < 1 || strings.TrimSpace(receipt.PlatformMessageID) == "" || receipt.SentAt == nil || receipt.SentAt.IsZero() {
		return evidence, fmt.Errorf("event %d has no complete provider receipt", cursor)
	}
	path := "/projects/" + url.PathEscape(b.Project) + "/events?after=" + strconv.FormatInt(cursor-1, 10)
	var page hub.EventPage
	if err := client.call(ctx, http.MethodGet, path, nil, &page); err != nil {
		return evidence, fmt.Errorf("read Hub event %d: %w", cursor, err)
	}
	if len(page.Items) == 0 || page.Items[0].Cursor != cursor || page.Items[0].At.IsZero() {
		return evidence, fmt.Errorf("the original Hub event %d could not be verified", cursor)
	}
	event := page.Items[0]
	if expected := hubNoticeEventType(event); expected == "" || receipt.EventType != expected {
		return evidence, fmt.Errorf("notification receipt type does not match event %d", cursor)
	}
	return hubNoticeEvidence{
		Binding: b, Cursor: cursor, TaskID: event.TaskID, Kind: event.Kind, Status: event.Status,
		CommittedAt: event.At, Receipt: receipt,
	}, nil
}

func hubNoticeEventType(event hub.Event) string {
	switch {
	case event.Kind == "task_handoff" && event.Status == "review":
		return "hub_review_requested"
	case event.Kind == "lease_expired" && event.Status == "todo":
		return "hub_lease_expired"
	case event.Kind == "lease_expired" && event.Status == "blocked":
		return "hub_lease_blocked"
	case event.Kind == "registration_pending" && event.Status == "pending":
		return "hub_registration_pending"
	default:
		return ""
	}
}

func relayHubNotificationPage(ctx context.Context, hubClient, platform apiClient, binding hubNoticeBinding, after int64) (int64, error) {
	path := "/projects/" + url.PathEscape(binding.Project) + "/events?validate_cursor=1&after=" + strconv.FormatInt(after, 10)
	var page hub.EventPage
	if err := hubClient.call(ctx, http.MethodGet, path, nil, &page); err != nil {
		return after, err
	}
	cursor := after
	for _, event := range page.Items {
		if event.Cursor <= cursor {
			return after, errors.New("Hub event cursor is not increasing")
		}
		cursor = event.Cursor
	}
	if page.Next != cursor {
		return after, errors.New("Hub returned an inconsistent event page")
	}
	// Validate the whole page before accepting any external side effect.
	for _, event := range page.Items {
		eventType := hubNoticeEventType(event)
		if eventType == "" {
			continue
		}
		if err := relayHubNotification(ctx, platform, binding, event, eventType); err != nil {
			return after, fmt.Errorf("event %d notification receipt: %w", event.Cursor, err)
		}
	}
	return cursor, nil
}

func relayHubNotification(ctx context.Context, platform apiClient, binding hubNoticeBinding, event hub.Event, eventType string) error {
	input := hubNoticePayload{Source: binding.Source, Project: binding.Project, Cursor: event.Cursor, Kind: event.Kind, Status: event.Status}
	var receipt hubNoticeReceipt
	err := callLoopForge(ctx, platform, http.MethodPost, binding.platformPath(), input, http.StatusOK, &receipt)
	if err == nil {
		if receipt.ID != "" && receipt.ID != binding.receiptID(event.Cursor) {
			return fmt.Errorf("notification receipt does not match event %d and its destination", event.Cursor)
		}
		if receipt.EventType != "" && receipt.EventType != eventType {
			return fmt.Errorf("notification receipt type does not match event %d", event.Cursor)
		}
		if receipt.ID != "" && strings.TrimSpace(receipt.Status) != "" && receipt.EventType != "" {
			return nil
		}
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	var response *loopForgeHTTPError
	if errors.As(err, &response) && response.status/100 != 5 && response.status != http.StatusRequestTimeout {
		return err
	}
	// A gateway may replace a committed reply with a timeout or incomplete
	// receipt. Earlier platform versions also omit the event type on POST.
	receipt = hubNoticeReceipt{}
	if lookupErr := callLoopForge(ctx, platform, http.MethodGet, binding.receiptPath(event.Cursor), nil, http.StatusOK, &receipt); lookupErr != nil {
		return fmt.Errorf("submission could not be confirmed: %w", errors.Join(err, lookupErr))
	}
	if err := binding.checkReceipt(event.Cursor, receipt); err != nil {
		return err
	}
	if receipt.EventType != eventType {
		return fmt.Errorf("notification receipt type does not match event %d", event.Cursor)
	}
	return nil
}

func saveHubNoticeCheckpoint(root *os.Root, name string, checkpoint hubNoticeCheckpoint) error {
	temp := ".mantis-notification-" + rand.Text()
	file, err := root.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer func() { _ = root.Remove(temp) }()
	writeErr := json.NewEncoder(file).Encode(checkpoint)
	if writeErr == nil {
		writeErr = file.Sync()
	}
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return err
	}
	return root.Rename(temp, name)
}
