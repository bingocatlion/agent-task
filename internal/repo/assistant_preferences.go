package repo

import (
	"encoding/json"
	"errors"
	"strings"
	"time"

	"agentflow/internal/assistantstore"
	"agentflow/internal/domain"

	"gorm.io/gorm"
)

// AssistantPreferenceStorage binds settings to this account adapter's DB.
func (r *UsersRepo) AssistantPreferenceStorage() assistantstore.Preferences {
	if r == nil || r.deps == nil || r.DB == nil {
		return nil
	}
	return &AssistantRepo{deps: r.deps}
}

// AssistantPreferences is the legacy convenience read for callers that accept
// default settings when the repository is unavailable.
func (r *AssistantRepo) AssistantPreferences(userID int64) domain.AssistantPreferences {
	out, _ := r.ReadAssistantPreferences(userID)
	return out
}

// ReadAssistantPreferences distinguishes unsaved preferences from a failed read.
func (r *AssistantRepo) ReadAssistantPreferences(userID int64) (domain.AssistantPreferences, error) {
	var out domain.AssistantPreferences
	if userID <= 0 {
		return out, nil
	}
	var row assistantPreferenceRow
	if err := r.DB.Where("user_id = ?", userID).Take(&row).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return out, nil
		}
		return out, err
	}
	out.ProactiveRoles = row.ProactiveRoles
	out.ProactiveSOPs = row.ProactiveSOPs
	out.SteerOnSend = row.SteerOnSend
	out.WorkspaceDriver = row.WorkspaceDriver
	out.Instructions = row.Instructions
	out.ApprovalReviewMode = strings.TrimSpace(row.ApprovalReviewMode)
	out.ApprovalReviewModel = strings.TrimSpace(row.ApprovalReviewModel)
	if row.ApprovalReviewAPI != nil && strings.TrimSpace(*row.ApprovalReviewAPI) != "" {
		var cfg domain.ApprovalReviewAPIConfig
		if json.Unmarshal([]byte(*row.ApprovalReviewAPI), &cfg) == nil {
			cfg.Protocol = strings.TrimSpace(cfg.Protocol)
			cfg.BaseURL = strings.TrimSpace(cfg.BaseURL)
			cfg.Model = strings.TrimSpace(cfg.Model)
			cfg.APIKey = strings.TrimSpace(cfg.APIKey)
			cfg.APIKeyConfigured = cfg.APIKey != ""
			cfg.APIKeyClear = false
			if cfg.Protocol != "" || cfg.BaseURL != "" || cfg.Model != "" || cfg.APIKey != "" {
				out.ApprovalReviewAPI = &cfg
			}
		}
	}
	out.ApprovalReviewMode = out.EffectiveApprovalReviewMode()
	if row.UpdatedAt != nil {
		out.UpdatedAt = *row.UpdatedAt
	}
	return out, nil
}

// PutAssistantPreferences replaces the user's Main Bot settings.
func (r *AssistantRepo) PutAssistantPreferences(userID int64, p domain.AssistantPreferences) (domain.AssistantPreferences, error) {
	if userID <= 0 {
		return p, errors.New("user id is required")
	}
	now := time.Now().UTC()
	var apiJSON *string
	if p.ApprovalReviewAPI != nil {
		clean := domain.ApprovalReviewAPIConfig{
			Protocol: strings.TrimSpace(p.ApprovalReviewAPI.Protocol),
			BaseURL:  strings.TrimSpace(p.ApprovalReviewAPI.BaseURL),
			Model:    strings.TrimSpace(p.ApprovalReviewAPI.Model),
			APIKey:   strings.TrimSpace(p.ApprovalReviewAPI.APIKey),
		}
		if clean.Protocol != "" || clean.BaseURL != "" || clean.Model != "" || clean.APIKey != "" {
			if raw, err := json.Marshal(clean); err == nil {
				s := string(raw)
				apiJSON = &s
			}
		}
	}
	row := assistantPreferenceRow{
		UserID:              userID,
		ProactiveRoles:      p.ProactiveRoles,
		ProactiveSOPs:       p.ProactiveSOPs,
		SteerOnSend:         p.SteerOnSend,
		WorkspaceDriver:     strings.TrimSpace(p.WorkspaceDriver),
		Instructions:        strings.TrimSpace(p.Instructions),
		ApprovalReviewMode:  p.EffectiveApprovalReviewMode(),
		ApprovalReviewModel: strings.TrimSpace(p.ApprovalReviewModel),
		ApprovalReviewAPI:   apiJSON,
		UpdatedAt:           &now,
	}
	if err := r.DB.Save(&row).Error; err != nil {
		return p, err
	}
	return r.ReadAssistantPreferences(userID)
}
