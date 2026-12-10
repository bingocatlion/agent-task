// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"encoding/json"
	"strings"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
)

func authorityAcknowledgment[T any](matches func(T) bool) *checkedReceipt[json.RawMessage] {
	// Keep the server's full JSON response, including fields added by a newer Hub.
	return &checkedReceipt[json.RawMessage]{matches: func(raw json.RawMessage) bool {
		var value T
		return json.Unmarshal(raw, &value) == nil && matches(value)
	}}
}

func hubSecretHasFormat(secret, prefix string) bool {
	suffix, matches := strings.CutPrefix(secret, prefix)
	return matches && storage.ValidSHA256(suffix)
}

func validCredentialActor(actor hub.Actor) bool {
	return !actor.Owner && storage.ValidRuntimeIdentifier(actor.ID) && storage.ValidRuntimeIdentifier(actor.Project) &&
		strings.TrimSpace(actor.Name) != "" && (actor.Scope == "read" || actor.Scope == "write" || actor.Scope == "admin")
}

func issuedAgentAcknowledgment(id, project, name, scope string) *checkedReceipt[json.RawMessage] {
	return authorityAcknowledgment(func(got hub.IssuedAgent) bool {
		return validCredentialActor(got.Actor) && hubSecretHasFormat(got.Token, "mt_") && !got.Expires.IsZero() &&
			(id == "" || got.ID == id) && (project == "" || got.Project == project) &&
			(name == "" || got.Name == name) && (scope == "" || got.Scope == scope)
	})
}

func validCredentialAcknowledgment(got hub.AgentCredentialStatus, id string) bool {
	return validCredentialActor(got.Actor) && got.ID == id && storage.ValidRuntimeIdentifier(got.TokenID) &&
		got.Generation >= 1 && !got.Expires.IsZero()
}

func primaryCredentialAcknowledgment(id string, rotation bool) *checkedReceipt[json.RawMessage] {
	return authorityAcknowledgment(func(got hub.AgentCredentialStatus) bool {
		if !validCredentialAcknowledgment(got, id) || got.Independent {
			return false
		}
		if rotation {
			return hubSecretHasFormat(got.Token, "mt_")
		}
		return got.Token == ""
	})
}

func independentCredentialAcknowledgment(id string, input hub.IssueCredentialInput) *checkedReceipt[json.RawMessage] {
	channel := input.Channel
	if channel == "" {
		channel = storage.CredentialChannelBoth
	}
	return authorityAcknowledgment(func(got hub.AgentCredentialStatus) bool {
		return validCredentialAcknowledgment(got, id) && got.Independent && hubSecretHasFormat(got.Token, "mt_") &&
			got.Label == strings.TrimSpace(input.Label) && got.Channel == channel && (input.Project == "" || got.Project == input.Project)
	})
}
