// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	expiryBeforeMillisField     = "expires_before_millisecond"
	revocationBeforeMillisField = "revoked_before_millisecond"
	lastUseBeforeMillisField    = "last_used_before_millisecond"
	heartbeatBeforeMillisField  = "heartbeat_before_millisecond"
)

// For a clock tick represented by a BSON date, t <= tick and ceil(t) <= tick
// have the same meaning. Store the distance to the ceiling for exact readback.
func authorityClockTime(at time.Time) (time.Time, int) {
	stored := mongoReturnClockFloor(at.UTC())
	return stored, int(stored.Sub(at))
}

func exactAuthorityTime(stored time.Time, beforeMillis int) (time.Time, error) {
	if !validRegistrationRemainder(beforeMillis) || (stored.IsZero() && beforeMillis != 0) {
		return time.Time{}, errors.New("MongoDB authority timestamp has invalid submillisecond metadata")
	}
	return stored.UTC().Add(-time.Duration(beforeMillis)), nil
}

func optionalAuthorityTime(stored *time.Time, beforeMillis int) (*time.Time, error) {
	if stored == nil && beforeMillis == 0 {
		return nil, nil
	}
	if stored == nil {
		return nil, errors.New("MongoDB authority timestamp metadata has no corresponding date")
	}
	exact, err := exactAuthorityTime(*stored, beforeMillis)
	if err != nil {
		return nil, err
	}
	return &exact, nil
}

func authorityTimeUpdate(dateField, precisionField string, at time.Time, set bson.D) bson.D {
	date, beforeMillis := authorityClockTime(at)
	set = append(set, bson.E{Key: dateField, Value: date})
	if beforeMillis == 0 {
		return bson.D{{Key: "$set", Value: set}, {Key: "$unset", Value: bson.D{{Key: precisionField, Value: ""}}}}
	}
	return bson.D{{Key: "$set", Value: append(set, bson.E{Key: precisionField, Value: beforeMillis})}}
}

func restoreCredentialTimes(token *credentialDocument) error {
	expiry, err := exactAuthorityTime(token.Expires, token.ExpiresBeforeMillisecond)
	if err != nil {
		return err
	}
	revoked, err := optionalAuthorityTime(token.Revoked, token.RevokedBeforeMillisecond)
	if err != nil {
		return err
	}
	lastUsed, err := optionalAuthorityTime(token.LastUsed, token.LastUsedBeforeMillisecond)
	if err != nil {
		return err
	}
	token.Expires, token.Revoked, token.LastUsed = expiry, revoked, lastUsed
	token.ExpiresBeforeMillisecond, token.RevokedBeforeMillisecond, token.LastUsedBeforeMillisecond = 0, 0, 0
	return nil
}
