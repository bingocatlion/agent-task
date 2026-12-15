// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import "time"

func timeToUnixNS(t *time.Time) *int64 {
	if t == nil || t.IsZero() {
		return nil
	}
	ns := t.UnixNano()
	return &ns
}

func timeFromUnixNS(ns *int64) *time.Time {
	if ns == nil {
		return nil
	}
	t := time.Unix(0, *ns).UTC()
	return &t
}
