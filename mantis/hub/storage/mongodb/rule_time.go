// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import "time"

// Additional precision is zero for native MongoDB rows. Imported PostgreSQL
// rows keep it beside the BSON date so rule and workspace fingerprints survive.
func validRuleSubmillis(value int) bool { return value >= 0 && value < int(time.Millisecond) }

func ruleSubmillis(at time.Time) int { return at.Nanosecond() % int(time.Millisecond) }

func ruleTime(at time.Time, submillis int) time.Time { return at.UTC().Add(time.Duration(submillis)) }
