// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"errors"
	"regexp"
	"strings"
	"time"

	executionmongo "agentflow/internal/runstore/mongodb"
)

type mysqlMongoHistoricalMRMetricsReport struct {
	Kind                  string                                       `json:"kind"`
	Version               int                                          `json:"version"`
	TargetWriteAuthorized bool                                         `json:"targetWriteAuthorized"`
	Metrics               executionmongo.MySQLMongoHistoricalMRMetrics `json:"metrics"`
}

// time.Parse accepts offsets such as +24:00. Require RFC3339's offset bounds.
var mysqlMongoHistoricalMRTimestamp = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`)

func parseMySQLMongoHistoricalMRWindow(value string) (executionmongo.MySQLMongoHistoricalMRWindow, error) {
	var zero executionmongo.MySQLMongoHistoricalMRWindow
	fields := strings.Split(value, ",")
	if len(fields) != 4 {
		return zero, errors.New("historical MR metrics require FROM,TO,GRAIN,TIMEZONE")
	}
	from, fromErr := time.Parse(time.RFC3339Nano, fields[0])
	to, toErr := time.Parse(time.RFC3339Nano, fields[1])
	from, to = from.UTC(), to.UTC()
	if fromErr != nil || toErr != nil || !mysqlMongoHistoricalMRTimestamp.MatchString(fields[0]) ||
		!mysqlMongoHistoricalMRTimestamp.MatchString(fields[1]) || from.IsZero() || to.IsZero() ||
		from.Year() < 0 || from.Year() > 9999 || to.Year() < 0 || to.Year() > 9999 {
		return zero, errors.New("historical MR metrics FROM and TO must be RFC3339 timestamps with offsets")
	}
	// The ledger aggregation includes both boundary instants.
	if from.After(to) {
		return zero, errors.New("historical MR metrics FROM must be at or before TO")
	}
	grain := strings.ToLower(fields[2])
	switch grain {
	case "day", "week", "month", "all":
	default:
		return zero, errors.New("historical MR metrics GRAIN must be day, week, month, or all")
	}
	zone := fields[3]
	if zone == "" || zone == "Local" {
		return zero, errors.New("historical MR metrics TIMEZONE must be UTC or an IANA time zone")
	}
	if _, err := time.LoadLocation(zone); err != nil {
		return zero, errors.New("historical MR metrics TIMEZONE must be UTC or an IANA time zone")
	}
	return executionmongo.MySQLMongoHistoricalMRWindow{From: from, To: to, Grain: grain, TimeZone: zone}, nil
}
