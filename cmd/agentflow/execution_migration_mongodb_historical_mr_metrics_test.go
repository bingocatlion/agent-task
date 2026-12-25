// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"flag"
	"io"
	"strings"
	"testing"
	"time"
)

func TestMySQLMongoHistoricalMRMetricsFlag(t *testing.T) {
	const valid = "2026-10-03T23:59:59.999+08:00,2026-10-04T00:00:00+08:00,day,Asia/Singapore"
	report := "-" + mongoHistoricalMRMetricsFlag + "=" + valid
	frozen := "-" + mongoVerifyFrozenSourceFlag
	for _, tc := range []struct {
		name, action string
		args         []string
		want         string
	}{
		{name: "default receipt", action: migrationMongoVerifyAction},
		{name: "historical report", action: migrationMongoVerifyAction, args: []string{report}},
		{name: "frozen source receipt", action: migrationMongoVerifyAction, args: []string{frozen}},
		{name: "explicitly disabled frozen source", action: migrationMongoVerifyAction, args: []string{report, frozen + "=false"}},
		{name: "mixed modes", action: migrationMongoVerifyAction, args: []string{report, frozen}, want: "cannot be used with"},
		{name: "stage", action: migrationMongoStageAction, args: []string{report}, want: "cannot be used with"},
		{name: "plan", action: migrationMongoPlanAction, args: []string{report}, want: "cannot be used with"},
		{name: "handoff", action: migrationMongoHandoffVerify, args: []string{report}, want: "cannot be used with"},
		{name: "status", action: "status", args: []string{report}, want: "require a migration-mongodb action"},
		{name: "duplicate", action: migrationMongoVerifyAction, args: []string{report, report}, want: "only once"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags := flag.NewFlagSet(tc.action, flag.ContinueOnError)
			flags.SetOutput(io.Discard)
			opts := registerMySQLMongoMigrationFlags(flags)
			err := flags.Parse(tc.args)
			if err == nil {
				err = validateMySQLMongoCommandFlags(flags, tc.action)
			}
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("expected %q: %v", tc.want, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			window := opts.historicalMRMetricsWindow
			if len(tc.args) == 0 || tc.args[0] == frozen {
				if window != nil {
					t.Fatal("ordinary or frozen-source verification selected historical MR metrics")
				}
				return
			}
			wantFrom := time.Date(2026, 10, 3, 15, 59, 59, 999000000, time.UTC)
			if window == nil || window.From != wantFrom || window.To != wantFrom.Add(time.Millisecond) ||
				window.Grain != "day" || window.TimeZone != "Asia/Singapore" {
				t.Fatalf("incorrect verified reporting window: %+v", window)
			}
		})
	}
}

func TestMySQLMongoHistoricalMRMetricsWindow(t *testing.T) {
	const from, to = "2026-10-03T15:59:59.999Z", "2026-10-03T16:00:00Z"
	for _, grain := range []string{"day", "week", "month", "all"} {
		if _, err := parseMySQLMongoHistoricalMRWindow(strings.Join([]string{from, from, grain, "UTC"}, ",")); err != nil {
			t.Fatalf("inclusive one-instant window with %s grain was rejected: %v", grain, err)
		}
	}
	for _, tc := range []struct {
		value, want string
	}{
		{"", "FROM,TO,GRAIN,TIMEZONE"},
		{from + "," + to + ",day", "FROM,TO,GRAIN,TIMEZONE"},
		{"2026-10-03," + to + ",day,UTC", "RFC3339"},
		{from + ",2026-10-03T16:00:00,day,UTC", "RFC3339"},
		{from + ",2026-10-04T16:00:00+24:00,day,UTC", "RFC3339"},
		{"0001-01-01T00:00:00Z," + to + ",day,UTC", "RFC3339"},
		{to + "," + from + ",day,UTC", "at or before"},
		{from + "," + to + ",hour,UTC", "GRAIN"},
		{from + "," + to + ",day,Local", "TIMEZONE"},
		{from + "," + to + ",day,Not/AZone", "TIMEZONE"},
	} {
		if _, err := parseMySQLMongoHistoricalMRWindow(tc.value); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%q should fail with %q: %v", tc.value, tc.want, err)
		}
	}
}
