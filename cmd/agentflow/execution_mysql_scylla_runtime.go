// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"

	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	"agentflow/internal/runstore/scylladb"
)

const scyllaMySQLRuntimeEnvPrefix = "MANTIS_EXECUTION_MYSQL_SCYLLA_RUNTIME_"

type scyllaMySQLRuntimeSettings struct {
	dsn, caPath, sourcePath string
	intent                  executionstorage.ScyllaMySQLRuntimeSessionIntent
}

func loadScyllaMySQLRuntimeSettings() scyllaMySQLRuntimeSettings {
	setting := func(name string) string { return strings.TrimSpace(os.Getenv(scyllaMySQLRuntimeEnvPrefix + name)) }
	return scyllaMySQLRuntimeSettings{
		dsn: setting("DSN"), caPath: setting("TLS_CA_FILE"), sourcePath: setting("SOURCE_BINDING_FILE"),
		intent: executionstorage.ScyllaMySQLRuntimeSessionIntent{
			CandidateIdentitySHA256: setting("CANDIDATE_SHA256"), VerifiedGrantSHA256: setting("VERIFIED_GRANT_SHA256"),
			ProjectID: setting("PROJECT_ID"), AuthoritySHA256: setting("AUTHORITY_SHA256"), Phase: setting("PHASE"),
		},
	}
}

func (s scyllaMySQLRuntimeSettings) configured() bool { return s != (scyllaMySQLRuntimeSettings{}) }

type scyllaMySQLRuntimeSourceBinding struct {
	Handoff      scylladb.MySQLScyllaHandoffIntent        `json:"handoff"`
	Return       executionstorage.ScyllaMySQLReturnIntent `json:"return"`
	Registration scylladb.RecoveryRegistration            `json:"registration"`
}

func (s scyllaMySQLRuntimeSettings) open(ctx context.Context) (*repo.Store, error) {
	ca, err := os.ReadFile(s.caPath)
	if err != nil {
		return nil, errors.New("SQL 065 requires the trusted MySQL CA file")
	}
	body, err := os.ReadFile(s.sourcePath)
	var binding scyllaMySQLRuntimeSourceBinding
	if err != nil || json.Unmarshal(body, &binding) != nil || binding.Return.Validate() != nil {
		return nil, errors.New("SQL 065 requires the exact protected ScyllaDB recovery source binding file")
	}
	source := func(ctx context.Context, consume func(executionstorage.ScyllaMySQLReverseCandidateInput, string, func(context.Context) error) error) error {
		cfg, err := executionScyllaConfig(true)
		if err != nil {
			return err
		}
		original, err := openMySQLScyllaSource(ctx)
		if err != nil {
			return err
		}
		defer original.Close()
		return binding.Registration.WithSource(ctx, mysqlScyllaCandidateConfig(cfg), os.Getenv(scyllaReturnAuditorPasswordEnv), original,
			binding.Handoff, binding.Return, consume)
	}
	return repo.OpenScyllaMySQLRuntime(ctx, s.dsn, ca, s.intent, source)
}
