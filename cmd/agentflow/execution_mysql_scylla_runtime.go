// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"

	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	"agentflow/internal/runstore/scylladb"
)

const scyllaMySQLRuntimeEnvPrefix = "MANTIS_EXECUTION_MYSQL_SCYLLA_RUNTIME_"

type scyllaMySQLRuntimeSettings struct {
	dsn, caPath, sourcePath string
	familySourcePath        string
	intent                  executionstorage.ScyllaMySQLRuntimeSessionIntent
}

func loadScyllaMySQLRuntimeSettings() scyllaMySQLRuntimeSettings {
	setting := func(name string) string { return strings.TrimSpace(os.Getenv(scyllaMySQLRuntimeEnvPrefix + name)) }
	return scyllaMySQLRuntimeSettings{
		dsn: setting("DSN"), caPath: setting("TLS_CA_FILE"), sourcePath: setting("SOURCE_BINDING_FILE"),
		familySourcePath: setting("FAMILY_SOURCE_BINDING_FILE"),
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
		return nil, errors.New("ScyllaDB return runtime requires the trusted MySQL CA file")
	}
	if s.familySourcePath != "" {
		return s.openFamily(ctx, ca)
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

type scyllaMySQLFamilyRuntimeSourceBinding struct {
	ArchivePath        string `json:"archivePath"`
	PlanSHA256         string `json:"planSha256"`
	ArchiveSHA256      string `json:"archiveSha256"`
	ProjectionSHA256   string `json:"projectionSha256"`
	CutoverSHA256      string `json:"cutoverSha256"`
	NativeReportSHA256 string `json:"nativeReportSha256"`
	FamilySHA256       string `json:"familySha256"`
	AuditorRole        string `json:"auditorRole"`
	SourceAPIRole      string `json:"sourceApiRole"`
}

func (s scyllaMySQLRuntimeSettings) openFamily(ctx context.Context, ca []byte) (*repo.Store, error) {
	if s.sourcePath != "" || s.intent.ProjectID != "" || s.intent.Phase != "" ||
		s.intent.CandidateIdentitySHA256 != "" || s.intent.VerifiedGrantSHA256 != "" {
		return nil, errors.New("SQL 067 requires dedicated combined runtime settings without SQL 065 settings")
	}
	var binding scyllaMySQLFamilyRuntimeSourceBinding
	file, err := os.Open(s.familySourcePath)
	if err != nil {
		return nil, errors.New("SQL 067 requires the protected combined source binding file")
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 4096 {
		return nil, errors.New("SQL 067 requires a private regular source binding file of at most 4096 bytes")
	}
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&binding); err != nil || decoder.Decode(new(json.RawMessage)) != io.EOF {
		return nil, errors.New("SQL 067 requires the exact combined source binding")
	}
	if os.Getenv(scyllaOfflineEnv+"ADMIN_PASSWORD") != "" || os.Getenv(executionScyllaEnv+"MIGRATION_PASSWORD") != "" ||
		os.Getenv(scyllaCutoverRuntimeEnv+"PASSWORD") != "" || os.Getenv(scyllaCutoverDecisionPasswordEnv) != "" {
		return nil, errors.New("SQL 067 source verification requires dedicated read-only ScyllaDB credentials")
	}
	verify := func(ctx context.Context, fenceSHA string) ([]string, error) {
		cfg, err := executionScyllaConfig(false)
		if err != nil {
			return nil, err
		}
		if cfg.Username != "" || cfg.Password != "" {
			return nil, errors.New("SQL 067 source verification requires the dedicated auditor rather than ScyllaDB runtime credentials")
		}
		original, err := openMySQLScyllaSource(ctx)
		if err != nil {
			return nil, err
		}
		defer original.Close()
		returned, err := connectReverseMySQL(ctx, "verify SQL 067 predecessor", reverseMySQLReaderEnv, strings.TrimSpace(os.Getenv(reverseMySQLReaderEnv)))
		if err != nil {
			return nil, err
		}
		defer returned.Close()
		var ids []string
		err = visitApprovedScyllaFamilyArchive(binding.ArchivePath, binding.PlanSHA256, binding.ArchiveSHA256, func(archive scylladb.MySQLScyllaCutoverFamilyArchive) error {
			var err error
			ids, err = scylladb.ReadMySQLScyllaCutoverHistoricalRunIDs(ctx, mysqlScyllaCandidateWithoutPassword(cfg), binding.AuditorRole,
				os.Getenv(scyllaReturnAuditorPasswordEnv), binding.SourceAPIRole, binding.CutoverSHA256, binding.NativeReportSHA256, binding.FamilySHA256,
				binding.PlanSHA256, binding.ArchiveSHA256, binding.ProjectionSHA256, fenceSHA, archive, original, returned)
			return err
		})
		return ids, err
	}
	return repo.OpenScyllaMySQLFamilyRuntime(ctx, s.dsn, ca, s.intent.ProcessRole, s.intent.AuthoritySHA256, verify)
}
