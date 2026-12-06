package hub

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type RefAccessInput struct {
	RepositoryRef
	ExpectedVersion *int64              `json:"expected_version"`
	Mode            string              `json:"mode"`
	Grants          map[string][]string `json:"grants,omitempty"`
	RequestID       string              `json:"request_id,omitempty"`
}

type RefAccessPolicy struct {
	RepositoryRef
	Version int64               `json:"version"`
	Mode    string              `json:"mode"`
	Grants  map[string][]string `json:"grants"`
}

func (s *Store) ReplaceRepositoryRefAccess(ctx context.Context, actor Actor, in RefAccessInput) (RefAccessPolicy, error) {
	if err := s.authorizeRepositoryOwner(ctx, actor, in.RepositoryRef); err != nil {
		return RefAccessPolicy{}, err
	}
	command := in.command()
	fingerprint, err := command.Fingerprint(in.RepositoryID)
	if err != nil {
		return RefAccessPolicy{}, err
	}
	key := command.ReceiptKey(in.Project)
	return runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (RefAccessPolicy, error) {
		saved, found, err := storage.FindRefPolicyReceipt(ctx, receipts, key, in.RepositoryID, fingerprint)
		if err != nil || found {
			return runtimeRefAccessPolicy(in.RepositoryRef, saved), err
		}
		current, err := readRefPolicy(ctx, tx, in.RepositoryRef)
		if err != nil {
			return RefAccessPolicy{}, err
		}
		policy := command.Policy
		if current.Version != policy.Version {
			return RefAccessPolicy{}, fault("VERSION_CONFLICT", "Repository ref policy changed. Inspect it before replacing grants.")
		}
		policy.Version++
		err = sqlite.ReplaceRepositoryRefPolicy(ctx, tx, in.RepositoryRef, policy)
		if errors.Is(err, sql.ErrNoRows) {
			return RefAccessPolicy{}, fault("VALIDATION", "Ref grants must refer to Agents in this project.")
		}
		if err != nil {
			return RefAccessPolicy{}, err
		}
		if err := event(ctx, tx, in.Project, "", actor.ID, "repository.refs.permission", in.Mode, s.now().UnixMilli()); err != nil {
			return RefAccessPolicy{}, err
		}
		out, err := readRefPolicy(ctx, tx, in.RepositoryRef)
		if err != nil {
			return RefAccessPolicy{}, err
		}
		result := storage.RuntimeRefPolicy{Version: out.Version, Mode: out.Mode, Grants: out.Grants}
		return out, storage.SaveRefPolicyReceipt(ctx, receipts, key, in.RepositoryID, fingerprint, result)
	})
}

func (s *Store) RepositoryRefAccess(ctx context.Context, actor Actor, ref RepositoryRef) (RefAccessPolicy, error) {
	if err := s.authorizeRepositoryOwner(ctx, actor, ref); err != nil {
		return RefAccessPolicy{}, err
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (RefAccessPolicy, error) { return readRefPolicy(ctx, tx, ref) })
}

func (s *Store) authorizeRepositoryOwner(ctx context.Context, actor Actor, ref RepositoryRef) error {
	if err := ownerOnly(actor); err != nil {
		return err
	}
	_, err := s.GetRepository(ctx, actor, ref.Project, ref.RepositoryID)
	return err
}

func (in RefAccessInput) command() storage.RefPolicyCommand {
	expected := int64(-1)
	if in.ExpectedVersion != nil {
		expected = *in.ExpectedVersion
	}
	return storage.RefPolicyCommand{RequestID: in.RequestID,
		Policy: storage.RuntimeRefPolicy{Version: expected, Mode: in.Mode, Grants: in.Grants}}
}

func readRefPolicy(ctx context.Context, tx *sql.Tx, ref RepositoryRef) (RefAccessPolicy, error) {
	policy, err := sqlite.ReadRepositoryRefPolicy(ctx, tx, ref.RepositoryID)
	if err != nil {
		return RefAccessPolicy{}, err
	}
	return runtimeRefAccessPolicy(ref, policy), nil
}

func runtimeRefAccessPolicy(ref RepositoryRef, policy storage.RuntimeRefPolicy) RefAccessPolicy {
	return RefAccessPolicy{RepositoryRef: ref, Version: policy.Version, Mode: policy.Mode, Grants: policy.Grants}
}

type refAccess struct {
	restricted bool
	agent      string
	branches   map[string]bool
}

func (a refAccess) allowsBranch(branch string) bool {
	return !a.restricted || a.branches[branch]
}

func (s *Store) readRefAccess(ctx context.Context, tx *sql.Tx, actor Actor, ref RepositoryRef) (refAccess, error) {
	if actor.Owner {
		return refAccess{}, nil
	}
	if err := requireActive(ctx, tx, actor, s.now().UnixMilli()); err != nil {
		return refAccess{}, err
	}
	branches, err := sqlite.ReadAgentRepositoryRefs(ctx, tx, ref.RepositoryID, actor.ID)
	if err != nil || branches == nil {
		return refAccess{}, err
	}
	return refAccess{restricted: true, agent: actor.ID, branches: branches}, nil
}
