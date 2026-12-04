package hub

import (
	"context"
	"database/sql"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

func (s *Store) resolveHandoff(ctx context.Context, tx *sql.Tx, actor Actor, in HandoffInput, fingerprint string, replayNative bool) (HandoffResult, error) {
	now := s.now().UnixMilli()
	if err := requireActive(ctx, tx, actor, now); err != nil {
		return HandoffResult{}, err
	}
	if replayNative {
		return s.resolveReturnedPostgresHandoff(ctx, tx, actor, in, fingerprint, now)
	}
	record, err := sqlite.ReadTaskHandoffReceipt(ctx, tx, actor.ID, in.RequestID)
	if err != nil {
		return HandoffResult{}, err
	}
	var out HandoffResult
	if err := json.Unmarshal([]byte(record.Response), &out); err != nil || !record.WantsNext {
		return out, err
	}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: "handoff-next", RequestID: in.RequestID}
	writer := sqlite.Receipts(tx)
	if record.NextResolved {
		legacy := out.Next
		out.Next = nil
		if legacy != nil {
			// Historical rows can only be sealed once the original request is
			// replayed with an authenticated credential.
			if err := saveClaimReceipt(ctx, writer, actor, key, fingerprint, legacy); err != nil {
				return HandoffResult{}, err
			}
			base, err := json.Marshal(out)
			if err != nil {
				return HandoffResult{}, err
			}
			if err := sqlite.UpdateTaskHandoffResponse(ctx, tx, actor.ID, in.RequestID, string(base)); err != nil {
				return HandoffResult{}, err
			}
		}
		prior, found, err := writer.Find(ctx, key)
		if err != nil {
			return out, err
		}
		if !found {
			_, lost, err := replayReturnedPostgresNext(ctx, tx, actor, in, key)
			out.NextLeaseLost = out.NextLeaseLost || lost
			return out, err
		}
		out.Next, err = s.replayClaim(ctx, tx, actor, key, fingerprint, prior, now)
		if err != nil && PublicFault(err).Code == "LEASE_LOST" {
			out.NextLeaseLost = true
			return out, nil
		}
		return out, err
	}
	out.Next, err = s.claimTx(ctx, tx, actor, ClaimInput{Project: in.Project}, "", now)
	if err != nil {
		return HandoffResult{}, err
	}
	if err := saveClaimReceipt(ctx, writer, actor, key, fingerprint, out.Next); err != nil {
		return HandoffResult{}, err
	}
	return out, sqlite.ResolveTaskHandoffNext(ctx, tx, actor.ID, in.RequestID)
}
