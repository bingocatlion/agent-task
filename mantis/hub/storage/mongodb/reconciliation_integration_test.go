//go:build mongodb_integration

// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/openspecfile"
	"mantis.local/mantis/openspecfile/codec"
)

const reconciliationOwner = "mongodb-reconciliation-fixture-owner"

func TestMongoLiveReconciliation(t *testing.T) {
	uri := os.Getenv("MANTIS_MONGODB_TEST_URI")
	if !strings.HasPrefix(uri, "mongodb://") {
		t.Fatal("reconciliation requires an explicit replica set fixture")
	}
	config, err := mongoClientOptions(uri)
	if err != nil || config.Auth != nil || config.ReplicaSet == nil || *config.ReplicaSet != "mantis-native" ||
		config.TLSConfig == nil || config.TLSConfig.RootCAs == nil {
		t.Fatal("reconciliation requires the isolated MongoDB TLS fixture")
	}
	if len(config.Hosts) != 3 {
		t.Fatal("reconciliation requires three configured fixture members")
	}
	for _, host := range config.Hosts {
		if !loopbackEndpoint(host) {
			t.Fatal("MongoDB fault injection requires loopback addresses")
		}
	}

	writer := newMongoRestoreFixture(t, uri)
	reader, err := Open(t.Context(), uri, writer.db.Name())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := reader.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if _, err := writer.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := writer.BootstrapRuntimeOwner(t.Context(), "reconciliation", reconciliationOwner); err != nil {
		t.Fatal(err)
	}

	if writer.bulkProjectEvents != nil {
		t.Run("project event bulk rejection restarts before publishing the original receipt", func(t *testing.T) {
			verifyMongoProjectEventBulkFallback(t, writer, reader)
		})
		t.Run("event insert error rolls back project cursor and task", func(t *testing.T) {
			verifyMongoProjectEventBulkRollback(t, writer, reader)
		})
		t.Run("claim receipt insert error rolls back the lease and event", func(t *testing.T) {
			verifyMongoClaimReceiptBulkRollback(t, writer, reader)
		})
		t.Run("checkpoint batch rolls back before replaying the original request", func(t *testing.T) {
			verifyMongoCheckpointBulkRollback(t, writer, reader)
		})
	}

	t.Run("authentication holds one committed snapshot across a grant downgrade", func(t *testing.T) {
		verifyMongoAuthenticationSnapshot(t, uri, writer, reader)
	})
	t.Run("quiet heartbeat commits beside project writes and stops at tenant freeze", func(t *testing.T) {
		verifyMongoQuietHeartbeatAdmission(t, writer, reader)
	})
	t.Run("credential that expires before the project clock cannot claim", func(t *testing.T) {
		verifyMongoLeaseCredentialExpiry(t, uri, writer)
	})
	t.Run("settled knowledge retention replays with graph storage offline", func(t *testing.T) {
		verifyLiveKnowledgeRetentionReplay(t, writer, reader)
	})
	t.Run("knowledge retention recovers its original committed batch", func(t *testing.T) {
		verifyMongoRetentionCommitReadback(t, writer, reader)
	})
	t.Run("Agent presence survives commit reply loss", func(t *testing.T) {
		verifyMongoPresenceReadback(t, writer, reader)
	})

	t.Run("frozen tenant replays only committed OpenSpec work", func(t *testing.T) {
		verifyMongoFrozenPlanReplay(t, writer, reader)
	})
	t.Run("staged OpenSpec recovers committed files and preview", func(t *testing.T) {
		verifyMongoStageCommitRecovery(t, writer, reader)
	})

	t.Run("inline OpenSpec preview survives commit reply loss and later versions", func(t *testing.T) {
		verifyMongoInlinePreviewRecovery(t, writer, reader)
	})
	t.Run("OpenSpec publication survives another publication after reply loss", func(t *testing.T) {
		verifyMongoPublicationRecovery(t, writer, reader)
	})
	t.Run("OpenSpec stage start survives plan advancement after reply loss", func(t *testing.T) {
		verifyMongoStageStartRecovery(t, writer, reader)
	})
	t.Run("OpenSpec review preserves recurring conflict after reply loss", func(t *testing.T) {
		verifyMongoConflictReviewRecovery(t, writer, reader)
	})
	t.Run("OpenSpec observation survives reply loss followed by review", func(t *testing.T) {
		verifyMongoConflictObservationRecovery(t, writer, reader)
	})
	t.Run("OpenSpec checklist restores all original fragments after reply loss", func(t *testing.T) {
		verifyMongoChecklistImportReconciliation(t, writer, reader)
	})
	t.Run("task and worker write receipts survive commit reply loss", func(t *testing.T) {
		verifyMongoWorkerWriteReceipts(t, writer, reader)
	})
	t.Run("frozen tenant replays only committed task writes", func(t *testing.T) {
		verifyMongoFrozenTaskReceipts(t, writer, reader)
	})

	t.Run("lease and review receipts survive commit reply loss", func(t *testing.T) {
		verifyMongoLeaseReviewReceipts(t, writer, reader)
	})

	t.Run("recovery tickets survive commit reply loss", func(t *testing.T) {
		verifyMongoRecoveryReceiptReadback(t, writer, reader)
	})

	t.Run("credentials and grants survive commit reply loss", func(t *testing.T) {
		verifyMongoCredentialReadback(t, writer, reader)
	})

	t.Run("enrollment and registration survive commit reply loss", func(t *testing.T) {
		verifyMongoRegistrationReadback(t, writer, reader)
	})

	t.Run("background expiry batches survive commit reply loss", func(t *testing.T) {
		verifyMongoExpiryBatchReadback(t, writer, reader)
	})

	t.Run("project and repository writes survive commit reply loss", func(t *testing.T) {
		verifyMongoRepositoryReadback(t, writer, reader)
	})

	t.Run("rule writes survive commit reply loss", func(t *testing.T) {
		verifyMongoRuleCatalogReadback(t, writer, reader)
		verifyMongoRuleWorkspaceReadback(t, writer, reader)
	})

	t.Run("knowledge writes survive commit reply loss", func(t *testing.T) {
		verifyMongoKnowledgeReadback(t, writer, reader)
	})

	t.Run("graph writes survive commit reply loss", func(t *testing.T) {
		verifyMongoGraphReadback(t, writer, reader)
	})

	t.Run("Runner commands survive commit reply loss", func(t *testing.T) {
		verifyMongoRunnerReadback(t, writer, reader)
	})

	t.Run("writeback recovers its committed proof", func(t *testing.T) {
		verifyMongoWritebackReconciliation(t, writer, reader)
	})

	t.Run("Runner terminal commit loss reconciles exact evidence", func(t *testing.T) {
		verifyRunnerTerminalReconciliation(t, writer, reader)
	})

	t.Run("automatic Runner reservation recovers its original request", func(t *testing.T) {
		verifyAutomaticRunnerReservationReconciliation(t, writer, reader)
	})

	t.Run("snapshot stays fixed while another client commits", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "snapshot")
		batch := reconciliationBatch(key, "new-visible-task", reconciliationOwner, "Peer published")
		fingerprintReconciliationBatch(t, &batch)
		count := func(tx context.Context) (int64, error) {
			return writer.db.Collection(taskCollection).CountDocuments(tx, projectTaskFilter(keyForProject(key)))
		}
		stillEmpty, err := runTransaction(ctx, writer.db.Client(), "", func(tx context.Context) (bool, error) {
			if n, err := count(tx); err != nil || n != 0 {
				return false, fmt.Errorf("expected an empty initial snapshot, found %d (%v)", n, err)
			}
			if _, err := reader.CreateRuntimeTasks(ctx, batch); err != nil {
				return false, err
			}
			n, err := count(tx)
			return n == 0, err
		})
		if err != nil || !stillEmpty {
			t.Fatalf("a peer write changed the active snapshot: %v", err)
		}
		visible, err := writer.SnapshotRuntimeProject(ctx, key, reconciliationOwner)
		if err != nil || visible.Cursor != 1 || len(visible.Tasks) != 1 {
			t.Fatalf("new snapshot did not see the majority write: %+v (%v)", visible, err)
		}
	})

	t.Run("committed command with an unknown response", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "unknown-commit")
		batch := reconciliationBatch(key, "commit-unknown", reconciliationOwner, "First task", "Dependent task")
		batch.Drafts[1].DependsRefs = []string{batch.Drafts[0].Ref}
		fingerprintReconciliationBatch(t, &batch)

		requestCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		monitored, stop := losePlanControlCommitReply(t, writer, cancel)
		result, err := monitored.CreateRuntimeTasks(requestCtx, batch)
		stop()
		var fault *storage.TaskClaimError
		if requestCtx.Err() != context.Canceled || len(result) != 0 || !errors.As(err, &fault) || fault.Code != "COMMIT_UNKNOWN" {
			t.Fatalf("expected an unknown commit without a result, got %d tasks (%v)", len(result), err)
		}

		before, err := reader.SnapshotRuntimeProject(ctx, key, reconciliationOwner)
		if err != nil || len(before.Tasks) != 2 || before.Cursor != 2 {
			t.Fatalf("peer did not read the committed majority snapshot: tasks=%d cursor=%d (%v)", len(before.Tasks), before.Cursor, err)
		}
		original, err := reader.CreateRuntimeTasks(ctx, batch)
		if err != nil || len(original) != 2 || len(original[1].Dependencies) != 1 ||
			original[1].Dependencies[0].ID != original[0].ID {
			t.Fatalf("peer did not recover the original receipt and task dependency: %+v (%v)", original, err)
		}
		tasks := map[string]bool{}
		for _, task := range before.Tasks {
			tasks[task.ID] = true
		}
		if !tasks[original[0].ID] || !tasks[original[1].ID] {
			t.Fatal("the replay returned different task identities")
		}
		verifyMongoReceiptWhileLocked(t, writer, reader, key, original, func(ctx context.Context, changed bool) ([]storage.RuntimeTask, error) {
			replay := batch
			if changed {
				replay.Drafts = slices.Clone(batch.Drafts)
				replay.Drafts[0].Title = "Conflicting title while project is locked"
				fingerprintReconciliationBatch(t, &replay)
			}
			return reader.CreateRuntimeTasks(ctx, replay)
		})
		batch.Drafts[0].Title = "Conflicting title"
		fingerprintReconciliationBatch(t, &batch)
		_, err = reader.CreateRuntimeTasks(ctx, batch)
		assertClaimFault(t, err, "CONFLICT")
		after, err := writer.ReadRuntimeProjectEvents(ctx, key, reconciliationOwner, before.Cursor, true)
		if err != nil || len(after.Items) != 0 || after.Next != before.Cursor {
			t.Fatalf("reconciliation or rejection published an extra event: %+v (%v)", after, err)
		}
	})

	t.Run("unknown uncommitted command leaves no partial rows", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "uncommitted")
		batch := reconciliationBatch(key, "commit-before-publish", reconciliationOwner, "Recovered after a rejected commit")
		fingerprintReconciliationBatch(t, &batch)
		stop := enableReconciliationFault(t, writer, "commitTransaction", bson.D{
			{Key: "errorCode", Value: 50}, {Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}},
		})
		rows, err := writer.CreateRuntimeTasks(ctx, batch)
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		if len(rows) != 0 {
			t.Fatalf("unknown commit returned %d unconfirmed tasks", len(rows))
		}
		before, err := reader.SnapshotRuntimeProject(ctx, key, reconciliationOwner)
		if err != nil || before.Cursor != 0 || len(before.Tasks) != 0 {
			t.Fatalf("rejected commit left partial state: %+v (%v)", before, err)
		}
		committed, err := reader.CreateRuntimeTasks(ctx, batch)
		if err != nil || len(committed) != 1 {
			t.Fatalf("peer did not safely execute the original request: %+v (%v)", committed, err)
		}
		after, err := writer.SnapshotRuntimeProject(ctx, key, reconciliationOwner)
		if err != nil || after.Cursor != 1 || len(after.Tasks) != 1 || after.Tasks[0].ID != committed[0].ID {
			t.Fatalf("reconciled command did not publish once: %+v (%v)", after, err)
		}
	})

	t.Run("transient write restarts the transaction", func(t *testing.T) {
		key := reconciliationProject(t, writer, "transient")
		batch := reconciliationBatch(key, "retry-transient", reconciliationOwner, "Publish once")
		fingerprintReconciliationBatch(t, &batch)
		stop := enableReconciliationFault(t, writer, "insert", bson.D{
			{Key: "errorCode", Value: 112}, {Key: "errorLabels", Value: bson.A{"TransientTransactionError"}},
		})
		rows, err := writer.CreateRuntimeTasks(t.Context(), batch)
		stop()
		if err != nil || len(rows) != 1 {
			t.Fatalf("transient write did not retry the original command: %+v (%v)", rows, err)
		}
		snapshot, err := reader.SnapshotRuntimeProject(t.Context(), key, reconciliationOwner)
		if err != nil || snapshot.Cursor != 1 || len(snapshot.Tasks) != 1 || snapshot.Tasks[0].ID != rows[0].ID {
			t.Fatalf("transient retry left duplicate or partial state: %+v (%v)", snapshot, err)
		}
	})

	t.Run("revoke and write serialize across independent clients", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "concurrent-revocation")
		writesFirst := 0
		for attempt := range 6 {
			agent := fmt.Sprintf("revoked-%d", attempt)
			credential := createReconciliationAgent(t, writer, key, agent)
			batch := reconciliationBatch(key, agent, credential, "Attempted write by "+agent)
			fingerprintReconciliationBatch(t, &batch)
			before, err := writer.SnapshotRuntimeProject(ctx, key, reconciliationOwner)
			if err != nil {
				t.Fatal(err)
			}
			writeErr, revokeErr := concurrentReconciliationChanges(func() error {
				_, err := writer.CreateRuntimeTasks(ctx, batch)
				return err
			}, func() error {
				return reader.RevokeRuntimeAgent(ctx, key.Tenant, reconciliationOwner, agent)
			})
			if revokeErr != nil {
				t.Fatalf("revocation failed: %v", revokeErr)
			}
			page, err := reader.ReadRuntimeProjectEvents(ctx, key, reconciliationOwner, before.Cursor, true)
			if err != nil {
				t.Fatal(err)
			}
			if writeErr != nil {
				assertClaimFault(t, writeErr, "UNAUTHORIZED")
				if len(page.Items) != 1 {
					t.Fatalf("a rejected write changed the event stream: %+v", page)
				}
			} else {
				writesFirst++
				if len(page.Items) != 2 || page.Items[0].Kind != "task_created" || page.Items[0].Actor != agent {
					t.Fatalf("successful write was not ordered before revocation: %+v", page)
				}
			}
			last := page.Items[len(page.Items)-1]
			if last.Kind != "agent_revoked" || last.Actor != agent {
				t.Fatalf("expected revocation to publish last: %+v", page)
			}
			_, err = writer.CreateRuntimeTasks(ctx, batch)
			assertClaimFault(t, err, "UNAUTHORIZED")
			after, err := reader.ReadRuntimeProjectEvents(ctx, key, reconciliationOwner, page.Next, true)
			if err != nil || len(after.Items) != 0 || after.Next != page.Next {
				t.Fatalf("a revoked replay advanced the event cursor: %+v (%v)", after, err)
			}
		}
		t.Logf("six races: write committed first in %d, revocation committed first in %d", writesFirst, 6-writesFirst)
	})

	t.Run("revocation wins against an in-flight snapshot", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		key := reconciliationProject(t, writer, "revocation-first")
		credential := createReconciliationAgent(t, writer, key, "stale-writer")
		batch := reconciliationBatch(key, "write-under-revocation", credential, "Must not publish")
		fingerprintReconciliationBatch(t, &batch)

		atCredentialFence, resume := make(chan struct{}, 1), make(chan struct{})
		config.SetMonitor(&event.CommandMonitor{Started: func(ctx context.Context, command *event.CommandStartedEvent) {
			collection, _ := command.Command.Lookup("findAndModify").StringValueOK()
			if collection == credentialCollection {
				select {
				case atCredentialFence <- struct{}{}:
				default:
				}
				select {
				case <-resume:
				case <-ctx.Done():
				}
			}
		}})
		client, err := mongo.Connect(config)
		if err != nil {
			t.Fatal(err)
		}
		blocked := Store{db: client.Database(writer.db.Name(), options.Database().
			SetReadConcern(readconcern.Majority()).SetWriteConcern(writeconcern.Majority())), writeAdmission: true}
		defer disconnectMongo(ctx, client)
		result := make(chan error, 1)
		go func() {
			_, err := blocked.CreateRuntimeTasks(ctx, batch)
			result <- err
		}()
		select {
		case <-atCredentialFence:
		case err := <-result:
			t.Fatalf("the write returned before reaching its authority fence: %v", err)
		case <-ctx.Done():
			t.Fatal("timed out waiting for the write to reach the authority fence")
		}
		err = reader.RevokeRuntimeAgent(ctx, key.Tenant, reconciliationOwner, "stale-writer")
		close(resume)
		if err != nil {
			t.Fatalf("revocation could not commit while the write was in flight: %v", err)
		}
		select {
		case err := <-result:
			assertClaimFault(t, err, "UNAUTHORIZED")
		case <-ctx.Done():
			t.Fatal("the in-flight write did not finish after revocation")
		}
		snapshot, err := reader.SnapshotRuntimeProject(ctx, key, reconciliationOwner)
		if err != nil || len(snapshot.Tasks) != 0 || snapshot.Cursor != 1 {
			t.Fatalf("stale authorization published task state or an event: %+v (%v)", snapshot, err)
		}
	})

	t.Run("dependency edit and claim cannot both use the old version", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "concurrent-dependency")
		credential := createReconciliationAgent(t, writer, key, "claiming-agent")
		editsFirst := 0
		for attempt := range 6 {
			batch := reconciliationBatch(key, fmt.Sprintf("dependency-%d", attempt), reconciliationOwner, "Prerequisite", "Candidate")
			fingerprintReconciliationBatch(t, &batch)
			tasks, err := writer.CreateRuntimeTasks(ctx, batch)
			if err != nil || len(tasks) != 2 {
				t.Fatalf("could not seed dependency race: %v", err)
			}
			target := tasks[1]
			edit := storage.RuntimeTaskDependencyEdit{
				RuntimeTaskEdit: storage.RuntimeTaskEdit{
					TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: target.ID, Credential: reconciliationOwner},
					RequestID:  "edit-" + batch.RequestID, InputSHA256: digestCredential(target.ID + tasks[0].ID), ExpectedVersion: target.Version,
				},
				PrerequisiteID: tasks[0].ID, Enabled: true,
			}
			claim := storage.TaskClaimCommand{ProjectKey: key, TaskID: target.ID, Credential: credential, RequestID: "claim-" + batch.RequestID}
			editErr, claimErr := concurrentReconciliationChanges(func() error {
				_, err := writer.EditRuntimeTaskDependency(ctx, edit)
				return err
			}, func() error {
				_, err := reader.Claim(ctx, claim)
				return err
			})
			current, err := reader.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: target.ID, Credential: reconciliationOwner})
			if err != nil || current.Version != target.Version+1 {
				t.Fatalf("dependency race published an invalid task version: %+v (%v)", current, err)
			}
			if editErr == nil {
				editsFirst++
				assertClaimFault(t, claimErr, "DEPS_UNMET")
				if current.Status != "todo" || len(current.Dependencies) != 1 ||
					current.Dependencies[0].ID != tasks[0].ID || current.Dependencies[0].Satisfied {
					t.Fatalf("claim ignored the committed prerequisite: %+v", current)
				}
			} else {
				assertClaimFault(t, editErr, "VERSION_CONFLICT")
				if claimErr != nil || current.Status != "doing" || len(current.Dependencies) != 0 {
					t.Fatalf("stale edit changed the claimed task: %+v (%v)", current, claimErr)
				}
			}
		}
		t.Logf("six races: dependency edit committed first in %d, claim committed first in %d", editsFirst, 6-editsFirst)
	})

	t.Run("stale search projection falls back and catches up", func(t *testing.T) {
		ctx := t.Context()
		keys, err := storage.LoadContentKeys(os.Getenv("MANTIS_CONTENT_KEY_FILE"))
		if err != nil {
			t.Fatal(err)
		}
		writer.contentKeys, reader.contentKeys = keys, keys
		key := reconciliationProject(t, writer, "search-projection")
		observer := createReconciliationAgent(t, writer, key, "projection-observer")
		private := createReconciliationAgent(t, writer, key, "projection-private")
		retained := createReconciliationAgent(t, writer, key, "projection-peer")
		if _, err := writer.PutRuntimeMemory(ctx, key, private, storage.RuntimeMemoryWrite{
			MemoryRef: storage.MemoryRef{Project: key.Project, Scope: "agent", Owner: "projection-private", Key: "private/note"},
			Body:      "Current cedar private information", RequestID: "private-memory",
		}); err != nil {
			t.Fatal(err)
		}
		ref := storage.MemoryRef{Project: key.Project, Scope: "project", Key: "project/recovery"}
		oldWrite := storage.RuntimeMemoryWrite{MemoryRef: ref, Body: "Initial reef evidence", RequestID: "old-memory"}
		initial, err := writer.PutRuntimeMemory(ctx, key, reconciliationOwner, oldWrite)
		if err != nil || initial.Version != 1 {
			t.Fatalf("could not write old memory: %+v (%v)", initial, err)
		}
		filter := bson.D{{Key: "_id", Value: memoryKey(keyForProject(key), ref)}}
		head := writer.db.Collection(memoryHeadCollection)
		getProjection := func(store *Store) memorySearchProjection {
			t.Helper()
			var row struct {
				Search memorySearchProjection `bson:"search"`
			}
			if err := store.db.Collection(memoryHeadCollection).FindOne(ctx, filter).Decode(&row); err != nil {
				t.Fatal(err)
			}
			return row.Search
		}
		stale := getProjection(writer)
		latest, err := writer.PutRuntimeMemory(ctx, key, reconciliationOwner, storage.RuntimeMemoryWrite{
			MemoryRef: ref, Body: "Current cedar evidence", ExpectedVersion: &initial.Version, RequestID: "new-memory",
		})
		if err != nil || latest.Version != 2 {
			t.Fatalf("could not write current memory: %+v (%v)", latest, err)
		}
		original := getProjection(writer)
		if !stale.Complete || !original.Complete || stale.Version != 1 || original.Version != 2 || reflect.DeepEqual(stale.Terms, original.Terms) {
			t.Fatal("fixture projections do not distinguish the two revisions")
		}
		res, err := head.UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: bson.D{{Key: "search", Value: stale}}}})
		if err != nil || res.ModifiedCount != 1 {
			t.Fatalf("could not reproduce projection lag: %v", err)
		}
		search := func(store *Store, credential, term string) []storage.RuntimeMemoryRecord {
			t.Helper()
			var matches []storage.RuntimeMemoryRecord
			err := store.WalkRuntimeMemoryCatalog(ctx, key, credential,
				storage.MemoryCatalogFilter{SearchText: term, Limit: 10},
				func(row storage.RuntimeMemoryRecord) (bool, error) {
					matches = append(matches, row)
					return true, nil
				})
			if err != nil {
				t.Fatal(err)
			}
			return matches
		}
		assertCurrent := func(store *Store, credential string) {
			t.Helper()
			current := search(store, credential, "cedar")
			if len(current) != 1 || current[0].Key != ref.Key || current[0].Version != latest.Version ||
				current[0].Body != latest.Body || len(search(store, credential, "reef")) != 0 {
				t.Fatal("search failed to return only the authorized current revision")
			}
		}
		assertCurrent(reader, observer)
		if err := writer.RevokeRuntimeAgent(ctx, key.Tenant, reconciliationOwner, "projection-observer"); err != nil {
			t.Fatal(err)
		}
		visited := false
		err = reader.WalkRuntimeMemoryCatalog(ctx, key, observer, storage.MemoryCatalogFilter{SearchText: "cedar"},
			func(storage.RuntimeMemoryRecord) (bool, error) {
				visited = true
				return false, nil
			})
		assertClaimFault(t, err, "UNAUTHORIZED")
		if visited {
			t.Fatal("a stale projection returned data after the observer was revoked")
		}
		before, err := reader.SnapshotRuntimeProject(ctx, key, reconciliationOwner)
		if err != nil {
			t.Fatal(err)
		}
		rebuild, err := reader.RebuildRuntimeMemorySearch(ctx, key, reconciliationOwner)
		if err != nil || rebuild.Indexed != 1 || rebuild.Generation != before.Cursor ||
			!reflect.DeepEqual(getProjection(writer), original) {
			t.Fatalf("projection did not catch up to the current snapshot: %+v (%v)", rebuild, err)
		}
		assertCurrent(writer, retained)
		tail, err := writer.ReadRuntimeProjectEvents(ctx, key, reconciliationOwner, before.Cursor, true)
		if err != nil || len(tail.Items) != 0 || tail.Next != before.Cursor {
			t.Fatalf("rebuilding the projection changed the business event stream: %+v (%v)", tail, err)
		}
	})
}

func verifyMongoProjectEventBulkFallback(t *testing.T, writer, reader *Store) {
	t.Helper()
	ctx := t.Context()
	claim, snapshot := seedMongoProjectEventClaim(t, writer, "bulk-fallback")
	fallbackWriter := *writer
	fallbackWriter.enableProjectEventBulk()
	stop := enableReconciliationFault(t, &fallbackWriter, "bulkWrite", bson.D{{Key: "errorCode", Value: mongoCommandNotFound}})
	lease, err := fallbackWriter.Claim(ctx, claim)
	stop()
	if err != nil || lease == nil || lease.TaskID != claim.TaskID || fallbackWriter.bulkProjectEvents.Load() {
		t.Fatalf("legacy fallback did not commit the claim: %+v (%v)", lease, err)
	}
	replay, err := reader.Claim(ctx, claim)
	if err != nil || !reflect.DeepEqual(replay, lease) {
		t.Fatalf("fallback receipt differs across Hub connections: %+v (%v)", replay, err)
	}
	page, err := reader.ReadRuntimeProjectEvents(ctx, claim.ProjectKey, reconciliationOwner, snapshot.Cursor, true)
	if err != nil || len(page.Items) != 1 || page.Next != snapshot.Cursor+1 || page.Items[0].Kind != "task_claimed" || page.Items[0].TaskID != lease.TaskID {
		t.Fatalf("fallback published incomplete or repeated project events: %+v (%v)", page, err)
	}
}

func verifyMongoProjectEventBulkRollback(t *testing.T, writer, reader *Store) {
	t.Helper()
	ctx := t.Context()
	claim, before := seedMongoProjectEventClaim(t, writer, "bulk-partial-rollback")
	events := writer.db.Collection(eventCollection)
	occupied := eventID{Scope: keyForProject(claim.ProjectKey), Cursor: before.Cursor + 1}
	if _, err := events.InsertOne(ctx, eventDocument{ID: occupied, Value: storage.RuntimeProjectEvent{Cursor: occupied.Cursor, Kind: "fixture"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Claim(ctx, claim); err == nil {
		t.Fatal("an event ID conflict allowed the claim to commit")
	}
	snapshot, err := reader.SnapshotRuntimeProject(ctx, claim.ProjectKey, reconciliationOwner)
	if err != nil || snapshot.Cursor != before.Cursor || !reflect.DeepEqual(snapshot.Tasks, before.Tasks) {
		t.Fatalf("bulk write leaked the cursor or task before abort: %+v (%v)", snapshot, err)
	}
	if _, err := events.DeleteOne(ctx, bson.D{{Key: "_id", Value: occupied}}); err != nil {
		t.Fatal(err)
	}
	lease, err := reader.Claim(ctx, claim)
	if err != nil || lease == nil || lease.TaskID != claim.TaskID {
		t.Fatalf("the aborted transaction left a stale receipt: %+v (%v)", lease, err)
	}
	page, err := writer.ReadRuntimeProjectEvents(ctx, claim.ProjectKey, reconciliationOwner, before.Cursor, true)
	if err != nil || len(page.Items) != 1 || page.Next != occupied.Cursor || page.Items[0].Kind != "task_claimed" || page.Items[0].TaskID != lease.TaskID {
		t.Fatalf("retry did not publish the original event position: %+v (%v)", page, err)
	}
}

func verifyMongoClaimReceiptBulkRollback(t *testing.T, writer, peer *Store) {
	t.Helper()
	ctx := t.Context()
	claim, before := seedMongoProjectEventClaim(t, writer, "claim-bulk-receipt-rollback")
	if err := normalizeClaim(&claim); err != nil {
		t.Fatal(err)
	}
	args, err := json.Marshal(claim)
	if err != nil {
		t.Fatal(err)
	}
	receipts := writer.db.Collection(receiptCollection)
	fingerprint := digestCredential(string(args))
	const index = "claim_fixture_unique_fingerprint"
	_, err = receipts.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "fingerprint", Value: 1}},
		Options: options.Index().SetName(index).SetUnique(true).SetPartialFilterExpression(bson.D{{Key: "fingerprint", Value: fingerprint}})})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := receipts.Indexes().DropOne(ctx, index); err != nil {
			t.Error(err)
		}
	}()
	occupied := receiptID{Scope: keyForProject(claim.ProjectKey), Principal: "fixture", Kind: "claim-task", Request: "fixture-other"}
	if _, err := receipts.InsertOne(ctx, claimReceipt{ID: occupied, Fingerprint: fingerprint}); err != nil {
		t.Fatal(err)
	}
	if lease, err := writer.Claim(ctx, claim); err == nil || lease != nil {
		t.Fatal("a rejected receipt allowed the claim to commit")
	}
	after, err := peer.SnapshotRuntimeProject(ctx, claim.ProjectKey, reconciliationOwner)
	if err != nil || after.Cursor != before.Cursor || !reflect.DeepEqual(after.Tasks, before.Tasks) {
		t.Fatalf("claim receipt failure exposed a partial lease: %+v (%v)", after, err)
	}
	page, err := peer.ReadRuntimeProjectEvents(ctx, claim.ProjectKey, reconciliationOwner, before.Cursor, true)
	if err != nil || len(page.Items) != 0 || page.Next != before.Cursor {
		t.Fatalf("claim receipt failure left a partial event: %+v (%v)", page, err)
	}
	if _, err := receipts.DeleteOne(ctx, bson.D{{Key: "_id", Value: occupied}}); err != nil {
		t.Fatal(err)
	}
	first, err := peer.Claim(ctx, claim)
	if err != nil || first == nil || first.LeaseGeneration != 1 {
		t.Fatalf("retry after removing the receipt collision failed: %+v (%v)", first, err)
	}
	replay, err := writer.Claim(ctx, claim)
	if err != nil || !reflect.DeepEqual(replay, first) {
		t.Fatalf("peer could not replay the original claim: %+v (%v)", replay, err)
	}
	assertMongoWorkerEventDelta(t, peer, claim.ProjectKey, before.Cursor, 1)
}

func seedMongoProjectEventClaim(t *testing.T, store *Store, name string) (storage.TaskClaimCommand, storage.RuntimeProjectSnapshot) {
	t.Helper()
	ctx := t.Context()
	key := storage.ProjectKey{Tenant: name, Project: name}
	if err := store.BootstrapRuntimeOwner(ctx, key.Tenant, reconciliationOwner); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateRuntimeProject(ctx, key, reconciliationOwner, "done"); err != nil {
		t.Fatal(err)
	}
	credential := createReconciliationAgent(t, store, key, name+"-worker")
	batch := reconciliationBatch(key, name+"-seed", reconciliationOwner, "Task for event claim")
	fingerprintReconciliationBatch(t, &batch)
	tasks, err := store.CreateRuntimeTasks(ctx, batch)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("seed the claim target: %+v (%v)", tasks, err)
	}
	before, err := store.SnapshotRuntimeProject(ctx, key, reconciliationOwner)
	if err != nil {
		t.Fatal(err)
	}
	return storage.TaskClaimCommand{ProjectKey: key, TaskID: tasks[0].ID, Credential: credential, RequestID: name + "-claim"}, before
}

// verifyAutomaticRunnerReservationReconciliation checks the reservation against the peer's persisted task and outbox.
func verifyAutomaticRunnerReservationReconciliation(t *testing.T, writer, peer *Store) {
	t.Helper()
	ctx := t.Context()
	project := reconciliationProject(t, writer, "automatic-runner")
	createReconciliationAgent(t, writer, project, "scheduler")
	batch := reconciliationBatch(project, "automatic-tasks", reconciliationOwner, "Dispatch first", "Keep queued")
	fingerprintReconciliationBatch(t, &batch)
	tasks, err := writer.CreateRuntimeTasks(ctx, batch)
	if err != nil || len(tasks) != 2 {
		t.Fatalf("create two automatic Runner tasks: %+v (%v)", tasks, err)
	}
	binding, err := writer.PutRunnerBinding(ctx, project, reconciliationOwner, storage.DispatchBinding{
		Project: project.Project, BaseURL: "http://127.0.0.1:7412", PlatformProject: "workflows", WorkflowID: "build",
		RunnerID: "runner-one", Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.PutRunnerAutoPolicy(ctx, project, reconciliationOwner, storage.AutoDispatchPolicy{
		Project: project.Project, BindingID: binding.ID, AgentID: "scheduler", Enabled: true,
	}); err != nil {
		t.Fatal(err)
	}
	jobs, err := writer.AutomaticRunnerWork(ctx, project.Tenant, binding.BaseURL, "")
	if err != nil || len(jobs) != 1 || jobs[0].ProjectKey != project {
		t.Fatalf("discover the automatic Runner work: %+v (%v)", jobs, err)
	}
	before, err := peer.SnapshotRuntimeProject(ctx, project, reconciliationOwner)
	if err != nil {
		t.Fatal(err)
	}
	stop := enableReconciliationFault(t, writer, "commitTransaction", bson.D{
		{Key: "errorCode", Value: 50}, {Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}},
	})
	unknown, err := writer.ReserveAutomaticRunnerDispatch(ctx, jobs[0])
	stop()
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	if unknown.RequestID != "" {
		t.Fatal("a rejected commit returned an automatic reservation")
	}
	rolledBack, err := peer.SnapshotRuntimeProject(ctx, project, reconciliationOwner)
	if err != nil || !reflect.DeepEqual(rolledBack, before) {
		t.Fatalf("a rejected automatic reservation modified the project: %+v (%v)", rolledBack, err)
	}
	monitored, verifySnapshot := monitorRunnerReceiptRecovery(t, writer, "automatic reservation", func() {})
	recovered, err := monitored.ReserveAutomaticRunnerDispatch(ctx, jobs[0])
	verifySnapshot()
	if err != nil || recovered.RequestID == "" || recovered.ProjectKey != project {
		t.Fatalf("committed automatic Runner reservation was not recovered: %+v (%v)", recovered, err)
	}
	row, err := peer.readRunnerDispatch(ctx, runnerRefID(recovered))
	if err != nil || !row.Value.Automatic || row.Value.TaskID != tasks[0].ID || row.Agent != jobs[0].AgentID ||
		row.AutoPolicyVersion != jobs[0].PolicyVersion || row.Work == nil || row.Value.Target == nil || *row.Value.Target != binding {
		t.Fatalf("peer did not see the original automatic reservation and outbox: %+v (%v)", row.Value, err)
	}
	duplicate, err := peer.ReserveAutomaticRunnerDispatch(ctx, jobs[0])
	if err != nil || duplicate.RequestID != "" {
		t.Fatalf("another scheduler acquired a second task: %+v (%v)", duplicate, err)
	}
	work, err := peer.ClaimRunnerDispatch(ctx, binding.BaseURL, recovered)
	if err != nil || work.ClaimID == "" || !work.CanAdvance || work.Dispatch.Key != row.Value.Key {
		t.Fatalf("peer did not acquire the original outbox: %+v (%v)", work, err)
	}
	t.Log("MongoDB recovered the original automatic Runner reservation after losing the commit reply")
}

func verifyRunnerTerminalReconciliation(t *testing.T, writer, peer *Store) {
	t.Helper()
	// given
	ctx := t.Context()
	project := reconciliationProject(t, writer, "runner-terminal")
	credential := createReconciliationAgent(t, writer, project, "runner")
	batch := reconciliationBatch(project, "runner-task", reconciliationOwner, "Verify Runner reconciliation")
	fingerprintReconciliationBatch(t, &batch)
	tasks, err := writer.CreateRuntimeTasks(ctx, batch)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("create Runner task: %+v (%v)", tasks, err)
	}
	binding, err := writer.PutRunnerBinding(ctx, project, reconciliationOwner, storage.DispatchBinding{
		Project: project.Project, BaseURL: "http://127.0.0.1:7412", PlatformProject: "workflows", WorkflowID: "build",
		RunnerID: "runner-one", Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	ref := storage.RunnerDispatchRef{ProjectKey: project, RequestID: "original-attempt"}
	reserved, err := writer.ReserveRunnerDispatch(ctx, storage.RunnerDispatchReservation{
		TaskClaimCommand: storage.TaskClaimCommand{ProjectKey: project, RequestID: ref.RequestID, TaskID: tasks[0].ID, Credential: credential},
		BaseURL:          binding.BaseURL, PlatformProject: binding.PlatformProject, WorkflowID: binding.WorkflowID,
		BindingID: binding.ID, BindingVersion: binding.Version,
	})
	if err != nil || reserved == nil {
		t.Fatalf("reserve Runner work: %v", err)
	}
	work := verifyRunnerOutboxReconciliation(t, writer, peer, binding.BaseURL, ref)
	initial, err := peer.SnapshotRuntimeProject(ctx, project, reconciliationOwner)
	if err != nil {
		t.Fatal(err)
	}
	verifyRunnerProgressReconciliation(t, writer, peer, ref, work, reserved.Key)
	observe := storage.RunnerObservation{RunID: "run-a", Status: "succeeded", Evidence: "Original artifact"}

	// when the commit is rejected before publication
	stop := enableReconciliationFault(t, writer, "commitTransaction", bson.D{
		{Key: "errorCode", Value: 50}, {Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}},
	})
	_, err = writer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, observe)
	stop()
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	pending, err := peer.SnapshotRuntimeProject(ctx, project, reconciliationOwner)
	if err != nil || pending.Cursor != initial.Cursor || len(pending.Tasks) != 1 || pending.Tasks[0].Status != "doing" {
		t.Fatalf("the rejected commit changed the task or cursor: %+v (%v)", pending, err)
	}

	// when the server commits but returns a write concern error
	monitored, verifySnapshot := monitorRunnerReceiptRecovery(t, writer, "terminal observation", func() {})
	settled, err := monitored.ObserveRunnerDispatch(ctx, ref, work.ClaimID, observe)
	verifySnapshot()
	if err != nil || settled.RunID != observe.RunID || settled.Status != observe.Status || settled.Key != reserved.Key {
		t.Fatalf("Runner terminal reply was not recovered: %+v (%v)", settled, err)
	}

	// then
	changed := observe
	changed.Evidence = "Different artifact for the same run"
	t.Run("committed terminal observation survives a peer write lock", func(t *testing.T) {
		unlock := lockMongoReceiptMutation(t, writer, func(tx context.Context) error {
			if err := writer.admitTenantWrite(tx, tenantWriteLane(keyForProject(project))); err != nil {
				return err
			}
			_, err := writer.loadLeaseProject(tx, project, false)
			return err
		})
		defer unlock()
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		replay, err := peer.ObserveRunnerDispatch(limited, ref, work.ClaimID, observe)
		if err != nil || !reflect.DeepEqual(replay, settled) {
			t.Fatalf("terminal observation replay under peer lock: %+v (%v)", replay, err)
		}
		_, err = peer.ObserveRunnerDispatch(limited, ref, work.ClaimID, changed)
		assertClaimFault(t, err, "CONFLICT")
	})
	_, err = peer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, changed)
	assertClaimFault(t, err, "CONFLICT")
	replay, err := peer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, observe)
	if err != nil || !reflect.DeepEqual(replay, settled) {
		t.Fatalf("peer did not recover the original Runner outcome: %+v (%v)", replay, err)
	}
	current, err := peer.SnapshotRuntimeProject(ctx, project, reconciliationOwner)
	if err != nil || current.Cursor != initial.Cursor+1 || len(current.Tasks) != 1 || current.Tasks[0].Status != "review" {
		t.Fatalf("expected one published review event on the original task: %+v (%v)", current, err)
	}
	row, err := peer.readRunnerDispatch(ctx, runnerRefID(ref))
	if err != nil || row.Work != nil || row.Evidence != observe.Evidence {
		t.Fatalf("the original evidence and outbox settlement were not visible: %+v (%v)", row.Work, err)
	}
}

// verifyRunnerOutboxReconciliation uses the real primary to distinguish a rolled back lease change from a lost reply.
func verifyRunnerOutboxReconciliation(t *testing.T, writer, peer *Store, platform string, ref storage.RunnerDispatchRef) storage.RunnerDispatchWork {
	t.Helper()
	ctx := t.Context()
	t.Run("cancelled claim reply leaves work available to the peer", func(t *testing.T) {
		claimCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		monitored, stop := monitorCommitReplyLoss(t, writer, 0, nil, cancel)
		work, err := monitored.ClaimRunnerDispatch(claimCtx, platform, ref)
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		if work.ClaimID != "" || work.CanAdvance {
			t.Fatal("the cancelled worker received an unconfirmed claim")
		}
		takeover, err := peer.ClaimRunnerDispatch(t.Context(), platform, ref)
		if err != nil || takeover.ClaimID == "" || !takeover.CanAdvance {
			t.Fatalf("the peer could not take over the cancelled claim before expiry: %+v (%v)", takeover, err)
		}
		if err := peer.ReleaseRunnerDispatch(t.Context(), ref, takeover.ClaimID); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("cancelled snapshot read leaves work available to the peer", func(t *testing.T) {
		claimCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		committed, interrupted := false, false
		monitored, stop := monitorCommitReplyLoss(t, writer, 0, func(_ context.Context, command *event.CommandStartedEvent) {
			if !committed || interrupted || command.CommandName != "find" {
				return
			}
			level, _ := command.Command.Lookup("readConcern", "level").StringValueOK()
			if level == "snapshot" {
				interrupted = true
				cancel()
			}
		}, func() { committed = true })
		work, err := monitored.ClaimRunnerDispatch(claimCtx, platform, ref)
		stop()
		if !interrupted {
			t.Fatal("did not interrupt the snapshot read after the committed claim")
		}
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		if work.ClaimID != "" || work.CanAdvance {
			t.Fatal("the cancelled snapshot returned an unconfirmed claim")
		}
		takeover, err := peer.ClaimRunnerDispatch(t.Context(), platform, ref)
		if err != nil || takeover.ClaimID == "" || !takeover.CanAdvance {
			t.Fatalf("the peer could not take over after the snapshot was cancelled: %+v (%v)", takeover, err)
		}
		if err := peer.ReleaseRunnerDispatch(t.Context(), ref, takeover.ClaimID); err != nil {
			t.Fatal(err)
		}
	})

	rejected := bson.D{{Key: "errorCode", Value: 50}, {Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	lostReply := bson.D{
		{Key: "writeConcernError", Value: bson.D{{Key: "code", Value: 50}, {Key: "errmsg", Value: "fixture lost the Runner outbox result"}}},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}},
	}
	stop := enableReconciliationFault(t, writer, "commitTransaction", rejected)
	unknown, err := writer.ClaimRunnerDispatch(ctx, platform, ref)
	stop()
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	if unknown.ClaimID != "" || unknown.CanAdvance {
		t.Fatal("rejected commit returned an unconfirmed outbox claim")
	}
	var unlockProject func()
	monitored, checkCommit := monitorRunnerReceiptRecovery(t, writer, "outbox claim", func() {
		unlockProject = lockMongoReceiptMutation(t, peer, func(tx context.Context) error {
			_, err := peer.loadLeaseProject(tx, ref.ProjectKey, false)
			return err
		})
	})
	claimCtx, cancel := context.WithTimeout(ctx, time.Second)
	work, err := monitored.ClaimRunnerDispatch(claimCtx, platform, ref)
	cancel()
	checkCommit()
	if unlockProject == nil {
		t.Fatal("the peer never acquired the project write fence after the claim commit")
	}
	unlockProject()
	if err != nil || work.ClaimID == "" || !work.CanAdvance {
		t.Fatalf("committed Runner outbox claim was not recovered while the peer held the project write fence: %+v (%v)", work, err)
	}
	busy, err := peer.ClaimRunnerDispatch(ctx, platform, ref)
	if err != nil || busy.ClaimID != "" || !busy.Dispatch.Reconciling {
		t.Fatalf("peer could claim the recovered lease: %+v (%v)", busy, err)
	}
	stop = enableReconciliationFault(t, writer, "commitTransaction", rejected)
	err = writer.ReleaseRunnerDispatch(ctx, ref, work.ClaimID)
	stop()
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	monitored, checkCommit = monitorRunnerReceiptRecovery(t, writer, "outbox release", func() {})
	err = monitored.ReleaseRunnerDispatch(ctx, ref, work.ClaimID)
	checkCommit()
	if err != nil {
		t.Fatalf("committed Runner outbox release was not recovered: %v", err)
	}
	replacement, err := peer.ClaimRunnerDispatch(ctx, platform, ref)
	if err != nil || replacement.ClaimID == "" || replacement.ClaimID == work.ClaimID || replacement.Dispatch.Key != work.Dispatch.Key {
		t.Fatalf("peer did not inherit the original dispatch after release: %+v (%v)", replacement, err)
	}
	stop = enableReconciliationFault(t, writer, "commitTransaction", lostReply)
	err = writer.ReleaseRunnerDispatch(ctx, ref, work.ClaimID)
	stop()
	if err != nil {
		t.Fatalf("releasing a superseded claim did not reconcile: %v", err)
	}
	allowed, err := peer.MayStartRunnerDispatch(ctx, platform, ref, replacement.ClaimID)
	if err != nil || !allowed {
		t.Fatalf("release reconciliation disturbed the newer claim: %v", err)
	}
	t.Log("MongoDB recovered a committed Runner outbox claim and confirmed release without replacing a peer's lease")
	return replacement
}

func monitorRunnerReceiptRecovery(t *testing.T, store *Store, operation string, afterCommit func()) (*Store, func()) {
	t.Helper()
	commits := 0
	reads := 0
	store, stop := monitorCommitReplyLoss(t, store, 0, func(_ context.Context, command *event.CommandStartedEvent) {
		if command.CommandName == "commitTransaction" {
			commits++
			return
		}
		if commits == 0 || command.CommandName == "abortTransaction" || command.CommandName == "endSessions" {
			return
		}
		level, _ := command.Command.Lookup("readConcern", "level").StringValueOK()
		if command.CommandName != "find" || level != "snapshot" || command.Command.Lookup("autocommit").Type != 0 {
			t.Errorf("%s recovery must use a majority-committed snapshot, got %s", operation, command.CommandName)
			return
		}
		reads++
	}, afterCommit)
	return store, func() {
		t.Helper()
		stop()
		if commits != 1 {
			t.Errorf("%s recovery must only commit the original write, got %d commit commands", operation, commits)
		}
		if reads == 0 {
			t.Errorf("%s recovery did not read a majority-committed snapshot", operation)
		}
	}
}

func verifyRunnerProgressReconciliation(t *testing.T, writer, peer *Store, ref storage.RunnerDispatchRef,
	work storage.RunnerDispatchWork, dispatchKey string,
) {
	t.Helper()
	ctx := t.Context()
	unresolved := storage.RunnerObservation{Status: "unresolved"}
	stop := enableReconciliationFault(t, writer, "commitTransaction", bson.D{
		{Key: "errorCode", Value: 50}, {Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}},
	})
	unknown, err := writer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, unresolved)
	stop()
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	row, err := peer.readRunnerDispatch(ctx, runnerRefID(ref))
	if err != nil || unknown.TaskID != "" || row.Value.Status != work.Dispatch.Status {
		t.Fatalf("the rejected progress commit exposed an unconfirmed observation: %+v, %s (%v)", unknown, row.Value.Status, err)
	}
	lostProgress := bson.D{
		{Key: "writeConcernError", Value: bson.D{{Key: "code", Value: 50}, {Key: "errmsg", Value: "fixture lost the Runner progress result"}}},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}},
	}
	for _, observed := range []storage.RunnerObservation{unresolved, {Status: "running", RunID: "run-a"}} {
		monitored, verifySnapshot := monitorRunnerReceiptRecovery(t, writer, "progress observation", func() {})
		result, err := monitored.ObserveRunnerDispatch(ctx, ref, work.ClaimID, observed)
		verifySnapshot()
		if err != nil || result.Status != observed.Status || result.RunID != observed.RunID || result.Key != dispatchKey {
			t.Fatalf("Runner progress reply was not recovered: %+v (%v)", result, err)
		}
		published, err := peer.readRunnerDispatch(ctx, runnerRefID(ref))
		if err != nil || published.Value.Status != observed.Status || published.Value.RunID != observed.RunID || published.Work == nil {
			t.Fatalf("peer did not find the progress and outbox together: %s, %s (%v)", published.Value.Status, published.Value.RunID, err)
		}
	}

	config, err := mongoClientOptions(os.Getenv("MANTIS_MONGODB_TEST_URI"))
	if err != nil {
		t.Fatal(err)
	}
	running := storage.RunnerObservation{Status: "running", RunID: "run-a"}
	var later storage.Dispatch
	var laterErr error
	config.SetMonitor(&event.CommandMonitor{Succeeded: func(_ context.Context, command *event.CommandSucceededEvent) {
		if command.CommandName == "commitTransaction" && command.Reply.Lookup("writeConcernError").Type != 0 {
			later, laterErr = peer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, running)
		}
	}})
	client, err := mongo.Connect(config)
	if err != nil {
		t.Fatal(err)
	}
	defer disconnectMongo(ctx, client)
	monitored := Store{db: client.Database(writer.db.Name(), options.Database().
		SetReadConcern(readconcern.Majority()).SetWriteConcern(writeconcern.Majority())), writeAdmission: true}
	stop = enableReconciliationFault(t, writer, "commitTransaction", lostProgress)
	unknown, err = monitored.ObserveRunnerDispatch(ctx, ref, work.ClaimID, running)
	stop()
	if laterErr != nil || later.Status != running.Status || later.RunID != running.RunID {
		t.Fatalf("the peer did not publish the later identical observation: %+v (%v)", later, laterErr)
	}
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	if unknown.TaskID != "" {
		t.Fatal("the later identical poll was mistaken for the original commit")
	}
	t.Log("MongoDB recovered unresolved and running Runner progress and kept a superseded identical poll unknown")
}

func createReconciliationAgent(t *testing.T, store *Store, key storage.ProjectKey, id string) string {
	t.Helper()
	credential := "mongodb-reconciliation-fixture-agent-" + id
	if _, _, err := store.CreateRuntimeAgent(t.Context(), storage.RuntimeAgentDraft{
		ProjectKey: key, ID: id, Name: id, Scope: "write", OwnerCredential: reconciliationOwner, Credential: credential,
	}); err != nil {
		t.Fatal(err)
	}
	return credential
}

func concurrentReconciliationChanges(first, second func() error) (error, error) {
	start := make(chan struct{})
	left, right := make(chan error, 1), make(chan error, 1)
	go func() {
		<-start
		left <- first()
	}()
	go func() {
		<-start
		right <- second()
	}()
	close(start)
	return <-left, <-right
}

func verifyMongoWritebackReconciliation(t *testing.T, writer, peer *Store) {
	t.Helper()
	ctx := t.Context()
	project := storage.ProjectKey{Tenant: "writeback-reconciliation", Project: "writeback-proof"}
	if err := writer.BootstrapRuntimeOwner(ctx, project.Tenant, reconciliationOwner); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.CreateRuntimeProject(ctx, project, reconciliationOwner, "done"); err != nil {
		t.Fatal(err)
	}
	worker := createReconciliationAgent(t, writer, project, "author")
	binding, err := writer.LinkRuntimeRepository(ctx, project, reconciliationOwner, storage.RuntimeRepository{
		ID: "repo-1", Project: project.Project, Remote: "github.com/example/sample", OpenSpecRoot: "openspec",
	})
	if err != nil {
		t.Fatal(err)
	}
	const checklist = "# Checklist\n- [ ] 1.1 Verify a writeback proof\n"
	parsed, err := openspecfile.Parse([]byte(checklist), false)
	if err != nil || len(parsed) != 1 {
		t.Fatalf("invalid checklist fixture: %v", err)
	}
	imported, err := writer.ImportRuntimePlan(ctx, storage.RuntimePlanImport{ProjectKey: project, Credential: reconciliationOwner,
		Change: "finish", RepositoryID: binding.ID, Digest: digestCredential(checklist), Entries: []codec.Entry{parsed[0].Entry}})
	if err != nil || len(imported) != 1 {
		t.Fatalf("could not import an OpenSpec task: %v", err)
	}
	lease, err := writer.Claim(ctx, storage.TaskClaimCommand{ProjectKey: project, TaskID: imported[0].ID, RequestID: "claim", Credential: worker})
	if err != nil || lease == nil {
		t.Fatalf("could not claim the imported task: %v", err)
	}
	access := storage.TaskAccess{ProjectKey: project, TaskID: lease.TaskID, Credential: worker}
	if _, err := writer.Handoff(ctx, storage.TaskHandoff{ActiveTaskLease: storage.ActiveTaskLease{TaskAccess: access,
		ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration}, ToStatus: "review", Note: "Ready", RequestID: "submit"}); err != nil {
		t.Fatal(err)
	}
	access.Credential = reconciliationOwner
	if _, err := peer.Review(ctx, storage.TaskReview{TaskAccess: access, Verdict: "approve", Revision: lease.LeaseGeneration, RequestID: "review"}); err != nil {
		t.Fatal(err)
	}
	writeback := storage.TaskWritebackAccess{ProjectKey: project, Change: "finish", Credential: reconciliationOwner}
	pending, err := peer.PendingWriteback(ctx, writeback)
	if err != nil || len(pending) != 1 || pending[0].Source == nil {
		t.Fatalf("expected one pending checklist record: %+v (%v)", pending, err)
	}
	confirm := storage.TaskWritebackReport{TaskWritebackAccess: writeback, ConfirmationID: "confirm-file", Outcome: "confirmed",
		FileSHA256: digestCredential(strings.Replace(checklist, "[ ]", "[x]", 1)), Tasks: pending,
		RepositoryID: binding.ID, Path: pending[0].Source.Path}
	conflict := confirm
	conflict.ConfirmationID, conflict.Outcome, conflict.FileSHA256 = "file-conflict", "conflict", digestCredential("edited file")
	conflict.Mismatches = []storage.TaskWritebackMismatch{{TaskID: lease.TaskID, Reason: "missing"}}
	lostReply := bson.D{{Key: "writeConcernError", Value: bson.D{{Key: "code", Value: 50}, {Key: "errmsg", Value: "fixture lost writeback commit reply"}}},
		{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
	stop := enableReconciliationFault(t, writer, "commitTransaction", lostReply)
	originalConflict, err := writer.RecordWriteback(ctx, conflict)
	stop()
	if err != nil || originalConflict.Outcome != "conflict" || originalConflict.Acknowledged != 1 {
		t.Fatalf("expected original conflict after MongoDB commit reply loss: %+v (%v)", originalConflict, err)
	}
	stop = enableReconciliationFault(t, writer, "commitTransaction", bson.D{
		{Key: "errorCode", Value: 50}, {Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}},
	})
	unknown, err := writer.RecordWriteback(ctx, confirm)
	stop()
	assertClaimFault(t, err, "COMMIT_UNKNOWN")
	if items, err := peer.PendingWriteback(ctx, writeback); err != nil || len(items) != 1 || unknown.Acknowledged != 0 {
		t.Fatalf("rejected confirmation consumed pending work: %+v (%v)", items, err)
	}
	stop = enableReconciliationFault(t, writer, "commitTransaction", lostReply)
	originalConfirmation, err := writer.RecordWriteback(ctx, confirm)
	stop()
	if err != nil || originalConfirmation.Outcome != "confirmed" || originalConfirmation.Acknowledged != 1 {
		t.Fatalf("expected original confirmation after MongoDB commit reply loss: %+v (%v)", originalConfirmation, err)
	}
	if items, err := peer.PendingWriteback(ctx, writeback); err != nil || len(items) != 0 {
		t.Fatalf("confirmed checklist items remained pending: %+v (%v)", items, err)
	}
	t.Run("committed writeback receipts survive a peer write lock", func(t *testing.T) {
		// given
		unlock := lockMongoReceiptMutation(t, writer, func(tx context.Context) error {
			if err := writer.admitTenantWrite(tx, tenantWriteLane(keyForProject(project))); err != nil {
				return err
			}
			_, err := writer.loadLeaseProject(tx, project, false)
			return err
		})
		defer unlock()

		// when an Owner replays each recorded outcome or changes the original request
		for _, test := range []struct {
			in   storage.TaskWritebackReport
			want storage.TaskWritebackReceipt
		}{{conflict, originalConflict}, {confirm, originalConfirmation}} {
			limited, cancel := context.WithTimeout(ctx, time.Second)
			got, err := peer.RecordWriteback(limited, test.in)
			cancel()
			if err != nil || got != test.want {
				t.Errorf("%s writeback replay under peer lock: %+v (%v)", test.in.Outcome, got, err)
			}
			limited, cancel = context.WithTimeout(ctx, time.Second)
			record, err := peer.ReadWritebackReceipt(limited, writeback, test.in.ConfirmationID)
			cancel()
			if err != nil || record.Receipt != test.want || record.Report.Credential != "" {
				t.Errorf("%s writeback lookup under peer lock: %+v (%v)", test.in.Outcome, record.Receipt, err)
			}
		}
		limited, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		changed := confirm
		changed.FileSHA256 = digestCredential("changed file while locked")
		_, err := peer.RecordWriteback(limited, changed)
		assertClaimFault(t, err, "CONFLICT")
		changed = confirm
		changed.Credential = worker
		_, err = peer.RecordWriteback(limited, changed)
		assertClaimFault(t, err, "FORBIDDEN")

		// then a new report still requires the write fences
		missing := confirm
		missing.ConfirmationID = "new-while-locked"
		_, err = peer.RecordWriteback(limited, missing)
		assertClaimFault(t, err, "STORAGE_UNAVAILABLE")
	})
	for _, in := range []storage.TaskWritebackReport{confirm, conflict} {
		replayed, err := peer.RecordWriteback(ctx, in)
		if err != nil || replayed.Outcome != in.Outcome || replayed.FileSHA256 != in.FileSHA256 {
			t.Fatalf("peer did not recover the original report: %+v (%v)", replayed, err)
		}
	}
	confirm.FileSHA256 = digestCredential("another file")
	_, err = peer.RecordWriteback(ctx, confirm)
	assertClaimFault(t, err, "CONFLICT")
	readAsWorker := writeback
	readAsWorker.Credential = worker
	_, err = peer.ReadWritebackReceipt(ctx, readAsWorker, confirm.ConfirmationID)
	assertClaimFault(t, err, "FORBIDDEN")
	page, err := peer.ReadRuntimeProjectEvents(ctx, project, reconciliationOwner, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	var synced, mismatched int
	for _, entry := range page.Items {
		if entry.TaskID != lease.TaskID {
			continue
		}
		switch entry.Kind {
		case "spec_synced":
			synced++
		case "spec_sync_conflict":
			mismatched++
		}
	}
	if synced != 1 || mismatched != 1 {
		t.Fatalf("expected one event for each committed proof: confirmed=%d conflict=%d", synced, mismatched)
	}
	t.Log("MongoDB recovered original writeback proofs after majority commit, preserved rejected outbox work and replayed two events once")

	if _, err := peer.BeginTenantWriteFreeze(ctx, project.Tenant, reconciliationOwner, "freeze-writeback", 1); err != nil {
		t.Fatal(err)
	}
	confirm.FileSHA256 = originalConfirmation.FileSHA256
	laneID := tenantWriteLane(keyForProject(project))
	laneBefore, found, err := peer.readTenantWriteLane(ctx, laneID)
	if err != nil || !found || laneBefore.Phase != tenantWriteFrozen {
		t.Fatalf("writeback fixture did not freeze: %+v (%v)", laneBefore, err)
	}
	projectFilter := bson.D{{Key: "_id", Value: keyForProject(project)}}
	projectBefore, err := peer.db.Collection(projectCollection).FindOne(ctx, projectFilter).Raw()
	if err != nil {
		t.Fatal(err)
	}

	for _, in := range []storage.TaskWritebackReport{confirm, conflict} {
		replayed, err := peer.RecordWriteback(ctx, in)
		original := originalConfirmation
		if in.Outcome == "conflict" {
			original = originalConflict
		}
		if err != nil || replayed != original {
			t.Fatalf("frozen MongoDB did not replay its original %s receipt: %+v (%v)", in.Outcome, replayed, err)
		}
		record, err := peer.ReadWritebackReceipt(ctx, writeback, in.ConfirmationID)
		if err != nil || record.Receipt != original || record.Report.Credential != "" {
			t.Fatalf("frozen MongoDB did not return its original %s receipt: %+v (%v)", in.Outcome, record.Receipt, err)
		}
	}
	changed := confirm
	changed.FileSHA256 = digestCredential("different file after freeze")
	_, err = peer.RecordWriteback(ctx, changed)
	assertClaimFault(t, err, "CONFLICT")
	changed.ConfirmationID = "missing-receipt"
	_, err = peer.RecordWriteback(ctx, changed)
	assertClaimFault(t, err, "STORAGE_FROZEN")
	changed = confirm
	changed.Credential = worker
	_, err = peer.RecordWriteback(ctx, changed)
	assertClaimFault(t, err, "FORBIDDEN")

	laneAfter, _, err := writer.readTenantWriteLane(ctx, laneID)
	if err != nil || laneAfter != laneBefore {
		t.Fatalf("readback rewrote the frozen admission lane: %+v (%v)", laneAfter, err)
	}
	projectAfter, err := writer.db.Collection(projectCollection).FindOne(ctx, projectFilter).Raw()
	if err != nil || !reflect.DeepEqual(projectAfter, projectBefore) {
		t.Fatalf("readback rewrote the frozen project document: %v", err)
	}
	t.Log("Frozen MongoDB replayed confirmed and conflict receipts without advancing the project or write admission")
}

func reconciliationProject(t *testing.T, store *Store, project string) storage.ProjectKey {
	t.Helper()
	key := storage.ProjectKey{Tenant: "reconciliation", Project: project}
	if _, err := store.CreateRuntimeProject(t.Context(), key, reconciliationOwner, "done"); err != nil {
		t.Fatal(err)
	}
	return key
}

func reconciliationBatch(key storage.ProjectKey, request, credential string, titles ...string) storage.RuntimeTaskBatch {
	drafts := make([]storage.RuntimeTaskDraft, len(titles))
	for i, title := range titles {
		drafts[i] = storage.RuntimeTaskDraft{Ref: string(rune('a' + i)), Title: title}
	}
	return storage.RuntimeTaskBatch{
		TaskAccess: storage.TaskAccess{ProjectKey: key, Credential: credential}, RequestID: request, Drafts: drafts,
	}
}

func fingerprintReconciliationBatch(t *testing.T, batch *storage.RuntimeTaskBatch) {
	t.Helper()
	raw, err := json.Marshal(batch.Drafts)
	if err != nil {
		t.Fatal(err)
	}
	batch.InputSHA256 = digestCredential(string(raw))
}

func enableReconciliationFault(t *testing.T, store *Store, target string, settings bson.D) func() {
	t.Helper()
	data := append(bson.D{{Key: "failCommands", Value: bson.A{target}}, {Key: "appName", Value: "mantis-hub"}}, settings...)
	command := bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: bson.D{{Key: "times", Value: 1}}},
		{Key: "data", Value: data}}
	admin := store.db.Client().Database("admin")
	var start struct{ Count int64 }
	if err := admin.RunCommand(t.Context(), command).Decode(&start); err != nil {
		t.Fatal(err)
	}
	stopped := false
	stop := func() {
		t.Helper()
		if stopped {
			return
		}
		stopped = true
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var end struct{ Count int64 }
		err := admin.RunCommand(ctx,
			bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}).Decode(&end)
		if err != nil || end.Count != start.Count+1 {
			t.Errorf("expected one %s fault injection, got %d (%v)", target, end.Count-start.Count, err)
		}
	}
	t.Cleanup(stop)
	return stop
}

func verifyMongoQuietHeartbeatAdmission(t *testing.T, writer, reader *Store) {
	t.Helper()
	ctx := t.Context()
	lease := mongoWorkerWriteLease(t, writer, "quiet-heartbeat")
	project := keyForProject(lease.ProjectKey)
	input := storage.TaskHeartbeat{ActiveTaskLease: lease, Machine: "quiet-fixture"}

	// Hold actual write locks on the project lane and row from a different connection.
	session, err := writer.db.Client().StartSession()
	if err != nil {
		t.Fatal(err)
	}
	defer session.EndSession(ctx)
	if err := session.StartTransaction(snapshotTransaction()); err != nil {
		t.Fatal(err)
	}
	tx := mongo.NewSessionContext(ctx, session)
	if err := writer.admitTenantWrite(tx, tenantWriteLane(project)); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.loadLeaseProject(tx, lease.ProjectKey, false); err != nil {
		t.Fatal(err)
	}

	limited, cancel := context.WithTimeout(ctx, 3*time.Second)
	out, err := reader.Heartbeat(limited, input)
	cancel()
	if err != nil || out == nil || out.LeaseGeneration != lease.LeaseGeneration {
		t.Fatalf("independent heartbeat could not commit while the project was locked: %v", err)
	}
	if err := session.AbortTransaction(tx); err != nil {
		t.Fatal(err)
	}
	task, err := writer.ReadRuntimeTask(ctx, storage.TaskAccess{
		ProjectKey: lease.ProjectKey, TaskID: lease.TaskID, Credential: reconciliationOwner,
	})
	if err != nil || task.LeaseUntil == nil || !task.LeaseUntil.Equal(out.LeaseUntil) || len(task.Notes) != 0 {
		t.Fatalf("peer did not observe the quiet renewal without a progress note: %v", err)
	}

	_, err = writer.BeginTenantWriteFreeze(ctx, lease.Tenant, reconciliationOwner, "quiet-heartbeat-freeze", 1)
	assertClaimFault(t, err, "CONFLICT")
	if _, err := reader.Heartbeat(ctx, input); err != nil {
		t.Fatalf("refused freeze left the heartbeat lane fenced: %v", err)
	}
	if _, err := reader.Handoff(ctx, storage.TaskHandoff{ActiveTaskLease: lease, ToStatus: "todo",
		Note: "Release before freezing the fixture", RequestID: "quiet-heartbeat-release"}); err != nil {
		t.Fatal(err)
	}
	_, err = reader.Heartbeat(ctx, input)
	assertClaimFault(t, err, "LEASE_LOST")
	frozen, err := writer.BeginTenantWriteFreeze(ctx, lease.Tenant, reconciliationOwner, "quiet-heartbeat-freeze", 1)
	if err != nil {
		t.Fatal(err)
	}
	_, err = reader.Heartbeat(ctx, input)
	assertClaimFault(t, err, "STORAGE_FROZEN")
	if _, err := writer.CancelTenantWriteFreeze(ctx, lease.Tenant, reconciliationOwner, frozen.Operation, frozen.Epoch); err != nil {
		t.Fatal(err)
	}
}

func verifyMongoLeaseCredentialExpiry(t *testing.T, uri string, writer *Store) {
	t.Helper()
	ctx := t.Context()
	key, rows, worker := mongoWorkerWriteFixture(t, writer, "fenced-expiry")
	config, err := mongoClientOptions(uri)
	if err != nil {
		t.Fatal(err)
	}
	var expiry time.Time
	checkedProject := false
	config.SetMonitor(&event.CommandMonitor{Started: func(ctx context.Context, cmd *event.CommandStartedEvent) {
		collection, _ := cmd.Command.Lookup("findAndModify").StringValueOK()
		if collection == projectCollection {
			checkedProject = true
			timer := time.NewTimer(time.Until(expiry) + 10*time.Millisecond)
			defer timer.Stop()
			select {
			case <-ctx.Done():
			case <-timer.C:
			}
		}
	}})
	client, err := mongo.Connect(config)
	if err != nil {
		t.Fatal(err)
	}
	defer disconnectMongo(ctx, client)
	reader := Store{db: client.Database(writer.db.Name()), writeAdmission: true}
	expiry = time.Now().UTC().Add(2 * time.Second)
	id := credentialID{Tenant: key.Tenant, Digest: digestCredential(worker)}
	if _, err := writer.db.Collection(credentialCollection).UpdateByID(ctx, id,
		authorityTimeUpdate("expires_at", expiryBeforeMillisField, expiry, nil)); err != nil {
		t.Fatal(err)
	}

	claim, err := reader.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: rows[0].ID, Credential: worker})
	assertClaimFault(t, err, "UNAUTHORIZED")
	if !checkedProject || claim != nil {
		t.Fatal("test did not exercise credential expiry between the credential fence and project clock")
	}
	task, err := writer.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: rows[0].ID, Credential: reconciliationOwner})
	if err != nil || task.Status != "todo" || task.Generation != 0 {
		t.Fatalf("an expired credential changed the task lease: %v", err)
	}
}
