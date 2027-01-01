def count: type == "number" and . >= 0 and floor == .;
def families: ["heartbeat","dispatch_fence","worker_claim","queue_fence",
               "admission_fence_unresolved","status_revoke","mutable_runner","unclassified"];
def findings: ["no_majority_confirmed_contender","snapshot_interval_unresolved",
               "unclassified_durable_contender","single_observed_durable_contender","overlapping_durable_contenders",
               "dispatch_role_unresolved"];

select(.format == "mantis-runner-contention-diagnostic-v1" and .formal_release_evidence == false
       and .profile_restored == true and .contender_proven == false and (.window_ms | count and . > 0))
| select((.counts | keys) == (families | sort))
| select(all(.counts[]; (.profiled | count) and (.majority_confirmed | count)))
| select(.attempts | type == "array" and all(.[];
    (.attempt | count and . > 0) and (.snapshot_ms | . == null or count) and (.conflict_ms | count)
    and (.finding as $finding | findings | index($finding) != null)
    and (.durable_families | type == "array" and all(.[]; . as $family | families | index($family) != null))))
| {format, formal_release_evidence, round:3, profile_restored, contender_proven, window_ms,
   counts:(.counts | with_entries(.value |= {profiled, majority_confirmed})),
   attempts:[.attempts[] | {attempt, snapshot_ms, conflict_ms, finding, durable_families}]}
