# Primary/backup process-pair reference v1

**Status:** bounded host-side implementation candidate. Same-host, local-filesystem SQLite/WAL only. Not a multi-host consensus protocol, guest actor runtime, or production HA service.

## Purpose

PrimaryBackupStoreV1 provides a real process-pair failover substrate that is stricter than manually incrementing an actor epoch. One process holds the current lease; a standby can take over after expiry. Ownership epoch, lease deadline, state revision, command receipt and outbox event are persisted in the same local SQLite database.

## Invariants

1. Actor identity is the full (tenant, namespace, actor_type, object_id) tuple.
2. A new owner is assigned only after the prior lease expires. The epoch increases monotonically and exhaustion fails closed.
3. The same active owner may renew without changing the epoch. Another owner cannot renew or claim an unexpired lease.
4. Lease expiry is not enough by itself to authorize a write. Each commit checks owner, epoch and lease_until_ms > now inside the same BEGIN IMMEDIATE transaction that writes state, receipt and outbox event.
5. State revision uses compare-and-swap. State, immutable command receipt and outbox event commit atomically.
6. A repeated operation ID with identical command bytes and schema returns the original receipt; a changed command/schema is rejected.
7. A stale or expired primary cannot write after takeover. A backup receives a strictly newer epoch before it can commit.
8. The trusted host clock is persisted as a high-water mark. Clock rollback fails closed. Host time is supplied by trusted process code, never guest code.
9. Payloads, labels and lease durations are bounded. A store handle serializes methods with a mutex.
10. WAL and synchronous FULL are configured by the store.

## Run

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build --parallel
ctest --test-dir build --output-on-failure
```

The focused test primary_backup_store_v1_test forks a real child process. Process A claims the primary lease and commits a state transition. Process B cannot take over while the lease is valid, exercises lease renewal, then takes over at expiry with a higher epoch. It verifies the old token is rejected, performs the next state transition, replays the same command without a second effect, rejects a changed payload under the same command ID, checks revision-CAS and clock rollback.

## Hard boundary / non-claims

- Both processes must access the same local host SQLite WAL database on a filesystem with SQLite locking semantics. Do not use this as a shared-NFS or multi-region database.
- Lease acquisition is not Raft, Paxos, a quorum, or a distributed membership protocol. There is one shared SQLite serialization point.
- The host-supplied time is trusted input. Clock rollback is detected; arbitrary forward clock jumps can cause early lease expiry and availability loss. Epoch fencing protects storage writes after a new owner is installed, but operational time synchronization still matters.
- This is a host storage/ownership state machine, not yet wired into SqliteActorSync, the actor scheduler, language-level ActorRef, authenticated ingress, or compiled AttoLang guest execution.
- It does not provide cross-machine replication, automatic process supervision, network delivery, remote effect exactly-once, regional failover, Byzantine fault tolerance, or unbounded liveness.
- The outbox event is committed atomically but no remote dispatcher/acknowledgment protocol is implemented here.

## Required next steps before any distributed claim

1. Integrate the authority with the real actor scheduler so all state publication and side effects use the current token.
2. Add a real supervisor that monitors primary process health and launches the standby without bypassing lease expiry/fencing.
3. For multi-host operation, replace shared-file SQLite ownership with a reviewed consensus-backed authority and replicated storage protocol; do not merely put SQLite on a network filesystem.
4. Execute crash-at-every-boundary, lease-expiry race, clock-jump, storage-full and process-kill tests under exact-head CI, GCC/Clang sanitizers and ThreadSanitizer.
5. Add backend guest fixtures and separately qualify Java, Rust, LLVM, Forge, .NET, Wasm, JS and Cranelift capability status.

## Exact lease receipt (renewal and publication)

An active claim is denied even when the claimant repeats the existing owner label. Only `renew` with the current owner, epoch and exact persisted lease deadline can extend an active lease. Renewal must not shorten the deadline. A successful renewal replaces the deadline in the receipt; prior receipts with the old deadline cannot renew or publish. The current receipt must be handed to the actor executor at a safe turn boundary. A label is not authentication: all claims and tokens are still trusted host inputs; production integration must use authenticated, per-process-incarnation authority. The diagnostic snapshot is not an authorization grant.

The primary/backup store remains a separate host reference, not the authoritative `SqliteActorSync` adapter. Do not route a guest turn through both stores or treat a successful claim here as permission to write through the other store. The next integration must enforce the same owner/epoch/deadline in the existing store's transaction itself, including acknowledgements and outbox settlement. See PR #16 for distinct distributed-authority work, #18 for journal semantics, #19 for receipt-freeze recovery and #11 for typed workflow effects.

## Integration acceptance inventory (single authority)

The current actor_sync.hpp has distinct ownership-sensitive operations. An integrated leased profile must reject legacy epoch-only calls for leased actors; a check in an outer adapter or a separate database cannot replace the check inside the same authoritative transaction. Legacy profiles must remain explicit and must not be silently promoted or downgraded. Older binaries unable to enforce a leased profile must not open the managed store for writes.

| Path | Required integration gate |
|---|---|
| activate, activate_next | Atomic lease acquisition and epoch allocation; no legacy activation bypass |
| commit, lookup_receipt | Current lease identity, deadline and durable clock; receipt replay must not authorize a stale caller |
| set_alarm, set_principal_alarm, deny_principal_alarm, begin_alarm, fail_alarm | Current authority and existing alarm generation and principal-policy checks |
| alarm_generation, alarm_pending | Explicit diagnostic vs authoritative read semantics |
| admit_mail, archive_dead_letter, redrive_dead_letter | Preserve admission authorization and capacity; current lease wherever owner authority is required |
| mail_pending, begin_mail, fail_mail, deny_mail | Exact authority and attempt identity; stale completions must not consume the current FIFO head |
| compact | Same fence within pruning transaction; retain existing watermark checks |
| snapshot, changes_after, projection APIs | Diagnostic or separately authorized replica reads; never issue ownership from a snapshot |

The forked process test now releases two contenders against the same expired lease at the same logical time. Exactly one commits, then is killed with SIGKILL before reporting success; the other must observe a busy lease. After expiry, a successor must recover the original receipt without applying the command twice. Both contenders use independent SQLite connections and the same owner label. The clock is a deterministic trusted test clock, not a measurement of failover latency.

Do not claim integrated runtime support until the inventory is covered, old binaries are excluded, and actual scheduler/guest execution exercises the combined authority. No multi-host claim follows from this reference.

## Bounded inventory and managed authority model

The reference store now persists one immutable inventory policy per database (actor count, per-actor receipt/outbox count, and global receipt/outbox count). Schema bootstrap and policy admission use a single write transaction. All current-version handles must agree on the policy. New actor and new command admission are checked in the same transaction as insertion; quota rejection rolls back state/receipt/outbox mutations. Previously committed receipts remain replayable at capacity, and there is no automatic eviction. This bounds row counts and individually admitted payload sizes, not SQLite file size, WAL growth, historical corruption or RSS. Existing older binaries are not protected by the policy: only current-version trusted hosts may open this reference database. Production migration must establish an incompatible-binary exclusion mechanism first.

`tests/primary_backup_authority_model_v1.rs` explores a finite abstract model with two owners, up to three epochs and revisions, and five logical time values. The model checks monotonic epoch/time/revision, expiry, exact renewal receipt, stale publication rejection, restart persistence as an assumption, and denial of legacy publication in a proposed managed profile. CI compiles and executes the exact file using rustc with overflow checks. The model does not model actual SQLite transactions or establish their refinement; legacy publication denial is an intended managed-profile rule, not implemented in SqliteActorSync yet.

Next implementation slice: a versioned managed-storage profile in SqliteActorSync itself, using a single transaction authority for activation, receipt resolution, publication, mailbox and alarm transitions. Avoid wrapping the independent primary/backup store around actor_sync; that would create two authorization/state domains. No multi-host or guest-failover guarantee is established here.

## Experimental direct-state integration in SqliteActorSync

The opt-in `claim_leased_v1` creates a fresh actor in `sync_objects` and allocates its epoch and lease row atomically. Existing legacy actors cannot adopt this mode implicitly. `renew_leased_v1` checks the exact receipt; the optional `SyncLeaseUseV1` on direct `commit` and `lookup_receipt` binds the key, owner, epoch, deadline and trusted time within the authoritative transaction. Legacy activation, epoch-only publication and ownership-sensitive paths using `snapshot_locked` reject leased actors. Diagnostic snapshot is not a grant. Mailbox, alarm and compaction support is deliberately unavailable for leased actors rather than silently using epoch-only authority. This is an experimental trusted-host slice, not a production scheduler profile or authenticated token. Older binaries can ignore the new lease table; managed deployments must exclude them before use. No live migration, network authority or remote effect guarantees. The existing forked process test now also exercises two independent actor-sync handles, renewal, legacy-path denial, cross-tenant receipt mismatch, expiry, restart and original receipt recovery. Exact-head CI required.

## Experimental ordinary mailbox authority

The current-version host reference now extends the opt-in lease to ordinary non-principal mailbox admission, scoped pending-head discovery, dispatch marking, failure settlement and state/receipt/outbox completion. Legacy mailbox discovery excludes leased actors. Every admitted leased completion requires both the exact current owner/epoch/deadline receipt and a current-epoch persisted FIFO attempt; a stale attempt, expired lease, mismatched clock or obsolete renewal receipt cannot complete the turn. Alarm effects, principal-policy mail, archive/redrive and previous-epoch attempt recovery remain unsupported for leased actors. Lease expiry does not prove physical worker retirement; a surviving previous-epoch attempt intentionally blocks progress until a separately qualified retirement/recovery protocol is implemented. Direct diagnostic reads are not grants. No claim of production scheduler integration, remote effects, multi-host failover or incompatible binary exclusion.

The native test exercises two independent connections, legacy scan exclusion, unmarked completion rejection, renewal invalidating old receipts, current completion and receipt replay, expiry and persistent surviving-attempt rejection after takeover. The Rust abstract model adds exhaustive finite combinations of exact receipt, time, current attempt and FIFO conditions, with four deliberately weakened predicates. This is a guard-level model, not a refinement proof. Compiler parity requires the same semantic trace through actual guest runtime adapters, not porting a host test or counting unsupported features as passes.

## Shared cooperative physical-retirement prerequisite

`ControllerLockV1` now owns the existing CounterDirectory local controller-lock implementation; CounterDirectory uses this shared class without changing the lock filename or its ownership policy. A forked worker that inherits the locked open file description keeps a replacement controller out after the original controller closes its own descriptor. The regression contrasts this with a logically expired lease: even after epoch 2 is granted by the low-level store, the worker remains alive, the cooperative guard remains busy, and the old attempt cannot settle. Only after the child actually exits and is reaped may a new controller acquire the guard. The test uses a trusted directory and a cooperating worker, not a hostile process, arbitrary PID proof, or network lock. The standalone store still permits trusted raw callers; guard acquisition is not enough to recover markers from an unguarded host. The Rust model explores separate controller/worker lifetime, logical epoch, and proposed guarded retirement transitions; the SQL recovery transition is not implemented. Next: bind a distinct managed profile to this guard before admitting a turn, then add exact-attempt retirement recovery; do not silently adopt prior unguarded actors. Preserve legacy controller exclusion and older-binary deployment gates.

## Experimental generation-bound guarded recovery

The optional guarded-leases constructor owns the canonical ControllerLockV1 for the store lifetime and allocates a non-wrapping persisted controller generation at successful opening. Fresh leased actors created through that constructor are marked guarded; existing raw leased actors and legacy actors cannot be silently adopted. Current-version raw handles cannot acquire or use guarded actor receipts. Persisted mailbox dispatch records for guarded actors carry their controller generation in a foreign-key-bound record. `recover_retired_mail_v1` requires a current exact lease receipt, exact FIFO attempt, strictly older nonzero attempt epoch and strictly older nonzero controller generation. It uses the existing atomic failure/retry transition and consumes exactly one failure budget, never creates a successful state receipt or clears an attempt merely because time elapsed. Same-generation takeover, absent/mismatched provenance and replayed recovery are denied. A successful recovery is not a command success; the next attempt must wait until its retry deadline and execute normally.

Trust boundary: this is a cooperative, same-host reference in a trusted directory. Every participating worker must retain the same open file description throughout execution; the borrowed guard descriptor must not be closed/unlocked early. A controller must also serialize its own dispatch and ensure stopped-guest failure settlement. Guarded construction does not yet integrate CounterDirectory or guest dispatch, authenticate a worker, exclude incompatible binaries, or prove a hostile process retired. No remote side effects or multi-host guarantee. Current-version legacy actors remain separate. Do not enable this profile in production until deployment compatibility, worker guard inheritance, cancellation and scheduler integration are qualified.

Tests contrast raw/guarded profile admission, same-generation rejection, inherited guard blocking a new controller, actual process reaping, new generation recovery, wrong sequence rejection, replay rejection, preserved revision, retry delay and ordinary successful settlement. The Rust abstract model enumerates the five recovery guard predicates with weakened controls. These are finite model checks, not an implementation-refinement theorem.

## Bounded guarded mailbox scheduling step

`CounterTurn::run_guarded_mail_v1` checks the exact lease before dispatch and samples trusted time again after guest execution before atomic settlement. `pump_guarded_mail_v1` processes at most one eligible FIFO head: idle, commit, recovery with retry scheduled, or terminal dead-letter. A surviving attempt is recovered only via the prior-generation storage guard; no guest runs on that step. Same-generation attempts fail closed. Retry delay prevents later queued work overtaking the live head. The controller must supply an exclusive actor turn permit, an authenticated ingress boundary, a current lease and a synchronous trusted guest runner retaining the controller guard for its entire physical lifetime. Unknown failures propagate and leave the marker unresolved. This does not integrate CounterDirectory's poller, automatic lease renewal, automatic process restart, principal policy, alarm effects or cross-host consensus. The finite Rust pump model assumes authority and prior-generation retirement have already been established; it is not a proof of actual SQLite or OS scheduling. Tests exercise same-generation denial, recovery without guest launch, retry delay, FIFO completion and idle behavior.

## Explicit guarded CounterDirectory executor

The opt-in final constructor parameter enables the guarded store and reuses its controller lock instead of opening a second lock. Claim, renewal, ordinary admission and one-step pump are submitted to the existing bounded FIFO executor using the full actor key. The guard descriptor and deployment manifest are available to the existing synchronous process guest runner while the callback is active. The mode requires a single worker and nonempty deployment manifest; principal policy, guest rate policy, alarm polling and legacy mailbox polling are rejected. Legacy activation is disabled. The supplied active-limit is conservatively used as a maximum persisted actor count (capped by the default store limit), not a cache of active leases. The caller retains and replaces the lease receipt, initiates claim/renewal/pump and supplies trusted authorization. No autonomous failover or background polling is claimed. The current-version raw store is still a trusted host surface; incompatible older binaries require operational exclusion. Unknown guest failures remain unresolved pending a new controller generation. The new regression exercises recovery across controller generations, denied ingress, renewal invalidating the previous receipt, legacy-path rejection and two FIFO pump futures on the directory worker. It uses a host callback, not a new compiled guest. The Rust ordering model abstracts receipt replacement and compares a strict FIFO oracle with a weakened renewal-priority schedule; repeated renewals in that abstract model are idempotent, not a simulation of the full SQLite protocol.

## Bounded supervisor renewal and pump tick

`CounterTurn::tick_guarded_mail_v1` and `CounterDirectory::tick_guarded_v1` combine at most one renewal and one existing mailbox-pump action. A trusted caller supplies a current exact receipt and a renewal duration in 1..60000 ms with a nonnegative margin strictly smaller than the duration. Exact receipt and persisted clock validation precede the renewal decision even when idle; an expired or superseded receipt is rejected rather than automatically reacquired. A near-expiry receipt is replaced before any dispatch. The result contains the current receipt, a renewal flag and either a step or an unresolved exception. Unknown guest/transport outcomes are not definitive failures, and do not clear attempt markers or refund retry budget. The caller must retain the returned receipt even if the step is unresolved; a failure while renewing itself still requires ordinary uncertain-result reconciliation. Directory ticks use its existing serialized worker queue; no hidden background timer, renewal during a running guest, automatic restart, principal policy or new guest adapter is introduced. Native regression covers exact threshold, idle, stale receipt, guest failure after renewal, same-generation denial, clock rollback after expiry, recovery under a new controller and successful subsequent FIFO settlement. The Rust tick oracle is a bounded arithmetic/outcome abstraction, not an implementation refinement proof.

## Single-actor opt-in background supervisor

`CounterDirectory::start_guarded_supervision_v1` accepts one explicitly registered guarded actor receipt per directory. It creates one polling thread, with at most one outstanding tick, an interval of 1..1000 ms strictly below the renewal margin, and the existing single-worker serialized executor. `supervised_admit_v1` is a synchronous trusted ingress seam sharing the receipt mutex with the poller, so it cannot accidentally use the pre-renewal receipt. An unresolved tick or thrown poll error records a sticky fault and stops further polling; it does not clear a marker, reacquire a lease, or infer physical retirement. Destruction stops and joins the polling thread before closing the worker queue and releasing the guard. Diagnostic calls and admission can wait for the current synchronous turn. A trusted caller must not mix raw control calls with supervisor-owned receipt management or recursively invoke directory methods from callbacks. This is a single-actor cooperative reference, not a bounded multi-actor production supervision service. A long-running guest can still outlive the lease, and no automatic process restart, dynamic registration/removal, legacy-binary exclusion or distributed election is implemented. The native regression tests automatic polling, one registration, invalid interval, serialized ingress, sticky unknown fault, no later guest launch, and guard reacquisition after teardown. The Rust lifecycle abstraction checks registration, at-most-one tick, sticky faults and shutdown; it does not prove thread scheduling or implementation refinement.

## Bounded multi-actor polling

The background service now supports a registry of at most min(active_limit,64) explicitly registered actors, including faulted entries. One polling thread advances a rotating full-key cursor, submits at most one synchronous tick globally, and owns each current lease receipt. The keyed admission and fault APIs select exactly one registered identity; the original unkeyed convenience APIs reject ambiguous multi-actor calls. Both initial and later registration verify the exact current receipt. Faults are sticky per actor and skip its subsequent ticks; another healthy actor can continue. No extra worker threads, auto-reclaim, unbounded registry growth or implicit fault clearing. Tests cover two actors, one unknown outcome, duplicate registration, ambiguity, continued progress and preserved committed state. The finite three-slot model checks monotonic fault masks and rotation, not actual scheduler fairness or implementation refinement. Because one synchronous tick can delay every other actor, this is not a hard real-time renewal guarantee; a long guest or shared store/clock failure may still cause other leases to expire. Trusted callers must not mix raw controls with supervisor-owned receipt management. Dynamic removal, autonomous restart, incompatible-binary exclusion and distributed authority remain pending.

## Pre-dispatch lease maintenance sweep

The bounded polling service checks all nonfaulted registered receipts before selecting one FIFO guest turn. Due receipts are renewed using `CounterTurn::maintain_guarded_lease_v1`; expired or invalid due receipts fault only their own slot. This helper performs exact receipt and trusted time checks and optional renewal without dispatch, recovery or mutation of actor state or attempt records. The normal one-turn tick reuses the same helper. The sweep is O(registry size), at most 64 entries; it avoids waiting a full round-robin cycle for renewal. It is serialized with guest execution and supervised ingress, so it does not renew a receipt concurrently with the guest using it. The sweep does not provide a hard time bound on renewal or solve a blocked synchronous guest, SQLite contention, system-clock rollback or process restart. The concrete test covers two distinct due times, a retained attempt, exact expiry and obsolete receipt rejection. A finite three-slot abstract oracle distinguishes omitted peer renewals; it assumes a common time sample and successful eligible renewals, not a timing proof of the runtime.

## Quiescent supervisor registry handoff

`unregister_guarded_supervision_v1` transfers a healthy actor's exact current receipt back to its trusted caller under the same mutex that serializes polling and supervised ingress. It validates the receipt before removing the slot; it does not release ownership, clear attempts, delete durable state, or establish physical retirement. Faulted or invalid entries cannot be removed by this operation. The caller may use the explicit lease APIs after removal, or register the current receipt again. The background service remains alive even if the registry becomes empty; a second start is rejected, and the existing registration API reuses the service. No automatic lease reacquisition, restart, concurrent renewal during guest execution or durable membership registry is introduced. The native tests cover fault retention, manual handoff, re-registration, empty registry and duplicate service start. The Rust model explores the abstract membership lifecycle and does not prove scheduler timing or actual physical retirement.
