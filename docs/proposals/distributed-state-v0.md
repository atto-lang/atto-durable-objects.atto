# Durable distributed state v0 (proposal)

Status: design contract only. No consensus/runtime implementation is claimed.

## Scope and boundary

Implement a distributed replicated-state adapter above the existing local durable storage substrate. SQLite is a local storage engine, not a consensus protocol. Do not duplicate the existing local SQLite receipts/outbox or event-journal/recovery work. Keep local durability and replicated authority as separately qualified capabilities.

Start with a fixed three-voter group and a reviewed Raft implementation. Do not implement ad hoc election/replication. Defer dynamic membership until joint consensus and recovery are qualified. Two data replicas alone do not provide safe majority election; any witness must have precisely specified voting and durability semantics.

## Required storage operations

- compare_owner_epoch_and_append: atomically validate the current actor ownership epoch, validate the deduplication key/digest, append the command to the durable log and persist the outbox record.
- read_committed: expose only state through a verified committed index. Linearizable reads additionally require a valid ReadIndex/quorum barrier or a correctly fenced lease.
- install_snapshot: verify integrity, actor identity/incarnation, schema, last included term/index, configuration and size limits before installation.
- record_dedup_result: persist the original result with the command record; never acknowledge a mutation whose dedup result could be lost independently.
- settle_outbox: use stable effect IDs and receiver-side idempotency/reconciliation; never re-fire an external effect merely because the actor replayed.

The epoch comparison, state mutation, deduplication record and log/outbox append must be one storage transaction/serialization point. A process-local check followed by a separate write is insufficient.

## Commit and restart semantics

Persist Raft term, vote, log entries and configuration under a documented fsync contract. Distinguish local append from quorum commit and applied state. An acknowledgment is allowed only after the specified durable commit boundary. On restart, replay only the committed prefix and recover dedup results with it. Never infer leadership from a timeout alone and never allow a minority partition to acknowledge a linearizable write.

## Migration

Transfer a committed snapshot and log suffix, verify at the destination, then activate a strictly higher ownership epoch. The old owner must be fenced at the storage boundary even if it remains alive and connected. Define in-flight command handling and client-visible outcome-unknown behavior.

## Acceptance tests

Crash before/after WAL flush, after local append, after quorum commit, after state apply and before reply; lost reply followed by retry; stale leader still connected to storage; minority partition; heal/rejoin; duplicate command; same ID/different payload digest; old incarnation retry; snapshot corruption/truncation/oversize; restart/replay; lagging follower read; outbox delivery duplicated or ambiguous; and migration with in-flight messages.

Use linearizability histories for completed requests and committed-prefix checks after every crash point. Add negative controls that remove fencing, quorum commit, durable deduplication and snapshot validation. Run separate guest conformance for each supported compiler backend.

## Evidence boundary

This proposal does not implement a storage adapter or prove Raft. The consensus library/version, WAL implementation, local database transaction boundary and supported durability guarantees remain explicit implementation decisions. Keep draft until executable failure-injection tests and exact-head CI receipts exist.
