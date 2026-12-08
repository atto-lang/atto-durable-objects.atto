# Durable distributed state v0 (proposal)

Status: design contract plus executable same-host CRDT reference; no consensus or compiled guest runtime implementation is claimed.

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


## Executable local CRDT reference (2026-12-07)

The separate eventual-consistency profile now has a standalone C++17/SQLite host implementation and executable process fixture in `tests/persistent_crdt_sqlite_v1.cpp`. It uses two distinct databases and two fixed writer identities. Each database persists its scope/incarnation, configuration and writer identity, both PN components, and local stable-operation receipts. A local increment/decrement and its immutable receipt are one BEGIN IMMEDIATE transaction. Matching retry returns the original component pair; a different delta under the same ID is rejected. Remote delivery may only update the remote writer's pair, via componentwise max; it cannot mutate the local component. A trusted caller supplies authenticated writer identity; this is not transport authentication. Receipt quota is 4096; exhaustion fails closed, with no automatic compaction or identity reuse.

### Invariant argument (conditional on trusted atomic storage)

For each local writer w, let R_w be the set of durably committed operation IDs, P_w the count of +1 operations and N_w the count of -1 operations in R_w. Initially all are zero. A new operation changes exactly one component by one and inserts exactly one receipt in the same transaction; a duplicate or conflicting operation does not modify either. A crash before commit restores the prior pair and receipt set; a crash after commit leaves both. Induction over transactions establishes P_w = count_plus(R_w), N_w = count_minus(R_w). This requires a non-reused writer identity and no rollback of the database to an older image.

For fixed configuration, componentwise max on the nonnegative component vectors is associative, commutative and idempotent because max has these properties independently on every coordinate. Each valid local increment is inflationary in the component-vector partial order. Given eventual delivery of the same terminal component vectors to every replica, all replicas reach the coordinatewise supremum. The numerical PN value is a projection, not itself monotone. This argument does not establish a linearizable distributed balance, network delivery liveness, authentication, or dynamic membership safety.

### Evidence

The exact standalone source blob `d216b5ec184d7b7cd83ce820563c0a8e3731f970` was built and executed locally using GCC 14.2 strict C++17 and Clang 17 ASan/UBSan against SQLite 3.46.1. Forked process exits before and after commit, reopen, lost reply retry, original receipt, conflicting ID, stale and duplicate images, wrong scope/config/writer, out-of-range component and missing receipt rejection are exercised. This is exact-file host evidence, not a complete repository build or guest/provider proof. Dedicated hosted GCC/Clang sanitizer jobs are added; inspect their actual steps before qualification.

### Remaining limits

The reference lives in a standalone test translation unit, not a reusable runtime API. Full corruption detection, receipt-history chain validation, coordinated writer incarnation allocation, rollback protection against restored backups, actual multi-host transport, authorization, disk failure and power-loss qualification remain open. Keep the strong-consistency Raft track separate; no consensus implementation is supplied.


## Persistent receipt-chain hardening and reusable reference

The implementation is now extracted into `native/include/ores/durable/persistent_crdt_sqlite_v1.hpp`, with a private fixture-only precommit crash hook and serialized public connection methods. On reopen, bound receipt count, require integer component and delta storage, bound and validate byte-oriented receipt identities, sort receipts by p+n and require each ordered row to be exactly the preceding pair plus its recorded unit delta. The last pair must equal the local durable component. This rejects individually corrupted historical replies that aggregate receipt counts alone would miss, without changing the unreleased SQLite v1 schema.

The exact header blob `13411290198717fe358b493bfc9a40f9d14f77a4` and final test blob `6aab35289a070053d331b571edcba8358bbe7da4` were reconstructed locally and hash-verified, then compiled under GCC 14.2 and Clang 17, optimized and ASan/UBSan (three successful runs of each profile, 12/12). SQLite 3.46.1. Each final run exercises the original fork/reopen scenarios, four concurrent threads over two SQLite connections (64 contending calls over 16 stable IDs and 16 reopen retries) and ten corruption fixtures requiring the exact expected rejection reason. An earlier extraction-only revision also passed 12/12; do not count those as final-fixture executions. No TSan or full repository build claimed.

The bounded receipt-chain model enumerates 127 valid histories through length six, rejects 25998 single-pair changes, 642 deletions, 642 duplicate rows and 127 terminal mismatches. It explicitly demonstrates a coherent two-ID swap with equal deltas that remains structurally valid. Structural validation is not cryptographic authenticity: an independently trusted monotonic anchor or authenticated history is needed for coordinated tampering and backup rollback. It also assumes a trusted database owner, stable writer identity and no concurrent external SQL tampering. No production transport, consensus or guest execution is claimed.
