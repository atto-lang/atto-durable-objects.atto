# Event journal and durable actor recovery

Status: proposed; not implemented or qualified.

## Scope

Specify append(expectedVersion, commandId, events, outbox) as one atomic transaction; deduplicate commands and persist result. Replay pure versioned reducers from verified snapshot plus committed suffix. Outbox delivery is at least once; receiver inbox deduplicates. Bound replay and snapshot sizes; reject unknown schemas.

## Acceptance criteria

Crash at every persistence boundary; verify acknowledged events survive under declared fault model and duplicate commands do not mutate twice.

## Integration

Coordinate with atto-spec, atto-common-source, atto-durable-objects.atto, atto-db, atto-deploy-stack.rs, atto-formal-verification and atto-compilers-parity-testing. Preserve bounded memory, cancellation cleanup and zero-GC-capable AOT where applicable. No production guarantee until implementation and exact-head qualification.
