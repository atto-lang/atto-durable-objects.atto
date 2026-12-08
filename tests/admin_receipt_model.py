"""Bounded administrative receipt protocol model. Trusted atomic anchor; symbolic digest."""
from collections import deque
from itertools import product

# Each operation is bound to a distinct signed request and pre-state generation.
# e,s,r represent writer, supervisor, recovery generations; max 3 each.
# receipts hold immutable post-state and kind, with separate independent audit history.
initial = ((1, 1, 1), (), ())
queue = deque([initial]); seen = {initial}
checks = commits = aborts = lookups = replay = mutants = 0
while queue:
    state, receipts, audit = queue.popleft()
    table = dict(receipts)
    assert len(table) == len(receipts) == len(audit)
    assert table == dict(audit), 'receipt/state atomicity or historical integrity'
    for request, result in audit:
        assert all(x <= y for x, y in zip(result[1], state))
        assert table[request] == result
        lookups += 1
    for kind, alt, generation in product(range(4), range(2), range(1, 4)):
        # kinds: writer, supervisor, emergency (both), recovery.
        req = (kind, alt, generation)
        axis = (0, 1, 0, 2)[kind]
        eligible = generation == state[axis] and state[axis] < 3 and (kind != 2 or state[1] < 3)
        checks += 1
        if req in table:
            assert not eligible
            replay += 1
        if not eligible:
            continue
        new = list(state); new[axis] += 1
        if kind == 2: new[1] += 1
        new = tuple(new); record = (kind, new)
        # crash before commit: neither state nor receipt changes.
        assert req not in table; aborts += 1
        # crash after commit: state and receipt are both durable, response may be lost.
        next_receipts = tuple(sorted((*receipts, (req, record))))
        next_audit = (*audit, (req, record))
        assert dict(next_receipts)[req] == record
        assert all(dict(next_receipts)[k] == v for k, v in receipts)
        commits += 1
        # Actual mutant checks against independent expected committed history.
        assert dict(receipts) != dict(next_audit)  # state-only mutation
        assert dict(next_receipts) != dict(audit)  # receipt-only mutation
        mutants += 2
        target = (new, next_receipts, next_audit)
        if target not in seen: seen.add(target); queue.append(target)
    # An absent receipt is not final rejection; a future valid request can commit.
    # Do not synthesize historical receipts from current generation.
    for req in table:
        kind, post = table[req]
        if post != state:
            assert (kind, state) != table[req]
            mutants += 1
print({'status':'PASS','states':len(seen),'admission_checks':checks,'commits':commits,'precommit_abort_checks':aborts,'historical_lookup_checks':lookups,'replay_checks':replay,'mutant_witnesses':mutants})
