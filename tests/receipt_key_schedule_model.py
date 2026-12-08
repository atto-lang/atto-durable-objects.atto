"""Bounded symbolic receipt-key schedule and crash recovery; no crypto proof."""
from collections import deque
from itertools import product

# A receipt is (key, id, delta, previous commitment). Model commitments as exact
# immutable tuples, not real MACs. Anchor schedule is trusted and nonrollbackable.
initial = (((1, 0),), (), ())  # (first_rank,key), local, anchored prefix
queue = deque([initial]); seen = {initial}
checks = writes = rotations = recoveries = denied = stale_checks = 0
mutants = {'stale_key': 0, 'missing_prefix': 0, 'empty_rotation': 0}

def expected_key(schedule, rank):
    return [key for first, key in schedule if first <= rank][-1]

def valid(schedule, local, anchor):
    if local[:len(anchor)] != anchor:
        return False
    for rank, (key, op, delta) in enumerate(local, 1):
        if key != expected_key(schedule, rank) or delta not in (-1, 1):
            return False
    return len({op for _, op, _ in local}) == len(local)

def push(s):
    if s not in seen:
        seen.add(s); queue.append(s)

while queue:
    schedule, local, anchor = queue.popleft()
    assert valid(schedule, local, anchor)
    assert all(a[0] < b[0] for a, b in zip(schedule, schedule[1:]))
    assert len({k for _, k in schedule}) == len(schedule)
    # Reopen/recover only an exact prefix with correctly versioned receipts.
    if local != anchor:
        recoveries += 1; push((schedule, local, local))
    for available, key, op, delta in product(range(1, 4), range(3), range(3), (-1, 1)):
        checks += 1
        can = available == len(schedule) and key == schedule[-1][1] and len(local) < 3 and op not in {r[1] for r in local}
        if not can:
            denied += 1
            if available < len(schedule):
                stale_checks += 1
                if key == schedule[available-1][1] and len(local) < 3 and op not in {r[1] for r in local}:
                    mutants['stale_key'] += 1
            continue
        target = local + ((key, op, delta),)
        assert valid(schedule, target, anchor)
        writes += 1
        # Local commit, lost response before anchor publication; and after anchor commit.
        push((schedule, target, anchor)); push((schedule, target, target))
    for gen, rank, key in product(range(1, 4), range(4), range(3)):
        checks += 1
        eligible = gen == len(schedule) and rank == len(anchor) == len(local) and 1 <= rank < 3 and key not in {k for _, k in schedule} and rank >= schedule[-1][0]
        if not eligible:
            denied += 1
            if gen == len(schedule) and rank == len(local) == len(anchor) and 1 <= rank < 3 and rank < schedule[-1][0] and key not in {k for _, k in schedule}:
                mutants['empty_rotation'] += 1
            continue
        updated = schedule + ((rank+1, key),)
        assert valid(updated, local, anchor)
        assert all(expected_key(updated, i) == expected_key(schedule, i) for i in range(1, rank+1))
        assert expected_key(updated, rank+1) == key
        rotations += 1; push((updated, local, anchor))
    # Actual rollback and wrong-key corruptions are rejected by the oracle.
    for length in range(len(anchor)):
        assert not valid(schedule, local[:length], anchor)
        mutants['missing_prefix'] += 1
    for i, row in enumerate(local):
        for wrong in range(3):
            if wrong == row[0]: continue
            bad = local[:i] + ((wrong, row[1], row[2]),) + local[i+1:]
            assert not valid(schedule, bad, anchor)
assert all(mutants.values())
print(dict(status='PASS',states=len(seen),checks=checks,writes=writes,rotations=rotations,recoveries=recoveries,denied=denied,stale_checks=stale_checks,mutant_witnesses=mutants))
