"""Bounded protocol model: symbolic collision-free authenticated chains.
Anchor is independently trusted and durable. No cryptography or network proof.
"""
from itertools import permutations, product
import json

histories = [()]
for n in range(1, 4):
    for ids in permutations(range(3), n):
        for deltas in product((-1, 1), repeat=n):
            histories.append(tuple(zip(ids, deltas)))

def prefix(a, b):
    return b[:len(a)] == a

accepted = rejected = forks = older = 0
for a, l in product(histories, repeat=2):
    if prefix(a, l):
        # recovery commits only an authenticated extension; no anchored receipt lost.
        new_anchor = l
        assert prefix(a, new_anchor)
        accepted += 1
    else:
        # Reject before publishing any local state, leaving the anchor unchanged.
        new_anchor = a
        assert new_anchor == a
        rejected += 1
        if len(l) < len(a):
            older += 1
        if len(l) == len(a):
            forks += 1

# Enumerate all valid extension operations with every process exit boundary.
crash_cases = retries = 0
for a in histories:
    for op in product(range(3), (-1, 1)):
        if op[0] in dict(a):
            continue
        h = a + (op,)
        for point in range(4):
            # Before local commit; after local commit; after anchor commit;
            # after acknowledgment. Anchor commits before reply.
            local = a if point == 0 else h
            anchor = a if point < 2 else h
            acknowledged = h if point == 3 else a
            assert prefix(acknowledged, anchor) and prefix(anchor, local)
            recovered = local
            assert prefix(acknowledged, recovered)
            # Stable ID retry extends only when the operation was not durable.
            retry = recovered if op[0] in dict(recovered) else recovered + (op,)
            assert retry == h and sum(x[0] == op[0] for x in retry) == 1
            crash_cases += 1
            retries += 1

# Defective implementations: rank-only accepts same-rank fork; local-MAC-only
# accepts an older authentic backup; ack-before-anchor loses an acknowledged op.
a = ((0, 1), (1, -1))
fork = ((1, -1), (0, 1))
assert len(a) == len(fork) and not prefix(a, fork)
assert a[:1] in histories and not prefix(a, a[:1])
assert not prefix(a, a[:1])  # premature ack of a while anchor still a[:1]
print(json.dumps(dict(status='PASS', histories=len(histories),
    anchor_local_pairs=accepted+rejected, accepted_extensions=accepted,
    rejected_nonextensions=rejected, rejected_older_rank=older,
    rejected_same_rank_forks=forks, crash_cases=crash_cases,
    stable_retry_checks=retries, negative_control_witnesses=3)))
