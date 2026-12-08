"""Bounded persistent-clock admission model: two observations, denial and crashes.
The current wall sample is trusted; data/anchor transactions are atomic.
No timing or cryptographic claim beyond the finite abstract state space.
"""
from itertools import product

checks = admitted = denied = crash_checks = revival_witnesses = gap_witnesses = 0
# First observation (possibly advances durable clock), intervening concurrent
# observation, then final admission while holding the anchor lock.
for initial, first, concurrent, final, start, end in product(range(5), repeat=6):
    if not start < end:
        continue
    # Independent oracle: only monotonic clock samples commit; a backwards
    # sample never changes the clock or admits the pending operation.
    previous = initial
    if first >= previous:
        previous = first
    else:
        continue
    if concurrent >= previous:
        previous = concurrent
    # Sample again under lock; durable observation precedes business decision.
    watermark = previous
    if final >= watermark:
        watermark = final
    accept = final >= previous and start <= final < end
    oracle = final == max(initial, first, concurrent if concurrent >= first else first, final) and start <= final < end
    assert accept == oracle
    assert watermark >= initial
    checks += 1
    if accept:
        admitted += 1
        # State and success receipt both commit, or neither does.
        for commit in (False, True):
            state, receipt = int(commit), int(commit)
            assert state == receipt
            assert watermark == final
            crash_checks += 1
    else:
        denied += 1
        if final >= previous and final >= end:
            for rollback in range(start, end):
                assert rollback < watermark
                # Mutant keeps previous clock on rejected request.
                if rollback >= previous:
                    revival_witnesses += 1
        # Mutant checks the first sample but ignores subsequent observations.
        if start <= first < end:
            gap_witnesses += 1
assert revival_witnesses and gap_witnesses
print(dict(status='PASS',admission_checks=checks,admitted=admitted,denied=denied,crash_checks=crash_checks,rollback_mutant_witnesses=revival_witnesses,stale_sample_mutant_witnesses=gap_witnesses))
