"""Finite interleavings of two handles, pending commit and key cutover.
Atomic anchor mutex and symbolic receipt MACs; not a network/crypto proof.
Run the same transition function with three weakened guards to obtain witnesses.
"""
from collections import deque
from typing import NamedTuple

class State(NamedTuple):
    local: tuple = (("first", 1),)
    anchored: int = 1
    cut: int = 0
    lock: str = ""
    w: int = 0  # 0 ready, 1 locked, 2 local committed, 3 finished, 4 denied/crashed
    r: int = 0  # 0 ready, 1 locked, 2 finished, 3 denied/crashed
    ack: bool = False
    rotation_rank: int = 0
    retry: bool = False


def transitions(s, mutant):
    if not s.lock:
        if s.w == 0:
            yield "writer lock", s._replace(lock="w", w=1)
        if s.r == 0:
            yield "rotation lock", s._replace(lock="r", r=1)
        # Reconciliation uses the full key ring and publishes only a valid prefix.
        if len(s.local) > s.anchored:
            yield "recover pending suffix", s._replace(anchored=len(s.local))
        if s.cut and not s.retry:
            # The replacement handle retries the same operation ID. If the
            # old writer committed it, preserve its receipt instead of appending.
            local = s.local if len(s.local) == 2 else s.local + (("race", 2),)
            yield "full-ring retry", s._replace(local=local, anchored=len(local), ack=True, retry=True)
    if s.lock == "w":
        if s.w == 1:
            yield "writer crash before local commit", s._replace(lock="", w=4)
            if s.cut and mutant != "stale_ring":
                yield "stale ring rejected", s._replace(lock="", w=4)
            elif len(s.local) == 1:
                yield "old handle local commit", s._replace(local=s.local + (("race", 1),), w=2)
            else:
                yield "old handle duplicate", s._replace(lock="", w=3, anchored=len(s.local), ack=True)
        if s.w == 2:
            yield "writer crash after local commit", s._replace(lock="", w=4)
            yield "writer anchor commit / reply", s._replace(lock="", w=3, anchored=len(s.local), ack=True)
    if s.lock == "r":
        yield "rotation crash before commit", s._replace(lock="", r=3)
        # The only signed permit binds the original exact rank-one anchor.
        ok = (mutant == "stale_head" or s.anchored == 1) and (mutant == "pending_suffix" or len(s.local) == s.anchored)
        if ok:
            yield "rotation anchor commit", s._replace(lock="", r=2, cut=s.anchored+1, rotation_rank=s.anchored)
        else:
            yield "rotation denied", s._replace(lock="", r=3)


def violation(s):
    if not 1 <= s.anchored <= len(s.local) <= 2:
        return "prefix bound"
    if s.ack and (s.anchored != 2 or s.local[-1][0] != "race"):
        return "acknowledged receipt not anchored"
    if s.cut and s.rotation_rank != 1:
        return "rotation did not match signed head"
    if len({op for op, _ in s.local}) != len(s.local):
        return "duplicate operation"
    for rank, (_, generation) in enumerate(s.local, 1):
        if generation != (2 if s.cut and rank >= s.cut else 1):
            return "receipt authenticated under wrong generation"
    return None


def explore(mutant=None):
    initial = State(); q = deque([(initial, ())]); seen = {initial}; edges=0; recovered=0; retries=0; rejected=0
    while q:
        s, trace = q.popleft()
        for event, t in transitions(s, mutant):
            edges += 1
            issue = violation(t)
            if issue:
                return dict(mutant=mutant, issue=issue, trace=trace+(event,))
            assert t.anchored >= s.anchored
            assert t.local[:len(s.local)] == s.local
            recovered += event == "recover pending suffix"
            retries += event == "full-ring retry"
            rejected += event in ("stale ring rejected", "rotation denied")
            if t not in seen:
                seen.add(t); q.append((t, trace+(event,)))
    return dict(states=len(seen), transitions=edges, recoveries=recovered, retries=retries, denied=rejected)

if __name__ == "__main__":
    result = explore(); assert "issue" not in result and result["recoveries"] and result["retries"]
    print("CUTOVER_INTERLEAVING_PASS", result)
    for m in ("stale_ring", "pending_suffix", "stale_head"):
        witness = explore(m); assert "issue" in witness, m
        print("MUTANT_WITNESS", witness)
