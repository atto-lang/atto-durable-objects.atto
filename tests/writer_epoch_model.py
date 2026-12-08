"""Bounded reference for one trusted anchor, fixed writer identity, atomic commits.
Not a proof of the C++ code or remote consensus/authentication.
"""
from collections import deque
import json

# Epoch, local history, anchor prefix length, acknowledged IDs, lock/phase.
# phase: (kind, expected_epoch, op_id, stage); stage 0 before local commit,
# 1 local committed. Takeover's final anchor transaction is atomic.
start = (1, (), 0, frozenset(), None)
seen = {start}
queue = deque([start])
counts = dict(edges=0, stale_rejections=0, crashes=0, takeovers=0,
              duplicate_acks=0, fresh_acks=0, recovery_promotions=0)

def invariant(old, new, kind):
    e,l,a,acks,_ = old
    ne,nl,na,nacks,_ = new
    assert ne >= e and na >= a
    assert nl[:a] == l[:a]  # anchored prefix never rewritten
    assert acks <= nacks <= set(nl[:na])
    assert len(nl) == len(set(nl))
    if new[4] is not None:
        assert new[4][1] == ne, "stale admission"
    if kind == "takeovers":
        assert ne == e+1 and na == len(nl), "incomplete transfer"

def push(old, new, kind):
    invariant(old, new, kind)
    counts['edges'] += 1
    if kind in counts:
        counts[kind] += 1
    if new not in seen:
        seen.add(new);queue.append(new)

while queue:
    s = queue.popleft()
    e,l,a,acks,p = s
    assert 0 <= a <= len(l) <= 3
    assert acks <= set(l[:a])
    if p is None:
        for supplied in range(1,4):
            # Both read and write admission and supervisor CAS check epoch.
            if supplied != e:
                for _ in range(5):
                    push(s,s,'stale_rejections')
                continue
            for op in range(3):
                push(s,(e,l,a,acks,('apply',supplied,op,0)),'begin')
            push(s,(e,l,len(l),acks,None),'recovery_promotions' if a<len(l) else 'read')
            if e < 3:
                push(s,(e,l,a,acks,('takeover',supplied,-1,0)),'begin')
    else:
        kind,supplied,op,stage = p
        assert supplied == e  # anchor lock held during in-flight transaction
        push(s,(e,l,a,acks,None),'crashes')
        if kind=='takeover':
            assert stage==0
            push(s,(e+1,l,len(l),acks,None),'takeovers')
        elif stage==0:
            nl=l if op in l else l+(op,)
            push(s,(e,nl,a,acks,(kind,supplied,op,1)),'local_commit')
        else:
            # Anchor commit may occur without response; retry is stable.
            push(s,(e,l,len(l),acks,None),'anchor_commit')
            push(s,(e,l,len(l),acks|{op},None),'duplicate_acks' if op in acks else 'fresh_acks')

# Explicit defective transitions: missing epoch check, early ACK, and takeover
# without recovering an unanchored suffix. Last one violates transfer contract.
mutants = [
    ((2,(),0,frozenset(),None),(2,(),0,frozenset(),('apply',1,0,0)), 'begin'),
    (start,(1,(0,),0,frozenset({0}),None), 'fresh_acks'),
    ((1,(0,),0,frozenset(),None),(2,(0,),0,frozenset(),None), 'takeovers'),
]
for old,new,kind in mutants:
    try:
        invariant(old,new,kind)
    except AssertionError:
        pass
    else:
        raise AssertionError('defective transition accepted: '+kind)
print(json.dumps(dict(status='PASS',states=len(seen),**counts,negative_control_witnesses=3,
                      scope='bounded three epochs, three stable IDs, cooperative anchor lock')))
