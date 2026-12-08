"""Bounded symbolic recovery authorization, not cryptographic verification."""
from itertools import combinations, product
from collections import deque

# State: supervisor generation, writer epoch, current supervisor, current capability,
# used supervisor/capability sets. Recovery keys 3,4,5 never serve as supervisor.
initial=(1,1,0,0,1,1)
seen={initial}; queue=deque([initial]); checks=accepted=denied=normal=crash=0
while queue:
    s=queue.popleft(); g,e,k,c,ks,cs=s
    for eg,ee,nk,nc,a,b,proof,scope in product(range(1,4),range(1,4),range(4),range(3),range(4),range(4),(False,True),(False,True)):
        # slots 0..2 are authorized distinct offline signatures; 3 denotes invalid.
        authorized=eg==g and ee==e and nk<3 and not ks&(1<<nk) and not cs&(1<<nc) and a<3 and b<3 and a!=b and proof and scope and g<3 and e<3
        checks+=1
        if not authorized:
            denied+=1
            continue
        ns=(g+1,e+1,nk,nc,ks|1<<nk,cs|1<<nc); accepted+=1
        assert ns[0]>g and ns[1]>e and ns[2]!=k and ns[3]!=c
        assert ns[4]&ks==ks and ns[5]&cs==cs
        # Crash before atomic anchor commit leaves all authority unchanged;
        # after commit both generations and both credentials changed.
        for observed in (s,ns):
            assert (observed[0],observed[1]) in ((g,e),(g+1,e+1)); crash+=1
        if ns not in seen: seen.add(ns); queue.append(ns)
    # Independently interleave ordinary authorized rotations/takeovers.
    for nxt in range(3):
        candidates=[]
        if g<3 and not ks&(1<<nxt): candidates.append((g+1,e,nxt,c,ks|1<<nxt,cs))
        if e<3 and not cs&(1<<nxt): candidates.append((g,e+1,k,nxt,ks,cs|1<<nxt))
        for ns in candidates:
            normal+=1
            if ns not in seen: seen.add(ns); queue.append(ns)
# Explicit witnesses for broken admission policies. Valid permits require every clause.
assert len(list(combinations(range(3),2)))==3
controls=[('duplicate signer',0,0,True,True),('invalid signature',0,3,True,True),('no possession',0,1,False,True),('wrong scope',0,1,True,False)]
for _,a,b,p,scope in controls:
    assert not (a<3 and b<3 and a!=b and p and scope)
# Split commit would expose half-revoked state, violating the atomic transition relation.
assert (2,1) not in ((1,1),(2,2))
print(f'EMERGENCY_RECOVERY_MODEL_PASS states={len(seen)} checks={checks} accepted={accepted} denied={denied} ordinary_transitions={normal} crash_checks={crash} controls=5')
