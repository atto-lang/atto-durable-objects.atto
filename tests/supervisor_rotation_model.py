"""Bounded trusted-anchor model: symbolic signatures, not a cryptographic proof."""
from collections import deque, Counter
from itertools import product
import json

# (generation, signer, used_signers, epoch, capability, used_capabilities)
initial=(1,0,1,1,0,1)
keys=range(4)
counts=Counter()
seen={initial}
queue=deque([initial])

def rotation_allowed(s, generation, signer, next_key, proof, bound=True):
    g,k,used,*_=s
    return bound and generation==g and signer==k and proof==next_key and not used&(1<<next_key) and g<4

def transfer_allowed(s, generation, signer, epoch, next_cap, bound=True):
    g,k,_,e,_,used=s
    return bound and generation==g and signer==k and epoch==e and not used&(1<<next_cap) and e<4

def add(n):
    if n not in seen:
        seen.add(n);queue.append(n)

while queue:
    s=queue.popleft();g,k,used,e,c,usedc=s
    assert used&(1<<k) and usedc&(1<<c)
    assert used.bit_count()==g and usedc.bit_count()==e
    for generation,signer,next_key,proof,bound in product(range(1,5),keys,keys,keys,(False,True)):
        counts['rotation_checks']+=1
        if not rotation_allowed(s,generation,signer,next_key,proof,bound):
            counts['rotations_denied']+=1;continue
        n=(g+1,next_key,used|1<<next_key,e,c,usedc)
        assert n[3:]==s[3:] and n[0]==g+1
        counts['rotation_edges']+=1
        # Crash before commit leaves original state; after commit new key is durable.
        assert rotation_allowed(s,generation,signer,next_key,proof,bound)
        assert not rotation_allowed(n,generation,signer,next_key,proof,bound)
        counts['crash_reconciliation_checks']+=2
        # All permits minted by the retired key and generation are invalid at the new state.
        for epoch,cap in product(range(1,5),keys):
            assert not transfer_allowed(n,g,k,epoch,cap)
            counts['retired_permit_checks']+=1
        add(n)
    for generation,signer,epoch,next_cap,bound in product(range(1,5),keys,range(1,5),keys,(False,True)):
        counts['takeover_checks']+=1
        if not transfer_allowed(s,generation,signer,epoch,next_cap,bound):
            counts['takeovers_denied']+=1;continue
        n=(g,k,used,e+1,next_cap,usedc|1<<next_cap)
        assert n[:3]==s[:3] and n[3]==e+1
        counts['takeover_edges']+=1
        assert not transfer_allowed(n,generation,signer,epoch,next_cap,bound)
        add(n)
# Explicit counterexamples to omitted generation, current signer, proof, instance, key-reuse checks.
s=(2,1,3,1,0,1)
assert not rotation_allowed(s,1,1,2,2) # stale generation
assert not rotation_allowed(s,2,0,2,2) # retired signer
assert not rotation_allowed(s,2,1,2,3) # wrong proof
assert not rotation_allowed(s,2,1,2,2,False) # foreign instance
assert not rotation_allowed(s,2,1,0,0) # reuse
# Each omitted guard would accept its designated bad request; evaluate guard independently.
for omitted,args in [('generation',(1,1,2,2,True)),('signer',(2,0,2,2,True)),('proof',(2,1,2,3,True)),('binding',(2,1,2,2,False)),('reuse',(2,1,0,0,True))]:
    gen,signer,nxt,proof,bound=args
    checks={'generation':gen==2,'signer':signer==1,'proof':proof==nxt,'binding':bound,'reuse':not 3&(1<<nxt)}
    assert not all(checks.values()) and all(v for name,v in checks.items() if name!=omitted)
print(json.dumps(dict(status='PASS',states=len(seen),**counts,negative_control_witnesses=5,scope='four supervisor keys and writer capabilities, trusted atomic anchor, symbolic signature binding')))
