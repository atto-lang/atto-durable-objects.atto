"""Bounded symbolic Ed25519/capability authorization; cryptography abstracted.
Anchor transaction is trusted, atomic and nonrollbackable. No raw DB access.
"""
from itertools import product
from collections import deque
import json
# epoch, current capability, used capabilities; fixed anchor identity A.
start=(1,0,frozenset({0}))
seen={start}; queue=deque([start]); counts=dict(admission=0,denied_admission=0,permit_checks=0,denied_permits=0,accepted_transfers=0,replay_denials=0,wrong_instance_denials=0,reuse_denials=0,invalid_signature_denials=0)
while queue:
    s=queue.popleft(); e,c,used=s
    for supplied_epoch,token in product(range(1,5),range(4)):
        allowed=supplied_epoch==e and token==c
        counts['admission']+=1; counts['denied_admission']+=not allowed
        assert not allowed or token==c and supplied_epoch==e
    for pe,next_c,instance,signed,scope,altered in product(range(1,5),range(4),['A','B'],[False,True],['scope','other'],[False,True]):
        counts['permit_checks']+=1
        valid_signature=signed and scope=='scope' and not altered
        allowed=pe==e and instance=='A' and valid_signature and next_c not in used and e<4
        if not allowed:
            counts['denied_permits']+=1
            counts['replay_denials']+=pe<e
            counts['wrong_instance_denials']+=instance!='A'
            counts['reuse_denials']+=next_c in used
            counts['invalid_signature_denials']+=not valid_signature
            continue
        ns=(e+1,next_c,used|{next_c})
        assert ns[0]>e and ns[1] not in used and used<ns[2]
        assert ns[1]!=c
        counts['accepted_transfers']+=1
        if ns not in seen:seen.add(ns);queue.append(ns)
# Mutation witnesses: the correct guard denies, each omitted check admits.
def admit(epoch, token, current_epoch, current_token, omit_token=False):
    return epoch==current_epoch and (omit_token or token==current_token)
def transfer(epoch, current_epoch, instance, signed, nxt, used, omit=None):
    return ((omit=='cas' or epoch==current_epoch) and
            (omit=='instance' or instance=='A') and
            (omit=='signature' or signed) and
            (omit=='reuse' or nxt not in used) and current_epoch<4)
assert not admit(2,0,2,1) and admit(2,0,2,1,True)
for omitted,args in [('signature',(1,1,'A',False,1,{0})),
                     ('instance',(1,1,'B',True,1,{0})),
                     ('reuse',(2,2,'A',True,0,{0,1})),
                     ('cas',(1,2,'A',True,2,{0,1}))]:
    assert not transfer(*args) and transfer(*args,omit=omitted), omitted
print(json.dumps(dict(status='PASS',states=len(seen),**counts,negative_control_witnesses=5,scope='four epochs/capabilities; symbolic signature, trusted atomic anchor')))
