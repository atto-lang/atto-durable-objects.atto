"""Bounded interleavings of freeze, pending suffix, ordinary recovery and authority changes.
The trusted anchor transaction is atomic; local writes can precede anchor publication.
No unfreeze operation exists. MACs are abstract, including a valid but untrusted suffix.
"""
from collections import deque

def explore(mutant=None):
    # anchor rank, local rank, frozen rank (-1 means not frozen), writer epoch, lock
    start = (0, 0, -1, 1, False)
    seen = {start}; q = deque([(start, ())]); edges = 0
    while q:
        s, trace = q.popleft(); a,l,f,e,locked = s
        if f >= 0 and a != f:
            return len(seen), edges, trace, s
        out = []
        if not locked:
            if f < 0 or mutant == 'reopen':
                if l > a: out.append(('promote suffix', (l,l,f,e,False)))
                if l < 3: out.append(('begin write', (a,l,f,e,True)))
            if f < 0: out.append(('freeze', (a,l,a,e,False)))
            if e < 3: out.append(('emergency authority replacement', (a,l,-1 if mutant == 'reset' else f,e+1,False)))
            if l < 3: out.append(('offline untrusted suffix', (a,l+1,f,e,False)))
        else:
            out.append(('local commit and anchor publication', (l+1,l+1,f,e,False)))
            out.append(('local commit then crash', (a,l+1,f,e,False)))
            out.append(('abort', (a,l,f,e,False)))
            if mutant == 'nolock' and f < 0: out.append(('freeze without lock', (a,l,a,e,True)))
        for name,n in out:
            edges += 1
            if f >= 0 and n[2] != f:
                return len(seen),edges,trace+(name,),n
            if n not in seen: seen.add(n);q.append((n,trace+(name,)))
    return len(seen),edges,None,None
states,edges,trace,_=explore();assert trace is None
print(f'PASS states={states} edges={edges}')
for m in ('reopen','reset','nolock'):
    _,_,trace,bad=explore(m);assert trace is not None,m
    print(m, ' -> '.join(trace), bad)
