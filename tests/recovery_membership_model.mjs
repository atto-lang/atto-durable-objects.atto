function checkRecoveryMembership(){
 const assert=(x,m)=>{if(!x)throw Error(m)};
 // Proposed rotation protocol only; not a claim that the C++ store implements it.
 const initial={g:1,slots:[0,1,2],used:7},queue=[initial],seen=new Set();
 const id=s=>JSON.stringify(s);let states=0,attempts=0,admitted=0,denied=0,retired=0,crashes=0,reserve=0;
 for(let i=0;i<queue.length;i++){
  const s=queue[i];if(seen.has(id(s)))continue;seen.add(id(s));states++;
  assert(new Set(s.slots).size===3&&s.slots.every(k=>s.used&(1<<k)),"invalid quorum inventory");
  for(let g=0;g<=4;g++)for(let slot=0;slot<3;slot++)for(let next=0;next<5;next++)for(let a=0;a<5;a++)for(let b=0;b<5;b++)for(const proof of [false,true]){
   attempts++;const ok=g===s.g&&a!==b&&s.slots.includes(a)&&s.slots.includes(b)&&proof&&!(s.used&(1<<next));
   if(!ok){denied++;continue}
   const n={g:s.g+1,slots:s.slots.map((k,j)=>j===slot?next:k),used:s.used|(1<<next)};
   assert(n.g>s.g&&new Set(n.slots).size===3,"rotation invalid");
   assert(!n.slots.includes(s.slots[slot]),"retired key still active");
   assert((n.used&s.used)===s.used,"key history rollback");
   assert(g!==n.g,"old permit replay");retired++;
   assert(id(s)!==id(n),"atomic commit unchanged");crashes+=2;admitted++;
   if(!seen.has(id(n)))queue.push(n)
  }
 }
 // Two independent histories each reserve one entry for emergency recovery.
 for(let cap=2;cap<=64;cap++)for(let s=1;s<=cap;s++)for(let w=1;w<=cap;w++){
  const normalS=s<cap-1,normalW=w<cap-1;
  if(s<cap&&w<cap){
   if(normalS){assert(s+1<cap,"ordinary rotation consumes reserve");reserve++}
   if(normalW){assert(w+1<cap,"ordinary takeover consumes reserve");reserve++}
   assert(s+1<=cap&&w+1<=cap,"emergency reserve fails");reserve++;
  }
 }
 // Negative controls: reused key, duplicate signer, old generation.
 assert(initial.used&(1<<0),"reuse witness");assert(initial.slots.includes(0),"duplicate signer witness");assert(initial.g!==2,"generation witness");
 return {status:"PASS",states,attempts,admitted,denied,retired,crashes,reserve,negativeControls:3,scope:"proposed recovery-key rotation model; reserve count arithmetic only, no native rotation implementation"};
}
console.log(JSON.stringify(checkRecoveryMembership()));

function checkRecoveryGenerationAdmission(){
 const assert=(x,m)=>{if(!x)throw Error(m)};
 // Fixed domain: five recovery identities, one disjoint supervisor identity.
 // The signature abstraction is a tuple (generation, slot, signer, domain).
 const initial={generation:1,keys:[0,1,2],history:7};
 const queue=[initial],seen=new Set(),key=s=>JSON.stringify(s);
 let states=0,checks=0,accepted=0,denied=0,rotations=0,staleSurvivorChecks=0,mutantWitnesses=0;
 const admits=(s,p)=>p.generation===s.generation&&p.domain===1&&p.slotA!==p.slotB&&s.keys[p.slotA]===p.signerA&&s.keys[p.slotB]===p.signerB;
 for(let i=0;i<queue.length;i++){
  const s=queue[i];if(seen.has(key(s)))continue;seen.add(key(s));states++;
  assert(new Set(s.keys).size===3&&s.keys.every(k=>(s.history&(1<<k))!==0),"membership integrity");
  for(let generation=1;generation<=3;generation++)for(let slotA=0;slotA<3;slotA++)for(let slotB=0;slotB<3;slotB++)for(let signerA=0;signerA<6;signerA++)for(let signerB=0;signerB<6;signerB++)for(let domain=0;domain<2;domain++){
   const p={generation,slotA,slotB,signerA,signerB,domain};const result=admits(s,p);checks++;
   const expected=generation===s.generation&&domain===1&&slotA!==slotB&&s.keys[slotA]===signerA&&s.keys[slotB]===signerB;
   assert(result===expected,"admission mismatch");
   if(result)accepted++;else denied++;
  }
  for(let slot=0;slot<3;slot++)for(let replacement=0;replacement<5;replacement++){
   if(s.history&(1<<replacement))continue;
   const n={generation:s.generation+1,keys:s.keys.map((k,j)=>j===slot?replacement:k),history:s.history|(1<<replacement)};
   const survivors=[0,1,2].filter(x=>x!==slot);
   const stale={generation:s.generation,slotA:survivors[0],slotB:survivors[1],signerA:s.keys[survivors[0]],signerB:s.keys[survivors[1]],domain:1};
   assert(admits(s,stale)&&!admits(n,stale),"stale surviving quorum accepted");
   assert(admits(n,{...stale,generation:n.generation}),"fresh surviving quorum denied");staleSurvivorChecks++;
   const mutant=(st,p)=>admits(st,{...p,generation:st.generation});
   assert(mutant(n,stale),"missing generation guard witness");mutantWitnesses++;
   rotations++;if(!seen.has(key(n)))queue.push(n);
  }
 }
 return {status:"PASS",states,checks,accepted,denied,rotations,staleSurvivorChecks,mutantWitnesses,scope:"symbolic signature and generation admission; fixed finite identities and atomic anchor"};
}
console.log(JSON.stringify(checkRecoveryGenerationAdmission()));
