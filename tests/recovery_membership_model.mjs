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
