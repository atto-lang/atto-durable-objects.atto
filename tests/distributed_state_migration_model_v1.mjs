// Independent bounded state transition model for distributed-state-v0.
// No network, cryptography, actual storage, or compiler runtime is exercised.
function run(){
 const assert=(v,m)=>{if(!v)throw Error(m)};
 const scope="cluster/tenant/ns/actor/incarnation-1";
 const initial={scope,epoch:1,owner:"a",index:0,value:0,receipts:{},outbox:[]};
 const members=["a","b","c"];
 // Abstract authenticated and durable acknowledgement records; cryptography, Raft and fsync are outside this model.
 const tuple=(s,c)=>JSON.stringify([s.scope,s.epoch,s.owner,s.index+1,c.id,c.delta]);
 const certify=(s,c,mask)=>members.filter((_,i)=>mask&(1<<i)).map(v=>({v,tuple:tuple(s,c),durable:true}));
 const quorum=(acks,t)=>Array.isArray(acks)&&acks.every(a=>a&&members.includes(a.v)&&a.durable===true&&a.tuple===t)&&new Set(acks.map(a=>a.v)).size===acks.length&&acks.length>=2;
 const key=c=>JSON.stringify([c.scope,c.id]);
 function apply(s,c,acks,mutant=""){
   if(c.scope!==s.scope||!["x","y"].includes(c.id)||![-1,1].includes(c.delta))return [s,"bad-command"];
   if(mutant!=="no-fence"&&(c.epoch!==s.epoch||c.owner!==s.owner))return [s,"stale"];
   const old=s.receipts[key(c)];
   if(old&&mutant!=="no-dedup")return [s,old.delta===c.delta?"duplicate":"conflict"];
   if(mutant!=="no-quorum"&&!quorum(acks,tuple(s,c)))return [s,"no-quorum"];
   const value=s.value+c.delta;
   return [{...s,index:s.index+1,value,receipts:{...s.receipts,[key(c)]:{delta:c.delta,value}},outbox:[...s.outbox,key(c)]},"committed"];
 }
 const snapshot=s=>JSON.stringify([s.scope,s.epoch,s.index,s.value,Object.entries(s.receipts).sort(),s.outbox]);
 function migrate(s,proof,dest,acks,mutant=""){
   if(!members.includes(dest)||dest===s.owner||s.epoch>=3)return [s,"bad-destination"];
   if(mutant!=="no-snapshot"&&(proof.scope!==s.scope||proof.index!==s.index||proof.epoch!==s.epoch||proof.image!==snapshot(s)||proof.dest!==dest))return [s,"bad-snapshot"];
   const t=JSON.stringify(["migration",s.scope,s.epoch,s.index,s.owner,dest,snapshot(s)]);
   if(!quorum(acks,t))return [s,"no-quorum"];
   return [{...s,epoch:s.epoch+1,owner:dest},"migrated"];
 }
 const proof=(s,dest)=>({scope:s.scope,index:s.index,epoch:s.epoch,image:snapshot(s),dest});
 const migrationAcks=(s,dest,mask)=>members.filter((_,i)=>mask&(1<<i)).map(v=>({v,durable:true,tuple:JSON.stringify(["migration",s.scope,s.epoch,s.index,s.owner,dest,snapshot(s)])}));
 let transitions=0,states=0,commandCases=0,migrationCases=0,mutants=0,depths=[];
 const stateKey=s=>JSON.stringify([s.scope,s.epoch,s.owner,s.index,s.value,Object.entries(s.receipts).sort(),s.outbox]);
 const seen=new Map([[stateKey(initial),initial]]);let frontier=[initial];
 for(let depth=0;depth<5;depth++){
   const next=[];
   function visit(s,t,status){
     transitions++;assert(t.index===Object.keys(t.receipts).length,"receipt conservation");
     assert(t.index===t.outbox.length&&new Set(t.outbox).size===t.outbox.length,"outbox conservation");
     assert(t.value===Object.values(t.receipts).reduce((n,r)=>n+r.delta,0),"state/receipt conservation");
     assert(t.epoch>=s.epoch&&t.index>=s.index,"monotonic epoch/index");
     if(!["committed","migrated"].includes(status))assert(s===t,"rejection/duplicate atomicity");
     const k=stateKey(t);if(!seen.has(k)){seen.set(k,t);next.push(t)}
   }
   for(const s of frontier){
     states++;
     for(const id of ["x","y"])for(const delta of [-1,1])for(const actor of [scope,"other/incarnation"])for(const epoch of [s.epoch,s.epoch-1])for(const owner of members)for(let mask=0;mask<8;mask++){
       const c={id,delta,scope:actor,epoch,owner};
       const [t,status]=apply(s,c,certify(s,c,mask));
       const old=s.receipts[key(c)];
       const expected=actor!==scope?"bad-command":epoch!==s.epoch||owner!==s.owner?"stale":old?(old.delta===delta?"duplicate":"conflict"):[3,5,6,7].includes(mask)?"committed":"no-quorum";
       assert(status===expected,"command admission mismatch");visit(s,t,status);commandCases++;
     }
     for(const dest of members)for(let mask=0;mask<8;mask++)for(const variant of ["valid","wrong-scope","old-index","old-epoch","corrupt-image","wrong-dest"]){
       const p=proof(s,dest);
       if(variant==="wrong-scope")p.scope="other";
       if(variant==="old-index")p.index--;
       if(variant==="old-epoch")p.epoch--;
       if(variant==="corrupt-image")p.image+="!";
       if(variant==="wrong-dest")p.dest="unknown";
       const [t,status]=migrate(s,p,dest,migrationAcks(s,dest,mask));
       const expected=dest===s.owner||s.epoch>=3?"bad-destination":variant!=="valid"?"bad-snapshot":[3,5,6,7].includes(mask)?"migrated":"no-quorum";
       assert(status===expected,"migration admission mismatch");if(status==="migrated")assert(t.owner===dest&&t.epoch===s.epoch+1&&t.index===s.index&&t.value===s.value&&t.receipts===s.receipts,"migration preserves state");
       visit(s,t,status);migrationCases++;
     }
     const c={scope,id:"x",delta:1,epoch:s.epoch,owner:s.owner};
     const receipts=certify(s,c,3);
     assert(!quorum([receipts[0],receipts[0]],tuple(s,c)),"duplicate voter");
     assert(!quorum(receipts,tuple(s,{...c,delta:-1})),"payload substitution");
     assert(!quorum(receipts,tuple({...s,scope:"other"},c)),"scope substitution");
     assert(!quorum(receipts,tuple({...s,epoch:s.epoch+1},c)),"epoch substitution");
     assert(!quorum(receipts.map(a=>({...a,durable:false})),tuple(s,c)),"volatile ack");
   }
   depths.push({depth,expanded:frontier.length,newStates:next.length});frontier=next;
 }
 const c={scope,id:"x",delta:1,epoch:1,owner:"a"}, good=certify(initial,c,3);
 const [committed]=apply(initial,c,good);
 assert(apply(initial,c,[],"no-quorum")[1]==="committed"&&apply(initial,c,[])[1]==="no-quorum","quorum mutant");mutants++;
 const [moved]=migrate(initial,proof(initial,"b"),"b",migrationAcks(initial,"b",3));
 assert(apply(moved,c,certify(moved,c,3),"no-fence")[1]==="committed"&&apply(moved,c,certify(moved,c,3))[1]==="stale","fence mutant");mutants++;
 assert(apply(committed,c,certify(committed,c,3),"no-dedup")[0].index===2&&apply(committed,c,certify(committed,c,3))[1]==="duplicate","dedup mutant");mutants++;
 const oldProof=proof(initial,"b");
 assert(migrate(committed,oldProof,"b",migrationAcks(committed,"b",3),"no-snapshot")[1]==="migrated"&&migrate(committed,oldProof,"b",migrationAcks(committed,"b",3))[1]==="bad-snapshot","snapshot mutant");mutants++;
 return {status:"PASS",statesDiscovered:seen.size,statesExpanded:states,transitions,commandCases,migrationCases,certificateRejectionChecks:states*5,defectiveControls:mutants,depths,scope:"bounded atomic reference, NOT Raft, real storage, or compiled guest evidence"};
}
console.log(JSON.stringify(run()));

function checkHistories(){
 // Atomic counter/receipt reference; a pending request may or may not have taken effect.
 // Real time order is response-before-invocation, NOT reply order.
 const assert=(v,m)=>{if(!v)throw Error(m)};
 function linearizable(h){
   const candidates=h.filter(o=>o.inv!==undefined);
   function search(remaining,state,receipts){
     if(!remaining.some(o=>o.ret!==undefined))return true;
     for(const o of remaining){
       if(remaining.some(p=>p!==o&&p.ret!==undefined&&p.ret<o.inv))continue;
       const rest=remaining.filter(p=>p!==o);
       let next=state, rs={...receipts}, result;
       if(o.kind==="read")result=state;
       else if(Object.hasOwn(rs,o.id))result=rs[o.id].delta===o.delta?rs[o.id].result:"conflict";
       else{next+=o.delta;result=next;rs[o.id]={delta:o.delta,result};}
       if(o.ret!==undefined&&o.result!==result)continue;
       if(search(rest,next,rs))return true;
     }
     return false;
   }
   return search(candidates,0,{});
 }
 let histories=0,pendingHistories=0,completedHistories=0,leaves=0;
 for(const ids of [["x","x"],["x","y"]])for(const d1 of [-1,1])for(const d2 of [-1,1]){
   const ops=[{kind:"write",id:ids[0],delta:d1},{kind:"write",id:ids[1],delta:d2},{kind:"read"}];
   function explore(stage,h,s,receipts,clock){
     if(stage.every(x=>x===3)){
       leaves++;histories++;if(h.some(o=>o.ret===undefined))pendingHistories++;else completedHistories++;
       assert(linearizable(h),"atomic reference emitted non-linearizable history");return;
     }
     for(let i=0;i<3;i++){
       const st=stage[i],o=ops[i];
       if(st===3)continue;
       const advance=(newStage,newHistory,newState,newReceipts)=>{
         const p=stage.slice();p[i]=newStage;
         explore(p,newHistory,newState,newReceipts,clock+1);
       };
       const set=changes=>h.map((x,j)=>j===i?{...x,...changes}:x);
       if(st===0)advance(1,set({inv:clock}),s,receipts);
       if(st===1){
         // Crash/loss before the atomic point: pending invocation, no mutation.
         advance(3,h,s,receipts);
         let next=s,rs={...receipts},result;
         if(o.kind==="read")result=s;
         else if(Object.hasOwn(rs,o.id))result=rs[o.id].delta===o.delta?rs[o.id].result:"conflict";
         else{next+=o.delta;result=next;rs[o.id]={delta:o.delta,result};}
         advance(2,set({observed:result}),next,rs);
       }
       if(st===2){
         // Lost reply after atomic publication.
         advance(3,h,s,receipts);
         advance(3,set({ret:clock,result:h[i].observed}),s,receipts);
       }
     }
   }
   explore([0,0,0],ops,0,{},0);
 }
 const w=(id,delta,inv,ret,result)=>({kind:"write",id,delta,inv,ret,result});
 const r=(inv,ret,result)=>({kind:"read",inv,ret,result});
 const positives=[
   [w("x",1,0,undefined,undefined),r(2,3,1)],
   [w("x",1,0,undefined,undefined),r(2,3,0)],
   [w("x",1,0,4,1),r(1,2,0)],
   [w("x",1,0,4,1),w("x",1,1,3,1),r(5,6,1)]
 ];
 const negatives=[
   [w("x",1,0,1,1),r(2,3,0)],
   [r(0,1,1)],
   [w("x",1,0,1,1),w("x",1,2,3,2),r(4,5,2)],
   [w("x",1,0,1,1),w("x",-1,2,3,0)],
   [w("x",1,0,1,1),w("y",1,2,3,1)],
   [w("x",1,2,3,1),r(0,1,1)]
 ];
 for(const h of positives)assert(linearizable(h),"valid control rejected");
 for(const h of negatives)assert(!linearizable(h),"invalid control accepted");
 return {status:"PASS",histories,pendingHistories,completedHistories,positiveControls:positives.length,negativeControls:negatives.length,scope:"bounded 3-operation atomic-reference histories, not runtime or network evidence"};
}
console.log(JSON.stringify(checkHistories()));
