// Standalone host reference; not a production provider or compiled guest.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { DatabaseSync } from 'node:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { spawnSync, fork } from 'node:child_process';
import test from 'node:test';

const hash = value => createHash('sha256').update(JSON.stringify(value), 'utf8').digest('hex');
const genesis = stream => hash(['atto-journal-genesis-v1', stream]);
const digest = (stream, seq, epoch, id, delta, previous) => hash(['atto-journal-event-v1', stream, seq, epoch, id, 'counter.delta.v1', delta, previous]);
const validId = v => typeof v === 'string' && v.length>=1 && v.length<=64 && !/[^A-Za-z0-9_.:-]/.test(v);
const validEpoch = v => Number.isSafeInteger(v) && v > 0 && v <= 0x7fffffff;
const LIMIT = 64;

class Journal {
  constructor(path) {
    this.db = new DatabaseSync(path);
    this.db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000;
      CREATE TABLE IF NOT EXISTS streams(id TEXT PRIMARY KEY, epoch INTEGER NOT NULL CHECK(epoch>0), revision INTEGER NOT NULL CHECK(revision>=0), head TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS events(stream TEXT NOT NULL REFERENCES streams(id), seq INTEGER NOT NULL CHECK(seq>0), epoch INTEGER NOT NULL, op TEXT NOT NULL, delta INTEGER NOT NULL, previous TEXT NOT NULL, digest TEXT NOT NULL, PRIMARY KEY(stream,seq), UNIQUE(stream,op));
      CREATE TABLE IF NOT EXISTS receipts(stream TEXT NOT NULL, op TEXT NOT NULL, request TEXT NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY(stream,op), FOREIGN KEY(stream,seq) REFERENCES events(stream,seq));
      CREATE TABLE IF NOT EXISTS outbox(stream TEXT NOT NULL, op TEXT NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY(stream,op), FOREIGN KEY(stream,seq) REFERENCES events(stream,seq));`);
  }
  close() { this.db.close(); }
  // Trusted single-host controller only; this is NOT distributed election.
  installEpoch(stream, epoch) {
    if (!validId(stream) || !validEpoch(epoch)) throw Error('invalid identity/epoch');
    const r = this.db.prepare('INSERT INTO streams VALUES(?,?,0,?) ON CONFLICT(id) DO UPDATE SET epoch=excluded.epoch WHERE excluded.epoch>streams.epoch').run(stream,epoch,genesis(stream));
    return r.changes === 1;
  }
  append(stream, epoch, revision, id, delta, fault = null) {
    if (!validId(stream) || !validId(id) || !validEpoch(epoch) || !Number.isSafeInteger(revision) || revision < 0 || revision > LIMIT || !Number.isSafeInteger(delta) || Math.abs(delta)>1000) return {status:'INVALID'};
    const request=hash(['atto-journal-command-v1',stream,id,'counter.delta.v1',delta]);
    // BEGIN failure is known not to have started this transaction. Never
    // translate a post-BEGIN commit error into a definite non-commit.
    try { this.db.exec('BEGIN IMMEDIATE'); } catch(e) {
      const primary = Number.isInteger(e?.errcode) ? e.errcode & 255 : -1;
      return {status: primary===5 || primary===6 ? 'BUSY' : 'UNKNOWN'};
    }
    let committed=false;
    try {
      const finish = status => { this.db.exec('ROLLBACK'); return {status}; };
      const s=this.db.prepare('SELECT * FROM streams WHERE id=?').get(stream);
      if(!s || s.epoch!==epoch) return finish('STALE');
      try { this.verifyHistory(stream,s); } catch { return finish('CORRUPT'); }
      const prior=this.db.prepare('SELECT * FROM receipts WHERE stream=? AND op=?').get(stream,id);
      if(prior) {
        if(prior.request!==request) return finish('CONFLICT');
        this.db.exec('ROLLBACK'); return {status:'DUPLICATE',seq:prior.seq};
      }
      if(s.revision!==revision) return finish('REVISION');
      if(revision>=LIMIT) return finish('LIMIT');
      const seq=revision+1;
      const head=digest(stream,seq,epoch,id,delta,s.head);
      this.db.prepare('INSERT INTO events VALUES(?,?,?,?,?,?,?)').run(stream,seq,epoch,id,delta,s.head,head);
      this.db.prepare('INSERT INTO receipts VALUES(?,?,?,?)').run(stream,id,request,seq);
      this.db.prepare('INSERT INTO outbox VALUES(?,?,?)').run(stream,id,seq);
      const updated=this.db.prepare('UPDATE streams SET revision=?,head=? WHERE id=? AND epoch=? AND revision=?').run(seq,head,stream,epoch,revision);
      if(updated.changes!==1) throw Error('CAS failed');
      if(fault==='before') process.kill(process.pid,'SIGKILL'); // test-only fault injection
      this.db.exec('COMMIT'); committed=true;
      if(fault==='after') process.kill(process.pid,'SIGKILL'); // committed, reply lost
      return {status:'COMMITTED',seq};
    } catch(e) {
      if(!committed) { try { this.db.exec('ROLLBACK'); } catch {} }
      // Conservatively classify any transaction exception as unresolved.
      return {status:'UNKNOWN'};
    }
  }
  verifyHistory(stream,s) {
    if(!s || !validEpoch(s.epoch) || !Number.isSafeInteger(s.revision) || s.revision<0 || s.revision>LIMIT) throw Error('invalid head');
    const rows=this.db.prepare('SELECT * FROM events WHERE stream=? ORDER BY seq LIMIT ?').all(stream,LIMIT+1);
    if(rows.length!==s.revision) throw Error('missing event');
    const receipts=this.db.prepare('SELECT * FROM receipts WHERE stream=? ORDER BY seq LIMIT ?').all(stream,LIMIT+1);
    const outbox=this.db.prepare('SELECT * FROM outbox WHERE stream=? ORDER BY seq LIMIT ?').all(stream,LIMIT+1);
    if(receipts.length!==rows.length || outbox.length!==rows.length) throw Error('missing receipt or effect');
    let previous=genesis(stream), value=0, lastEpoch=0;
    for(const [i,e] of rows.entries()) {
      if(e.seq!==i+1 || !validEpoch(e.epoch) || e.epoch<lastEpoch || e.epoch>s.epoch || !validId(e.op) || !Number.isSafeInteger(e.delta) || Math.abs(e.delta)>1000 || e.previous!==previous || e.digest!==digest(stream,e.seq,e.epoch,e.op,e.delta,previous)) throw Error('corrupt history');
      const receipt=receipts[i], effect=outbox[i];
      if(receipt.seq!==e.seq || receipt.op!==e.op || receipt.request!==hash(['atto-journal-command-v1',stream,e.op,'counter.delta.v1',e.delta]) || effect.seq!==e.seq || effect.op!==e.op) throw Error('corrupt receipt or effect');
      previous=e.digest; lastEpoch=e.epoch; value+=e.delta;
    }
    if(previous!==s.head) throw Error('invalid head digest');
    return {value,revision:s.revision};
  }
  recover(stream) {
    if(!validId(stream)) throw Error('invalid stream');
    this.db.exec('BEGIN');
    try {
      const result=this.verifyHistory(stream,this.db.prepare('SELECT * FROM streams WHERE id=?').get(stream));
      this.db.exec('COMMIT'); return result;
    } catch(e) { try { this.db.exec('ROLLBACK'); } catch {} throw e; }
  }
  counts(stream) {
    return ['events','receipts','outbox'].map(t=>this.db.prepare(`SELECT count(*) AS n FROM ${t} WHERE stream=?`).get(stream).n);
  }
}

function withJournal(fn) {
  const dir=mkdtempSync(join(tmpdir(),'atto-journal-'));
  const path=join(dir,'journal.db'); let j=new Journal(path);
  try { fn(j,path,()=>{j.close();j=new Journal(path);return j;}); }
  finally { j.close(); rmSync(dir,{recursive:true,force:true}); }
}
// Start independent processes behind an IPC barrier; each opens its own
// SQLite connection. No in-process Promise scheduling masquerading as a race.
async function race(path, commands) {
  const children=[];
  try {
    const tasks=commands.map(command=>{
      const child=fork(fileURLToPath(import.meta.url),['race-child',path],{stdio:['ignore','ignore','ignore','ipc']});
      children.push(child);
      let readyResolve, resultResolve, reject;
      const ready=new Promise(r=>{readyResolve=r;});
      const result=new Promise((r,j)=>{resultResolve=r;reject=j;});
      let output;
      child.on('message',msg=>{
        if(msg?.ready===true)readyResolve();
        else if(msg?.result)output=msg.result;
      });
      child.on('error',reject);
      child.on('exit',(code,signal)=>{
        if(code===0 && output)resultResolve(output);
        else reject(Error('race child failed: '+code+'/'+signal));
      });
      return {child,ready,result,command};
    });
    const completed=Promise.all(tasks.map(t=>t.result));
    // Observe early child failures even before the ready barrier completes.
    const earlyFailure=completed.then(()=>{throw Error('children exited before barrier');});
    let timer;
    const deadline=new Promise((_,reject)=>{timer=setTimeout(()=>reject(Error('race timed out')),15000);});
    try {
      await Promise.race([Promise.all(tasks.map(t=>t.ready)),earlyFailure,deadline]);
      for(const t of tasks)t.child.send(t.command);
      return await Promise.race([completed,deadline]);
    } finally {clearTimeout(timer);}
  } finally {
    await Promise.all(children.map(child=>{
      if(child.exitCode!==null || child.signalCode!==null)return Promise.resolve();
      return new Promise(resolve=>{child.once('exit',resolve);child.kill('SIGKILL');});
    }));
  }
}
async function withRaceJournal(fn) {
  const dir=mkdtempSync(join(tmpdir(),'atto-journal-race-'));
  const path=join(dir,'journal.db'); const j=new Journal(path);
  try { await fn(j,path); } finally {j.close();rmSync(dir,{recursive:true,force:true});}
}
if(process.argv[2]==='race-child') {
  const j=new Journal(process.argv[3]);
  process.once('message',command=>{
    let result;
    if(command.kind==='rotate') result={installed:j.installEpoch('s',command.epoch)};
    else if(command.kind==='append') result=j.append('s',command.epoch,command.revision,command.id,command.delta);
    else throw Error('unknown race operation');
    j.close();
    process.send({result},()=>process.disconnect());
  });
  process.send({ready:true});
} else if(process.argv[2]==='child') {
  const j=new Journal(process.argv[3]); j.append('tenant.account',1,0,'op1',7,process.argv[4]);
  throw Error('fault hook failed to kill child');
} else {
  test('durable append, restart, exact retry and payload conflict',()=>withJournal((j,p,reopen)=>{
    assert(j.installEpoch('s',1));
    assert.deepEqual(j.append('s',1,0,'a',7),{status:'COMMITTED',seq:1});
    j=reopen(); assert.deepEqual(j.recover('s'),{value:7,revision:1});
    assert.deepEqual(j.append('s',1,0,'a',7),{status:'DUPLICATE',seq:1});
    assert.equal(j.append('s',1,0,'a',8).status,'CONFLICT'); assert.deepEqual(j.counts('s'),[1,1,1]);
  }));
  test('revision CAS, epoch fencing, failover receipt and stream isolation',()=>withJournal(j=>{
    j.installEpoch('s',1); j.installEpoch('t',1); j.append('s',1,0,'a',7);
    assert.equal(j.append('s',1,0,'b',8).status,'REVISION'); assert(j.installEpoch('s',2)); assert(!j.installEpoch('s',1));
    assert.equal(j.append('s',1,1,'a',7).status,'STALE'); assert.equal(j.append('s',1,1,'b',8).status,'STALE');
    assert.deepEqual(j.append('s',2,0,'a',7),{status:'DUPLICATE',seq:1});
    assert.equal(j.append('t',1,0,'a',8).status,'COMMITTED'); assert.deepEqual(j.recover('s'),{value:7,revision:1}); assert.deepEqual(j.recover('t'),{value:8,revision:1});
  }));
  for(const phase of ['before','after']) test('SIGKILL '+phase+' commit',()=>withJournal((j,path,reopen)=>{
    j.installEpoch('tenant.account',1);
    const r=spawnSync(process.execPath,[fileURLToPath(import.meta.url),'child',path,phase],{timeout:10000});
    assert.equal(r.signal,'SIGKILL',String(r.stderr));
    j=reopen(); const committed=phase==='after';
    assert.deepEqual(j.counts('tenant.account'),committed?[1,1,1]:[0,0,0]);
    assert.deepEqual(j.recover('tenant.account'),{value:committed?7:0,revision:committed?1:0});
    assert.equal(j.append('tenant.account',1,0,'op1',7).status,committed?'DUPLICATE':'COMMITTED');
    assert.deepEqual(j.counts('tenant.account'),[1,1,1]);
  }));
  test('corruption refuses replay',()=>withJournal(j=>{
    j.installEpoch('s',1);j.append('s',1,0,'a',7);j.append('s',1,1,'b',8);
    j.db.prepare('UPDATE events SET delta=99 WHERE stream=? AND seq=1').run('s');
    assert.throws(()=>j.recover('s'),/corrupt history/);
    assert.equal(j.append('s',1,2,'c',1).status,'CORRUPT');
  }));
  test('missing receipt or effect fails closed',()=>withJournal(j=>{
    j.installEpoch('s',1);j.append('s',1,0,'a',7);
    j.db.prepare('DELETE FROM outbox WHERE stream=?').run('s');
    assert.throws(()=>j.recover('s'),/missing receipt or effect/);
    assert.equal(j.append('s',1,0,'a',7).status,'CORRUPT');
    assert.deepEqual(j.counts('s'),[1,1,0]);
  }));
  test('bounded admission and no partial writes',()=>withJournal(j=>{
    j.installEpoch('s',1);assert.equal(j.append('s',1,0,'a',1001).status,'INVALID');
    for(let i=0;i<LIMIT;i++)assert.equal(j.append('s',1,i,'op'+i,1).status,'COMMITTED');
    assert.equal(j.append('s',1,LIMIT,'overflow',1).status,'LIMIT');assert.deepEqual(j.counts('s'),[LIMIT,LIMIT,LIMIT]);
    assert.deepEqual(j.recover('s'),{value:LIMIT,revision:LIMIT});
  }));

  test('two independent writers racing same revision commit exactly one event',async()=>withRaceJournal(async(j,path)=>{
    j.installEpoch('s',1);
    const results=await race(path,[
      {kind:'append',epoch:1,revision:0,id:'a',delta:7},
      {kind:'append',epoch:1,revision:0,id:'b',delta:8}
    ]);
    assert.deepEqual(results.map(r=>r.status).sort(),['COMMITTED','REVISION']);
    assert.deepEqual(j.counts('s'),[1,1,1]);
    assert.deepEqual(j.recover('s'),{value:results[0].status==='COMMITTED'?7:8,revision:1});
  }));
  test('concurrent duplicate commands produce exactly one logical effect',async()=>withRaceJournal(async(j,path)=>{
    j.installEpoch('s',1);
    const command={kind:'append',epoch:1,revision:0,id:'a',delta:7};
    const results=await race(path,[command,command]);
    assert.deepEqual(results.map(r=>r.status).sort(),['COMMITTED','DUPLICATE']);
    assert(results.every(r=>r.seq===1));
    assert.deepEqual(j.counts('s'),[1,1,1]);
  }));
  test('epoch rotation racing old append has only legal serialized outcomes',async()=>withRaceJournal(async(j,path)=>{
    j.installEpoch('s',1);
    const [append,rotate]=await race(path,[
      {kind:'append',epoch:1,revision:0,id:'a',delta:7},
      {kind:'rotate',epoch:2}
    ]);
    assert.equal(rotate.installed,true);
    assert(['COMMITTED','STALE'].includes(append.status));
    const committed=append.status==='COMMITTED';
    assert.deepEqual(j.recover('s'),{value:committed?7:0,revision:committed?1:0});
    assert.equal(j.append('s',1,0,'a',7).status,'STALE');
    assert.equal(j.append('s',2,0,'a',7).status,committed?'DUPLICATE':'COMMITTED');
    assert.deepEqual(j.counts('s'),[1,1,1]);
  }));
  test('lock contention at BEGIN returns BUSY without mutating durable state',()=>withJournal((j,path)=>{
    j.installEpoch('s',1);
    const other=new Journal(path);
    try {
      other.db.exec('PRAGMA busy_timeout=25');
      j.db.exec('BEGIN IMMEDIATE');
      try {assert.equal(other.append('s',1,0,'a',7).status,'BUSY');}
      finally {j.db.exec('ROLLBACK');}
      assert.deepEqual(j.counts('s'),[0,0,0]);
      assert.equal(other.append('s',1,0,'a',7).status,'COMMITTED');
      assert.deepEqual(j.counts('s'),[1,1,1]);
    } finally {other.close();}
  }));
}
