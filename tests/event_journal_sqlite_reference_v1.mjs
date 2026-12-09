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
const MAX_BATCH = 8;
// v1 stores whole units. v2 stores thousandths, but this bounded reducer
// admits only lossless whole-unit conversion. Neither format rewrites history.
const upcast = (version,raw) => {
  if(!Number.isSafeInteger(raw))throw Error('invalid event payload');
  if(version===1 && Math.abs(raw)<=1000)return raw;
  if(version===2 && Math.abs(raw)<=1000000 && raw%1000===0)return raw/1000;
  throw Error('unsupported schema or nonintegral event');
};
const eventDigest = (stream,seq,epoch,id,version,raw,previous) => version===1
  ? digest(stream,seq,epoch,id,raw,previous)
  : hash(['atto-journal-event-v2',stream,seq,epoch,id,'counter.delta.v2',raw,previous]);
const requestDigest = (stream,id,events) => events.every(e=>e[0]===1)
  ? hash(['atto-journal-command-batch-v2',stream,id,'counter.delta.v1',events.map(e=>e[1])])
  : hash(['atto-journal-command-versioned-v3',stream,id,events]);

const V2_DDL = `CREATE TABLE streams(id TEXT PRIMARY KEY, epoch INTEGER NOT NULL CHECK(epoch>0), revision INTEGER NOT NULL CHECK(revision>=0), head TEXT NOT NULL);
CREATE TABLE events(stream TEXT NOT NULL REFERENCES streams(id), seq INTEGER NOT NULL CHECK(seq>0), epoch INTEGER NOT NULL, op TEXT NOT NULL, delta INTEGER NOT NULL, previous TEXT NOT NULL, digest TEXT NOT NULL, PRIMARY KEY(stream,seq));
CREATE TABLE receipts(stream TEXT NOT NULL, op TEXT NOT NULL, request TEXT NOT NULL, first_seq INTEGER NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY(stream,op), FOREIGN KEY(stream,first_seq) REFERENCES events(stream,seq), FOREIGN KEY(stream,seq) REFERENCES events(stream,seq));
CREATE TABLE outbox(stream TEXT NOT NULL, op TEXT NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY(stream,seq), FOREIGN KEY(stream,seq) REFERENCES events(stream,seq));`;
const normalizeDDL = sql => sql.replace(/\s+/g,'').replace(/;$/,'').toLowerCase();
const V2_TABLES = new Map(V2_DDL.split(';').filter(x=>x.trim()).map(x=>[x.trim().match(/^CREATE TABLE (\w+)/)[1],normalizeDDL(x)]));
const MAX_MIGRATION_STREAMS=32;

class Journal {
  // Explicit offline migration. Storage format v2 contained only schema-v1 events.
  // Caller must quiesce old clients; BEGIN IMMEDIATE serializes DB writers.
  static migrateV2(path,fault=null) {
    const db=new DatabaseSync(path);
    try{
      db.exec('PRAGMA busy_timeout=5000; PRAGMA foreign_keys=ON; PRAGMA synchronous=FULL; BEGIN IMMEDIATE');
      if(db.prepare('PRAGMA user_version').get().user_version!==2)throw Error('expected storage version 2');
      const objects=db.prepare("SELECT name,type,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY name").all();
      if(objects.length!==V2_TABLES.size||objects.some(x=>x.type!=='table'||!V2_TABLES.has(x.name)||normalizeDDL(x.sql)!==V2_TABLES.get(x.name)))throw Error('unexpected v2 schema');
      if(db.prepare('PRAGMA integrity_check').get().integrity_check!=='ok'||db.prepare('PRAGMA foreign_key_check').get())throw Error('invalid database integrity');
      const streams=db.prepare('SELECT * FROM streams ORDER BY id LIMIT ?').all(MAX_MIGRATION_STREAMS+1);
      if(streams.length>MAX_MIGRATION_STREAMS)throw Error('migration stream budget exceeded');
      db.exec('ALTER TABLE events ADD COLUMN schema_version INTEGER NOT NULL DEFAULT 1');
      if(fault==='after-ddl')process.kill(process.pid,'SIGKILL');
      const view=Object.create(Journal.prototype);view.db=db;
      for(const stream of streams){
        if(!validId(stream.id))throw Error('invalid stream identity');
        view.verifyHistory(stream.id,stream);
      }
      db.exec('PRAGMA user_version=3');
      if(fault==='before-commit')process.kill(process.pid,'SIGKILL');
      db.exec('COMMIT');
      if(fault==='after-commit')process.kill(process.pid,'SIGKILL');
      return {status:'MIGRATED',streams:streams.length};
    }catch(e){try{db.exec('ROLLBACK')}catch{}throw e;}
    finally{db.close();}
  }
  constructor(path) {
    this.db = new DatabaseSync(path);
    this.db.exec('PRAGMA busy_timeout=5000; PRAGMA foreign_keys=ON; BEGIN IMMEDIATE');
    try {
      const version=this.db.prepare('PRAGMA user_version').get().user_version;
      const tables=this.db.prepare("SELECT count(*) AS n FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'").get().n;
      if(version!==3 && (version!==0 || tables!==0)) throw Error('unsupported journal schema; explicit migration required');
      if(version===0)this.db.exec(`
      CREATE TABLE IF NOT EXISTS streams(id TEXT PRIMARY KEY, epoch INTEGER NOT NULL CHECK(epoch>0), revision INTEGER NOT NULL CHECK(revision>=0), head TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS events(stream TEXT NOT NULL REFERENCES streams(id), seq INTEGER NOT NULL CHECK(seq>0), epoch INTEGER NOT NULL, op TEXT NOT NULL, delta INTEGER NOT NULL, previous TEXT NOT NULL, digest TEXT NOT NULL, schema_version INTEGER NOT NULL, PRIMARY KEY(stream,seq));
      CREATE TABLE IF NOT EXISTS receipts(stream TEXT NOT NULL, op TEXT NOT NULL, request TEXT NOT NULL, first_seq INTEGER NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY(stream,op), FOREIGN KEY(stream,first_seq) REFERENCES events(stream,seq), FOREIGN KEY(stream,seq) REFERENCES events(stream,seq));
      CREATE TABLE IF NOT EXISTS outbox(stream TEXT NOT NULL, op TEXT NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY(stream,seq), FOREIGN KEY(stream,seq) REFERENCES events(stream,seq)); PRAGMA user_version=3;`);
      else {
        const expected=['events','outbox','receipts','streams'];
        const objects=this.db.prepare("SELECT name,type FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY name").all();
        if(objects.length!==4||objects.some((x,i)=>x.type!=='table'||x.name!==expected[i]))throw Error('invalid v3 storage objects');
        const columns=this.db.prepare('PRAGMA table_info(events)').all().map(x=>x.name);
        if(JSON.stringify(columns)!==JSON.stringify(['stream','seq','epoch','op','delta','previous','digest','schema_version']))throw Error('invalid v3 event schema');
      }
      this.db.exec('COMMIT');
      this.db.exec('PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON');
    } catch(e) {try {this.db.exec('ROLLBACK');} catch {} this.db.close();throw e;}
  }
  close() { this.db.close(); }
  // Trusted single-host controller only; this is NOT distributed election.
  installEpoch(stream, epoch) {
    if (!validId(stream) || !validEpoch(epoch)) throw Error('invalid identity/epoch');
    const r = this.db.prepare('INSERT INTO streams VALUES(?,?,0,?) ON CONFLICT(id) DO UPDATE SET epoch=excluded.epoch WHERE excluded.epoch>streams.epoch').run(stream,epoch,genesis(stream));
    return r.changes === 1;
  }
  append(stream, epoch, revision, id, delta, fault = null) {
    if(!Number.isSafeInteger(delta))return {status:'INVALID'};
    return this.appendBatch(stream,epoch,revision,id,[delta],fault);
  }
  appendBatch(stream, epoch, revision, id, deltas, fault = null) {
    if (!validId(stream) || !validId(id) || !validEpoch(epoch) || !Number.isSafeInteger(revision) || revision < 0 || revision > LIMIT || !Array.isArray(deltas) || deltas.length<1 || deltas.length>MAX_BATCH) return {status:'INVALID'};
    return this.appendVersionedBatch(stream,epoch,revision,id,Array.from(deltas,delta=>[1,delta]),fault);
  }
  appendVersionedBatch(stream,epoch,revision,id,events,fault=null) {
    if(!validId(stream)||!validId(id)||!validEpoch(epoch)||!Number.isSafeInteger(revision)||revision<0||revision>LIMIT||!Array.isArray(events)||events.length<1||events.length>MAX_BATCH)return {status:'INVALID'};
    // Copy primitive fields before validation/use. Sparse or noncanonical inputs fail closed.
    events=Array.from(events,e=>Array.isArray(e)&&e.length===2?[e[0],e[1]]:null);
    try{for(const e of events){if(!e)throw Error('bad event');upcast(e[0],e[1]);}}catch{return {status:'INVALID'};}
    const request=requestDigest(stream,id,events);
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
      if(events.length>LIMIT-revision) return finish('LIMIT');
      let seq=revision, head=s.head;
      for(const [version,raw] of events){
        seq++;
        const next=eventDigest(stream,seq,epoch,id,version,raw,head);
        this.db.prepare('INSERT INTO events VALUES(?,?,?,?,?,?,?,?)').run(stream,seq,epoch,id,raw,head,next,version);
        this.db.prepare('INSERT INTO outbox VALUES(?,?,?)').run(stream,id,seq);
        head=next;
        if(fault==='mid-batch' && seq===revision+1)process.kill(process.pid,'SIGKILL');
      }
      this.db.prepare('INSERT INTO receipts VALUES(?,?,?,?,?)').run(stream,id,request,revision+1,seq);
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
    if(receipts.length>rows.length || outbox.length!==rows.length) throw Error('missing receipt or effect');
    let previous=genesis(stream), value=0, lastEpoch=0, receiptIndex=0, batch=[];
    const seen=new Set();
    for(const [i,e] of rows.entries()) {
      if(e.seq!==i+1 || !validEpoch(e.epoch) || e.epoch<lastEpoch || e.epoch>s.epoch || !validId(e.op) || e.previous!==previous || e.digest!==eventDigest(stream,e.seq,e.epoch,e.op,e.schema_version,e.delta,previous)) throw Error('corrupt history');
      const receipt=receipts[receiptIndex], effect=outbox[i];
      if(!receipt || receipt.op!==e.op || !Number.isSafeInteger(receipt.first_seq) || !Number.isSafeInteger(receipt.seq) || receipt.seq<e.seq || receipt.seq>rows.length || effect.seq!==e.seq || effect.op!==e.op) throw Error('corrupt receipt or effect');
      if(batch.length===0){
        if(seen.has(e.op)||receipt.first_seq!==e.seq||receipt.seq-receipt.first_seq>=MAX_BATCH)throw Error('corrupt batch boundary');
        seen.add(e.op);
      } else if(e.epoch!==lastEpoch)throw Error('corrupt batch epoch');
      const decoded=upcast(e.schema_version,e.delta);
      batch.push([e.schema_version,e.delta]);
      if(receipt.seq===e.seq){
        if(receipt.request!==requestDigest(stream,e.op,batch))throw Error('corrupt receipt or effect');
        receiptIndex++;batch=[];
      }
      previous=e.digest; lastEpoch=e.epoch; value+=decoded;
    }
    if(batch.length!==0||receiptIndex!==receipts.length)throw Error('missing receipt or effect');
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
if(process.argv[2]==='migration-child') {
  Journal.migrateV2(process.argv[3],process.argv[4]);
  throw Error('migration fault failed to kill child');
} else if(process.argv[2]==='race-child') {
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
} else if(process.argv[2]==='batch-child') {
  const j=new Journal(process.argv[3]); j.appendBatch('s',1,0,'batch',[7,-2,4],process.argv[4]);
  throw Error('batch fault hook failed to kill child');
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

  test('multi-event batch has one receipt and stable ordered event/effect identities',()=>withJournal((j,path,reopen)=>{
    j.installEpoch('s',1);
    assert.deepEqual(j.appendBatch('s',1,0,'a',[7,-2,4]),{status:'COMMITTED',seq:3});
    j=reopen();assert.deepEqual(j.recover('s'),{value:9,revision:3});
    assert.deepEqual(j.counts('s'),[3,1,3]);
    assert(j.installEpoch('s',2));
    assert.equal(j.appendBatch('s',1,0,'a',[7,-2,4]).status,'STALE');
    assert.deepEqual(j.appendBatch('s',2,0,'a',[7,-2,4]),{status:'DUPLICATE',seq:3});
    assert.equal(j.appendBatch('s',2,0,'a',[4,-2,7]).status,'CONFLICT');
    assert.equal(j.append('s',2,0,'a',7).status,'CONFLICT');
    assert.deepEqual(j.counts('s'),[3,1,3]);
  }));
  for(const phase of ['mid-batch','before','after'])test('batch SIGKILL '+phase,()=>withJournal((j,path,reopen)=>{
    j.installEpoch('s',1);
    const r=spawnSync(process.execPath,[fileURLToPath(import.meta.url),'batch-child',path,phase],{timeout:10000});
    assert.equal(r.signal,'SIGKILL',String(r.stderr));j=reopen();
    const committed=phase==='after';
    assert.deepEqual(j.counts('s'),committed?[3,1,3]:[0,0,0]);
    assert.deepEqual(j.recover('s'),{value:committed?9:0,revision:committed?3:0});
    assert.equal(j.appendBatch('s',1,0,'batch',[7,-2,4]).status,committed?'DUPLICATE':'COMMITTED');
    assert.deepEqual(j.counts('s'),[3,1,3]);
  }));
  test('batch rejects sparse, oversized and over-capacity inputs atomically',()=>withJournal(j=>{
    j.installEpoch('s',1);
    for(const invalid of [[],Array(2),[1,1001],Array(9).fill(1),[NaN]])assert.equal(j.appendBatch('s',1,0,'a',invalid).status,'INVALID');
    for(let i=0;i<7;i++)assert.equal(j.appendBatch('s',1,i*8,'b'+i,Array(8).fill(1)).status,'COMMITTED');
    assert.equal(j.appendBatch('s',1,56,'last',Array(7).fill(1)).status,'COMMITTED');
    assert.equal(j.appendBatch('s',1,63,'overflow',[1,2]).status,'LIMIT');
    assert.deepEqual(j.counts('s'),[63,8,63]);assert.deepEqual(j.recover('s'),{value:63,revision:63});
  }));
  test('receipt boundary corruption prevents recovery and append',()=>withJournal(j=>{
    j.installEpoch('s',1);j.appendBatch('s',1,0,'a',[1,2]);
    j.db.prepare('UPDATE receipts SET first_seq=2 WHERE stream=? AND op=?').run('s','a');
    assert.throws(()=>j.recover('s'),/corrupt batch/);
    assert.equal(j.append('s',1,2,'b',1).status,'CORRUPT');
  }));
  test('legacy unversioned storage is rejected without implicit migration',()=>{
    const dir=mkdtempSync(join(tmpdir(),'atto-legacy-'));const path=join(dir,'journal.db');
    try{const db=new DatabaseSync(path);db.exec('CREATE TABLE streams(id TEXT PRIMARY KEY)');db.close();
      assert.throws(()=>new Journal(path),/explicit migration required/);
    }finally{rmSync(dir,{recursive:true,force:true});}
  });

  test('mixed schema replay preserves original bytes and historical v1 digests',()=>withJournal((j,path,reopen)=>{
    j.installEpoch('s',1);
    assert.equal(j.append('s',1,0,'old',7).status,'COMMITTED');
    const old=j.db.prepare('SELECT * FROM events WHERE stream=? AND seq=1').get('s');
    assert.equal(old.digest,digest('s',1,1,'old',7,genesis('s')));
    const originalReceipt=j.db.prepare('SELECT request FROM receipts WHERE stream=? AND op=?').get('s','old').request;
    assert.equal(originalReceipt,hash(['atto-journal-command-batch-v2','s','old','counter.delta.v1',[7]]));
    assert.equal(j.appendVersionedBatch('s',1,1,'mixed',[[2,-2000],[1,4],[2,1000]]).status,'COMMITTED');
    j=reopen();assert.deepEqual(j.recover('s'),{value:10,revision:4});
    assert.deepEqual(j.db.prepare('SELECT * FROM events WHERE stream=? AND seq=1').get('s'),old);
    assert.equal(j.append('s',1,0,'old',7).status,'DUPLICATE');
    assert.equal(j.appendVersionedBatch('s',1,1,'mixed',[[2,-2000],[1,4],[2,1000]]).status,'DUPLICATE');
    assert.equal(j.appendVersionedBatch('s',1,1,'mixed',[[1,-2],[1,4],[2,1000]]).status,'CONFLICT');
  }));
  test('unknown schemas and lossy upcasts fail before any write',()=>withJournal(j=>{
    j.installEpoch('s',1);
    for(const events of [[[3,1]],[[2,1001]],[[2,1001000]],[[1,1001]],[[1,1.5]],[[1,NaN]],Array(2),[[1,2,3]],[['1',1]]]){
      assert.equal(j.appendVersionedBatch('s',1,0,'a',events).status,'INVALID');
    }
    assert.deepEqual(j.counts('s'),[0,0,0]);
  }));
  test('schema substitution is rejected even if decoded value is unchanged',()=>withJournal(j=>{
    j.installEpoch('s',1);j.append('s',1,0,'a',7);
    j.db.prepare('UPDATE events SET schema_version=2,delta=7000 WHERE stream=?').run('s');
    assert.throws(()=>j.recover('s'),/corrupt history/);
    assert.equal(j.append('s',1,1,'b',1).status,'CORRUPT');
  }));
  test('unknown persisted schema fails even with recomputed event digest',()=>withJournal(j=>{
    j.installEpoch('s',1);j.append('s',1,0,'a',7);
    const forged=eventDigest('s',1,1,'a',99,7,genesis('s'));
    j.db.prepare('UPDATE events SET schema_version=99,digest=? WHERE stream=?').run(forged,'s');
    j.db.prepare('UPDATE streams SET head=? WHERE id=?').run(forged,'s');
    assert.throws(()=>j.recover('s'),/unsupported schema/);
    assert.equal(j.append('s',1,1,'b',1).status,'CORRUPT');
  }));
  test('existing storage v2 requires explicit migration',()=>{
    const dir=mkdtempSync(join(tmpdir(),'atto-v2-'));const path=join(dir,'journal.db');
    try{const db=new DatabaseSync(path);db.exec('PRAGMA user_version=2');db.close();
      assert.throws(()=>new Journal(path),/explicit migration required/);
    }finally{rmSync(dir,{recursive:true,force:true});}
  });

  function legacyFixture(path){
    const db=new DatabaseSync(path);
    db.exec('PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; '+V2_DDL+' PRAGMA user_version=2');
    for(const stream of ['s','t']){
      let prev=genesis(stream);
      db.prepare('INSERT INTO streams VALUES(?,?,?,?)').run(stream,2,0,prev);
      let seq=0;
      for(const [op,epoch,deltas] of [['a',1,[7,-2]],['b',2,[4]]]){
        const first=seq+1;
        for(const delta of deltas){
          seq++;
          const d=digest(stream,seq,epoch,op,delta,prev);
          db.prepare('INSERT INTO events VALUES(?,?,?,?,?,?,?)').run(stream,seq,epoch,op,delta,prev,d);
          db.prepare('INSERT INTO outbox VALUES(?,?,?)').run(stream,op,seq);prev=d;
        }
        db.prepare('INSERT INTO receipts VALUES(?,?,?,?,?)').run(stream,op,hash(['atto-journal-command-batch-v2',stream,op,'counter.delta.v1',deltas]),first,seq);
      }
      db.prepare('UPDATE streams SET revision=?,head=? WHERE id=?').run(seq,prev,stream);
    }
    db.close();
  }
  function withLegacy(fn){
    const dir=mkdtempSync(join(tmpdir(),'atto-migrate-'));const path=join(dir,'journal.db');
    try{legacyFixture(path);fn(path);}finally{rmSync(dir,{recursive:true,force:true});}
  }
  function legacyRows(path){
    const db=new DatabaseSync(path);
    try{return ['streams','events','receipts','outbox'].map(t=>db.prepare('SELECT * FROM '+t+' ORDER BY 1,2').all().map(({schema_version,...row})=>row));}
    finally{db.close();}
  }
  function storageVersion(path){const db=new DatabaseSync(path);try{return db.prepare('PRAGMA user_version').get().user_version;}finally{db.close();}}
  test('explicit v2 migration preserves all original rows and receipts',()=>withLegacy(path=>{
    const before=legacyRows(path);
    assert.throws(()=>new Journal(path),/explicit migration required/);
    assert.deepEqual(Journal.migrateV2(path),{status:'MIGRATED',streams:2});
    assert.equal(storageVersion(path),3);assert.deepEqual(legacyRows(path),before);
    const j=new Journal(path);try{
      for(const stream of ['s','t']){
        assert.deepEqual(j.recover(stream),{value:9,revision:3});
        assert.deepEqual(j.appendBatch(stream,2,0,'a',[7,-2]),{status:'DUPLICATE',seq:2});
        assert.equal(j.appendVersionedBatch(stream,2,3,'c',[[2,2000]]).status,'COMMITTED');
        assert.deepEqual(j.recover(stream),{value:11,revision:4});
      }
    }finally{j.close();}
    assert.throws(()=>Journal.migrateV2(path),/expected storage version 2/);
  }));
  for(const phase of ['after-ddl','before-commit','after-commit'])test('migration SIGKILL '+phase,()=>withLegacy(path=>{
    const before=legacyRows(path);
    const r=spawnSync(process.execPath,[fileURLToPath(import.meta.url),'migration-child',path,phase],{timeout:10000});
    assert.equal(r.signal,'SIGKILL',String(r.stderr));
    assert.equal(storageVersion(path),phase==='after-commit'?3:2);
    assert.deepEqual(legacyRows(path),before);
    if(phase!=='after-commit')Journal.migrateV2(path);
    const j=new Journal(path);try{assert.deepEqual(j.recover('s'),{value:9,revision:3});}finally{j.close();}
  }));
  test('corrupted legacy receipt rejects migration atomically',()=>withLegacy(path=>{
    const db=new DatabaseSync(path);db.exec("UPDATE receipts SET request='bad' WHERE stream='s'");db.close();
    const before=legacyRows(path);
    assert.throws(()=>Journal.migrateV2(path),/corrupt receipt/);
    assert.equal(storageVersion(path),2);assert.deepEqual(legacyRows(path),before);
    const check=new DatabaseSync(path);try{assert(!check.prepare('PRAGMA table_info(events)').all().some(x=>x.name==='schema_version'));}finally{check.close();}
  }));
  test('unexpected v2 trigger and missing v3 table fail closed',()=>withLegacy(path=>{
    let db=new DatabaseSync(path);db.exec('CREATE TRIGGER unexpected AFTER INSERT ON events BEGIN SELECT 1; END');db.close();
    assert.throws(()=>Journal.migrateV2(path),/unexpected v2 schema/);assert.equal(storageVersion(path),2);
    db=new DatabaseSync(path);db.exec('DROP TRIGGER unexpected');db.close();Journal.migrateV2(path);
    db=new DatabaseSync(path);db.exec('DROP TABLE outbox');db.close();
    assert.throws(()=>new Journal(path),/invalid v3 storage objects/);
    db=new DatabaseSync(path);try{assert.equal(db.prepare("SELECT count(*) AS n FROM sqlite_master WHERE name='outbox'").get().n,0);}finally{db.close();}
  }));
}
