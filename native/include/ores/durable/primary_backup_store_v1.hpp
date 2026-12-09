#pragma once
// Same-host primary/backup process-pair reference over one local SQLite WAL.
// NOT multi-host consensus, network replication, or a guest actor ABI.
#include <sqlite3.h>
#include <cstdint>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>

namespace ores::durable {
struct PrimaryBackupKeyV1 { std::string tenant,name_space,actor_type,object_id; };
struct PrimaryBackupTokenV1 { PrimaryBackupKeyV1 key; std::string owner; std::int64_t epoch=0,lease_until_ms=0; };
struct PrimaryBackupSnapshotV1 { std::int64_t epoch=0,revision=0,lease_until_ms=0; std::string owner,schema,state; };
struct PrimaryBackupCommitV1 { std::int64_t revision=0; std::string reply; bool duplicate=false; };
class PrimaryBackupLeaseBusyV1 final:public std::runtime_error{public:PrimaryBackupLeaseBusyV1():std::runtime_error("primary lease held by another process"){}};
class PrimaryBackupStaleV1 final:public std::runtime_error{public:PrimaryBackupStaleV1():std::runtime_error("primary token stale, expired or fenced"){}};

struct PrimaryBackupLimitsV1 { std::int64_t actors=4096, receipts_per_actor=4096, receipts_total=65536; };

class PrimaryBackupStoreV1 final {
public:
 explicit PrimaryBackupStoreV1(const std::string& path, PrimaryBackupLimitsV1 limits={}) : limits_(limits){
  if(limits_.actors<=0||limits_.actors>4096||limits_.receipts_per_actor<=0||limits_.receipts_per_actor>4096||limits_.receipts_total<=0||limits_.receipts_total>65536)throw std::invalid_argument("invalid primary/backup limits");
  if(path.empty())throw std::invalid_argument("empty database path");
  const int rc=sqlite3_open_v2(path.c_str(),&db_,SQLITE_OPEN_READWRITE|SQLITE_OPEN_CREATE|SQLITE_OPEN_FULLMUTEX,nullptr);
  if(rc!=SQLITE_OK){std::string e=db_?sqlite3_errmsg(db_):"sqlite open failed";if(db_)sqlite3_close(db_);db_=nullptr;throw std::runtime_error(e);}
  try{
   sqlite3_busy_timeout(db_,5000);exec("PRAGMA journal_mode=WAL");
   { Stmt mode(db_,"PRAGMA journal_mode"); if(mode.step()!=SQLITE_ROW||mode.str(0)!="wal")throw std::runtime_error("primary/backup store requires SQLite WAL"); }
   exec("PRAGMA synchronous=FULL");exec("PRAGMA foreign_keys=ON");
   Tx bootstrap(*this);
   exec("CREATE TABLE IF NOT EXISTS pb_actor_v1(tenant TEXT NOT NULL,space TEXT NOT NULL,actor_type TEXT NOT NULL,id TEXT NOT NULL,epoch INTEGER NOT NULL CHECK(epoch>=0),revision INTEGER NOT NULL CHECK(revision>=0),owner TEXT NOT NULL,lease_until_ms INTEGER NOT NULL CHECK(lease_until_ms>=0),schema_fp TEXT NOT NULL,state BLOB NOT NULL,PRIMARY KEY(tenant,space,actor_type,id)) WITHOUT ROWID");
   exec("CREATE TABLE IF NOT EXISTS pb_receipt_v1(tenant TEXT NOT NULL,space TEXT NOT NULL,actor_type TEXT NOT NULL,id TEXT NOT NULL,op_id TEXT NOT NULL,command BLOB NOT NULL,schema_fp TEXT NOT NULL,revision INTEGER NOT NULL,reply BLOB NOT NULL,PRIMARY KEY(tenant,space,actor_type,id,op_id),FOREIGN KEY(tenant,space,actor_type,id) REFERENCES pb_actor_v1(tenant,space,actor_type,id)) WITHOUT ROWID");
   exec("CREATE TABLE IF NOT EXISTS pb_outbox_v1(tenant TEXT NOT NULL,space TEXT NOT NULL,actor_type TEXT NOT NULL,id TEXT NOT NULL,revision INTEGER NOT NULL,epoch INTEGER NOT NULL,op_id TEXT NOT NULL,event BLOB NOT NULL,PRIMARY KEY(tenant,space,actor_type,id,revision),FOREIGN KEY(tenant,space,actor_type,id) REFERENCES pb_actor_v1(tenant,space,actor_type,id)) WITHOUT ROWID");
   exec("CREATE TABLE IF NOT EXISTS pb_clock_v1(singleton INTEGER PRIMARY KEY CHECK(singleton=1),last_now_ms INTEGER NOT NULL CHECK(last_now_ms>=0))");
   exec("INSERT OR IGNORE INTO pb_clock_v1(singleton,last_now_ms) VALUES(1,0)");
   exec("CREATE TABLE IF NOT EXISTS pb_limits_v1(singleton INTEGER PRIMARY KEY CHECK(singleton=1),actors INTEGER NOT NULL,per_actor INTEGER NOT NULL,total INTEGER NOT NULL)");
   {Stmt ins(db_,"INSERT OR IGNORE INTO pb_limits_v1 VALUES(1,?,?,?)");ins.i64(1,limits_.actors);ins.i64(2,limits_.receipts_per_actor);ins.i64(3,limits_.receipts_total);ins.done();}
   {Stmt q(db_,"SELECT actors,per_actor,total FROM pb_limits_v1 WHERE singleton=1");if(q.step()!=SQLITE_ROW||q.num(0)!=limits_.actors||q.num(1)!=limits_.receipts_per_actor||q.num(2)!=limits_.receipts_total)throw std::logic_error("persisted primary/backup limits mismatch");}
   check_inventory();bootstrap.commit();
  }catch(...){sqlite3_close(db_);db_=nullptr;throw;}
 }
 ~PrimaryBackupStoreV1(){if(db_)sqlite3_close(db_);}
 PrimaryBackupStoreV1(const PrimaryBackupStoreV1&)=delete;PrimaryBackupStoreV1&operator=(const PrimaryBackupStoreV1&)=delete;

 void register_actor(const PrimaryBackupKeyV1&k,std::string_view schema,std::string_view initial){
  std::lock_guard<std::mutex> guard(mu_);
  key(k);label(schema);bound(initial,max_state);Tx tx(*this);
  Stmt i(db_,"INSERT OR IGNORE INTO pb_actor_v1 VALUES(?,?,?,?,0,0,'',0,?,?)");bind(i,k);i.text(5,schema);i.blob(6,initial);i.done();
  Stmt q(db_,"SELECT schema_fp,state FROM pb_actor_v1 WHERE tenant=? AND space=? AND actor_type=? AND id=?");bind(q,k);
  if(q.step()!=SQLITE_ROW||q.str(0)!=schema||q.blob(1)!=initial)
   throw std::logic_error("actor exists with different initial state/schema");
  if(count("SELECT COUNT(*) FROM pb_actor_v1")>limits_.actors)throw std::length_error("actor quota exhausted");
  tx.commit();
 }
 PrimaryBackupTokenV1 claim(const PrimaryBackupKeyV1&k,std::string_view owner,std::int64_t now,std::int64_t lease){
  std::lock_guard<std::mutex> guard(mu_);
  key(k);label(owner);time_bounds(now,lease);observe_clock(now);Tx tx(*this);clock(now);
  std::int64_t epoch=0,until=0;
  {Stmt q(db_,"SELECT epoch,lease_until_ms FROM pb_actor_v1 WHERE tenant=? AND space=? AND actor_type=? AND id=?");bind(q,k);if(q.step()!=SQLITE_ROW)throw std::logic_error("unknown actor");epoch=q.num(0);until=q.num(1);}
  // A repeated owner label is not proof of possession of a current lease.
  // Only renew() may extend an active lease; every new claim rotates epoch.
  if(until>now)throw PrimaryBackupLeaseBusyV1();
  {if(epoch==std::numeric_limits<std::int64_t>::max())throw std::overflow_error("actor epoch exhausted");++epoch;until=now+lease;Stmt u(db_,"UPDATE pb_actor_v1 SET epoch=?,owner=?,lease_until_ms=? WHERE tenant=? AND space=? AND actor_type=? AND id=?");u.i64(1,epoch);u.text(2,owner);u.i64(3,until);bind(u,k,4);u.done();if(sqlite3_changes(db_)!=1)throw PrimaryBackupStaleV1();}
  tx.commit();return {k,std::string(owner),epoch,until};
 }
 PrimaryBackupTokenV1 renew(const PrimaryBackupTokenV1&t,std::int64_t now,std::int64_t lease){
  std::lock_guard<std::mutex> guard(mu_);
  token(t);time_bounds(now,lease);observe_clock(now);Tx tx(*this);clock(now);
  if(now+lease<t.lease_until_ms)throw std::invalid_argument("renewal cannot shorten a lease");
  Stmt u(db_,"UPDATE pb_actor_v1 SET lease_until_ms=? WHERE tenant=? AND space=? AND actor_type=? AND id=? AND epoch=? AND owner=? AND lease_until_ms=? AND lease_until_ms>? AND epoch>0");
  u.i64(1,now+lease);bind(u,t.key,2);u.i64(6,t.epoch);u.text(7,t.owner);u.i64(8,t.lease_until_ms);u.i64(9,now);u.done();if(sqlite3_changes(db_)!=1)throw PrimaryBackupStaleV1();
  tx.commit();auto r=t;r.lease_until_ms=now+lease;return r;
 }
 PrimaryBackupCommitV1 commit(const PrimaryBackupTokenV1&t,std::int64_t now,std::int64_t expected,std::string_view op,std::string_view command,std::string_view schema,std::string_view state,std::string_view event,std::string_view reply){
  std::lock_guard<std::mutex> guard(mu_);
  token(t);label(op);label(schema);if(now<0||expected<0)throw std::invalid_argument("invalid time/revision");bound(command,max_command);bound(state,max_state);bound(event,max_event);bound(reply,max_reply);
  observe_clock(now);Tx tx(*this);clock(now);std::int64_t epoch=0,rev=0,until=0;std::string owner,current_schema;
  {Stmt q(db_,"SELECT epoch,revision,owner,lease_until_ms,schema_fp FROM pb_actor_v1 WHERE tenant=? AND space=? AND actor_type=? AND id=?");bind(q,t.key);if(q.step()!=SQLITE_ROW)throw std::logic_error("unknown actor");epoch=q.num(0);rev=q.num(1);owner=q.str(2);until=q.num(3);current_schema=q.str(4);}
  // Lease+epoch checked in same BEGIN IMMEDIATE transaction as state/receipt/outbox.
  if(epoch!=t.epoch||owner!=t.owner||until!=t.lease_until_ms||until<=now)
   throw PrimaryBackupStaleV1();
  if(schema!=current_schema)throw std::logic_error("actor schema mismatch");
  {Stmt q(db_,"SELECT command,schema_fp,revision,reply FROM pb_receipt_v1 WHERE tenant=? AND space=? AND actor_type=? AND id=? AND op_id=?");bind(q,t.key);q.text(5,op);if(q.step()==SQLITE_ROW){if(q.blob(0)!=command||q.str(1)!=schema)
    throw std::logic_error("operation ID reused with different command/schema");
   { Stmt out(db_,"SELECT event,op_id FROM pb_outbox_v1 WHERE tenant=? AND space=? AND actor_type=? AND id=? AND revision=?");
     bind(out,t.key);out.i64(5,q.num(2));
     if(out.step()!=SQLITE_ROW||out.blob(0)!=event||out.str(1)!=op)
       throw std::logic_error("operation ID replay changed the outbox event"); }
   PrimaryBackupCommitV1 r{q.num(2),q.blob(3),true};tx.commit();return r;}}
  if(rev!=expected)throw std::logic_error("actor revision conflict");
  if(count("SELECT COUNT(*) FROM pb_receipt_v1")>=limits_.receipts_total||count("SELECT COUNT(*) FROM pb_outbox_v1")>=limits_.receipts_total)throw std::length_error("database receipt/outbox quota exhausted");
  {Stmt q(db_,"SELECT COUNT(*) FROM pb_receipt_v1 WHERE tenant=? AND space=? AND actor_type=? AND id=?");bind(q,t.key);if(q.step()!=SQLITE_ROW||q.num(0)>=limits_.receipts_per_actor)throw std::length_error("actor receipt quota exhausted");}
  {Stmt q(db_,"SELECT COUNT(*) FROM pb_outbox_v1 WHERE tenant=? AND space=? AND actor_type=? AND id=?");bind(q,t.key);if(q.step()!=SQLITE_ROW||q.num(0)>=limits_.receipts_per_actor)throw std::length_error("actor outbox quota exhausted");}
  if(rev==std::numeric_limits<std::int64_t>::max())throw std::overflow_error("revision exhausted");
  const auto next=rev+1;
  {Stmt u(db_,"UPDATE pb_actor_v1 SET revision=?,state=? WHERE tenant=? AND space=? AND actor_type=? AND id=? AND epoch=? AND owner=? AND lease_until_ms>?");u.i64(1,next);u.blob(2,state);bind(u,t.key,3);u.i64(7,t.epoch);u.text(8,t.owner);u.i64(9,now);u.done();if(sqlite3_changes(db_)!=1)throw PrimaryBackupStaleV1();}
  {Stmt i(db_,"INSERT INTO pb_receipt_v1 VALUES(?,?,?,?,?,?,?,?,?)");bind(i,t.key);i.text(5,op);i.blob(6,command);i.text(7,schema);i.i64(8,next);i.blob(9,reply);i.done();}
  {Stmt i(db_,"INSERT INTO pb_outbox_v1 VALUES(?,?,?,?,?,?,?,?)");bind(i,t.key);i.i64(5,next);i.i64(6,t.epoch);i.text(7,op);i.blob(8,event);i.done();}
  tx.commit();return {next,std::string(reply),false};
 }
 PrimaryBackupSnapshotV1 snapshot(const PrimaryBackupKeyV1&k){
  std::lock_guard<std::mutex> guard(mu_);
  key(k);Stmt q(db_,"SELECT epoch,revision,owner,lease_until_ms,schema_fp,state FROM pb_actor_v1 WHERE tenant=? AND space=? AND actor_type=? AND id=?");bind(q,k);if(q.step()!=SQLITE_ROW)throw std::logic_error("unknown actor");return {q.num(0),q.num(1),q.num(3),q.str(2),q.str(4),q.blob(5)};
 }
private:
 static constexpr std::size_t max_label=256,max_state=1u<<20,max_command=1u<<20,max_event=1u<<20,max_reply=1u<<20;
 static constexpr std::int64_t max_lease=60000;sqlite3*db_=nullptr;std::mutex mu_;const PrimaryBackupLimitsV1 limits_;
 void exec(const char*s){char*e=nullptr;int rc=sqlite3_exec(db_,s,nullptr,nullptr,&e);if(rc!=SQLITE_OK){std::string m=e?e:sqlite3_errmsg(db_);sqlite3_free(e);throw std::runtime_error(m);}}
 class Stmt{public:sqlite3_stmt*p=nullptr;Stmt(sqlite3*d,const char*s){if(sqlite3_prepare_v2(d,s,-1,&p,nullptr)!=SQLITE_OK)throw std::runtime_error(sqlite3_errmsg(d));}~Stmt(){if(p)sqlite3_finalize(p);}void text(int i,std::string_view s){if(sqlite3_bind_text(p,i,s.data(),static_cast<int>(s.size()),SQLITE_TRANSIENT)!=SQLITE_OK)throw std::runtime_error("text bind failed");}void blob(int i,std::string_view s){const char z=0;if(sqlite3_bind_blob(p,i,s.empty()?static_cast<const void*>(&z):s.data(),static_cast<int>(s.size()),SQLITE_TRANSIENT)!=SQLITE_OK)throw std::runtime_error("blob bind failed");}void i64(int i,std::int64_t n){if(sqlite3_bind_int64(p,i,n)!=SQLITE_OK)throw std::runtime_error("integer bind failed");}int step(){int r=sqlite3_step(p);if(r!=SQLITE_ROW&&r!=SQLITE_DONE)throw std::runtime_error(sqlite3_errmsg(sqlite3_db_handle(p)));return r;}void done(){if(step()!=SQLITE_DONE)throw std::logic_error("unexpected row");}std::int64_t num(int i)const{return sqlite3_column_int64(p,i);}std::string str(int i)const{auto*v=sqlite3_column_text(p,i);return v?reinterpret_cast<const char*>(v):"";}std::string blob(int i)const{auto*v=static_cast<const char*>(sqlite3_column_blob(p,i));int n=sqlite3_column_bytes(p,i);return std::string(v?v:"",static_cast<std::size_t>(n));}};
 class Tx{PrimaryBackupStoreV1&s_;bool done_=false;public:explicit Tx(PrimaryBackupStoreV1&s):s_(s){s_.exec("BEGIN IMMEDIATE");}~Tx(){if(!done_)sqlite3_exec(s_.db_,"ROLLBACK",nullptr,nullptr,nullptr);}void commit(){s_.exec("COMMIT");done_=true;}};
 std::int64_t count(const char* sql){Stmt q(db_,sql);if(q.step()!=SQLITE_ROW||q.num(0)<0)throw std::logic_error("invalid inventory");return q.num(0);}
 void check_inventory(){
  if(count("SELECT COUNT(*) FROM pb_actor_v1")>limits_.actors||
     count("SELECT COUNT(*) FROM pb_receipt_v1")>limits_.receipts_total||
     count("SELECT COUNT(*) FROM pb_outbox_v1")>limits_.receipts_total||
     count("SELECT COALESCE(MAX(n),0) FROM (SELECT COUNT(*) n FROM pb_receipt_v1 GROUP BY tenant,space,actor_type,id)")>limits_.receipts_per_actor||
     count("SELECT COALESCE(MAX(n),0) FROM (SELECT COUNT(*) n FROM pb_outbox_v1 GROUP BY tenant,space,actor_type,id)")>limits_.receipts_per_actor)
   throw std::length_error("persisted primary/backup inventory exceeds limits");
 }
 static void label(std::string_view s){if(s.empty()||s.size()>max_label||s.find('\0')!=std::string_view::npos)throw std::invalid_argument("invalid label");}
 static void bound(std::string_view s,std::size_t n){if(s.size()>n)throw std::length_error("payload too large");}
 static void key(const PrimaryBackupKeyV1&k){label(k.tenant);label(k.name_space);label(k.actor_type);label(k.object_id);}
 static void token(const PrimaryBackupTokenV1&t){key(t.key);label(t.owner);if(t.epoch<=0||t.lease_until_ms<=0)throw std::invalid_argument("invalid token epoch/deadline");}
 static void time_bounds(std::int64_t now,std::int64_t lease){if(now<0||lease<=0||lease>max_lease||now>std::numeric_limits<std::int64_t>::max()-lease)throw std::invalid_argument("invalid lease duration/time");}
 static void bind(Stmt&s,const PrimaryBackupKeyV1&k,int i=1){s.text(i,k.tenant);s.text(i+1,k.name_space);s.text(i+2,k.actor_type);s.text(i+3,k.object_id);}
 // Persist a trusted time observation even if the following business transaction
 // rejects an expired token or conflicts. A rejected call must not resurrect
 // an expired lease when the clock subsequently moves backwards. The second
 // clock check under the business transaction closes inter-process races.
 void observe_clock(std::int64_t now){Tx observation(*this);clock(now);observation.commit();}
 void clock(std::int64_t now){Stmt q(db_,"SELECT last_now_ms FROM pb_clock_v1 WHERE singleton=1");if(q.step()!=SQLITE_ROW||now<q.num(0))throw std::logic_error("host clock moved backwards; fail closed");Stmt u(db_,"UPDATE pb_clock_v1 SET last_now_ms=? WHERE singleton=1");u.i64(1,now);u.done();}
};
} // namespace ores::durable
