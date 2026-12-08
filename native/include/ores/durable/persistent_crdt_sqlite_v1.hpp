#pragma once
// Fixed-membership, trusted same-host CRDT reference; not a network provider.
#include <sqlite3.h>
#include <array>
#include <cstdint>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>

namespace ores::durable::crdt_v1 {
using I = std::int64_t;
constexpr I cap=4096;
struct Pair { I p,n; bool operator==(const Pair& x) const { return p==x.p && n==x.n; } };
struct Image { std::string scope; I config,writer; Pair value; };
inline void require(bool ok,const char* msg){if(!ok)throw std::runtime_error(msg);}
struct Db {
 sqlite3* db=nullptr;
 explicit Db(const std::string& path,bool create=true){
  int rc=sqlite3_open_v2(path.c_str(),&db,SQLITE_OPEN_READWRITE|(create?SQLITE_OPEN_CREATE:0)|SQLITE_OPEN_FULLMUTEX,nullptr);
  if(rc!=SQLITE_OK){if(db)sqlite3_close(db);throw std::runtime_error("open");}
  sqlite3_busy_timeout(db,5000);
 }
 ~Db(){sqlite3_close(db);}
 Db(const Db&)=delete; Db& operator=(const Db&)=delete;
 void exec(const char* sql){require(sqlite3_exec(db,sql,nullptr,nullptr,nullptr)==SQLITE_OK,"SQL execution");}
};
struct Stmt {
 sqlite3_stmt* s=nullptr;
 Stmt(Db& d,const char* sql){require(sqlite3_prepare_v2(d.db,sql,-1,&s,nullptr)==SQLITE_OK,"prepare");}
 ~Stmt(){sqlite3_finalize(s);}
 Stmt(const Stmt&)=delete; Stmt& operator=(const Stmt&)=delete;
 void num(int i,I x){require(sqlite3_bind_int64(s,i,x)==SQLITE_OK,"bind integer");}
 void str(int i,const std::string& x){require(sqlite3_bind_text(s,i,x.data(),static_cast<int>(x.size()),SQLITE_TRANSIENT)==SQLITE_OK,"bind text");}
 bool row(){int rc=sqlite3_step(s);require(rc==SQLITE_ROW||rc==SQLITE_DONE,"step");return rc==SQLITE_ROW;}
 void done(){require(!row(),"unexpected row");}
 I get(int i){require(sqlite3_column_type(s,i)==SQLITE_INTEGER,"noninteger storage");return sqlite3_column_int64(s,i);}
 std::string text(int i){require(sqlite3_column_type(s,i)==SQLITE_TEXT,"nontext storage");return std::string(reinterpret_cast<const char*>(sqlite3_column_text(s,i)),static_cast<std::size_t>(sqlite3_column_bytes(s,i)));}
};
struct Tx { Db& d; bool committed=false; explicit Tx(Db& x):d(x){d.exec("BEGIN IMMEDIATE");} ~Tx(){if(!committed)sqlite3_exec(d.db,"ROLLBACK",nullptr,nullptr,nullptr);} void commit(){d.exec("COMMIT");committed=true;} };
inline void label(const std::string& x){require(!x.empty()&&x.size()<=128&&x.find('\0')==std::string::npos,"invalid identity");}
inline void bounded(Pair x){require(x.p>=0&&x.n>=0&&x.p<=cap&&x.n<=cap,"component bounds");}
class Store {
 std::mutex mu; Db d; const std::string scope; const I config,writer;
 Pair component(I w){Stmt q(d,"SELECT p,n FROM components WHERE writer=?");q.num(1,w);require(q.row(),"missing component");Pair x{q.get(0),q.get(1)};bounded(x);return x;}
 I scalar(const char* sql){Stmt q(d,sql);require(q.row(),"missing scalar");return q.get(0);}
 void validate(){
  {Stmt q(d,"SELECT scope,config,writer FROM identity WHERE singleton=1");require(q.row()&&q.text(0)==scope&&q.get(1)==config&&q.get(2)==writer,"identity mismatch");}
  require(scalar("SELECT count(*) FROM identity")==1&&scalar("SELECT count(*) FROM components")==2,"invalid inventory");
  const auto local=component(writer);(void)component(1-writer);
  require(scalar("SELECT count(*) FROM receipts")<=cap,"receipt quota");
  require(scalar("SELECT count(*) FROM receipts WHERE typeof(delta)!='integer' OR delta NOT IN (-1,1) OR typeof(p)!='integer' OR typeof(n)!='integer' OR p<0 OR n<0 OR p>4096 OR n>4096") ==0,"invalid receipt");
  // Each receipt is the original post-operation component pair. Its rank
  // p+n must identify exactly one transition from the preceding pair.
  // Check bounded storage classes and key lengths before allocating strings.
  require(scalar("SELECT count(*) FROM receipts WHERE typeof(id)!='text' OR length(CAST(id AS BLOB))<1 OR length(CAST(id AS BLOB))>128")==0,"invalid receipt identity");
  Pair previous{0,0};
  Stmt history(d,"SELECT id,delta,p,n FROM receipts ORDER BY p+n");
  while(history.row()){
   label(history.text(0));
   const auto delta=history.get(1);
   Pair next{history.get(2),history.get(3)};
   if(delta==1)++previous.p;else if(delta==-1)++previous.n;else throw std::runtime_error("invalid receipt delta");
   require(previous==next,"invalid receipt history");
  }
  require(previous==local,"component/receipt conservation");
 }
 public:
 Store(const std::string& path,std::string s,I c,I w):d(path),scope(std::move(s)),config(c),writer(w){
  label(scope);require(config>0&&(writer==0||writer==1),"invalid configuration");
  d.exec("PRAGMA journal_mode=WAL");{Stmt q(d,"PRAGMA journal_mode");require(q.row()&&q.text(0)=="wal","WAL required");}
  d.exec("PRAGMA synchronous=FULL");require(scalar("PRAGMA synchronous")==2,"FULL required");
  Tx tx(d);const I version=scalar("PRAGMA user_version");
  if(version==0){require(scalar("SELECT count(*) FROM sqlite_master WHERE type='table'")==0,"unversioned existing data");
   d.exec("CREATE TABLE identity(singleton INTEGER PRIMARY KEY CHECK(singleton=1),scope TEXT NOT NULL,config INTEGER NOT NULL,writer INTEGER NOT NULL);CREATE TABLE components(writer INTEGER PRIMARY KEY CHECK(writer IN (0,1)),p INTEGER NOT NULL,n INTEGER NOT NULL);CREATE TABLE receipts(id TEXT PRIMARY KEY NOT NULL,delta INTEGER NOT NULL,p INTEGER NOT NULL,n INTEGER NOT NULL) WITHOUT ROWID;INSERT INTO components VALUES(0,0,0),(1,0,0);PRAGMA user_version=1");
   Stmt q(d,"INSERT INTO identity VALUES(1,?,?,?)");q.str(1,scope);q.num(2,config);q.num(3,writer);q.done();
  }else require(version==1,"unsupported schema");
  validate();tx.commit();
 }
 Pair apply(const std::string& id,I delta){return apply_impl(id,delta,nullptr);}
 private:
 friend struct PersistentCrdtTestAccessV1;
 Pair apply_impl(const std::string& id,I delta,void(*before_commit)()){
  std::lock_guard<std::mutex> lock(mu);
  label(id);require(delta==1||delta==-1,"invalid delta");Tx tx(d);
  {Stmt q(d,"SELECT delta,p,n FROM receipts WHERE id=?");q.str(1,id);if(q.row()){require(q.get(0)==delta,"operation collision");Pair result{q.get(1),q.get(2)};bounded(result);tx.commit();return result;}}
  require(scalar("SELECT count(*) FROM receipts")<cap,"receipt quota");Pair result=component(writer);if(delta==1)++result.p;else ++result.n;bounded(result);
  {Stmt q(d,"UPDATE components SET p=?,n=? WHERE writer=?");q.num(1,result.p);q.num(2,result.n);q.num(3,writer);q.done();require(sqlite3_changes(d.db)==1,"missing writer");}
  {Stmt q(d,"INSERT INTO receipts VALUES(?,?,?,?)");q.str(1,id);q.num(2,delta);q.num(3,result.p);q.num(4,result.n);q.done();}
  if(before_commit)before_commit(); // private fixture-only crash hook
  tx.commit();return result;
 }
 public:
 Image image(){std::lock_guard<std::mutex> lock(mu);return {scope,config,writer,component(writer)};}
 void merge(const Image& x,I authenticated_writer){
  std::lock_guard<std::mutex> lock(mu);
  require(x.scope==scope&&x.config==config&&x.writer==authenticated_writer&&x.writer==1-writer,"foreign or local writer image");bounded(x.value);Tx tx(d);
  Stmt q(d,"UPDATE components SET p=max(p,?),n=max(n,?) WHERE writer=?");q.num(1,x.value.p);q.num(2,x.value.n);q.num(3,x.writer);q.done();require(sqlite3_changes(d.db)==1,"missing replica");tx.commit();
 }
 std::array<Pair,2> snapshot(){std::lock_guard<std::mutex> lock(mu);Tx tx(d);std::array<Pair,2> r{component(0),component(1)};tx.commit();return r;}
};
} // namespace ores::durable::crdt_v1
