// Trusted same-host SQLite reference; not an authenticated network provider.
#include <sqlite3.h>
#include <array>
#include <cassert>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <sys/wait.h>
#include <unistd.h>

namespace {
using I = std::int64_t;
constexpr I cap=4096;
struct Pair { I p,n; bool operator==(const Pair& x) const { return p==x.p && n==x.n; } };
struct Image { std::string scope; I config,writer; Pair value; };
void require(bool ok,const char* msg){if(!ok)throw std::runtime_error(msg);}
struct Db {
 sqlite3* db=nullptr;
 explicit Db(const std::string& path){
  int rc=sqlite3_open_v2(path.c_str(),&db,SQLITE_OPEN_READWRITE|SQLITE_OPEN_CREATE|SQLITE_OPEN_FULLMUTEX,nullptr);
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
void label(const std::string& x){require(!x.empty()&&x.size()<=128&&x.find('\0')==std::string::npos,"invalid identity");}
void bounded(Pair x){require(x.p>=0&&x.n>=0&&x.p<=cap&&x.n<=cap,"component bounds");}
class Store {
 Db d; const std::string scope; const I config,writer;
 Pair component(I w){Stmt q(d,"SELECT p,n FROM components WHERE writer=?");q.num(1,w);require(q.row(),"missing component");Pair x{q.get(0),q.get(1)};bounded(x);return x;}
 I scalar(const char* sql){Stmt q(d,sql);require(q.row(),"missing scalar");return q.get(0);}
 void validate(){
  {Stmt q(d,"SELECT scope,config,writer FROM identity WHERE singleton=1");require(q.row()&&q.text(0)==scope&&q.get(1)==config&&q.get(2)==writer,"identity mismatch");}
  require(scalar("SELECT count(*) FROM identity")==1&&scalar("SELECT count(*) FROM components")==2,"invalid inventory");
  const auto local=component(writer);(void)component(1-writer);
  require(scalar("SELECT count(*) FROM receipts")<=cap,"receipt quota");
  require(scalar("SELECT count(*) FROM receipts WHERE typeof(delta)!='integer' OR delta NOT IN (-1,1) OR typeof(p)!='integer' OR typeof(n)!='integer' OR p<0 OR n<0 OR p>4096 OR n>4096") ==0,"invalid receipt");
  require(scalar("SELECT count(*) FROM receipts WHERE delta=1")==local.p&&scalar("SELECT count(*) FROM receipts WHERE delta=-1")==local.n,"component/receipt conservation");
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
 Pair apply(const std::string& id,I delta,bool crash=false){
  label(id);require(delta==1||delta==-1,"invalid delta");Tx tx(d);
  {Stmt q(d,"SELECT delta,p,n FROM receipts WHERE id=?");q.str(1,id);if(q.row()){require(q.get(0)==delta,"operation collision");Pair result{q.get(1),q.get(2)};bounded(result);tx.commit();return result;}}
  require(scalar("SELECT count(*) FROM receipts")<cap,"receipt quota");Pair result=component(writer);if(delta==1)++result.p;else ++result.n;bounded(result);
  {Stmt q(d,"UPDATE components SET p=?,n=? WHERE writer=?");q.num(1,result.p);q.num(2,result.n);q.num(3,writer);q.done();require(sqlite3_changes(d.db)==1,"missing writer");}
  {Stmt q(d,"INSERT INTO receipts VALUES(?,?,?,?)");q.str(1,id);q.num(2,delta);q.num(3,result.p);q.num(4,result.n);q.done();}
  if(crash)_exit(42); // test seam: process dies before COMMIT
  tx.commit();return result;
 }
 Image image(){return {scope,config,writer,component(writer)};}
 void merge(const Image& x,I authenticated_writer){
  require(x.scope==scope&&x.config==config&&x.writer==authenticated_writer&&x.writer==1-writer,"foreign or local writer image");bounded(x.value);Tx tx(d);
  Stmt q(d,"UPDATE components SET p=max(p,?),n=max(n,?) WHERE writer=?");q.num(1,x.value.p);q.num(2,x.value.n);q.num(3,x.writer);q.done();require(sqlite3_changes(d.db)==1,"missing replica");tx.commit();
 }
 std::array<Pair,2> snapshot(){Tx tx(d);std::array<Pair,2> r{component(0),component(1)};tx.commit();return r;}
};
template<class F> void rejects(F f){bool rejected=false;try{f();}catch(const std::runtime_error&){rejected=true;}assert(rejected);}
void child(const std::string& path,bool before_commit){pid_t p=fork();assert(p>=0);if(!p){try{Store a(path,"actor/i1",1,0);a.apply(before_commit?"before":"after",1,before_commit);_exit(43);}catch(...){_exit(99);}}int status=0;assert(waitpid(p,&status,0)==p&&WIFEXITED(status)&&WEXITSTATUS(status)==(before_commit?42:43));}
}
int main(){
 char dir[]="/tmp/atto-crdt-XXXXXX";assert(mkdtemp(dir));const std::string a=std::string(dir)+"/a.db",b=std::string(dir)+"/b.db";
 {Store x(a,"actor/i1",1,0),y(b,"actor/i1",1,1);assert((x.apply("first",1)==Pair{1,0}));assert((y.apply("first",-1)==Pair{0,1}));}
 child(a,true);child(a,false);
 {Store x(a,"actor/i1",1,0),y(b,"actor/i1",1,1);assert((x.image().value==Pair{2,0}));assert((x.apply("after",1)==Pair{2,0}));assert((x.apply("before",1)==Pair{3,0}));assert((x.apply("first",1)==Pair{1,0}));rejects([&]{x.apply("first",-1);});
  const auto old=x.image();x.apply("minus",-1);const auto newer=x.image();y.merge(newer,0);y.merge(old,0);y.merge(newer,0);x.merge(y.image(),1);assert(x.snapshot()==y.snapshot());
  auto bad=newer;bad.scope="other";rejects([&]{y.merge(bad,0);});bad=newer;bad.config=2;rejects([&]{y.merge(bad,0);});bad=newer;bad.value.p=cap+1;rejects([&]{y.merge(bad,0);});rejects([&]{y.merge(newer,1);});rejects([&]{x.merge(newer,0);});assert(x.snapshot()==y.snapshot());}
 {Store x(a,"actor/i1",1,0),y(b,"actor/i1",1,1);assert(x.snapshot()==y.snapshot());assert((x.image().value==Pair{3,1}));rejects([&]{Store wrong(a,"actor/i1",1,1);});rejects([&]{Store wrong(a,"actor/i1",2,0);});}
 {Db d(a);d.exec("DELETE FROM receipts WHERE id='first'");}rejects([&]{Store damaged(a,"actor/i1",1,0);});
 std::filesystem::remove_all(dir);
}
