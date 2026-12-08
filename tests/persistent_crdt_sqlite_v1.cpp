// Trusted same-host SQLite reference; not an authenticated network provider.
#include "ores/durable/persistent_crdt_sqlite_v1.hpp"
#include <array>
#include <cassert>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <exception>
#include <thread>
#include <stdexcept>
#include <string>
#include <sys/wait.h>
#include <unistd.h>

namespace ores::durable::crdt_v1 {
struct PersistentCrdtTestAccessV1 {
 static void crash_before_commit(Store& a){a.apply_impl("before",1,[]{_exit(42);});}
};
}
namespace {
using namespace ores::durable::crdt_v1;
template<class F> void rejects(F f){bool rejected=false;try{f();}catch(const std::runtime_error&){rejected=true;}assert(rejected);}
void child(const std::string& path,bool before_commit){pid_t p=fork();assert(p>=0);if(!p){try{Store a(path,"actor/i1",1,0);if(before_commit)PersistentCrdtTestAccessV1::crash_before_commit(a);else a.apply("after",1);_exit(43);}catch(...){_exit(99);}}int status=0;assert(waitpid(p,&status,0)==p&&WIFEXITED(status)&&WEXITSTATUS(status)==(before_commit?42:43));}
}
int main(){
 char dir[]="/tmp/atto-crdt-XXXXXX";assert(mkdtemp(dir));const std::string a=std::string(dir)+"/a.db",b=std::string(dir)+"/b.db";
 {Store x(a,"actor/i1",1,0),y(b,"actor/i1",1,1);assert((x.apply("first",1)==Pair{1,0}));assert((y.apply("first",-1)==Pair{0,1}));}
 child(a,true);child(a,false);
 {Store x(a,"actor/i1",1,0),y(b,"actor/i1",1,1);assert((x.image().value==Pair{2,0}));assert((x.apply("after",1)==Pair{2,0}));assert((x.apply("before",1)==Pair{3,0}));assert((x.apply("first",1)==Pair{1,0}));rejects([&]{x.apply("first",-1);});
  const auto old=x.image();x.apply("minus",-1);const auto newer=x.image();y.merge(newer,0);y.merge(old,0);y.merge(newer,0);x.merge(y.image(),1);assert(x.snapshot()==y.snapshot());
  auto bad=newer;bad.scope="other";rejects([&]{y.merge(bad,0);});bad=newer;bad.config=2;rejects([&]{y.merge(bad,0);});bad=newer;bad.value.p=cap+1;rejects([&]{y.merge(bad,0);});rejects([&]{y.merge(newer,1);});rejects([&]{x.merge(newer,0);});assert(x.snapshot()==y.snapshot());}
 {Store x(a,"actor/i1",1,0),y(b,"actor/i1",1,1);assert(x.snapshot()==y.snapshot());assert((x.image().value==Pair{3,1}));rejects([&]{Store wrong(a,"actor/i1",1,1);});rejects([&]{Store wrong(a,"actor/i1",2,0);});}
 // Four threads contend across two connections to the same writer database.
 const std::string concurrent=std::string(dir)+"/concurrent.db";
 std::array<std::array<Pair,16>,4> replies{};
 {Store x(concurrent,"actor/i1",1,0),y(concurrent,"actor/i1",1,0);
  std::array<std::thread,4> workers;std::array<std::exception_ptr,4> errors{};
  for(std::size_t t=0;t<workers.size();++t)workers[t]=std::thread([&,t]{
   try{for(std::size_t i=0;i<16;++i){const auto id=(i+t)%16;
    replies[t][id]=(t%2?y:x).apply("op"+std::to_string(id),id%2?-1:1);}}
   catch(...){errors[t]=std::current_exception();}
  });
  for(auto& worker:workers)worker.join();
  for(const auto& error:errors)if(error)std::rethrow_exception(error);
  for(const auto& row:replies)assert(row==replies[0]);
  assert((x.image().value==Pair{8,8}));assert(x.snapshot()==y.snapshot());}
 {Store reopened(concurrent,"actor/i1",1,0);
  for(std::size_t i=0;i<16;++i)assert(reopened.apply("op"+std::to_string(i),i%2?-1:1)==replies[0][i]);
  assert((reopened.image().value==Pair{8,8}));}
 // Corruption controls retain aggregate counts but invalidate an original result.
 const auto corrupt=[&](const char* name,const char* mutation,const char* expected){
  const std::string path=std::string(dir)+"/"+name+".db";
  {Store x(path,"actor/i1",1,0);x.apply("one",1);x.apply("two",-1);x.apply("three",1);}
  {Store x(path,"actor/i1",1,0);assert((x.image().value==Pair{2,1}));}
  {Db d(path);d.exec(mutation);}
  bool denied=false;try{Store damaged(path,"actor/i1",1,0);}
  catch(const std::runtime_error& e){denied=std::string(e.what())==expected;}assert(denied);
 };
 corrupt("wrong-pair","UPDATE receipts SET p=2,n=0 WHERE id='one'","invalid receipt history");
 corrupt("duplicate-rank","UPDATE receipts SET p=1,n=0 WHERE id='two'","invalid receipt history");
 corrupt("bad-step","UPDATE receipts SET p=0,n=1 WHERE id='one'","invalid receipt history");
 corrupt("real","UPDATE receipts SET p=1.5 WHERE id='one'","invalid receipt");
 corrupt("empty-id","UPDATE receipts SET id='' WHERE id='one'","invalid receipt identity");
 corrupt("nul-id","UPDATE receipts SET id=char(0)||id WHERE id='one'","invalid identity");
 corrupt("blob-id","UPDATE receipts SET id=X'6F6E65' WHERE id='one'","invalid receipt identity");
 corrupt("oversize-id","UPDATE receipts SET id=printf('%0129d',0) WHERE id='one'","invalid receipt identity");
 corrupt("missing","DELETE FROM receipts WHERE id='one'","invalid receipt history");
 corrupt("wrong-terminal","UPDATE components SET p=3 WHERE writer=0","component/receipt conservation");
 std::filesystem::remove_all(dir);
}
