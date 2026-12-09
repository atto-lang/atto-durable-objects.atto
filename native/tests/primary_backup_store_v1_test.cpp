#include "ores/durable/primary_backup_store_v1.hpp"
#include <cassert>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <sys/wait.h>
#include <unistd.h>
using namespace ores::durable;
static void child_exit(pid_t p,int expected){int s=0;assert(waitpid(p,&s,0)==p);assert(WIFEXITED(s));assert(WEXITSTATUS(s)==expected);}
int main(){
 char dir[]="/tmp/atto-primary-backup-XXXXXX";assert(mkdtemp(dir)!=nullptr);const std::string db=std::string(dir)+"/pb.sqlite";
 const PrimaryBackupKeyV1 key{"tenant-1","payments","PaymentActor","account-7"};
 {PrimaryBackupStoreV1 s(db);s.register_actor(key,"payment.v1","0");}
 int fds[2];assert(pipe(fds)==0);pid_t child=fork();assert(child>=0);
 if(child==0){close(fds[0]);try{PrimaryBackupStoreV1 p(db);auto t=p.claim(key,"process-A",1000,5000);auto c=p.commit(t,1001,0,"deposit-1","amount=10","payment.v1","10","event-1","receipt-1");if(c.duplicate||c.revision!=1)_exit(11);long long values[2]={t.epoch,t.lease_until_ms};if(write(fds[1],values,sizeof(values))!=sizeof(values))_exit(12);_exit(0);}catch(...){_exit(13);}}
 close(fds[1]);long long values[2]={};assert(read(fds[0],values,sizeof(values))==sizeof(values));close(fds[0]);child_exit(child,0);
 PrimaryBackupTokenV1 old{key,"process-A",values[0],values[1]};
 {PrimaryBackupStoreV1 b(db);bool busy=false;try{(void)b.claim(key,"process-B",1002,5000);}catch(const PrimaryBackupLeaseBusyV1&){busy=true;}assert(busy);
 // Reusing a primary's owner label must not mint another live token.
 bool same_owner_busy=false;try{(void)b.claim(key,"process-A",1002,5000);}catch(const PrimaryBackupLeaseBusyV1&){same_owner_busy=true;}assert(same_owner_busy);
 bool shorten=false;try{(void)b.renew(old,1002,1);}catch(const std::invalid_argument&){shorten=true;}assert(shorten);
 auto renewed=b.renew(old,1002,5000);assert(renewed.lease_until_ms==6002&&renewed.epoch==old.epoch);
 bool obsolete_renew=false;try{(void)b.renew(old,1003,5000);}catch(const PrimaryBackupStaleV1&){obsolete_renew=true;}assert(obsolete_renew);
 bool obsolete_commit=false;try{(void)b.commit(old,1003,1,"obsolete","amount=1","payment.v1","11","obsolete","bad");}catch(const PrimaryBackupStaleV1&){obsolete_commit=true;}assert(obsolete_commit);
 auto current=b.snapshot(key);assert(current.revision==1&&current.state=="10"&&current.lease_until_ms==6002);
 bool still_busy=false;try{(void)b.claim(key,"process-B",6001,5000);}catch(const PrimaryBackupLeaseBusyV1&){still_busy=true;}assert(still_busy);
 bool expired_renew=false;try{(void)b.renew(renewed,6002,5000);}catch(const PrimaryBackupStaleV1&){expired_renew=true;}assert(expired_renew);
 auto t=b.claim(key,"process-B",6002,5000);assert(t.epoch==old.epoch+1);
 bool stale=false;try{(void)b.commit(old,6003,1,"deposit-2","amount=5","payment.v1","15","event-2","bad");}catch(const PrimaryBackupStaleV1&){stale=true;}assert(stale);
 auto c=b.commit(t,6005,1,"deposit-2","amount=5","payment.v1","15","event-2","receipt-2");assert(!c.duplicate&&c.revision==2&&c.reply=="receipt-2");
 // Lost reply retry: valid clock, same immutable command and event, original result.
 auto d=b.commit(t,6006,0,"deposit-2","amount=5","payment.v1","ignored","event-2","ignored");assert(d.duplicate&&d.revision==2&&d.reply=="receipt-2");
 bool event_collision=false;try{(void)b.commit(t,6007,2,"deposit-2","amount=5","payment.v1","15","changed-event","bad");}catch(const std::logic_error& e){event_collision=std::string(e.what()).find("outbox event")!=std::string::npos;}assert(event_collision);
 bool rollback_retry=false;try{(void)b.commit(t,6005,0,"deposit-2","amount=5","payment.v1","ignored","event-2","ignored");}catch(const std::logic_error& e){rollback_retry=std::string(e.what()).find("clock moved backwards")!=std::string::npos;}assert(rollback_retry);
 bool collision=false;try{(void)b.commit(t,6007,2,"deposit-2","amount=6","payment.v1","16","event-3","bad");}catch(const std::logic_error& e){collision=std::string(e.what()).find("different command/schema")!=std::string::npos;}assert(collision);
 bool cas=false;try{(void)b.commit(t,6007,1,"deposit-3","amount=1","payment.v1","16","event-3","bad");}catch(const std::logic_error& e){cas=std::string(e.what()).find("revision conflict")!=std::string::npos;}assert(cas);
 auto s=b.snapshot(key);assert(s.epoch==t.epoch&&s.revision==2&&s.state=="15"&&s.owner=="process-B");
 bool clock=false;try{(void)b.claim(key,"process-C",6004,1000);}catch(const std::logic_error& e){clock=std::string(e.what()).find("clock moved backwards")!=std::string::npos;}assert(clock);}
 // Expiry observations must survive rejected calls and process restart.
 PrimaryBackupTokenV1 live{key,"process-B",old.epoch+1,11002};
 {PrimaryBackupStoreV1 b(db);bool expired=false;
 try{(void)b.commit(live,11002,2,"late","amount=1","payment.v1","16","late","bad");}catch(const PrimaryBackupStaleV1&){expired=true;}assert(expired);}
 {PrimaryBackupStoreV1 b(db);bool rollback=false;
 try{(void)b.commit(live,11001,2,"late","amount=1","payment.v1","16","late","bad");}catch(const std::logic_error& e){rollback=std::string(e.what()).find("clock moved backwards")!=std::string::npos;}assert(rollback);
 auto before=b.snapshot(key);assert(before.revision==2&&before.state=="15");
 auto t=b.claim(key,"process-C",11002,5000);assert(t.epoch==live.epoch+1);
 auto retry=b.commit(t,11003,0,"deposit-2","amount=5","payment.v1","ignored","event-2","ignored");assert(retry.duplicate&&retry.reply=="receipt-2");
 // A receipt must also identify the corresponding outbox operation, not merely its event bytes.
 sqlite3* raw=nullptr;assert(sqlite3_open_v2(db.c_str(),&raw,SQLITE_OPEN_READWRITE,nullptr)==SQLITE_OK);
 assert(sqlite3_exec(raw,"UPDATE pb_outbox_v1 SET op_id='forged' WHERE revision=2",nullptr,nullptr,nullptr)==SQLITE_OK);
 assert(sqlite3_close(raw)==SQLITE_OK);
 bool mismatch=false;try{(void)b.commit(t,11004,0,"deposit-2","amount=5","payment.v1","ignored","event-2","ignored");}catch(const std::logic_error& e){mismatch=std::string(e.what()).find("outbox event")!=std::string::npos;}assert(mismatch);
 assert(b.snapshot(key).revision==2);}
 std::filesystem::remove_all(dir);
}