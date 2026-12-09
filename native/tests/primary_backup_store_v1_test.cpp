#include <atomic>
#include "ores/durable/primary_backup_store_v1.hpp"
#include "ores/durable/actor_sync.hpp"
#include "ores/durable/controller_lock_v1.hpp"
#include "ores/durable/counter_turn.hpp"
#include "ores/durable/counter_directory.hpp"
#include <cassert>
#include <csignal>
#include <cerrno>
#include <cstdlib>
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
 // Real competing processes contend for a single expired lease. They use
 // separate connections and the same owner label; exactly one may acquire.
 const PrimaryBackupKeyV1 race_key{"tenant-1","payments","PaymentActor","race"};
 {PrimaryBackupStoreV1 s(db);s.register_actor(race_key,"payment.v1","0");
  auto t=s.claim(race_key,"previous",12000,1000);
  assert(s.commit(t,12001,0,"first","amount=1","payment.v1","1","first","one").revision==1);}
 int gate[2];assert(pipe(gate)==0);
 pid_t racers[2]={};
 for(int i=0;i<2;++i){
  racers[i]=fork();assert(racers[i]>=0);
  if(racers[i]==0){
   close(gate[1]);char signal=0;
   ssize_t n;do{n=read(gate[0],&signal,1);}while(n<0&&errno==EINTR);
   close(gate[0]);if(n!=1)_exit(71);
   try{PrimaryBackupStoreV1 s(db);auto t=s.claim(race_key,"same-owner",13000,1000);
    if(t.epoch!=2)_exit(72);
    auto r=s.commit(t,13000,1,"second","amount=1","payment.v1","2","second","two");
    if(r.duplicate||r.revision!=2)_exit(73);
    // Simulate a committed result that is never delivered to the client.
    raise(SIGKILL);_exit(74);
   }catch(const PrimaryBackupLeaseBusyV1&){_exit(20);}
   catch(...){_exit(75);}
  }
 }
 close(gate[0]);assert(write(gate[1],"xx",2)==2);close(gate[1]);
 int killed=0,busy_count=0;
 for(pid_t p:racers){int status=0;assert(waitpid(p,&status,0)==p);
  if(WIFSIGNALED(status)&&WTERMSIG(status)==SIGKILL)++killed;
  else if(WIFEXITED(status)&&WEXITSTATUS(status)==20)++busy_count;
  else assert(false&&"unexpected contender result");
 }
 assert(killed==1&&busy_count==1);
 {PrimaryBackupStoreV1 s(db);
  auto before=s.snapshot(race_key);assert(before.epoch==2&&before.revision==2&&before.state=="2");
  bool busy=false;try{(void)s.claim(race_key,"replacement",13999,1000);}catch(const PrimaryBackupLeaseBusyV1&){busy=true;}assert(busy);
  auto replacement=s.claim(race_key,"replacement",14000,1000);assert(replacement.epoch==3);
  auto retry=s.commit(replacement,14001,0,"second","amount=1","payment.v1","ignored","second","ignored");
  assert(retry.duplicate&&retry.revision==2&&retry.reply=="two");
  auto final=s.snapshot(race_key);assert(final.revision==2&&final.state=="2");
 }
 // Capacity is persisted, shared by all handles, and never evicts an old receipt.
 const std::string quota_db=std::string(dir)+"/quota.sqlite";
 const PrimaryBackupLimitsV1 limits{2,1,2};
 const PrimaryBackupKeyV1 k1{"tenant","ns","Actor","one"},k2{"tenant","ns","Actor","two"},k3{"tenant","ns","Actor","three"};
 {PrimaryBackupStoreV1 s(quota_db,limits);
  s.register_actor(k1,"v1","0");s.register_actor(k2,"v1","0");
  bool full=false;try{s.register_actor(k3,"v1","0");}catch(const std::length_error&){full=true;}assert(full);
  auto t=s.claim(k1,"a",1,1000);
  assert(s.commit(t,2,0,"op","inc","v1","1","inc","one").revision==1);
  bool denied=false;try{(void)s.commit(t,3,1,"new","inc","v1","2","inc","two");}catch(const std::length_error&){denied=true;}assert(denied);
  assert(s.snapshot(k1).revision==1&&s.snapshot(k1).state=="1");
  auto replay=s.commit(t,4,0,"op","inc","v1","ignored","inc","ignored");assert(replay.duplicate&&replay.reply=="one");
  auto t2=s.claim(k2,"b",5,1000);assert(s.commit(t2,6,0,"op","inc","v1","1","inc","one").revision==1);
 }
 {PrimaryBackupStoreV1 s(quota_db,limits);assert(s.snapshot(k1).revision==1);assert(s.snapshot(k2).revision==1);}
 bool mismatch=false;try{PrimaryBackupStoreV1 wrong(quota_db,{3,1,2});}catch(const std::logic_error&){mismatch=true;}assert(mismatch);
 // A global cap also applies when each individual actor has room.
 const std::string global_db=std::string(dir)+"/global.sqlite";
 {PrimaryBackupStoreV1 s(global_db,{2,2,1});s.register_actor(k1,"v1","0");s.register_actor(k2,"v1","0");
  auto t1=s.claim(k1,"a",1,1000),t2=s.claim(k2,"b",1,1000);
  assert(s.commit(t1,2,0,"op","inc","v1","1","inc","one").revision==1);
  bool full=false;try{(void)s.commit(t2,3,0,"op","inc","v1","1","inc","one");}catch(const std::length_error&){full=true;}assert(full);
  assert(s.snapshot(k2).revision==0&&s.snapshot(k2).state=="0");
 }
 // Direct-state leased authority uses the canonical sync_objects transaction.
 const std::string sync_db=std::string(dir)+"/leased-sync.sqlite";
 const SyncKey sk{"tenant","ns","Counter","leased"}, legacy{"tenant","ns","Counter","legacy"}, other{"other","ns","Counter","leased"};
 auto denied=[](auto&& fn){bool rejected=false;try{fn();}catch(const std::logic_error&){rejected=true;}assert(rejected);};
 {SqliteActorSync a(sync_db),b(sync_db);
  auto first=a.claim_leased_v1(sk,"A",1,10);
  assert(first.epoch==1&&first.deadline==11);
  denied([&]{(void)b.claim_leased_v1(sk,"A",2,10);});
  denied([&]{b.activate(sk,99);});
  denied([&]{(void)b.activate_next(sk);});
  denied([&]{(void)b.commit(sk,first.epoch,0,"op","inc","v1","1","one");});
  denied([&]{(void)b.admit_mail(sk,first.epoch,"mail","inc","v1");});
  denied([&]{(void)b.set_alarm(sk,first.epoch,0,5);});
  SyncLeaseUseV1 use{first,3};
  auto r=a.commit(sk,first.epoch,0,"op","inc","v1","1","one",false,nullptr,0,nullptr,nullptr,nullptr,&use);
  assert(r.revision==1&&!r.duplicate);
  auto renewed=b.renew_leased_v1(first,4,10);
  assert(renewed.epoch==1&&renewed.deadline==14);
  use.now=5;
  denied([&]{(void)a.lookup_receipt(sk,first.epoch,"op","inc","v1",nullptr,nullptr,&use);});
  denied([&]{(void)a.commit(sk,first.epoch,1,"op2","inc","v1","2","two",false,nullptr,0,nullptr,nullptr,nullptr,&use);});
  SyncLeaseUseV1 current{renewed,6};
  auto replay=a.lookup_receipt(sk,renewed.epoch,"op","inc","v1",nullptr,nullptr,&current);
  assert(replay&&replay->duplicate&&replay->reply=="one");
  denied([&]{(void)a.compact(sk,renewed.epoch,1);});
  auto other_lease=b.claim_leased_v1(other,"B",6,10);
  SyncLeaseUseV1 foreign{other_lease,6};
  denied([&]{(void)a.commit(sk,renewed.epoch,1,"op2","inc","v1","2","two",false,nullptr,0,nullptr,nullptr,nullptr,&foreign);});
  a.activate(legacy,1);
  denied([&]{(void)b.claim_leased_v1(legacy,"B",6,10);});
  assert(a.commit(legacy,1,0,"legacy-op","inc","v1","1","one").revision==1);
  SyncLeaseUseV1 expired{renewed,14};
  denied([&]{(void)a.commit(sk,renewed.epoch,1,"op2","inc","v1","2","two",false,nullptr,0,nullptr,nullptr,nullptr,&expired);});
  assert(a.snapshot(sk).revision==1);
 }
 {SqliteActorSync a(sync_db);
  auto successor=a.claim_leased_v1(sk,"B",14,10);
  assert(successor.epoch==2&&a.snapshot(sk).bytes=="1");
  SyncLeaseUseV1 use{successor,15};
  auto replay=a.lookup_receipt(sk,successor.epoch,"op","inc","v1",nullptr,nullptr,&use);
  assert(replay&&replay->reply=="one");
  auto r=a.commit(sk,successor.epoch,1,"op2","inc","v1","2","two",false,nullptr,0,nullptr,nullptr,nullptr,&use);
  assert(r.revision==2&&a.snapshot(sk).bytes=="2");
 }
 // The ordinary leased mailbox uses the same transaction as state and receipt.
 const std::string mail_db=std::string(dir)+"/leased-mail.sqlite";
 const SyncKey mk{"tenant","ns","Counter","leased-mail"};
 {SqliteActorSync a(mail_db),b(mail_db);
  auto first=a.claim_leased_v1(mk,"primary",1,10);
  SyncLeaseUseV1 use{first,2};
  auto admission=a.admit_mail(mk,first.epoch,"mail1","inc","v1","",&use);
  assert(admission.sequence>0);
  assert(a.pending_mail().empty()&&a.fair_pending_mail(64,2).empty());
  auto pending=a.pending_leased_mail_v1(use);assert(pending&&pending->operation_id=="mail1");
  denied([&]{(void)b.begin_mail(*pending,first.epoch,2);});
  denied([&]{(void)b.commit(mk,first.epoch,0,"mail1","inc","v1","1","one",false,nullptr,2,&*pending,nullptr,nullptr,&use);});
  auto started=a.begin_mail(*pending,first.epoch,2,&use);
  assert(started.attempt_epoch==first.epoch);
  auto fresh=b.renew_leased_v1(first,3,10);use.now=4;
  denied([&]{(void)a.fail_mail(started,first.epoch,4,&use);});
  denied([&]{(void)a.commit(mk,first.epoch,0,"mail1","inc","v1","1","one",false,nullptr,4,&started,nullptr,nullptr,&use);});
  SyncLeaseUseV1 current{fresh,4};
  assert(a.mail_pending(started,fresh.epoch,&current));
  auto result=b.commit(mk,fresh.epoch,0,"mail1","inc","v1","1","one",false,nullptr,4,&started,nullptr,nullptr,&current);
  assert(result.revision==1&&!result.duplicate);
  assert(!b.pending_leased_mail_v1(current));
  auto receipt=b.lookup_receipt(mk,fresh.epoch,"mail1","inc","v1",nullptr,nullptr,&current);
  assert(receipt&&receipt->reply=="one");
  auto second=b.admit_mail(mk,fresh.epoch,"mail2","inc","v1","",&current);assert(second.sequence>0);
  auto next=b.pending_leased_mail_v1(current);assert(next&&next->operation_id=="mail2");
  auto inflight=b.begin_mail(*next,fresh.epoch,4,&current);
  SyncLeaseUseV1 expired{fresh,13};
  denied([&]{(void)b.fail_mail(inflight,fresh.epoch,13,&expired);});
 }
 {SqliteActorSync a(mail_db);
  auto successor=a.claim_leased_v1(mk,"backup",13,10);
  SyncLeaseUseV1 use{successor,14};
  auto surviving=a.pending_leased_mail_v1(use);assert(surviving&&surviving->attempt_epoch==1);
  // Expiry alone is not physical retirement. Do not implicitly clear the old marker.
  denied([&]{(void)a.fail_mail(*surviving,successor.epoch,14,&use);});
  denied([&]{(void)a.commit(mk,successor.epoch,1,"mail2","inc","v1","2","two",false,nullptr,14,&*surviving,nullptr,nullptr,&use);});
  assert(a.snapshot(mk).revision==1&&a.snapshot(mk).bytes=="1");
  auto receipt=a.lookup_receipt(mk,successor.epoch,"mail1","inc","v1",nullptr,nullptr,&use);
  assert(receipt&&receipt->reply=="one");
 }
 // The same local controller guard used by CounterDirectory remains held
 // by a cooperating worker after the controller closes its own descriptor.
 // Logical lease expiry is independent of physical worker retirement.
 const std::string guard_db=std::string(dir)+"/retirement.sqlite";
 const SyncKey gk{"tenant","ns","Counter","guarded"};
 int ready[2],release[2];assert(pipe(ready)==0);assert(pipe(release)==0);
 pid_t worker=-1;
 {
  ControllerLockV1 controller(guard_db);
  {
   SqliteActorSync a(controller.path());
   auto first=a.claim_leased_v1(gk,"old",1,10);
   SyncLeaseUseV1 use{first,2};
   assert(a.admit_mail(gk,first.epoch,"work","inc","v1","",&use).sequence>0);
   auto pending=a.pending_leased_mail_v1(use);assert(pending);
   assert(a.begin_mail(*pending,first.epoch,2,&use).attempt_epoch==1);
  }
  // No SQLite connection is inherited by the child. Only the trusted
  // controller's locked open file description is retained across fork.
  worker=fork();assert(worker>=0);
  if(worker==0){
   close(ready[0]);close(release[1]);
   if(fcntl(controller.fd(),F_GETFD)<0)_exit(81);
   if(write(ready[1],"r",1)!=1)_exit(82);
   close(ready[1]);char signal=0;ssize_t n;
   do{n=read(release[0],&signal,1);}while(n<0&&errno==EINTR);
   close(release[0]);_exit(n==1?0:83);
  }
  close(ready[1]);close(release[0]);char signal=0;
  assert(read(ready[0],&signal,1)==1&&signal=='r');close(ready[0]);
 }
 // The parent controller is gone, but a second controller is excluded.
 denied([&]{ControllerLockV1 replacement(guard_db);});
 {
  // Low-level trusted diagnostic demonstrates why the lease alone cannot
  // serve as the physical retirement proof. Do not use this as a scheduler.
  SqliteActorSync a(guard_db);
  auto newer=a.claim_leased_v1(gk,"candidate",11,10);
  SyncLeaseUseV1 use{newer,12};auto surviving=a.pending_leased_mail_v1(use);
  assert(surviving&&surviving->attempt_epoch==1);
  denied([&]{(void)a.fail_mail(*surviving,newer.epoch,12,&use);});
  assert(a.snapshot(gk).revision==0);
 }
 denied([&]{ControllerLockV1 replacement(guard_db);});
 assert(write(release[1],"x",1)==1);close(release[1]);child_exit(worker,0);
 {
  ControllerLockV1 replacement(guard_db);
  SqliteActorSync a(replacement.path());
  assert(a.snapshot(gk).epoch==2&&a.snapshot(gk).revision==0);
  // Guard reacquisition is a cooperative retirement prerequisite, not an
  // authorization to clear a marker created by an unguarded host API.
 }
 // Guarded actors are a separate fresh-only profile. An attempt can be
 // recovered only under a subsequent controller lock generation.
 const std::string managed_db=std::string(dir)+"/guarded-managed.sqlite";
 const SyncKey managed{"tenant","ns","Counter","managed"}, raw_key{"tenant","ns","Counter","raw"};
 int child_ready[2],child_release[2];assert(pipe(child_ready)==0);assert(pipe(child_release)==0);
 pid_t held=-1;
 {
  SqliteActorSync raw(managed_db);
  auto raw_lease=raw.claim_leased_v1(raw_key,"raw",1,1);
  assert(raw_lease.epoch==1);
 }
 {
  SqliteActorSync a(managed_db,{},true);
  denied([&]{(void)a.claim_leased_v1(raw_key,"managed",2,10);});
  auto first=a.claim_leased_v1(managed,"primary",2,10);
  SyncLeaseUseV1 use{first,3};
  assert(a.admit_mail(managed,first.epoch,"guarded-work","inc","v1","",&use).sequence>0);
  auto m=a.pending_leased_mail_v1(use);assert(m);
  auto started=a.begin_mail(*m,first.epoch,3,&use);
  {
   SqliteActorSync raw(managed_db);
   denied([&]{(void)raw.pending_leased_mail_v1(use);});
   denied([&]{(void)raw.claim_leased_v1(managed,"raw",4,10);});
  }
  auto newer=a.claim_leased_v1(managed,"same-controller",12,10);
  SyncLeaseUseV1 newer_use{newer,13};
  denied([&]{(void)a.recover_retired_mail_v1(started,newer_use);});
  assert(a.snapshot(managed).revision==0);
  held=fork();assert(held>=0);
  if(held==0) {
   close(child_ready[0]);close(child_release[1]);
   // Child must not use the inherited SQLite handle; only hold the guard.
   if(fcntl(a.leased_controller_guard_fd_v1(),F_GETFD)<0)_exit(91);
   if(write(child_ready[1],"r",1)!=1)_exit(92);
   close(child_ready[1]);char signal=0;ssize_t n;
   do{n=read(child_release[0],&signal,1);}while(n<0&&errno==EINTR);
   close(child_release[0]);_exit(n==1?0:93);
  }
  close(child_ready[1]);close(child_release[0]);char signal=0;
  assert(read(child_ready[0],&signal,1)==1&&signal=='r');close(child_ready[0]);
 }
 denied([&]{SqliteActorSync blocked(managed_db,{},true);});
 assert(write(child_release[1],"x",1)==1);close(child_release[1]);child_exit(held,0);
 {
  SqliteActorSync a(managed_db,{},true);
  denied([&]{(void)a.claim_leased_v1(managed,"backup",21,1000);});
  auto t=a.claim_leased_v1(managed,"backup",22,1000);
  assert(t.epoch==3);
  SyncLeaseUseV1 use{t,23};auto m=a.pending_leased_mail_v1(use);
  assert(m&&m->attempt_epoch==1);
  auto wrong=*m;wrong.sequence+=1;
  denied([&]{(void)a.recover_retired_mail_v1(wrong,use);});
  assert(!a.recover_retired_mail_v1(*m,use));
  denied([&]{(void)a.recover_retired_mail_v1(*m,use);});
  assert(a.snapshot(managed).revision==0&&!a.pending_leased_mail_v1(use));
  use.now=123;auto retry=a.pending_leased_mail_v1(use);
  assert(retry&&retry->attempt_epoch==0&&retry->failures==1);
  auto started=a.begin_mail(*retry,t.epoch,use.now,&use);
  auto result=a.commit(managed,t.epoch,0,"guarded-work","inc","v1","1","one",false,nullptr,use.now,&started,nullptr,nullptr,&use);
  assert(result.revision==1&&!result.duplicate);
  assert(!a.pending_leased_mail_v1(use));
  auto receipt=a.lookup_receipt(managed,t.epoch,"guarded-work","inc","v1",nullptr,nullptr,&use);
  assert(receipt&&receipt->reply=="one");
 }
 // Exercise the actual guarded counter turn seam, including expiration
 // between guest dispatch and publication. No stale result is committed.
 const auto turn_db=std::string(dir)+"/guarded-turn.sqlite";
 const SyncKey tk{"tenant","ns","Counter","turn"};
 {
  SqliteActorSync s(turn_db,{},true);
  auto t=s.claim_leased_v1(tk,"A",1,10);
  SyncLeaseUseV1 use{t,2};
  assert(s.admit_mail(tk,t.epoch,"first","1:2",CounterTurn::schema,"",&use).sequence>0);
  auto mail=s.pending_leased_mail_v1(use);assert(mail);
  std::int64_t now=2;int entries=0;
  auto clock=[&]{return now;};
  auto guest=[&](auto n,auto op,auto d){++entries;assert(op==1);return n+d;};
  auto r=CounterTurn::run_guarded_mail_v1(s,*mail,t,guest,clock);
  assert(r&&r->revision==1&&r->reply=="2"&&entries==1);
  auto replay=CounterTurn::run_guarded_mail_v1(s,*mail,t,guest,clock);
  assert(replay&&replay->duplicate&&entries==1);
  assert(s.admit_mail(tk,t.epoch,"second","1:3",CounterTurn::schema,"",&use).sequence>0);
  auto next=s.pending_leased_mail_v1(use);assert(next);
  denied([&]{(void)CounterTurn::run_guarded_mail_v1(s,*next,t,
   [&](auto n,auto op,auto d){++entries;assert(op==1);now=11;return n+d;},clock);});
  assert(entries==2&&s.snapshot(tk).revision==1&&s.snapshot(tk).bytes=="2");
 }
 {
  SqliteActorSync s(turn_db,{},true);
  auto t=s.claim_leased_v1(tk,"B",11,1000);
  SyncLeaseUseV1 use{t,12};auto pending=s.pending_leased_mail_v1(use);
  assert(pending&&pending->attempt_epoch==1);
  assert(!s.recover_retired_mail_v1(*pending,use));
  use.now=112;auto retry=s.pending_leased_mail_v1(use);
  assert(retry&&retry->failures==1&&retry->attempt_epoch==0);
  auto r=CounterTurn::run_guarded_mail_v1(s,*retry,t,
    [](auto n,auto op,auto d){assert(op==1);return n+d;},[&]{return use.now;});
  assert(r&&r->revision==2&&r->reply=="5"&&s.snapshot(tk).bytes=="5");
 }
 // Bounded pump: recovery spends a single retry and never invokes guest.
 const auto pump_db=std::string(dir)+"/guarded-pump.sqlite";
 const SyncKey pk{"tenant","ns","Counter","pump"};
 using Kind=CounterTurn::GuardedStepKindV1;
 int launches=0;
 auto guest=[&](auto n,auto op,auto d){++launches;assert(op==1);return n+d;};
 {
  SqliteActorSync s(pump_db,{},true);
  auto t=s.claim_leased_v1(pk,"first",1,10);
  std::int64_t now=2;auto clock=[&]{return now;};
  assert(CounterTurn::pump_guarded_mail_v1(s,t,guest,clock).kind==Kind::idle);
  SyncLeaseUseV1 use{t,now};
  assert(s.admit_mail(pk,t.epoch,"a","1:2",CounterTurn::schema,"",&use).sequence>0);
  assert(s.admit_mail(pk,t.epoch,"b","1:3",CounterTurn::schema,"",&use).sequence>0);
  auto mail=s.pending_leased_mail_v1(use);assert(mail);
  (void)s.begin_mail(*mail,t.epoch,now,&use);
  denied([&]{(void)CounterTurn::pump_guarded_mail_v1(s,t,guest,clock);});
  assert(launches==0&&s.snapshot(pk).revision==0);
 }
 {
  SqliteActorSync s(pump_db,{},true);
  auto t=s.claim_leased_v1(pk,"second",11,1000);
  std::int64_t now=12;auto clock=[&]{return now;};
  auto recovery=CounterTurn::pump_guarded_mail_v1(s,t,guest,clock);
  assert(recovery.kind==Kind::retry_scheduled&&!recovery.receipt&&launches==0);
  assert(CounterTurn::pump_guarded_mail_v1(s,t,guest,clock).kind==Kind::idle);
  now=112;
  auto first=CounterTurn::pump_guarded_mail_v1(s,t,guest,clock);
  assert(first.kind==Kind::committed&&first.receipt&&first.receipt->reply=="2"&&launches==1);
  auto second=CounterTurn::pump_guarded_mail_v1(s,t,guest,clock);
  assert(second.kind==Kind::committed&&second.receipt&&second.receipt->reply=="5"&&launches==2);
  assert(CounterTurn::pump_guarded_mail_v1(s,t,guest,clock).kind==Kind::idle);
 }
 // Opt-in directory uses the existing bounded executor and the store's
 // single controller guard. Recover a prior controller's durable attempt.
 const auto directory_db=std::string(dir)+"/guarded-directory.sqlite";
 const SyncKey dk{"tenant","ns","Counter","directory"};
 const SyncKey forbidden{"other","ns","Counter","forbidden"};
 const std::string manifest="guarded-directory-test-v1";
 {
  SqliteActorSync s(directory_db,{},true);
  s.bind_deployment(manifest);
  auto t=s.claim_leased_v1(dk,"old",1,10);
  SyncLeaseUseV1 use{t,2};
  assert(s.admit_mail(dk,t.epoch,"old-work","1:2",CounterTurn::schema,"",&use).sequence>0);
  auto m=s.pending_leased_mail_v1(use);assert(m);
  (void)s.begin_mail(*m,t.epoch,2,&use);
 }
 int directory_calls=0;
 auto runner=CounterDirectory::KeyedGuest([&](const SyncKey& k,auto n,auto op,auto d){
  assert(k.object_id==dk.object_id&&op==1);
  assert(CounterDirectory::current_guest_guard_fd()>=0);
  assert(CounterDirectory::current_guest_deployment_matches(manifest));
  ++directory_calls;return n+d;
 });
 auto allow=CounterDirectory::Authorize([](const SyncKey& k){return k.tenant=="tenant";});
 {
  CounterDirectory directory(directory_db,runner,allow,16,4,1,{}, {}, {},manifest,false,{},false,{},true);
  denied([&]{(void)directory.claim_guarded_v1(forbidden,"new",60000);});
  denied([&]{(void)directory.send(dk,"legacy",1,1).get();});
  auto t=directory.claim_guarded_v1(dk,"new",10000).get();
  assert(t.epoch==2);
  auto renewed=directory.renew_guarded_v1(t,60000).get();
  denied([&]{(void)directory.pump_guarded_v1(t).get();});
  assert(directory.admit_guarded_v1(renewed,"new-work",1,3).get().sequence>0);
  auto recovery=directory.pump_guarded_v1(renewed).get();
  assert(recovery.kind==Kind::retry_scheduled&&!recovery.receipt&&directory_calls==0);
  std::this_thread::sleep_for(std::chrono::milliseconds(150));
  auto first=directory.pump_guarded_v1(renewed);
  auto second=directory.pump_guarded_v1(renewed);
  auto r1=first.get();auto r2=second.get();
  assert(r1.kind==Kind::committed&&r1.receipt&&r1.receipt->reply=="2");
  assert(r2.kind==Kind::committed&&r2.receipt&&r2.receipt->reply=="5");
  assert(directory_calls==2);
  assert(directory.pump_guarded_v1(renewed).get().kind==Kind::idle);
 }
 {SqliteActorSync s(directory_db);assert(s.snapshot(dk).revision==2&&s.snapshot(dk).bytes=="5");}
 // Renewal and pumping share a bounded tick; unknown guest results retain
 // the replacement receipt without falsely reporting a successful turn.
 const auto tick_db=std::string(dir)+"/guarded-tick.sqlite";
 const SyncKey tick_key{"tenant","ns","Counter","tick"};
 int tick_entries=0;
 {
  SqliteActorSync s(tick_db,{},true);
  auto t=s.claim_leased_v1(tick_key,"A",1,10);
  std::int64_t now=2;auto clock=[&]{return now;};
  auto good=[&](auto n,auto op,auto d){++tick_entries;assert(op==1);return n+d;};
  auto idle=CounterTurn::tick_guarded_mail_v1(s,t,20,5,good,clock);
  assert(!idle.renewed&&idle.step&&idle.step->kind==Kind::idle&&!idle.unresolved&&tick_entries==0);
  now=6;SyncLeaseUseV1 use{t,now};
  assert(s.admit_mail(tick_key,t.epoch,"a","1:2",CounterTurn::schema,"",&use).sequence>0);
  auto first=CounterTurn::tick_guarded_mail_v1(s,t,20,5,good,clock);
  assert(first.renewed&&first.lease.deadline==26&&first.step&&first.step->receipt&&first.step->receipt->reply=="2"&&!first.unresolved);
  denied([&]{(void)CounterTurn::tick_guarded_mail_v1(s,t,20,5,good,clock);});
  assert(tick_entries==1);
  now=21;use={first.lease,now};
  assert(s.admit_mail(tick_key,t.epoch,"b","1:3",CounterTurn::schema,"",&use).sequence>0);
  auto uncertain=CounterTurn::tick_guarded_mail_v1(s,first.lease,20,5,
      [&](auto,auto,auto)->std::int64_t{++tick_entries;throw std::runtime_error("guest result unknown");},clock);
  assert(uncertain.renewed&&uncertain.lease.deadline==41&&!uncertain.step&&uncertain.unresolved);
  assert(s.snapshot(tick_key).revision==1&&tick_entries==2);
  denied([&]{(void)CounterTurn::tick_guarded_mail_v1(s,first.lease,20,5,good,clock);});
  auto blocked=CounterTurn::tick_guarded_mail_v1(s,uncertain.lease,20,5,good,clock);
  assert(!blocked.renewed&&!blocked.step&&blocked.unresolved&&tick_entries==2);
  now=41;
  denied([&]{(void)CounterTurn::tick_guarded_mail_v1(s,uncertain.lease,20,5,good,clock);});
  now=40;
  denied([&]{(void)CounterTurn::tick_guarded_mail_v1(s,uncertain.lease,20,5,good,clock);});
 }
 {
  SqliteActorSync s(tick_db,{},true);
  auto t=s.claim_leased_v1(tick_key,"B",41,1000);
  std::int64_t now=42;auto clock=[&]{return now;};
  auto good=[&](auto n,auto op,auto d){++tick_entries;assert(op==1);return n+d;};
  auto recovery=CounterTurn::tick_guarded_mail_v1(s,t,1000,500,good,clock);
  assert(!recovery.renewed&&recovery.step&&recovery.step->kind==Kind::retry_scheduled&&tick_entries==2);
  now=142;
  auto completed=CounterTurn::tick_guarded_mail_v1(s,t,1000,500,good,clock);
  assert(completed.step&&completed.step->receipt&&completed.step->receipt->reply=="5"&&tick_entries==3);
 }
 // Exercise the public directory tick through the existing worker queue.
 const auto tick_directory_db=std::string(dir)+"/guarded-tick-directory.sqlite";
 {
  CounterDirectory directory(tick_directory_db,runner,allow,16,4,1,{}, {}, {},manifest,false,{},false,{},true);
  auto t=directory.claim_guarded_v1(dk,"tick",10000).get();
  assert(directory.admit_guarded_v1(t,"one",1,2).get().sequence>0);
  auto result=directory.tick_guarded_v1(t,60000,20000).get();
  assert(result.renewed&&result.lease.deadline>t.deadline&&result.step&&result.step->receipt&&result.step->receipt->reply=="2"&&!result.unresolved);
  denied([&]{(void)directory.tick_guarded_v1(t,60000,20000).get();});
 }
 // One registered background supervisor owns the renewal receipt and
 // serializes ingress with polling. Unknown execution faults stop polling.
 const auto supervised_db=std::string(dir)+"/guarded-supervised.sqlite";
 std::atomic<int> supervised_calls{0};
 {
  auto supervised_runner=CounterDirectory::KeyedGuest([&](const SyncKey& k,auto n,auto op,auto d)->std::int64_t{
   assert(k.object_id==dk.object_id&&op==1);
   ++supervised_calls;
   if(d==3)throw std::runtime_error("unknown worker outcome");
   return n+d;
  });
  CounterDirectory directory(supervised_db,supervised_runner,allow,16,4,1,{}, {}, {},manifest,false,{},false,{},true);
  auto lease=directory.claim_guarded_v1(dk,"supervisor",10000).get();
  denied([&]{directory.start_guarded_supervision_v1(lease,std::chrono::milliseconds(0),60000,20000);});
  directory.start_guarded_supervision_v1(lease,std::chrono::milliseconds(10),60000,20000);
  denied([&]{directory.start_guarded_supervision_v1(lease,std::chrono::milliseconds(10),60000,20000);});
  assert(directory.supervised_admit_v1("first",1,2).sequence>0);
  SqliteActorSync observer(supervised_db);
  const auto limit=CounterDirectory::Clock::now()+std::chrono::seconds(5);
  while(observer.snapshot(dk).revision!=1&&CounterDirectory::Clock::now()<limit)
   std::this_thread::sleep_for(std::chrono::milliseconds(10));
  assert(observer.snapshot(dk).bytes=="2"&&supervised_calls==1);
  assert(directory.supervised_admit_v1("unknown",1,3).sequence>0);
  const auto fault_limit=CounterDirectory::Clock::now()+std::chrono::seconds(5);
  while(!directory.guarded_supervisor_fault_v1()&&CounterDirectory::Clock::now()<fault_limit)
   std::this_thread::sleep_for(std::chrono::milliseconds(10));
  assert(directory.guarded_supervisor_fault_v1()&&supervised_calls==2);
  denied([&]{(void)directory.supervised_admit_v1("later",1,4);});
  std::this_thread::sleep_for(std::chrono::milliseconds(30));
  assert(supervised_calls==2&&observer.snapshot(dk).revision==1);
 }
 // Destruction joins the poller before releasing the controller lock.
 {SqliteActorSync s(supervised_db,{},true);assert(s.snapshot(dk).revision==1&&s.snapshot(dk).bytes=="2");}
 // One bounded poller rotates between registered actors. Unknown outcome
 // for A must not stop B or permit another launch for A.
 const auto multi_db=std::string(dir)+"/guarded-supervised-multi.sqlite";
 const SyncKey ma{"tenant","ns","Counter","multi-a"},mb{"tenant","ns","Counter","multi-b"};
 std::atomic<int> a_calls{0},b_calls{0};
 {
  auto run=CounterDirectory::KeyedGuest([&](const SyncKey& k,auto n,auto op,auto d)->std::int64_t{
   assert(op==1);
   if(k.object_id==ma.object_id){++a_calls;throw std::runtime_error("unknown A result");}
   assert(k.object_id==mb.object_id);++b_calls;return n+d;
  });
  CounterDirectory directory(multi_db,run,allow,16,2,1,{}, {}, {},manifest,false,{},false,{},true);
  auto a=directory.claim_guarded_v1(ma,"A",10000).get();
  auto b=directory.claim_guarded_v1(mb,"B",10000).get();
  directory.start_guarded_supervision_v1(a,std::chrono::milliseconds(10),60000,20000);
  directory.register_guarded_supervision_v1(b);
  denied([&]{directory.register_guarded_supervision_v1(b);});
  denied([&]{(void)directory.supervised_admit_v1("ambiguous",1,1);});
  assert(directory.supervised_admit_v1(ma,"a-first",1,2).sequence>0);
  assert(directory.supervised_admit_v1(mb,"b-first",1,3).sequence>0);
  SqliteActorSync observer(multi_db);
  const auto limit=CounterDirectory::Clock::now()+std::chrono::seconds(5);
  while((!directory.guarded_supervisor_fault_v1(ma)||observer.snapshot(mb).revision!=1)&&
        CounterDirectory::Clock::now()<limit)
   std::this_thread::sleep_for(std::chrono::milliseconds(10));
  assert(directory.guarded_supervisor_fault_v1(ma)&&!directory.guarded_supervisor_fault_v1(mb));
  assert(observer.snapshot(ma).revision==0&&observer.snapshot(mb).bytes=="3");
  denied([&]{(void)directory.supervised_admit_v1(ma,"denied",1,1);});
  assert(directory.supervised_admit_v1(mb,"b-next",1,4).sequence>0);
  const auto second_limit=CounterDirectory::Clock::now()+std::chrono::seconds(5);
  while(observer.snapshot(mb).revision!=2&&CounterDirectory::Clock::now()<second_limit)
   std::this_thread::sleep_for(std::chrono::milliseconds(10));
  assert(observer.snapshot(mb).bytes=="7"&&a_calls==1&&b_calls==2);
  denied([&]{(void)directory.unregister_guarded_supervision_v1(ma);});
  auto returned=directory.unregister_guarded_supervision_v1(mb);
  denied([&]{(void)directory.supervised_admit_v1(mb,"removed",1,1);});
  denied([&]{(void)directory.unregister_guarded_supervision_v1(mb);});
  // Removed from polling only: the exact returned lease remains usable
  // through the explicit control API, and can be registered again.
  assert(directory.admit_guarded_v1(returned,"manual",1,1).get().sequence>0);
  auto manual=directory.pump_guarded_v1(returned).get();
  assert(manual.receipt&&manual.receipt->reply=="8"&&b_calls==3);
  directory.register_guarded_supervision_v1(returned);
  assert(directory.supervised_admit_v1(mb,"registered",1,1).sequence>0);
  const auto third_limit=CounterDirectory::Clock::now()+std::chrono::seconds(5);
  while(observer.snapshot(mb).revision!=4&&CounterDirectory::Clock::now()<third_limit)
   std::this_thread::sleep_for(std::chrono::milliseconds(10));
  assert(observer.snapshot(mb).bytes=="9"&&a_calls==1&&b_calls==4);
 }
 {SqliteActorSync s(multi_db,{},true);assert(s.snapshot(ma).revision==0&&s.snapshot(mb).revision==4);}
 // Renewal-only maintenance must not touch persisted attempts, invoke a
 // guest, or reuse old receipts. Sample synthetic trusted time exactly.
 const auto maintenance_db=std::string(dir)+"/guarded-maintenance.sqlite";
 const SyncKey ka{"tenant","ns","Counter","maint-a"},kb{"tenant","ns","Counter","maint-b"},kc{"tenant","ns","Counter","maint-c"};
 {
  SqliteActorSync s(maintenance_db,{},true);
  auto a=s.claim_leased_v1(ka,"A",1,10);
  auto b=s.claim_leased_v1(kb,"B",1,12);
  auto c=s.claim_leased_v1(kc,"C",1,5);
  SyncLeaseUseV1 use{a,2};
  assert(s.admit_mail(ka,a.epoch,"work","1:2",CounterTurn::schema,"",&use).sequence>0);
  auto m=s.pending_leased_mail_v1(use);assert(m);
  auto attempt=s.begin_mail(*m,a.epoch,2,&use);
  std::int64_t now=6;auto clock=[&]{return now;};
  auto ra=CounterTurn::maintain_guarded_lease_v1(s,a,20,5,clock);
  assert(ra.renewed&&ra.lease.deadline==26);
  auto rb=CounterTurn::maintain_guarded_lease_v1(s,b,20,5,clock);
  assert(!rb.renewed&&rb.lease.deadline==13);
  denied([&]{(void)CounterTurn::maintain_guarded_lease_v1(s,c,20,5,clock);});
  denied([&]{(void)CounterTurn::maintain_guarded_lease_v1(s,a,20,5,clock);});
  auto still=s.pending_leased_mail_v1(SyncLeaseUseV1{ra.lease,now});
  assert(still&&still->sequence==attempt.sequence&&still->attempt_epoch==attempt.attempt_epoch&&still->failures==0);
  assert(s.snapshot(ka).revision==0&&s.snapshot(kb).revision==0&&s.snapshot(kc).revision==0);
  now=8;
  auto rb2=CounterTurn::maintain_guarded_lease_v1(s,rb.lease,20,5,clock);
  assert(rb2.renewed&&rb2.lease.deadline==28);
  assert(!s.pending_leased_mail_v1(SyncLeaseUseV1{rb2.lease,now}));
  denied([&]{(void)s.pending_leased_mail_v1(SyncLeaseUseV1{b,now});});
  assert(s.snapshot(ka).revision==0&&s.snapshot(kb).revision==0);
 }
 // Emptying the registry does not end the service or create a second
 // poller. Re-registration uses the existing polling thread.
 const auto removal_db=std::string(dir)+"/guarded-removal.sqlite";
 {
  CounterDirectory directory(removal_db,runner,allow,16,4,1,{}, {}, {},manifest,false,{},false,{},true);
  auto receipt=directory.claim_guarded_v1(dk,"remove",60000).get();
  directory.start_guarded_supervision_v1(receipt,std::chrono::milliseconds(10),60000,20000);
  auto returned=directory.unregister_guarded_supervision_v1(dk);
  denied([&]{directory.start_guarded_supervision_v1(returned,std::chrono::milliseconds(10),60000,20000);});
  denied([&]{(void)directory.supervised_admit_v1("empty",1,1);});
  directory.register_guarded_supervision_v1(returned);
  assert(directory.supervised_admit_v1(dk,"after-empty",1,2).sequence>0);
  SqliteActorSync observer(removal_db);
  const auto limit=CounterDirectory::Clock::now()+std::chrono::seconds(5);
  while(observer.snapshot(dk).revision!=1&&CounterDirectory::Clock::now()<limit)
   std::this_thread::sleep_for(std::chrono::milliseconds(10));
  assert(observer.snapshot(dk).bytes=="2");
 }
 // A blocked synchronous guest does not prevent maintenance of a peer's
 // receipt. Never renew the receipt owned by the outstanding tick.
 const auto peer_db=std::string(dir)+"/guarded-peer-maintenance.sqlite";
 const SyncKey slow_key{"tenant","ns","Counter","peer-slow"},healthy_key{"tenant","ns","Counter","peer-healthy"};
 {
  std::promise<void> entered,release;
  auto entered_future=entered.get_future();auto release_future=release.get_future();
  auto wall_ms=[] {return std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();};
  auto run=CounterDirectory::KeyedGuest([&](const SyncKey& k,auto n,auto op,auto d){
   assert(op==1);
   if(k.object_id==slow_key.object_id){entered.set_value();release_future.wait();}
   else {assert(k.object_id==healthy_key.object_id);}
   return n+d;
  });
  CounterDirectory directory(peer_db,run,allow,16,4,1,{}, {}, {},manifest,false,{},false,{},true);
  auto healthy=directory.claim_guarded_v1(healthy_key,"healthy",3500).get();
  auto slow=directory.claim_guarded_v1(slow_key,"slow",60000).get();
  directory.start_guarded_supervision_v1(healthy,std::chrono::milliseconds(10),60000,1000);
  directory.register_guarded_supervision_v1(slow);
  assert(directory.supervised_admit_v1(slow_key,"blocked",1,2).sequence>0);
  assert(entered_future.wait_for(std::chrono::seconds(5))==std::future_status::ready);
  // At guest entry the original peer receipt is not yet due.
  assert(healthy.deadline-wall_ms()>1000);
  const auto wait_until=std::chrono::system_clock::time_point(std::chrono::milliseconds(healthy.deadline+100));
  std::this_thread::sleep_until(wait_until);
  release.set_value();
  assert(directory.supervised_admit_v1(healthy_key,"peer",1,3).sequence>0);
  SqliteActorSync observer(peer_db);
  const auto limit=CounterDirectory::Clock::now()+std::chrono::seconds(5);
  while(observer.snapshot(healthy_key).revision!=1&&CounterDirectory::Clock::now()<limit)
   std::this_thread::sleep_for(std::chrono::milliseconds(10));
  assert(observer.snapshot(slow_key).bytes=="2"&&observer.snapshot(healthy_key).bytes=="3");
  assert(!directory.guarded_supervisor_fault_v1(slow_key)&&!directory.guarded_supervisor_fault_v1(healthy_key));
  auto returned=directory.unregister_guarded_supervision_v1(healthy_key);
  assert(returned.epoch==healthy.epoch&&returned.deadline>healthy.deadline);
 }
 std::filesystem::remove_all(dir);
}