#include "ores/durable/authenticated_receipt_store_v1.hpp"
#include <cassert>
#include <filesystem>
#include <iostream>
#include <thread>
#include <atomic>
#include <exception>
#include <sys/wait.h>
#include <unistd.h>
using namespace ores::durable::crdt_v1;
namespace ores::durable::crdt_v1 {
struct AuthenticatedReceiptTestAccessV1 {
 static void leave_suffix(AuthenticatedReceiptStoreV1& s){s.apply_impl("pending",1,[](int point){if(point==1)throw std::runtime_error("simulated lost anchor commit");});}
 static I freeze(const std::string& a,const ReceiptFreezeV1& p,void(*hook)(int)){return AuthenticatedReceiptStoreV1::freeze_receipts_impl(a,"actor/i1",1,0,p,hook);}
 static I key_rotation(AuthenticatedReceiptStoreV1& s,const ReceiptKeyRotationV1& p,const AuthKeyV1& next,void(*hook)(int)=nullptr){return s.rotate_receipt_key_impl(p,next,hook);}
 static I timed_takeover(const std::string& l,const std::string& a,const AuthKeyV1& k,const TakeoverPermitV1& p,I now,void(*hook)(int)=nullptr){return AuthenticatedReceiptStoreV1::takeover_impl(l,a,"actor/i1",1,0,k,p,hook,now);}
 static I timed_rotation(const std::string& a,const SupervisorRotationV1& p,I now){return AuthenticatedReceiptStoreV1::rotate_impl(a,"actor/i1",1,0,p,nullptr,now);}
 static I timed_membership(const std::string& a,const RecoveryRotationV1& p,I now){return AuthenticatedReceiptStoreV1::rotate_recovery_impl(a,"actor/i1",1,0,p,nullptr,now);}
 static I timed_emergency(const std::string& a,const EmergencyRecoveryV1& p,I now){return AuthenticatedReceiptStoreV1::emergency_impl(a,"actor/i1",1,0,p,nullptr,now);}
 static void membership_crash(const std::string& a,const RecoveryRotationV1& permit,int point){
  if(point==0)AuthenticatedReceiptStoreV1::rotate_recovery_impl(a,"actor/i1",1,0,permit,[](int p){if(p==0)_exit(70);});
  if(point==1)AuthenticatedReceiptStoreV1::rotate_recovery_impl(a,"actor/i1",1,0,permit,[](int p){if(p==1)_exit(71);});
 }
 static void recovery_crash(const std::string& a,const EmergencyRecoveryV1& permit,int point){
  if(point==0)AuthenticatedReceiptStoreV1::emergency_impl(a,"actor/i1",1,0,permit,[](int p){if(p==0)_exit(60);});
  if(point==1)AuthenticatedReceiptStoreV1::emergency_impl(a,"actor/i1",1,0,permit,[](int p){if(p==1)_exit(61);});
 }
 static void rotate_crash(const std::string& a,const SupervisorRotationV1& permit,int point){
  if(point==0)AuthenticatedReceiptStoreV1::rotate_impl(a,"actor/i1",1,0,permit,[](int p){if(p==0)_exit(50);});
  if(point==1)AuthenticatedReceiptStoreV1::rotate_impl(a,"actor/i1",1,0,permit,[](int p){if(p==1)_exit(51);});
 }
 static void crash(AuthenticatedReceiptStoreV1& s,int point){
  if(point==0)s.apply_impl("crash0",1,[](int p){if(p==0)_exit(40);});
  if(point==1)s.apply_impl("crash1",1,[](int p){if(p==1)_exit(41);});
  if(point==2)s.apply_impl("crash2",-1,[](int p){if(p==2)_exit(42);});
 }
};
}
namespace {
using Base=AuthenticatedReceiptStoreV1;
const I fixture_now=std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();
const AdminWindowV1 fixture_window{fixture_now-60,fixture_now+600};
// Public deterministic TEST keys and capabilities; production must use CSPRNG.
WriterCapabilityV1 token(I e){WriterCapabilityV1 k{};for(size_t i=0;i<8;++i)k[i]=static_cast<unsigned char>(static_cast<std::uint64_t>(e)>>(8*i));k[31]=0x99;return k;}
std::string instance(const std::string& path){std::array<unsigned char,32> bytes{};unsigned int n=0;assert(EVP_Digest(path.data(),path.size(),bytes.data(),&n,EVP_sha256(),nullptr)==1&&n==32);const char* hex="0123456789abcdef";std::string result;for(auto b:bytes){result+=hex[b>>4];result+=hex[b&15];}return result;}
using Pkey=std::unique_ptr<EVP_PKEY,decltype(&EVP_PKEY_free)>;
Pkey signing_key(int which=0){SupervisorPublicV1 seed{};seed[0]=static_cast<unsigned char>(0x55+which);return Pkey(EVP_PKEY_new_raw_private_key(EVP_PKEY_ED25519,nullptr,seed.data(),seed.size()),EVP_PKEY_free);}
SupervisorPublicV1 public_key(int which=0){auto k=signing_key(which);SupervisorPublicV1 pub{};size_t n=pub.size();assert(k&&EVP_PKEY_get_raw_public_key(k.get(),pub.data(),&n)==1&&n==pub.size());return pub;}
SupervisorSignatureV1 sign(const std::string& msg,int which){auto k=signing_key(which);SupervisorSignatureV1 sig{};std::unique_ptr<EVP_MD_CTX,decltype(&EVP_MD_CTX_free)> ctx(EVP_MD_CTX_new(),EVP_MD_CTX_free);size_t n=sig.size();assert(k&&ctx&&EVP_DigestSignInit(ctx.get(),nullptr,nullptr,nullptr,k.get())==1&&EVP_DigestSign(ctx.get(),sig.data(),&n,reinterpret_cast<const unsigned char*>(msg.data()),msg.size())==1&&n==sig.size());return sig;}
TakeoverPermitV1 permit(const std::string& ap,const std::string& scope,I config,I writer,I e,const WriterCapabilityV1& next,int signer=0,I generation=1){
 TakeoverPermitV1 p{instance(ap),e,Base::capability_digest(next),generation,{}};p.window=fixture_window;p.signature=sign(Base::permit_message(scope,config,writer,p),signer);return p;
}
SupervisorRotationV1 rotation(const std::string& ap,I generation,int old_signer,int next_signer,const std::string& scope="actor/i1"){
 SupervisorRotationV1 p{instance(ap),generation,public_key(next_signer),{}, {}};p.window=fixture_window;auto msg=Base::rotation_message(scope,1,0,p);p.current_signature=sign(msg,old_signer);p.next_signature=sign(msg,next_signer);return p;
}
EmergencyRecoveryV1 recovery(const std::string& ap,I generation,I epoch,int next_signer,I next_token,I first=0,I second=1,const std::string& scope="actor/i1"){
 EmergencyRecoveryV1 p{instance(ap),generation,epoch,public_key(next_signer),Base::capability_digest(token(next_token)),{}, {}};
 p.window=fixture_window;auto msg=Base::recovery_message(scope,1,0,p);p.next_signature=sign(msg,next_signer);p.approvals={RecoveryApprovalV1{first,sign(msg,10+static_cast<int>(first))},RecoveryApprovalV1{second,sign(msg,10+static_cast<int>(second))}};return p;
}
RecoveryRotationV1 membership(const std::string& ap,I gen,I slot,int next,int first=0,int second=1,int first_key=10,int second_key=11){
 RecoveryRotationV1 p{instance(ap),gen,slot,public_key(next),{}, {}};p.window=fixture_window;auto msg=Base::recovery_rotation_message("actor/i1",1,0,p);p.next_signature=sign(msg,next);p.approvals={RecoveryApprovalV1{first,sign(msg,first_key)},RecoveryApprovalV1{second,sign(msg,second_key)}};return p;
}
struct S:Base {
 S(const std::string& l,const std::string& a,const std::string& scope,I c,I w,const AuthKeyV1& k,I e):Base(l,a,scope,c,w,k,e,token(e)){}
 static void provision(const std::string& l,const std::string& a,const std::string& scope,I c,I w,const AuthKeyV1& k){Base::provision(l,a,scope,c,w,k,token(1),instance(a),public_key(),{public_key(10),public_key(11),public_key(12)});}
 static I takeover(const std::string& l,const std::string& a,const std::string& scope,I c,I w,const AuthKeyV1& k,I e){return Base::takeover(l,a,scope,c,w,k,permit(a,scope,c,w,e,token(e==std::numeric_limits<I>::max()?e:e+1)));}
};
// Public deterministic fixture bytes, never use as a production key.
AuthKeyV1 key(){AuthKeyV1 k{};for(size_t i=0;i<k.size();i++)k[i]=static_cast<unsigned char>(i+1);return k;}
template<class F> void reject(F f,const char* reason){bool ok=false;try{f();}catch(const std::runtime_error& e){ok=std::string(e.what())==reason;if(!ok)std::cerr<<"unexpected: "<<e.what()<<" expected "<<reason<<'\n';}assert(ok);}
void backup(const std::string& from,const std::string& to){Db src(from,false),dst(to);sqlite3_backup* b=sqlite3_backup_init(dst.db,"main",src.db,"main");assert(b);assert(sqlite3_backup_step(b,-1)==SQLITE_DONE);assert(sqlite3_backup_finish(b)==SQLITE_OK);}
void crash(const std::string& l,const std::string& a,int point){pid_t p=fork();assert(p>=0);if(!p){try{S s(l,a,"actor/i1",1,0,key(),1);AuthenticatedReceiptTestAccessV1::crash(s,point);_exit(99);}catch(...){_exit(98);}}int status=0;assert(waitpid(p,&status,0)==p&&WIFEXITED(status)&&WEXITSTATUS(status)==40+point);}
}
int main(){
 char tmp[]="/tmp/atto-auth-receipt-XXXXXX";assert(mkdtemp(tmp));std::string dir=tmp,l=dir+"/local",a=dir+"/anchor";
 S::provision(l,a,"actor/i1",1,0,key());
 {S s(l,a,"actor/i1",1,0,key(),1);assert((s.read().pair==Pair{0,0}));assert((s.apply("first",1)==Pair{1,0}));}
 backup(l,dir+"/old");
 crash(l,a,0);
 {S s(l,a,"actor/i1",1,0,key(),1);assert(s.read().rank==1);assert((s.apply("crash0",1)==Pair{2,0}));}
 crash(l,a,1);
 {S s(l,a,"actor/i1",1,0,key(),1);assert(s.read().rank==3);assert((s.apply("crash1",1)==Pair{3,0}));}
 crash(l,a,2);
 {S s(l,a,"actor/i1",1,0,key(),1);assert(s.read().rank==4);assert((s.apply("crash2",-1)==Pair{3,1}));assert((s.apply("first",1)==Pair{1,0}));reject([&]{s.apply("first",-1);},"operation collision");}
 reject([&]{S s(dir+"/old",a,"actor/i1",1,0,key(),1);},"anchor prefix missing or divergent");
 auto wrong=key();wrong[0]^=1;reject([&]{S s(l,a,"actor/i1",1,0,wrong,1);},"receipt authentication failed");
 reject([&]{S s(l,a,"actor/i2",1,0,key(),1);},"identity mismatch");
 reject([&]{S s(l,a,"actor/i1",2,0,key(),1);},"identity mismatch");
 reject([&]{S s(l,a,"actor/i1",1,1,key(),1);},"identity mismatch");
 reject([&]{S s(l,dir+"/missing", "actor/i1",1,0,key(),1);},"open");assert(!std::filesystem::exists(dir+"/missing"));
 reject([&]{S::provision(l,a,"actor/i1",1,0,key());},"provision requires empty databases");
 // Same-delta ID swap is structurally valid but breaks the MAC chain.
 backup(l,dir+"/swap");{Db d(dir+"/swap",false);d.exec("UPDATE receipts SET id='temporary' WHERE id='first';UPDATE receipts SET id='first' WHERE id='crash0';UPDATE receipts SET id='crash0' WHERE id='temporary'");}
 reject([&]{S s(dir+"/swap",a,"actor/i1",1,0,key(),1);},"receipt authentication failed");
 backup(l,dir+"/mac");{Db d(dir+"/mac",false);d.exec("UPDATE receipts SET mac=printf('%064d',0) WHERE rank=4");}
 reject([&]{S s(dir+"/mac",a,"actor/i1",1,0,key(),1);},"receipt authentication failed");
 // A correctly MACed divergent history at the same rank cannot replace anchor.
 std::string dl=dir+"/divergent",da=dir+"/divergent-anchor";S::provision(dl,da,"actor/i1",1,0,key());
 {S s(dl,da,"actor/i1",1,0,key(),1);s.apply("other",1);s.apply("second",1);s.apply("third",1);s.apply("fourth",-1);}
 reject([&]{S s(dl,a,"actor/i1",1,0,key(),1);},"anchor prefix missing or divergent");
 // Concurrent operations across independent connections serialize on the anchor.
 {S x(l,a,"actor/i1",1,0,key(),1),y(l,a,"actor/i1",1,0,key(),1);std::array<std::array<Pair,8>,4> replies{};std::array<std::exception_ptr,4> errors{};std::array<std::thread,4> threads;
  for(size_t t=0;t<4;++t)threads[t]=std::thread([&,t]{try{for(size_t j=0;j<8;++j){size_t i=(j+t)%8;replies[t][i]=(t%2?x:y).apply("parallel"+std::to_string(i),i%2?-1:1);}}catch(...){errors[t]=std::current_exception();}});
  for(auto& t:threads)t.join();
  for(auto& e:errors)if(e)std::rethrow_exception(e);
  for(auto& r:replies)assert(r==replies[0]);
 assert(x.read().rank==12);assert((x.read().pair==Pair{7,5}));assert(x.read().mac==y.read().mac);}
 {S s(l,a,"actor/i1",1,0,key(),1);assert(s.read().rank==12);}
 // Existing handles and a separate live process must be fenced after takeover.
 std::string fl=dir+"/fenced-local",fa=dir+"/fenced-anchor";
 S::provision(fl,fa,"actor/i1",1,0,key());
 int ready[2],go[2];assert(pipe(ready)==0&&pipe(go)==0);
 pid_t stale=fork();assert(stale>=0);
 if(!stale){close(ready[0]);close(go[1]);try{
  S old(fl,fa,"actor/i1",1,0,key(),1);old.apply("old",1);
  char signal='r';if(write(ready[1],&signal,1)!=1||read(go[0],&signal,1)!=1)_exit(90);
  reject([&]{old.read();},"writer fenced");
  reject([&]{old.apply("late",1);},"writer fenced");
  reject([&]{old.apply("old",1);},"writer fenced");_exit(0);
 }catch(...){_exit(91);}}
 close(ready[1]);close(go[0]);char signal=0;assert(read(ready[0],&signal,1)==1&&signal=='r');
 {S old(fl,fa,"actor/i1",1,0,key(),1);
  assert(S::takeover(fl,fa,"actor/i1",1,0,key(),1)==2);
  reject([&]{old.read();},"writer fenced");reject([&]{old.apply("late",1);},"writer fenced");
  reject([&]{S wrong(fl,fa,"actor/i1",1,0,key(),1);},"writer fenced");
  reject([&]{S::takeover(fl,fa,"actor/i1",1,0,key(),1);},"writer fenced");
  S next(fl,fa,"actor/i1",1,0,key(),2);assert((next.apply("old",1)==Pair{1,0}));assert((next.apply("new",-1)==Pair{1,1}));}
 assert(write(go[1],&signal,1)==1);close(go[1]);close(ready[0]);int status=0;
 assert(waitpid(stale,&status,0)==stale&&WIFEXITED(status)&&WEXITSTATUS(status)==0);
 // Competing supervisors with the same expected epoch: exactly one wins.
 std::array<I,2> outcomes{};std::array<std::exception_ptr,2> errs{};std::array<std::thread,2> contenders;
 for(size_t i=0;i<2;++i)contenders[i]=std::thread([&,i]{try{outcomes[i]=S::takeover(fl,fa,"actor/i1",1,0,key(),2);}catch(const std::runtime_error& e){if(std::string(e.what())=="writer fenced")outcomes[i]=-1;else errs[i]=std::current_exception();}catch(...){errs[i]=std::current_exception();}});
 for(auto& t:contenders)t.join();
 for(auto& e:errs)if(e)std::rethrow_exception(e);
 assert((outcomes[0]==3&&outcomes[1]==-1)||(outcomes[1]==3&&outcomes[0]==-1));
 {S now(fl,fa,"actor/i1",1,0,key(),3);assert(now.read().rank==2);}
 // Recover a committed but unanchored suffix before granting the replacement epoch.
 std::string rl=dir+"/recovery-local",ra=dir+"/recovery-anchor";
 S::provision(rl,ra,"actor/i1",1,0,key());crash(rl,ra,1);
 assert(S::takeover(rl,ra,"actor/i1",1,0,key(),1)==2);
 {S now(rl,ra,"actor/i1",1,0,key(),2);assert(now.read().rank==1);assert((now.apply("crash1",1)==Pair{1,0}));}
 reject([&]{S::takeover(dir+"/old",a,"actor/i1",1,0,key(),1);},"anchor prefix missing or divergent");
 {S now(l,a,"actor/i1",1,0,key(),1);assert(now.read().rank==12);}
 // Knowing the new epoch and receipt key is not sufficient to become writer.
 reject([&]{Base impersonator(fl,fa,"actor/i1",1,0,key(),3,token(1));},"writer capability denied");
 auto good=permit(fa,"actor/i1",1,0,3,token(4));
 auto forged=permit(fa,"actor/i1",1,0,3,token(4),true);
 reject([&]{Base::takeover(fl,fa,"actor/i1",1,0,key(),forged);},"takeover authorization denied");
 auto altered=good;altered.next_digest=Base::capability_digest(token(5));
 reject([&]{Base::takeover(fl,fa,"actor/i1",1,0,key(),altered);},"takeover authorization denied");
 auto cross=permit(ra,"actor/i1",1,0,3,token(4));
 reject([&]{Base::takeover(fl,fa,"actor/i1",1,0,key(),cross);},"wrong anchor instance");
 auto cross_scope=permit(fa,"actor/other",1,0,3,token(4));
 reject([&]{Base::takeover(fl,fa,"actor/i1",1,0,key(),cross_scope);},"takeover authorization denied");
 auto reused=permit(fa,"actor/i1",1,0,3,token(1));
 reject([&]{Base::takeover(fl,fa,"actor/i1",1,0,key(),reused);},"writer capability reused");
 {S now(fl,fa,"actor/i1",1,0,key(),3);assert(now.read().rank==2);}
 assert(Base::takeover(fl,fa,"actor/i1",1,0,key(),good)==4);
 reject([&]{Base::takeover(fl,fa,"actor/i1",1,0,key(),good);},"writer fenced");
 reject([&]{Base impersonator(fl,fa,"actor/i1",1,0,key(),4,token(3));},"writer capability denied");
 {S now(fl,fa,"actor/i1",1,0,key(),4);assert(now.read().rank==2);}
 // Exhaustion is rejected without wrapping or modifying the head.
 {Db d(fa,false);d.exec("UPDATE anchor_head SET epoch=9223372036854775807");}
 reject([&]{S::takeover(fl,fa,"actor/i1",1,0,key(),std::numeric_limits<I>::max());},"writer epoch exhausted");
 {Db d(fa,false);Stmt q(d,"UPDATE anchor_head SET epoch=4");q.done();}
 {S now(fl,fa,"actor/i1",1,0,key(),4);assert(now.read().rank==2);}
 // Key retirement invalidates pending permits without advancing writer epoch.
 const std::string kl=dir+"/key-local",ka=dir+"/key-anchor";
 S::provision(kl,ka,"actor/i1",1,0,key());
 S current(kl,ka,"actor/i1",1,0,key(),1);assert((current.apply("A",1)==Pair{1,0}));
 const auto old_permit=permit(ka,"actor/i1",1,0,1,token(2));
 const auto r1=rotation(ka,1,0,1);
 const auto rotate=[&](const SupervisorRotationV1& p){return Base::rotate_supervisor(ka,"actor/i1",1,0,p);};
 const auto observed=[&]{return Base::supervisor_status(ka,"actor/i1",1,0,instance(ka));};
 auto bad=r1;bad.current_signature[0]^=1;reject([&]{rotate(bad);},"rotation authorization denied");
 bad=r1;bad.next_signature[0]^=1;reject([&]{rotate(bad);},"replacement proof denied");
 reject([&]{rotate(rotation(fa,1,0,1));},"wrong anchor instance");
 reject([&]{rotate(rotation(ka,1,0,1,"actor/other"));},"rotation authorization denied");
 assert(observed().generation==1&&observed().public_key==public_key(0));
 // Actual process exits before/after the trusted anchor commits rotation.
 for(int point=0;point<2;++point){pid_t p=fork();assert(p>=0);if(!p){try{AuthenticatedReceiptTestAccessV1::rotate_crash(ka,r1,point);_exit(98);}catch(...){_exit(99);}}int st=0;assert(waitpid(p,&st,0)==p&&WIFEXITED(st)&&WEXITSTATUS(st)==50+point);assert(observed().generation==1+point&&observed().public_key==public_key(point));}
 reject([&]{rotate(r1);},"supervisor generation fenced");
 reject([&]{Base::takeover(kl,ka,"actor/i1",1,0,key(),old_permit);},"supervisor generation fenced");
 auto relabeled=old_permit;relabeled.key_generation=2;reject([&]{Base::takeover(kl,ka,"actor/i1",1,0,key(),relabeled);},"takeover authorization denied");
 reject([&]{Base::takeover(kl,ka,"actor/i1",1,0,key(),permit(ka,"actor/i1",1,0,1,token(2),0,2));},"takeover authorization denied");
 // Retirement is separate from writer fencing; existing writer remains valid.
 assert((current.apply("B",-1)==Pair{1,1}));
 reject([&]{rotate(rotation(ka,2,1,0));},"supervisor key reused");
 assert(observed().generation==2);
 assert(Base::takeover(kl,ka,"actor/i1",1,0,key(),permit(ka,"actor/i1",1,0,1,token(2),1,2))==2);
 reject([&]{current.read();},"writer fenced");
 // Two simultaneous valid rotations for the same generation, one winner.
 std::array<I,2> rotations{};std::array<std::exception_ptr,2> failures{};std::array<std::thread,2> rotating;
 for(std::size_t i=0;i<2;++i)rotating[i]=std::thread([&,i]{try{rotations[i]=rotate(rotation(ka,2,1,static_cast<int>(i)+2));}catch(const std::runtime_error& e){if(std::string(e.what())=="supervisor generation fenced")rotations[i]=-1;else failures[i]=std::current_exception();}catch(...){failures[i]=std::current_exception();}});
 for(auto& t:rotating)t.join();
 for(auto& e:failures)if(e)std::rethrow_exception(e);
 assert((rotations[0]==3&&rotations[1]==-1)||(rotations[1]==3&&rotations[0]==-1));const int winner=rotations[0]==3?2:3;
 assert(observed().generation==3&&observed().public_key==public_key(winner));
 // Reconciliation reports the current authority, not a fabricated historical receipt.
 reject([&]{Base::supervisor_status(ka,"actor/i1",1,0,instance(fa));},"wrong anchor instance");
 {Db d(ka,false);d.exec("UPDATE authority SET key_generation=9223372036854775807");}
 reject([&]{rotate(rotation(ka,std::numeric_limits<I>::max(),winner,4));},"supervisor generation exhausted");
 assert(observed().generation==std::numeric_limits<I>::max()&&observed().public_key==public_key(winner));
 // A takeover and rotation serialize at the same trusted anchor.
 const std::string ql=dir+"/race-local",qa=dir+"/race-anchor";
 S::provision(ql,qa,"actor/i1",1,0,key());
 const auto qt=permit(qa,"actor/i1",1,0,1,token(2));const auto qr=rotation(qa,1,0,1);
 I transfer_result=0,rotation_result=0;std::exception_ptr transfer_error,rotation_error;
 std::thread transfer([&]{try{transfer_result=Base::takeover(ql,qa,"actor/i1",1,0,key(),qt);}catch(const std::runtime_error& e){if(std::string(e.what())=="supervisor generation fenced")transfer_result=-1;else transfer_error=std::current_exception();}catch(...){transfer_error=std::current_exception();}});
 std::thread rotate_thread([&]{try{rotation_result=Base::rotate_supervisor(qa,"actor/i1",1,0,qr);}catch(...){rotation_error=std::current_exception();}});
 transfer.join();rotate_thread.join();if(transfer_error)std::rethrow_exception(transfer_error);if(rotation_error)std::rethrow_exception(rotation_error);
 assert(rotation_result==2&&(transfer_result==2||transfer_result==-1));
 {S active(ql,qa,"actor/i1",1,0,key(),transfer_result==2?2:1);assert(active.read().rank==0);}
 // Emergency recovery requires two distinct offline keys, not the supervisor.
 const std::string el=dir+"/emergency-local",ea=dir+"/emergency-anchor";
 S::provision(el,ea,"actor/i1",1,0,key());
 {S x(el,ea,"actor/i1",1,0,key(),1);assert((x.apply("A",1)==Pair{1,0}));}
 crash(el,ea,1); // committed local suffix, not yet anchored
 const auto er=recovery(ea,1,1,1,2);const auto prior=permit(ea,"actor/i1",1,0,1,token(3));
 const auto recover=[&](const EmergencyRecoveryV1& p){return Base::emergency_recover(ea,"actor/i1",1,0,p);};
 auto bad_er=er;bad_er.approvals[1]=bad_er.approvals[0];reject([&]{recover(bad_er);},"duplicate recovery signer");
 bad_er=er;bad_er.approvals[1].signature[0]^=1;reject([&]{recover(bad_er);},"recovery authorization denied");
 bad_er=er;bad_er.approvals[1].signature=sign(Base::recovery_message("actor/i1",1,0,er),0);reject([&]{recover(bad_er);},"recovery authorization denied");
 bad_er=er;bad_er.approvals[1].slot=3;reject([&]{recover(bad_er);},"invalid recovery slot");
 bad_er=er;bad_er.next_signature[0]^=1;reject([&]{recover(bad_er);},"replacement proof denied");
 reject([&]{recover(recovery(qa,1,1,1,2));},"wrong anchor instance");
 reject([&]{recover(recovery(ea,1,1,1,2,0,1,"actor/other"));},"recovery authorization denied");
 reject([&]{recover(recovery(ea,1,1,10,2));},"recovery key cannot supervise");
 reject([&]{Base::rotate_supervisor(ea,"actor/i1",1,0,rotation(ea,1,0,10));},"recovery key cannot supervise");
 reject([&]{recover(recovery(ea,1,1,0,2));},"supervisor key reused");
 reject([&]{recover(recovery(ea,1,1,1,1));},"writer capability reused");
 // Temporarily remove the local database: the emergency authority must still fence.
 std::filesystem::rename(el,el+".held");
 for(int point=0;point<2;++point){pid_t p=fork();assert(p>=0);if(!p){try{AuthenticatedReceiptTestAccessV1::recovery_crash(ea,er,point);_exit(98);}catch(...){_exit(99);}}int st=0;assert(waitpid(p,&st,0)==p&&WIFEXITED(st)&&WEXITSTATUS(st)==60+point);
  auto state=Base::supervisor_status(ea,"actor/i1",1,0,instance(ea));assert(state.generation==1+point&&state.public_key==public_key(point));
  Db db(ea,false);Stmt q(db,"SELECT epoch,rank FROM anchor_head");assert(q.row()&&q.get(0)==1+point&&q.get(1)==1);}
 std::filesystem::rename(el+".held",el);
 reject([&]{recover(er);},"supervisor generation fenced");
 reject([&]{Base::takeover(el,ea,"actor/i1",1,0,key(),prior);},"writer fenced");
 reject([&]{S old(el,ea,"actor/i1",1,0,key(),1);},"writer fenced");
 {S active(el,ea,"actor/i1",1,0,key(),2);assert(active.read().rank==2);assert((active.apply("crash1",1)==Pair{2,0}));}
 // All three distinct signer pairs are permitted. Competing valid permits serialize.
 std::array<I,2> recovered{};std::array<std::exception_ptr,2> recovery_errors{};std::array<std::thread,2> recovery_threads;
 for(std::size_t i=0;i<2;++i)recovery_threads[i]=std::thread([&,i]{try{recovered[i]=recover(recovery(ea,2,2,2+static_cast<int>(i),3+static_cast<I>(i),static_cast<I>(i),2));}catch(const std::runtime_error& e){if(std::string(e.what())=="supervisor generation fenced")recovered[i]=-1;else recovery_errors[i]=std::current_exception();}catch(...){recovery_errors[i]=std::current_exception();}});
 for(auto& t:recovery_threads)t.join();
 for(auto& e:recovery_errors)if(e)std::rethrow_exception(e);
 assert((recovered[0]==3&&recovered[1]==-1)||(recovered[1]==3&&recovered[0]==-1));
 {auto state=Base::supervisor_status(ea,"actor/i1",1,0,instance(ea));assert(state.generation==3&&state.public_key==public_key(recovered[0]==3?2:3));}
 // Exercise every distinct recovery quorum independently, not only race winners.
 for(I first=0;first<3;++first)for(I second=first+1;second<3;++second){
  const auto suffix=std::to_string(first)+std::to_string(second);const auto pl=dir+"/pair-l"+suffix,pa=dir+"/pair-a"+suffix;
  S::provision(pl,pa,"actor/i1",1,0,key());
  assert(Base::emergency_recover(pa,"actor/i1",1,0,recovery(pa,1,1,1,2,first,second))==2);
  S next(pl,pa,"actor/i1",1,0,key(),2);assert(next.read().rank==0);
 }
 // A compromised ordinary supervisor cannot consume the final recovery slot.
 // Populate synthetic used-key history in trusted test storage, not production.
 const auto zl=dir+"/quota-l",za=dir+"/quota-a";S::provision(zl,za,"actor/i1",1,0,key());
 {Db db(za,false);Tx tx(db);for(I i=0;i<cap-2;++i){Stmt k(db,"INSERT INTO used_supervisor_keys VALUES(?)");k.str(1,"fixture-key-"+std::to_string(i));k.done();Stmt c(db,"INSERT INTO used_capabilities VALUES(?)");c.str(1,"fixture-cap-"+std::to_string(i));c.done();}tx.commit();}
 reject([&]{Base::rotate_supervisor(za,"actor/i1",1,0,rotation(za,1,0,1));},"supervisor key emergency reserve");
 reject([&]{Base::takeover(zl,za,"actor/i1",1,0,key(),permit(za,"actor/i1",1,0,1,token(2)));},"writer capability emergency reserve");
 assert(Base::emergency_recover(za,"actor/i1",1,0,recovery(za,1,1,1,2))==2);
 reject([&]{Base::emergency_recover(za,"actor/i1",1,0,recovery(za,2,2,2,3));},"supervisor key quota");
 {S next(zl,za,"actor/i1",1,0,key(),2);assert(next.read().rank==0);}
 // Recovery membership rotation invalidates even previously signed permits from unchanged slots.
 const auto ml=dir+"/member-l",ma=dir+"/member-a";S::provision(ml,ma,"actor/i1",1,0,key());
 const auto change=membership(ma,1,0,13);const auto old_recovery_permit=recovery(ma,1,1,1,2,1,2);
 auto bad_change=change;bad_change.approvals[1]=bad_change.approvals[0];reject([&]{Base::rotate_recovery(ma,"actor/i1",1,0,bad_change);},"duplicate recovery signer");
 bad_change=change;bad_change.next_signature[0]^=1;reject([&]{Base::rotate_recovery(ma,"actor/i1",1,0,bad_change);},"replacement proof denied");
 reject([&]{Base::rotate_recovery(ma,"actor/i1",1,0,membership(ma,1,0,0));},"supervisor key cannot recover");
 reject([&]{Base::rotate_recovery(ma,"actor/i1",1,0,membership(ma,1,0,11));},"recovery key reused");
 for(int point=0;point<2;++point){pid_t p=fork();assert(p>=0);if(!p){try{AuthenticatedReceiptTestAccessV1::membership_crash(ma,change,point);_exit(98);}catch(...){_exit(99);}}int st=0;assert(waitpid(p,&st,0)==p&&WIFEXITED(st)&&WEXITSTATUS(st)==70+point);}
 reject([&]{Base::rotate_recovery(ma,"actor/i1",1,0,change);},"recovery generation fenced");
 reject([&]{Base::emergency_recover(ma,"actor/i1",1,0,old_recovery_permit);},"recovery generation fenced");
 auto member_fresh=old_recovery_permit;member_fresh.recovery_generation=2;auto member_message=Base::recovery_message("actor/i1",1,0,member_fresh);member_fresh.next_signature=sign(member_message,1);member_fresh.approvals={RecoveryApprovalV1{0,sign(member_message,10)},RecoveryApprovalV1{1,sign(member_message,11)}};
 reject([&]{Base::emergency_recover(ma,"actor/i1",1,0,member_fresh);},"recovery authorization denied");
 member_fresh.approvals[0].signature=sign(member_message,13);
 reject([&]{Base::rotate_supervisor(ma,"actor/i1",1,0,rotation(ma,1,0,10));},"recovery key cannot supervise");
 reject([&]{Base::rotate_recovery(ma,"actor/i1",1,0,membership(ma,2,1,10,0,1,13,11));},"recovery key reused");
 assert(Base::emergency_recover(ma,"actor/i1",1,0,member_fresh)==2);
 {S next(ml,ma,"actor/i1",1,0,key(),2);assert(next.read().rank==0);}
 // Durable administrative results survive subsequent authority changes.
 {
 const auto al=dir+"/admin-l",aa=dir+"/admin-a";S::provision(al,aa,"actor/i1",1,0,key());
 const auto status=[&](const auto& req){return Base::admin_status(aa,"actor/i1",1,0,instance(aa),Base::admin_id("actor/i1",1,0,req));};
 const auto sr=rotation(aa,1,0,1);
 for(int point=0;point<2;++point){pid_t p=fork();assert(p>=0);if(!p){try{AuthenticatedReceiptTestAccessV1::rotate_crash(aa,sr,point);_exit(98);}catch(...){_exit(99);}}int st=0;assert(waitpid(p,&st,0)==p&&WIFEXITED(st)&&WEXITSTATUS(st)==50+point);assert(static_cast<bool>(status(sr))==(point==1));}
 const auto tr=permit(aa,"actor/i1",1,0,1,token(2),1,2);assert(!status(tr));assert(Base::takeover(al,aa,"actor/i1",1,0,key(),tr)==2);
 const auto rr=membership(aa,1,0,13);
 for(int point=0;point<2;++point){pid_t p=fork();assert(p>=0);if(!p){try{AuthenticatedReceiptTestAccessV1::membership_crash(aa,rr,point);_exit(98);}catch(...){_exit(99);}}int st=0;assert(waitpid(p,&st,0)==p&&WIFEXITED(st)&&WEXITSTATUS(st)==70+point);assert(static_cast<bool>(status(rr))==(point==1));}
 auto er2=recovery(aa,2,2,2,3,1,2);er2.recovery_generation=2;auto em=Base::recovery_message("actor/i1",1,0,er2);er2.next_signature=sign(em,2);er2.approvals={RecoveryApprovalV1{1,sign(em,11)},RecoveryApprovalV1{2,sign(em,12)}};
 for(int point=0;point<2;++point){pid_t p=fork();assert(p>=0);if(!p){try{AuthenticatedReceiptTestAccessV1::recovery_crash(aa,er2,point);_exit(98);}catch(...){_exit(99);}}int st=0;assert(waitpid(p,&st,0)==p&&WIFEXITED(st)&&WEXITSTATUS(st)==60+point);assert(static_cast<bool>(status(er2))==(point==1));}
 const auto a1=status(sr),a2=status(tr),a3=status(rr),a4=status(er2);assert(a1&&a2&&a3&&a4);
 assert(a1->kind==2&&a1->result==2&&a1->epoch==1&&a1->recovery_generation==1);
 assert(a2->kind==1&&a2->result==2&&a2->supervisor_generation==2&&a2->recovery_generation==1);
 assert(a3->kind==4&&a3->result==2&&a3->epoch==2&&a3->supervisor_generation==2);
 assert(a4->kind==3&&a4->result==3&&a4->epoch==3&&a4->supervisor_generation==3&&a4->recovery_generation==2);
 auto changed=sr;changed.current_signature[0]^=1;assert(!status(changed));
 auto changed_tr=tr;changed_tr.next_digest=Base::capability_digest(token(4));assert(!status(changed_tr));
 reject([&]{Base::rotate_supervisor(aa,"actor/i1",1,0,sr);},"supervisor generation fenced");assert(status(sr)->result==2);
 reject([&]{Base::admin_status(aa,"actor/i1",1,0,instance(qa),Base::admin_id("actor/i1",1,0,sr));},"wrong anchor instance");
 reject([&]{Base::admin_status(aa,"actor/i2",1,0,instance(aa),Base::admin_id("actor/i1",1,0,sr));},"identity mismatch");
 reject([&]{Base::admin_status(aa,"actor/i1",1,0,instance(aa),"bad");},"invalid admin receipt id");
 {Db d(aa,false);Stmt q(d,"SELECT count(*) FROM admin_receipts");assert(q.row()&&q.get(0)==4);}
 {Db d(aa,false);d.exec("UPDATE admin_receipts SET epoch=99 WHERE kind=2");}reject([&]{(void)status(sr);},"future admin receipt");
 }
 // Expiry, rollback and takeover-specific administrative receipt crash tests.
 {
 using Access=AuthenticatedReceiptTestAccessV1;
 const auto xl=dir+"/expiry-l",xa=dir+"/expiry-a";S::provision(xl,xa,"actor/i1",1,0,key());
 auto tp=permit(xa,"actor/i1",1,0,1,token(2));tp.window={100,110};tp.signature=sign(Base::permit_message("actor/i1",1,0,tp),0);
 const auto lookup=[&]{return Base::admin_status(xa,"actor/i1",1,0,instance(xa),Base::admin_id("actor/i1",1,0,tp));};
 reject([&]{Access::timed_takeover(xl,xa,key(),tp,99);},"administrative permit not yet valid");assert(!lookup());
 auto tampered=tp;tampered.window.expires=111;reject([&]{Access::timed_takeover(xl,xa,key(),tampered,100);},"takeover authorization denied");
 for(int point=0;point<2;++point){pid_t p=fork();assert(p>=0);if(!p){try{if(point==0)Access::timed_takeover(xl,xa,key(),tp,100,[](int q){if(q==0)_exit(80);});else Access::timed_takeover(xl,xa,key(),tp,109,[](int q){if(q==1)_exit(81);});_exit(98);}catch(...){_exit(99);}}int st=0;assert(waitpid(p,&st,0)==p&&WIFEXITED(st)&&WEXITSTATUS(st)==80+point);assert(static_cast<bool>(lookup())==(point==1));
  Db d(xa,false);Stmt q(d,"SELECT epoch FROM anchor_head");assert(q.row()&&q.get(0)==1+point);}
 assert(lookup()->result==2);
 reject([&]{Access::timed_takeover(xl,xa,key(),tp,110);},"administrative permit expired");
 reject([&]{Access::timed_takeover(xl,xa,key(),tp,109);},"administrative clock rollback");assert(lookup()->result==2);
 auto rp=rotation(xa,1,0,1);rp.window={100,110};auto rm=Base::rotation_message("actor/i1",1,0,rp);rp.current_signature=sign(rm,0);rp.next_signature=sign(rm,1);
 reject([&]{Access::timed_rotation(xa,rp,110);},"administrative permit expired");
 // The rotation is otherwise authorized and has not committed: rollback must not revive it.
 reject([&]{Access::timed_rotation(xa,rp,109);},"administrative clock rollback");
 assert(!Base::admin_status(xa,"actor/i1",1,0,instance(xa),Base::admin_id("actor/i1",1,0,rp)));
 auto mp=membership(xa,1,0,13);mp.window={100,110};auto mm=Base::recovery_rotation_message("actor/i1",1,0,mp);mp.next_signature=sign(mm,13);mp.approvals={RecoveryApprovalV1{0,sign(mm,10)},RecoveryApprovalV1{1,sign(mm,11)}};
 reject([&]{Access::timed_membership(xa,mp,110);},"administrative permit expired");
 auto ep=recovery(xa,1,2,1,3);ep.window={100,110};auto em=Base::recovery_message("actor/i1",1,0,ep);ep.next_signature=sign(em,1);ep.approvals={RecoveryApprovalV1{0,sign(em,10)},RecoveryApprovalV1{1,sign(em,11)}};
 reject([&]{Access::timed_emergency(xa,ep,120);},"administrative permit expired");
 reject([&]{Access::timed_rotation(xa,rp,119);},"administrative clock rollback");
 {Db d(xa,false);Stmt q(d,"SELECT watermark FROM admin_clock");assert(q.row()&&q.get(0)==120);}
 auto invalid=tp;invalid.window={0,901};reject([&]{(void)Base::permit_message("actor/i1",1,0,invalid);},"invalid administrative window");
 {S active(xl,xa,"actor/i1",1,0,key(),2);assert(active.read().rank==0);}
 }
 // Versioned HMAC cutover, historical validation and exact rotation reconciliation.
 {
 const auto kl=dir+"/key-l",ka=dir+"/key-a";S::provision(kl,ka,"actor/i1",1,0,key());
 auto k2=key(),k3=key();k2[0]^=0x80;k3[0]^=0x40;
 const auto make=[&](const AuthHeadV1& h,I gen,const AuthKeyV1& next,I epoch=1){ReceiptKeyRotationV1 p{instance(ka),h.mac,Base::receipt_key_digest(next),epoch,1,gen,h.rank,fixture_window,{}};p.signature=sign(Base::receipt_key_rotation_message("actor/i1",1,0,p),0);return p;};
 AuthHeadV1 head{};{S x(kl,ka,"actor/i1",1,0,key(),1);x.apply("one",1);head=x.read();}
 auto change=make(head,1,k2);
 const auto status=[&](const ReceiptKeyRotationV1& p){return Base::receipt_key_rotation_status(ka,"actor/i1",1,0,instance(ka),Base::receipt_key_rotation_id("actor/i1",1,0,p));};
 {S x(kl,ka,"actor/i1",1,0,key(),1);auto forged=change;forged.signature[0]^=1;reject([&]{x.rotate_receipt_key(forged,k2);},"receipt rotation authorization denied");reject([&]{x.rotate_receipt_key(change,k3);},"replacement receipt key mismatch");auto stale=change;stale.expected_mac=std::string(64,'0');stale.signature=sign(Base::receipt_key_rotation_message("actor/i1",1,0,stale),0);reject([&]{x.rotate_receipt_key(stale,k2);},"receipt rotation head changed");}
 for(int point=0;point<2;++point){pid_t p=fork();assert(p>=0);if(!p){try{S x(kl,ka,"actor/i1",1,0,key(),1);if(point==0)AuthenticatedReceiptTestAccessV1::key_rotation(x,change,k2,[](int q){if(q==0)_exit(90);});else AuthenticatedReceiptTestAccessV1::key_rotation(x,change,k2,[](int q){if(q==1)_exit(91);});_exit(98);}catch(...){_exit(99);}}int st=0;assert(waitpid(p,&st,0)==p&&WIFEXITED(st)&&WEXITSTATUS(st)==90+point);assert(static_cast<bool>(status(change))==(point==1));}
 assert(status(change)==2);
 reject([&]{S x(kl,ka,"actor/i1",1,0,key(),1);},"receipt key generation unavailable");
 reject([&]{Base x(kl,ka,"actor/i1",1,0,ReceiptKeysV1{key(),k3},1,token(1));},"receipt authentication failed");
 {Base x(kl,ka,"actor/i1",1,0,ReceiptKeysV1{key(),k2},1,token(1));assert(x.read().mac==head.mac);assert((x.apply("one",1)==Pair{1,0}));auto empty=make(x.read(),2,k3);reject([&]{x.rotate_receipt_key(empty,k3);},"empty receipt key generation");assert((x.apply("two",-1)==Pair{1,1}));auto reused=make(x.read(),2,key());reject([&]{x.rotate_receipt_key(reused,key());},"receipt key reused");auto second=make(x.read(),2,k3);assert(x.rotate_receipt_key(second,k3)==3);assert(status(second)==3);reject([&]{x.apply("stale",1);},"receipt key generation unavailable");}
 {Base x(kl,ka,"actor/i1",1,0,ReceiptKeysV1{key(),k2,k3},1,token(1));assert((x.apply("three",1)==Pair{2,1}));assert((x.apply("one",1)==Pair{1,0}));assert((x.apply("two",-1)==Pair{1,1}));}
 backup(kl,dir+"/key-corrupt");{Db d(dir+"/key-corrupt",false);d.exec("UPDATE receipts SET mac=printf('%064d',0) WHERE rank=2");}
 reject([&]{Base x(dir+"/key-corrupt",ka,"actor/i1",1,0,ReceiptKeysV1{key(),k2,k3},1,token(1));},"receipt authentication failed");
 assert(Base::takeover(kl,ka,"actor/i1",1,0,ReceiptKeysV1{key(),k2,k3},permit(ka,"actor/i1",1,0,1,token(2)))==2);
 {Base x(kl,ka,"actor/i1",1,0,ReceiptKeysV1{key(),k2,k3},2,token(2));assert(x.read().rank==3);}
 assert(status(change)==2);
 }
 // Cutover/write contention, pending suffix and independently constructed old-key MAC.
 {
 const auto next=[](){auto k=key();k[0]^=0x80;return k;}();
 const auto make=[&](const std::string& ap,const AuthHeadV1& h){ReceiptKeyRotationV1 p{instance(ap),h.mac,Base::receipt_key_digest(next),1,1,1,h.rank,fixture_window,{}};p.signature=sign(Base::receipt_key_rotation_message("actor/i1",1,0,p),0);return p;};
 const auto pl=dir+"/pending-l",pa=dir+"/pending-a";S::provision(pl,pa,"actor/i1",1,0,key());
 {S x(pl,pa,"actor/i1",1,0,key(),1);x.apply("first",1);auto stale=make(pa,x.read());
  reject([&]{AuthenticatedReceiptTestAccessV1::leave_suffix(x);},"simulated lost anchor commit");
  reject([&]{x.rotate_receipt_key(stale,next);},"unanchored receipt suffix");
  {Db d(pa,false);Stmt q(d,"SELECT rank FROM anchor_head");assert(q.row()&&q.get(0)==1);}
  const auto recovered=x.read();assert(recovered.rank==2);assert((x.apply("pending",1)==Pair{2,0}));
  reject([&]{x.rotate_receipt_key(stale,next);},"receipt rotation head changed");assert(x.rotate_receipt_key(make(pa,recovered),next)==2);
 }
 {Base x(pl,pa,"actor/i1",1,0,ReceiptKeysV1{key(),next},1,token(1));assert(x.read().rank==2);}
 // Independent encoding of a valid old-generation MAC at the new generation rank.
 const auto fl=dir+"/forged-l",fa=dir+"/forged-a";S::provision(fl,fa,"actor/i1",1,0,key());AuthHeadV1 old{};
 {S x(fl,fa,"actor/i1",1,0,key(),1);x.apply("first",1);old=x.read();assert(x.rotate_receipt_key(make(fa,old),next)==2);}
 const auto u64=[](std::string& m,std::uint64_t v){for(int i=7;i>=0;--i)m.push_back(static_cast<char>((v>>(8*i))&255));};
 const auto field=[&](std::string& m,const std::string& v){u64(m,v.size());m+=v;};
 std::string msg;field(msg,"atto.crdt.auth.receipt.v1");field(msg,"actor/i1");u64(msg,1);u64(msg,0);field(msg,old.mac);u64(msg,2);field(msg,"forged");u64(msg,1);u64(msg,2);u64(msg,0);
 auto old_key=key();std::array<unsigned char,32> bytes{};size_t n=0;
 assert(EVP_Q_mac(nullptr,"HMAC",nullptr,"SHA256",nullptr,old_key.data(),old_key.size(),reinterpret_cast<const unsigned char*>(msg.data()),msg.size(),bytes.data(),bytes.size(),&n)&&n==bytes.size());
 std::string forged;for(auto b:bytes){forged+="0123456789abcdef"[b>>4];forged+="0123456789abcdef"[b&15];}
 backup(fl,dir+"/forged-copy");{Db d(dir+"/forged-copy",false);Stmt q(d,"INSERT INTO receipts VALUES(2,'forged',1,2,0,?)");q.str(1,forged);q.done();}
 reject([&]{Base x(dir+"/forged-copy",fa,"actor/i1",1,0,ReceiptKeysV1{key(),next},1,token(1));},"receipt authentication failed");
 {Base x(fl,fa,"actor/i1",1,0,ReceiptKeysV1{key(),next},1,token(1));assert(x.read().rank==1);assert((x.apply("valid",1)==Pair{2,0}));assert(x.read().mac!=forged);}
 {Db d(fa,false);d.exec("UPDATE receipt_keys SET rotation_id=NULL WHERE generation=2");}
 reject([&]{Base x(fl,fa,"actor/i1",1,0,ReceiptKeysV1{key(),next},1,token(1));},"invalid receipt rotation id");
 reject([&]{Base x(fl,fa,"actor/i1",1,0,ReceiptKeysV1(static_cast<std::size_t>(cap)+1,key()),1,token(1));},"invalid key ring size");
 int write_first=0,rotate_first=0;
 for(int trial=0;trial<16;++trial){
  const auto rl=dir+"/race-l"+std::to_string(trial),ra=dir+"/race-a"+std::to_string(trial);S::provision(rl,ra,"actor/i1",1,0,key());
  S writer(rl,ra,"actor/i1",1,0,key(),1),rotator(rl,ra,"actor/i1",1,0,key(),1);writer.apply("first",1);const auto signed_request=make(ra,writer.read());
  std::atomic<int> ready{0};std::array<std::string,2> outcomes{};std::array<std::exception_ptr,2> errors{};
  const auto gate=[&]{++ready;while(ready.load()!=2)std::this_thread::yield();};
  std::thread w([&]{gate();try{writer.apply("race",1);outcomes[0]="ok";}catch(const std::runtime_error& e){outcomes[0]=e.what();}catch(...){errors[0]=std::current_exception();}});
  std::thread r([&]{gate();try{rotator.rotate_receipt_key(signed_request,next);outcomes[1]="ok";}catch(const std::runtime_error& e){outcomes[1]=e.what();}catch(...){errors[1]=std::current_exception();}});
  w.join();r.join();for(const auto& error:errors)if(error)std::rethrow_exception(error);
  if(outcomes[0]=="ok"){++write_first;assert(outcomes[1]=="receipt rotation head changed");assert(writer.read().rank==2);assert(rotator.rotate_receipt_key(make(ra,writer.read()),next)==2);}
  else{++rotate_first;assert(outcomes[0]=="receipt key generation unavailable"&&outcomes[1]=="ok");}
  Base reopened(rl,ra,"actor/i1",1,0,ReceiptKeysV1{key(),next},1,token(1));assert((reopened.apply("race",1)==Pair{2,0}));assert(reopened.read().rank==2);
 }
 assert(write_first+rotate_first==16);std::cout<<"CUTOVER_RACES write_first="<<write_first<<" rotate_first="<<rotate_first<<"\n";
 }
 // A suspected compromised receipt key cannot promote even a correctly MACed pending suffix after freeze.
 {
 const auto fl=dir+"/freeze-l",fa=dir+"/freeze-a";S::provision(fl,fa,"actor/i1",1,0,key());
 const auto make=[&](I generation){ReceiptFreezeV1 p{instance(fa),generation,fixture_window,{}};auto msg=Base::receipt_freeze_message("actor/i1",1,0,p);p.approvals={RecoveryApprovalV1{0,sign(msg,10)},RecoveryApprovalV1{1,sign(msg,11)}};return p;};
 const auto req=make(1);const auto status=[&]{return Base::receipt_freeze_status(fa,"actor/i1",1,0,instance(fa),Base::receipt_freeze_id("actor/i1",1,0,req));};
 auto bad=req;bad.approvals[1]=bad.approvals[0];reject([&]{Base::freeze_receipts(fa,"actor/i1",1,0,bad);},"duplicate recovery signer");
 bad=req;bad.approvals[1].signature[0]^=1;reject([&]{Base::freeze_receipts(fa,"actor/i1",1,0,bad);},"recovery authorization denied");
 reject([&]{Base::freeze_receipts(fa,"actor/i1",1,0,make(2));},"recovery generation fenced");
 {S x(fl,fa,"actor/i1",1,0,key(),1);x.apply("first",1);reject([&]{AuthenticatedReceiptTestAccessV1::leave_suffix(x);},"simulated lost anchor commit");}
 // Freeze never accesses the local database. Both commit boundaries are exercised.
 std::filesystem::rename(fl,fl+".held");
 for(int point=0;point<2;++point){pid_t pid=fork();assert(pid>=0);if(!pid){try{if(point==0)AuthenticatedReceiptTestAccessV1::freeze(fa,req,[](int q){if(q==0)_exit(100);});else AuthenticatedReceiptTestAccessV1::freeze(fa,req,[](int q){if(q==1)_exit(101);});_exit(98);}catch(...){_exit(99);}}int st=0;assert(waitpid(pid,&st,0)==pid&&WIFEXITED(st)&&WEXITSTATUS(st)==100+point);assert(static_cast<bool>(status())==(point==1));}
 assert(status()==1);std::filesystem::rename(fl+".held",fl);
 reject([&]{S x(fl,fa,"actor/i1",1,0,key(),1);},"receipt publication frozen");
 reject([&]{S::takeover(fl,fa,"actor/i1",1,0,key(),1);},"receipt publication frozen");
 assert(Base::emergency_recover(fa,"actor/i1",1,0,recovery(fa,1,1,1,2))==2);
 reject([&]{S x(fl,fa,"actor/i1",1,0,key(),2);},"receipt publication frozen");
 assert(status()==1);reject([&]{Base::freeze_receipts(fa,"actor/i1",1,0,req);},"receipt publication frozen");
 {Db d(fa,false);Stmt q(d,"SELECT rank FROM anchor_head");assert(q.row()&&q.get(0)==1);}
 {Db d(fl,false);Stmt q(d,"SELECT count(*) FROM receipts");assert(q.row()&&q.get(0)==2);}
 // An already-open writer also fails after the independent freeze.
 const auto ll=dir+"/live-freeze-l",la=dir+"/live-freeze-a";S::provision(ll,la,"actor/i1",1,0,key());S live(ll,la,"actor/i1",1,0,key(),1);
 ReceiptFreezeV1 p{instance(la),1,fixture_window,{}};auto msg=Base::receipt_freeze_message("actor/i1",1,0,p);p.approvals={RecoveryApprovalV1{0,sign(msg,10)},RecoveryApprovalV1{1,sign(msg,11)}};
 assert(Base::freeze_receipts(la,"actor/i1",1,0,p)==0);reject([&]{live.read();},"receipt publication frozen");reject([&]{live.apply("denied",1);},"receipt publication frozen");
 }
 // Invalid initial trust separation is rejected.
 reject([&]{Base::provision(dir+"/bad-l",dir+"/bad-a","actor/i1",1,0,key(),token(1),instance(dir+"/bad-a"),public_key(),{public_key(10),public_key(10),public_key(12)});},"duplicate recovery key");
 reject([&]{Base::provision(dir+"/bad2-l",dir+"/bad2-a","actor/i1",1,0,key(),token(1),instance(dir+"/bad2-a"),public_key(),{public_key(0),public_key(11),public_key(12)});},"invalid recovery key");
 std::filesystem::remove_all(dir);std::cout<<"AUTHENTICATED_RECEIPT_TEST_PASS\n";
}
