#pragma once
// Candidate reference: local SQLite log + independently trusted monotonic anchor.
// Not a production remote anchor, consensus provider, or integrated guest API.
#include "persistent_crdt_sqlite_v1.hpp"
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <algorithm>
#include <vector>
#include <limits>
#include <memory>
#include <optional>
#include <chrono>

namespace ores::durable::crdt_v1 {
using AuthKeyV1=std::array<unsigned char,32>;
using ReceiptKeysV1=std::vector<AuthKeyV1>;
// Verification requires all historical keys; protect them independently in production.
struct ReceiptKeyRingV1 {
 ReceiptKeysV1 values;
 explicit ReceiptKeyRingV1(const ReceiptKeysV1& keys){require(!keys.empty()&&keys.size()<=static_cast<std::size_t>(cap),"invalid key ring size");values=keys;}
 ~ReceiptKeyRingV1(){for(auto& k:values)OPENSSL_cleanse(k.data(),k.size());}
 ReceiptKeyRingV1(const ReceiptKeyRingV1&)=delete;
 ReceiptKeyRingV1& operator=(const ReceiptKeyRingV1&)=delete;
};
using SupervisorPublicV1=std::array<unsigned char,32>;
using SupervisorSignatureV1=std::array<unsigned char,64>;
using WriterCapabilityV1=std::array<unsigned char,32>;
struct AdminWindowV1 { I not_before=0,expires=0; };
struct TakeoverPermitV1 { std::string instance; I expected_epoch; std::string next_digest; I key_generation; SupervisorSignatureV1 signature; AdminWindowV1 window{}; };
struct SupervisorRotationV1 { std::string instance; I expected_generation; SupervisorPublicV1 next_key; SupervisorSignatureV1 current_signature, next_signature; AdminWindowV1 window{}; };
using RecoveryKeysV1=std::array<SupervisorPublicV1,3>;
struct RecoveryApprovalV1 { I slot; SupervisorSignatureV1 signature; };
struct EmergencyRecoveryV1 { std::string instance; I expected_generation,expected_epoch; SupervisorPublicV1 next_key; std::string next_digest; SupervisorSignatureV1 next_signature; std::array<RecoveryApprovalV1,2> approvals; I recovery_generation=1; AdminWindowV1 window{}; };
struct RecoveryRotationV1 { std::string instance; I expected_generation,slot; SupervisorPublicV1 next_key; SupervisorSignatureV1 next_signature; std::array<RecoveryApprovalV1,2> approvals; AdminWindowV1 window{}; };
struct SupervisorStateV1 { I generation; SupervisorPublicV1 public_key; };
struct ReceiptFreezeV1 { std::string instance; I recovery_generation; AdminWindowV1 window; std::array<RecoveryApprovalV1,2> approvals; };
struct ReceiptKeyRotationV1 { std::string instance,expected_mac,next_digest; I epoch,supervisor_generation,generation,rank; AdminWindowV1 window; SupervisorSignatureV1 signature; };
struct AuthHeadV1 { I rank; Pair pair; std::string mac; };
struct AdminReceiptV1 { I kind,result,epoch,supervisor_generation,recovery_generation; };
class AuthenticatedReceiptStoreV1 {
 std::mutex mu;
 Db anchor,local;
 const std::string scope;
 const I config,writer,epoch;
 ReceiptKeyRingV1 keys;
 WriterCapabilityV1 capability;
 static void u64(std::string& s,std::uint64_t x){for(int i=7;i>=0;--i)s.push_back(static_cast<char>((x>>(8*i))&255));}
 static void field(std::string& s,const std::string& x){u64(s,x.size());s+=x;}
 static bool equal(const std::string& a,const std::string& b){return a.size()==64&&b.size()==64&&CRYPTO_memcmp(a.data(),b.data(),64)==0;}
 std::string mac(const std::string& message,const AuthKeyV1& key) const {
  std::array<unsigned char,32> out{};size_t n=0;
  require(EVP_Q_mac(nullptr,"HMAC",nullptr,"SHA256",nullptr,key.data(),key.size(),reinterpret_cast<const unsigned char*>(message.data()),message.size(),out.data(),out.size(),&n)!=nullptr&&n==out.size(),"HMAC failure");
  static constexpr char hex[]="0123456789abcdef";std::string s;for(auto b:out){s+=hex[b>>4];s+=hex[b&15];}return s;
 }
 std::string binding(const std::string& tag) const {std::string s;field(s,tag);field(s,scope);u64(s,config);u64(s,writer);return s;}
 std::string genesis() const {return mac(binding("atto.crdt.auth.genesis.v1"),keys.values.at(0));}
 std::string receipt(const AuthHeadV1& prior,const std::string& id,I delta,Pair next) {
  auto s=binding("atto.crdt.auth.receipt.v1");field(s,prior.mac);u64(s,prior.rank+1);field(s,id);u64(s,delta==1?1:2);u64(s,next.p);u64(s,next.n);
  Stmt q(anchor,"SELECT generation FROM receipt_keys WHERE first_rank<=? ORDER BY first_rank DESC LIMIT 1");q.num(1,prior.rank+1);require(q.row(),"missing receipt key");const auto g=q.get(0);require(g>0&&static_cast<std::size_t>(g)<=keys.values.size(),"receipt key generation unavailable");return mac(s,keys.values.at(static_cast<std::size_t>(g-1)));
 }
 static bool hex64(const std::string& s){return s.size()==64&&std::all_of(s.begin(),s.end(),[](char c){return (c>='0'&&c<='9')||(c>='a'&&c<='f');});}
 static std::string hex(const unsigned char* bytes,std::size_t n){static constexpr char chars[]="0123456789abcdef";std::string s;for(std::size_t i=0;i<n;++i){s+=chars[bytes[i]>>4];s+=chars[bytes[i]&15];}return s;}
 static bool nonzero(const WriterCapabilityV1& c){return std::any_of(c.begin(),c.end(),[](unsigned char b){return b!=0;});}
 public:
 static std::string capability_digest(const WriterCapabilityV1& c){require(nonzero(c),"invalid writer capability");std::array<unsigned char,32> digest{};unsigned int n=0;require(EVP_Digest(c.data(),c.size(),digest.data(),&n,EVP_sha256(),nullptr)==1&&n==digest.size(),"capability digest failed");return hex(digest.data(),digest.size());}
 static std::string receipt_key_digest(const AuthKeyV1& k){require(nonzero(k),"invalid receipt key");std::string msg;field(msg,"atto.crdt.receipt.key.digest.v1");field(msg,key_bytes(k));return admin_digest(msg);}
 static std::string receipt_freeze_message(const std::string& s,I c,I w,const ReceiptFreezeV1& p){
  label(s);require(c>0&&(w==0||w==1)&&p.recovery_generation>0&&hex64(p.instance),"invalid receipt freeze permit");
  std::string msg;field(msg,"atto.crdt.receipt.freeze.ed25519.v1");field(msg,s);u64(msg,c);u64(msg,w);field(msg,p.instance);u64(msg,p.recovery_generation);append_window(msg,p.window);return msg;
 }
 static std::string receipt_freeze_id(const std::string& s,I c,I w,const ReceiptFreezeV1& p){auto msg=receipt_freeze_message(s,c,w,p);append_approvals(msg,p.approvals);return admin_digest(msg);}
 static std::string receipt_key_rotation_message(const std::string& s,I c,I w,const ReceiptKeyRotationV1& p){
  label(s);require(c>0&&(w==0||w==1)&&p.epoch>0&&p.supervisor_generation>0&&p.generation>0&&p.rank>=1&&p.rank<cap&&hex64(p.instance)&&hex64(p.expected_mac)&&hex64(p.next_digest),"invalid receipt key permit");
  std::string msg;field(msg,"atto.crdt.receipt.key.rotation.ed25519.v1");field(msg,s);u64(msg,c);u64(msg,w);field(msg,p.instance);u64(msg,p.epoch);u64(msg,p.supervisor_generation);u64(msg,p.generation);u64(msg,p.rank);field(msg,p.expected_mac);field(msg,p.next_digest);append_window(msg,p.window);return msg;
 }
 static std::string receipt_key_rotation_id(const std::string& s,I c,I w,const ReceiptKeyRotationV1& p){auto msg=receipt_key_rotation_message(s,c,w,p);append_signature(msg,p.signature);return admin_digest(msg);}
 static std::string permit_message(const std::string& s,I c,I w,const TakeoverPermitV1& p){
  label(s);require(c>0&&(w==0||w==1)&&p.expected_epoch>0&&p.key_generation>0&&hex64(p.instance)&&hex64(p.next_digest),"invalid takeover permit");
  std::string msg;field(msg,"atto.crdt.takeover.ed25519.v3");field(msg,s);u64(msg,c);u64(msg,w);field(msg,p.instance);u64(msg,p.expected_epoch);u64(msg,p.key_generation);field(msg,p.next_digest);append_window(msg,p.window);return msg;
 }
 static std::string rotation_message(const std::string& s,I c,I w,const SupervisorRotationV1& p){
  label(s);require(c>0&&(w==0||w==1)&&p.expected_generation>0&&hex64(p.instance)&&nonzero(p.next_key),"invalid rotation permit");
  std::string msg;field(msg,"atto.crdt.supervisor.rotation.ed25519.v2");field(msg,s);u64(msg,c);u64(msg,w);field(msg,p.instance);u64(msg,p.expected_generation);field(msg,key_bytes(p.next_key));append_window(msg,p.window);return msg;
 }
 static std::string recovery_message(const std::string& s,I c,I w,const EmergencyRecoveryV1& p){
  label(s);require(c>0&&(w==0||w==1)&&p.expected_generation>0&&p.expected_epoch>0&&p.recovery_generation>0&&hex64(p.instance)&&hex64(p.next_digest)&&nonzero(p.next_key),"invalid recovery permit");
  std::string msg;field(msg,"atto.crdt.emergency.recovery.ed25519.v3");field(msg,s);u64(msg,c);u64(msg,w);field(msg,p.instance);u64(msg,p.expected_generation);u64(msg,p.expected_epoch);u64(msg,p.recovery_generation);field(msg,key_bytes(p.next_key));field(msg,p.next_digest);append_window(msg,p.window);return msg;
 }
 static std::string recovery_rotation_message(const std::string& s,I c,I w,const RecoveryRotationV1& p){
  label(s);require(c>0&&(w==0||w==1)&&p.expected_generation>0&&p.slot>=0&&p.slot<3&&hex64(p.instance)&&nonzero(p.next_key),"invalid recovery rotation permit");
  std::string msg;field(msg,"atto.crdt.recovery.rotation.ed25519.v2");field(msg,s);u64(msg,c);u64(msg,w);field(msg,p.instance);u64(msg,p.expected_generation);u64(msg,p.slot);field(msg,key_bytes(p.next_key));append_window(msg,p.window);return msg;
 }
 // Exact signed-request digest, not a reusable authorization token.
 static std::string admin_id(const std::string& s,I c,I w,const TakeoverPermitV1& p){auto msg=permit_message(s,c,w,p);append_signature(msg,p.signature);return admin_digest(msg);}
 static std::string admin_id(const std::string& s,I c,I w,const SupervisorRotationV1& p){auto msg=rotation_message(s,c,w,p);append_signature(msg,p.current_signature);append_signature(msg,p.next_signature);return admin_digest(msg);}
 static std::string admin_id(const std::string& s,I c,I w,const EmergencyRecoveryV1& p){auto msg=recovery_message(s,c,w,p);append_signature(msg,p.next_signature);append_approvals(msg,p.approvals);return admin_digest(msg);}
 static std::string admin_id(const std::string& s,I c,I w,const RecoveryRotationV1& p){auto msg=recovery_rotation_message(s,c,w,p);append_signature(msg,p.next_signature);append_approvals(msg,p.approvals);return admin_digest(msg);}
 private:
 static void append_window(std::string& msg,const AdminWindowV1& w){
  require(w.not_before>=0&&w.expires>w.not_before&&w.expires-w.not_before<=900,"invalid administrative window");
  u64(msg,w.not_before);u64(msg,w.expires);
 }
 static I wall_seconds(){return std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();}
 // Persist each new clock observation before any business mutation; reacquire
 // and resample under the same anchor lock before admitting a permit.
 // The private forced time is available only to the native fixture friend.
 static std::unique_ptr<Tx> begin_admin(Db& db,const std::string& s,I c,I w,const std::string& instance,const AdminWindowV1& window,I forced=-1){
  std::string ignored;append_window(ignored,window);
  for(int attempt=0;attempt<8;++attempt){
   auto tx=std::make_unique<Tx>(db);identity(db,s,c,w);(void)supervisor_state(db,instance);
   const I now=forced==-1?wall_seconds():forced;
   const auto prior=scalar(db,"SELECT watermark FROM admin_clock WHERE singleton=1");
   require(prior>=0&&now>=prior,"administrative clock rollback");
   if(now>prior){Stmt q(db,"UPDATE admin_clock SET watermark=? WHERE singleton=1 AND watermark=?");q.num(1,now);q.num(2,prior);q.done();require(sqlite3_changes(db.db)==1,"administrative clock CAS failed");tx->commit();continue;}
   require(now>=window.not_before,"administrative permit not yet valid");
   require(now<window.expires,"administrative permit expired");return tx;
  }
  throw std::runtime_error("administrative clock contention");
 }
 static void append_signature(std::string& msg,const SupervisorSignatureV1& sig){field(msg,std::string(reinterpret_cast<const char*>(sig.data()),sig.size()));}
 static void append_approvals(std::string& msg,const std::array<RecoveryApprovalV1,2>& approvals){for(const auto& a:approvals){u64(msg,static_cast<std::uint64_t>(a.slot));append_signature(msg,a.signature);}}
 static std::string admin_digest(const std::string& msg){std::string bytes;field(bytes,"atto.crdt.admin.receipt.v1");field(bytes,msg);std::array<unsigned char,32> out{};unsigned int n=0;require(EVP_Digest(bytes.data(),bytes.size(),out.data(),&n,EVP_sha256(),nullptr)==1&&n==out.size(),"admin digest failed");return hex(out.data(),out.size());}
 static std::string key_bytes(const SupervisorPublicV1& pub){return std::string(reinterpret_cast<const char*>(pub.data()),pub.size());}
 static SupervisorPublicV1 decode_key(const std::string& bytes){SupervisorPublicV1 pub{};require(bytes.size()==pub.size(),"invalid supervisor key");std::copy(bytes.begin(),bytes.end(),pub.begin());require(nonzero(pub),"invalid supervisor key");return pub;}
 static void verify_signature(const SupervisorPublicV1& pubkey,const std::string& msg,const SupervisorSignatureV1& sig,const char* failure){
  std::unique_ptr<EVP_PKEY,decltype(&EVP_PKEY_free)> pub(EVP_PKEY_new_raw_public_key(EVP_PKEY_ED25519,nullptr,pubkey.data(),pubkey.size()),EVP_PKEY_free);
  std::unique_ptr<EVP_MD_CTX,decltype(&EVP_MD_CTX_free)> ctx(EVP_MD_CTX_new(),EVP_MD_CTX_free);
  require(pub&&ctx&&EVP_DigestVerifyInit(ctx.get(),nullptr,nullptr,nullptr,pub.get())==1,"supervisor verification setup");
  require(EVP_DigestVerify(ctx.get(),sig.data(),sig.size(),reinterpret_cast<const unsigned char*>(msg.data()),msg.size())==1,failure);
 }
 static SupervisorStateV1 supervisor_state(Db& db,const std::string& instance){
  Stmt q(db,"SELECT instance,supervisor,key_generation FROM authority WHERE singleton=1");require(q.row(),"missing authority");
  require(q.text(0)==instance,"wrong anchor instance");const auto gen=q.get(2);require(gen>0,"invalid supervisor generation");
  return {gen,decode_key(q.text(1))};
 }
 void authorize(const TakeoverPermitV1& p){
  const auto state=supervisor_state(anchor,p.instance);require(state.generation==p.key_generation,"supervisor generation fenced");
  verify_signature(state.public_key,permit_message(scope,config,writer,p),p.signature,"takeover authorization denied");
 }
 static I scalar(Db& db,const char* sql){Stmt q(db,sql);require(q.row(),"missing scalar");return q.get(0);}
 // Each accepted administrative operation consumes at least one previously unused credential.
 static void record_admin(Db& db,const std::string& id,I kind,I result){
  require(scalar(db,"SELECT count(*) FROM admin_receipts")<3*cap,"admin receipt quota");
  const auto e=scalar(db,"SELECT epoch FROM anchor_head WHERE singleton=1"),g=scalar(db,"SELECT key_generation FROM authority WHERE singleton=1"),r=scalar(db,"SELECT recovery_generation FROM authority WHERE singleton=1");
  require(e>0&&g>0&&r>0&&kind>=1&&kind<=4&&result==(kind==2?g:kind==4?r:e),"invalid admin receipt");
  Stmt q(db,"INSERT INTO admin_receipts VALUES(?,?,?,?,?,?)");q.str(1,id);q.num(2,kind);q.num(3,result);q.num(4,e);q.num(5,g);q.num(6,r);q.done();
 }
 static void durability(Db& db){db.exec("PRAGMA journal_mode=WAL");{Stmt q(db,"PRAGMA journal_mode");require(q.row()&&q.text(0)=="wal","WAL required");}db.exec("PRAGMA synchronous=FULL");require(scalar(db,"PRAGMA synchronous")==2,"FULL required");}
 static void identity(Db& db,const std::string& s,I c,I w){Stmt q(db,"SELECT scope,config,writer FROM identity WHERE singleton=1");require(q.row()&&q.text(0)==s&&q.get(1)==c&&q.get(2)==w,"identity mismatch");require(scalar(db,"SELECT count(*) FROM identity")==1,"identity inventory");}
 static void create_identity(Db& db,const std::string& s,I c,I w){db.exec("CREATE TABLE identity(singleton INTEGER PRIMARY KEY CHECK(singleton=1),scope TEXT NOT NULL,config INTEGER NOT NULL,writer INTEGER NOT NULL)");Stmt q(db,"INSERT INTO identity VALUES(1,?,?,?)");q.str(1,s);q.num(2,c);q.num(3,w);q.done();}
 I trusted_epoch(){const auto e=scalar(anchor,"SELECT epoch FROM anchor_head WHERE singleton=1");require(e>0,"invalid writer epoch");return e;}
 static void require_unfrozen(Db& db){require(scalar(db,"SELECT count(*) FROM receipt_freeze")==0,"receipt publication frozen");}
 void fence_epoch(){require_unfrozen(anchor);require(trusted_epoch()==epoch,"writer fenced");}
 void fence(){fence_epoch();Stmt q(anchor,"SELECT capability FROM authority WHERE singleton=1");require(q.row()&&equal(q.text(0),capability_digest(capability)),"writer capability denied");}
 AuthHeadV1 trusted_head(){identity(anchor,scope,config,writer);Stmt q(anchor,"SELECT rank,p,n,mac FROM anchor_head WHERE singleton=1");require(q.row(),"missing anchor");AuthHeadV1 a{q.get(0),{q.get(1),q.get(2)},q.text(3)};bounded(a.pair);require(a.rank>=0&&a.rank<=cap&&a.pair.p+a.pair.n==a.rank&&a.mac.size()==64,"invalid anchor");return a;}
 // Recompute every receipt; the independently retained anchor must appear as
 // an exact prefix, not simply as an equal rank or final counter value.
 void validate_receipt_keys(I anchored_rank){
  require(scalar(anchor,"SELECT count(*) FROM receipt_keys")==static_cast<I>(keys.values.size()),"receipt key generation unavailable");
  Stmt q(anchor,"SELECT generation,first_rank,digest,rotation_id FROM receipt_keys ORDER BY generation");I generation=0,last=0;
  while(q.row()){
   ++generation;const auto first=q.get(1);require(q.get(0)==generation&&first>last&&first<=anchored_rank+1&&(generation!=1||first==1),"invalid receipt key schedule");
   require(equal(q.text(2),receipt_key_digest(keys.values.at(static_cast<std::size_t>(generation-1)))),"receipt authentication failed");
   require(generation==1?sqlite3_column_type(q.s,3)==SQLITE_NULL:sqlite3_column_type(q.s,3)==SQLITE_TEXT&&sqlite3_column_bytes(q.s,3)==64&&hex64(q.text(3)),"invalid receipt rotation id");last=first;
  }
  require(generation>0,"missing receipt key schedule");
 }
 AuthHeadV1 verified(const AuthHeadV1& a){
  validate_receipt_keys(a.rank);
  identity(local,scope,config,writer);
  require(scalar(local,"SELECT count(*) FROM receipts")<=cap,"receipt quota");
  require(scalar(local,"SELECT count(*) FROM receipts WHERE typeof(id)!='text' OR length(CAST(id AS BLOB)) NOT BETWEEN 1 AND 128 OR typeof(mac)!='text' OR length(CAST(mac AS BLOB))!=64")==0,"invalid receipt encoding");
  AuthHeadV1 h{0,{0,0},genesis()};bool seen=a.rank==0&&a.pair==h.pair&&equal(a.mac,h.mac);
  Stmt q(local,"SELECT rank,id,delta,p,n,mac FROM receipts ORDER BY rank");
  while(q.row()){
   const I rank=q.get(0),delta=q.get(2);const auto id=q.text(1);label(id);require(rank==h.rank+1&&(delta==1||delta==-1),"invalid receipt order");
   Pair next=h.pair;if(delta==1)++next.p;else ++next.n;bounded(next);require(next==Pair{q.get(3),q.get(4)},"invalid receipt pair");
   const auto expected=receipt(h,id,delta,next);require(equal(expected,q.text(5)),"receipt authentication failed");h={rank,next,expected};
   if(rank==a.rank)seen=a.pair==h.pair&&equal(a.mac,h.mac);
  }
  require(seen,"anchor prefix missing or divergent");return h;
 }
 void publish(const AuthHeadV1& a,const AuthHeadV1& h){
  require_unfrozen(anchor);require(h.rank>=a.rank,"anchor rollback");
  Stmt q(anchor,"UPDATE anchor_head SET rank=?,p=?,n=?,mac=? WHERE singleton=1 AND rank=? AND mac=?");q.num(1,h.rank);q.num(2,h.pair.p);q.num(3,h.pair.n);q.str(4,h.mac);q.num(5,a.rank);q.str(6,a.mac);q.done();require(sqlite3_changes(anchor.db)==1,"anchor CAS failed");
 }
 AuthenticatedReceiptStoreV1(const std::string& lp,const std::string& ap,std::string s,I c,I w,const ReceiptKeysV1& k,I e,const WriterCapabilityV1& token,bool provision,const std::string& instance={},const SupervisorPublicV1& supervisor={},const RecoveryKeysV1& recovery={}):anchor(ap,provision),local(lp,provision),scope(std::move(s)),config(c),writer(w),epoch(e),keys(k),capability(token){
  label(scope);require(config>0&&epoch>0&&(writer==0||writer==1)&&!keys.values.empty()&&keys.values.size()<=static_cast<std::size_t>(cap),"invalid configuration");durability(anchor);durability(local);
  if(provision){
   Tx a(anchor);Tx l(local);
   require(scalar(anchor,"SELECT count(*) FROM sqlite_master WHERE type='table'")==0&&scalar(local,"SELECT count(*) FROM sqlite_master WHERE type='table'")==0,"provision requires empty databases");
   require(hex64(instance)&&nonzero(supervisor),"invalid authority provisioning");
   for(std::size_t i=0;i<recovery.size();++i){require(nonzero(recovery[i])&&recovery[i]!=supervisor,"invalid recovery key");for(std::size_t j=0;j<i;++j)require(recovery[i]!=recovery[j],"duplicate recovery key");}const auto digest=capability_digest(capability);
   create_identity(anchor,scope,config,writer);create_identity(local,scope,config,writer);
   anchor.exec("CREATE TABLE anchor_head(singleton INTEGER PRIMARY KEY CHECK(singleton=1),rank INTEGER NOT NULL,p INTEGER NOT NULL,n INTEGER NOT NULL,mac TEXT NOT NULL,epoch INTEGER NOT NULL CHECK(epoch>0))");
   anchor.exec("CREATE TABLE authority(singleton INTEGER PRIMARY KEY CHECK(singleton=1),instance TEXT NOT NULL,supervisor TEXT NOT NULL,capability TEXT NOT NULL,key_generation INTEGER NOT NULL CHECK(key_generation>0),recovery_generation INTEGER NOT NULL CHECK(recovery_generation>0));CREATE TABLE used_supervisor_keys(pubkey TEXT PRIMARY KEY NOT NULL) WITHOUT ROWID;CREATE TABLE recovery_keys(slot INTEGER PRIMARY KEY CHECK(slot BETWEEN 0 AND 2),pubkey TEXT NOT NULL UNIQUE);CREATE TABLE used_recovery_keys(pubkey TEXT PRIMARY KEY NOT NULL) WITHOUT ROWID;CREATE TABLE used_capabilities(digest TEXT PRIMARY KEY NOT NULL) WITHOUT ROWID");
   {Stmt q(anchor,"INSERT INTO authority VALUES(1,?,?,?,1,1)");q.str(1,instance);q.str(2,std::string(reinterpret_cast<const char*>(supervisor.data()),supervisor.size()));q.str(3,digest);q.done();}
   for(std::size_t i=0;i<recovery.size();++i){Stmt q(anchor,"INSERT INTO recovery_keys VALUES(?,?)");q.num(1,static_cast<I>(i));q.str(2,key_bytes(recovery[i]));q.done();Stmt h(anchor,"INSERT INTO used_recovery_keys VALUES(?)");h.str(1,key_bytes(recovery[i]));h.done();}
   {Stmt q(anchor,"INSERT INTO used_supervisor_keys VALUES(?)");q.str(1,key_bytes(supervisor));q.done();}
   {Stmt q(anchor,"INSERT INTO used_capabilities VALUES(?)");q.str(1,digest);q.done();}
   anchor.exec("CREATE TABLE admin_clock(singleton INTEGER PRIMARY KEY CHECK(singleton=1),watermark INTEGER NOT NULL CHECK(watermark>=0));INSERT INTO admin_clock VALUES(1,0)");
   anchor.exec("CREATE TABLE receipt_freeze(singleton INTEGER PRIMARY KEY CHECK(singleton=1),request_id TEXT NOT NULL,rank INTEGER NOT NULL,mac TEXT NOT NULL)");
   anchor.exec("CREATE TABLE admin_receipts(id TEXT PRIMARY KEY NOT NULL,kind INTEGER NOT NULL,result INTEGER NOT NULL,epoch INTEGER NOT NULL,supervisor_generation INTEGER NOT NULL,recovery_generation INTEGER NOT NULL) WITHOUT ROWID");
   require(keys.values.size()==1,"invalid provisioning key ring");
   anchor.exec("CREATE TABLE receipt_keys(generation INTEGER PRIMARY KEY,first_rank INTEGER NOT NULL UNIQUE,digest TEXT NOT NULL UNIQUE,rotation_id TEXT UNIQUE)");
   {Stmt q(anchor,"INSERT INTO receipt_keys VALUES(1,1,?,NULL)");q.str(1,receipt_key_digest(keys.values[0]));q.done();}
   local.exec("CREATE TABLE receipts(rank INTEGER PRIMARY KEY,id TEXT UNIQUE NOT NULL,delta INTEGER NOT NULL,p INTEGER NOT NULL,n INTEGER NOT NULL,mac TEXT NOT NULL)");
   {Stmt q(anchor,"INSERT INTO anchor_head VALUES(1,0,0,0,?,1)");q.str(1,genesis());q.done();}l.commit();a.commit();
  }
 }
 public:
 // Trusted provisioning only. An existing or partly provisioned store is never reset.
 static void provision(const std::string& lp,const std::string& ap,const std::string& s,I c,I w,const AuthKeyV1& k,const WriterCapabilityV1& token,const std::string& instance,const SupervisorPublicV1& supervisor,const RecoveryKeysV1& recovery){AuthenticatedReceiptStoreV1 x(lp,ap,s,c,w,ReceiptKeysV1{k},1,token,true,instance,supervisor,recovery);}
 AuthenticatedReceiptStoreV1(const std::string& lp,const std::string& ap,std::string s,I c,I w,const AuthKeyV1& k,I expected_epoch,const WriterCapabilityV1& token):AuthenticatedReceiptStoreV1(lp,ap,std::move(s),c,w,ReceiptKeysV1{k},expected_epoch,token,false){(void)read();}
 AuthenticatedReceiptStoreV1(const std::string& lp,const std::string& ap,std::string s,I c,I w,const ReceiptKeysV1& k,I expected_epoch,const WriterCapabilityV1& token):AuthenticatedReceiptStoreV1(lp,ap,std::move(s),c,w,k,expected_epoch,token,false){(void)read();}
 // Trusted local administrative observation. No secret is returned. A caller
 // that lost a rotation reply can check the current generation/key; if later
 // rotations already occurred this does not establish the historical outcome.
 static SupervisorStateV1 supervisor_status(const std::string& ap,const std::string& s,I c,I w,const std::string& instance){
  Db db(ap,false);durability(db);Tx tx(db);identity(db,s,c,w);auto state=supervisor_state(db,instance);tx.commit();return state;
 }
 // Trusted administrative observation only; caller must authenticate the operator.
 // Missing means no retained successful receipt, not proof against a future commit.
 static std::optional<AdminReceiptV1> admin_status(const std::string& ap,const std::string& s,I c,I w,const std::string& instance,const std::string& id){
  require(hex64(id),"invalid admin receipt id");Db db(ap,false);durability(db);Tx tx(db);identity(db,s,c,w);(void)supervisor_state(db,instance);
  std::optional<AdminReceiptV1> out;
  {Stmt q(db,"SELECT kind,result,epoch,supervisor_generation,recovery_generation FROM admin_receipts WHERE id=?");q.str(1,id);if(q.row()){
    AdminReceiptV1 r{q.get(0),q.get(1),q.get(2),q.get(3),q.get(4)};
    require(r.kind>=1&&r.kind<=4&&r.epoch>0&&r.supervisor_generation>0&&r.recovery_generation>0&&r.result==(r.kind==2?r.supervisor_generation:r.kind==4?r.recovery_generation:r.epoch),"invalid admin receipt");
    require(r.epoch<=scalar(db,"SELECT epoch FROM anchor_head WHERE singleton=1")&&r.supervisor_generation<=scalar(db,"SELECT key_generation FROM authority WHERE singleton=1")&&r.recovery_generation<=scalar(db,"SELECT recovery_generation FROM authority WHERE singleton=1"),"future admin receipt");out=r;
  }}tx.commit();return out;
 }
 // Rotation is anchor-only, so local log failure cannot prevent retirement of
 // a cooperating signing key. Both old and new sign the exact canonical permit.
 static I rotate_supervisor(const std::string& ap,const std::string& s,I c,I w,const SupervisorRotationV1& p){
  return rotate_impl(ap,s,c,w,p,nullptr);
 }
 private:
 static I rotate_impl(const std::string& ap,const std::string& s,I c,I w,const SupervisorRotationV1& p,void(*hook)(int),I forced=-1){
  const auto msg=rotation_message(s,c,w,p);Db db(ap,false);durability(db);auto tx=begin_admin(db,s,c,w,p.instance,p.window,forced);
  const auto state=supervisor_state(db,p.instance);require(state.generation==p.expected_generation,"supervisor generation fenced");
  verify_signature(state.public_key,msg,p.current_signature,"rotation authorization denied");
  verify_signature(p.next_key,msg,p.next_signature,"replacement proof denied");
  require(state.generation<std::numeric_limits<I>::max(),"supervisor generation exhausted");
  require(scalar(db,"SELECT count(*) FROM used_supervisor_keys")<cap-1,"supervisor key emergency reserve");
  const auto bytes=key_bytes(p.next_key);
  {Stmt q(db,"SELECT 1 FROM used_recovery_keys WHERE pubkey=?");q.str(1,bytes);require(!q.row(),"recovery key cannot supervise");}
  {Stmt q(db,"SELECT 1 FROM used_supervisor_keys WHERE pubkey=?");q.str(1,bytes);require(!q.row(),"supervisor key reused");}
  {Stmt q(db,"INSERT INTO used_supervisor_keys VALUES(?)");q.str(1,bytes);q.done();}
  {Stmt q(db,"UPDATE authority SET supervisor=?,key_generation=? WHERE singleton=1 AND key_generation=? AND supervisor=?");q.str(1,bytes);q.num(2,state.generation+1);q.num(3,state.generation);q.str(4,key_bytes(state.public_key));q.done();require(sqlite3_changes(db.db)==1,"supervisor rotation CAS failed");}
  record_admin(db,admin_id(s,c,w,p),2,state.generation+1);
  if(hook)hook(0);
  tx->commit();if(hook)hook(1);return state.generation+1;
 }
 static void verify_recovery_quorum(Db& db,const std::string& msg,const std::array<RecoveryApprovalV1,2>& approvals){
  require(approvals[0].slot!=approvals[1].slot,"duplicate recovery signer");
  require(scalar(db,"SELECT count(*) FROM recovery_keys")==3,"invalid recovery inventory");
  for(const auto& approval:approvals){require(approval.slot>=0&&approval.slot<3,"invalid recovery slot");Stmt q(db,"SELECT pubkey FROM recovery_keys WHERE slot=?");q.num(1,approval.slot);require(q.row(),"missing recovery signer");verify_signature(decode_key(q.text(0)),msg,approval.signature,"recovery authorization denied");}
 }
 public:
 // Current recovery quorum authorizes one replacement; all prior recovery permits expire.
 static I rotate_recovery(const std::string& ap,const std::string& s,I c,I w,const RecoveryRotationV1& p){return rotate_recovery_impl(ap,s,c,w,p,nullptr);}
 private:
 static I rotate_recovery_impl(const std::string& ap,const std::string& s,I c,I w,const RecoveryRotationV1& p,void(*hook)(int),I forced=-1){
  const auto msg=recovery_rotation_message(s,c,w,p);Db db(ap,false);durability(db);auto tx=begin_admin(db,s,c,w,p.instance,p.window,forced);(void)supervisor_state(db,p.instance);
  const auto generation=scalar(db,"SELECT recovery_generation FROM authority WHERE singleton=1");require(generation==p.expected_generation,"recovery generation fenced");
  verify_recovery_quorum(db,msg,p.approvals);verify_signature(p.next_key,msg,p.next_signature,"replacement proof denied");
  require(generation<std::numeric_limits<I>::max(),"recovery generation exhausted");require(scalar(db,"SELECT count(*) FROM used_recovery_keys")<cap,"recovery key quota");const auto bytes=key_bytes(p.next_key);
  {Stmt q(db,"SELECT 1 FROM used_recovery_keys WHERE pubkey=?");q.str(1,bytes);require(!q.row(),"recovery key reused");}
  {Stmt q(db,"SELECT 1 FROM used_supervisor_keys WHERE pubkey=?");q.str(1,bytes);require(!q.row(),"supervisor key cannot recover");}
  {Stmt q(db,"INSERT INTO used_recovery_keys VALUES(?)");q.str(1,bytes);q.done();}
  {Stmt q(db,"UPDATE recovery_keys SET pubkey=? WHERE slot=?");q.str(1,bytes);q.num(2,p.slot);q.done();require(sqlite3_changes(db.db)==1,"recovery key update failed");}
  {Stmt q(db,"UPDATE authority SET recovery_generation=? WHERE singleton=1 AND recovery_generation=?");q.num(1,generation+1);q.num(2,generation);q.done();require(sqlite3_changes(db.db)==1,"recovery generation CAS failed");}
  record_admin(db,admin_id(s,c,w,p),4,generation+1);
  if(hook)hook(0);
  tx->commit();if(hook)hook(1);return generation+1;
 }
 public:
 // Irreversible containment of receipt-key compromise in this reference.
 // No local log, old receipt key, or ordinary supervisor credential is needed.
 static I freeze_receipts(const std::string& ap,const std::string& s,I c,I w,const ReceiptFreezeV1& p){return freeze_receipts_impl(ap,s,c,w,p,nullptr);}
 static std::optional<I> receipt_freeze_status(const std::string& ap,const std::string& s,I c,I w,const std::string& instance,const std::string& id){
  require(hex64(id),"invalid freeze receipt id");Db db(ap,false);durability(db);Tx tx(db);identity(db,s,c,w);(void)supervisor_state(db,instance);std::optional<I> result;
  {Stmt q(db,"SELECT request_id,rank,mac FROM receipt_freeze WHERE singleton=1");if(q.row()){
    const auto rank=q.get(1);require(rank>=0&&rank<=cap&&hex64(q.text(0))&&hex64(q.text(2)),"invalid freeze receipt");
    Stmt head(db,"SELECT rank,mac FROM anchor_head WHERE singleton=1");require(head.row()&&head.get(0)==rank&&equal(head.text(1),q.text(2)),"frozen head changed");
    if(equal(q.text(0),id))result=rank;
  }}tx.commit();return result;
 }
 private:
 static I freeze_receipts_impl(const std::string& ap,const std::string& s,I c,I w,const ReceiptFreezeV1& p,void(*hook)(int)){
  const auto msg=receipt_freeze_message(s,c,w,p);Db db(ap,false);durability(db);auto tx=begin_admin(db,s,c,w,p.instance,p.window);
  require(scalar(db,"SELECT recovery_generation FROM authority WHERE singleton=1")==p.recovery_generation,"recovery generation fenced");verify_recovery_quorum(db,msg,p.approvals);require_unfrozen(db);
  I rank;std::string mac;{Stmt q(db,"SELECT rank,mac FROM anchor_head WHERE singleton=1");require(q.row(),"missing anchor");rank=q.get(0);mac=q.text(1);require(rank>=0&&rank<=cap&&hex64(mac),"invalid anchor");}
  {Stmt q(db,"INSERT INTO receipt_freeze VALUES(1,?,?,?)");q.str(1,receipt_freeze_id(s,c,w,p));q.num(2,rank);q.str(3,mac);q.done();}
  if(hook)hook(0);
  tx->commit();if(hook)hook(1);return rank;
 }
 public:
 // Emergency authority is independent of the current supervisor and receipt key.
 // Atomically replace BOTH writer and supervisor on the trusted anchor only.
 // No local log access or receipt-key knowledge is necessary to fence a writer.
 // The replacement writer must still verify the existing chain before use.
 static I emergency_recover(const std::string& ap,const std::string& s,I c,I w,const EmergencyRecoveryV1& p){return emergency_impl(ap,s,c,w,p,nullptr);}
 private:
 static I emergency_impl(const std::string& ap,const std::string& s,I c,I w,const EmergencyRecoveryV1& p,void(*hook)(int),I forced=-1){
  const auto msg=recovery_message(s,c,w,p);Db db(ap,false);durability(db);auto tx=begin_admin(db,s,c,w,p.instance,p.window,forced);
  const auto state=supervisor_state(db,p.instance);require(state.generation==p.expected_generation,"supervisor generation fenced");
  const auto epoch=scalar(db,"SELECT epoch FROM anchor_head WHERE singleton=1");require(epoch==p.expected_epoch,"writer fenced");
  require(scalar(db,"SELECT recovery_generation FROM authority WHERE singleton=1")==p.recovery_generation,"recovery generation fenced");
  verify_recovery_quorum(db,msg,p.approvals);
  verify_signature(p.next_key,msg,p.next_signature,"replacement proof denied");
  require(state.generation<std::numeric_limits<I>::max(),"supervisor generation exhausted");require(epoch<std::numeric_limits<I>::max(),"writer epoch exhausted");
  require(scalar(db,"SELECT count(*) FROM used_supervisor_keys")<cap,"supervisor key quota");require(scalar(db,"SELECT count(*) FROM used_capabilities")<cap,"writer capability quota");
  const auto bytes=key_bytes(p.next_key);
  {Stmt q(db,"SELECT 1 FROM used_recovery_keys WHERE pubkey=?");q.str(1,bytes);require(!q.row(),"recovery key cannot supervise");}
  {Stmt q(db,"SELECT 1 FROM used_supervisor_keys WHERE pubkey=?");q.str(1,bytes);require(!q.row(),"supervisor key reused");}
  {Stmt q(db,"SELECT 1 FROM used_capabilities WHERE digest=?");q.str(1,p.next_digest);require(!q.row(),"writer capability reused");}
  {Stmt q(db,"INSERT INTO used_supervisor_keys VALUES(?)");q.str(1,bytes);q.done();}
  {Stmt q(db,"INSERT INTO used_capabilities VALUES(?)");q.str(1,p.next_digest);q.done();}
  {Stmt q(db,"UPDATE authority SET supervisor=?,key_generation=?,capability=? WHERE singleton=1 AND key_generation=? AND supervisor=?");q.str(1,bytes);q.num(2,state.generation+1);q.str(3,p.next_digest);q.num(4,state.generation);q.str(5,key_bytes(state.public_key));q.done();require(sqlite3_changes(db.db)==1,"emergency supervisor CAS failed");}
  {Stmt q(db,"UPDATE anchor_head SET epoch=? WHERE singleton=1 AND epoch=?");q.num(1,epoch+1);q.num(2,epoch);q.done();require(sqlite3_changes(db.db)==1,"emergency writer CAS failed");}
  record_admin(db,admin_id(s,c,w,p),3,epoch+1);
  if(hook)hook(0);
  tx->commit();if(hook)hook(1);return epoch+1;
 }
 public:
 // Signed, instance-bound supervisor permit; expected epoch is a CAS input.
 // Recover the authenticated suffix before granting a strictly newer epoch.
 // Signed validity is checked at admission, not a writer lease. Protect signing key and fresh capability.
 static I takeover(const std::string& lp,const std::string& ap,const std::string& s,I c,I w,const AuthKeyV1& k,const TakeoverPermitV1& permit){
  return takeover_impl(lp,ap,s,c,w,k,permit,nullptr);
 }
 static I takeover(const std::string& lp,const std::string& ap,const std::string& s,I c,I w,const ReceiptKeysV1& keys,const TakeoverPermitV1& permit){return takeover_ring_impl(lp,ap,s,c,w,keys,permit,nullptr);
 }
 private:
 static I takeover_impl(const std::string& lp,const std::string& ap,const std::string& s,I c,I w,const AuthKeyV1& k,const TakeoverPermitV1& permit,void(*hook)(int),I forced=-1){
  return takeover_ring_impl(lp,ap,s,c,w,ReceiptKeysV1{k},permit,hook,forced);
 }
 static I takeover_ring_impl(const std::string& lp,const std::string& ap,const std::string& s,I c,I w,const ReceiptKeysV1& k,const TakeoverPermitV1& permit,void(*hook)(int),I forced=-1){
  const auto expected_epoch=permit.expected_epoch;
  AuthenticatedReceiptStoreV1 x(lp,ap,s,c,w,k,expected_epoch,{},false);
  auto a=begin_admin(x.anchor,s,c,w,permit.instance,permit.window,forced);x.fence_epoch();x.authorize(permit);Tx l(x.local);
  const auto before=x.trusted_head(),h=x.verified(before);
  require(expected_epoch<std::numeric_limits<I>::max(),"writer epoch exhausted");
  require(scalar(x.anchor,"SELECT count(*) FROM used_capabilities")<cap-1,"writer capability emergency reserve");
  {Stmt q(x.anchor,"SELECT 1 FROM used_capabilities WHERE digest=?");q.str(1,permit.next_digest);require(!q.row(),"writer capability reused");}
  {Stmt q(x.anchor,"INSERT INTO used_capabilities VALUES(?)");q.str(1,permit.next_digest);q.done();}
  {Stmt q(x.anchor,"UPDATE authority SET capability=? WHERE singleton=1");q.str(1,permit.next_digest);q.done();require(sqlite3_changes(x.anchor.db)==1,"authority update failed");}
  l.commit();x.publish(before,h);
  Stmt q(x.anchor,"UPDATE anchor_head SET epoch=? WHERE singleton=1 AND epoch=?");
  q.num(1,expected_epoch+1);q.num(2,expected_epoch);q.done();require(sqlite3_changes(x.anchor.db)==1,"writer epoch CAS failed");
  record_admin(x.anchor,admin_id(s,c,w,permit),1,expected_epoch+1);
  if(hook)hook(0);
  a->commit();if(hook)hook(1);return expected_epoch+1;
 }
 public:
 // Writer lifetime is independent of administrative permit expiration.
 ~AuthenticatedReceiptStoreV1(){OPENSSL_cleanse(capability.data(),capability.size());}
 // Trusted operator lookup for the exact historical signed rotation request.
 static std::optional<I> receipt_key_rotation_status(const std::string& ap,const std::string& s,I c,I w,const std::string& instance,const std::string& id){
  require(hex64(id),"invalid receipt rotation id");Db db(ap,false);durability(db);Tx tx(db);identity(db,s,c,w);(void)supervisor_state(db,instance);std::optional<I> out;
  {Stmt q(db,"SELECT generation FROM receipt_keys WHERE rotation_id=?");q.str(1,id);if(q.row()){const auto g=q.get(0);require(g>1&&g<=cap,"invalid rotation receipt");out=g;}}tx.commit();return out;
 }
 // After rotation, reopen with the complete key ring. Old handles fail closed.
 I rotate_receipt_key(const ReceiptKeyRotationV1& p,const AuthKeyV1& next){return rotate_receipt_key_impl(p,next,nullptr);}
 private:
 I rotate_receipt_key_impl(const ReceiptKeyRotationV1& p,const AuthKeyV1& next,void(*hook)(int),I forced=-1){
  const auto msg=receipt_key_rotation_message(scope,config,writer,p);std::lock_guard<std::mutex> lock(mu);
  auto a=begin_admin(anchor,scope,config,writer,p.instance,p.window,forced);fence();require(p.epoch==epoch,"writer fenced");
  const auto supervisor=supervisor_state(anchor,p.instance);require(supervisor.generation==p.supervisor_generation,"supervisor generation fenced");verify_signature(supervisor.public_key,msg,p.signature,"receipt rotation authorization denied");
  Tx l(local);const auto before=trusted_head(),h=verified(before);
  require(h.rank==before.rank,"unanchored receipt suffix");require(p.rank==before.rank&&equal(p.expected_mac,before.mac),"receipt rotation head changed");
  require(p.generation==static_cast<I>(keys.values.size()),"receipt rotation generation fenced");
  require(p.generation<cap,"receipt key quota");require(scalar(anchor,"SELECT max(first_rank) FROM receipt_keys")<=before.rank,"empty receipt key generation");
  require(equal(p.next_digest,receipt_key_digest(next)),"replacement receipt key mismatch");
  {Stmt q(anchor,"SELECT 1 FROM receipt_keys WHERE digest=?");q.str(1,p.next_digest);require(!q.row(),"receipt key reused");}
  {Stmt q(anchor,"INSERT INTO receipt_keys VALUES(?,?,?,?)");q.num(1,p.generation+1);q.num(2,before.rank+1);q.str(3,p.next_digest);q.str(4,receipt_key_rotation_id(scope,config,writer,p));q.done();}
  l.commit();if(hook)hook(0);a->commit();if(hook)hook(1);return p.generation+1;
 }
 public:
 AuthHeadV1 read(){std::lock_guard<std::mutex> lock(mu);Tx a(anchor);fence();Tx l(local);const auto before=trusted_head(),h=verified(before);l.commit();publish(before,h);a.commit();return h;}
 Pair apply(const std::string& id,I delta){return apply_impl(id,delta,nullptr);}
 private:
 friend struct AuthenticatedReceiptTestAccessV1;
 // Test-only hook: 0 before local commit, 1 after local commit, 2 after anchor commit.
 Pair apply_impl(const std::string& id,I delta,void(*hook)(int)){
  label(id);require(delta==1||delta==-1,"invalid delta");std::lock_guard<std::mutex> lock(mu);
  // Anchor lock serializes all cooperating writers across processes. No operation
  // may expose a receipt or snapshot until the anchor transaction commits.
  Tx a(anchor);fence();Tx l(local);const auto before=trusted_head();auto h=verified(before);Pair result{};bool duplicate=false;
  {Stmt q(local,"SELECT delta,p,n FROM receipts WHERE id=?");q.str(1,id);if(q.row()){require(q.get(0)==delta,"operation collision");result={q.get(1),q.get(2)};duplicate=true;}}
  if(!duplicate){require(h.rank<cap,"receipt quota");result=h.pair;if(delta==1)++result.p;else ++result.n;const auto next=receipt(h,id,delta,result);h={h.rank+1,result,next};
   Stmt q(local,"INSERT INTO receipts VALUES(?,?,?,?,?,?)");q.num(1,h.rank);q.str(2,id);q.num(3,delta);q.num(4,result.p);q.num(5,result.n);q.str(6,next);q.done();}
  if(hook)hook(0);
  l.commit();if(hook)hook(1);publish(before,h);a.commit();if(hook)hook(2);return result;
 }
};
} // namespace ores::durable::crdt_v1
