#pragma once
#include "ores/durable/counter_checkpoint_v1.hpp"
#include "ores/durable/actor_sync.hpp" // prerequisite: durable objects PR #9
#include <charconv>
#include <cstdint>
#include <exception>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

namespace ores::durable {
// Trusted host integration seam only. Caller MUST authenticate key, acquire
// its exclusive non-reentrant turn permit and run on an isolated IO worker.
// The permit spans guest invocation and commit; no untrusted native callback.
// Epoch is an externally granted fence, not an authorization credential.
class CounterTurn final {
public:
    static constexpr std::int64_t maximum = 1000000000;
    static constexpr std::string_view schema = "atto.counter.scalar.v1";

    // Fixed local prototype encoding, not the public snapshot or RPC format.
    static std::int64_t decode(std::string_view bytes) {
        if (bytes.empty() || bytes.size() > 10 ||
            (bytes.size() > 1 && bytes.front() == '0') ||
            bytes.front() < '0' || bytes.front() > '9')
            throw std::logic_error("noncanonical counter snapshot");
        std::int64_t n = 0;
        const auto p = std::from_chars(bytes.data(), bytes.data()+bytes.size(), n);
        if (p.ec != std::errc{} || p.ptr != bytes.data()+bytes.size() || n < 0 || n > maximum)
            throw std::logic_error("invalid counter snapshot");
        return n;
    }

    // Alarm v0: deterministic increment by one using the same admitted
    // guest transition. A terminal domain overflow is consumed with an
    // explicit rejected receipt, not retried forever. No arbitrary effects.
    template<class Guest>
    static std::optional<SyncCommit> run_alarm(SqliteActorSync& store,const SyncAlarm& alarm,
                                               std::int64_t epoch,std::int64_t now_ms,Guest&& guest) {
        if(alarm.key.actor_type!="Counter") throw std::invalid_argument("unexpected alarm actor type");
        if(!store.alarm_pending(alarm,epoch,now_ms)) return std::nullopt;
        const auto snapshot=store.snapshot(alarm.key);
        if(snapshot.epoch!=epoch) throw std::logic_error("stale alarm owner");
        std::int64_t committed=0;
        if(snapshot.revision==0) {
            if(!snapshot.schema.empty() || !snapshot.bytes.empty())
                throw std::logic_error("unexpected uninitialized snapshot");
        } else {
            if(snapshot.schema!=schema) throw std::logic_error("counter schema migration required");
            committed=decode(snapshot.bytes);
        }
        const auto next=guest(committed,1,1);
        const bool overflow=committed==maximum;
        if((overflow && next!=-1) || (!overflow && next!=committed+1))
            throw std::logic_error("invalid alarm guest transition");
        const auto state=std::to_string(overflow?committed:next);
        const std::string reply=overflow?"alarm_overflow":state;
        return store.commit(alarm.key,epoch,snapshot.revision,
            SqliteActorSync::alarm_operation_id(alarm.generation),
            "alarm:"+std::to_string(alarm.due_ms),schema,state,reply,false,&alarm,now_ms);
    }

    // Guest runner receives a copied scalar and produces a proposed value.
    // It cannot commit, emit receipts or see SQLite handles through this API.
    // -1 = application rejection, not a committed result. Transport errors
    // and ambiguous commit outcomes propagate; the caller must retry same ID.
    template<class Guest>
    static std::optional<SyncCommit> run(SqliteActorSync& store, const SyncKey& key,
                                         std::int64_t epoch, std::string_view request_id,
                                         std::int64_t op, std::int64_t delta, Guest&& guest,
                                         bool inject_precommit_failure = false,
                                         const SyncMail* mail = nullptr,const SyncAlarmChange* change=nullptr) {
        const auto effect=mail?SqliteActorSync::mail_alarm_effect(mail->command):std::optional<SyncMailAlarm>{};
        if (key.actor_type != "Counter")
            throw std::invalid_argument("unexpected actor type");
        if (op != 1 && op != 2) throw std::invalid_argument("invalid counter operation");
        if ((op == 1 && (delta <= 0 || delta > maximum)) || (op == 2 && delta != 0))
            throw std::invalid_argument("invalid counter delta");
        const auto command = effect?SqliteActorSync::encode_mail_alarm(delta,*effect):std::to_string(op)+":"+std::to_string(delta);
        if(mail && command!=mail->command) throw std::logic_error("invalid durable command");
        if (!effect) if (auto prior = store.lookup_receipt(key, epoch, request_id, command, schema,change)) {
            if(prior->reply=="mail_overflow") return mail ? prior : std::nullopt;
            (void)decode(prior->reply);
            return prior;
        }
        if(mail && !store.mail_pending(*mail,epoch)) return std::nullopt;
        const auto snapshot = store.snapshot(key);
        if (snapshot.epoch != epoch) throw std::logic_error("stale counter owner");
        std::int64_t committed = 0;
        if (snapshot.revision == 0) {
            if (!snapshot.schema.empty() || !snapshot.bytes.empty())
                throw std::logic_error("unexpected uninitialized snapshot");
        } else {
            if (snapshot.schema != schema)
                throw std::logic_error("counter schema migration required");
            committed = decode(snapshot.bytes);
        }
        const std::int64_t next = guest(committed, op, delta);
        if (next == -1) {
            if (op == 1 && delta > maximum - committed) {
                if(!mail) return std::nullopt;
                return store.commit(key,epoch,snapshot.revision,request_id,command,schema,
                    std::to_string(committed),"mail_overflow",inject_precommit_failure,nullptr,0,mail);
            }
            throw std::logic_error("guest rejected a valid counter command");
        }
        if (next < 0 || next > maximum || (op == 2 && next != committed) ||
            (op == 1 && (delta > maximum - committed || next != committed + delta)))
            throw std::logic_error("invalid guest transition");
        const auto proposed = std::to_string(next);
        // CAS and immutable receipt check are repeated inside SQLite commit.
        // Return only the store's committed reply, never the speculative one.
        auto receipt = store.commit(key, epoch, snapshot.revision, request_id,
                                    command, schema, proposed, proposed, inject_precommit_failure,nullptr,0,mail,change);
        (void)decode(receipt.reply);
        return receipt;
    }
    // Separate opt-in canonical checkpoint lane. Do not reinterpret the
    // existing decimal prototype, or admit its mail/alarm envelopes here.
    // Caller still owns the exclusive permit for the whole durable turn.
    template<class Guest>
    static std::optional<SyncCommit> run_canonical(SqliteActorSync& store,const SyncKey& key,
            std::int64_t epoch,std::string_view request_id,std::int64_t op,std::int64_t delta,
            Guest&& guest,bool inject_precommit_failure=false) {
        if(key.actor_type!="Counter" || (op!=1 && op!=2) ||
           (op==1 && (delta<=0 || delta>maximum)) || (op==2 && delta!=0))
            throw std::invalid_argument("invalid canonical counter command");
        const auto command=std::to_string(op)+":"+std::to_string(delta);
        const auto snapshot=store.snapshot(key);
        if(snapshot.epoch!=epoch)throw std::logic_error("stale writer epoch");
        if(snapshot.revision<0)throw std::logic_error("invalid counter revision");
        std::int64_t committed=0;
        if(snapshot.revision==0) {
            if(!snapshot.schema.empty()||!snapshot.bytes.empty())
                throw std::logic_error("invalid uninitialized canonical checkpoint");
        } else {
            if(snapshot.schema!=CounterCheckpointV1::schema)
                throw std::logic_error("counter schema migration required");
            committed=CounterCheckpointV1::decode(snapshot.bytes);
        }
        // Even duplicate responses cannot launder a corrupt checkpoint.
        if(auto prior=store.lookup_receipt(key,epoch,request_id,command,CounterCheckpointV1::schema,nullptr,&snapshot)) {
            if(prior->revision<=0||prior->revision>snapshot.revision)
                throw std::logic_error("invalid canonical receipt revision");
            const auto replayed=decode(prior->reply);
            if(prior->revision==snapshot.revision&&replayed!=committed)
                throw std::logic_error("canonical receipt conflicts with checkpoint");
            return prior;
        }
        const auto next=guest(committed,op,delta);
        if(op==1 && delta>maximum-committed) {
            if(next!=-1)throw std::logic_error("invalid guest transition");
            return std::nullopt;
        }
        if(next!=(op==2?committed:committed+delta))
            throw std::logic_error("invalid guest transition");
        auto receipt=store.commit(key,epoch,snapshot.revision,request_id,command,
            CounterCheckpointV1::schema,CounterCheckpointV1::encode(next),
            std::to_string(next),inject_precommit_failure,nullptr,0,nullptr,nullptr,&snapshot);
        if(receipt.duplicate||receipt.revision!=snapshot.revision+1||decode(receipt.reply)!=next)
            throw std::logic_error("unexpected canonical commit receipt");
        return receipt;
    }

    // Guarded ordinary mailbox turn. Trusted controller must hold an
    // exclusive per-actor turn permit across this call, and a process runner
    // must inherit the store's controller guard for its entire lifetime.
    // Clock is trusted, sampled independently before dispatch and commit.
    // Unknown guest/transport failures leave the durable marker unresolved;
    // they are NOT classified as proof of physical retirement.
    template<class Guest,class TrustedClock>
    static std::optional<SyncCommit> run_guarded_mail_v1(SqliteActorSync& store,
            const SyncMail& mail,const SyncLeaseV1& lease,Guest&& guest,TrustedClock&& clock) {
        (void)store.leased_controller_guard_fd_v1();
        if(mail.key.actor_type!="Counter" || mail.schema!=schema || !mail.principal.empty() ||
           mail.command.size()<3 || mail.command[1]!=':' ||
           (mail.command[0]!='1' && mail.command[0]!='2') || SqliteActorSync::mail_alarm_effect(mail.command))
            throw std::logic_error("unsupported guarded counter command");
        const auto op=static_cast<std::int64_t>(mail.command[0]-'0');
        const auto delta=decode(std::string_view(mail.command).substr(2));
        if((op==1 && delta<=0)||(op==2 && delta!=0))
            throw std::invalid_argument("invalid counter delta");
        const SyncLeaseUseV1 pre{lease,clock()};
        if(auto prior=store.lookup_receipt(mail.key,lease.epoch,mail.operation_id,mail.command,schema,nullptr,nullptr,&pre)) {
            if(prior->reply!="mail_overflow")(void)decode(prior->reply);
            return prior;
        }
        if(mail.attempt_epoch!=0)throw std::logic_error("guarded turn requires unmarked attempt");
        const auto snapshot=store.snapshot(mail.key);
        if(snapshot.epoch!=lease.epoch)throw std::logic_error("stale guarded counter owner");
        std::int64_t committed=0;
        if(snapshot.revision==0) {
            if(!snapshot.schema.empty()||!snapshot.bytes.empty())throw std::logic_error("invalid initial counter");
        } else {
            if(snapshot.schema!=schema)throw std::logic_error("counter schema migration required");
            committed=decode(snapshot.bytes);
        }
        const SyncLeaseUseV1 dispatch{lease,clock()};
        const auto started=store.begin_mail(mail,lease.epoch,dispatch.now,&dispatch);
        const auto next=guest(committed,op,delta);
        const bool overflow=op==1 && delta>maximum-committed;
        if((overflow && next!=-1)||(!overflow && next!=(op==2?committed:committed+delta)))
            throw std::logic_error("invalid guarded guest transition");
        const auto state=std::to_string(overflow?committed:next);
        const auto reply=overflow?std::string("mail_overflow"):state;
        const SyncLeaseUseV1 publish{lease,clock()};
        return store.commit(mail.key,lease.epoch,snapshot.revision,mail.operation_id,mail.command,
            schema,state,reply,false,nullptr,publish.now,&started,nullptr,&snapshot,&publish);
    }

    // One bounded scheduling step for a single guarded actor. The caller
    // supplies the exclusive actor turn permit and a live lease. No hidden
    // retry loop, renewal, or worker launch on a recovery-only step.
    enum class GuardedStepKindV1 { idle, committed, retry_scheduled, dead_letter };
    struct GuardedStepV1 {
        GuardedStepKindV1 kind;
        std::optional<SyncCommit> receipt;
    };
    template<class Guest,class TrustedClock>
    static GuardedStepV1 pump_guarded_mail_v1(SqliteActorSync& store,
            const SyncLeaseV1& lease,Guest&& guest,TrustedClock&& clock) {
        (void)store.leased_controller_guard_fd_v1();
        if(lease.key.actor_type!="Counter")throw std::invalid_argument("unexpected guarded actor type");
        const SyncLeaseUseV1 observed{lease,clock()};
        const auto pending=store.pending_leased_mail_v1(observed);
        if(!pending)return {GuardedStepKindV1::idle,std::nullopt};
        if(pending->schema!=schema || !pending->principal.empty() ||
           pending->command.size()<3 || pending->command[1]!=':' ||
           (pending->command[0]!='1' && pending->command[0]!='2') ||
           SqliteActorSync::mail_alarm_effect(pending->command))
            throw std::logic_error("unsupported guarded counter envelope");
        const auto op=pending->command[0]-'0';
        const auto delta=decode(std::string_view(pending->command).substr(2));
        if((op==1&&delta<=0)||(op==2&&delta!=0))
            throw std::logic_error("invalid persisted guarded counter delta");
        if(pending->attempt_epoch!=0) {
            // The storage primitive checks exact attempt provenance and a
            // strictly older generation. Same-generation attempts fail closed.
            const SyncLeaseUseV1 retirement{lease,clock()};
            const bool dead=store.recover_retired_mail_v1(*pending,retirement);
            return {dead?GuardedStepKindV1::dead_letter:GuardedStepKindV1::retry_scheduled,
                    std::nullopt};
        }
        auto receipt=run_guarded_mail_v1(store,*pending,lease,
                    std::forward<Guest>(guest),clock);
        if(!receipt)throw std::logic_error("guarded turn returned no receipt");
        return {GuardedStepKindV1::committed,std::move(receipt)};
    }

    // A supervisor tick is bounded to one renewal and one pump. A renewal
    // receipt must survive a later guest/transport failure: never leave the
    // caller using an obsolete receipt solely because pumping threw.
    struct GuardedTickV1 {
        SyncLeaseV1 lease;
        bool renewed=false;
        std::optional<GuardedStepV1> step;
        std::exception_ptr unresolved;
    };
    // Renewal-only control step. It never dispatches, resolves, or clears
    // a mailbox attempt. Serialize with any execution using this receipt.
    struct GuardedRenewalV1 {
        SyncLeaseV1 lease;
        bool renewed;
    };
    template<class TrustedClock>
    static GuardedRenewalV1 maintain_guarded_lease_v1(SqliteActorSync& store,
            SyncLeaseV1 lease,std::int64_t duration,std::int64_t margin,TrustedClock&& clock) {
        if(duration<=0||duration>60000||margin<0||margin>=duration)
            throw std::invalid_argument("invalid guarded renewal policy");
        (void)store.leased_controller_guard_fd_v1();
        if(lease.key.actor_type!="Counter")throw std::invalid_argument("unexpected guarded actor type");
        const auto now=clock();
        (void)store.pending_leased_mail_v1(SyncLeaseUseV1{lease,now});
        if(lease.deadline-now<=margin)
            return {store.renew_leased_v1(lease,now,duration),true};
        return {std::move(lease),false};
    }
    template<class Guest,class TrustedClock>
    static GuardedTickV1 tick_guarded_mail_v1(SqliteActorSync& store,
            SyncLeaseV1 lease,std::int64_t duration,std::int64_t margin,
            Guest&& guest,TrustedClock&& clock) {
        auto maintenance=maintain_guarded_lease_v1(store,std::move(lease),duration,margin,clock);
        GuardedTickV1 result{std::move(maintenance.lease),maintenance.renewed,std::nullopt,nullptr};
        try {
            result.step=pump_guarded_mail_v1(store,result.lease,
                std::forward<Guest>(guest),clock);
        } catch(...) {
            // Unknown result is NOT idle, dead-letter or definitive failure.
            // Do not clear a durable attempt or claim a new epoch here.
            result.unresolved=std::current_exception();
        }
        return result;
    }

    // Durable command encoding is canonical and bounded before guest entry.
    template<class Guest>
    static std::optional<SyncCommit> run_mail(SqliteActorSync& store,const SyncMail& mail,
                                             std::int64_t epoch,Guest&& guest) {
        if(mail.schema!=schema || mail.command.size()<3 || mail.command[1]!=':' ||
           (mail.command[0]!='1' && mail.command[0]!='2'))
            throw std::logic_error("invalid persisted counter command");
        const auto effect=SqliteActorSync::mail_alarm_effect(mail.command);
        const auto command=std::string_view(mail.command);
        const auto delta=decode(command.substr(2,effect?command.find(":alarm:")-2:std::string_view::npos));
        const auto op=static_cast<std::int64_t>(mail.command[0]-'0');
        return run(store,mail.key,epoch,mail.operation_id,op,delta,
                   std::forward<Guest>(guest),false,&mail,effect?&effect->change:nullptr);
    }
};
} // namespace ores::durable
