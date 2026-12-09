#pragma once
#include "ores/durable/counter_turn.hpp"
#include "ores/durable/controller_lock_v1.hpp"
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <filesystem>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

namespace ores::durable {
// Trusted single-host controller prototype. Cooperative local ownership
// uses a persistent advisory lock file in a trusted directory. Raw store
// users must honor this policy. No distributed lease election.
// Guest and authorization callbacks must be thread-safe and terminate.
// Never invoke directory methods recursively from either callback.
// Host configuration, never selected by a request. Zero inherits the
// corresponding global limit for backward-compatible trusted host callers.
struct CounterTenantLimits {
    std::size_t queued=0,running=0;
    SyncGuestRate guest_rate={};
};
class CounterDirectory final {
public:
    using Guest = std::function<std::int64_t(std::int64_t,std::int64_t,std::int64_t)>;
    // Trusted host callback receives the full authenticated identity.
    using KeyedGuest = std::function<std::int64_t(const SyncKey&,std::int64_t,std::int64_t,std::int64_t)>;
    using Reply = std::optional<SyncCommit>;
    using Authorize = std::function<bool(const SyncKey&)>;
    using PrincipalPolicy=std::function<bool(std::string_view,const SyncKey&,std::int64_t)>;
    using Clock = std::chrono::steady_clock;
    // Trusted runner signals a classified failure only after guest execution
    // has physically stopped. Never use for database/ownership/unknown errors.
    enum class FailureReason { classified, deadline, trap, fuel };
    class RetryableGuestFailure final : public std::runtime_error {
    public:
        const FailureReason reason;
        explicit RetryableGuestFailure(FailureReason why=FailureReason::classified)
            :std::runtime_error("classified guest failure"),reason(why){}
    };
private:
    using Key = std::tuple<std::string,std::string,std::string,std::string>;
    struct Lane {
        std::deque<std::packaged_task<void()>> queue;
        bool running=false;
        std::int64_t epoch=0; // only its executing turn can install an epoch
        Clock::time_point idle_since=Clock::now();
    };
    static SyncLimits directory_limits_v1(std::size_t active_limit,bool guarded) {
        SyncLimits limits;
        if(guarded)limits.actor_keys_per_database=std::min(active_limit,limits.actor_keys_per_database);
        return limits;
    }
    const bool guarded_mode_v1_;
    std::unique_ptr<ControllerLockV1> owner_;
    SqliteActorSync store_;
    const KeyedGuest guest_;
    const std::string deployment_manifest_;
    // Borrowed only while invoking a synchronous trusted guest runner.
    // A spawned worker duplicates this open file description into its own
    // descriptor table, retaining flock until physical process termination.
    inline static thread_local int guest_guard_fd_=-1;
    inline static thread_local const std::string* guest_deployment_=nullptr;
    struct GuestGuard {
        int previous;
        const std::string* previous_deployment;
        GuestGuard(int fd,const std::string& manifest)
            :previous(guest_guard_fd_),previous_deployment(guest_deployment_) {
            guest_guard_fd_=fd;guest_deployment_=&manifest;
        }
        ~GuestGuard(){guest_guard_fd_=previous;guest_deployment_=previous_deployment;}
    };
    auto guarded_guest(const SyncKey& k,bool precharged=false) {
        return [this,&k,precharged](std::int64_t n,std::int64_t op,std::int64_t d){
            if(rate_enabled_ && !precharged) store_.reserve_guest_start(k.tenant,unix_ms());
            GuestGuard guard(guarded_mode_v1_?store_.leased_controller_guard_fd_v1():owner_->fd(),deployment_manifest_);
            return guest_(k,n,op,d);
        };
    }
    static KeyedGuest adapt(Guest guest) {
        if(!guest) throw std::invalid_argument("missing guest runner");
        return [guest=std::move(guest)](const SyncKey&,auto n,auto op,auto d){return guest(n,op,d);};
    }
    const Authorize authorize_;
    const bool principal_mode_,transactional_policy_;
    const PrincipalPolicy mail_policy_;
    struct PolicyDenied {};
    const std::size_t capacity_,active_limit_,tenant_queue_limit_,tenant_running_limit_;
    const bool rate_enabled_;
    const Clock::duration idle_timeout_;
    std::map<Key,Lane> lanes_; // protected by mu_; running lanes cannot be erased
    std::size_t queued_=0,active_=0;
    std::optional<Key> last_scheduled_;
    std::mutex mu_;
    std::condition_variable wake_;
    bool closed_=false;
    std::vector<std::thread> workers_;
    std::mutex alarm_mu_;
    std::condition_variable alarm_wake_;
    bool alarm_stop_=false;
    std::exception_ptr alarm_fault_;
    std::thread alarm_worker_;
    // Bounded registry; one poller, one outstanding tick globally.
    // Faulted entries remain registered and consume their slot.
    struct SupervisedActorV1 {
        SyncLeaseV1 receipt;
        std::exception_ptr fault;
    };
    std::mutex supervisor_mu_v1_;
    std::condition_variable supervisor_wake_v1_;
    std::map<Key,SupervisedActorV1> supervised_v1_;
    std::optional<Key> supervisor_cursor_v1_;
    bool supervisor_stop_v1_=false;
    std::thread supervisor_worker_v1_;
    bool supervisor_tick_pending_v1_=false;
    void supervisor_loop_v1(std::chrono::milliseconds interval,std::int64_t duration,std::int64_t margin) {
        std::unique_lock<std::mutex> lock(supervisor_mu_v1_);
        std::optional<Key> inflight;
        std::future<CounterTurn::GuardedTickV1> pending;
        while(!supervisor_stop_v1_ || inflight) {
            bool collected=false;
            if(inflight && pending.wait_for(std::chrono::milliseconds(0))==std::future_status::ready) {
                auto& actor=supervised_v1_.at(*inflight);
                try {
                    auto result=pending.get();
                    actor.receipt=std::move(result.lease);
                    if(result.unresolved)actor.fault=result.unresolved;
                    else if(!result.step)throw std::logic_error("supervisor tick returned no outcome");
                } catch(...) {actor.fault=std::current_exception();}
                inflight.reset();supervisor_tick_pending_v1_=false;collected=true;
                supervisor_wake_v1_.notify_all();
            }
            if(!supervisor_stop_v1_) {
                // Never replace the receipt owned by an outstanding tick.
                // Other slots can be maintained while its guest executes.
                for(auto& entry:supervised_v1_) {
                    if(inflight && entry.first==*inflight)continue;
                    auto& actor=entry.second;
                    if(actor.fault)continue;
                    try {
                        validate(actor.receipt.key);
                        const auto now=unix_ms();
                        if(now<0 || actor.receipt.deadline<=now ||
                           actor.receipt.deadline-now<=margin) {
                            auto renewed=CounterTurn::maintain_guarded_lease_v1(store_,
                                actor.receipt,duration,margin,[]{return unix_ms();});
                            actor.receipt=std::move(renewed.lease);
                        }
                    } catch(...) {actor.fault=std::current_exception();}
                }
                // Leave a quiescent interval after collecting a result for
                // waiting ingress and registry operations.
                if(!inflight && !collected) {
                    auto it=supervisor_cursor_v1_?supervised_v1_.upper_bound(*supervisor_cursor_v1_):supervised_v1_.begin();
                    if(it==supervised_v1_.end())it=supervised_v1_.begin();
                    if(it!=supervised_v1_.end()) {
                        supervisor_cursor_v1_=it->first;
                        auto& actor=it->second;
                        if(!actor.fault) {
                            try {
                                inflight=it->first;
                                pending=tick_guarded_v1(actor.receipt,duration,margin);
                                supervisor_tick_pending_v1_=true;
                            } catch(...) {
                                inflight.reset();actor.fault=std::current_exception();
                            }
                        }
                    }
                }
            }
            if(supervisor_stop_v1_&&!inflight)break;
            supervisor_wake_v1_.wait_for(lock,interval);
        }
    }
    void wait_supervisor_quiescent_v1(std::unique_lock<std::mutex>& lock) {
        supervisor_wake_v1_.wait(lock,[this]{return supervisor_stop_v1_||!supervisor_tick_pending_v1_;});
        if(supervisor_stop_v1_)throw std::logic_error("guarded supervisor stopped");
    }
    static std::int64_t unix_ms() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
    }
    bool alarm_authorized(const SyncAlarm& alarm) const {
        check(alarm.key.tenant);check(alarm.key.name_space);check(alarm.key.actor_type);check(alarm.key.object_id);
        if(alarm.key.actor_type!="Counter") throw std::logic_error("unexpected alarm actor");
        if(!transactional_policy_) {
            if(!alarm.principal.empty()) throw std::logic_error("strict alarm policy required");
            validate(alarm.key);return true;
        }
        if(alarm.principal.empty() || alarm.grant_version<=0 || !mail_policy_)
            throw std::logic_error("missing alarm authority");
        return authorize_(alarm.key) && mail_policy_(alarm.principal,alarm.key,1);
    }
    struct AlarmPolicyDenied {};
    std::future<Reply> enqueue_alarm(SyncAlarm alarm) {
        check(alarm.key.tenant);check(alarm.key.name_space);check(alarm.key.actor_type);check(alarm.key.object_id);
        const auto id=identity(alarm.key);
        return submit(id,[this,id,alarm=std::move(alarm)]() mutable {
            const auto epoch=activate(id,alarm.key);
            try {
                try {
                    if(!alarm_authorized(alarm)) throw AlarmPolicyDenied{};
                    const auto now=unix_ms();
                    if(!store_.alarm_pending(alarm,epoch,now)) return Reply{};
                    if(alarm.attempt_epoch!=0) {
                        if(alarm.attempt_epoch>=epoch) throw std::logic_error("unresolved current alarm attempt");
                        (void)store_.fail_alarm(alarm,epoch,now);return Reply{};
                    }
                    if(rate_enabled_) store_.reserve_guest_start(alarm.key.tenant,now);
                    alarm=store_.begin_alarm(alarm,epoch,now);
                    auto invoke=guarded_guest(alarm.key,true);
                    auto checked=[&](auto n,auto op,auto d) {
                        if(!alarm_authorized(alarm)) throw AlarmPolicyDenied{};
                        auto result=invoke(n,op,d);
                        if(!alarm_authorized(alarm)) throw AlarmPolicyDenied{};
                        return result;
                    };
                    auto result=CounterTurn::run_alarm(store_,alarm,epoch,unix_ms(),checked);
                    if(!alarm_authorized(alarm)) return Reply{};
                    if(store_.snapshot(alarm.key).epoch!=epoch) throw std::logic_error("stale alarm publication epoch");
                    return result;
                } catch(const RetryableGuestFailure&) {
                    // Only the classified runner contract guarantees the
                    // guest has physically stopped when this is thrown.
                    if(!alarm_authorized(alarm)) {
                        (void)store_.deny_principal_alarm(alarm,epoch,unix_ms());return Reply{};
                    }
                    try {(void)store_.fail_alarm(alarm,epoch,unix_ms());}
                    catch(const PrincipalPolicyChanged&) {
                        if(!transactional_policy_) throw;
                        (void)store_.deny_principal_alarm(alarm,epoch,unix_ms());
                    }
                    return Reply{};
                } catch(const PrincipalPolicyChanged&) {
                    if(!transactional_policy_) throw;
                    (void)store_.deny_principal_alarm(alarm,epoch,unix_ms());return Reply{};
                } catch(const AlarmPolicyDenied&) {
                    (void)store_.deny_principal_alarm(alarm,epoch,unix_ms());return Reply{};
                }
            } catch(const GuestRateExhausted&) {
                // No durable attempt was marked and no guest started.
                throw;
            } catch(...) {retire(id);throw;}
        });
    }
    // At most one alarm future per object and at most worker_count in
    // flight. The shared lane serializes alarms with mailbox and host turns.
    // Reap ready futures independently; never wait on an unrelated slow guest.
    void alarm_loop(Clock::duration interval,std::size_t worker_count) noexcept {
        std::map<Key,std::future<Reply>> in_flight;
        std::string last_tenant;
        std::exception_ptr fault;
        auto collect=[&](bool drain) {
            for(auto it=in_flight.begin();it!=in_flight.end();) {
                if(!drain && it->second.wait_for(Clock::duration::zero())!=std::future_status::ready) {
                    ++it;continue;
                }
                try {(void)it->second.get();}
                catch(const std::length_error&) {/* durable backpressure */}
                catch(...) {if(!fault) fault=std::current_exception();}
                it=in_flight.erase(it);
            }
        };
        try {
            for(;;) {
                {
                    std::unique_lock<std::mutex> lock(alarm_mu_);
                    if(alarm_wake_.wait_for(lock,interval,[&]{return alarm_stop_;})) break;
                }
                collect(false);
                if(fault) break;
                if(in_flight.size()>=worker_count) continue;
                for(const auto& alarm:store_.fair_due_alarms(256,unix_ms(),last_tenant)) {
                    {
                        std::lock_guard<std::mutex> lock(alarm_mu_);
                        if(alarm_stop_) break;
                    }
                    if(in_flight.size()>=worker_count) break;
                    const auto id=identity(alarm.key);
                    if(in_flight.find(id)!=in_flight.end() || !poller_tenant_available(in_flight,alarm.key.tenant)) continue;
                    last_tenant=alarm.key.tenant;
                    auto inserted=in_flight.try_emplace(id);
                    try {inserted.first->second=enqueue_alarm(alarm);}
                    catch(const std::length_error&) {in_flight.erase(inserted.first);}
                    catch(...) {in_flight.erase(inserted.first);throw;}
                }
            }
        } catch(...) {if(!fault) fault=std::current_exception();}
        if(fault) {
            std::lock_guard<std::mutex> lock(alarm_mu_);
            alarm_fault_=fault;
        }
        collect(true);
        if(fault) {
            std::lock_guard<std::mutex> lock(alarm_mu_);
            alarm_fault_=fault;
        }
    }

    std::mutex mail_mu_;
    std::condition_variable mail_wake_;
    bool mail_stop_=false;
    std::exception_ptr mail_fault_;
    std::thread mail_worker_;
    bool mail_authorized(const SyncMail& mail) const {
        check(mail.key.tenant);check(mail.key.name_space);check(mail.key.actor_type);check(mail.key.object_id);
        if(mail.key.actor_type!="Counter") throw std::logic_error("unexpected mail actor");
        if(!principal_mode_) {
            if(!mail.principal.empty()) throw std::logic_error("principal gateway required");
            validate(mail.key);return true;
        }
        if(mail.principal.empty() || !mail_policy_ || mail.operation_id.compare(0,11,"@principal:")!=0 ||
           mail.command.size()<3 || mail.command[1]!=':' || (mail.command[0]!='1' && mail.command[0]!='2'))
            throw std::logic_error("invalid persisted principal mail");
        return authorize_(mail.key) && mail_policy_(mail.principal,mail.key,mail.command[0]-'0');
    }
    std::future<Reply> enqueue_mail(SyncMail mail) {
        // Structural validation only here; a revoked principal is a
        // terminal outcome for its exact head, not a global poller fault.
        check(mail.key.tenant);check(mail.key.name_space);check(mail.key.actor_type);check(mail.key.object_id);
        const auto id=identity(mail.key);
        return submit(id,[this,id,mail=std::move(mail)]{
            const auto epoch=activate(id,mail.key);
            try {
                if(unix_ms()<mail.retry_at_ms || !store_.mail_pending(mail,epoch))
                    return Reply{};
                if(!mail_authorized(mail)) {
                    store_.deny_mail(mail,epoch);return Reply{};
                }
                // A surviving dispatch marker belongs to a previous activation.
                // The controller lock excludes former hosts and cooperating
                // process runners that inherit its open file description.
                // General callbacks must still establish physical retirement.
                if(mail.attempt_epoch!=0) {
                    if(mail.attempt_epoch>=epoch)
                        throw std::logic_error("unresolved current mailbox attempt");
                    (void)store_.fail_mail(mail,epoch,unix_ms());
                    return Reply{};
                }
                if(rate_enabled_) store_.reserve_guest_start(mail.key.tenant,unix_ms());
                SyncMail started=mail;
                try {started=store_.begin_mail(mail,epoch,unix_ms());}
                catch(const PrincipalPolicyChanged&) {store_.deny_mail(mail,epoch);return Reply{};}
                Reply r;
                try {
                    auto invoke=guarded_guest(mail.key,true);
                    auto checked=[&](auto n,auto op,auto d) {
                        if(!mail_authorized(started)) throw PolicyDenied{};
                        auto result=invoke(n,op,d);
                        if(!mail_authorized(started)) throw PolicyDenied{};
                        return result;
                    };
                    r=CounterTurn::run_mail(store_,started,epoch,checked);
                } catch(const AlarmGenerationConflict&) {
                    store_.deny_mail(started,epoch,false);return Reply{};
                } catch(const PrincipalPolicyChanged&) {
                    store_.deny_mail(started,epoch);return Reply{};
                } catch(const PolicyDenied&) {
                    store_.deny_mail(started,epoch);return Reply{};
                } catch(const RetryableGuestFailure&) {
                    if(!mail_authorized(started)) {
                        store_.deny_mail(started,epoch);return Reply{};
                    }
                    // Only after the runner physically stops may this owner
                    // resolve its marker as a classified failure.
                    (void)store_.fail_mail(started,epoch,unix_ms());
                    return Reply{};
                }
                if(!r) throw std::logic_error("marked mailbox turn did not commit");
                if(!mail_authorized(started)) return Reply{};
                if(store_.snapshot(mail.key).epoch!=epoch) throw std::logic_error("stale mail publication epoch");
                return r;
            } catch(const GuestRateExhausted&) {
                // No durable attempt was marked and no guest started.
                throw;
            } catch(...) {retire(id);throw;}
        });
    }
    // At most one outstanding durable mail turn per object and at most
    // worker_count total. Reap ready futures without waiting behind an
    // unrelated slow guest. Stop admitting on unexpected faults, but drain
    // already submitted turns before leaving the supervisor.
    void mail_loop(Clock::duration interval,std::size_t worker_count) noexcept {
        std::map<Key,std::future<Reply>> in_flight;
        std::string last_tenant;
        std::exception_ptr fault;
        auto collect=[&](bool drain) {
            for(auto it=in_flight.begin();it!=in_flight.end();) {
                if(!drain && it->second.wait_for(Clock::duration::zero())!=std::future_status::ready) {
                    ++it;continue;
                }
                try {(void)it->second.get();}
                catch(const std::length_error&) {/* durable backpressure */}
                catch(...) {if(!fault) fault=std::current_exception();}
                it=in_flight.erase(it);
            }
        };
        try {
            for(;;) {
                {
                    std::unique_lock<std::mutex> lock(mail_mu_);
                    if(mail_wake_.wait_for(lock,interval,[&]{return mail_stop_;})) break;
                }
                collect(false);
                if(fault) break;
                if(in_flight.size()>=worker_count) continue;
                for(const auto& mail:store_.fair_pending_mail(256,unix_ms(),last_tenant)) {
                    {
                        std::lock_guard<std::mutex> lock(mail_mu_);
                        if(mail_stop_) break;
                    }
                    if(in_flight.size()>=worker_count) break;
                    const auto id=identity(mail.key);
                    if(in_flight.find(id)!=in_flight.end() || !poller_tenant_available(in_flight,mail.key.tenant)) continue;
                    // Rotate even on queue/activation saturation; do not
                    // let one tenant monopolize subsequent bounded scans.
                    last_tenant=mail.key.tenant;
                    // Allocate tracking before enqueue, so allocation failure
                    // cannot leave an untracked accepted future.
                    auto inserted=in_flight.try_emplace(id);
                    try {inserted.first->second=enqueue_mail(mail);}
                    catch(const std::length_error&) {in_flight.erase(inserted.first);}
                    catch(...) {in_flight.erase(inserted.first);throw;}
                }
            }
        } catch(...) {if(!fault) fault=std::current_exception();}
        // Publish a detected fatal fault before waiting for already accepted
        // turns; supervisor observability must not depend on their duration.
        if(fault) {
            std::lock_guard<std::mutex> lock(mail_mu_);
            mail_fault_=fault;
        }
        collect(true);
        if(fault) {
            std::lock_guard<std::mutex> lock(mail_mu_);
            mail_fault_=fault;
        }
    }

    static Key identity(const SyncKey& k) {
        return {k.tenant,k.name_space,k.actor_type,k.object_id};
    }
    static void check(const std::string& s) {
        if(s.empty() || s.size()>256 || s.find('\0')!=std::string::npos)
            throw std::invalid_argument("invalid identity component");
    }
    void validate(const SyncKey& k) const {
        check(k.tenant);check(k.name_space);check(k.actor_type);check(k.object_id);
        if(k.actor_type!="Counter" || !authorize_(k)) throw std::logic_error("unauthorized actor");
    }
    // mu_ held. Only fully quiescent lanes may be retired.
    void sweep(Clock::time_point now) {
        for(auto it=lanes_.begin();it!=lanes_.end();) {
            auto& l=it->second;
            if(!l.running && l.queue.empty() &&
               (!l.epoch || (idle_timeout_!=Clock::duration::zero() &&
                            now-l.idle_since>=idle_timeout_))) {
                if(l.epoch) --active_;
                it=lanes_.erase(it);
            } else ++it;
        }
    }
    // Called under mu_. Count exact tenant keys; no unbounded secondary
    // tenant registry or counter to leak when idle lanes are swept.
    std::size_t tenant_queued(const std::string& tenant) const {
        std::size_t n=0;
        for(const auto& entry:lanes_) if(std::get<0>(entry.first)==tenant) n+=entry.second.queue.size();
        return n;
    }
    std::size_t tenant_running(const std::string& tenant) const {
        std::size_t n=0;
        for(const auto& entry:lanes_) if(std::get<0>(entry.first)==tenant && entry.second.running) ++n;
        return n;
    }
    bool poller_tenant_available(const std::map<Key,std::future<Reply>>& futures,const std::string& tenant) const {
        std::size_t n=0;
        for(const auto& entry:futures) if(std::get<0>(entry.first)==tenant) ++n;
        return n<tenant_running_limit_;
    }
    auto runnable() {
        const auto start=last_scheduled_ ? lanes_.upper_bound(*last_scheduled_) : lanes_.begin();
        const auto ready=[this](const auto& p){return !p.second.running && !p.second.queue.empty() &&
            tenant_running(std::get<0>(p.first))<tenant_running_limit_;};
        auto it=std::find_if(start,lanes_.end(),ready);
        if(it!=lanes_.end()) return it;
        it=std::find_if(lanes_.begin(),start,ready);
        return it==start ? lanes_.end() : it;
    }
    void loop() {
        for(;;) {
            std::packaged_task<void()> job;
            Key id;
            {
                std::unique_lock<std::mutex> lock(mu_);
                for(;;) {
                    sweep(Clock::now());
                    auto it=runnable();
                    if(it!=lanes_.end()) {
                        id=it->first;
                        last_scheduled_=id;
                        auto& l=it->second;
                        l.running=true;
                        job=std::move(l.queue.front());l.queue.pop_front();--queued_;
                        break;
                    }
                    if(closed_ && queued_==0) return;
                    if(idle_timeout_==Clock::duration::zero()) wake_.wait(lock);
                    else wake_.wait_for(lock,idle_timeout_);
                }
            }
            job();
            {
                std::lock_guard<std::mutex> lock(mu_);
                auto& l=lanes_.at(id);
                l.running=false;l.idle_since=Clock::now();
                sweep(l.idle_since);
            }
            wake_.notify_all();
        }
    }
    template<class F> auto submit(const Key& id,F f) -> std::future<decltype(f())> {
        using R=decltype(f());
        std::packaged_task<R()> inner(std::move(f));
        auto result=inner.get_future();
        {
            std::lock_guard<std::mutex> lock(mu_);
            if(closed_) throw std::logic_error("directory closed");
            if(queued_>=capacity_) throw std::length_error("directory queue full");
            if(tenant_queued(std::get<0>(id))>=tenant_queue_limit_)
                throw std::length_error("tenant queue full");
            sweep(Clock::now());
            auto [it,inserted]=lanes_.try_emplace(id);
            try {
                it->second.queue.emplace_back([job=std::move(inner)]() mutable {job();});
            } catch(...) {
                if(inserted) lanes_.erase(it);
                throw;
            }
            ++queued_;
        }
        wake_.notify_all();
        return result;
    }
    std::int64_t activate(const Key& id,const SyncKey& k) {
        if(guarded_mode_v1_)throw std::logic_error("legacy activation disabled in guarded directory");
        {
            std::lock_guard<std::mutex> lock(mu_);
            auto& l=lanes_.at(id);
            if(l.epoch) return l.epoch;
            if(active_>=active_limit_) throw std::length_error("activation quota exhausted");
            ++active_; // reserve before releasing scheduler lock for I/O
        }
        try {
            const auto epoch=store_.activate_next(k);
            std::lock_guard<std::mutex> lock(mu_);
            lanes_.at(id).epoch=epoch;
            return epoch;
        } catch(...) {
            std::lock_guard<std::mutex> lock(mu_);
            --active_;
            throw;
        }
    }
    bool retire(const Key& id) {
        std::lock_guard<std::mutex> lock(mu_);
        auto& l=lanes_.at(id);
        if(!l.epoch) return false;
        l.epoch=0;--active_;
        return true;
    }
public:
    // Host-only borrowed descriptor; never expose to compiled guest imports.
    static int current_guest_guard_fd() noexcept {return guest_guard_fd_;}
    static bool current_guest_deployment_matches(std::string_view manifest) noexcept {
        return guest_deployment_ && !manifest.empty() && *guest_deployment_==manifest;
    }
    CounterDirectory(const std::string& db, Guest guest, Authorize authorize,
                     std::size_t capacity=128,std::size_t active_limit=128,
                     std::size_t workers=1,
                     Clock::duration idle_timeout=Clock::duration::zero(),
                     Clock::duration alarm_interval=Clock::duration::zero(),
                     Clock::duration mail_interval=Clock::duration::zero(),CounterTenantLimits tenant_limits={})
        : CounterDirectory(db,adapt(std::move(guest)),std::move(authorize),capacity,
                           active_limit,workers,idle_timeout,alarm_interval,mail_interval,"",false,{},false,tenant_limits) {}
    CounterDirectory(const std::string& db, KeyedGuest guest, Authorize authorize,
                     std::size_t capacity=128,std::size_t active_limit=128,
                     std::size_t workers=1,
                     Clock::duration idle_timeout=Clock::duration::zero(),
                     Clock::duration alarm_interval=Clock::duration::zero(),
                     Clock::duration mail_interval=Clock::duration::zero(),
                     std::string deployment_manifest={},bool principal_mode=false,PrincipalPolicy mail_policy={},bool transactional_policy=false,CounterTenantLimits tenant_limits={},bool guarded_mode_v1=false)
        : guarded_mode_v1_(guarded_mode_v1),
          owner_(guarded_mode_v1?nullptr:std::make_unique<ControllerLockV1>(db)),
          store_(owner_?owner_->path():db,directory_limits_v1(active_limit,guarded_mode_v1),guarded_mode_v1),guest_(std::move(guest)),
          deployment_manifest_(std::move(deployment_manifest)),authorize_(std::move(authorize)),
          principal_mode_(principal_mode),transactional_policy_(transactional_policy),mail_policy_(std::move(mail_policy)),
          capacity_(capacity),active_limit_(active_limit),
          tenant_queue_limit_(tenant_limits.queued?std::min(tenant_limits.queued,capacity):capacity),
          tenant_running_limit_(tenant_limits.running?std::min(tenant_limits.running,workers):workers),
          rate_enabled_(tenant_limits.guest_rate.window_ms!=0),idle_timeout_(idle_timeout) {
        if(!guest_ || !authorize_ || !capacity_ || !active_limit_ ||
           !workers || workers>64 || idle_timeout_<Clock::duration::zero() ||
           alarm_interval<Clock::duration::zero() || mail_interval<Clock::duration::zero() ||
           (principal_mode_ && ((alarm_interval!=Clock::duration::zero() && (!transactional_policy_ || !mail_policy_)) || (mail_interval!=Clock::duration::zero() && !mail_policy_))) ||
           (!principal_mode_ && mail_policy_) || (transactional_policy_ && !principal_mode_))
            throw std::invalid_argument("invalid directory configuration");
        if(guarded_mode_v1_ && (workers!=1 || deployment_manifest_.empty() ||
           principal_mode_ || transactional_policy_ || rate_enabled_ ||
           tenant_limits.guest_rate.starts!=0 || alarm_interval!=Clock::duration::zero() ||
           mail_interval!=Clock::duration::zero()))
            throw std::invalid_argument("guarded directory requires single worker, deployment identity and explicit ordinary-mail scheduling");
        // Reject changed or missing deployment before any activation or replay.
        store_.bind_deployment(deployment_manifest_);
        store_.bind_principal_namespace(principal_mode);
        store_.bind_transactional_policy(transactional_policy_);
        store_.bind_guest_rate(tenant_limits.guest_rate);
        workers_.reserve(workers);
        try {
            for(std::size_t i=0;i<workers;++i) workers_.emplace_back([this]{loop();});
            if(alarm_interval!=Clock::duration::zero())
                alarm_worker_=std::thread([this,alarm_interval,workers]{alarm_loop(alarm_interval,workers);});
            if(mail_interval!=Clock::duration::zero())
                mail_worker_=std::thread([this,mail_interval,workers]{mail_loop(mail_interval,workers);});
        } catch(...) {
            {std::lock_guard<std::mutex> lock(alarm_mu_);alarm_stop_=true;}
            alarm_wake_.notify_all();
            if(alarm_worker_.joinable()) alarm_worker_.join();
            {std::lock_guard<std::mutex> lock(mu_);closed_=true;}
            wake_.notify_all();
            for(auto& t:workers_) t.join();
            throw;
        }
    }
    CounterDirectory(const CounterDirectory&)=delete;
    CounterDirectory& operator=(const CounterDirectory&)=delete;
    ~CounterDirectory() {
        {std::lock_guard<std::mutex> lock(supervisor_mu_v1_);supervisor_stop_v1_=true;}
        supervisor_wake_v1_.notify_all();
        if(supervisor_worker_v1_.joinable())supervisor_worker_v1_.join();
        {std::lock_guard<std::mutex> lock(mail_mu_);mail_stop_=true;}
        mail_wake_.notify_all();
        {std::lock_guard<std::mutex> lock(alarm_mu_);alarm_stop_=true;}
        if(mail_worker_.joinable()) mail_worker_.join();
        alarm_wake_.notify_all();
        if(alarm_worker_.joinable()) alarm_worker_.join();
        {std::lock_guard<std::mutex> lock(mu_);closed_=true;}
        wake_.notify_all();
        for(auto& t:workers_) t.join(); // drain accepted work
    }
    // Trusted controller-only scheduling API. All guarded operations use the
    // existing bounded FIFO executor. The caller retains its exact receipt
    // and explicitly drives renewal and pump; no background poller yet.
    std::future<SyncLeaseV1> claim_guarded_v1(SyncKey k,std::string owner,std::int64_t duration) {
        if(!guarded_mode_v1_)throw std::logic_error("guarded directory disabled");
        validate(k);check(owner);const auto id=identity(k);
        return submit(id,[this,k=std::move(k),owner=std::move(owner),duration]{
            validate(k);return store_.claim_leased_v1(k,owner,unix_ms(),duration);
        });
    }
    std::future<SyncLeaseV1> renew_guarded_v1(SyncLeaseV1 receipt,std::int64_t duration) {
        if(!guarded_mode_v1_)throw std::logic_error("guarded directory disabled");
        validate(receipt.key);const auto id=identity(receipt.key);
        return submit(id,[this,receipt=std::move(receipt),duration]{
            validate(receipt.key);return store_.renew_leased_v1(receipt,unix_ms(),duration);
        });
    }
    std::future<SyncAdmission> admit_guarded_v1(SyncLeaseV1 receipt,std::string request,
                                                std::int64_t op,std::int64_t delta) {
        if(!guarded_mode_v1_)throw std::logic_error("guarded directory disabled");
        validate(receipt.key);check(request);
        if(request.compare(0,7,"@alarm:")==0||request.compare(0,11,"@principal:")==0||
           (op!=1&&op!=2)||(op==1&&(delta<=0||delta>CounterTurn::maximum))||(op==2&&delta!=0))
            throw std::invalid_argument("invalid guarded admission");
        const auto id=identity(receipt.key);
        return submit(id,[this,receipt=std::move(receipt),request=std::move(request),op,delta]{
            validate(receipt.key);const SyncLeaseUseV1 use{receipt,unix_ms()};
            auto admitted=store_.admit_mail(receipt.key,receipt.epoch,request,
                    std::to_string(op)+":"+std::to_string(delta),CounterTurn::schema,"",&use);
            validate(receipt.key);return admitted;
        });
    }
    std::future<CounterTurn::GuardedStepV1> pump_guarded_v1(SyncLeaseV1 receipt) {
        if(!guarded_mode_v1_)throw std::logic_error("guarded directory disabled");
        validate(receipt.key);const auto id=identity(receipt.key);
        return submit(id,[this,receipt=std::move(receipt)]{
            validate(receipt.key);
            auto invoke=guarded_guest(receipt.key);
            auto checked=[&](auto n,auto op,auto d){
                validate(receipt.key);auto result=invoke(n,op,d);validate(receipt.key);return result;
            };
            auto r=CounterTurn::pump_guarded_mail_v1(store_,receipt,checked,[]{return unix_ms();});
            validate(receipt.key);return r;
        });
    }
    // Explicit supervisor tick: automatic renewal at the configured margin,
    // followed by at most one mailbox action on the same serialized lane.
    std::future<CounterTurn::GuardedTickV1> tick_guarded_v1(SyncLeaseV1 receipt,
            std::int64_t duration,std::int64_t margin) {
        if(!guarded_mode_v1_)throw std::logic_error("guarded directory disabled");
        validate(receipt.key);const auto id=identity(receipt.key);
        return submit(id,[this,receipt=std::move(receipt),duration,margin]{
            validate(receipt.key);
            auto invoke=guarded_guest(receipt.key);
            auto checked=[&](auto n,auto op,auto d){
                validate(receipt.key);auto r=invoke(n,op,d);validate(receipt.key);return r;
            };
            auto result=CounterTurn::tick_guarded_mail_v1(store_,receipt,duration,margin,
                    checked,[]{return unix_ms();});
            // Trusted supervisor retains the current receipt even when an
            // authorization change makes the operation outcome uncertain.
            try {validate(receipt.key);}
            catch(...) {result.step.reset();result.unresolved=std::current_exception();}
            return result;
        });
    }
    // Trusted host starts one bounded polling service with a common policy.
    // Use keyed supervised admission after registration, not raw lease controls.
    void start_guarded_supervision_v1(SyncLeaseV1 receipt,std::chrono::milliseconds interval,
                                      std::int64_t duration,std::int64_t margin) {
        if(!guarded_mode_v1_)throw std::logic_error("guarded directory disabled");
        validate(receipt.key);
        if(duration<=0||duration>60000||margin<=0||margin>=duration||
           interval.count()<=0||interval.count()>1000||interval.count()>=margin)
            throw std::invalid_argument("invalid supervisor interval or renewal policy");
        std::lock_guard<std::mutex> lock(supervisor_mu_v1_);
        if(supervisor_worker_v1_.joinable()||!supervised_v1_.empty()||supervisor_stop_v1_)
            throw std::logic_error("guarded supervisor already registered or stopped");
        const auto id=identity(receipt.key);
        (void)store_.pending_leased_mail_v1(SyncLeaseUseV1{receipt,unix_ms()});
        supervised_v1_.emplace(id,SupervisedActorV1{std::move(receipt),nullptr});
        try {
            supervisor_worker_v1_=std::thread([this,interval,duration,margin]{
                supervisor_loop_v1(interval,duration,margin);
            });
        } catch(...) {supervised_v1_.clear();throw;}
    }
    void register_guarded_supervision_v1(SyncLeaseV1 receipt) {
        if(!guarded_mode_v1_)throw std::logic_error("guarded directory disabled");
        validate(receipt.key);
        const auto id=identity(receipt.key);
        std::unique_lock<std::mutex> lock(supervisor_mu_v1_);
        wait_supervisor_quiescent_v1(lock);
        if(!supervisor_worker_v1_.joinable()||supervisor_stop_v1_)
            throw std::logic_error("guarded supervisor unavailable");
        if(supervised_v1_.count(id))throw std::logic_error("actor already supervised");
        if(supervised_v1_.size()>=std::min<std::size_t>(active_limit_,64))
            throw std::length_error("guarded supervisor registry full");
        // Check the exact current lease before accepting a registry slot.
        (void)store_.pending_leased_mail_v1(SyncLeaseUseV1{receipt,unix_ms()});
        supervised_v1_.emplace(id,SupervisedActorV1{std::move(receipt),nullptr});
    }
    // Stop polling a healthy actor and hand its exact current receipt back
    // to the trusted caller. The poller and supervised ingress hold the
    // same mutex through accepted work, so this is a quiescent registry
    // transition. It is not lease release, process retirement or deletion.
    SyncLeaseV1 unregister_guarded_supervision_v1(const SyncKey& key) {
        if(!guarded_mode_v1_)throw std::logic_error("guarded directory disabled");
        validate(key);
        std::unique_lock<std::mutex> lock(supervisor_mu_v1_);
        wait_supervisor_quiescent_v1(lock);
        auto it=supervised_v1_.find(identity(key));
        if(supervisor_stop_v1_||it==supervised_v1_.end())
            throw std::logic_error("actor not supervised");
        if(it->second.fault)
            throw std::logic_error("faulted actor requires retirement reconciliation");
        validate(it->second.receipt.key);
        (void)store_.pending_leased_mail_v1(SyncLeaseUseV1{it->second.receipt,unix_ms()});
        auto receipt=it->second.receipt;
        supervised_v1_.erase(it);
        return receipt;
    }
private:
    SyncAdmission supervised_admit_locked_v1(SupervisedActorV1& actor,std::string request,
                                             std::int64_t op,std::int64_t delta) {
        if(supervisor_stop_v1_||actor.fault)throw std::logic_error("guarded supervisor unavailable");
        return admit_guarded_v1(actor.receipt,std::move(request),op,delta).get();
    }
public:
    SyncAdmission supervised_admit_v1(const SyncKey& key,std::string request,std::int64_t op,std::int64_t delta) {
        validate(key);
        std::unique_lock<std::mutex> lock(supervisor_mu_v1_);
        wait_supervisor_quiescent_v1(lock);
        auto it=supervised_v1_.find(identity(key));
        if(it==supervised_v1_.end())throw std::logic_error("actor not supervised");
        return supervised_admit_locked_v1(it->second,std::move(request),op,delta);
    }
    // Legacy one-actor convenience API is deliberately ambiguous with >1.
    SyncAdmission supervised_admit_v1(std::string request,std::int64_t op,std::int64_t delta) {
        std::unique_lock<std::mutex> lock(supervisor_mu_v1_);
        wait_supervisor_quiescent_v1(lock);
        if(supervised_v1_.size()!=1)throw std::logic_error("single supervised actor required");
        return supervised_admit_locked_v1(supervised_v1_.begin()->second,std::move(request),op,delta);
    }
    std::exception_ptr guarded_supervisor_fault_v1(const SyncKey& key) {
        validate(key);
        std::lock_guard<std::mutex> lock(supervisor_mu_v1_);
        auto it=supervised_v1_.find(identity(key));
        if(it==supervised_v1_.end())throw std::logic_error("actor not supervised");
        return it->second.fault;
    }
    std::exception_ptr guarded_supervisor_fault_v1() {
        std::lock_guard<std::mutex> lock(supervisor_mu_v1_);
        if(supervised_v1_.size()!=1)throw std::logic_error("single supervised actor required");
        return supervised_v1_.begin()->second.fault;
    }
    std::future<Reply> send(SyncKey k,std::string request,std::int64_t op,std::int64_t delta) {
        if(request.compare(0,11,"@principal:")==0)
            throw std::invalid_argument("reserved principal request identity");
        return send_authorized(std::move(k),std::move(request),op,delta,[]{});
    }
    // Trusted host only; not a guest-proposed effect or principal grant.
    std::future<Reply> send_with_alarm(SyncKey k,std::string request,std::int64_t op,
                                       std::int64_t delta,SyncAlarmChange change) {
        if(principal_mode_ || request.compare(0,11,"@principal:")==0)
            throw std::logic_error("principal alarm authority not implemented");
        return send_authorized(std::move(k),std::move(request),op,delta,[]{},change);
    }
    // Trusted ingress only. The callback is bound to an authenticated
    // principal, exact object and operation by the gateway; it is never
    // guest code. Recheck on admission, worker entry, after guest execution
    // and before handing a receipt to the host. A policy change racing a
    // commit cannot undo it; this is not transactional revocation.
    std::future<Reply> send_authorized(SyncKey k,std::string request,std::int64_t op,
                                      std::int64_t delta,std::function<void()> authorize_request,
                                      std::optional<SyncAlarmChange> change=std::nullopt) {
        if(transactional_policy_) throw std::logic_error("strict policy requires durable admission");
        if(change && (principal_mode_ || change->expected_generation<0 || (change->due_ms && *change->due_ms<0)))
            throw std::invalid_argument("invalid or unauthorized alarm change");
        if(!authorize_request) throw std::invalid_argument("missing request authorization");
        validate(k);check(request);
        if(request.compare(0,7,"@alarm:")==0) throw std::invalid_argument("reserved alarm operation identity");
        if((op!=1 && op!=2) || (op==1 && (delta<=0 || delta>CounterTurn::maximum)) ||
           (op==2 && delta!=0)) throw std::invalid_argument("invalid command");
        authorize_request();
        const auto id=identity(k);
        return submit(id,[this,id,k=std::move(k),request=std::move(request),op,delta,
                          authorize_request=std::move(authorize_request),change]{
            validate(k);authorize_request();
            const auto epoch=activate(id,k);
            try {
                auto invoke=guarded_guest(k);
                auto checked=[&](auto n,auto operation,auto d){
                    authorize_request();
                    auto result=invoke(n,operation,d);
                    authorize_request();
                    return result;
                };
                auto r=CounterTurn::run(store_,k,epoch,request,op,delta,checked,false,nullptr,change?&*change:nullptr);
                validate(k);authorize_request();
                if(store_.snapshot(k).epoch!=epoch) throw std::logic_error("stale publication epoch");
                return r;
            } catch(const GuestRateExhausted&) {
                // No durable attempt was marked and no guest started.
                throw;
            } catch(...) {retire(id);throw;}
        });
    }
    // An ACK from this separate API is a persisted admission, not completion.
    // Retry the exact identity/command to retrieve a pending sequence or
    // completed receipt. Ordinary send() remains a transient request path.
    std::future<SyncAdmission> admit(SyncKey k,std::string request,std::int64_t op,std::int64_t delta) {
        if(principal_mode_) throw std::logic_error("principal admission required");
        return admit_bound(std::move(k),std::move(request),op,delta,"",[]{});
    }
    // Trusted gateway supplies the authenticated principal and a live
    // capability check. The durable policy is separate from capability TTL.
    // Trusted operator-mediated ingress. The callback must check both
    // authenticated principal admission and exact operator alarm authority.
    // Ordinary gateway capabilities do not expose this path.
    std::future<SyncAdmission> admit_with_alarm(SyncKey k,std::string request,std::int64_t delta,
            std::string principal,SyncMailAlarm effect,std::function<void()> authorize_operator_and_principal) {
        return admit_bound(std::move(k),std::move(request),1,delta,std::move(principal),
                           std::move(authorize_operator_and_principal),std::move(effect));
    }
    std::future<SyncAdmission> admit_bound(SyncKey k,std::string request,std::int64_t op,std::int64_t delta,
                                            std::string principal,std::function<void()> authorize_request,
                                            std::optional<SyncMailAlarm> effect=std::nullopt) {
        validate(k);check(request);
        if(effect && (!transactional_policy_ || principal.empty() || op!=1))
            throw std::logic_error("strict operator alarm admission required");
        if(!authorize_request || principal_mode_!=!principal.empty() ||
           (!principal.empty() && (!mail_policy_ || request.compare(0,11,"@principal:")!=0)))
            throw std::logic_error("invalid principal admission");
        if(!principal.empty()) check(principal);
        if(request.compare(0,7,"@alarm:")==0 || (principal.empty() && request.compare(0,11,"@principal:")==0) || (op!=1 && op!=2) ||
           (op==1 && (delta<=0 || delta>CounterTurn::maximum)) || (op==2 && delta!=0))
            throw std::invalid_argument("invalid mailbox command");
        const auto command=effect?SqliteActorSync::encode_mail_alarm(delta,*effect):std::to_string(op)+":"+std::to_string(delta);
        auto check_policy=[this,&principal,&k,op] {
            if(!principal.empty() && !mail_policy_(principal,k,op)) throw std::logic_error("principal policy denied");
        };
        authorize_request();check_policy();
        const auto id=identity(k);
        return submit(id,[this,id,k=std::move(k),request=std::move(request),op,
                          principal=std::move(principal),authorize_request=std::move(authorize_request),command]{
            auto authorized=[&]{
                validate(k);authorize_request();
                if(!principal.empty() && !mail_policy_(principal,k,op)) throw std::logic_error("principal policy denied");
            };
            authorized();
            const auto epoch=activate(id,k);
            try {
                auto r=store_.admit_mail(k,epoch,request,command,CounterTurn::schema,principal);
                authorized();
                if(store_.snapshot(k).epoch!=epoch) throw std::logic_error("stale admission epoch");
                return r;
            } catch(...) {retire(id);throw;}
        });
    }
    std::exception_ptr mail_fault() {
        std::lock_guard<std::mutex> lock(mail_mu_);
        return mail_fault_;
    }
    // Trusted controls join the same FIFO as normal requests. A generation
    // CAS rejects stale retries, including retries following a lost reply.
    // Trusted operator only, not an ordinary principal capability.
    // The callback must authenticate and authorize the operator for this
    // exact object, principal and scheduling action.
    std::future<std::int64_t> schedule_principal_alarm(SyncKey k,std::int64_t generation,std::int64_t due,
             std::string principal,std::string operator_id,std::function<void()> authorize_operator) {
        if(!transactional_policy_ || !mail_policy_ || !authorize_operator)
            throw std::logic_error("strict operator alarm authority required");
        validate(k);check(principal);check(operator_id);
        if(generation<0 || due<0) throw std::invalid_argument("invalid alarm schedule");
        authorize_operator();
        if(!mail_policy_(principal,k,1)) throw PrincipalPolicyChanged();
        const auto id=identity(k);
        return submit(id,[this,id,k=std::move(k),generation,due,principal=std::move(principal),
                          operator_id=std::move(operator_id),authorize_operator=std::move(authorize_operator)]{
            auto check_authority=[&]{
                validate(k);authorize_operator();
                if(!mail_policy_(principal,k,1)) throw PrincipalPolicyChanged();
            };
            check_authority();
            const auto epoch=activate(id,k);
            try {
                const auto next=store_.set_principal_alarm(k,epoch,generation,due,principal,operator_id);
                check_authority();
                if(store_.snapshot(k).epoch!=epoch) throw std::logic_error("stale alarm admission epoch");
                return next;
            } catch(...) {retire(id);throw;}
        });
    }
    std::future<std::int64_t> set_alarm(SyncKey k,std::int64_t expected_generation,
                                        std::optional<std::int64_t> due_ms) {
        validate(k);
        if(expected_generation<0 || (due_ms && *due_ms<0)) throw std::invalid_argument("invalid alarm control");
        const auto id=identity(k);
        return submit(id,[this,id,k=std::move(k),expected_generation,due_ms]{
            validate(k);
            const auto epoch=activate(id,k);
            try {
                auto g=store_.set_alarm(k,epoch,expected_generation,due_ms);
                validate(k);
                if(store_.snapshot(k).epoch!=epoch) throw std::logic_error("stale alarm publication epoch");
                return g;
            } catch(...) {retire(id);throw;}
        });
    }
    std::future<std::int64_t> alarm_generation(SyncKey k) {
        validate(k);
        const auto id=identity(k);
        return submit(id,[this,id,k=std::move(k)]{
            validate(k);return store_.alarm_generation(k,activate(id,k));
        });
    }
    // Diagnostic for trusted supervisor; empty means no terminal fault seen.
    std::exception_ptr alarm_fault() {
        std::lock_guard<std::mutex> lock(alarm_mu_);
        return alarm_fault_;
    }
    // Trusted, authorized diagnostic only. Does not reserve a turn or
    // grant an ownership capability; the value may change immediately.
    bool is_active(const SyncKey& k) {
        validate(k);
        std::lock_guard<std::mutex> lock(mu_);
        sweep(Clock::now());
        const auto it=lanes_.find(identity(k));
        return it!=lanes_.end() && it->second.epoch!=0;
    }
    std::future<bool> passivate(SyncKey k) {
        validate(k);
        const auto id=identity(k);
        return submit(id,[this,id,k=std::move(k)]{validate(k);return retire(id);});
    }
};
} // namespace ores::durable
