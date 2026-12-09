// Bounded abstract authority model; not a refinement proof of SQLite or the scheduler.
use std::collections::{HashSet, VecDeque};
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
struct Receipt { owner: u8, epoch: u8, deadline: u8 }
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
struct State { current: Option<Receipt>, epoch: u8, high: u8, revision: u8 }
#[derive(Clone, Copy, Debug)]
enum Action { Claim(u8), Renew(Receipt), Publish(Receipt), LegacyPublish, Restart }
fn step(mut s: State, a: Action, now: u8) -> (State, bool) {
    if now < s.high { return (s, false); }
    s.high = now;
    match a {
        Action::Claim(owner) if s.current.map_or(true, |r| r.deadline <= now) && s.epoch < 3 => {
            s.epoch += 1;
            s.current = Some(Receipt { owner, epoch: s.epoch, deadline: now + 2 });
            (s, true)
        }
        Action::Renew(r) if s.current == Some(r) && now < r.deadline && now + 2 >= r.deadline => {
            s.current = Some(Receipt { deadline: now + 2, ..r }); (s, true)
        }
        Action::Publish(r) if s.current == Some(r) && now < r.deadline && s.revision < 3 => {
            s.revision += 1; (s, true)
        }
        Action::Restart => (s, true),
        _ => (s, false),
    }
}
fn main() {
    let init = State { current: None, epoch: 0, high: 0, revision: 0 };
    let mut queue = VecDeque::from([init]);
    let mut seen = HashSet::from([init]);
    let mut edges: u64 = 0;
    while let Some(s) = queue.pop_front() {
        let mut actions = vec![Action::Claim(1), Action::Claim(2), Action::LegacyPublish, Action::Restart];
        for owner in 1..=2 { for epoch in 1..=3 { for deadline in 1..=6 {
            let r = Receipt { owner, epoch, deadline };
            actions.push(Action::Renew(r));
            actions.push(Action::Publish(r));
        }}}
        for now in 0..=4 { for &action in &actions {
            let (n, accepted) = step(s, action, now);
            edges += 1;
            assert!(n.epoch >= s.epoch && n.high >= s.high && n.revision >= s.revision);
            if now < s.high { assert!(!accepted); assert_eq!(n,s); }
            if !accepted { assert_eq!(n.current,s.current); assert_eq!(n.epoch,s.epoch); assert_eq!(n.revision,s.revision); }
            if n.revision > s.revision {
                match action {
                    Action::Publish(r) => { assert_eq!(s.current,Some(r)); assert!(now < r.deadline && now >= s.high); }
                    _ => panic!("publication outside receipt guard"),
                }
            }
            if let Action::Claim(_) = action { if accepted {
                assert!(s.current.map_or(true, |r| r.deadline <= now));
                assert_eq!(n.epoch,s.epoch+1);
            }}
            if let Action::LegacyPublish = action { assert!(!accepted); }
            if let Some(r) = n.current { assert_eq!(r.epoch,n.epoch); }
            if seen.insert(n) { queue.push_back(n); }
        }}
    }
    // Deliberately weakened predicates demonstrate distinguishable controls.
    let (a, ok) = step(init, Action::Claim(1), 0); assert!(ok);
    let old = a.current.unwrap();
    let (b, ok) = step(a, Action::Renew(old), 1); assert!(ok);
    assert!(!step(b,Action::Publish(old),1).1);
    assert!(b.current.unwrap().epoch == old.epoch); // epoch-only mutant would accept
    let (c, ok) = step(b,Action::Claim(2),3); assert!(ok);
    assert!(!step(c,Action::Publish(old),3).1);
    assert!(old.owner != c.current.unwrap().owner);
    assert!(!step(b,Action::LegacyPublish,1).1); // legacy bypass mutant would accept
    println!("PASS bounded managed-actor authority: {} states, {} edges; 3 negative witnesses",seen.len(),edges);
    // Independently enumerate the proposed ordinary mailbox publication guard.
    // A persisted attempt is not an ownership grant, and no previous-epoch
    // attempt is eligible for implicit recovery. This is a predicate model,
    // not a proof of physical worker termination or the SQLite implementation.
    let mut mail_cases = 0u64;
    let mut witnesses = [0u64; 4];
    for epoch in 1..=3u8 { for owner in 1..=2u8 { for deadline in 1..=6u8 {
        let stored = Receipt { owner, epoch, deadline };
        for now in 0..=6u8 { for supplied_owner in 1..=2u8 {
            for supplied_epoch in 1..=3u8 { for supplied_deadline in 1..=6u8 {
                let supplied = Receipt { owner: supplied_owner, epoch: supplied_epoch, deadline: supplied_deadline };
                for attempt in 0..=3u8 { for fifo in [false,true] {
                    let exact = stored == supplied && now < deadline;
                    let admitted = exact && attempt == epoch && fifo;
                    let mutants = [
                        supplied.epoch == epoch && now < deadline && attempt == epoch && fifo,
                        stored == supplied && attempt == epoch && fifo,
                        exact && attempt != 0 && fifo,
                        exact && attempt == epoch,
                    ];
                    if admitted {
                        assert_eq!(supplied,stored); assert!(now < deadline);
                        assert_eq!(attempt,epoch); assert!(fifo);
                    }
                    for (i,m) in mutants.iter().enumerate() { if *m && !admitted { witnesses[i]+=1; } }
                    mail_cases+=1;
                }}
            }}
        }}
    }}}
    assert!(witnesses.iter().all(|n| *n>0));
    println!("PASS bounded mailbox publication: {} cases; 4 weakened guards distinguished; witnesses {:?}",mail_cases,witnesses);
    // A shared open-file-description lock remains held while either the
    // controller or its cooperating worker holds a descriptor. Model only
    // the retirement prerequisite, not POSIX or implementation refinement.
    #[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
    struct Guard { controller: bool, worker: bool, epoch: u8, attempt: u8 }
    let initial = Guard { controller:false,worker:false,epoch:0,attempt:0 };
    let mut states = HashSet::from([initial]);
    let mut todo = VecDeque::from([initial]);
    let mut transitions = 0u64;
    let mut witnesses = [0u64;2];
    while let Some(s) = todo.pop_front() {
        for action in 0..6 {
            let mut n = s;
            match action {
                // New controller acquisition, independent of time.
                0 if !s.controller && !s.worker => n.controller=true,
                // Logical lease acquisition after modeled expiration.
                1 if s.epoch<3 => n.epoch+=1,
                // One cooperative worker holds its own guard descriptor.
                2 if s.controller && !s.worker && s.epoch>0 && s.attempt==0 => {
                    n.worker=true;n.attempt=s.epoch;
                }
                3 if s.controller => n.controller=false,
                4 if s.worker => n.worker=false,
                // Proposed guarded recovery only; not implemented in SQL.
                5 if s.controller && !s.worker && s.attempt>0 && s.attempt<s.epoch => n.attempt=0,
                _ => {}
            }
            if action==0 && !s.controller && n.controller { assert!(!s.worker); }
            if action==1 { assert_eq!(n.worker,s.worker);assert_eq!(n.attempt,s.attempt); }
            if action==5 && n.attempt!=s.attempt {
                assert!(s.controller && !s.worker && s.attempt>0 && s.attempt<s.epoch);
            }
            if action==0 && !s.controller && s.worker { witnesses[0]+=1; }
            if action==5 && s.worker && s.attempt>0 && s.attempt<s.epoch { witnesses[1]+=1; }
            transitions+=1;
            if states.insert(n) { todo.push_back(n); }
        }
    }
    assert!(witnesses.iter().all(|n|*n>0));
    println!("PASS bounded cooperative retirement: {} states, {} transitions; 2 weakened guards distinguished; witnesses {:?}",states.len(),transitions,witnesses);
    // Proposed implementation guard is based on a durable generation
    // assigned at exclusive local lock acquisition, rather than a PID.
    // Enumerate exact-attempt recovery preconditions independently.
    let mut recovery_cases=0u64;
    let mut recovery_mutants=[0u64;5];
    for epoch in 1..=3u8 { for prior in 0..=3u8 {
        for generation in 1..=3u8 { for origin in 0..=3u8 {
            for guarded in [false,true] { for current in [false,true] {
                for fifo in [false,true] {
                    let old_epoch=prior>0 && prior<epoch;
                    let old_generation=origin>0 && origin<generation;
                    let permitted=guarded && current && fifo && old_epoch && old_generation;
                    let weakened=[
                        current && fifo && old_epoch && old_generation,
                        guarded && fifo && old_epoch && old_generation,
                        guarded && current && old_epoch && old_generation,
                        guarded && current && fifo && old_generation,
                        guarded && current && fifo && old_epoch,
                    ];
                    if permitted {
                        assert!(guarded && current && fifo);
                        assert!(prior<epoch && origin<generation);
                        assert!(prior>0 && origin>0);
                    }
                    for (i,m) in weakened.iter().enumerate() {
                        if *m && !permitted { recovery_mutants[i]+=1; }
                    }
                    recovery_cases+=1;
                }
            }}
        }}
    }}
    assert!(recovery_mutants.iter().all(|n|*n>0));
    println!("PASS bounded generation-bound recovery: {} cases; 5 weakened guards distinguished; witnesses {:?}",recovery_cases,recovery_mutants);
    // Trusted-clock sampling is required both before and after guest entry.
    let mut turn_cases=0u64;
    let mut stale_clock_witnesses=0u64;
    for deadline in 1..=6u8 { for before in 0..=6u8 {
        for after in before..=6u8 { for exact in [false,true] {
            let dispatch=exact && before<deadline;
            let publish=dispatch && after<deadline;
            if publish { assert!(exact && before<=after && after<deadline); }
            if dispatch && !publish { stale_clock_witnesses+=1; }
            turn_cases+=1;
        }}
    }}
    assert!(stale_clock_witnesses>0);
    println!("PASS bounded guarded turn timing: {} cases; stale-clock mutant witnesses {}",turn_cases,stale_clock_witnesses);
    // A pump either recovers, dispatches, or waits, never both recovers
    // and dispatches. Two FIFO entries, bounded retry count and clock.
    #[derive(Clone,Copy,Debug,Eq,PartialEq,Hash)]
    struct Pump { head:u8, attempt:u8, epoch:u8, failures:u8, due:u8, now:u8 }
    let initial=Pump{head:0,attempt:0,epoch:1,failures:0,due:0,now:0};
    let mut seen=HashSet::from([initial]);let mut todo=VecDeque::from([initial]);
    let mut edges=0u64;let mut blocked=0u64;
    while let Some(s)=todo.pop_front() {
        for action in 0..4 {
            let mut n=s;let mut launch=false;let mut recovery=false;
            match action {
                0 if s.now<5 => n.now+=1,
                1 if s.epoch<3 => n.epoch+=1,
                2 if s.head<2 && s.now>=s.due && s.attempt>0 && s.attempt<s.epoch => {
                    recovery=true;n.attempt=0;n.failures+=1;
                    if n.failures==3 {n.head+=1;n.failures=0;n.due=0;}
                    else {n.due=s.now+1;}
                }
                2 if s.head<2 && s.now>=s.due && s.attempt==0 => {
                    launch=true;n.attempt=s.epoch;
                }
                3 if s.head<2 && s.attempt==s.epoch => {
                    n.head+=1;n.attempt=0;n.failures=0;n.due=0;
                }
                _ => {}
            }
            assert!(!(launch&&recovery));
            assert!(n.head>=s.head&&n.head<=2);
            if launch {assert_eq!(s.attempt,0);assert!(s.now>=s.due);}
            if recovery {assert!(s.attempt>0&&s.attempt<s.epoch);assert_eq!(n.attempt,0);}
            if action==2 && s.head<2 && s.now<s.due {assert_eq!(n,s);blocked+=1;}
            edges+=1;if seen.insert(n){todo.push_back(n);}
        }
    }
    assert!(blocked>0);
    println!("PASS bounded guarded pump abstraction: {} states, {} transitions, {} delayed-dispatch witnesses",seen.len(),edges,blocked);
    // Model the scheduler's FIFO control ordering, independently of storage.
    // Enqueue two operations; a renewal replaces the deadline receipt.
    // An old receipt must not launch a guest after that renewal executes.
    #[derive(Clone,Copy,Debug,Eq,PartialEq)]
    enum Job { Renew, PumpOld, PumpNew }
    let jobs=[Job::Renew,Job::PumpOld,Job::PumpNew];
    let mut orders=0u64;let mut stale=0u64;let mut reorder_witnesses=0u64;
    for a in jobs { for b in jobs { for c in jobs {
        let queue=[a,b,c];
        let mut current=1u8;let mut launches=0u8;
        for job in queue {
            match job {
                Job::Renew => current=2,
                Job::PumpOld if current==1 => launches+=1,
                Job::PumpNew if current==2 => launches+=1,
                Job::PumpOld | Job::PumpNew => stale+=1,
            }
        }
        let expected=queue.iter().enumerate().filter(|(i,job)|{
            let renewed=queue[..*i].contains(&Job::Renew);
            matches!(job,Job::PumpOld)&&!renewed || matches!(job,Job::PumpNew)&&renewed
        }).count();
        assert_eq!(usize::from(launches),expected);
        // A scheduler that always prioritizes renewals over earlier jobs
        // may admit a different set of requests than strict FIFO.
        let wrong=if queue.contains(&Job::Renew) {
            queue.iter().filter(|j|**j==Job::PumpNew).count()
        } else {queue.iter().filter(|j|**j==Job::PumpOld).count()};
        if wrong!=expected {reorder_witnesses+=1;}
        orders+=1;
    }}}
    assert!(stale>0&&reorder_witnesses>0);
    println!("PASS bounded guarded directory ordering: {} queues, {} stale receipts, {} renewal-reorder witnesses",orders,stale,reorder_witnesses);
    // Finite oracle for the supervisor tick. A successful renewal remains
    // authoritative even if subsequent dispatch has an unknown outcome.
    // Abstract arithmetic only; storage and trusted clock are assumptions.
    let mut ticks=0u64;
    let mut lost_receipt_witnesses=0u64;
    let mut expired_renewal_witnesses=0u64;
    for deadline in 1..=6u8 { for now in 0..=6u8 {
        for duration in 1..=6u8 { for margin in 0..duration {
            for exact in [false,true] { for fault in [false,true] {
                let valid=exact && now<deadline;
                let renew=valid && deadline-now<=margin;
                let returned=if renew {now+duration}else{deadline};
                if renew {assert!(returned>deadline);}
                let settled=valid && !fault;
                if !valid {assert!(!renew && !settled);}
                if fault {assert!(!settled);}
                if renew && fault && returned!=deadline {lost_receipt_witnesses+=1;}
                if exact && now>=deadline {expired_renewal_witnesses+=1;}
                ticks+=1;
            }}
        }}
    }}
    assert!(lost_receipt_witnesses>0 && expired_renewal_witnesses>0);
    println!("PASS bounded supervisor tick: {} cases; lost-receipt witnesses {}, expired-renewal witnesses {}",ticks,lost_receipt_witnesses,expired_renewal_witnesses);
    // Lifecycle abstraction for one explicitly registered supervisor.
    // In-flight tick completion is permitted during shutdown; no new
    // tick may start after stop or an unresolved outcome.
    #[derive(Clone,Copy,Debug,Eq,PartialEq,Hash)]
    struct Poll { registered:bool, running:bool, stopped:bool, fault:bool }
    let init=Poll{registered:false,running:false,stopped:false,fault:false};
    let mut seen=HashSet::from([init]);let mut todo=VecDeque::from([init]);
    let mut edges=0u64;let mut witnesses=[0u64;3];
    while let Some(s)=todo.pop_front() {
        for action in 0..5 {
            let mut n=s;
            match action {
                0 if !s.registered&&!s.stopped => n.registered=true,
                1 if s.registered&&!s.running&&!s.stopped&&!s.fault => n.running=true,
                2 if s.running => n.running=false,
                3 if s.running => {n.running=false;n.fault=true;},
                4 => n.stopped=true,
                _ => {}
            }
            if action==1 && !s.running && n.running {
                assert!(s.registered&&!s.stopped&&!s.fault);
            }
            assert!(!s.fault||n.fault);assert!(!s.stopped||n.stopped);
            if action==1 && s.registered && !s.running && s.fault && !s.stopped {witnesses[0]+=1;}
            if action==1 && s.registered && !s.running && s.stopped && !s.fault {witnesses[1]+=1;}
            if action==1 && s.running && !s.stopped && !s.fault {witnesses[2]+=1;}
            edges+=1;if seen.insert(n){todo.push_back(n);}
        }
    }
    assert!(witnesses.iter().all(|n|*n>0));
    println!("PASS bounded supervisor lifecycle: {} states, {} transitions; 3 weakened guard witnesses {:?}",seen.len(),edges,witnesses);
    // Three registered actor slots, a rotating cursor, and a single global
    // outstanding synchronous tick. Fault masks never shrink in this model.
    #[derive(Clone,Copy,Debug,Eq,PartialEq,Hash)]
    struct MultiPoll { cursor:u8, fault:u8, running:Option<u8>, stop:bool }
    let init=MultiPoll{cursor:0,fault:0,running:None,stop:false};
    let mut seen=HashSet::from([init]);let mut todo=VecDeque::from([init]);
    let mut edges=0u64;let mut isolated=0u64;
    while let Some(s)=todo.pop_front(){
        for action in 0..4 {
            let mut n=s;
            match action {
                0 if !s.stop&&s.running.is_none()=> {
                    n.cursor=(s.cursor+1)%3;
                    if s.fault&(1<<s.cursor)==0 {n.running=Some(s.cursor);}
                }
                1 if s.running.is_some()=>n.running=None,
                2 if s.running.is_some()=>{n.fault|=1<<s.running.unwrap();n.running=None;},
                3=>n.stop=true,
                _=>{}
            }
            assert_eq!(s.fault&n.fault,s.fault);
            if action==0 && s.running.is_none() && !s.stop {
                assert_eq!(n.cursor,(s.cursor+1)%3);
                if let Some(i)=n.running {
                    assert_eq!(i,s.cursor);assert_eq!(s.fault&(1<<i),0);
                    if s.fault!=0 {isolated+=1;}
                }
            }
            if action==2 && s.running.is_some() {
                assert_eq!(n.fault,s.fault|(1<<s.running.unwrap()));
            }
            if s.stop {assert!(n.stop);if s.running.is_none(){assert!(n.running.is_none());}}
            edges+=1;if seen.insert(n){todo.push_back(n);}
        }
    }
    assert!(isolated>0);
    println!("PASS bounded multi-actor supervision: {} states, {} transitions; {} healthy-after-peer-fault witnesses",seen.len(),edges,isolated);
    // Abstract pre-dispatch maintenance: every eligible due receipt must
    // be extended before any one selected guest can consume time.
    let mut sweeps=0u64;
    let mut cursor_only_witnesses=0u64;
    for a in 1..=4u8 { for b in 1..=4u8 { for c in 1..=4u8 {
        for now in 0..=4u8 { for faults in 0..8u8 { for selected in 0..3usize {
            let before=[a,b,c];let mut after=before;let mut next_faults=faults;
            for i in 0..3 {
                if faults&(1<<i)!=0 {continue;}
                if before[i]<=now {next_faults|=1<<i;}
                else if before[i]-now<=2 {after[i]=now+4;}
            }
            for i in 0..3 {
                if faults&(1<<i)!=0 {assert_eq!(after[i],before[i]);}
                else if before[i]<=now {
                    assert_ne!(next_faults&(1<<i),0);assert_eq!(after[i],before[i]);
                } else if before[i]-now<=2 {
                    assert!(after[i]>before[i]);assert_eq!(next_faults&(1<<i),0);
                    if i!=selected {cursor_only_witnesses+=1;}
                } else {assert_eq!(after[i],before[i]);}
            }
            assert_eq!(next_faults&faults,faults);sweeps+=1;
        }}}
    }}}
    assert!(cursor_only_witnesses>0);
    println!("PASS bounded pre-dispatch maintenance: {} cases; {} cursor-only missed-renewal witnesses",sweeps,cursor_only_witnesses);
    // Registry membership and durable attempt state are distinct. Removal
    // transfers a healthy receipt, not a physical retirement proof.
    #[derive(Clone,Copy,Debug,Eq,PartialEq,Hash)]
    struct Registry { registered:bool, fault:bool, attempt:bool, service:bool, running:bool }
    let init=Registry{registered:false,fault:false,attempt:false,service:false,running:false};
    let mut seen=HashSet::from([init]);let mut todo=VecDeque::from([init]);
    let mut edges=0u64;let mut denied_removal=0u64;let mut denied_restart=0u64;
    while let Some(s)=todo.pop_front() {
        for action in 0..6 {
            let mut n=s;
            match action {
                0 if !s.service => {n.service=true;n.registered=true;},
                1 if s.service && !s.registered => n.registered=true,
                2 if s.registered && !s.fault && !s.running => n.registered=false,
                3 if s.registered && !s.fault && !s.running => {n.running=true;n.attempt=true;},
                4 if s.running => {n.running=false;n.attempt=false;},
                5 if s.running => {n.running=false;n.fault=true;},
                _=>{}
            }
            assert!(!s.service||n.service);
            assert!(!n.running||n.registered);
            assert!(!s.fault||n.fault);
            if action==2 {
                assert_eq!(s.attempt,n.attempt);
                if s.registered&&(s.running||s.fault) {
                    assert_eq!(n,s);denied_removal+=1;
                }
            }
            if action==0&&s.service&&!s.registered {assert_eq!(n,s);denied_restart+=1;}
            edges+=1;if seen.insert(n){todo.push_back(n);}
        }
    }
    assert!(denied_removal>0&&denied_restart>0);
    println!("PASS bounded supervisor membership: {} states, {} transitions; {} denied removals, {} duplicate-start witnesses",seen.len(),edges,denied_removal,denied_restart);
    // Peer maintenance abstraction: one outstanding tick owns its receipt.
    // Independently enumerate deadlines, fault masks, and that ownership.
    let mut peer_cases=0u64;let mut missed_peer=0u64;let mut replaced_inflight=0u64;
    for a in 1..=4u8 { for b in 1..=4u8 { for c in 1..=4u8 {
        for now in 0..=4u8 { for fault in 0..8u8 { for owner in 0..4usize {
            let before=[a,b,c];let mut after=before;let mut new_fault=fault;
            for i in 0..3 {
                if i==owner||fault&(1<<i)!=0 {continue;}
                if before[i]<=now {new_fault|=1<<i;}
                else if before[i]-now<=2 {after[i]=now+4;}
            }
            for i in 0..3 {
                if i==owner||fault&(1<<i)!=0 {
                    assert_eq!(before[i],after[i]);assert_eq!(fault&(1<<i),new_fault&(1<<i));
                    if i==owner && fault&(1<<i)==0 && before[i]>now && before[i]-now<=2 {replaced_inflight+=1;}
                } else if before[i]<=now {
                    assert_ne!(new_fault&(1<<i),0);assert_eq!(before[i],after[i]);
                } else if before[i]-now<=2 {
                    assert!(after[i]>before[i]);
                    if owner<3 {missed_peer+=1;}
                } else {assert_eq!(before[i],after[i]);}
            }
            assert_eq!(fault&new_fault,fault);peer_cases+=1;
        }}}
    }}}
    assert!(missed_peer>0&&replaced_inflight>0);
    println!("PASS bounded outstanding-tick peer maintenance: {} cases; {} blocked-peer witnesses, {} in-flight replacement witnesses",peer_cases,missed_peer,replaced_inflight);
}
