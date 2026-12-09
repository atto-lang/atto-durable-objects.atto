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
}
