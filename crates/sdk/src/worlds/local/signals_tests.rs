//! That a waiter misses no change, and that the subjects hold only what
//! somebody waits on.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use super::{Signals, Subject};

#[tokio::test]
async fn a_change_wakes_the_waiters_of_its_subject_alone() {
    let signals = Arc::new(Signals::default());
    let mut waiters = [run("1"), run("1"), run("2"), Subject::Stream("1".into())]
        .map(|subject| signals.subscribe(subject));
    waiters.iter_mut().for_each(|waiter| waiter.mark());
    signals.signal(&BTreeSet::from([run("1"), run("nobody waits on")]));
    let woken = waiters.each_ref().map(|waiter| waiter.has_changed());
    assert_eq!(woken, [true, true, false, false]);

    // A change after the mark is there for a wait that starts later.
    waiters[0].changed().await;
    assert!(!waiters[0].has_changed());
    signals.signal(&BTreeSet::from([run("1"), Subject::Stream("1".into())]));
    waiters[0].mark();
    let woken = waiters.each_ref().map(|waiter| waiter.has_changed());
    assert_eq!(woken, [false, true, false, true]);
}

#[test]
fn a_subject_goes_with_its_last_waiter() {
    let signals = Arc::new(Signals::default());
    let first = signals.subscribe(run("1"));
    let second = signals.subscribe(run("1"));
    let other = signals.subscribe(run("2"));
    assert_eq!(signals.len(), 2);
    drop(first);
    assert_eq!(signals.len(), 2);
    signals.signal(&BTreeSet::from([run("1")]));
    assert!(second.has_changed());
    drop(second);
    assert_eq!(signals.len(), 1);
    drop(other);
    assert_eq!(signals.len(), 0);
}

/// Waiters that come and go on a few subjects while threads change them:
/// each sees the last change, and nothing is left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_change_is_lost_between_waiters_that_come_and_go() {
    const CHANGES: usize = 2_000;
    let signals = Arc::new(Signals::default());
    let counts: Arc<[AtomicUsize; 3]> = Arc::default();
    let mut tasks = Vec::new();
    for n in 0..24 {
        let (signals, counts) = (signals.clone(), counts.clone());
        tasks.push(tokio::spawn(async move {
            let subject = n % counts.len();
            let mut waiter = signals.subscribe(run(&subject.to_string()));
            for wakes in 1.. {
                waiter.mark();
                if counts[subject].load(Ordering::SeqCst) == CHANGES {
                    break;
                }
                waiter.changed().await;
                if wakes % 3 == n % 3 {
                    drop(waiter);
                    waiter = signals.subscribe(run(&subject.to_string()));
                }
            }
        }));
    }
    for subject in 0..counts.len() {
        let (signals, counts) = (signals.clone(), counts.clone());
        tasks.push(tokio::spawn(async move {
            for n in 0..CHANGES {
                counts[subject].fetch_add(1, Ordering::SeqCst);
                signals.signal(&BTreeSet::from([run(&subject.to_string())]));
                if n % 16 == 0 {
                    tokio::task::yield_now().await;
                }
            }
        }));
    }
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(60), task)
            .await
            .expect("a change was lost")
            .unwrap();
    }
    assert_eq!(signals.len(), 0);
}

fn run(id: &str) -> Subject {
    Subject::Run(id.to_owned())
}
