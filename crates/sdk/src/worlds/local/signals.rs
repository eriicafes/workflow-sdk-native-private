//! The signals that wake a World's waiters. Each waits on one run or one
//! stream, so a write wakes only those that wait on what it changed.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::watch;

/// What a waiter waits on, and what a write reports it changed.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) enum Subject {
    /// A run and its event log, by run ID.
    Run(String),
    /// A stream's chunks and its end, by name.
    Stream(String),
}

/// The subjects somebody waits on. One's entry is made by its first waiter
/// and goes with its last.
#[derive(Default)]
pub(super) struct Signals {
    subjects: Mutex<HashMap<Subject, Entry>>,
}

struct Entry {
    changes: watch::Sender<()>,
    waiters: usize,
}

impl Signals {
    /// Wakes the waiters of each subject a write changed. Call it once the
    /// write has committed.
    pub(super) fn signal(&self, changed: &BTreeSet<Subject>) {
        if changed.is_empty() {
            return;
        }
        let subjects = self.lock();
        for subject in changed {
            if let Some(entry) = subjects.get(subject) {
                entry.changes.send_replace(());
            }
        }
    }

    /// Subscribes to a subject until the waiter is dropped.
    pub(super) fn subscribe(self: &Arc<Self>, subject: Subject) -> Waiter {
        let mut subjects = self.lock();
        let entry = subjects.entry(subject.clone()).or_insert_with(|| Entry {
            changes: watch::channel(()).0,
            waiters: 0,
        });
        entry.waiters += 1;
        Waiter {
            changes: entry.changes.subscribe(),
            signals: self.clone(),
            subject,
        }
    }

    /// How many subjects have waiters.
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.lock().len()
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<Subject, Entry>> {
        self.subjects
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// A subscription to one subject. Its waiter marks it, reads the subject,
/// and waits for a change since the mark, so a write made while it reads is
/// never missed.
pub(super) struct Waiter {
    changes: watch::Receiver<()>,
    signals: Arc<Signals>,
    subject: Subject,
}

impl Waiter {
    /// Forgets the changes so far. Call it before reading the subject.
    pub(super) fn mark(&mut self) {
        self.changes.borrow_and_update();
    }

    /// Waits for a change since the mark. Cancelling it loses none.
    pub(super) async fn changed(&mut self) {
        if self.changes.changed().await.is_err() {
            unreachable!("a subject's entry lives as long as its waiters");
        }
    }

    /// Whether the subject changed since the mark.
    #[cfg(test)]
    pub(super) fn has_changed(&self) -> bool {
        self.changes.has_changed().unwrap()
    }
}

impl Drop for Waiter {
    fn drop(&mut self) {
        let mut subjects = self.signals.lock();
        if let Some(entry) = subjects.get_mut(&self.subject) {
            entry.waiters -= 1;
            if entry.waiters == 0 {
                subjects.remove(&self.subject);
            }
        }
    }
}

#[cfg(test)]
#[path = "signals_tests.rs"]
pub(super) mod tests;
