//! Thread notification for a root future polled by `Runtime::block_on`.
//!
//! A persistent atomic flag records a pending wake notification separately
//! from the thread's park token. Notifications can coalesce; they are not
//! a count of how many times a future must be polled.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::RawWaker,
    thread::{self, Thread},
};

use crate::waker::rawwaker::VTABLE;

/// Wakes the thread that created this object.
///
/// Wake notifications may come from other threads. Only the associated
/// calling thread should invoke `wait`, and there must be a single waiter.
pub(crate) struct ThreadWaker {
    thread: Thread,
    notified: AtomicBool,
}

impl ThreadWaker {
    /// Captures the current thread with no pending wake notification.
    pub(crate) fn new() -> Self {
        let t = thread::current();
        Self {
            thread: t,
            notified: AtomicBool::new(false),
        }
    }

    /// Creates a raw waker backed by one additional owned `Arc` reference.
    ///
    /// The data pointer must remain paired with `VTABLE`. The returned
    /// raw waker should be consumed by `Waker::from_raw` (or otherwise have
    /// its owned reference released through the vtable); merely discarding
    /// a `RawWaker` does not release that reference.
    pub(crate) fn create_raw_waker(self: &Arc<Self>) -> RawWaker {
        let thread_waker = self.clone();
        // Transfer the cloned Arc's ownership to the raw waker. Its vtable
        // will release this reference on consuming wake or drop.
        let raw_data_pointer = Arc::into_raw(thread_waker) as *const ();

        RawWaker::new(raw_data_pointer, &VTABLE)
    }

    /// Records a wake notification and makes the associated thread runnable.
    ///
    /// The notification is published before unparking so the waiter can
    /// observe it even if the park token has already been consumed.
    pub(super) fn notify(&self) {
        // Release publishes preceding writes to a waiter that observes
        // this notification with its Acquire operation.
        self.notified.swap(true, Ordering::Release);
        self.thread.unpark();
    }

    /// Waits until a pending notification can be consumed.
    ///
    /// Must be called by the thread captured in `new`, with no competing
    /// waiter. The flag is checked before parking and after every return
    /// from `park`, including spurious returns. A wake between the flag
    /// check and parking supplies a park token, preventing that race from
    /// losing the notification.
    pub(crate) fn wait(&self) {
        // Atomically observe and clear a pending notification. Acquire
        // synchronizes with the Release operation that published it when
        // the returned value is true. The flag, not the park token, decides
        // when the root future should be polled again.
        while !self.notified.swap(false, Ordering::Acquire) {
            thread::park()
        }
    }
}
